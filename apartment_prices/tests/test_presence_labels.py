"""Cover per-building orthophoto presence labels and monotone decoding."""

from dataclasses import replace
from pathlib import Path

import geopandas as gpd
import numpy as np
import pandas as pd
import pytest
import rasterio
from rasterio.transform import from_origin
from shapely.geometry import box

from apartment_prices.config import load_config
from apartment_prices.presence_labels import (
    EpochRasterStore,
    PresenceLabeler,
    decode_monotone,
    presence_score,
    rasterize_footprint,
)


EPOCHS = pd.to_datetime(["2005-01-01", "2010-09-23", "2016-04-21", "2020-09-21", "2025-08-15"])


@pytest.fixture
def config() -> object:
    """Return the test config."""
    loaded = load_config(Path("config/flat_features_config.yaml"))
    return replace(loaded.construction_year, crop_margin_m=5.0)


class FakeStore:
    """Serve synthetic 100x100 RGB scenes with one-metre pixels."""

    def __init__(self, scenes: dict[pd.Timestamp, np.ndarray]) -> None:
        """Initialize FakeStore."""
        self.scenes = scenes

    def epochs(self) -> list[pd.Timestamp]:
        """Return data from FakeStore."""
        return sorted(self.scenes)

    def read(
        self, bounds: tuple[float, float, float, float], epoch: pd.Timestamp, max_px: int
    ) -> np.ndarray | None:
        """Return data from FakeStore."""
        scene = self.scenes.get(epoch)
        if scene is None:
            return None
        x0, x1 = int(bounds[0]), int(bounds[2])
        y0, y1 = scene.shape[0] - int(bounds[3]), scene.shape[0] - int(bounds[1])
        return scene[y0:y1, x0:x1].copy()


class FakeMaskRefiner:
    """Segment bright roof pixels inside the cadastral box."""

    def __init__(self) -> None:
        """Initialize FakeMaskRefiner."""
        self.calls = 0

    def refine(self, crop: np.ndarray, box_mask: np.ndarray) -> np.ndarray | None:
        """Return a rectangular mask around bright roof pixels."""
        self.calls += 1
        bright = crop[..., :3].mean(axis=2) > 150
        rows, columns = np.nonzero(bright & box_mask)
        if not len(rows):
            return None
        mask = np.zeros_like(box_mask)
        mask[rows.min() : rows.max() + 1, columns.min() : columns.max() + 1] = True
        return mask


def _scenes(*roof_epochs: pd.Timestamp) -> dict[pd.Timestamp, np.ndarray]:
    """Build scenes where the building roof is bright only in the given epochs."""
    scenes: dict[pd.Timestamp, np.ndarray] = {}
    for epoch in EPOCHS:
        scene = np.full((100, 100, 3), 60, dtype="uint8")
        if epoch in roof_epochs:
            scene[60:80, 20:40] = 220
        scenes[epoch] = scene
    return scenes


def _scenes_with_colour_change() -> dict[pd.Timestamp, np.ndarray]:
    """Build scenes where one roof keeps its shape but changes colour."""
    scenes = _scenes(*EPOCHS)
    for epoch in EPOCHS:
        scenes[epoch][60:80, 20:40] = 255
    scenes[EPOCHS[2]][60:80, 20:40] = 160
    return scenes


def _buildings() -> gpd.GeoDataFrame:
    """Return  buildings."""
    return gpd.GeoDataFrame(
        {"building_id": ["B-1"], "geometry": [box(20, 20, 40, 40)]},
        crs="EPSG:2180",
    )


def test_labeler_marks_building_present_in_every_epoch(config: object) -> None:
    """Verify labeler marks building present in every epoch."""
    labels = PresenceLabeler(config, FakeStore(_scenes(*EPOCHS))).label(_buildings())

    assert len(labels) == len(EPOCHS)
    assert set(labels["state"]) == {"exists"}
    assert (labels["score"] > config.score_high).all()
    assert (labels["confidence"] > 0).all()
    assert set(labels["building_id"]) == {"B-1"}


def test_labeler_marks_building_absent_before_construction(config: object) -> None:
    """Verify labeler marks building absent before construction."""
    labels = PresenceLabeler(config, FakeStore(_scenes(EPOCHS[2], EPOCHS[3], EPOCHS[4]))).label(
        _buildings()
    )

    assert list(labels["state"]) == [
        "not_exists",
        "not_exists",
        "exists",
        "exists",
        "exists",
    ]
    assert labels["score"].iloc[0] < config.score_low


def test_labeler_keeps_building_when_shape_matches_but_colour_changes(config: object) -> None:
    """Verify unchanged SAM shape rescues an epoch with changed roof colour."""
    colour_only = PresenceLabeler(config, FakeStore(_scenes_with_colour_change())).label(
        _buildings()
    )
    refiner = FakeMaskRefiner()
    with_sam = PresenceLabeler(
        config, FakeStore(_scenes_with_colour_change()), refiner
    ).label(_buildings())

    assert refiner.calls == len(EPOCHS)
    assert colour_only.loc[
        colour_only["acquired"] == EPOCHS[2], "raw_state"
    ].iloc[0] == "not_exists"
    assert with_sam.loc[with_sam["acquired"] == EPOCHS[2], "raw_state"].iloc[0] == "exists"
    assert with_sam.loc[with_sam["acquired"] == EPOCHS[2], "state"].iloc[0] == "exists"


def test_labeler_marks_missing_imagery_as_unknown(config: object) -> None:
    """Verify labeler marks missing imagery as unknown."""
    scenes = _scenes(*EPOCHS)
    scenes[EPOCHS[1]] = None
    labels = PresenceLabeler(config, FakeStore(scenes)).label(_buildings())

    assert labels.loc[labels["acquired"] == EPOCHS[1], "state"].iloc[0] == "unknown"
    assert labels.loc[labels["acquired"] == EPOCHS[1], "confidence"].iloc[0] == 0


def test_epoch_store_expands_single_band_tiles_to_rgb(tmp_path: Path) -> None:
    """Verify single-band orthophotos become three-channel crops for SAM."""
    tile = tmp_path / "tile.tif"
    with rasterio.MemoryFile() as memory:
        with memory.open(
            driver="GTiff",
            width=100,
            height=100,
            count=1,
            dtype="uint8",
            crs="EPSG:2180",
            transform=from_origin(0, 100, 1, 1),
        ) as dataset:
            dataset.write(np.full((100, 100), 120, dtype="uint8"), 1)
        tile.write_bytes(memory.read())
    manifest = pd.DataFrame(
        {
            "sheet_id": ["A-1"],
            "acquired": pd.to_datetime(["2020-01-01"]),
            "url": [""],
            "path": [str(tile)],
            "minx": [0.0],
            "miny": [0.0],
            "maxx": [100.0],
            "maxy": [100.0],
        }
    )

    store = EpochRasterStore(manifest, crop_pixel_size_m=1.0)
    crop = store.read((10, 10, 20, 20), pd.Timestamp("2020-01-01"), 512)

    assert crop is not None
    assert crop.shape == (10, 10, 3)


def test_epoch_store_groups_dates_and_mosaics_partial_tiles(tmp_path: Path) -> None:
    """Verify same-year mosaics produce one canonical crop across resolutions."""
    def write_tile(name: str, width: int, height: int, origin: tuple[float, float], resolution: float, color: tuple[int, int, int]) -> Path:
        path = tmp_path / name
        with rasterio.MemoryFile() as memory:
            with memory.open(
                driver="GTiff",
                width=width,
                height=height,
                count=3,
                dtype="uint8",
                crs="EPSG:2180",
                transform=from_origin(origin[0], origin[1], resolution, resolution),
            ) as dataset:
                for band, value in enumerate(color, start=1):
                    dataset.write(np.full((height, width), value, dtype="uint8"), band)
            path.write_bytes(memory.read())
        return path

    first = write_tile("first.tif", 60, 100, (0, 100), 1.0, (200, 0, 0))
    second = write_tile("second.tif", 60, 100, (40, 100), 2.0, (0, 0, 200))
    manifest = pd.DataFrame(
        {
            "sheet_id": ["A-1", "A-2"],
            "acquired": pd.to_datetime(["2020-01-01", "2020-02-01"]),
            "url": ["", ""],
            "path": [str(first), str(second)],
            "minx": [0.0, 40.0],
            "miny": [0.0, -100.0],
            "maxx": [60.0, 160.0],
            "maxy": [100.0, 100.0],
        }
    )
    store = EpochRasterStore(manifest, crop_pixel_size_m=1.0)

    assert store.epochs() == [pd.Timestamp("2020-01-01")]
    crop = store.read((20, 20, 80, 80), pd.Timestamp("2020-01-01"), 512)

    assert crop is not None
    assert crop.shape == (60, 60, 3)
    assert tuple(crop[30, 10]) == (200, 0, 0)
    assert tuple(crop[30, 50]) == (0, 0, 200)


def test_epoch_store_can_keep_exact_acquisition_dates(tmp_path: Path) -> None:
    """Verify date grouping preserves separate acquisition dates when requested."""
    manifest = pd.DataFrame(
        {
            "sheet_id": ["A-1", "A-2"],
            "acquired": pd.to_datetime(["2020-01-01", "2020-02-01"]),
            "url": ["", ""],
            "path": ["a.tif", "b.tif"],
            "minx": [0.0, 0.0],
            "miny": [0.0, 0.0],
            "maxx": [10.0, 10.0],
            "maxy": [10.0, 10.0],
        }
    )
    store = EpochRasterStore(manifest, epoch_grouping="date")

    assert store.epochs() == list(pd.to_datetime(["2020-01-01", "2020-02-01"]))


def test_rasterize_footprint_marks_building_and_context(config: object) -> None:
    """Verify rasterize footprint marks building and context."""
    bounds = (15, 15, 45, 45)
    shape = (30, 30)
    inner = rasterize_footprint(box(20, 20, 40, 40), bounds, shape)
    outer = rasterize_footprint(box(20, 20, 40, 40).buffer(5), bounds, shape)

    assert inner.sum() == 20 * 20
    assert (outer & ~inner).sum() > 0
    assert not inner[0, 0]


def test_presence_score_maps_continuity_to_expected_bands(config: object) -> None:
    """Verify colour and shape continuity map to expected bands."""
    reference = {
        "interior_mean": np.array([220.0, 220.0, 220.0]),
        "interior_std": np.zeros(3),
    }
    same = dict(reference)
    changed = {**reference, "interior_mean": np.array([60.0, 60.0, 60.0])}
    middle = {**reference, "interior_mean": np.array([160.0, 160.0, 160.0])}

    present = presence_score(same, reference, 1.0, config)
    absent = presence_score(changed, reference, 0.0, config)
    construction = presence_score(middle, reference, 0.0, config)
    shape_rescue = presence_score(changed, reference, 1.0, config)
    colour_rescue = presence_score(same, reference, 0.0, config)

    assert present[1] == "exists"
    assert present[0] > config.score_high
    assert absent[1] == "not_exists"
    assert absent[0] < config.score_low
    assert construction[1] == "construction"
    assert config.score_low < construction[0] < config.score_high
    assert shape_rescue[1] == "exists"
    assert colour_rescue[1] == "exists"
    assert present[2] > 0 and absent[2] > 0
    assert construction[2] == 0


def test_decode_monotone_smooths_single_outlier(config: object) -> None:
    """Verify decode monotone smooths single outlier."""
    scores = [0.05, 0.95, 0.05, 0.05]

    states = decode_monotone(scores, config)

    assert states == ["not_exists"] * 4


def test_decode_monotone_keeps_genuine_transition(config: object) -> None:
    """Verify decode monotone keeps genuine transition."""
    scores = [0.05, 0.5, 0.95, 0.95]

    states = decode_monotone(scores, config)

    assert states == ["not_exists", "construction", "exists", "exists"]


def test_decode_monotone_leaves_missing_epochs_unknown(config: object) -> None:
    """Verify decode monotone leaves missing epochs unknown."""
    scores = [float("nan"), 0.95, 0.95, 0.95]

    states = decode_monotone(scores, config)

    assert states[0] == "unknown"
    assert states[1:] == ["exists"] * 3
