"""Label each building's presence in every orthophoto epoch."""

from dataclasses import dataclass, field
import logging
from pathlib import Path
from typing import Any, Protocol

import numpy as np
import pandas as pd
import rasterio
from rasterio.features import rasterize
from rasterio.transform import from_bounds
from rasterio.windows import from_bounds as window_from_bounds
from shapely.geometry.base import BaseGeometry

from apartment_prices.config import ConstructionYearConfig


LOGGER = logging.getLogger(__name__)


@dataclass(frozen=True)
class EpochCrop:
    """Describe a building crop and the tile pixels it came from."""

    image: np.ndarray
    path: str
    col_off: float
    row_off: float
    scale: float
    height: int
    width: int
    full_height: int
    full_width: int


class RasterStore(Protocol):
    """Define the epoch-crop seam used to inject synthetic imagery."""

    def epochs(self) -> list[pd.Timestamp]:
        """Return the sorted acquisition dates with imagery."""
        ...

    def read(
        self,
        bounds: tuple[float, float, float, float],
        epoch: pd.Timestamp,
        max_px: int,
    ) -> np.ndarray | None:
        """Return an RGB crop for bounds, or None when imagery is missing."""
        ...

    def locate(
        self,
        bounds: tuple[float, float, float, float],
        epoch: pd.Timestamp,
        max_px: int,
    ) -> EpochCrop | None:
        """Return a crop with tile context, or None when imagery is missing."""
        ...


class MaskRefiner(Protocol):
    """Define the roof-mask refinement seam."""

    def refine(self, crop: np.ndarray, box_mask: np.ndarray) -> np.ndarray | None:
        """Return a refined boolean mask, or None when segmentation fails."""
        ...


@dataclass
class EpochRasterStore:
    """Read building crops, mosaicking the tiles that cover an epoch."""

    manifest: pd.DataFrame
    epoch_grouping: str = "year"
    crop_pixel_size_m: float = 0.5

    def _usable(self) -> pd.DataFrame:
        """Return manifest rows that point to usable clipped tiles."""
        usable = self.manifest[self.manifest["path"].notna()].copy()
        usable["acquired"] = pd.to_datetime(usable["acquired"])
        return usable

    def epochs(self) -> list[pd.Timestamp]:
        """Return the sorted epochs, grouped by year when configured."""
        usable = self._usable()
        acquired = usable["acquired"]
        if self.epoch_grouping == "year":
            years = sorted(int(year) for year in acquired.dt.year.dropna().unique())
            return [pd.Timestamp(year=year, month=1, day=1) for year in years]
        return sorted(pd.Timestamp(value) for value in acquired.unique())

    def _matches(
        self,
        bounds: tuple[float, float, float, float],
        epoch: pd.Timestamp,
        usable: pd.DataFrame,
    ) -> pd.DataFrame:
        """Return tiles intersecting bounds for an epoch, largest overlap first."""
        if self.epoch_grouping == "year":
            dated = usable[usable["acquired"].dt.year == epoch.year].copy()
        else:
            dated = usable[usable["acquired"] == epoch].copy()
        if dated.empty:
            return dated
        minx, miny, maxx, maxy = bounds
        dated["minx"] = pd.to_numeric(dated["minx"], errors="coerce")
        dated["miny"] = pd.to_numeric(dated["miny"], errors="coerce")
        dated["maxx"] = pd.to_numeric(dated["maxx"], errors="coerce")
        dated["maxy"] = pd.to_numeric(dated["maxy"], errors="coerce")
        dated = dated[
            (dated["minx"] <= maxx)
            & (dated["miny"] <= maxy)
            & (dated["maxx"] >= minx)
            & (dated["maxy"] >= miny)
        ].copy()
        if dated.empty:
            return dated
        overlap_x = np.maximum(
            0.0, np.minimum(maxx, dated["maxx"].to_numpy()) - np.maximum(minx, dated["minx"].to_numpy())
        )
        overlap_y = np.maximum(
            0.0, np.minimum(maxy, dated["maxy"].to_numpy()) - np.maximum(miny, dated["miny"].to_numpy())
        )
        dated["_overlap"] = overlap_x * overlap_y
        return dated.sort_values("_overlap", ascending=False)

    def _canonical_shape(
        self, bounds: tuple[float, float, float, float], max_px: int
    ) -> tuple[int, int]:
        """Return one crop shape for every epoch and resolution."""
        width_m = max(float(bounds[2]) - float(bounds[0]), 1e-6)
        height_m = max(float(bounds[3]) - float(bounds[1]), 1e-6)
        pixel_size = max(float(self.crop_pixel_size_m), 1e-6)
        scale = min(1.0 / pixel_size, float(max_px) / max(width_m, height_m))
        return max(1, int(round(height_m * scale))), max(1, int(round(width_m * scale)))

    def locate(
        self,
        bounds: tuple[float, float, float, float],
        epoch: pd.Timestamp,
        max_px: int,
    ) -> EpochCrop | None:
        """Return a canonical RGB crop mosaicked from all tiles covering bounds."""
        usable = self._usable()
        matches = self._matches(bounds, epoch, usable)
        if matches.empty:
            return None
        height, width = self._canonical_shape(bounds, max_px)
        output: np.ndarray | None = None
        valid: np.ndarray | None = None
        dominant_path = ""
        dominant_window = None
        for row in matches.itertuples(index=False):
            try:
                with rasterio.open(row.path) as source:
                    window = window_from_bounds(*bounds, transform=source.transform)
                    fill = source.nodata if source.nodata is not None else 0
                    data = source.read(
                        window=window,
                        out_shape=(height, width),
                        boundless=True,
                        fill_value=fill,
                    )
            except Exception as error:
                LOGGER.warning("Could not read orthophoto tile %s: %s", row.path, error)
                continue
            if data.ndim == 2:
                data = data[np.newaxis, :, :]
            image = np.moveaxis(np.asarray(data[:3], dtype="uint8"), 0, -1)
            if image.shape[-1] == 1:
                image = np.repeat(image, 3, axis=-1)
            elif image.shape[-1] == 2:
                image = np.concatenate([image, image[..., :1]], axis=-1)
            tile_valid = np.any(image != fill, axis=-1)
            if output is None:
                output = image.copy()
                valid = tile_valid.copy()
                dominant_path = str(row.path)
                dominant_window = window
                continue
            missing = tile_valid & ~valid
            output[missing] = image[missing]
            valid |= tile_valid
        if output is None or dominant_window is None:
            return None
        scale = width / dominant_window.width if dominant_window.width else 1.0
        return EpochCrop(
            image=output,
            path=dominant_path,
            col_off=dominant_window.col_off,
            row_off=dominant_window.row_off,
            scale=scale if scale > 0 else 1.0,
            height=height,
            width=width,
            full_height=max(1, int(round(dominant_window.height))),
            full_width=max(1, int(round(dominant_window.width))),
        )

    def read(
        self,
        bounds: tuple[float, float, float, float],
        epoch: pd.Timestamp,
        max_px: int,
    ) -> np.ndarray | None:
        """Return the canonical RGB crop covering bounds for an epoch."""
        crop = self.locate(bounds, epoch, max_px)
        return None if crop is None else crop.image


@dataclass
class SamMaskRefiner:
    """Refine cadastral footprints with SAM, reusing one embedding per tile."""

    config: ConstructionYearConfig
    _model: Any = field(default=None, init=False, repr=False)
    _direct_predictor: Any = field(default=None, init=False, repr=False)
    _predictors: dict[str, Any] = field(default_factory=dict, init=False, repr=False)
    _tile_shapes: dict[str, tuple[int, int]] = field(default_factory=dict, init=False, repr=False)

    def _load_model(self) -> Any:
        """Load SAM weights once, downloading them if necessary."""
        import requests
        from segment_anything import sam_model_registry

        if self._model is None:
            weights = self.config.sam_weights_file
            if not weights.exists():
                weights.parent.mkdir(parents=True, exist_ok=True)
                LOGGER.info("Downloading SAM weights to %s", weights)
                response = requests.get(
                    self.config.sam_weights_url, stream=True, timeout=600
                )
                response.raise_for_status()
                with weights.open("wb") as stream:
                    for chunk in response.iter_content(chunk_size=1 << 20):
                        stream.write(chunk)
            model = sam_model_registry[self.config.sam_model_type](checkpoint=str(weights))
            model.to(device="cpu")
            self._model = model
        return self._model

    def _tile_image(self, path: str) -> np.ndarray:
        """Read a whole orthophoto tile as an RGB image."""
        with rasterio.open(path) as source:
            data = source.read()
        if data.ndim == 2:
            data = data[np.newaxis, :, :]
        image = np.moveaxis(np.asarray(data[:3], dtype="uint8"), 0, -1)
        if image.shape[-1] == 1:
            image = np.repeat(image, 3, axis=-1)
        elif image.shape[-1] == 2:
            image = np.concatenate([image, image[..., :1]], axis=-1)
        self._tile_shapes[path] = image.shape[:2]
        return image

    def _predictor_for(self, path: str) -> Any:
        """Return the cached predictor whose embedding belongs to a tile."""
        from segment_anything import SamPredictor

        if path not in self._predictors:
            predictor = SamPredictor(self._load_model())
            predictor.set_image(self._tile_image(path))
            self._predictors[path] = predictor
        return self._predictors[path]

    def _direct_predictor(self) -> Any:
        """Return a predictor for standalone crops without tile context."""
        from segment_anything import SamPredictor

        if self._direct_predictor is None:
            self._direct_predictor = SamPredictor(self._load_model())
        return self._direct_predictor

    def _predict_mask(self, predictor: Any, box: np.ndarray) -> np.ndarray:
        """Run SAM with one box prompt and return its boolean mask."""
        masks, _, _ = predictor.predict(box=box, multimask_output=False)
        return np.asarray(masks[0], dtype=bool)

    def refine(self, crop: np.ndarray, box_mask: np.ndarray) -> np.ndarray | None:
        """Return a roof mask for a standalone crop, or None on failure."""
        try:
            rows, columns = np.nonzero(box_mask)
            if not len(rows):
                return None
            box = np.array(
                [columns.min(), rows.min(), columns.max() + 1, rows.max() + 1],
                dtype=float,
            )[None, :]
            predictor = self._direct_predictor()
            predictor.set_image(crop)
            return self._predict_mask(predictor, box)
        except Exception as error:
            LOGGER.warning("SAM roof mask unavailable: %s", error)
            return None

    def refine_epoch(self, crop: EpochCrop, box_mask: np.ndarray) -> np.ndarray | None:
        """Return a roof mask aligned to a crop using the cached tile embedding."""
        try:
            if not Path(crop.path).exists():
                return self.refine(crop.image, box_mask)
            rows, columns = np.nonzero(box_mask)
            if not len(rows):
                return None
            predictor = self._predictor_for(crop.path)
            scale = crop.scale if crop.scale > 0 else 1.0
            tile_height, tile_width = self._tile_shapes[crop.path]
            box = np.array(
                [
                    crop.col_off + columns.min() / scale,
                    crop.row_off + rows.min() / scale,
                    crop.col_off + (columns.max() + 1) / scale,
                    crop.row_off + (rows.max() + 1) / scale,
                ],
                dtype=float,
            )[None, :]
            box[0, [0, 2]] = np.clip(box[0, [0, 2]], 0, tile_width - 1)
            box[0, [1, 3]] = np.clip(box[0, [1, 3]], 0, tile_height - 1)
            tile_mask = self._predict_mask(predictor, box)

            left = int(round(crop.col_off))
            top = int(round(crop.row_off))
            region = np.zeros((crop.full_height, crop.full_width), dtype=bool)
            src_top = max(top, 0)
            src_left = max(left, 0)
            src_bottom = min(top + crop.full_height, tile_mask.shape[0])
            src_right = min(left + crop.full_width, tile_mask.shape[1])
            if src_bottom > src_top and src_right > src_left:
                region[
                    src_top - top : src_bottom - top,
                    src_left - left : src_right - left,
                ] = tile_mask[src_top:src_bottom, src_left:src_right]
            if region.shape == (crop.height, crop.width):
                return region
            row_index = np.linspace(0, max(crop.full_height - 1, 0), crop.height).astype(int)
            column_index = np.linspace(0, max(crop.full_width - 1, 0), crop.width).astype(int)
            return region[np.ix_(row_index, column_index)]
        except Exception as error:
            LOGGER.warning("SAM roof mask unavailable: %s", error)
            return None


def rasterize_footprint(
    geometry: BaseGeometry,
    bounds: tuple[float, float, float, float],
    shape: tuple[int, int],
) -> np.ndarray:
    """Rasterize a footprint into a boolean crop mask in row/column order."""
    transform = from_bounds(*bounds, shape[1], shape[0])
    return rasterize([(geometry, 1)], out_shape=shape, transform=transform, fill=0).astype(bool)


def _appearance(crop: np.ndarray, mask: np.ndarray) -> dict[str, np.ndarray]:
    """Summarise the roof pixels selected by a mask in a crop."""
    rgb = crop[..., :3].astype("float64")
    inside = rgb[mask]
    if inside.size == 0:
        empty = np.array([np.nan, np.nan, np.nan])
        return {"interior_mean": empty, "interior_std": empty.copy()}
    return {"interior_mean": inside.mean(axis=0), "interior_std": inside.std(axis=0)}


def _clipped(value: float) -> float:
    """Clamp a score to the unit interval."""
    return float(np.clip(value, 0.0, 1.0))


def _mask_iou(first: np.ndarray, second: np.ndarray) -> float:
    """Return the intersection-over-union of two boolean masks."""
    union = np.count_nonzero(first | second)
    if union == 0:
        return 0.0
    return float(np.count_nonzero(first & second) / union)


def presence_score(
    features: dict[str, np.ndarray],
    reference: dict[str, np.ndarray],
    shape_iou: float | None,
    config: ConstructionYearConfig,
) -> tuple[float, str, float]:
    """Score continuity with the newest photo using colour or shape."""
    values = [
        *features["interior_mean"],
        *features["interior_std"],
        *reference["interior_mean"],
        *reference["interior_std"],
    ]
    if not all(np.isfinite(values)):
        return float("nan"), config.bound_source_values["unknown"], 0.0
    color_distance = (
        np.abs(features["interior_mean"] - reference["interior_mean"]).mean()
        + 0.5 * np.abs(features["interior_std"] - reference["interior_std"]).mean()
    ) / config.score_scale
    color_similarity = 1.0 - _clipped(
        (color_distance - config.color_change_low)
        / (config.color_change_high - config.color_change_low)
    )
    shape_value = float(shape_iou) if shape_iou is not None else np.nan
    shape_similarity = np.nan
    if np.isfinite(shape_value):
        shape_similarity = _clipped(
            (shape_value - config.shape_iou_low)
            / (config.shape_iou_high - config.shape_iou_low)
        )
    candidates = [
        value
        for value in (color_similarity, shape_similarity)
        if np.isfinite(value)
    ]
    if not candidates:
        return float("nan"), config.bound_source_values["unknown"], 0.0
    score = _clipped(max(candidates))
    absent, constructing, present = config.presence_states
    if score <= config.score_low:
        state = absent
        confidence = (config.score_low - score) / config.score_low
    elif score >= config.score_high:
        state = present
        confidence = (score - config.score_high) / (1.0 - config.score_high)
    else:
        state = constructing
        confidence = 0.0
    return score, state, _clipped(confidence)


def decode_monotone(scores: list[float], config: ConstructionYearConfig) -> list[str]:
    """Decode a forward-only state path from continuity scores."""
    count = len(scores)
    if count == 0:
        return []
    states = config.presence_states
    means = np.array(
        [
            config.score_low / 2,
            (config.score_low + config.score_high) / 2,
            (1.0 + config.score_high) / 2,
        ]
    )
    costs = np.full((count, len(states)), np.inf)
    previous = np.zeros((count, len(states)), dtype=int)

    for state in range(len(states)):
        costs[0, state] = 0.0 if pd.isna(scores[0]) else abs(scores[0] - means[state])
    for index in range(1, count):
        for state in range(len(states)):
            candidates = []
            for earlier in range(state + 1):
                if not np.isfinite(costs[index - 1, earlier]):
                    continue
                penalty = 0.0 if earlier == state else config.advance_cost
                candidates.append((costs[index - 1, earlier] + penalty, earlier))
            if not candidates:
                continue
            best_cost, best_state = min(candidates)
            costs[index, state] = best_cost + (
                0.0 if pd.isna(scores[index]) else abs(scores[index] - means[state])
            )
            previous[index, state] = best_state

    state_index = int(np.nanargmin(costs[-1]))
    path = [state_index]
    for index in range(count - 1, 0, -1):
        path.append(int(previous[index, path[-1]]))
    path.reverse()
    names = [states[index] for index in path]
    for index, score in enumerate(scores):
        if pd.isna(score):
            names[index] = config.bound_source_values["unknown"]
    return names


def _unknown_labels(
    identifier: object,
    epochs: list[pd.Timestamp],
    config: ConstructionYearConfig,
) -> list[dict[str, object]]:
    """Return unknown rows for a building with no usable reference imagery."""
    unknown = config.bound_source_values["unknown"]
    return [
        {
            "building_id": identifier,
            "acquired": epoch,
            "score": np.nan,
            "raw_state": unknown,
            "state": unknown,
            "confidence": 0.0,
        }
        for epoch in epochs
    ]


@dataclass
class PresenceLabeler:
    """Score and decode building presence across all available epochs."""

    config: ConstructionYearConfig
    store: RasterStore
    mask_refiner: MaskRefiner | None = None
    building_id_column: str | None = None

    def __post_init__(self) -> None:
        """Fill the building identifier column from configuration."""
        self.building_id_column = self.building_id_column or self.config.default_building_id_column

    def _empty_labels(self) -> pd.DataFrame:
        """Return an empty label frame with the expected columns."""
        return pd.DataFrame({column: [] for column in self.config.label_columns})

    def _locate(
        self,
        bounds: tuple[float, float, float, float],
        epoch: pd.Timestamp,
    ) -> EpochCrop | None:
        """Return a crop with tile context, falling back to plain stores."""
        locator = getattr(self.store, "locate", None)
        if callable(locator):
            return locator(bounds, epoch, self.config.max_crop_px)
        crop = self.store.read(bounds, epoch, self.config.max_crop_px)
        if crop is None:
            return None
        height, width = crop.shape[:2]
        return EpochCrop(
            image=crop,
            path="memory",
            col_off=bounds[0],
            row_off=bounds[3],
            scale=1.0,
            height=height,
            width=width,
            full_height=height,
            full_width=width,
        )

    def _refine(self, crop: EpochCrop, box_mask: np.ndarray) -> np.ndarray | None:
        """Refine a footprint with tile-aware or standalone mask segmentation."""
        if self.mask_refiner is None:
            return None
        refine_epoch = getattr(self.mask_refiner, "refine_epoch", None)
        if callable(refine_epoch):
            return refine_epoch(crop, box_mask)
        return self.mask_refiner.refine(crop.image, box_mask)

    def label(self, buildings: gpd.GeoDataFrame) -> pd.DataFrame:
        """Return one score and state per building and acquisition date."""
        epochs = self.store.epochs()
        if buildings.empty or not epochs:
            return self._empty_labels()
        reference_epoch = epochs[-1]
        margin = self.config.crop_margin_m
        rows: list[dict[str, object]] = []
        total = len(buildings)
        for index, building in enumerate(buildings.itertuples(index=False), start=1):
            identifier = getattr(building, self.building_id_column)
            geometry = building.geometry
            if geometry is None or geometry.is_empty:
                continue
            minx, miny, maxx, maxy = geometry.bounds
            bounds = (minx - margin, miny - margin, maxx + margin, maxy + margin)
            reference_crop = self._locate(bounds, reference_epoch)
            if reference_crop is None:
                rows.extend(_unknown_labels(identifier, epochs, self.config))
                continue
            height, width = reference_crop.image.shape[:2]
            footprint = rasterize_footprint(geometry, bounds, (height, width))
            if not footprint.any():
                footprint = np.ones((height, width), dtype=bool)
            reference_mask = None
            if self.mask_refiner is not None:
                candidate = self._refine(reference_crop, footprint)
                if candidate is not None and candidate.shape == footprint.shape and np.any(candidate):
                    reference_mask = np.asarray(candidate, dtype=bool)
            color_mask = reference_mask if reference_mask is not None else footprint
            reference_features = _appearance(reference_crop.image, color_mask)
            scores: list[float] = []
            raw_states: list[str] = []
            confidences: list[float] = []
            for epoch in epochs:
                crop = self._locate(bounds, epoch)
                if crop is None or crop.image.shape[:2] != (height, width):
                    scores.append(float("nan"))
                    raw_states.append(self.config.bound_source_values["unknown"])
                    confidences.append(0.0)
                    continue
                features = _appearance(crop.image, color_mask)
                shape_iou = None
                if reference_mask is not None:
                    if epoch == reference_epoch:
                        shape_iou = 1.0
                    elif self.mask_refiner is not None:
                        candidate = self._refine(crop, footprint)
                        if (
                            candidate is not None
                            and candidate.shape == footprint.shape
                            and np.any(candidate)
                        ):
                            shape_iou = _mask_iou(
                                np.asarray(candidate, dtype=bool), reference_mask
                            )
                score, state, confidence = presence_score(
                    features, reference_features, shape_iou, self.config
                )
                scores.append(score)
                raw_states.append(state)
                confidences.append(confidence)
            states = decode_monotone(scores, self.config)
            for epoch, score, raw_state, state, confidence in zip(
                epochs, scores, raw_states, states, confidences
            ):
                rows.append(
                    {
                        "building_id": identifier,
                        "acquired": epoch,
                        "score": score,
                        "raw_state": raw_state,
                        "state": state,
                        "confidence": confidence,
                    }
                )
            if index % 100 == 0 or index == total:
                LOGGER.info("Labeled %d/%d buildings across %d epochs", index, total, len(epochs))
        return pd.DataFrame(rows, columns=list(self.config.label_columns))
