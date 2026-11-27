"""Cover orthophoto sheet discovery and district clipping seams."""

from dataclasses import replace
from pathlib import Path
from types import SimpleNamespace

import geopandas as gpd
import numpy as np
import pandas as pd
import pytest
import rasterio
from rasterio.transform import from_bounds, from_origin
from rasterio.warp import transform_bounds
from shapely.geometry import box

from apartment_prices.config import load_config
from apartment_prices.ortho_imagery import OrthoDownloader, OrthoSheetIndexSource


@pytest.fixture
def config() -> object:
    """Return the test config."""
    loaded = load_config(Path("config/flat_features_config.yaml"))
    return replace(
        loaded.construction_year,
        request_pause_s=0.0,
        request_retries=0,
        download_workers=1,
        imagery_dir=Path("unused"),
        index_file=Path("unused.parquet"),
    )


class FakeHttpGetter:
    """Return canned WFS responses and record the issued requests."""

    def __init__(self, responses: dict[str, list[bytes]], fail: bool = False) -> None:
        """Initialize FakeHttpGetter."""
        self.responses = responses
        self.fail = fail
        self.calls: list[dict[str, object]] = []

    def get(self, url: str, params: dict[str, object], timeout: int) -> object:
        """Return data from FakeHttpGetter."""
        self.calls.append(dict(params))
        if self.fail:
            raise RuntimeError("service unavailable")
        request = str(params.get("request", ""))
        if request == "GetCapabilities":
            return SimpleNamespace(content=self.responses["capabilities"][0])
        layer = str(params.get("typeNames", ""))
        start = int(params.get("startIndex", 0))
        bodies = self.responses.get(layer, [])
        content = bodies[min(start // int(params.get("count", 1)), len(bodies) - 1)]
        return SimpleNamespace(content=content)


class FlakyHttpGetter(FakeHttpGetter):
    """Fail the first request before delegating to the canned responses."""

    def __init__(self, responses: dict[str, list[bytes]]) -> None:
        """Initialize FlakyHttpGetter."""
        super().__init__(responses)
        self.attempts = 0

    def get(self, url: str, params: dict[str, object], timeout: int) -> object:
        """Fail once, then return the canned response."""
        self.attempts += 1
        if self.attempts == 1:
            raise RuntimeError("temporary failure")
        return super().get(url, params, timeout)


def _capabilities(*layer_names: str) -> bytes:
    """Build a minimal WFS capabilities document."""
    entries = "".join(f"<wfs:FeatureType><Name>{name}</Name></wfs:FeatureType>" for name in layer_names)
    return (
        '<?xml version="1.0" encoding="UTF-8"?>'
        '<wfs:WFS_Capabilities xmlns:wfs="http://www.opengis.net/wfs/2.0">'
        f"<wfs:FeatureTypeList>{entries}</wfs:FeatureTypeList>"
        "</wfs:WFS_Capabilities>"
    ).encode("utf-8")


def _sheet(
    year: int,
    godlo: str,
    acquired: str,
    bounds: tuple[float, float, float, float],
    *,
    filled: str = "TAK",
) -> str:
    """Build one minimal GML sheet member."""
    minx, miny, maxx, maxy = bounds
    ring = f"{minx} {miny} {maxx} {miny} {maxx} {maxy} {minx} {maxy} {minx} {miny}"
    return (
        "<wfs:member>"
        f'<gugik:SkorowidzOrtofomapy{year} gml:id="sheet.{godlo}">'
        '<gugik:msGeometry><gml:Polygon srsName="urn:ogc:def:crs:EPSG::2180">'
        f"<gml:exterior><gml:LinearRing><gml:posList>{ring}</gml:posList></gml:LinearRing></gml:exterior>"
        "</gml:Polygon></gugik:msGeometry>"
        f"<gugik:godlo>{godlo}</gugik:godlo>"
        f"<gugik:akt_rok>{year}</gugik:akt_rok>"
        "<gugik:piksel>0.25</gugik:piksel>"
        f"<gugik:akt_data><gml:timePosition>{acquired}</gml:timePosition></gugik:akt_data>"
        f"<gugik:czy_ark_wypelniony>{filled}</gugik:czy_ark_wypelniony>"
        f"<gugik:url_do_pobrania>https://example.test/{godlo}.tif</gugik:url_do_pobrania>"
        "<gugik:wlk_pliku_mb>12</gugik:wlk_pliku_mb>"
        f"</gugik:SkorowidzOrtofomapy{year}>"
        "</wfs:member>"
    )


def _collection(*members: str, matched: str = "unknown") -> bytes:
    """Wrap GML members in a WFS feature collection."""
    return (
        '<?xml version="1.0" encoding="UTF-8"?>'
        '<wfs:FeatureCollection xmlns:wfs="http://www.opengis.net/wfs/2.0" '
        'xmlns:gugik="http://www.gugik.gov.pl" xmlns:gml="http://www.opengis.net/gml/3.2" '
        f'numberMatched="{matched}" numberReturned="{len(members)}">'
        f'{"".join(members)}</wfs:FeatureCollection>'
    ).encode("utf-8")


def _area() -> gpd.GeoDataFrame:
    """Return  area."""
    return gpd.GeoDataFrame(geometry=[box(100, 100, 900, 900)], crs="EPSG:2180")


def test_index_discovers_year_layers_and_parses_acquisition_dates(config: object) -> None:
    """Verify index discovers year layers and parses acquisition dates."""
    http = FakeHttpGetter(
        {
            "capabilities": [
                _capabilities(
                    "gugik:SkorowidzOrtofomapy2005",
                    "gugik:SkorowidzInny2020",
                    "gugik:SkorowidzOrtofomapy2020",
                )
            ],
            "gugik:SkorowidzOrtofomapy2005": [
                _collection(_sheet(2005, "A-1", "2005-06-01", (0, 0, 500, 500)))
            ],
            "gugik:SkorowidzOrtofomapy2020": [
                _collection(_sheet(2020, "B-1", "2020-03-15", (0, 0, 500, 500)))
            ],
        }
    )
    source = OrthoSheetIndexSource(config, http_client=http)

    sheets = source.download((0, 0, 1000, 1000))

    assert len(sheets) == 2
    assert set(sheets["acquired"].dt.year) == {2005, 2020}
    assert set(sheets["sheet_id"]) == {"A-1", "B-1"}
    assert sheets["url"].iloc[0].startswith("https://example.test/")
    assert sheets.crs.to_epsg() == 2180
    requests = [call for call in http.calls if call["request"] == "GetFeature"]
    assert {call["typeNames"] for call in requests} == {
        "gugik:SkorowidzOrtofomapy2005",
        "gugik:SkorowidzOrtofomapy2020",
    }
    assert all(call["bbox"] == "0,0,1000,1000,EPSG:2180" for call in requests)


def test_index_filters_sheets_outside_area_and_unfilled_sheets(config: object) -> None:
    """Verify index filters sheets outside area and unfilled sheets."""
    http = FakeHttpGetter(
        {
            "capabilities": [_capabilities("gugik:SkorowidzOrtofomapy2020")],
            "gugik:SkorowidzOrtofomapy2020": [
                _collection(
                    _sheet(2020, "inside", "2020-03-15", (50, 50, 400, 400)),
                    _sheet(2020, "outside", "2020-03-15", (5000, 5000, 5500, 5500)),
                    _sheet(2020, "empty", "2020-03-15", (50, 50, 400, 400), filled="NIE"),
                )
            ],
        }
    )

    sheets = OrthoSheetIndexSource(config, http_client=http).download(
        (0, 0, 6000, 6000), _area()
    )

    assert list(sheets["sheet_id"]) == ["inside"]


def test_index_pages_large_layer(config: object) -> None:
    """Verify index pages large layer."""
    paged = replace(config, page_size=1, max_pages=5)
    http = FakeHttpGetter(
        {
            "capabilities": [_capabilities("gugik:SkorowidzOrtofomapy2010")],
            "gugik:SkorowidzOrtofomapy2010": [
                _collection(_sheet(2010, "first", "2010-09-23", (0, 0, 100, 100)), matched="2"),
                _collection(_sheet(2010, "second", "2010-09-23", (0, 0, 100, 100)), matched="2"),
            ],
        }
    )

    sheets = OrthoSheetIndexSource(paged, http_client=http).download((0, 0, 1000, 1000))

    assert list(sheets["sheet_id"]) == ["first", "second"]
    starts = [call["startIndex"] for call in http.calls if call["request"] == "GetFeature"]
    assert starts == [0, 1]


def test_index_returns_empty_frame_when_service_fails(config: object) -> None:
    """Verify index returns empty frame when service fails."""
    http = FakeHttpGetter({}, fail=True)

    sheets = OrthoSheetIndexSource(config, http_client=http).download((0, 0, 1000, 1000))

    assert sheets.empty
    assert {"sheet_id", "acquired", "url"}.issubset(sheets.columns)


def test_index_retries_temporary_wfs_failure(config: object) -> None:
    """Verify index retries a temporary WFS failure."""
    retrying = replace(config, request_retries=1)
    http = FlakyHttpGetter(
        {
            "capabilities": [_capabilities("gugik:SkorowidzOrtofomapy2020")],
            "gugik:SkorowidzOrtofomapy2020": [
                _collection(_sheet(2020, "A-1", "2020-03-15", (0, 0, 500, 500)))
            ],
        }
    )

    sheets = OrthoSheetIndexSource(retrying, http_client=http).download((0, 0, 1000, 1000))

    assert list(sheets["sheet_id"]) == ["A-1"]
    assert http.attempts == 3


def test_index_accepts_year_layer_with_no_sheets(config: object) -> None:
    """Verify index accepts a year layer that returns no features."""
    http = FakeHttpGetter(
        {
            "capabilities": [_capabilities("gugik:SkorowidzOrtofomapy1982")],
            "gugik:SkorowidzOrtofomapy1982": [_collection()],
        }
    )

    sheets = OrthoSheetIndexSource(config, http_client=http).download((0, 0, 1000, 1000))

    assert sheets.empty
    assert sheets.crs.to_epsg() == 2180


def _tif_bytes(origin: float = 0.0) -> bytes:
    """Create a small in-memory RGB GeoTIFF covering a 1000-metre square."""
    with rasterio.MemoryFile() as memory:
        with memory.open(
            driver="GTiff",
            width=100,
            height=100,
            count=3,
            dtype="uint8",
            crs="EPSG:2180",
            transform=from_origin(origin, origin + 1000, 10, 10),
        ) as dataset:
            dataset.write(np.full((3, 100, 100), 120, dtype="uint8"))
        return memory.read()


class FakeTiffGetter:
    """Return a tiny GeoTIFF for each download URL, or fail selectively."""

    def __init__(self, fail_for: str | None = None) -> None:
        """Initialize FakeTiffGetter."""
        self.fail_for = fail_for
        self.calls: list[str] = []

    def get(self, url: str, params: dict[str, object], timeout: int) -> object:
        """Return data from FakeTiffGetter."""
        self.calls.append(url)
        if self.fail_for and self.fail_for in url:
            raise RuntimeError("download failed")
        return SimpleNamespace(content=_tif_bytes(5000.0 if "far" in url else 0.0))


def _sheets() -> gpd.GeoDataFrame:
    """Return  sheets."""
    return gpd.GeoDataFrame(
        {
            "sheet_id": ["overlap", "far-away"],
            "acquired": pd.to_datetime(["2020-03-15", "2020-03-15"]),
            "url": ["https://example.test/overlap.tif", "https://example.test/far.tif"],
        },
        geometry=[box(0, 0, 1000, 1000), box(5000, 5000, 6000, 6000)],
        crs="EPSG:2180",
    )


def test_downloader_clips_sheets_to_area_and_resumes(tmp_path: Path, config: object) -> None:
    """Verify downloader clips sheets to area and resumes."""
    local = replace(config, imagery_dir=tmp_path / "ortho", index_file=tmp_path / "index.parquet")
    http = FakeTiffGetter()
    downloader = OrthoDownloader(local, http_client=http)

    manifest = downloader.run(_sheets(), _area())
    tiles = manifest[manifest["path"].notna()]

    assert len(tiles) == 1
    assert tiles.iloc[0]["sheet_id"] == "overlap"
    clipped = Path(tiles.iloc[0]["path"])
    assert clipped.exists()
    with rasterio.open(clipped) as dataset:
        assert dataset.crs.to_epsg() == 2180
        assert dataset.bounds == (100.0, 100.0, 900.0, 900.0)
    assert not list((tmp_path / "ortho").rglob("*.part"))

    second_http = FakeTiffGetter()
    second = OrthoDownloader(local, http_client=second_http).run(_sheets(), _area())
    second_tiles = second[second["path"].notna()]
    assert second_tiles.iloc[0]["path"] == str(clipped)
    assert second_http.calls == ["https://example.test/far.tif"]


def test_downloader_resumes_tiles_when_manifest_is_missing(
    tmp_path: Path, config: object
) -> None:
    """Verify downloader rebuilds the manifest from existing tiles."""
    local = replace(config, imagery_dir=tmp_path / "ortho", index_file=tmp_path / "index.parquet")
    OrthoDownloader(local, http_client=FakeTiffGetter()).run(_sheets(), _area())
    local.index_file.unlink()
    second_http = FakeTiffGetter()

    manifest = OrthoDownloader(local, http_client=second_http).run(
        _sheets().iloc[:1], _area()
    )

    assert second_http.calls == []
    assert len(manifest[manifest["path"].notna()]) == 1
    assert Path(manifest.iloc[0]["path"]).exists()


def test_downloader_tolerates_single_sheet_failure(tmp_path: Path, config: object) -> None:
    """Verify downloader tolerates single sheet failure."""
    local = replace(config, imagery_dir=tmp_path / "ortho", index_file=tmp_path / "index.parquet")
    sheets = _sheets()
    sheets.loc[0, "url"] = "https://example.test/broken.tif"
    http = FakeTiffGetter(fail_for="broken.tif")

    manifest = OrthoDownloader(local, http_client=http).run(sheets, _area())

    assert len(http.calls) == 2
    assert manifest[manifest["path"].notna()].empty
    assert not list((tmp_path / "ortho").rglob("*.part"))

    retry_http = FakeTiffGetter()
    retried = OrthoDownloader(local, http_client=retry_http).run(sheets, _area())
    assert len(retry_http.calls) == 2
    retry_tiles = retried[retried["path"].notna()]
    assert len(retry_tiles) == 1
    assert retry_tiles.iloc[0]["sheet_id"] == "overlap"


def test_clip_normalises_swapped_axes_for_non_square_tile(tmp_path: Path, config: object) -> None:
    """Real GUGiK rasters put northing in file X; bounds must follow map axes."""
    source_path = tmp_path / "swapped.part"
    with rasterio.MemoryFile() as memory:
        with memory.open(
            driver="GTiff",
            width=150,
            height=100,
            count=3,
            dtype="uint8",
            crs="EPSG:2180",
            transform=from_origin(0.0, 3000.0, 10.0, 10.0),
        ) as dataset:
            dataset.write(np.full((3, 100, 150), 120, dtype="uint8"))
        source_path.write_bytes(memory.read())
    target = tmp_path / "swapped.tif"
    boundary = box(2100, 100, 2900, 1400)

    bounds = OrthoDownloader(config)._clip(source_path, target, boundary, (2000, 0, 3000, 1500))

    assert bounds == pytest.approx((2100.0, 100.0, 2900.0, 1400.0))
    with rasterio.open(target) as dataset:
        assert dataset.bounds == pytest.approx(bounds)
        assert dataset.width == 80
        assert dataset.height == 130


def test_clip_reprojects_legacy_crs_with_swapped_axes(tmp_path: Path, config: object) -> None:
    """Legacy PUWG sheets need both reprojection and axis correction."""
    target_sheet = box(641198.7, 469876.5, 643753.0, 473908.7)
    source_bounds = transform_bounds("EPSG:2180", "EPSG:2177", *target_sheet.bounds)
    swapped_bounds = (
        source_bounds[1],
        source_bounds[0],
        source_bounds[3],
        source_bounds[2],
    )
    source_path = tmp_path / "legacy.part"
    with rasterio.MemoryFile() as memory:
        with memory.open(
            driver="GTiff",
            width=100,
            height=80,
            count=3,
            dtype="uint8",
            crs="EPSG:2177",
            transform=from_bounds(*swapped_bounds, 100, 80),
        ) as dataset:
            dataset.write(np.full((3, 80, 100), 120, dtype="uint8"))
        source_path.write_bytes(memory.read())
    target = tmp_path / "legacy.tif"

    bounds = OrthoDownloader(config)._clip(
        source_path, target, target_sheet, target_sheet.bounds
    )

    assert bounds is not None
    assert box(*bounds).intersects(target_sheet)
    with rasterio.open(target) as dataset:
        assert dataset.crs.to_epsg() == 2180
        assert dataset.bounds == pytest.approx(bounds)


def test_clip_corrects_target_axis_order_for_legacy_crs(tmp_path: Path, config: object) -> None:
    """Real legacy sheets reproject into swapped target coordinates first."""
    target_sheet = box(641198.7, 469876.5, 643753.0, 473908.7)
    swapped_sheet = (
        target_sheet.bounds[1],
        target_sheet.bounds[0],
        target_sheet.bounds[3],
        target_sheet.bounds[2],
    )
    source_bounds = transform_bounds("EPSG:2180", "EPSG:2177", *swapped_sheet)
    source_path = tmp_path / "legacy_axis.part"
    with rasterio.MemoryFile() as memory:
        with memory.open(
            driver="GTiff",
            width=100,
            height=80,
            count=3,
            dtype="uint8",
            crs="EPSG:2177",
            transform=from_bounds(*source_bounds, 100, 80),
        ) as dataset:
            dataset.write(np.full((3, 80, 100), 120, dtype="uint8"))
        source_path.write_bytes(memory.read())
    target = tmp_path / "legacy_axis.tif"

    bounds = OrthoDownloader(config)._clip(
        source_path, target, target_sheet, target_sheet.bounds
    )

    assert bounds is not None
    assert box(*bounds).intersects(target_sheet)
    with rasterio.open(target) as dataset:
        assert dataset.crs.to_epsg() == 2180
        assert dataset.bounds == pytest.approx(bounds)
