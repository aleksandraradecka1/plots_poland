"""Discover, download and clip GUGiK orthophoto sheets for construction-year labels."""

from concurrent.futures import ThreadPoolExecutor
from dataclasses import dataclass, field
import logging
import math
from pathlib import Path
import time
import xml.etree.ElementTree as ET

from affine import Affine
import geopandas as gpd
import numpy as np
import pandas as pd
import rasterio
from rasterio.crs import CRS
from rasterio.features import geometry_mask
from rasterio.mask import mask as raster_mask
from rasterio.transform import array_bounds, from_bounds
from rasterio.warp import Resampling, reproject, transform as warp_transform, transform_bounds
from rasterio.windows import Window, from_bounds as window_from_bounds, transform as window_transform
from shapely import transform as transform_geometry
from shapely.geometry import Polygon, box
from shapely.geometry.base import BaseGeometry

from apartment_prices.building_floors import HttpGetter, RequestsHttpClient
from apartment_prices.config import ConstructionYearConfig


LOGGER = logging.getLogger(__name__)


def _get(
    client: HttpGetter,
    url: str,
    params: dict[str, object],
    timeout: int,
    config: ConstructionYearConfig,
) -> object:
    """GET a URL with bounded retries and configured pauses."""
    failure: Exception | None = None
    for attempt in range(config.request_retries + 1):
        try:
            return client.get(url, params, timeout)
        except Exception as error:
            failure = error
            if attempt < config.request_retries and config.request_pause_s:
                time.sleep(config.request_pause_s)
    raise failure or RuntimeError(f"GET failed: {url}")


def _bounds_overlap(
    first: tuple[float, float, float, float],
    second: tuple[float, float, float, float],
) -> bool:
    """Return whether two x/y bounding boxes overlap with positive area."""
    return (
        first[0] < second[2]
        and first[2] > second[0]
        and first[1] < second[3]
        and first[3] > second[1]
    )


def _equivalent_crs(source: CRS, target: CRS) -> bool:
    """Return True when CRS differ only in datum naming but share projection params."""
    if source == target:
        return True
    source_dict = source.to_dict()
    target_dict = target.to_dict()
    keys = ("proj", "lat_0", "lon_0", "k", "x_0", "y_0", "units")
    return all(source_dict.get(key) == target_dict.get(key) for key in keys)


def _local_name(tag: str) -> str:
    """Return an XML tag's name without its namespace."""
    return tag.rsplit("}", 1)[-1]


def _text(element: ET.Element) -> str:
    """Return all text inside an element, including nested time positions."""
    return "".join(element.itertext()).strip()


def _parse_sheets(
    body: bytes, crs: str, config: ConstructionYearConfig
) -> gpd.GeoDataFrame:
    """Parse the GML sheet members of a WFS GetFeature response."""
    root = ET.fromstring(body)
    rows: list[dict[str, object]] = []
    for member in root:
        if _local_name(member.tag) != "member":
            continue
        features = [child for child in member if isinstance(child.tag, str)]
        if not features:
            continue
        feature = features[0]
        properties: dict[str, str] = {}
        for child in feature:
            if isinstance(child.tag, str):
                properties[_local_name(child.tag)] = _text(child)
        positions = next(
            (element for element in feature.iter() if _local_name(element.tag) == "posList"),
            None,
        )
        geometry = None
        if positions is not None and positions.text:
            numbers = [float(value) for value in positions.text.split()]
            # GUGiK returns coordinates in EPSG:2180 official axis order
            # (northing, easting); store them as traditional (easting, northing).
            coordinates = list(zip(numbers[1::2], numbers[::2]))
            geometry = Polygon(coordinates)
        acquired = pd.to_datetime(properties.get("akt_data"), errors="coerce")
        year_text = properties.get("akt_rok", "")
        year = int(year_text) if year_text.isdigit() else (
            int(acquired.year) if pd.notna(acquired) else 0
        )
        if pd.isna(acquired):
            acquired = pd.Timestamp(year=year, month=1, day=1) if year else pd.NaT
        filled = properties.get("czy_ark_wypelniony", "").upper()
        if filled in config.filled_false_values:
            continue
        color = properties.get("kolor", "").upper()
        if color and color != "RGB":
            continue
        rows.append(
            {
                "sheet_id": properties.get("godlo", ""),
                "acquired": acquired,
                "year": year,
                "pixel_size": float(properties.get("piksel", 0) or 0),
                "filled": filled not in config.filled_false_values,
                "url": properties.get("url_do_pobrania", ""),
                "size_mb": float(properties.get("wlk_pliku_mb", 0) or 0),
                "geometry": geometry,
            }
        )
    if not rows:
        return _empty_sheets(crs, config)
    return gpd.GeoDataFrame(rows, geometry="geometry", crs=crs)


def _empty_sheets(crs: str, config: ConstructionYearConfig) -> gpd.GeoDataFrame:
    """Return an empty sheet index with the expected columns."""
    frame = gpd.GeoDataFrame({column: [] for column in config.sheet_columns}, geometry=[])
    frame["acquired"] = pd.to_datetime(frame["acquired"])
    return frame.set_crs(crs)


@dataclass
class OrthoSheetIndexSource:
    """Read GUGiK orthophoto sheet layers with acquisition dates and URLs."""

    config: ConstructionYearConfig
    http_client: HttpGetter = field(default_factory=RequestsHttpClient, repr=False)

    def _year_layers(self) -> list[tuple[int, str]]:
        """Discover the per-year sheet layers advertised by the WFS."""
        response = _get(
            self.http_client,
            self.config.index_wfs_url,
            {
                "service": "WFS",
                "version": self.config.wfs_version,
                "request": "GetCapabilities",
            },
            self.config.request_timeout_s,
            self.config,
        )
        root = ET.fromstring(response.content)
        layers: list[tuple[int, str]] = []
        for element in root.iter():
            if _local_name(element.tag) != "Name":
                continue
            name = _text(element)
            if not name.startswith(self.config.layer_prefix):
                continue
            suffix = name[len(self.config.layer_prefix) :]
            if suffix.isdigit() and len(suffix) == 4:
                layers.append((int(suffix), name))
        return sorted(set(layers))

    def _fetch_layer(self, layer: str, bbox: tuple[float, float, float, float]) -> gpd.GeoDataFrame:
        """Fetch all sheet features of one year layer within the bbox."""
        pages: list[gpd.GeoDataFrame] = []
        offset = 0
        for _ in range(self.config.max_pages):
            response = _get(
                self.http_client,
                self.config.index_wfs_url,
                {
                    "service": "WFS",
                    "version": self.config.wfs_version,
                    "request": "GetFeature",
                    "typeNames": layer,
                    "bbox": f"{bbox[1]},{bbox[0]},{bbox[3]},{bbox[2]},{self.config.target_crs}",
                    "count": self.config.page_size,
                    "startIndex": offset,
                },
                self.config.request_timeout_s,
                self.config,
            )
            page = _parse_sheets(response.content, self.config.target_crs, self.config)
            if not page.empty:
                pages.append(page)
            root = ET.fromstring(response.content)
            matched = root.attrib.get("numberMatched", "")
            if page.empty or len(page) < self.config.page_size:
                break
            if matched.isdigit() and offset + len(page) >= int(matched):
                break
            offset += len(page)
            if self.config.request_pause_s:
                time.sleep(self.config.request_pause_s)
        if not pages:
            return _empty_sheets(self.config.target_crs, self.config)
        return gpd.GeoDataFrame(
            pd.concat(pages, ignore_index=True),
            geometry="geometry",
            crs=self.config.target_crs,
        )

    def download(
        self,
        bbox: tuple[float, float, float, float],
        area: gpd.GeoDataFrame | None = None,
    ) -> gpd.GeoDataFrame:
        """Return the sheet index over bbox, optionally restricted to the area geometry."""
        try:
            layers = self._year_layers()
        except Exception as error:
            LOGGER.warning("Orthophoto WFS capabilities unavailable: %s", error)
            return _empty_sheets(self.config.target_crs, self.config)

        frames: list[gpd.GeoDataFrame] = []
        for year, layer in layers:
            try:
                frame = self._fetch_layer(layer, bbox)
            except Exception as error:
                LOGGER.warning("Orthophoto sheet layer %s unavailable: %s", year, error)
                continue
            if not frame.empty:
                frames.append(frame)
            if self.config.request_pause_s:
                time.sleep(self.config.request_pause_s)
        if not frames:
            return _empty_sheets(self.config.target_crs, self.config)

        sheets = gpd.GeoDataFrame(
            pd.concat(frames, ignore_index=True), crs=self.config.target_crs
        )
        sheets = sheets.drop_duplicates(subset=["sheet_id", "acquired"]).reset_index(drop=True)
        if area is not None and not area.empty:
            boundary = area.geometry.to_crs(sheets.crs).union_all() if area.crs != sheets.crs else area.geometry.union_all()
            sheets = sheets[sheets.geometry.intersects(boundary)].reset_index(drop=True)
        return sheets


def _empty_manifest(config: ConstructionYearConfig) -> pd.DataFrame:
    """Return an empty tile manifest with the expected columns."""
    frame = pd.DataFrame({column: [] for column in config.manifest_columns})
    frame["acquired"] = pd.to_datetime(frame["acquired"])
    return frame


@dataclass
class OrthoDownloader:
    """Download orthophoto sheets, clip them to the area and drop the originals."""

    config: ConstructionYearConfig
    http_client: HttpGetter = field(default_factory=RequestsHttpClient, repr=False)

    def _load_manifest(self) -> pd.DataFrame:
        """Load the previous download manifest, if any."""
        if not self.config.index_file.exists():
            return _empty_manifest(self.config)
        try:
            return pd.read_parquet(self.config.index_file).reindex(
                columns=list(self.config.manifest_columns)
            )
        except Exception as error:
            LOGGER.warning("Could not read orthophoto manifest: %s", error)
            return _empty_manifest(self.config)

    def _save_manifest(self, manifest: pd.DataFrame) -> None:
        """Checkpoint the tile manifest so completed work survives interruption."""
        self.config.index_file.parent.mkdir(parents=True, exist_ok=True)
        manifest.reindex(columns=list(self.config.manifest_columns)).to_parquet(
            self.config.index_file, index=False
        )

    def _existing_row(
        self,
        sheet_id: object,
        acquired: pd.Timestamp,
        url: str,
        target: Path,
    ) -> dict[str, object] | None:
        """Return a manifest row for an already clipped tile on disk."""
        if not target.exists() or target.stat().st_size == 0:
            return None
        try:
            with rasterio.open(target) as dataset:
                bounds = dataset.bounds
        except Exception:
            return None
        if not bounds.left < bounds.right or not bounds.bottom < bounds.top:
            return None
        return {
            "sheet_id": sheet_id,
            "acquired": acquired,
            "url": url,
            "path": str(target),
            "minx": bounds.left,
            "miny": bounds.bottom,
            "maxx": bounds.right,
            "maxy": bounds.top,
        }

    def _reproject_clip(
        self,
        source: rasterio.DatasetReader,
        target_path: Path,
        boundary: BaseGeometry,
        target_sheet: BaseGeometry,
        nodata: float,
    ) -> tuple[float, float, float, float] | None:
        """Warp a legacy-CRS orthophoto into the configured target CRS."""
        source_crs = source.crs
        target_crs = CRS.from_user_input(self.config.target_crs)
        source_bounds = source.bounds
        sheet = target_sheet.bounds
        swapped_sheet = (sheet[1], sheet[0], sheet[3], sheet[2])
        swapped_source = (
            source_bounds.bottom,
            source_bounds.left,
            source_bounds.top,
            source_bounds.right,
        )
        direct = transform_bounds(source_crs, target_crs, *source_bounds)
        transposed_source = transform_bounds(source_crs, target_crs, *swapped_source)

        source_axis_swapped = False
        output_swapped = False
        if _bounds_overlap(direct, sheet):
            pass
        elif _bounds_overlap(transposed_source, sheet):
            source_axis_swapped = True
        elif _bounds_overlap(direct, swapped_sheet):
            # Source covers the target sheet with axes swapped. For an equivalent
            # CRS this is a lying-axis source; otherwise only the output needs
            # swapping.
            if _equivalent_crs(source_crs, target_crs):
                source_axis_swapped = True
            else:
                output_swapped = True
        elif _bounds_overlap(transposed_source, swapped_sheet):
            source_axis_swapped = True
            output_swapped = True
        else:
            return None

        swap_xy = lambda geometry: transform_geometry(
            geometry, lambda x, y: (y, x), interleaved=False
        )
        grid_sheet = swap_xy(target_sheet) if output_swapped else target_sheet
        grid_boundary = swap_xy(boundary) if output_swapped else boundary
        overlap = grid_sheet.intersection(grid_boundary)
        if overlap.is_empty:
            return None
        left, bottom, right, top = overlap.bounds
        pixel_size = max(
            abs(source.transform.a),
            abs(source.transform.b),
            abs(source.transform.d),
            abs(source.transform.e),
            0.5,
            1e-6,
        )
        width = max(1, int(math.ceil((right - left) / pixel_size)))
        height = max(1, int(math.ceil((top - bottom) / pixel_size)))
        destination_transform = from_bounds(left, bottom, right, top, width, height)

        sample_x = [left, right, left, right]
        sample_y = [bottom, bottom, top, top]
        source_x, source_y = warp_transform(target_crs, source_crs, sample_x, sample_y)

        read_transform = source.transform
        read_crs = source_crs
        if source_axis_swapped:
            # Normalize lying-axis source (file X=northing, file Y=easting) to a normal
            # E,N raster in the same CRS before reprojection.
            raw = source.read()
            if raw.ndim == 2:
                raw = raw[np.newaxis, :, :]
            swapped_data = raw.transpose(0, 2, 1)[:, ::-1, ::-1]
            file_left, file_bottom, file_right, file_top = array_bounds(
                raw.shape[1], raw.shape[2], source.transform
            )
            read_transform = from_bounds(
                file_bottom, file_left, file_top, file_right, swapped_data.shape[2], swapped_data.shape[1]
            )
            read_data = swapped_data
            read_height, read_width = read_data.shape[1], read_data.shape[2]
            inverse = ~read_transform
            columns = [inverse.a * x + inverse.b * y + inverse.c for x, y in zip(source_x, source_y)]
            rows = [inverse.d * x + inverse.e * y + inverse.f for x, y in zip(source_x, source_y)]
            col_off = max(0, int(math.floor(min(columns))))
            row_off = max(0, int(math.floor(min(rows))))
            col_end = min(read_width, int(math.ceil(max(columns))))
            row_end = min(read_height, int(math.ceil(max(rows))))
            if col_end <= col_off or row_end <= row_off:
                return None
            source_data = read_data[:, row_off:row_end, col_off:col_end]
            source_window_transform = window_transform(
                Window(col_off, row_off, col_end - col_off, row_end - row_off), read_transform
            )
        else:
            inverse = ~source.transform
            columns = [
                inverse.a * x + inverse.b * y + inverse.c
                for x, y in zip(source_x, source_y)
            ]
            rows = [
                inverse.d * x + inverse.e * y + inverse.f
                for x, y in zip(source_x, source_y)
            ]
            col_off = max(0, int(math.floor(min(columns))))
            row_off = max(0, int(math.floor(min(rows))))
            col_end = min(source.width, int(math.ceil(max(columns))))
            row_end = min(source.height, int(math.ceil(max(rows))))
            if col_end <= col_off or row_end <= row_off:
                return None
            window = Window(col_off, row_off, col_end - col_off, row_end - row_off)
            source_data = source.read(window=window, boundless=False)
            source_window_transform = window_transform(window, source.transform)
        destination = np.full(
            (source_data.shape[0], height, width), nodata, dtype=source_data.dtype
        )
        reproject(
            source=source_data,
            destination=destination,
            src_transform=source_window_transform,
            src_crs=read_crs,
            src_nodata=nodata,
            dst_transform=destination_transform,
            dst_crs=target_crs,
            dst_nodata=nodata,
            resampling=Resampling.nearest,
        )
        outside = geometry_mask(
            [overlap], out_shape=(height, width), transform=destination_transform
        )
        destination[:, outside] = nodata
        if output_swapped:
            data = destination.transpose(0, 2, 1)[:, ::-1, ::-1]
            transform = from_bounds(
                bottom, left, top, right, data.shape[2], data.shape[1]
            )
        else:
            data = destination
            transform = destination_transform
        valid = np.any(data != nodata, axis=0)
        if not valid.any():
            return None
        valid_rows, valid_columns = np.nonzero(valid)
        crop_window = Window(
            int(valid_columns.min()),
            int(valid_rows.min()),
            int(valid_columns.max() - valid_columns.min() + 1),
            int(valid_rows.max() - valid_rows.min() + 1),
        )
        data = data[
            :,
            crop_window.row_off : crop_window.row_off + crop_window.height,
            crop_window.col_off : crop_window.col_off + crop_window.width,
        ]
        transform = window_transform(crop_window, transform)
        profile = {
            "driver": "GTiff",
            "height": data.shape[1],
            "width": data.shape[2],
            "count": data.shape[0],
            "dtype": data.dtype,
            "crs": target_crs,
            "transform": transform,
            "nodata": nodata,
        }
        with rasterio.open(target_path, "w", **profile) as target:
            target.write(data)
        return array_bounds(data.shape[1], data.shape[2], transform)

    def _clip_to_sheet_bounds(
        self,
        source: rasterio.DatasetReader,
        target_path: Path,
        boundary: BaseGeometry,
        target_sheet: BaseGeometry,
        nodata: float,
    ) -> tuple[float, float, float, float] | None:
        """Georeference a source image to the WFS sheet footprint when embedded georef is wrong."""
        target_crs = CRS.from_user_input(self.config.target_crs)
        overlap = target_sheet.intersection(boundary)
        if overlap.is_empty:
            return None
        left, bottom, right, top = overlap.bounds
        src_width, src_height = source.width, source.height
        sheet_left, sheet_bottom, sheet_right, sheet_top = target_sheet.bounds
        sheet_width = max(sheet_right - sheet_left, 1e-6)
        sheet_height = max(sheet_top - sheet_bottom, 1e-6)
        pixel_size_x = sheet_width / max(src_width, 1)
        pixel_size_y = sheet_height / max(src_height, 1)
        pixel_size = max(pixel_size_x, pixel_size_y, 0.5, 1e-6)
        width = max(1, int(math.ceil((right - left) / pixel_size)))
        height = max(1, int(math.ceil((top - bottom) / pixel_size)))
        dst_transform = from_bounds(left, bottom, right, top, width, height)
        # Map destination (in target sheet space) to source pixel space assuming image covers sheet.
        src_transform = from_bounds(sheet_left, sheet_bottom, sheet_right, sheet_top, src_width, src_height)
        data = source.read(
            out_shape=(source.count, height, width),
            window=window_from_bounds(left, bottom, right, top, transform=src_transform),
            boundless=True,
            fill_value=nodata,
        )
        outside = geometry_mask([overlap], out_shape=(height, width), transform=dst_transform)
        data[:, outside] = nodata
        valid = np.any(data != nodata, axis=0)
        if not valid.any():
            return None
        valid_rows, valid_columns = np.nonzero(valid)
        crop_window = Window(
            int(valid_columns.min()),
            int(valid_rows.min()),
            int(valid_columns.max() - valid_columns.min() + 1),
            int(valid_rows.max() - valid_rows.min() + 1),
        )
        data = data[
            :,
            crop_window.row_off : crop_window.row_off + crop_window.height,
            crop_window.col_off : crop_window.col_off + crop_window.width,
        ]
        transform = window_transform(crop_window, dst_transform)
        profile = {
            "driver": "GTiff",
            "height": data.shape[1],
            "width": data.shape[2],
            "count": data.shape[0],
            "dtype": data.dtype,
            "crs": target_crs,
            "transform": transform,
            "nodata": nodata,
        }
        with rasterio.open(target_path, "w", **profile) as target:
            target.write(data)
        return array_bounds(data.shape[1], data.shape[2], transform)

    def _clip(
        self,
        source_path: Path,
        target_path: Path,
        boundary: BaseGeometry,
        sheet_bounds: tuple[float, float, float, float],
    ) -> tuple[float, float, float, float] | None:
        """Write the area-overlapping part of a GeoTIFF in target CRS and axis order."""
        with rasterio.open(source_path) as source:
            source_crs = source.crs
            target_crs = CRS.from_user_input(self.config.target_crs)
            nodata = source.nodata if source.nodata is not None else 0
            if source_crs is None:
                return None
            if source_crs != target_crs and _equivalent_crs(source_crs, target_crs):
                source_crs = target_crs
            if source_crs != target_crs:
                return self._reproject_clip(
                    source, target_path, boundary, box(*sheet_bounds), float(nodata)
                )
            raster_box = box(*source.bounds)
            minx, miny, maxx, maxy = sheet_bounds
            if box(minx, miny, maxx, maxy).intersects(raster_box):
                swapped = False
            elif box(miny, minx, maxy, maxx).intersects(raster_box):
                # GUGiK GeoTIFFs store northing in file X and easting in file Y.
                swapped = True
            else:
                return None
            clip_geometry = (
                transform_geometry(boundary, lambda x, y: (y, x), interleaved=False)
                if swapped
                else boundary
            )
            overlap = clip_geometry.intersection(raster_box)
            if overlap.is_empty:
                return None
            data, transform = raster_mask(
                source, [overlap], crop=True, filled=True, nodata=nodata
            )
            if swapped:
                data = data.transpose(0, 2, 1)[:, ::-1, ::-1]
                file_left, file_bottom, file_right, file_top = array_bounds(
                    data.shape[2], data.shape[1], transform
                )
                # File X is northing and file Y is easting: swap back to map axes.
                minx, miny, maxx, maxy = file_bottom, file_left, file_top, file_right
                transform = from_bounds(
                    minx, miny, maxx, maxy, data.shape[2], data.shape[1]
                )
            profile = {
                "driver": "GTiff",
                "height": data.shape[1],
                "width": data.shape[2],
                "count": data.shape[0],
                "dtype": source.dtypes[0],
                "crs": target_crs,
                "transform": transform,
                "nodata": nodata,
            }
            with rasterio.open(target_path, "w", **profile) as target:
                target.write(data)
        minx, miny, maxx, maxy = array_bounds(data.shape[1], data.shape[2], transform)
        return minx, miny, maxx, maxy

    def _process_sheet(self, sheet: object, boundary: BaseGeometry) -> dict[str, object]:
        """Download and clip one sheet, reusing an existing clipped tile when possible."""
        imagery_dir = self.config.imagery_dir
        acquired = pd.Timestamp(sheet.acquired)
        safe_id = str(sheet.sheet_id).replace("/", "_").replace("\\", "_")
        original = imagery_dir / f"{safe_id}_{acquired:%Y%m%d}.part"
        target = imagery_dir / f"{safe_id}_{acquired:%Y%m%d}.tif"
        existing = self._existing_row(sheet.sheet_id, acquired, sheet.url, target)
        if existing is not None:
            return existing
        row = {
            "sheet_id": sheet.sheet_id,
            "acquired": acquired,
            "url": sheet.url,
            "path": None,
            "minx": None,
            "miny": None,
            "maxx": None,
            "maxy": None,
        }
        try:
            response = _get(
                self.http_client,
                sheet.url,
                {},
                self.config.download_timeout_s,
                self.config,
            )
            original.write_bytes(response.content)
            clipped = self._clip(original, target, boundary, sheet.geometry.bounds)
        except Exception as error:
            LOGGER.warning("Orthophoto sheet %s failed: %s", sheet.sheet_id, error)
            target.unlink(missing_ok=True)
            return row
        finally:
            original.unlink(missing_ok=True)
        if clipped is not None:
            row.update(
                {
                    "path": str(target),
                    "minx": clipped[0],
                    "miny": clipped[1],
                    "maxx": clipped[2],
                    "maxy": clipped[3],
                }
            )
        return row

    def run(
        self,
        sheets: gpd.GeoDataFrame,
        area: gpd.GeoDataFrame,
    ) -> pd.DataFrame:
        """Download missing sheets, clip them to the area and return the tile manifest."""
        imagery_dir = self.config.imagery_dir
        imagery_dir.mkdir(parents=True, exist_ok=True)
        manifest = self._load_manifest()
        completed = set(
            zip(
                manifest.loc[manifest["path"].notna(), "sheet_id"],
                manifest.loc[manifest["path"].notna(), "acquired"],
            )
        )
        boundary = (
            area.geometry.union_all()
            if area.crs == sheets.crs
            else area.to_crs(sheets.crs).geometry.union_all()
        )
        pending = [
            sheet
            for sheet in sheets.itertuples(index=False)
            if (sheet.sheet_id, pd.Timestamp(sheet.acquired)) not in completed
        ]
        if pending:
            workers = max(1, self.config.download_workers)
            with ThreadPoolExecutor(max_workers=workers) as pool:
                futures = [pool.submit(self._process_sheet, sheet, boundary) for sheet in pending]
                for sheet, future in zip(pending, futures):
                    row = future.result()
                    key = (sheet.sheet_id, pd.Timestamp(sheet.acquired))
                    duplicate = (manifest["sheet_id"] == key[0]) & (
                        manifest["acquired"] == key[1]
                    )
                    manifest = manifest[~duplicate]
                    if row["path"] is not None:
                        manifest = pd.concat(
                            [manifest, pd.DataFrame([row])], ignore_index=True
                        )
                        completed.add(key)
                    self._save_manifest(manifest)
        self._save_manifest(manifest)
        return manifest.reindex(columns=list(self.config.manifest_columns)).reset_index(drop=True)
