"""Shared geometry helpers for the flat-feature pipeline."""

from pathlib import Path

import geopandas as gpd
from shapely.geometry import box


def area_bbox(area_file: Path, bbox_crs: str) -> tuple[float, float, float, float]:
    """Return the area's convex-hull bbox in latitude/longitude order."""
    area = gpd.read_file(area_file).to_crs(bbox_crs)
    minx, miny, maxx, maxy = area.union_all().convex_hull.bounds
    return miny, minx, maxy, maxx


def buffer_bbox(
    bbox: tuple[float, float, float, float],
    buffer_m: float,
    source_crs: str,
    target_crs: str,
) -> tuple[float, float, float, float]:
    """Expand a latitude/longitude bbox by a metric buffer."""
    lat_min, lon_min, lat_max, lon_max = bbox
    area = gpd.GeoSeries(
        [box(lon_min, lat_min, lon_max, lat_max)], crs=source_crs
    ).to_crs(target_crs)
    minx, miny, maxx, maxy = area.buffer(buffer_m).to_crs(source_crs).iloc[0].bounds
    return miny, minx, maxy, maxx
