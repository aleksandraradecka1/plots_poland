"""Parse Overpass elements into geometries for accessibility features."""

import geopandas as gpd
from shapely.geometry import LineString, Point, Polygon
from shapely.geometry.base import BaseGeometry
from shapely.ops import unary_union

from apartment_prices.config import GeometryKind


def empty_frame(crs: str) -> gpd.GeoDataFrame:
    """Return an empty geometry frame in the configured CRS."""
    return gpd.GeoDataFrame(columns=["geometry"], geometry="geometry", crs=crs)


def overpass_coordinates(raw: object) -> list[tuple[float, float]]:
    """Convert an Overpass geometry list into longitude/latitude pairs."""
    if not isinstance(raw, list):
        return []
    coordinates: list[tuple[float, float]] = []
    for point in raw:
        if not isinstance(point, dict):
            continue
        lon, lat = point.get("lon"), point.get("lat")
        if lon is None or lat is None:
            continue
        coordinates.append((float(lon), float(lat)))
    return coordinates


def way_geometry(
    points: list[tuple[float, float]], geometry_kind: GeometryKind
) -> BaseGeometry | None:
    """Build a point, line or polygon from a way's coordinates."""
    if len(points) < 2:
        return None
    closed = len(points) >= 4 and points[0] == points[-1]
    if geometry_kind == "point":
        if closed:
            return Polygon(points).representative_point()
        return LineString(points).centroid
    if geometry_kind == "line":
        return LineString(points)
    if geometry_kind in ("area", "mixed"):
        return Polygon(points) if closed else LineString(points)
    raise ValueError(f"Unknown geometry kind: {geometry_kind}")


def element_geometry(
    element: object, geometry_kind: GeometryKind
) -> BaseGeometry | None:
    """Build one geometry from an Overpass node, way or relation element."""
    if not isinstance(element, dict):
        return None
    element_type = element.get("type")
    if element_type == "node":
        lon, lat = element.get("lon"), element.get("lat")
        if lon is None or lat is None:
            return None
        return Point(float(lon), float(lat))
    if element_type == "way":
        return way_geometry(overpass_coordinates(element.get("geometry")), geometry_kind)
    if element_type == "relation":
        parts: list[BaseGeometry] = []
        for member in element.get("members") or []:
            if not isinstance(member, dict) or member.get("type") != "way":
                continue
            part = way_geometry(
                overpass_coordinates(member.get("geometry")), geometry_kind
            )
            if part is not None:
                parts.append(part)
        if not parts:
            return None
        return unary_union(parts)
    return None


def geometry_frame(geometries: list[BaseGeometry], crs: str) -> gpd.GeoDataFrame:
    """Return a geometry-only frame for the parsed elements."""
    if not geometries:
        return empty_frame(crs)
    return gpd.GeoDataFrame({"geometry": geometries}, geometry="geometry", crs=crs)
