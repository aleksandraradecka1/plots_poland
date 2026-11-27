"""Derive roof-type features from OpenStreetMap building tags."""

from dataclasses import dataclass, field
import logging
from typing import Protocol, cast

import geopandas as gpd
import pandas as pd
import requests
from shapely.geometry import Point

from apartment_prices.accessibility_utils import element_geometry, empty_frame, geometry_frame
from apartment_prices.building_floors import HttpPoster, JsonResponse, RequestsHttpClient
from apartment_prices.config import FlatFeatureConfig
from apartment_prices.overpass_utils import OverpassPacer


LOGGER = logging.getLogger(__name__)


@dataclass(frozen=True)
class RoofData:
    """Hold downloaded OSM building roofs and whether the source was unavailable."""

    roofs: gpd.GeoDataFrame
    unavailable: bool = False


class RoofSource(Protocol):
    """Define the download seam used to inject fake roof data."""

    def download(self, bbox: tuple[float, float, float, float]) -> RoofData:
        """Return roof geometries with their type labels."""
        ...


@dataclass
class OsmRoofSource:
    """Download OSM building polygons tagged with a roof type."""

    config: FlatFeatureConfig
    http_client: HttpPoster = field(default_factory=RequestsHttpClient, repr=False)

    @property
    def _pacer(self) -> OverpassPacer:
        """Return the configured Overpass pacing and retry helper."""
        osm = self.config.osm
        return OverpassPacer(osm.request_pause_s, osm.retry_backoff_s, osm.retry_statuses)

    def _endpoints(self) -> tuple[str, ...]:
        """Return the primary and fallback Overpass endpoints without duplicates."""
        osm = self.config.osm
        return tuple(dict.fromkeys((osm.overpass_url, *osm.fallback_urls)))

    def _query(self, bbox: tuple[float, float, float, float]) -> str:
        """Build an Overpass query for roof-tagged buildings inside the bbox."""
        lat_min, lon_min, lat_max, lon_max = bbox
        area = f"({lat_min},{lon_min},{lat_max},{lon_max})"
        tag = self.config.building.osm_roof_tag
        return (
            f"[out:json][timeout:{self.config.osm.request_timeout_s}];"
            f"(way[\"building\"][\"{tag}\"]{area};"
            f"relation[\"building\"][\"{tag}\"]{area};);"
            "out body geom;"
        )

    def download(self, bbox: tuple[float, float, float, float]) -> RoofData:
        """Download roof-tagged buildings from Overpass."""
        query = self._query(bbox).encode("utf-8")
        endpoints = self._endpoints()
        elements: list[object] | None = None
        for url in endpoints:
            try:
                response = cast(
                    JsonResponse,
                    self.http_client.post(url, query, self.config.osm.http_timeout_s),
                )
                payload = response.json()
                if not isinstance(payload, dict):
                    raise ValueError("Overpass response is not a JSON object")
                candidate = payload.get("elements") or []
                elements = candidate if isinstance(candidate, list) else []
                LOGGER.info(
                    "Overpass roof query succeeded via %s: %s elements",
                    url,
                    len(elements),
                )
                break
            except (requests.RequestException, ValueError) as exc:
                LOGGER.warning("Overpass endpoint %s failed: %s", url, exc)
                self._pacer.backoff(exc)
        if elements is None:
            return RoofData(roofs=empty_frame(self.config.osm.source_crs), unavailable=True)

        tag = self.config.building.osm_roof_tag
        geometries: list[object] = []
        records: list[dict[str, object]] = []
        for element in elements:
            if not isinstance(element, dict):
                continue
            geometry = element_geometry(element, "area")
            if geometry is None:
                continue
            tags = element.get("tags") or {}
            if not isinstance(tags, dict):
                tags = {}
            value = tags.get(tag)
            if value is None:
                continue
            records.append({"roof_type": str(value), "geometry": geometry})
        LOGGER.info("Downloaded OSM roofs: %s roof-tagged buildings", len(records))
        if not records:
            return RoofData(roofs=empty_frame(self.config.osm.source_crs), unavailable=False)
        frame = gpd.GeoDataFrame(records, columns=["roof_type", "geometry"], geometry="geometry", crs=self.config.osm.source_crs)
        return RoofData(roofs=frame, unavailable=False)


@dataclass
class RoofFeatureExtractor:
    """Derive a roof-type feature for every flat."""

    config: FlatFeatureConfig

    def extract(self, flats: gpd.GeoDataFrame, data: RoofData) -> pd.DataFrame:
        """Return the configured roof-type column."""
        names = self.config.building.output_columns
        column = names["roof_type"]
        empty = pd.Series(None, index=flats.index, dtype="object")
        if data.unavailable or data.roofs.empty or data.roofs.crs is None:
            return pd.DataFrame({column: empty}, index=flats.index)

        roofs = data.roofs.to_crs(flats.crs)
        match_distance = self.config.building.osm_roof_match_distance_m
        roof_type: list[object] = []
        for geometry in flats.geometry:
            containing = roofs[roofs.geometry.contains(geometry)]
            if not containing.empty:
                roof_type.append(containing.iloc[0]["roof_type"])
                continue
            distances = roofs.geometry.distance(geometry)
            if distances.empty or distances.min() > match_distance:
                roof_type.append(None)
                continue
            roof_type.append(roofs.iloc[distances.idxmin()]["roof_type"])
        return pd.DataFrame({column: pd.Series(roof_type, index=flats.index, dtype="object")}, index=flats.index)