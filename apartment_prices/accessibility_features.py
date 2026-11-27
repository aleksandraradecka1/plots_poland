"""Derive distance and walking-accessibility features from OpenStreetMap."""

from dataclasses import dataclass, field
import logging
from typing import Protocol, cast

import geopandas as gpd
import pandas as pd
import requests
from shapely.geometry import LineString, Point

from apartment_prices.accessibility_utils import (
    element_geometry,
    empty_frame,
    geometry_frame,
    overpass_coordinates,
)
from apartment_prices.building_floors import HttpPoster, JsonResponse, RequestsHttpClient
from apartment_prices.config import AccessibilityConfig, PoiCategoryConfig
from apartment_prices.geo_utils import buffer_bbox
from apartment_prices.overpass_utils import OverpassPacer
from apartment_prices.pedestrian_network import PedestrianRouter


LOGGER = logging.getLogger(__name__)


@dataclass(frozen=True)
class AccessibilityData:
    """Hold downloaded points of interest, the pedestrian network and failed categories."""

    pois: dict[str, gpd.GeoDataFrame]
    walk_network: gpd.GeoDataFrame
    unavailable: frozenset[str] = frozenset()


class AccessibilitySource(Protocol):
    """Define the download seam used to inject fake accessibility data."""

    def download(self, bbox: tuple[float, float, float, float]) -> AccessibilityData:
        """Return POI geometries and the pedestrian network for the area."""
        ...


@dataclass
class OsmPoiSource:
    """Download POI geometries and the pedestrian network from Overpass."""

    config: AccessibilityConfig
    http_client: HttpPoster = field(default_factory=RequestsHttpClient, repr=False)

    @property
    def _pacer(self) -> OverpassPacer:
        """Return the configured Overpass pacing and retry helper."""
        return OverpassPacer(
            self.config.request_pause_s,
            self.config.retry_backoff_s,
            self.config.retry_statuses,
        )

    def _query(self, filters: tuple[str, ...], bbox: tuple[float, float, float, float]) -> str:
        """Build one Overpass query for all filters inside the area bbox."""
        lat_min, lon_min, lat_max, lon_max = bbox
        area = f"({lat_min},{lon_min},{lat_max},{lon_max})"
        clauses = "".join(f"{flt}{area};" for flt in filters)
        return f"[out:json][timeout:{self.config.request_timeout_s}];({clauses});out body geom;"

    def _endpoints(self) -> tuple[str, ...]:
        """Return the primary and fallback Overpass endpoints without duplicates."""
        return tuple(dict.fromkeys((self.config.overpass_url, *self.config.fallback_urls)))

    def _pause(self) -> None:
        """Wait between Overpass requests to respect the public rate limit."""
        self._pacer.pause()

    def _elements(
        self, filters: tuple[str, ...], bbox: tuple[float, float, float, float]
    ) -> list[object] | None:
        """Return Overpass elements, or None when every endpoint fails."""
        query = self._query(filters, bbox).encode("utf-8")
        for url in self._endpoints():
            try:
                response = cast(
                    JsonResponse,
                    self.http_client.post(url, query, self.config.http_timeout_s),
                )
                payload = response.json()
                if not isinstance(payload, dict):
                    raise ValueError("Overpass response is not a JSON object")
                elements = payload.get("elements") or []
                elements = elements if isinstance(elements, list) else []
                LOGGER.info(
                    "Overpass POI query succeeded via %s: %s elements",
                    url,
                    len(elements),
                )
                return elements
            except (requests.RequestException, ValueError) as exc:
                LOGGER.warning("Overpass endpoint %s failed: %s", url, exc)
                self._pacer.backoff(exc)
        return None

    def _download_category(
        self, category: PoiCategoryConfig, bbox: tuple[float, float, float, float]
    ) -> tuple[gpd.GeoDataFrame, bool]:
        """Return one parsed category and whether every endpoint failed."""
        elements = self._elements(category.filters, bbox)
        if elements is None:
            return empty_frame(self.config.source_crs), True
        geometries = [
            geometry
            for element in elements
            if (geometry := element_geometry(element, category.geometry_kind)) is not None
        ]
        LOGGER.info(
            "Downloaded POI category %s: %s geometries", category.name, len(geometries)
        )
        return geometry_frame(geometries, self.config.source_crs), False

    def download_category(
        self, category: PoiCategoryConfig, bbox: tuple[float, float, float, float]
    ) -> gpd.GeoDataFrame:
        """Download one POI category and parse its geometries."""
        return self._download_category(category, bbox)[0]

    def download_walk_network(
        self, bbox: tuple[float, float, float, float]
    ) -> gpd.GeoDataFrame:
        """Download walkable ways with their node identifiers."""
        empty = gpd.GeoDataFrame(
            columns=["nodes", "geometry"], geometry="geometry", crs=self.config.source_crs
        )
        elements = self._elements(self.config.walk_network_filters, bbox)
        if elements is None:
            return empty
        records: list[dict[str, object]] = []
        for element in elements:
            if not isinstance(element, dict) or element.get("type") != "way":
                continue
            node_ids = element.get("nodes") or []
            coordinates = overpass_coordinates(element.get("geometry"))
            if len(node_ids) != len(coordinates) or len(coordinates) < 2:
                continue
            records.append(
                {
                    "nodes": [int(node) for node in node_ids],
                    "geometry": LineString(coordinates),
                }
            )
        LOGGER.info("Downloaded OSM walk network: %s ways", len(records))
        if not records:
            return empty
        return gpd.GeoDataFrame(
            records, columns=["nodes", "geometry"], geometry="geometry", crs=self.config.source_crs
        )

    def download(self, bbox: tuple[float, float, float, float]) -> AccessibilityData:
        """Download every configured POI category and the pedestrian network."""
        bbox = buffer_bbox(
            bbox,
            self.config.bbox_buffer_m,
            self.config.source_crs,
            self.config.target_crs,
        )
        pois: dict[str, gpd.GeoDataFrame] = {}
        unavailable: set[str] = set()
        for category in self.config.categories:
            frame, failed = self._download_category(category, bbox)
            pois[category.name] = frame
            if failed:
                unavailable.add(category.name)
            self._pause()
        return AccessibilityData(
            pois=pois,
            walk_network=self.download_walk_network(bbox),
            unavailable=frozenset(unavailable),
        )


@dataclass
class AccessibilityExtractor:
    """Derive distance-to-amenity and walking features for every flat."""

    config: AccessibilityConfig

    def _nearest_distance(
        self, flats: gpd.GeoDataFrame, pois: gpd.GeoDataFrame
    ) -> pd.Series:
        """Return the straight-line distance from each flat to the nearest POI."""
        missing = pd.Series(float("nan"), index=flats.index, dtype="float64")
        if pois.empty or pois.crs is None:
            return missing
        target = gpd.GeoDataFrame(
            {"position": range(len(flats))},
            geometry=flats.geometry.values,
            crs=flats.crs,
        )
        source = pois.to_crs(flats.crs)
        joined = gpd.sjoin_nearest(
            target, source[["geometry"]], how="left", distance_col="distance"
        )
        joined = joined.drop_duplicates(subset="position").set_index("position")
        return joined["distance"].reindex(range(len(flats))).set_axis(flats.index)

    def _walk_score(
        self,
        flats: gpd.GeoDataFrame,
        distances: dict[str, pd.Series],
        unavailable: frozenset[str],
    ) -> pd.Series:
        """Count amenity categories within the configured walk time, or return null on outage."""
        if any(name in unavailable for name in self.config.walk_score_categories):
            return pd.Series(float("nan"), index=flats.index, dtype="float64")
        radius = self.config.metres_per_minute * self.config.walk_score_minutes
        score = pd.Series(0, index=flats.index, dtype="int64")
        for name in self.config.walk_score_categories:
            distance = distances.get(name)
            if distance is not None:
                score += distance.le(radius).fillna(False).astype(int)
        return score

    def extract(
        self, flats: gpd.GeoDataFrame, data: AccessibilityData
    ) -> pd.DataFrame:
        """Return one feature column per accessibility and environment distance."""
        flats = flats.to_crs(self.config.target_crs)
        names = self.config.output_columns
        features: dict[str, pd.Series] = {}

        centre = gpd.GeoSeries(
            [Point(self.config.centre_lon, self.config.centre_lat)],
            crs=self.config.source_crs,
        ).to_crs(self.config.target_crs).iloc[0]
        features[names["centre_distance"]] = flats.geometry.distance(centre)

        distances: dict[str, pd.Series] = {}
        for category in self.config.categories:
            distance = self._nearest_distance(
                flats,
                data.pois.get(category.name, empty_frame(self.config.source_crs)),
            )
            distances[category.name] = distance
            features[category.output_column] = distance

        features[names["walk_score"]] = self._walk_score(
            flats, distances, data.unavailable
        )

        metro = data.pois.get(
            self.config.metro_category, empty_frame(self.config.source_crs)
        )
        walk_distance, walk_time = PedestrianRouter(self.config).metro_walk(
            flats, data.walk_network, metro
        )
        features[names["metro_walk_distance"]] = walk_distance
        features[names["metro_walk_time"]] = walk_time
        return pd.DataFrame(features, index=flats.index)
