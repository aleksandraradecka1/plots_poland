"""Derive street-class and traffic-proximity features from OpenStreetMap roads."""

from dataclasses import dataclass, field
import logging
from typing import Protocol, cast

import geopandas as gpd
import pandas as pd
import requests
from shapely.geometry import LineString

from apartment_prices.accessibility_utils import empty_frame, overpass_coordinates
from apartment_prices.building_floors import HttpPoster, JsonResponse, RequestsHttpClient
from apartment_prices.config import StreetConfig
from apartment_prices.geo_utils import buffer_bbox
from apartment_prices.overpass_utils import OverpassPacer


LOGGER = logging.getLogger(__name__)


@dataclass(frozen=True)
class StreetData:
    """Hold downloaded road geometries and whether the source was unavailable."""

    roads: gpd.GeoDataFrame
    unavailable: bool = False


class StreetSource(Protocol):
    """Define the download seam used to inject fake street data."""

    def download(self, bbox: tuple[float, float, float, float]) -> StreetData:
        """Return road geometries with highway classes for the area."""
        ...


@dataclass
class OsmStreetSource:
    """Download road geometries and highway tags from Overpass."""

    config: StreetConfig
    http_client: HttpPoster = field(default_factory=RequestsHttpClient, repr=False)

    @property
    def _pacer(self) -> OverpassPacer:
        """Return the configured Overpass pacing and retry helper."""
        return OverpassPacer(
            self.config.request_pause_s,
            self.config.retry_backoff_s,
            self.config.retry_statuses,
        )

    def _query(self, bbox: tuple[float, float, float, float]) -> str:
        """Build one Overpass query for all configured road filters."""
        lat_min, lon_min, lat_max, lon_max = bbox
        area = f"({lat_min},{lon_min},{lat_max},{lon_max})"
        clauses = "".join(f"{flt}{area};" for flt in self.config.road_filters)
        return f"[out:json][timeout:{self.config.request_timeout_s}];({clauses});out body geom;"

    def _endpoints(self) -> tuple[str, ...]:
        """Return the primary and fallback Overpass endpoints without duplicates."""
        return tuple(dict.fromkeys((self.config.overpass_url, *self.config.fallback_urls)))

    def _pause(self) -> None:
        """Wait between Overpass requests to respect the public rate limit."""
        self._pacer.pause()

    def _elements(self, bbox: tuple[float, float, float, float]) -> list[object] | None:
        """Return Overpass elements, or None when every endpoint fails."""
        query = self._query(bbox).encode("utf-8")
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
                    "Overpass street query succeeded via %s: %s elements",
                    url,
                    len(elements),
                )
                return elements
            except (requests.RequestException, ValueError) as exc:
                LOGGER.warning("Overpass endpoint %s failed: %s", url, exc)
                self._pacer.backoff(exc)
        return None

    def download(self, bbox: tuple[float, float, float, float]) -> StreetData:
        """Download road ways and keep their highway classification."""
        bbox = buffer_bbox(
            bbox,
            self.config.bbox_buffer_m,
            self.config.source_crs,
            self.config.target_crs,
        )
        elements = self._elements(bbox)
        self._pause()
        if elements is None:
            return StreetData(roads=self._empty_roads(), unavailable=True)

        records: list[dict[str, object]] = []
        for element in elements:
            if not isinstance(element, dict) or element.get("type") != "way":
                continue
            tags = element.get("tags")
            if not isinstance(tags, dict):
                continue
            highway = tags.get("highway")
            if highway is None:
                continue
            coordinates = overpass_coordinates(element.get("geometry"))
            if len(coordinates) < 2:
                continue
            records.append(
                {
                    "highway": str(highway),
                    "geometry": LineString(coordinates),
                }
            )

        LOGGER.info("Downloaded OSM roads: %s highway segments", len(records))
        if not records:
            return StreetData(roads=self._empty_roads(), unavailable=False)
        roads = gpd.GeoDataFrame(
            records,
            columns=["highway", "geometry"],
            geometry="geometry",
            crs=self.config.source_crs,
        )
        return StreetData(roads=roads, unavailable=False)

    def _empty_roads(self) -> gpd.GeoDataFrame:
        """Return an empty road frame with the expected columns."""
        frame = empty_frame(self.config.source_crs)
        frame["highway"] = pd.Series(dtype="object")
        return frame[["highway", "geometry"]]


@dataclass
class StreetFeatureExtractor:
    """Derive road-access and traffic-noise proxy features for every flat."""

    config: StreetConfig

    def _class_lookup(self) -> dict[str, str]:
        """Map raw OSM highway values to configured road-class labels."""
        lookup: dict[str, str] = {}
        for road_class in self.config.road_classes:
            for value in road_class.highway_values:
                lookup[value] = road_class.name
        return lookup

    def _nearest_road(
        self, flats: gpd.GeoDataFrame, roads: gpd.GeoDataFrame
    ) -> pd.DataFrame:
        """Return the nearest road distance and highway value for each flat."""
        columns = ["distance", "highway"]
        if roads.empty or roads.crs is None:
            return pd.DataFrame(
                {"distance": float("nan"), "highway": pd.NA},
                index=flats.index,
                columns=columns,
            )
        target = gpd.GeoDataFrame(
            {"position": range(len(flats))},
            geometry=flats.geometry.values,
            crs=flats.crs,
        )
        source = roads[["highway", "geometry"]].to_crs(flats.crs)
        joined = gpd.sjoin_nearest(
            target, source, how="left", distance_col="distance"
        )
        joined = joined.drop_duplicates(subset="position").set_index("position")
        joined = joined.reindex(range(len(flats)))
        return pd.DataFrame(
            {
                "distance": pd.to_numeric(joined["distance"], errors="coerce").values,
                "highway": joined["highway"].values,
            },
            index=flats.index,
            columns=columns,
        )

    def _nearest_distance(
        self, flats: gpd.GeoDataFrame, roads: gpd.GeoDataFrame
    ) -> pd.Series:
        """Return the straight-line distance from each flat to the nearest road."""
        missing = pd.Series(float("nan"), index=flats.index, dtype="float64")
        if roads.empty or roads.crs is None:
            return missing
        target = gpd.GeoDataFrame(
            {"position": range(len(flats))},
            geometry=flats.geometry.values,
            crs=flats.crs,
        )
        source = roads.to_crs(flats.crs)
        joined = gpd.sjoin_nearest(
            target, source[["geometry"]], how="left", distance_col="distance"
        )
        joined = joined.drop_duplicates(subset="position").set_index("position")
        return joined["distance"].reindex(range(len(flats))).set_axis(flats.index)

    def _major_road_count(
        self, flats: gpd.GeoDataFrame, major_roads: gpd.GeoDataFrame
    ) -> pd.Series:
        """Count major road segments within the configured buffer of each flat."""
        if major_roads.empty or major_roads.crs is None:
            return pd.Series(0, index=flats.index, dtype="int64")
        buffers = gpd.GeoDataFrame(
            {"position": range(len(flats))},
            geometry=flats.geometry.buffer(self.config.major_road_buffer_m).values,
            crs=flats.crs,
        )
        source = major_roads.to_crs(flats.crs)[["geometry"]]
        joined = gpd.sjoin(buffers, source, how="left", predicate="intersects")
        counts = joined.groupby("position")["index_right"].count()
        return counts.reindex(range(len(flats)), fill_value=0).set_axis(flats.index)

    def extract(self, flats: gpd.GeoDataFrame, data: StreetData) -> pd.DataFrame:
        """Return road-access and major-road proximity features."""
        flats = flats.to_crs(self.config.target_crs)
        names = self.config.output_columns
        empty_numeric = pd.Series(float("nan"), index=flats.index, dtype="float64")
        empty_class = pd.Series(pd.NA, index=flats.index, dtype="object")

        if data.unavailable:
            return pd.DataFrame(
                {
                    names["nearest_road_distance"]: empty_numeric,
                    names["nearest_road_class"]: empty_class,
                    names["nearest_major_road_distance"]: empty_numeric,
                    names["major_road_count_200m"]: pd.Series(
                        float("nan"), index=flats.index, dtype="float64"
                    ),
                },
                index=flats.index,
            )

        roads = data.roads
        nearest = self._nearest_road(flats, roads)
        lookup = self._class_lookup()
        road_class = nearest["highway"].map(lookup).fillna(nearest["highway"])

        major_values = set(self.config.major_road_classes)
        major_roads = roads[roads["highway"].isin(major_values)]
        major_distance = self._nearest_distance(flats, major_roads)
        major_count = self._major_road_count(flats, major_roads).astype("float64")

        return pd.DataFrame(
            {
                names["nearest_road_distance"]: pd.to_numeric(
                    nearest["distance"], errors="coerce"
                ),
                names["nearest_road_class"]: road_class.astype("object"),
                names["nearest_major_road_distance"]: major_distance,
                names["major_road_count_200m"]: major_count,
            },
            index=flats.index,
        )