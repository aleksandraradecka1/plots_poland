"""Resolve building floor counts from cadastral and OSM sources."""

from collections.abc import Iterable
from dataclasses import dataclass, field
from itertools import combinations
import io
import logging
import time
from typing import Protocol, cast

import geopandas as gpd
import pandas as pd
import requests
from shapely.geometry import Polygon

from apartment_prices.building_utils import extract_building_key
from apartment_prices.config import CadastreConfig, FlatFeatureConfig, FeaturesConfig, OsmConfig
from apartment_prices.overpass_utils import OverpassPacer


USER_AGENT = "plots-poland-flat-features/1.0 (flat price research pipeline)"
LOGGER = logging.getLogger(__name__)


def _is_service_exception(body: bytes) -> bool:
    """Detect an OWS exception document returned with an HTTP 200 response."""
    return b"exceptionreport" in body[:2000].lower()


def _decode_bytes(value: object) -> object:
    """Decode byte-like values returned by the WFS into text."""
    if hasattr(value, "decode"):
        return bytes(value).decode("utf-8", errors="replace")
    return value


def _empty_cadastral(config: CadastreConfig) -> gpd.GeoDataFrame:
    """Return an empty building frame with the expected cadastral columns."""
    return gpd.GeoDataFrame(
        {config.building_id_attribute: [], config.floors_attribute: []},
        geometry=[],
        crs=config.target_crs,
    )


class HttpGetter(Protocol):
    """Define the GET seam used to inject fake WFS responses."""

    def get(self, url: str, params: dict[str, object], timeout: int) -> object:
        """Return an HTTP response for a GET request."""
        ...


class HttpPoster(Protocol):
    """Define the POST seam used to inject fake Overpass responses."""

    def post(self, url: str, data: bytes, timeout: int) -> object:
        """Return an HTTP response for a POST request."""
        ...


@dataclass
class RequestsHttpClient:
    """Issue HTTP requests through the requests library."""

    def get(self, url: str, params: dict[str, object], timeout: int) -> object:
        """Return a checked GET response from the given URL."""
        response = requests.get(
            url, params=params, timeout=timeout, headers={"User-Agent": USER_AGENT}
        )
        response.raise_for_status()
        return response

    def post(self, url: str, data: bytes, timeout: int) -> object:
        """Return a checked POST response from the given URL."""
        response = requests.post(
            url,
            data=data,
            timeout=timeout,
            headers={"User-Agent": USER_AGENT, "Accept": "application/json"},
        )
        response.raise_for_status()
        return response


class ContentResponse(Protocol):
    """Define the response seam exposing raw response bytes."""

    @property
    def content(self) -> bytes:
        """Return the response body as bytes."""
        ...


class JsonResponse(Protocol):
    """Define the response seam exposing decoded JSON."""

    def json(self) -> dict[str, object]:
        """Return the response body as parsed JSON."""
        ...


@dataclass
class CadastralFloorSource:
    """Download cadastral building floors and the BDOT10k snapshot date."""

    config: CadastreConfig
    features: FeaturesConfig
    http_client: HttpGetter = field(default_factory=RequestsHttpClient, repr=False)

    def snapshot_date(self) -> str:
        """Return the BDOT10k update date for the configured county."""
        try:
            response = cast(
                ContentResponse,
                self.http_client.get(
                    url=self.config.bdot_metadata_url,
                    params={
                        "service": "WFS",
                        "version": self.config.wfs_version,
                        "request": "GetFeature",
                        "typeNames": self.config.bdot_metadata_layer,
                    },
                    timeout=self.config.request_timeout_s,
                ),
            )
        except requests.RequestException as exc:
            LOGGER.warning("Could not download the BDOT10k snapshot date: %s", exc)
            return ""
        if _is_service_exception(response.content):
            LOGGER.warning("BDOT10k metadata service returned an exception document")
            return ""
        try:
            counties = gpd.read_file(io.BytesIO(response.content))
        except Exception as exc:
            LOGGER.warning("Could not read the BDOT10k snapshot response: %s", exc)
            return ""
        county = counties[counties["TERYT"].astype(str) == self.config.county_teryt]
        if county.empty:
            return ""
        updated = pd.to_datetime(county[self.config.snapshot_attribute].iloc[0], errors="coerce")
        if pd.isna(updated):
            return ""
        snapshot = str(updated.date())
        LOGGER.info("Downloaded BDOT10k snapshot date %s", snapshot)
        return snapshot

    def _page(self, page: int, bbox: tuple[float, float, float, float]) -> gpd.GeoDataFrame | None:
        """Return one cadastral WFS page, retrying transient failures."""
        lat_min, lon_min, lat_max, lon_max = bbox
        start_index = page * self.config.page_size
        for attempt in range(max(1, self.config.request_retries)):
            try:
                response = cast(
                    ContentResponse,
                    self.http_client.get(
                        url=self.config.wfs_url,
                        params={
                            "service": "WFS",
                            "version": self.config.wfs_version,
                            "request": "GetFeature",
                            "typeNames": self.config.layer,
                            "srsName": self.config.target_crs,
                            "bbox": f"{lat_min},{lon_min},{lat_max},{lon_max},EPSG:4326",
                            "count": self.config.page_size,
                            "startIndex": start_index,
                        },
                        timeout=self.config.request_timeout_s,
                    ),
                )
                if _is_service_exception(response.content):
                    raise ValueError("cadastral WFS returned an exception document")
                return gpd.read_file(io.BytesIO(response.content))
            except Exception as exc:
                LOGGER.warning(
                    "Cadastral page %s attempt %s failed: %s", page, attempt + 1, exc
                )
                if attempt + 1 < self.config.request_retries:
                    time.sleep(self.config.retry_backoff_s)
        return None

    def download(self, bbox: tuple[float, float, float, float]) -> gpd.GeoDataFrame:
        """Download all cadastral building floor counts for the area bbox."""
        frames: list[gpd.GeoDataFrame] = []
        for page in range(self.config.max_pages):
            page_frame = self._page(page, bbox)
            if page_frame is None:
                LOGGER.warning("Cadastral page %s unavailable; using collected buildings", page)
                break
            if page_frame.empty:
                break
            LOGGER.info("Cadastral page %s: %s buildings", page, len(page_frame))
            frames.append(page_frame)
            if len(page_frame) < self.config.page_size:
                break
        if not frames:
            return _empty_cadastral(self.config)
        buildings = gpd.GeoDataFrame(
            pd.concat(frames, ignore_index=True),
            geometry="geometry",
            crs=self.config.target_crs,
        )
        LOGGER.info(
            "Downloaded %s cadastral buildings from %s WFS pages",
            len(buildings),
            len(frames),
        )
        if self.config.floors_attribute not in buildings.columns:
            return _empty_cadastral(self.config)
        buildings[self.config.floors_attribute] = pd.to_numeric(
            buildings[self.config.floors_attribute], errors="coerce"
        )
        for column in buildings.columns:
            if column == buildings.geometry.name:
                continue
            if buildings[column].dtype == object:
                buildings[column] = buildings[column].map(_decode_bytes)
        return buildings.drop_duplicates(
            subset=[self.config.building_id_attribute], keep="last"
        )


class _DisjointSet:
    """Group OSM ways that belong to the same physical building."""

    def __init__(self, values: Iterable[int]) -> None:
        self.parent = {value: value for value in values}

    def find(self, value: int) -> int:
        """Return the root of the given way."""
        parent = self.parent.setdefault(value, value)
        while parent != self.parent[parent]:
            self.parent[parent] = self.parent[self.parent[parent]]
            parent = self.parent[parent]
        return parent

    def union(self, left: int, right: int) -> None:
        """Merge the groups containing two ways."""
        left_root = self.find(left)
        right_root = self.find(right)
        if left_root != right_root:
            self.parent[right_root] = left_root


def _parse_osm_elements(
    elements: list[object], levels_tag: str
) -> tuple[list[dict[str, object]], dict[int, list[int]], list[list[int]]]:
    """Extract floor-tagged ways and the links between building parts."""
    records: list[dict[str, object]] = []
    nodes: dict[int, list[int]] = {}
    relations: list[list[int]] = []
    for element in elements:
        if not isinstance(element, dict):
            continue
        element_type = element.get("type")
        element_id = element.get("id")
        if element_id is None:
            continue
        if element_type == "way":
            coordinates = element.get("geometry") or []
            if len(coordinates) < 3:
                continue
            floors = pd.to_numeric(
                (element.get("tags") or {}).get(levels_tag), errors="coerce"
            )
            if pd.isna(floors):
                continue
            way_id = int(element_id)
            records.append(
                {
                    "id": way_id,
                    "osm_floor_count": float(floors),
                    "osm_floor_date": str(element.get("timestamp", ""))[:10] or None,
                    "geometry": Polygon(
                        [(point["lon"], point["lat"]) for point in coordinates]
                    ),
                }
            )
            for node in element.get("nodes") or []:
                nodes.setdefault(int(node), []).append(way_id)
        elif element_type == "relation":
            members = [
                int(member["ref"])
                for member in element.get("members") or []
                if member.get("type") == "way" and "ref" in member
            ]
            if members:
                relations.append(members)
    return records, nodes, relations


def _aggregate_osm_parts(
    records: list[dict[str, object]],
    nodes: dict[int, list[int]],
    relations: list[list[int]],
    min_shared_nodes: int,
) -> list[dict[str, object]]:
    """Apply the tallest part's floors to every part of the same building."""
    groups = _DisjointSet(record["id"] for record in records)  # type: ignore[arg-type]
    shared: dict[tuple[int, int], int] = {}
    for way_ids in nodes.values():
        for left, right in combinations(sorted(set(way_ids)), 2):
            shared[(left, right)] = shared.get((left, right), 0) + 1
    for (left, right), count in shared.items():
        if count >= min_shared_nodes:
            groups.union(left, right)
    for member_ids in relations:
        present = [way_id for way_id in member_ids if way_id in groups.parent]
        for way_id in present[1:]:
            groups.union(present[0], way_id)

    grouped: dict[int, list[dict[str, object]]] = {}
    for record in records:
        grouped.setdefault(groups.find(int(record["id"])), []).append(record)

    aggregated: list[dict[str, object]] = []
    for members in grouped.values():
        best = max(
            members,
            key=lambda record: (
                float(record["osm_floor_count"]),  # type: ignore[arg-type]
                str(record["osm_floor_date"] or ""),
            ),
        )
        for member in members:
            aggregated.append(
                {
                    **member,
                    "osm_floor_count": best["osm_floor_count"],
                    "osm_floor_date": best["osm_floor_date"],
                }
            )
    return aggregated


@dataclass
class OsmFloorSource:
    """Download OSM building polygons with their floor counts and edit dates."""

    config: OsmConfig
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
        """Build an Overpass query for one bbox tile of floor-tagged buildings."""
        lat_min, lon_min, lat_max, lon_max = bbox
        return (
            f"[out:json][timeout:{self.config.request_timeout_s}];"
            "("
            f'way["building"]["{self.config.levels_tag}"]'
            f"({lat_min},{lon_min},{lat_max},{lon_max});"
            f'way["building:part"]["{self.config.levels_tag}"]'
            f"({lat_min},{lon_min},{lat_max},{lon_max});"
            f'relation["building"]["{self.config.levels_tag}"]'
            f"({lat_min},{lon_min},{lat_max},{lon_max});"
            f'relation["building:part"]["{self.config.levels_tag}"]'
            f"({lat_min},{lon_min},{lat_max},{lon_max});"
            ");out meta geom;"
        )

    def _empty(self) -> gpd.GeoDataFrame:
        """Return an empty OSM frame with the expected columns."""
        return gpd.GeoDataFrame(
            columns=["osm_floor_count", "osm_floor_date", "geometry"],
            geometry="geometry",
            crs=self.config.source_crs,
        )

    def _tiles(self, bbox: tuple[float, float, float, float]) -> list[tuple[float, float, float, float]]:
        """Split the area bbox into smaller Overpass queries."""
        lat_min, lon_min, lat_max, lon_max = bbox
        divisions = max(1, self.config.tile_divisions)
        lat_step = (lat_max - lat_min) / divisions
        lon_step = (lon_max - lon_min) / divisions
        return [
            (
                lat_min + row * lat_step,
                lon_min + col * lon_step,
                lat_min + (row + 1) * lat_step,
                lon_min + (col + 1) * lon_step,
            )
            for row in range(divisions)
            for col in range(divisions)
        ]

    def _download_tile(
        self,
        bbox: tuple[float, float, float, float],
        pacer: OverpassPacer,
    ) -> tuple[list[object], Exception | None]:
        """Return one tile's OSM elements, or the last endpoint error."""
        query = self._query(bbox).encode("utf-8")
        last_error: Exception | None = None
        endpoints = tuple(dict.fromkeys((self.config.overpass_url, *self.config.fallback_urls)))
        for url in endpoints[: max(1, self.config.max_endpoints_per_tile)]:
            try:
                response = cast(
                    JsonResponse,
                    self.http_client.post(
                        url=url,
                        data=query,
                        timeout=self.config.http_timeout_s,
                    ),
                )
                candidate = response.json()
                if not isinstance(candidate, dict):
                    raise ValueError("Overpass response is not a JSON object")
                elements = candidate.get("elements") or []
                elements = elements if isinstance(elements, list) else []
                LOGGER.info(
                    "Overpass tile succeeded via %s: %s elements", url, len(elements)
                )
                return elements, None
            except (requests.RequestException, ValueError) as exc:
                last_error = exc
                LOGGER.warning("Overpass endpoint %s failed: %s", url, exc)
                pacer.backoff(exc)
        return [], last_error

    def download(self, bbox: tuple[float, float, float, float]) -> gpd.GeoDataFrame:
        """Query Overpass tile by tile and return OSM floors with edit dates."""
        pacer = self._pacer
        elements: list[object] = []
        seen: set[tuple[object, object]] = set()
        failed_tiles = 0
        tiles = self._tiles(bbox)
        for tile in tiles:
            tile_elements, error = self._download_tile(tile, pacer)
            if error is not None:
                failed_tiles += 1
                LOGGER.warning("OSM tile %s failed: %s", tile, error)
                continue
            for element in tile_elements:
                if not isinstance(element, dict) or element.get("id") is None:
                    continue
                key = (element.get("type"), element.get("id"))
                if key in seen:
                    continue
                seen.add(key)
                elements.append(element)
            pacer.pause()
        if failed_tiles:
            LOGGER.warning(
                "OSM floors incomplete: %s of %s tiles failed", failed_tiles, len(tiles)
            )
        if not elements:
            LOGGER.warning("No OSM floor data available after %s failed tiles", failed_tiles)
            return self._empty()

        parsed, nodes, relations = _parse_osm_elements(elements, self.config.levels_tag)
        records = _aggregate_osm_parts(
            parsed, nodes, relations, self.config.min_shared_nodes
        )
        LOGGER.info(
            "Downloaded OSM floors: %s elements from %s tiles -> %s buildings",
            len(elements),
            len(tiles) - failed_tiles,
            len(records),
        )
        if not records:
            return self._empty()
        return gpd.GeoDataFrame(
            records,
            columns=["osm_floor_count", "osm_floor_date", "geometry"],
            geometry="geometry",
            crs=self.config.source_crs,
        )


@dataclass
class BuildingFloorResolver:
    """Attach the fresher available building floor count to each flat."""

    config: FlatFeatureConfig

    def _osm_floats(self, flats: gpd.GeoDataFrame, osm: gpd.GeoDataFrame) -> tuple[pd.Series, pd.Series]:
        """Join flat points to OSM polygons and return floor counts and dates."""
        left = gpd.GeoDataFrame(
            {"position": range(len(flats)), "geometry": flats.geometry.values},
            index=range(len(flats)),
            crs=flats.crs,
        )
        if osm.empty:
            empty = pd.Series(float("nan"), index=range(len(flats)))
            return empty, pd.Series(None, index=range(len(flats)))

        osm_buildings = osm.to_crs(flats.crs)
        columns = ["osm_floor_count", "osm_floor_date", "geometry"]
        within = gpd.sjoin(
            left, osm_buildings[columns], predicate="within", how="inner"
        )
        within = within.drop_duplicates(subset="position").set_index("position")
        unmatched = left[~left["position"].isin(within.index)]
        nearest = gpd.sjoin_nearest(
            unmatched,
            osm_buildings[columns],
            max_distance=self.config.osm.match_distance_m,
            how="inner",
        )
        nearest = nearest.drop_duplicates(subset="position").set_index("position")
        joined = pd.concat([within, nearest]).sort_index()
        floors = joined["osm_floor_count"].reindex(range(len(flats)))
        dates = joined["osm_floor_date"].reindex(range(len(flats)))
        return floors, dates

    def resolve(
        self,
        flats: gpd.GeoDataFrame,
        cadastre: gpd.GeoDataFrame,
        osm: gpd.GeoDataFrame,
        snapshot_date: str,
    ) -> pd.DataFrame:
        """Return resolved floor count, source and date for every flat."""
        features = self.config.features
        names = features.output_columns
        keys = flats[features.local_id_column].map(
            lambda value: extract_building_key(value, features.building_key_pattern)
        )
        cadastre_floors = pd.to_numeric(
            cadastre.set_index(self.config.cadastre.building_id_attribute)[
                self.config.cadastre.floors_attribute
            ],
            errors="coerce",
        )
        cadastral = keys.map(cadastre_floors).astype(float)
        cadastral = cadastral.where(
            cadastral.between(features.min_building_floors, features.max_building_floors)
        )
        osm_floors, osm_dates = self._osm_floats(flats, osm)
        osm_floors = osm_floors.set_axis(flats.index).astype(float)
        osm_dates = osm_dates.set_axis(flats.index)

        cadastre_date = pd.Series(
            snapshot_date or None, index=flats.index, dtype="object"
        ).where(cadastral.notna())
        osm_valid = osm_floors.between(
            features.min_building_floors, features.max_building_floors
        )
        osm_dates = osm_dates.where(osm_valid)

        c_date = pd.to_datetime(cadastre_date, errors="coerce")
        o_date = pd.to_datetime(osm_dates, errors="coerce")
        use_osm = osm_floors.notna() & (
            cadastral.isna() | (o_date > c_date)
        )
        floors = cadastral.where(~use_osm, osm_floors)
        sources = pd.Series("cadastre", index=flats.index, dtype="object").where(
            cadastral.notna(), None
        )
        sources = sources.where(~use_osm, "osm")
        dates = cadastre_date.where(cadastral.notna(), None)
        dates = dates.where(~use_osm, osm_dates)

        return pd.DataFrame(
            {
                names["building_floor_count"]: floors,
                names["building_floor_source"]: sources,
                names["building_floor_date"]: dates,
            },
            index=flats.index,
        )
