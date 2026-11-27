"""Test OpenStreetMap accessibility downloads and distance features."""

import math
from dataclasses import replace
from pathlib import Path

import geopandas as gpd
import pandas as pd
import pytest
import requests
from shapely.geometry import LineString, Point

from apartment_prices.accessibility_features import (
    AccessibilityData,
    AccessibilityExtractor,
    OsmPoiSource,
)
from apartment_prices.config import AccessibilityConfig, FlatFeatureConfig, load_config
from apartment_prices.geo_utils import buffer_bbox


@pytest.fixture
def config() -> FlatFeatureConfig:
    """Load the repository feature configuration."""
    return load_config(Path("config/flat_features_config.yaml"))


@pytest.fixture
def source_config(config: FlatFeatureConfig) -> AccessibilityConfig:
    """Return accessibility settings without the inter-request pause."""
    return replace(config.accessibility, request_pause_s=0.0)


def _empty_network(crs: str = "EPSG:2180") -> gpd.GeoDataFrame:
    """Return an empty pedestrian network frame."""
    return gpd.GeoDataFrame(
        columns=["nodes", "geometry"], geometry="geometry", crs=crs
    )


def _flats() -> gpd.GeoDataFrame:
    """Return two flats on a metric grid."""
    return gpd.GeoDataFrame(
        {"geometry": [Point(0, 0), Point(1000, 0)]}, crs="EPSG:2180"
    )


def test_extracts_nearest_distances_and_walk_score(config: FlatFeatureConfig) -> None:
    """Return straight-line distances and count reachable amenities."""
    flats = _flats()
    metro = gpd.GeoDataFrame({"geometry": [Point(300, 0)]}, crs="EPSG:2180")
    park = gpd.GeoDataFrame({"geometry": [Point(0, 1000)]}, crs="EPSG:2180")
    data = AccessibilityData(
        pois={"metro_station": metro, "park": park},
        walk_network=_empty_network(),
    )

    features = AccessibilityExtractor(config.accessibility).extract(flats, data)

    assert features["metro_station_distance_m"].tolist() == [300.0, 700.0]
    assert features["park_distance_m"].iloc[0] == pytest.approx(1000.0)
    assert features["park_distance_m"].iloc[1] == pytest.approx(math.hypot(1000, 1000))
    assert features["walkability_score"].tolist() == [2, 1]
    assert features["centre_distance_m"].notna().all()
    assert pd.isna(features["river_distance_m"]).all()
    assert pd.isna(features["metro_walk_distance_m"]).all()
    assert pd.isna(features["metro_walk_time_min"]).all()


def test_routes_walking_distance_and_time_to_nearest_metro(
    config: FlatFeatureConfig,
) -> None:
    """Include the access gap between each point and its nearest network node."""
    accessibility = replace(
        config.accessibility,
        source_crs="EPSG:2180",
        target_crs="EPSG:2180",
        walking_speed_kmh=6.0,
    )
    config = replace(config, accessibility=accessibility)
    network = gpd.GeoDataFrame(
        {
            "nodes": [[1, 2], [2, 3]],
            "geometry": [
                LineString([(0, 0), (100, 0)]),
                LineString([(100, 0), (200, 0)]),
            ],
        },
        crs="EPSG:2180",
    )
    metro = gpd.GeoDataFrame({"geometry": [Point(0, 0)]}, crs="EPSG:2180")
    flats = gpd.GeoDataFrame(
        {"geometry": [Point(60, 0), Point(250, 0)]}, crs="EPSG:2180"
    )

    features = AccessibilityExtractor(config.accessibility).extract(
        flats, AccessibilityData(pois={"metro_station": metro}, walk_network=network)
    )

    assert features["metro_walk_distance_m"].tolist() == pytest.approx([140.0, 250.0])
    assert features["metro_walk_time_min"].tolist() == pytest.approx([1.4, 2.5])


def test_walking_returns_null_beyond_max_snap_distance(
    config: FlatFeatureConfig,
) -> None:
    """Return null walking features when a flat is too far from the foot network."""
    accessibility = replace(
        config.accessibility,
        source_crs="EPSG:2180",
        target_crs="EPSG:2180",
        max_snap_distance_m=100.0,
    )
    network = gpd.GeoDataFrame(
        {
            "nodes": [[1, 2]],
            "geometry": [LineString([(0, 0), (100, 0)])],
        },
        crs="EPSG:2180",
    )
    metro = gpd.GeoDataFrame({"geometry": [Point(0, 0)]}, crs="EPSG:2180")
    flats = gpd.GeoDataFrame({"geometry": [Point(500, 0)]}, crs="EPSG:2180")

    features = AccessibilityExtractor(accessibility).extract(
        flats, AccessibilityData(pois={"metro_station": metro}, walk_network=network)
    )

    assert pd.isna(features["metro_walk_distance_m"]).all()
    assert pd.isna(features["metro_walk_time_min"]).all()


def test_poi_source_builds_bbox_query_and_parses_geometries(
    source_config: AccessibilityConfig,
) -> None:
    """Build an Overpass bbox query and parse node, way and relation geometries."""
    payload = {
        "elements": [
            {"type": "node", "id": 1, "lat": 52.0, "lon": 21.0},
            {
                "type": "way",
                "id": 2,
                "nodes": [10, 11, 12, 10],
                "geometry": [
                    {"lat": 52.0, "lon": 21.0},
                    {"lat": 52.0, "lon": 21.001},
                    {"lat": 52.001, "lon": 21.001},
                    {"lat": 52.0, "lon": 21.0},
                ],
            },
            {
                "type": "relation",
                "id": 3,
                "members": [
                    {
                        "type": "way",
                        "geometry": [
                            {"lat": 52.0, "lon": 21.0},
                            {"lat": 52.0, "lon": 21.001},
                            {"lat": 52.001, "lon": 21.001},
                            {"lat": 52.0, "lon": 21.0},
                        ],
                    }
                ],
            },
        ]
    }

    class FakeHttp:
        """Return a prepared Overpass payload."""

        def __init__(self) -> None:
            self.calls: list[bytes] = []

        def post(self, url: str, data: bytes, timeout: int) -> object:
            """Record the query and return the prepared payload."""
            self.calls.append(data)
            return type("Response", (), {"json": lambda self: payload})()

    http = FakeHttp()
    source = OsmPoiSource(source_config, http_client=http)
    metro = next(
        category
        for category in source_config.categories
        if category.name == "metro_station"
    )
    park = next(
        category
        for category in source_config.categories
        if category.name == "park"
    )

    metro_frame = source.download_category(metro, (52.0, 21.0, 52.1, 21.1))
    park_frame = source.download_category(park, (52.0, 21.0, 52.1, 21.1))

    assert b"52.0,21.0,52.1,21.1" in http.calls[0]
    assert b'nwr["station"="subway"]' in http.calls[0]
    assert len(metro_frame) == 3
    assert len(park_frame) == 3
    assert "Polygon" in park_frame.geometry.geom_type.tolist()


def test_poi_source_keeps_walk_network_node_ids(
    source_config: AccessibilityConfig,
) -> None:
    """Keep the OSM node identifiers needed to build the foot graph."""
    payload = {
        "elements": [
            {
                "type": "way",
                "id": 7,
                "nodes": [1, 2],
                "geometry": [
                    {"lat": 52.0, "lon": 21.0},
                    {"lat": 52.0, "lon": 21.001},
                ],
            }
        ]
    }

    class FakeHttp:
        """Return a prepared walk-network way."""

        def post(self, url: str, data: bytes, timeout: int) -> object:
            """Return the prepared payload."""
            return type("Response", (), {"json": lambda self: payload})()

    network = OsmPoiSource(
        source_config, http_client=FakeHttp()
    ).download_walk_network((52.0, 21.0, 52.1, 21.1))

    assert network["nodes"].tolist() == [[1, 2]]
    assert network.geometry.iloc[0].geom_type == "LineString"
    assert network.crs.to_epsg() == 4326


def test_poi_source_downloads_every_category_and_network(
    source_config: AccessibilityConfig,
) -> None:
    """Request every configured category plus the walk network."""
    class FakeHttp:
        """Return an empty Overpass payload."""

        def __init__(self) -> None:
            self.calls = 0

        def post(self, url: str, data: bytes, timeout: int) -> object:
            """Count the request and return no elements."""
            self.calls += 1
            return type("Response", (), {"json": lambda self: {"elements": []}})()

    http = FakeHttp()
    data = OsmPoiSource(source_config, http_client=http).download(
        (52.0, 21.0, 52.1, 21.1)
    )

    assert http.calls == len(source_config.categories) + 1
    assert set(data.pois) == {
        category.name for category in source_config.categories
    }
    assert data.walk_network.empty
    assert not data.unavailable


def test_poi_source_buffers_the_requested_bbox(
    source_config: AccessibilityConfig,
) -> None:
    """Expand the download bbox so boundary flats keep nearby features."""

    class FakeHttp:
        """Record the Overpass query."""

        def __init__(self) -> None:
            self.calls: list[bytes] = []

        def post(self, url: str, data: bytes, timeout: int) -> object:
            """Record the query and return no elements."""
            self.calls.append(data)
            return type("Response", (), {"json": lambda self: {"elements": []}})()

    http = FakeHttp()
    OsmPoiSource(
        replace(source_config, bbox_buffer_m=2000.0), http_client=http
    ).download((52.0, 21.0, 52.1, 21.1))

    assert b"(52.0,21.0,52.1,21.1)" not in http.calls[0]
    lat_min, lon_min, lat_max, lon_max = buffer_bbox(
        (52.0, 21.0, 52.1, 21.1), 2000.0, "EPSG:4326", "EPSG:2180"
    )
    assert lat_min < 52.0
    assert lon_min < 21.0
    assert lat_max > 52.1
    assert lon_max > 21.1


def test_poi_source_retries_fallback_endpoint(
    source_config: AccessibilityConfig,
) -> None:
    """Fall back to the next Overpass endpoint after a failure."""
    urls: list[str] = []

    class FakeHttp:
        """Fail the first endpoint and succeed on the fallback."""

        def post(self, url: str, data: bytes, timeout: int) -> object:
            """Record calls and return an empty payload on the second call."""
            urls.append(url)
            if len(urls) == 1:
                raise requests.HTTPError("502 Bad Gateway")
            return type("Response", (), {"json": lambda self: {"elements": []}})()

    category = source_config.categories[0]
    frame = OsmPoiSource(
        source_config, http_client=FakeHttp()
    ).download_category(category, (52.0, 21.0, 52.1, 21.1))

    endpoints = list(
        dict.fromkeys((source_config.overpass_url, *source_config.fallback_urls))
    )
    assert urls == endpoints[:2]
    assert frame.empty
    assert frame.crs.to_epsg() == 4326


def test_poi_source_uses_query_and_http_timeouts(
    source_config: AccessibilityConfig,
) -> None:
    """Send the Overpass timeout in the query and use the client timeout for HTTP."""
    captured: dict = {}

    class FakeHttp:
        """Capture the query body and client timeout."""

        def post(self, url: str, data: bytes, timeout: int) -> object:
            captured.update(data=data, timeout=timeout)
            return type("Response", (), {"json": lambda self: {"elements": []}})()

    OsmPoiSource(source_config, http_client=FakeHttp()).download_category(
        source_config.categories[0], (52.0, 21.0, 52.1, 21.1)
    )

    assert f"[timeout:{source_config.request_timeout_s}]".encode() in captured["data"]
    assert captured["timeout"] == source_config.http_timeout_s


def test_poi_source_returns_empty_when_all_endpoints_fail(
    source_config: AccessibilityConfig,
) -> None:
    """Mark every category unavailable when the Overpass outage is total."""

    class FakeHttp:
        """Fail every Overpass endpoint."""

        def post(self, url: str, data: bytes, timeout: int) -> object:
            """Simulate an Overpass outage."""
            raise requests.ConnectionError("offline")

    source = OsmPoiSource(source_config, http_client=FakeHttp())
    data = source.download((52.0, 21.0, 52.1, 21.1))

    assert source.download_category(
        source_config.categories[0], (52.0, 21.0, 52.1, 21.1)
    ).empty
    assert source.download_walk_network((52.0, 21.0, 52.1, 21.1)).empty
    assert data.unavailable == frozenset(
        category.name for category in source_config.categories
    )
    features = AccessibilityExtractor(source_config).extract(_flats(), data)
    assert pd.isna(features["walkability_score"]).all()
