import json
from dataclasses import replace
from pathlib import Path

import geopandas as gpd
import pandas as pd
import pytest
import requests
from shapely.geometry import Point, box

from apartment_prices.building_floors import (
    BuildingFloorResolver,
    CadastralFloorSource,
    OsmFloorSource,
    RequestsHttpClient,
)
from apartment_prices.config import load_config


@pytest.fixture
def config() -> object:
    loaded = load_config(Path("config/flat_features_config.yaml"))
    return replace(loaded, osm=replace(loaded.osm, tile_divisions=1))


def _flats() -> gpd.GeoDataFrame:
    return gpd.GeoDataFrame(
        {
            "lok_id_lokalu": [
                "146513_8.1079.10_BUD.1_LOK",
                "146513_8.1010.50_BUD.2_LOK",
                "146513_8.1106.3_BUD.3_LOK",
                "146513_8.1108.4_BUD.4_LOK",
                "146513_8.9999.9_BUD.5_LOK",
                "unknown",
            ],
            "geometry": [Point(100, 100), Point(200, 200), Point(300, 300), Point(500, 500), Point(700, 700), Point(900, 900)],
        },
        crs="EPSG:2180",
    )


def _cadastre_payload(rows: list[tuple[str, int]]) -> bytes:
    """Serialize building rows as a minimal GeoJSON WFS response."""
    return json.dumps(
        {
            "type": "FeatureCollection",
            "features": [
                {
                    "type": "Feature",
                    "geometry": None,
                    "properties": {
                        "ID_BUDYNKU": building_id,
                        "KONDYGNACJE_NADZIEMNE": floors,
                    },
                }
                for building_id, floors in rows
            ],
        }
    ).encode("utf-8")


def _osm_way(
    element_id: int,
    floors: int,
    timestamp: str,
    nodes: list[int],
    coordinates: list[tuple[float, float]],
) -> dict:
    """Build a minimal Overpass way response with geometry and shared nodes."""
    return {
        "type": "way",
        "id": element_id,
        "timestamp": timestamp,
        "tags": {"building": "yes", "building:levels": str(floors)},
        "nodes": nodes,
        "geometry": [{"lat": lat, "lon": lon} for lon, lat in coordinates],
    }


def test_resolves_fresher_floor_count_and_fills_missing_source(config: object) -> None:
    flats = _flats()
    cadastre = pd.DataFrame(
        {
            "ID_BUDYNKU": [
                "146513_8.1079.10_BUD",
                "146513_8.1010.50_BUD",
                "146513_8.1106.3_BUD",
            ],
            "KONDYGNACJE_NADZIEMNE": [4, 9, 7],
        }
    )
    osm = gpd.GeoDataFrame(
        {
            "osm_floor_count": [12, 5, 11, 3],
            "osm_floor_date": ["2025-01-01", "2020-01-01", "2025-01-01", "2026-01-01"],
            "geometry": [box(90, 90, 110, 110), box(190, 190, 210, 210), box(290, 290, 310, 310), box(480, 480, 499, 499)],
        },
        crs="EPSG:2180",
    )

    resolved = BuildingFloorResolver(config).resolve(flats, cadastre, osm, "2024-06-01")

    assert resolved["building_floor_count"].iloc[0] == 12
    assert resolved["building_floor_source"].iloc[0] == "osm"
    assert resolved["building_floor_count"].iloc[1] == 9
    assert resolved["building_floor_source"].iloc[1] == "cadastre"
    assert resolved["building_floor_count"].iloc[2] == 11
    assert resolved["building_floor_date"].iloc[2] == "2025-01-01"
    assert resolved["building_floor_count"].iloc[3] == 3
    assert resolved["building_floor_source"].iloc[3] == "osm"
    assert pd.isna(resolved["building_floor_count"].iloc[4])
    assert pd.isna(resolved["building_floor_source"].iloc[5])


def test_uses_cadastre_floor_count_when_osm_is_older_or_equal(config: object) -> None:
    flats = _flats().iloc[:2]
    cadastre = pd.DataFrame(
        {
            "ID_BUDYNKU": ["146513_8.1079.10_BUD", "146513_8.1010.50_BUD"],
            "KONDYGNACJE_NADZIEMNE": [4, 9],
        }
    )
    osm = gpd.GeoDataFrame(
        {
            "osm_floor_count": [12, 5],
            "osm_floor_date": ["2024-06-01", "2020-01-01"],
            "geometry": [box(90, 90, 110, 110), box(190, 190, 210, 210)],
        },
        crs="EPSG:2180",
    )

    resolved = BuildingFloorResolver(config).resolve(flats, cadastre, osm, "2024-06-01")

    assert resolved["building_floor_source"].tolist() == ["cadastre", "cadastre"]
    assert resolved["building_floor_count"].tolist() == [4, 9]


def test_cadastral_source_sends_wfs_bbox_as_one_param(config: object) -> None:
    payload = (
        b'{"type":"FeatureCollection","features":['
        b'{"type":"Feature","geometry":null,"properties":'
        b'{"ID_BUDYNKU":"146513_8.1079.10_BUD","KONDYGNACJE_NADZIEMNE":"4"}}]}'
    )

    class FakeHttp:
        """Capture WFS request parameters."""

        def __init__(self) -> None:
            self.params: dict = {}

        def get(self, url: str, params: dict, timeout: int) -> object:
            """Record and return the prepared response."""
            self.params = params
            return type("Response", (), {"content": payload})()

    http = FakeHttp()
    source = CadastralFloorSource(config.cadastre, config.features, http_client=http)

    buildings = source.download((52.0, 21.0, 52.1, 21.1))

    assert http.params["bbox"] == "52.0,21.0,52.1,21.1,EPSG:4326"
    assert http.params["srsName"] == "EPSG:2180"
    assert buildings["KONDYGNACJE_NADZIEMNE"].tolist() == [4]


def test_cadastral_source_pages_until_a_short_page(config: object) -> None:
    paged_config = replace(
        config, cadastre=replace(config.cadastre, page_size=2, max_pages=5)
    )
    payloads = {
        0: _cadastre_payload(
            [
                ("146513_8.1079.10_BUD", 4),
                ("146513_8.1010.50_BUD", 9),
            ]
        ),
        2: _cadastre_payload([("146513_8.1106.3_BUD", 7)]),
    }
    calls: list[dict] = []

    class FakeHttp:
        """Return one cadastral page per request."""

        def get(self, url: str, params: dict, timeout: int) -> object:
            """Record parameters and return the prepared page."""
            calls.append(dict(params))
            return type(
                "Response", (), {"content": payloads[int(params["startIndex"])]}
            )()

    source = CadastralFloorSource(
        paged_config.cadastre, paged_config.features, http_client=FakeHttp()
    )

    buildings = source.download((52.0, 21.0, 52.1, 21.1))

    assert [call["startIndex"] for call in calls] == [0, 2]
    assert all(call["count"] == 2 for call in calls)
    assert buildings["ID_BUDYNKU"].tolist() == [
        "146513_8.1079.10_BUD",
        "146513_8.1010.50_BUD",
        "146513_8.1106.3_BUD",
    ]
    assert buildings["KONDYGNACJE_NADZIEMNE"].tolist() == [4, 9, 7]


def test_cadastral_source_falls_back_to_empty_on_service_exception(config: object) -> None:
    class FakeHttp:
        """Return an OWS exception document with HTTP 200."""

        def get(self, url: str, params: dict, timeout: int) -> object:
            """Return the exception payload."""
            content = b'<?xml version="1.0"?><ows:ExceptionReport><ows:Exception/></ows:ExceptionReport>'
            return type("Response", (), {"content": content})()

    source = CadastralFloorSource(config.cadastre, config.features, http_client=FakeHttp())

    buildings = source.download((52.0, 21.0, 52.1, 21.1))

    assert buildings.empty
    assert buildings.crs.to_epsg() == 2180
    assert source.snapshot_date() == ""


def test_cadastral_source_falls_back_to_empty_on_request_error(config: object) -> None:
    class FakeHttp:
        """Raise a requests error for every GET."""

        def get(self, url: str, params: dict, timeout: int) -> object:
            """Simulate an unavailable cadastral service."""
            raise requests.ConnectionError("service unavailable")

    source = CadastralFloorSource(config.cadastre, config.features, http_client=FakeHttp())

    assert source.download((52.0, 21.0, 52.1, 21.1)).empty
    assert source.snapshot_date() == ""


def test_cadastral_source_reads_county_snapshot_date(config: object) -> None:
    class FakeHttp:
        """Return a prepared WFS response body."""

        def __init__(self, payload: bytes) -> None:
            self.payload = payload

        def get(self, url: str, params: dict, timeout: int) -> object:
            """Return the prepared response."""
            return type("Response", (), {"content": self.payload})()

    payload = (
        b'{"type":"FeatureCollection","features":['
        b'{"type":"Feature","geometry":null,"properties":{"TERYT":"1421","Data_aktualizacji":"2023-01-01"}},'
        b'{"type":"Feature","geometry":null,"properties":{"TERYT":"1465","Data_aktualizacji":"2024-06-01"}}]}'
    )
    source = CadastralFloorSource(config.cadastre, config.features, http_client=FakeHttp(payload))

    assert source.snapshot_date() == "2024-06-01"


def test_http_client_sends_meaningful_user_agent(monkeypatch: pytest.MonkeyPatch) -> None:
    captured: dict = {}

    class Response:
        """Return a minimal successful response."""

        def raise_for_status(self) -> None:
            """Treat the fake response as successful."""

    def fake_post(url: str, data: bytes, timeout: int, headers: dict) -> object:
        """Capture the POST arguments."""
        captured.update(url=url, data=data, timeout=timeout, headers=headers)
        return Response()

    monkeypatch.setattr("apartment_prices.building_floors.requests.post", fake_post)

    RequestsHttpClient().post("https://example.test", b"query", 30)

    assert captured["headers"]["User-Agent"].startswith("plots-poland-flat-features/")
    assert captured["headers"]["Accept"] == "application/json"


def test_osm_source_parses_floors_and_edit_timestamps(config: object) -> None:
    class FakeHttp:
        """Return a prepared Overpass response."""

        def post(self, url: str, data: bytes, timeout: int) -> object:
            """Return the prepared response."""
            body = {
                "elements": [
                    {
                        "type": "way",
                        "id": 42,
                        "timestamp": "2025-03-01T12:00:00Z",
                        "tags": {"building:levels": "5"},
                        "geometry": [
                            {"lat": 52.0, "lon": 21.0},
                            {"lat": 52.0, "lon": 21.001},
                            {"lat": 52.001, "lon": 21.001},
                            {"lat": 52.001, "lon": 21.0},
                            {"lat": 52.0, "lon": 21.0},
                        ],
                    }
                ]
            }
            return type("Response", (), {"json": lambda self: body})()

    source = OsmFloorSource(config.osm, http_client=FakeHttp())

    osm = source.download((52.0, 21.0, 52.001, 21.001))

    assert osm["osm_floor_count"].tolist() == [5]
    assert osm["osm_floor_date"].tolist() == ["2025-03-01"]
    assert osm.crs.to_epsg() == 4326


def test_osm_source_uses_tallest_connected_building_part(config: object) -> None:
    body = {
        "elements": [
            _osm_way(
                1,
                1,
                "2023-10-13T10:00:00Z",
                [1, 2, 3, 4, 1],
                [(21.0, 52.0), (21.001, 52.0), (21.001, 52.001), (21.0, 52.001), (21.0, 52.0)],
            ),
            _osm_way(
                2,
                5,
                "2026-03-08T10:00:00Z",
                [3, 5, 6, 4, 3],
                [(21.001, 52.0), (21.002, 52.0), (21.002, 52.001), (21.001, 52.001), (21.001, 52.0)],
            ),
        ]
    }
    queries: list[bytes] = []

    class FakeHttp:
        """Return two connected OSM building parts."""

        def post(self, url: str, data: bytes, timeout: int) -> object:
            """Record the query and return the prepared parts."""
            queries.append(data)
            return type("Response", (), {"json": lambda self: body})()

    osm = OsmFloorSource(config.osm, http_client=FakeHttp()).download(
        (52.0, 21.0, 52.002, 21.002)
    )

    assert osm["osm_floor_count"].tolist() == [5, 5]
    assert osm["osm_floor_date"].tolist() == ["2026-03-08", "2026-03-08"]
    assert b'way["building:part"' in queries[0]
    assert b'relation["building"]' in queries[0]


def test_osm_source_uses_tallest_related_building_part(config: object) -> None:
    body = {
        "elements": [
            _osm_way(
                10,
                1,
                "2023-10-13T10:00:00Z",
                [1, 2, 3, 1],
                [(21.0, 52.0), (21.001, 52.0), (21.001, 52.001), (21.0, 52.0)],
            ),
            _osm_way(
                11,
                4,
                "2026-03-08T10:00:00Z",
                [4, 5, 6, 4],
                [(21.01, 52.0), (21.011, 52.0), (21.011, 52.001), (21.01, 52.0)],
            ),
            {
                "type": "relation",
                "id": 100,
                "timestamp": "2026-03-08T10:00:00Z",
                "tags": {"building": "yes"},
                "members": [{"type": "way", "ref": 10}, {"type": "way", "ref": 11}],
            },
        ]
    }

    class FakeHttp:
        """Return two OSM parts linked by a building relation."""

        def post(self, url: str, data: bytes, timeout: int) -> object:
            """Return the prepared parts and relation."""
            return type("Response", (), {"json": lambda self: body})()

    osm = OsmFloorSource(config.osm, http_client=FakeHttp()).download(
        (52.0, 21.0, 52.02, 21.02)
    )

    assert osm["osm_floor_count"].tolist() == [4, 4]
    assert osm["osm_floor_date"].tolist() == ["2026-03-08", "2026-03-08"]


def test_osm_source_tiles_queries_and_deduplicates_elements(config: object) -> None:
    tiled_config = replace(config, osm=replace(config.osm, tile_divisions=2))
    body = {
        "elements": [
            _osm_way(
                7,
                6,
                "2025-04-01T10:00:00Z",
                [1, 2, 3, 1],
                [(21.0, 52.0), (21.001, 52.0), (21.001, 52.001), (21.0, 52.0)],
            )
        ]
    }
    calls = 0

    class FakeHttp:
        """Return the same way for every tile."""

        def post(self, url: str, data: bytes, timeout: int) -> object:
            """Count tile queries and return the prepared response."""
            nonlocal calls
            calls += 1
            return type("Response", (), {"json": lambda self: body})()

    osm = OsmFloorSource(tiled_config.osm, http_client=FakeHttp()).download(
        (52.0, 21.0, 52.01, 21.01)
    )

    assert calls == 4
    assert osm["osm_floor_count"].tolist() == [6]


def test_osm_source_retries_fallback_endpoint(config: object) -> None:
    body = {"elements": []}
    urls: list[str] = []

    class FakeHttp:
        """Fail the first endpoint and succeed on the fallback."""

        def post(self, url: str, data: bytes, timeout: int) -> object:
            """Record calls and return the prepared response on the second call."""
            urls.append(url)
            if len(urls) == 1:
                raise requests.HTTPError("502 Bad Gateway")
            return type("Response", (), {"json": lambda self: body})()

    OsmFloorSource(config.osm, http_client=FakeHttp()).download((52.0, 21.0, 52.1, 21.1))

    expected_fallback = next(
        url for url in config.osm.fallback_urls if url != config.osm.overpass_url
    )
    assert len(urls) == 2
    assert urls[0] == config.osm.overpass_url
    assert urls[1] == expected_fallback


def test_osm_source_returns_empty_when_all_endpoints_fail(config: object) -> None:
    class FakeHttp:
        """Fail every Overpass endpoint."""

        def post(self, url: str, data: bytes, timeout: int) -> object:
            """Simulate an Overpass outage."""
            raise requests.ConnectionError("offline")

    osm = OsmFloorSource(config.osm, http_client=FakeHttp()).download((52.0, 21.0, 52.1, 21.1))

    assert osm.empty
    assert osm.columns.tolist() == ["osm_floor_count", "osm_floor_date", "geometry"]
    assert osm.crs.to_epsg() == 4326
