"""Test GTFS parsing, connection routing and transit accessibility features."""

from dataclasses import replace
from pathlib import Path
import zipfile

import geopandas as gpd
import pandas as pd
import pytest
import requests
from shapely.geometry import Point

from apartment_prices.config import FlatFeatureConfig, JobHubConfig, load_config
from apartment_prices.transit_features import (
    GtfsTransitSource,
    TransitData,
    TransitExtractor,
)
from apartment_prices.transit_router import TransitRouter


@pytest.fixture
def config() -> FlatFeatureConfig:
    """Load the repository feature configuration."""
    return load_config(Path("config/flat_features_config.yaml"))


def _feed_bytes(tmp_path: Path) -> bytes:
    """Write a small GTFS archive with one weekday service."""
    tables = {
        "calendar.txt": (
            "service_id,monday,tuesday,wednesday,thursday,friday,saturday,sunday,"
            "start_date,end_date\n"
            "wk,1,1,1,1,1,0,0,20260101,20260131\n"
        ),
        "calendar_dates.txt": "service_id,date,exception_type\n",
        "routes.txt": (
            "route_id,route_short_name\n"
            "R1,100\n"
            "R2,200\n"
        ),
        "trips.txt": (
            "route_id,service_id,trip_id\n"
            "R1,wk,T1\n"
            "R2,wk,T2\n"
            "R2,wk,T3\n"
        ),
        "stops.txt": (
            "stop_id,stop_name,stop_lat,stop_lon\n"
            "A,Alpha,0.0,0.0\n"
            "B,Beta,0.0,0.001\n"
            "C,Gamma,0.0,0.002\n"
            "D,Delta,0.0,0.003\n"
        ),
        "stop_times.txt": (
            "trip_id,arrival_time,departure_time,stop_id,stop_sequence\n"
            "T1,07:00:00,07:00:00,A,1\n"
            "T1,07:10:00,07:10:00,B,2\n"
            "T1,07:20:00,07:20:00,C,3\n"
            "T2,07:05:00,07:05:00,A,1\n"
            "T2,07:15:00,07:15:00,B,2\n"
            "T2,07:30:00,07:30:00,D,3\n"
            "T3,07:40:00,07:40:00,B,1\n"
            "T3,07:50:00,07:50:00,D,2\n"
        ),
    }
    path = tmp_path / "feed.zip"
    with zipfile.ZipFile(path, "w") as archive:
        for name, content in tables.items():
            archive.writestr(name, content)
    return path.read_bytes()


class FakeHttp:
    """Return a prepared GTFS archive."""

    def __init__(self, content: bytes) -> None:
        self.content = content

    def get(self, url: str, params: dict[str, object], timeout: int) -> object:
        """Return the prepared archive body."""
        return type("Response", (), {"content": self.content})()


class FailingHttp:
    """Fail every GTFS download."""

    def get(self, url: str, params: dict[str, object], timeout: int) -> object:
        """Simulate an offline download."""
        raise requests.ConnectionError("offline")


def _transit_config(config: FlatFeatureConfig, tmp_path: Path):
    """Return test transit settings with a local cache path."""
    return replace(
        config.transit,
        gtfs_cache=tmp_path / "gtfs.zip",
        source_crs="EPSG:4326",
        target_crs="EPSG:32631",
        service_weekday="monday",
        peak_departure_time="07:30",
        offpeak_departure_time="12:00",
        frequency_start_time="07:00",
        frequency_end_time="09:00",
        connection_window_start_time="04:00",
        max_journey_minutes=120,
        access_walk_radius_m=500.0,
        max_access_distance_m=1000.0,
        destination_walk_radius_m=800.0,
        transfer_walk_radius_m=300.0,
        min_transfer_time_s=60,
        walking_speed_kmh=4.8,
        centre_lat=0.0,
        centre_lon=0.0,
        job_hubs=(),
    )


def test_source_parses_service_day_connections_and_frequency(
    config: FlatFeatureConfig, tmp_path: Path
) -> None:
    """Select a weekday, build connections and aggregate stop frequency."""
    transit = _transit_config(config, tmp_path)
    source = GtfsTransitSource(transit, http_client=FakeHttp(_feed_bytes(tmp_path)))

    data = source.download((0.0, 0.0, 0.1, 0.1))

    assert data.service_date == "2026-01-05"
    assert not data.unavailable
    assert data.stops["stop_id"].tolist() == ["A", "B", "C", "D"]
    assert len(data.connections) == 5
    assert data.connections.columns.tolist() == [
        "from_stop",
        "to_stop",
        "departure_s",
        "arrival_s",
    ]
    frequency = data.stops.set_index("stop_id")
    assert frequency.loc["A", "departures"] == 2
    assert frequency.loc["B", "departures"] == 3
    assert frequency.loc["A", "lines"] == frozenset({"100", "200"})
    footpaths = set(zip(data.footpaths["from_stop"], data.footpaths["to_stop"]))
    assert ("A", "B") in footpaths
    assert ("B", "A") in footpaths
    assert ("A", "D") not in footpaths
    assert (tmp_path / "gtfs.zip").exists()


def test_router_uses_direct_connections_and_walking_transfers() -> None:
    """Reach a destination faster by walking to a nearby stop."""
    connections = pd.DataFrame(
        {
            "from_stop": ["A", "B", "A", "D"],
            "to_stop": ["B", "C", "C", "C"],
            "departure_s": [25800, 26700, 28800, 25800],
            "arrival_s": [26400, 27300, 31200, 26700],
        }
    )
    footpaths = pd.DataFrame(
        {"from_stop": ["A"], "to_stop": ["D"], "walk_s": [300]}
    )
    router = TransitRouter(connections, footpaths)

    labels = router.earliest_arrivals("A", 25200, 7200)

    assert labels["B"] == 26400
    assert labels["D"] == 25500
    assert labels["C"] == 26700


def _extractor_config(config: FlatFeatureConfig):
    """Return metric transit settings for the extractor test."""
    return replace(
        config.transit,
        source_crs="EPSG:2180",
        target_crs="EPSG:2180",
        service_weekday="monday",
        peak_departure_time="07:30",
        offpeak_departure_time="12:00",
        frequency_start_time="07:00",
        frequency_end_time="09:00",
        connection_window_start_time="04:00",
        max_journey_minutes=120,
        access_walk_radius_m=500.0,
        max_access_distance_m=1000.0,
        destination_walk_radius_m=800.0,
        transfer_walk_radius_m=300.0,
        min_transfer_time_s=0,
        walking_speed_kmh=6.0,
        centre_lat=0.0,
        centre_lon=5000.0,
        job_hubs=(JobHubConfig(name="hub", lat=0.0, lon=5000.0),),
    )


def _transit_data() -> TransitData:
    """Return two origins and one destination stop on a metric line."""
    stops = gpd.GeoDataFrame(
        {
            "stop_id": ["S1", "S2", "H"],
            "stop_name": ["One", "Two", "Hub"],
            "departures": [2, 1, 0],
            "lines": [frozenset({"100"}), frozenset({"200"}), frozenset()],
        },
        geometry=[Point(0, 0), Point(1000, 0), Point(5000, 0)],
        crs="EPSG:2180",
    )
    connections = pd.DataFrame(
        {
            "from_stop": ["S1", "S2", "S1", "S2"],
            "to_stop": ["H", "H", "H", "H"],
            "departure_s": [27000, 27300, 43200, 43800],
            "arrival_s": [28200, 28800, 45000, 45900],
        }
    )
    return TransitData(
        stops=stops,
        connections=connections,
        footpaths=pd.DataFrame(columns=["from_stop", "to_stop", "walk_s"]),
        service_date="2026-01-05",
    )


def test_extractor_adds_access_walk_frequency_and_travel_times(
    config: FlatFeatureConfig,
) -> None:
    """Combine nearest-stop access walking with scheduled travel times."""
    flats = gpd.GeoDataFrame(
        {"geometry": [Point(100, 0), Point(900, 0)]}, crs="EPSG:2180"
    )

    features = TransitExtractor(_extractor_config(config)).extract(
        flats, _transit_data()
    )

    assert features["pt_lines_count"].tolist() == [1, 1]
    assert features["pt_peak_departures_per_hour"].tolist() == [1.0, 0.5]
    assert features["pt_centre_travel_time_peak_min"].tolist() == pytest.approx(
        [21.0, 31.0]
    )
    assert features["pt_centre_travel_time_offpeak_min"].tolist() == pytest.approx(
        [31.0, 46.0]
    )
    assert features["pt_job_hub_travel_time_peak_min"].tolist() == pytest.approx(
        [21.0, 31.0]
    )
    assert features["pt_job_hub_travel_time_offpeak_min"].tolist() == pytest.approx(
        [31.0, 46.0]
    )


def test_extractor_returns_nulls_when_transit_data_is_unavailable(
    config: FlatFeatureConfig,
) -> None:
    """Return null transit features after a total GTFS outage."""
    flats = gpd.GeoDataFrame({"geometry": [Point(100, 0)]}, crs="EPSG:2180")

    features = TransitExtractor(_extractor_config(config)).extract(
        flats, TransitData.empty("EPSG:2180")
    )

    assert features.isna().all().all()


def test_source_returns_empty_data_when_download_fails(
    config: FlatFeatureConfig, tmp_path: Path
) -> None:
    """Fall back to empty transit data when the feed cannot be downloaded."""
    source = GtfsTransitSource(
        _transit_config(config, tmp_path), http_client=FailingHttp()
    )

    data = source.download((0.0, 0.0, 0.1, 0.1))

    assert data.unavailable
    assert data.stops.empty
    assert data.connections.empty
