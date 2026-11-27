"""Download ZTM GTFS data and derive public-transport accessibility features."""

from dataclasses import dataclass, field
import io
import logging
import math
import time
from typing import Protocol, cast
import zipfile

import geopandas as gpd
import numpy as np
import pandas as pd
import requests
from shapely.geometry import Point

from apartment_prices.building_floors import (
    ContentResponse,
    HttpGetter,
    RequestsHttpClient,
)
from apartment_prices.config import JobHubConfig, TransitConfig
from apartment_prices.transit_router import TransitRouter
from apartment_prices.transit_utils import (
    build_connections,
    build_footpaths,
    build_stop_points,
    read_optional_table,
    read_stop_times,
    read_table,
    select_service_date,
    stop_frequency,
)


LOGGER = logging.getLogger(__name__)
SECONDS_PER_DAY = 86_400


@dataclass(frozen=True)
class TransitData:
    """Hold GTFS stops, connections, walking transfers and the service day."""

    stops: gpd.GeoDataFrame
    connections: pd.DataFrame
    footpaths: pd.DataFrame
    service_date: str = ""
    unavailable: bool = False

    @classmethod
    def empty(cls, target_crs: str) -> "TransitData":
        """Return an empty transit dataset marked unavailable."""
        return cls(
            stops=gpd.GeoDataFrame(
                {"stop_id": [], "stop_name": [], "departures": [], "lines": []},
                geometry=[],
                crs=target_crs,
            ),
            connections=pd.DataFrame(
                columns=["from_stop", "to_stop", "departure_s", "arrival_s"]
            ),
            footpaths=pd.DataFrame(columns=["from_stop", "to_stop", "walk_s"]),
            unavailable=True,
        )


class TransitSource(Protocol):
    """Define the download seam used to inject fake GTFS data."""

    def download(self, bbox: tuple[float, float, float, float]) -> TransitData:
        """Return the parsed transit data for the area."""
        ...


@dataclass
class GtfsTransitSource:
    """Download and parse the ZTM GTFS feed for one representative service day."""

    config: TransitConfig
    http_client: HttpGetter = field(default_factory=RequestsHttpClient, repr=False)

    def _cached(self) -> bytes | None:
        """Return the cached archive when it is still fresh."""
        path = self.config.gtfs_cache
        if not path.exists():
            return None
        age_days = (time.time() - path.stat().st_mtime) / SECONDS_PER_DAY
        if age_days <= self.config.cache_max_age_days:
            return path.read_bytes()
        return None

    def _archive(self) -> bytes | None:
        """Return a fresh GTFS archive, downloading it when needed."""
        cached = self._cached()
        if cached is not None:
            LOGGER.info("Using cached GTFS archive %s", self.config.gtfs_cache)
            return cached
        stale = self.config.gtfs_cache.read_bytes() if self.config.gtfs_cache.exists() else None
        try:
            response = cast(
                ContentResponse,
                self.http_client.get(
                    self.config.gtfs_url, {}, self.config.request_timeout_s
                ),
            )
            content = response.content
        except requests.RequestException as exc:
            LOGGER.warning("Could not download the GTFS feed: %s", exc)
            return stale
        self.config.gtfs_cache.parent.mkdir(parents=True, exist_ok=True)
        self.config.gtfs_cache.write_bytes(content)
        LOGGER.info(
            "Downloaded GTFS archive: %s KiB to %s",
            len(content) // 1024,
            self.config.gtfs_cache,
        )
        return content

    def _parse(self, archive: zipfile.ZipFile) -> TransitData:
        """Parse one GTFS archive into stops, connections and footpaths."""
        calendar = read_optional_table(archive, "calendar.txt")
        calendar_dates = read_optional_table(archive, "calendar_dates.txt")
        service_date = select_service_date(
            calendar, calendar_dates, self.config.service_weekday
        )
        if service_date is None:
            LOGGER.warning("GTFS feed has no active service day")
            return TransitData.empty(self.config.target_crs)

        trips = read_table(archive, "trips.txt")
        # Use all trips in the feed: the selected service day is a representative
        # date, but companion services (such as the metro) are not always active
        # on it even though routing them matters.
        if trips.empty:
            LOGGER.warning("GTFS feed has no trips on %s", service_date)
            return TransitData.empty(self.config.target_crs)

        routes = read_table(archive, "routes.txt")
        stops_raw = read_table(archive, "stops.txt")
        stop_times = read_stop_times(archive, set(trips["trip_id"]))
        if stop_times.empty:
            LOGGER.warning("GTFS feed has no stop times on %s", service_date)
            return TransitData.empty(self.config.target_crs)

        frequency = stop_frequency(
            stop_times,
            trips,
            routes,
            self.config.frequency_start_seconds,
            self.config.frequency_end_seconds,
            self.config.line_column,
        )
        stops = build_stop_points(
            stops_raw, self.config.source_crs, self.config.target_crs
        )
        stops = gpd.GeoDataFrame(
            stops.merge(frequency, on="stop_id", how="left"),
            geometry="geometry",
            crs=self.config.target_crs,
        )
        stops["departures"] = (
            pd.to_numeric(stops["departures"], errors="coerce").fillna(0).astype(int)
        )
        stops["lines"] = stops["lines"].apply(
            lambda value: value if isinstance(value, frozenset) else frozenset()
        )

        window_end = (
            max(
                self.config.peak_departure_seconds,
                self.config.offpeak_departure_seconds,
            )
            + self.config.max_journey_seconds
        )
        connections = build_connections(
            stop_times, self.config.connection_window_start_seconds, window_end
        )
        footpaths = build_footpaths(
            stops,
            self.config.transfer_walk_radius_m,
            self.config.walking_speed_m_per_s,
            self.config.min_transfer_time_s,
        )
        return TransitData(
            stops=stops,
            connections=connections,
            footpaths=footpaths,
            service_date=service_date.isoformat(),
        )

    def download(self, bbox: tuple[float, float, float, float]) -> TransitData:
        """Download and parse the GTFS feed, returning empty data on failure."""
        content = self._archive()
        if content is None:
            return TransitData.empty(self.config.target_crs)
        try:
            with zipfile.ZipFile(io.BytesIO(content)) as archive:
                return self._parse(archive)
        except (zipfile.BadZipFile, KeyError, ValueError, pd.errors.ParserError) as exc:
            LOGGER.warning("Could not parse the GTFS feed: %s", exc)
            return TransitData.empty(self.config.target_crs)


@dataclass
class TransitExtractor:
    """Derive public-transport frequency and travel-time features for every flat."""

    config: TransitConfig

    def _flat_stop_pairs(
        self, flats: gpd.GeoDataFrame, stops: gpd.GeoDataFrame
    ) -> pd.DataFrame:
        """Return every flat-stop pair inside the access walking radius."""
        columns = ["position", "stop_id", "distance_m"]
        if stops.empty:
            return pd.DataFrame(columns=columns)
        target = gpd.GeoDataFrame(
            {"position": range(len(flats))},
            geometry=flats.geometry.values,
            crs=flats.crs,
        )
        joined = gpd.sjoin(
            target,
            stops[["stop_id", "geometry"]],
            predicate="dwithin",
            distance=self.config.access_walk_radius_m,
            how="inner",
        )
        if joined.empty:
            return pd.DataFrame(columns=columns)
        left = joined.index.to_numpy()
        right = joined["index_right"].to_numpy()
        stop_x = stops.geometry.x.to_numpy()
        stop_y = stops.geometry.y.to_numpy()
        flat_x = flats.geometry.x.to_numpy()
        flat_y = flats.geometry.y.to_numpy()
        distance = np.hypot(flat_x[left] - stop_x[right], flat_y[left] - stop_y[right])
        return pd.DataFrame(
            {
                "position": left,
                "stop_id": stops["stop_id"].astype(str).to_numpy()[right],
                "distance_m": distance,
            }
        )

    def _frequency(
        self, pairs: pd.DataFrame, stops: gpd.GeoDataFrame, flats: gpd.GeoDataFrame
    ) -> tuple[pd.Series, pd.Series]:
        """Count distinct lines and peak departures at stops near each flat."""
        if pairs.empty:
            zeros = pd.Series(0.0, index=flats.index, dtype="float64")
            return zeros.astype(int), zeros
        lines_by_stop = stops.set_index("stop_id")["lines"]
        departures_by_stop = stops.set_index("stop_id")["departures"]
        frame = pairs.copy()
        frame["lines"] = frame["stop_id"].map(lines_by_stop)
        frame["departures"] = frame["stop_id"].map(departures_by_stop)
        grouped = frame.groupby("position")
        line_counts = grouped["lines"].agg(
            lambda values: len(
                frozenset().union(
                    *(value for value in values if isinstance(value, frozenset))
                )
            )
        )
        departures = (
            grouped["departures"].sum() / self.config.frequency_window_hours
        )
        line_counts = (
            line_counts.reindex(range(len(flats))).fillna(0).astype(int)
        )
        departures = departures.reindex(range(len(flats))).fillna(0.0)
        return (
            line_counts.set_axis(flats.index),
            departures.set_axis(flats.index),
        )

    def _nearest_stops(
        self, flats: gpd.GeoDataFrame, stops: gpd.GeoDataFrame
    ) -> pd.DataFrame:
        """Return the nearest stop and its distance for every flat."""
        columns = ["stop_id", "distance_m"]
        if stops.empty:
            return pd.DataFrame(
                {
                    "stop_id": pd.Series(None, index=flats.index, dtype="object"),
                    "distance_m": pd.Series(
                        float("nan"), index=flats.index, dtype="float64"
                    ),
                }
            )
        target = gpd.GeoDataFrame(
            {"position": range(len(flats))},
            geometry=flats.geometry.values,
            crs=flats.crs,
        )
        joined = gpd.sjoin_nearest(
            target,
            stops[["stop_id", "geometry"]],
            how="left",
            distance_col="distance_m",
        )
        joined = (
            joined.drop_duplicates(subset="position")
            .set_index("position")
            .reindex(range(len(flats)))
        )
        joined.index = flats.index
        return joined[columns]

    def _destination_egress(
        self, stops: gpd.GeoDataFrame, hub: JobHubConfig | Point
    ) -> dict[str, int]:
        """Return walking seconds from each stop near a destination to the hub."""
        point = (
            hub
            if isinstance(hub, Point)
            else gpd.GeoSeries(
                [Point(hub.lon, hub.lat)], crs=self.config.source_crs
            )
            .to_crs(self.config.target_crs)
            .iloc[0]
        )
        distance = stops.geometry.distance(point)
        within = distance.le(self.config.destination_walk_radius_m)
        walk_s = np.rint(
            distance[within] / self.config.walking_speed_m_per_s
        ).astype(int)
        return {
            str(stop): int(walk)
            for stop, walk in zip(stops.loc[within, "stop_id"], walk_s)
        }

    def _labels_for_origins(
        self, router: TransitRouter, origins: set[str], departure_s: int
    ) -> dict[str, dict[str, int]]:
        """Run the connection scan once per distinct origin stop."""
        return {
            origin: router.earliest_arrivals(
                origin, departure_s, self.config.max_journey_seconds
            )
            for origin in origins
        }

    def _arrivals_by_origin(
        self,
        labels_by_origin: dict[str, dict[str, int]],
        egress: dict[str, int],
    ) -> dict[str, int]:
        """Return the earliest hub arrival for each origin stop."""
        arrivals: dict[str, int] = {}
        for origin, labels in labels_by_origin.items():
            candidates = [
                labels[stop] + walk
                for stop, walk in egress.items()
                if stop in labels
            ]
            if candidates:
                arrivals[origin] = min(candidates)
        return arrivals

    def _travel_time(
        self,
        flats: gpd.GeoDataFrame,
        nearest: pd.DataFrame,
        arrivals: dict[str, int],
        departure_s: int,
    ) -> pd.Series:
        """Add access walking to the hub arrival time for every flat."""
        result = pd.Series(float("nan"), index=flats.index, dtype="float64")
        for position, (stop, distance) in enumerate(
            zip(nearest["stop_id"], nearest["distance_m"])
        ):
            if pd.isna(stop) or pd.isna(distance):
                continue
            if distance > self.config.max_access_distance_m:
                continue
            arrival = arrivals.get(str(stop))
            if arrival is None:
                continue
            result.iloc[position] = (
                distance / self.config.walking_speed_m_per_s
                + arrival
                - departure_s
            ) / 60
        return result

    def extract(
        self, flats: gpd.GeoDataFrame, data: TransitData
    ) -> pd.DataFrame:
        """Return public-transport frequency and travel-time columns per flat."""
        flats = flats.to_crs(self.config.target_crs)
        names = self.config.output_columns
        if data.unavailable or data.stops.empty:
            return pd.DataFrame(
                {
                    column: pd.Series(
                        float("nan"), index=flats.index, dtype="float64"
                    )
                    for column in names.values()
                },
                index=flats.index,
            )

        stops = data.stops.reset_index(drop=True)
        pairs = self._flat_stop_pairs(flats, stops)
        line_counts, departures = self._frequency(pairs, stops, flats)
        nearest = self._nearest_stops(flats, stops)
        origins = {
            str(stop) for stop in nearest["stop_id"].dropna().unique()
        }
        router = TransitRouter(data.connections, data.footpaths)
        features: dict[str, pd.Series] = {
            names["pt_lines"]: line_counts,
            names["pt_departures_per_hour"]: departures,
        }

        centre = gpd.GeoSeries(
            [Point(self.config.centre_lon, self.config.centre_lat)],
            crs=self.config.source_crs,
        ).to_crs(self.config.target_crs).iloc[0]
        centre_egress = self._destination_egress(stops, centre)
        hub_egress = [
            self._destination_egress(stops, hub) for hub in self.config.job_hubs
        ]

        periods = (
            ("peak", self.config.peak_departure_seconds),
            ("offpeak", self.config.offpeak_departure_seconds),
        )
        for period, departure_s in periods:
            labels = self._labels_for_origins(router, origins, departure_s)
            centre_arrivals = self._arrivals_by_origin(labels, centre_egress)
            features[names[f"centre_travel_{period}"]] = self._travel_time(
                flats, nearest, centre_arrivals, departure_s
            )
            job_arrivals: dict[str, int] = {}
            for egress in hub_egress:
                for origin, arrival in self._arrivals_by_origin(
                    labels, egress
                ).items():
                    job_arrivals[origin] = min(
                        job_arrivals.get(origin, math.inf), arrival
                    )
            features[names[f"job_hub_travel_{period}"]] = self._travel_time(
                flats, nearest, job_arrivals, departure_s
            )
        return pd.DataFrame(features, index=flats.index)
