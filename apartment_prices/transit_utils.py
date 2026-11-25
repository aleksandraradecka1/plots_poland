"""Parse GTFS tables into stops, connections and walking transfers."""

from datetime import date, datetime, timedelta
import zipfile

import geopandas as gpd
import numpy as np
import pandas as pd


STOP_TIME_COLUMNS = ("trip_id", "arrival_time", "departure_time", "stop_id", "stop_sequence")
WEEKDAYS = (
    "monday",
    "tuesday",
    "wednesday",
    "thursday",
    "friday",
    "saturday",
    "sunday",
)


def clock_seconds(value: str) -> int:
    """Convert a configured HH:MM clock time to seconds after midnight."""
    parsed = gtfs_time_seconds(value if value.count(":") == 2 else f"{value}:00")
    if parsed is None:
        raise ValueError(f"Invalid clock time: {value}")
    return parsed


def gtfs_time_seconds(value: object) -> int | None:
    """Convert a GTFS HH:MM:SS value, including hours past 24, to seconds."""
    if not isinstance(value, str):
        return None
    parts = value.strip().split(":")
    if len(parts) != 3:
        return None
    try:
        hours, minutes, seconds = (int(part) for part in parts)
    except ValueError:
        return None
    return hours * 3600 + minutes * 60 + seconds


def read_table(archive: zipfile.ZipFile, name: str) -> pd.DataFrame:
    """Read one GTFS text table as strings."""
    with archive.open(name) as stream:
        return pd.read_csv(stream, dtype=str)


def read_optional_table(archive: zipfile.ZipFile, name: str) -> pd.DataFrame:
    """Read one GTFS text table, returning an empty frame when it is absent."""
    if name not in archive.namelist():
        return pd.DataFrame()
    return read_table(archive, name)


def read_stop_times(
    archive: zipfile.ZipFile, trip_ids: set[str], chunk_size: int = 500_000
) -> pd.DataFrame:
    """Read stop times for the selected trips in bounded chunks."""
    frames: list[pd.DataFrame] = []
    with archive.open("stop_times.txt") as stream:
        for chunk in pd.read_csv(
            stream,
            usecols=list(STOP_TIME_COLUMNS),
            dtype=str,
            chunksize=chunk_size,
        ):
            selected = chunk[chunk["trip_id"].isin(trip_ids)]
            if not selected.empty:
                frames.append(selected)
    if not frames:
        return pd.DataFrame(columns=list(STOP_TIME_COLUMNS))
    return pd.concat(frames, ignore_index=True)


def parse_date(value: object) -> date | None:
    """Convert a GTFS YYYYMMDD date to a date object."""
    if not isinstance(value, str) or len(value) != 8:
        return None
    try:
        return datetime.strptime(value, "%Y%m%d").date()
    except ValueError:
        return None


def _feed_dates(
    calendar: pd.DataFrame, calendar_dates: pd.DataFrame
) -> list[date]:
    """Return every date mentioned by the calendar tables."""
    dates: set[date] = set()
    for row in calendar.itertuples(index=False):
        start = parse_date(row.start_date)
        end = parse_date(row.end_date)
        if start is None or end is None:
            continue
        for offset in range((end - start).days + 1):
            dates.add(start + timedelta(days=offset))
    for row in calendar_dates.itertuples(index=False):
        parsed = parse_date(row.date)
        if parsed is not None:
            dates.add(parsed)
    return sorted(dates)


def active_service_ids(
    calendar: pd.DataFrame, calendar_dates: pd.DataFrame, day: date
) -> set[str]:
    """Return the service identifiers running on a calendar day."""
    active: set[str] = set()
    weekday = day.strftime("%A").lower()
    for row in calendar.itertuples(index=False):
        start = parse_date(row.start_date)
        end = parse_date(row.end_date)
        if start is None or end is None or not start <= day <= end:
            continue
        if str(getattr(row, weekday)) == "1":
            active.add(str(row.service_id))
    for row in calendar_dates.itertuples(index=False):
        if parse_date(row.date) != day:
            continue
        service_id = str(row.service_id)
        if str(row.exception_type) == "1":
            active.add(service_id)
        elif str(row.exception_type) == "2":
            active.discard(service_id)
    return active


def select_service_date(
    calendar: pd.DataFrame, calendar_dates: pd.DataFrame, weekday: str
) -> date | None:
    """Choose the first active date matching the configured weekday."""
    if weekday.lower() not in WEEKDAYS:
        raise ValueError(f"Invalid service weekday: {weekday}")
    dates = _feed_dates(calendar, calendar_dates)
    active = [day for day in dates if active_service_ids(calendar, calendar_dates, day)]
    preferred = [
        day for day in active if day.strftime("%A").lower() == weekday.lower()
    ]
    if preferred:
        return preferred[0]
    weekdays = [day for day in active if day.weekday() < 5]
    if weekdays:
        return weekdays[0]
    return active[0] if active else None


def _seconds(values: pd.Series) -> pd.Series:
    """Convert GTFS clock strings to seconds, keeping invalid values null."""
    return pd.to_timedelta(values, errors="coerce").dt.total_seconds()


def build_connections(
    stop_times: pd.DataFrame, window_start_s: int, window_end_s: int
) -> pd.DataFrame:
    """Build consecutive stop-to-stop connections inside the time window."""
    columns = ["from_stop", "to_stop", "departure_s", "arrival_s"]
    if stop_times.empty:
        return pd.DataFrame(columns=columns)
    frame = stop_times[
        ["trip_id", "stop_id", "stop_sequence", "departure_time", "arrival_time"]
    ].copy()
    frame["departure_s"] = _seconds(frame["departure_time"])
    frame["arrival_s"] = _seconds(frame["arrival_time"])
    frame["stop_sequence"] = pd.to_numeric(frame["stop_sequence"], errors="coerce")
    frame = frame.dropna(subset=["departure_s", "arrival_s", "stop_sequence"])
    frame = frame.sort_values(["trip_id", "stop_sequence"])
    frame["to_stop"] = frame.groupby("trip_id", sort=False)["stop_id"].shift(-1)
    frame["to_arrival_s"] = frame.groupby("trip_id", sort=False)["arrival_s"].shift(-1)
    frame = frame.dropna(subset=["to_stop", "to_arrival_s"])
    connections = pd.DataFrame(
        {
            "from_stop": frame["stop_id"].astype(str).to_numpy(),
            "to_stop": frame["to_stop"].astype(str).to_numpy(),
            "departure_s": frame["departure_s"].astype(int).to_numpy(),
            "arrival_s": frame["to_arrival_s"].astype(int).to_numpy(),
        }
    )
    inside = (
        connections["departure_s"].ge(window_start_s)
        & connections["arrival_s"].le(window_end_s)
        & connections["arrival_s"].ge(connections["departure_s"])
    )
    return (
        connections[inside]
        .sort_values("departure_s", kind="stable")
        .reset_index(drop=True)
    )


def stop_frequency(
    stop_times: pd.DataFrame,
    trips: pd.DataFrame,
    routes: pd.DataFrame,
    window_start_s: int,
    window_end_s: int,
    line_column: str,
) -> pd.DataFrame:
    """Count departures and distinct lines per stop inside the frequency window."""
    columns = ["stop_id", "departures", "lines"]
    if stop_times.empty or trips.empty:
        return pd.DataFrame(columns=columns)
    frame = stop_times[["trip_id", "stop_id", "departure_time"]].copy()
    frame["departure_s"] = _seconds(frame["departure_time"])
    frame = frame.dropna(subset=["departure_s"])
    frame = frame[
        frame["departure_s"].ge(window_start_s)
        & frame["departure_s"].lt(window_end_s)
    ]
    frame = frame.merge(trips[["trip_id", "route_id"]], on="trip_id", how="left")
    if line_column in routes.columns:
        lines = routes[["route_id", line_column]]
    else:
        lines = routes[["route_id"]].assign(**{line_column: routes["route_id"]})
    frame = frame.merge(lines, on="route_id", how="left")
    frame["line"] = frame[line_column].fillna(frame["route_id"]).astype(str)
    grouped = frame.groupby("stop_id", sort=False)
    return pd.DataFrame(
        {
            "stop_id": grouped.size().index,
            "departures": grouped["trip_id"].nunique().to_numpy(),
            "lines": grouped["line"].agg(frozenset).to_numpy(),
        }
    )


def build_stop_points(
    stops: pd.DataFrame, source_crs: str, target_crs: str
) -> gpd.GeoDataFrame:
    """Build a projected point frame for the GTFS stops."""
    frame = stops.copy()
    frame["stop_lat"] = pd.to_numeric(frame["stop_lat"], errors="coerce")
    frame["stop_lon"] = pd.to_numeric(frame["stop_lon"], errors="coerce")
    frame = frame.dropna(subset=["stop_lat", "stop_lon"])
    names = (
        frame["stop_name"].astype(str)
        if "stop_name" in frame.columns
        else pd.Series("", index=frame.index, dtype="object")
    )
    points = gpd.GeoDataFrame(
        {"stop_id": frame["stop_id"].astype(str), "stop_name": names},
        geometry=gpd.points_from_xy(frame["stop_lon"], frame["stop_lat"]),
        crs=source_crs,
    )
    return points.to_crs(target_crs)


def build_footpaths(
    stops: gpd.GeoDataFrame,
    radius_m: float,
    speed_m_per_s: float,
    penalty_s: int,
) -> pd.DataFrame:
    """Build bidirectional walking transfers between stops within the radius."""
    columns = ["from_stop", "to_stop", "walk_s"]
    if stops.empty:
        return pd.DataFrame(columns=columns)
    frame = stops[["stop_id", "geometry"]].reset_index(drop=True)
    joined = gpd.sjoin(frame, frame, predicate="dwithin", distance=radius_m, how="inner")
    if joined.empty:
        return pd.DataFrame(columns=columns)
    left = joined.index.to_numpy()
    right = joined["index_right"].to_numpy()
    keep = left != right
    left, right = left[keep], right[keep]
    if left.size == 0:
        return pd.DataFrame(columns=columns)
    x = frame.geometry.x.to_numpy()
    y = frame.geometry.y.to_numpy()
    distance = np.hypot(x[left] - x[right], y[left] - y[right])
    walk_s = np.rint(distance / speed_m_per_s + penalty_s).astype(int)
    stop_ids = frame["stop_id"].astype(str).to_numpy()
    pairs = pd.DataFrame(
        {"from_stop": stop_ids[left], "to_stop": stop_ids[right], "walk_s": walk_s}
    )
    reverse = pairs.rename(columns={"from_stop": "to_stop", "to_stop": "from_stop"})
    return (
        pd.concat([pairs, reverse], ignore_index=True)
        .drop_duplicates(["from_stop", "to_stop"])
        .reset_index(drop=True)
    )
