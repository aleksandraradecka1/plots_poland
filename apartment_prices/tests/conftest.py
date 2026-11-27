"""Shared synthetic frames for model-preprocessing tests."""

from __future__ import annotations

import numpy as np
import pandas as pd
import pytest
from shapely.geometry import Point

from apartment_prices.modeling.schema import (
    BOOLEAN_FEATURES,
    CATEGORICAL_FEATURES,
    FEATURE_COLUMNS,
    NUMERIC_FEATURES,
    TARGET,
    TRI_STATE_FEATURES,
)

_CATEGORY_CYCLES: dict[str, list[object]] = {
    "floor_band": ["1", "2-3", "4-6", "7+"],
    "vat_status": ["not_reported", "vat_charged"],
    "transaction_type": ["wolnyRynek", None, "sprzedazPrzetargowa"],
    "market_segment": ["rynekWtorny", "rynekPierwotny"],
    "seller_type": ["osobaFizyczna", "osobaPrawna"],
    "buyer_type": ["osobaFizyczna", "osobaPrawna"],
    "building_type": ["m", "apartments"],
    "roof_type": ["flat", None],
    "nearest_road_class": ["service", "residential", "tertiary"],
}


def make_feature_frame(rows: int = 60, seed: int = 7) -> pd.DataFrame:
    """Build a varied feature-only frame with every configured feature."""
    rng = np.random.default_rng(seed)
    data: dict[str, object] = {}

    for column in NUMERIC_FEATURES:
        data[column] = rng.uniform(5.0, 50.0, rows)
    data["x"] = 400_000.0 + np.arange(rows) * 100.0
    data["y"] = 600_000.0 + np.arange(rows) * 100.0
    data["rooms"] = np.resize(np.array([0.0, 2.0, 3.0, 4.0]), rows)
    data["floor"] = np.resize(np.array([-1.0, 1.0, 3.0, 7.0]), rows)
    data["building_floor_count"] = np.resize(np.array([4.0, 4.0, 8.0, 8.0]), rows)
    data["relative_floor"] = np.resize(np.array([0.25, 0.75, 1.0, 0.5]), rows)
    data["average_room_size"] = np.where(
        np.asarray(data["rooms"]) == 0.0, np.nan, rng.uniform(12.0, 30.0, rows)
    )
    data["ancillary_area"] = np.where(
        np.arange(rows) % 2 == 0, np.nan, rng.uniform(2.0, 12.0, rows)
    )
    data["ancillary_usable_ratio"] = np.where(
        np.arange(rows) % 2 == 0,
        np.nan,
        rng.uniform(0.02, 0.3, rows),
    )

    for column in CATEGORICAL_FEATURES:
        cycle = _CATEGORY_CYCLES[column]
        data[column] = [cycle[index % len(cycle)] for index in range(rows)]

    for column in BOOLEAN_FEATURES:
        data[column] = [index % 2 == 0 for index in range(rows)]
    data["has_ancillary_area"] = [
        not pd.isna(value) for value in data["ancillary_area"]
    ]

    for column in TRI_STATE_FEATURES:
        data[column] = [True, False, None] * (rows // 3) + [True] * (rows % 3)

    return pd.DataFrame(data).loc[:, list(FEATURE_COLUMNS)]


def make_source_frame(rows: int = 60, seed: int = 11) -> pd.DataFrame:
    """Build a source-like frame including target and helper columns."""
    frame = make_feature_frame(rows=rows, seed=seed)
    transaction_ids = [f"tx{index:03d}" for index in range(rows)]
    dates = (
        [pd.Timestamp("2023-06-01") + pd.Timedelta(days=index) for index in range(40)]
        + [pd.Timestamp("2024-06-01") + pd.Timedelta(days=index) for index in range(10)]
        + [pd.Timestamp("2025-06-01") + pd.Timedelta(days=index) for index in range(10)]
    )[:rows]

    frame.insert(0, "transaction_id", transaction_ids)
    frame.insert(1, TARGET, np.linspace(8_000.0, 22_000.0, rows))
    frame["price_per_sqm"] = frame[TARGET] * 0.9
    frame["dok_data"] = [date.strftime("%Y-%m-%d") for date in dates]
    frame["transaction_year"] = [date.year for date in dates]
    frame["transaction_month"] = [date.month for date in dates]
    frame["lon"] = 21.0
    frame["lat"] = 52.1
    frame["lok_id_lokalu"] = [
        f"146513_8.10{index}.10_BUD.{index}_LOK" for index in range(rows)
    ]
    frame["tran_wersja_id"] = pd.Timestamp("2026-01-01")
    frame["geometry"] = [
        Point(x, y).wkb
        for x, y in zip(frame["x"], frame["y"], strict=True)
    ]
    return frame


@pytest.fixture
def feature_frame() -> pd.DataFrame:
    """Return a varied feature-only frame."""
    return make_feature_frame()


@pytest.fixture
def source_frame() -> pd.DataFrame:
    """Return a varied source-like frame."""
    return make_source_frame()
