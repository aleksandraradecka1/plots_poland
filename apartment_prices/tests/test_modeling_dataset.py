"""Test the model-side dataset preparation and split helpers."""

from dataclasses import replace

import pandas as pd
import pytest

from apartment_prices.modeling.config import PreprocessingConfig
from apartment_prices.modeling.dataset import (
    assign_spatial_groups,
    helper_frame,
    prepare_modeling_frame,
    raw_features_frame,
    targets_frame,
    validate_source_columns,
)
from apartment_prices.modeling.schema import (
    DROPPED_COLUMN_REASONS,
    FEATURE_COLUMNS,
    TARGET,
    TRANSACTION_ID,
)


def test_feature_roles_cannot_overlap() -> None:
    """Keep raw, target, helper and predictor roles mutually exclusive."""
    features = set(FEATURE_COLUMNS)

    assert TARGET not in features
    assert TRANSACTION_ID not in features
    assert not features & set(DROPPED_COLUMN_REASONS)
    assert "transaction_year" not in features
    assert "transaction_month" not in features
    assert "lon" not in features and "lat" not in features
    assert "market_segment" in features
    assert "tran_rodzaj_rynku" in DROPPED_COLUMN_REASONS
    assert "building_source" in DROPPED_COLUMN_REASONS
    assert not features & {
        "price_per_sqm",
        "tran_cena_brutto",
        "tran_cena_brutto_norm",
        "tran_vat",
        "lon",
        "lat",
        "geometry",
    }


def test_rejects_unclassified_source_columns(source_frame: pd.DataFrame) -> None:
    """Fail instead of silently ignoring a new raw/leaky source column."""
    source_frame["mystery_column"] = 1.0

    with pytest.raises(ValueError, match="unclassified columns"):
        validate_source_columns(source_frame)


def test_prepare_splits_by_date_and_drops_invalid_targets(
    source_frame: pd.DataFrame,
) -> None:
    """Assign out-of-time splits and drop sub-floor target values."""
    source_frame.loc[0, TARGET] = 0.5
    source_frame.loc[1, TARGET] = 25_000.0

    prepared = prepare_modeling_frame(source_frame, PreprocessingConfig())
    frame = prepared.frame

    assert prepared.report["target_rows_dropped"] == 1
    assert "tx000" not in frame.index
    assert set(frame["split"]) == {"train", "validation", "test"}
    assert prepared.report["split_rows"] == {"train": 39, "validation": 10, "test": 10}
    assert frame.loc[frame["split"] == "validation", "dok_data"].dt.year.eq(2024).all()
    assert frame.loc[frame["split"] == "test", "dok_data"].dt.year.eq(2025).all()


def test_same_building_keeps_one_spatial_group(source_frame: pd.DataFrame) -> None:
    """Move a building's transactions to its modal cell if coordinates differ."""
    source_frame.loc[0, "lok_id_lokalu"] = "146513_8.10.1_BUD.7_LOK"
    source_frame.loc[1, "lok_id_lokalu"] = "146513_8.10.1_BUD.7_LOK"
    source_frame.loc[1, "x"] = 499_999.0

    prepared = prepare_modeling_frame(source_frame, PreprocessingConfig())
    frame = prepared.frame

    assert frame.loc["tx000", "building_key"] == "146513_8.10.1_BUD"
    assert (
        frame.loc["tx000", "spatial_group_id"]
        == frame.loc["tx001", "spatial_group_id"]
    )


def test_spatial_groups_are_stable_grid_cells(source_frame: pd.DataFrame) -> None:
    """Use the configured metric cell size and keep building-less points in cells."""
    source_frame["x"] = [400_000.0, 400_100.0, 400_400.0, 400_600.0] * 15
    source_frame["y"] = 600_000.0
    source_frame["lok_id_lokalu"] = None

    groups = assign_spatial_groups(source_frame, cell_size_m=250.0)

    assert groups.iloc[0] == groups.iloc[1]
    assert groups.iloc[0] != groups.iloc[2]
    assert groups.iloc[0].startswith("cell_")


def test_helper_and_raw_tables_keep_splits_aligned(source_frame: pd.DataFrame) -> None:
    """Keep helpers/raw features/targets aligned on the transaction id index."""
    prepared = prepare_modeling_frame(source_frame, PreprocessingConfig())
    frame = prepared.frame

    helpers = helper_frame(frame)
    raw = raw_features_frame(frame)
    targets = targets_frame(frame)

    assert helpers.index.equals(raw.index)
    assert targets.index.equals(raw.index)
    assert raw.index.name == "transaction_id"
    assert set(FEATURE_COLUMNS).issubset(raw.columns)
    assert "transaction_year" not in raw.columns
    assert "spatial_group_id" in helpers.columns
    assert "geometry_wkt" in helpers.columns
    assert targets[TARGET].gt(0).all()

    custom = replace(PreprocessingConfig(), target_min=None)
    kept = prepare_modeling_frame(source_frame, custom)
    assert len(kept.frame) == len(source_frame)


def test_geometry_wkt_is_readable(source_frame: pd.DataFrame) -> None:
    """Convert WKB geometry to WKT in the helper table."""
    prepared = prepare_modeling_frame(source_frame, PreprocessingConfig())
    helpers = helper_frame(prepared.frame)

    assert helpers["geometry_wkt"].iloc[0].startswith("POINT")
