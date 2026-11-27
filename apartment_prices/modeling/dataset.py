"""Load, validate and split the flat-price modeling dataset."""

from __future__ import annotations

from dataclasses import dataclass
import logging

import numpy as np
import pandas as pd
from shapely import wkb

from apartment_prices.modeling.config import PreprocessingConfig
from apartment_prices.modeling.schema import (
    DATE_COLUMN,
    DROPPED_COLUMN_REASONS,
    FEATURE_COLUMNS,
    HELPER_SOURCE_COLUMNS,
    TARGET,
    TRANSACTION_ID,
)

LOGGER = logging.getLogger(__name__)

BUILDING_KEY_PATTERN = r"^(.*?_BUD)(?:\.\d+)?(?:_LOK.*)?$"
SPLIT_NAMES: tuple[str, ...] = ("train", "validation", "test")


@dataclass(frozen=True)
class PreparedDataset:
    """Modeling rows plus a JSON-friendly preparation report."""

    frame: pd.DataFrame
    report: dict[str, object]


def load_source(config: PreprocessingConfig) -> pd.DataFrame:
    """Read the enriched transaction parquet and check its contract."""
    if not config.source.exists():
        raise FileNotFoundError(
            f"Source parquet not found: {config.source}. Run the feature pipeline first."
        )
    frame = pd.read_parquet(config.source)
    validate_source_columns(frame)
    return frame


def validate_source_columns(frame: pd.DataFrame) -> None:
    """Ensure every source column is explicitly classified as feature/helper/drop."""
    expected = set(FEATURE_COLUMNS) | {TARGET, TRANSACTION_ID}
    expected |= set(HELPER_SOURCE_COLUMNS)
    expected |= set(DROPPED_COLUMN_REASONS)

    unknown = sorted(set(frame.columns) - expected)
    if unknown:
        raise ValueError(
            "Source parquet has unclassified columns; add them to the feature "
            f"roles or DROPPED_COLUMN_REASONS: {unknown}"
        )

    missing = sorted(set(FEATURE_COLUMNS) - set(frame.columns))
    if missing:
        raise ValueError(f"Source parquet is missing expected features: {missing}")
    if TARGET not in frame.columns:
        raise ValueError(f"Source parquet is missing the target column: {TARGET}")


def prepare_modeling_frame(
    frame: pd.DataFrame, config: PreprocessingConfig
) -> PreparedDataset:
    """Apply target hygiene, parse dates, assign splits and spatial groups."""
    report: dict[str, object] = {
        "source_rows": int(len(frame)),
        "source_columns": int(len(frame.columns)),
    }

    if frame[TRANSACTION_ID].duplicated().any():
        duplicates = int(frame[TRANSACTION_ID].duplicated().sum())
        raise ValueError(f"{TRANSACTION_ID} is not unique ({duplicates} duplicates).")

    frame = frame.copy()
    frame = _drop_invalid_targets(frame, config, report)
    frame = _parse_dates(frame, report)
    frame = _assign_splits(frame, config, report)
    frame = _assign_building_keys(frame)
    frame["spatial_group_id"] = assign_spatial_groups(
        frame, config.split.spatial_cell_size_m
    )

    frame = frame.set_index(TRANSACTION_ID, drop=True)
    frame.index.name = TRANSACTION_ID

    report["rows_after_preparation"] = int(len(frame))
    report["split_rows"] = {
        name: int((frame["split"] == name).sum()) for name in SPLIT_NAMES
    }
    empty = [name for name in SPLIT_NAMES if report["split_rows"][name] == 0]
    if empty:
        raise ValueError(f"Empty split(s) after preparation: {empty}")

    return PreparedDataset(frame=frame, report=report)


def _drop_invalid_targets(
    frame: pd.DataFrame, config: PreprocessingConfig, report: dict[str, object]
) -> pd.DataFrame:
    """Drop rows whose target is missing, non-finite or outside the guard rails."""
    target = pd.to_numeric(frame[TARGET], errors="coerce")
    missing = target.isna()
    non_finite = ~np.isfinite(target) & ~missing

    invalid = missing | non_finite
    below = pd.Series(False, index=frame.index)
    above = pd.Series(False, index=frame.index)
    if config.target_min is not None:
        below = target < config.target_min
        invalid |= below
    if config.target_max is not None:
        above = target > config.target_max
        invalid |= above

    dropped = {
        "target_missing": int(missing.sum()),
        "target_non_finite": int(non_finite.sum()),
        "target_below_min": int(below.sum()),
        "target_above_max": int(above.sum()),
    }
    report["dropped_target"] = dropped
    report["target_rows_dropped"] = int(invalid.sum())

    if invalid.any():
        LOGGER.warning(
            "Dropping %s rows with invalid target (%s).",
            int(invalid.sum()),
            dropped,
        )
    return frame.loc[~invalid].copy()


def _parse_dates(frame: pd.DataFrame, report: dict[str, object]) -> pd.DataFrame:
    """Parse the transaction date and drop rows without a usable date."""
    dates = pd.to_datetime(frame[DATE_COLUMN], errors="coerce")
    invalid = dates.isna()
    report["dropped_invalid_date"] = int(invalid.sum())
    if invalid.any():
        LOGGER.warning("Dropping %s rows without a valid %s.", int(invalid.sum()), DATE_COLUMN)
    frame = frame.loc[~invalid].copy()
    frame[DATE_COLUMN] = dates.loc[~invalid]
    return frame


def _assign_splits(
    frame: pd.DataFrame, config: PreprocessingConfig, report: dict[str, object]
) -> pd.DataFrame:
    """Assign out-of-time splits on the transaction date."""
    split_config = config.split
    dates = frame[DATE_COLUMN]
    train_end = pd.Timestamp(split_config.train_end)
    validation_start = pd.Timestamp(split_config.validation_start)
    validation_end = pd.Timestamp(split_config.validation_end)
    test_start = pd.Timestamp(split_config.test_start)
    test_end = (
        pd.Timestamp(split_config.test_end) if split_config.test_end is not None else None
    )

    split = pd.Series("unassigned", index=frame.index, dtype="object")
    split[dates <= train_end] = "train"
    split[(dates >= validation_start) & (dates <= validation_end)] = "validation"
    test_mask = dates >= test_start
    if test_end is not None:
        test_mask &= dates <= test_end
    split[test_mask] = "test"

    unassigned = split.eq("unassigned")
    report["dropped_unassigned_date"] = int(unassigned.sum())
    if unassigned.any():
        LOGGER.warning(
            "Dropping %s rows outside the configured split ranges.", int(unassigned.sum())
        )
    frame = frame.loc[~unassigned].copy()
    frame["split"] = split.loc[~unassigned]
    return frame


def _assign_building_keys(frame: pd.DataFrame) -> pd.DataFrame:
    """Extract the cadastral building key embedded in ``lok_id_lokalu``."""
    keys = frame["lok_id_lokalu"].astype("string").str.extract(
        BUILDING_KEY_PATTERN, expand=False
    )
    frame["building_key"] = keys.astype("object").where(keys.notna(), None)
    return frame


def assign_spatial_groups(frame: pd.DataFrame, cell_size_m: float) -> pd.Series:
    """Assign a grid cell to every row, keeping each building in one group.

    The grid is defined in EPSG:2180 metres.  Transactions from the same
    cadastral building are moved to the building's modal cell so a building can
    never straddle two CV folds.  The result is a validation helper only.
    """
    if cell_size_m <= 0:
        raise ValueError("spatial_cell_size_m must be positive.")

    x = frame["x"].to_numpy(dtype="float64")
    y = frame["y"].to_numpy(dtype="float64")
    if not np.isfinite(x).all() or not np.isfinite(y).all():
        raise ValueError("Spatial grouping requires finite x/y coordinates.")

    cell_x = np.floor(x / cell_size_m).astype("int64")
    cell_y = np.floor(y / cell_size_m).astype("int64")
    cells = pd.Series(
        [f"cell_{cx}_{cy}" for cx, cy in zip(cell_x, cell_y)],
        index=frame.index,
        dtype="object",
    )

    if "building_key" in frame.columns:
        keys = frame["building_key"]
    else:
        keys = pd.Series(None, index=frame.index, dtype="object")
    has_key = keys.notna()
    if has_key.any():
        majority_cell = (
            pd.DataFrame({"key": keys[has_key], "cell": cells[has_key]})
            .groupby("key", sort=False)["cell"]
            .agg(lambda values: values.mode().iloc[0])
        )
        cells.loc[has_key] = keys.loc[has_key].map(majority_cell)

    return cells


def helper_frame(frame: pd.DataFrame) -> pd.DataFrame:
    """Build the validation-only side table (never model input)."""
    helpers = pd.DataFrame(index=frame.index)
    helpers["split"] = frame["split"]
    helpers["dok_data"] = frame[DATE_COLUMN]
    helpers["transaction_year"] = frame[DATE_COLUMN].dt.year.astype("int64")
    helpers["transaction_month"] = frame[DATE_COLUMN].dt.month.astype("int64")
    helpers["price_per_sqm"] = frame["price_per_sqm"].astype("float64")
    helpers["x"] = frame["x"].astype("float64")
    helpers["y"] = frame["y"].astype("float64")
    helpers["lon"] = frame["lon"].astype("float64")
    helpers["lat"] = frame["lat"].astype("float64")
    helpers["lok_id_lokalu"] = frame["lok_id_lokalu"]
    helpers["building_key"] = frame["building_key"]
    helpers["spatial_group_id"] = frame["spatial_group_id"]
    helpers["tran_wersja_id"] = frame["tran_wersja_id"]
    helpers["geometry_wkt"] = frame["geometry"].map(_geometry_to_wkt)
    return helpers


def raw_features_frame(frame: pd.DataFrame) -> pd.DataFrame:
    """Return the raw selected features plus split, for per-fold refits."""
    raw = frame.loc[:, list(FEATURE_COLUMNS)].copy()
    raw.insert(0, "split", frame["split"])
    return raw


def targets_frame(frame: pd.DataFrame) -> pd.DataFrame:
    """Return the target plus split, aligned on the transaction id index."""
    targets = pd.DataFrame(
        {
            "split": frame["split"],
            TARGET: pd.to_numeric(frame[TARGET], errors="raise").astype("float64"),
        },
        index=frame.index,
    )
    return targets


def _geometry_to_wkt(value: object) -> str | None:
    """Convert the stored WKB geometry to readable WKT for the helper table."""
    if value is None:
        return None
    if isinstance(value, (bytes, bytearray, memoryview)):
        return wkb.loads(bytes(value)).wkt
    if isinstance(value, float) and np.isnan(value):
        return None
    return str(value)
