"""Configuration for model-side preprocessing and out-of-time splitting."""

from __future__ import annotations

from dataclasses import dataclass, field
from pathlib import Path

from apartment_prices.modeling.schema import (
    BOOLEAN_FEATURES,
    CATEGORICAL_FEATURES,
    LOG1P_FEATURES,
    NUMERIC_FEATURES,
    TARGET,
    TRI_STATE_FEATURES,
    WINSORIZE_FEATURES,
)

DEFAULT_SOURCE = Path("apartment_prices/output_data/lokale_ursynow_features.parquet")
DEFAULT_OUTPUT_DIR = Path("apartment_prices/output_data/model_ready")


@dataclass(frozen=True)
class SplitConfig:
    """Out-of-time boundaries and the spatial block size.

    Defaults follow the validation plan's example split.  The data volume was
    checked before fixing them: train 10,495 rows, validation 1,191, test 1,270.
    ``test_end=None`` means "all remaining transactions".
    """

    train_end: str = "2023-12-31"
    validation_start: str = "2024-01-01"
    validation_end: str = "2024-12-31"
    test_start: str = "2025-01-01"
    test_end: str | None = None
    spatial_cell_size_m: float = 250.0


@dataclass(frozen=True)
class PreprocessingConfig:
    """Paths, feature roles and fitted-transform settings.

    ``target_min`` is a data-quality guard on top of the plan's "drop target
    <= 0" rule: the extract contains transactions with a gross price of 1-2 PLN,
    which yield targets below 1 PLN/m2 and are clearly data-entry errors.  Set it
    to ``None`` to keep those rows.
    """

    source: Path = DEFAULT_SOURCE
    output_dir: Path = DEFAULT_OUTPUT_DIR
    log_dir: Path = Path("apartment_prices/logs")
    target: str = TARGET
    target_min: float | None = 1000.0
    target_max: float | None = None

    numeric_features: tuple[str, ...] = NUMERIC_FEATURES
    categorical_features: tuple[str, ...] = CATEGORICAL_FEATURES
    boolean_features: tuple[str, ...] = BOOLEAN_FEATURES
    tri_state_features: tuple[str, ...] = TRI_STATE_FEATURES
    log1p_features: tuple[str, ...] = LOG1P_FEATURES
    winsorize_features: tuple[str, ...] = WINSORIZE_FEATURES

    winsor_limits: tuple[float, float] = (0.5, 99.5)
    cat_min_frequency: int = 20
    unknown_token: str = "__unknown__"
    other_token: str = "__other__"
    scale_numeric: bool = True

    split: SplitConfig = field(default_factory=SplitConfig)
