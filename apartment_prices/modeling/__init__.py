"""Model-side data preparation for the flat-price model."""

from apartment_prices.modeling.schema import (
    BOOLEAN_FEATURES,
    CATEGORICAL_FEATURES,
    FEATURE_COLUMNS,
    LOG1P_FEATURES,
    NUMERIC_FEATURES,
    TARGET,
    TRI_STATE_FEATURES,
    WINSORIZE_FEATURES,
)

__all__ = [
    "BOOLEAN_FEATURES",
    "CATEGORICAL_FEATURES",
    "FEATURE_COLUMNS",
    "LOG1P_FEATURES",
    "NUMERIC_FEATURES",
    "TARGET",
    "TRI_STATE_FEATURES",
    "WINSORIZE_FEATURES",
]
