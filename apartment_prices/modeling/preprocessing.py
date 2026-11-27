"""Train-fitted preprocessing for the flat-price model.

``FlatPricePreprocessor`` turns the raw selected feature columns into a dense,
finite, numeric matrix.  It implements the plan's order of operations:

1. sanitise dtypes and map categorical sentinels to ``__unknown__``;
2. winsorise (train quantiles), then ``log1p`` the skewed non-negative columns;
3. fill structural missings with zero (ancillary area/ratio, rooms == 0);
4. median-impute remaining numeric missings and add ``*_was_missing`` flags;
5. one-hot categoricals with train-fitted vocabularies (``__unknown__`` for
   unseen values, ``__other__`` for train-rare values);
6. convert booleans to 0/1 and ``has_elevator`` to a tri-state;
7. standard-scale the numeric block last.

Every data-derived value (winsor bounds, medians, indicator list, category
vocabulary, scaler statistics) is learned in ``fit`` and reused unchanged in
``transform``, so a fresh instance can be fitted inside each CV fold.
"""

from __future__ import annotations

import numpy as np
import pandas as pd
from sklearn.base import BaseEstimator, TransformerMixin
from sklearn.exceptions import NotFittedError
from sklearn.preprocessing import StandardScaler

from apartment_prices.modeling.config import PreprocessingConfig

_SENTINELS = {"", "nan", "none", "null", "missing", "na", "<na>"}


def _coerce_bool(series: pd.Series) -> pd.Series:
    """Return a nullable 0/1 float series for booleans and boolean-like strings."""

    def convert(value: object) -> float:
        if pd.isna(value):
            return np.nan
        if isinstance(value, (bool, np.bool_)):
            return 1.0 if value else 0.0
        if isinstance(value, (int, float, np.integer, np.floating)):
            if value == 1:
                return 1.0
            if value == 0:
                return 0.0
            return np.nan
        text = str(value).strip().lower()
        if text in {"1", "true", "yes", "y"}:
            return 1.0
        if text in {"0", "false", "no", "n"}:
            return 0.0
        return np.nan

    return series.map(convert).astype("float64")


class FlatPricePreprocessor(BaseEstimator, TransformerMixin):
    """Fit-on-train, model-agnostic preprocessing for flat-price features."""

    def __init__(self, config: PreprocessingConfig | None = None) -> None:
        self.config = config or PreprocessingConfig()

    # ------------------------------------------------------------------ fit
    def fit(self, X: pd.DataFrame, y: object | None = None) -> "FlatPricePreprocessor":
        """Learn all data-derived state from the training rows only."""
        frame = self._sanitise(X)
        self._fit_winsor_bounds(frame)
        frame = self._winsorise(frame)
        frame = self._log1p(frame)
        frame = self._apply_structural_missing(frame)

        self.medians_ = {
            column: self._safe_median(frame[column])
            for column in self.config.numeric_features
        }
        self.missing_indicators_ = [
            column
            for column in self.config.numeric_features
            if frame[column].isna().any()
        ]
        self._fit_categories(frame)
        self.bool_missing_ = {
            column: bool(frame[column].isna().any())
            for column in self.config.boolean_features
        }

        numeric = self._numeric_matrix(frame)
        self.scaler_ = StandardScaler()
        self.scaler_.fit(numeric.to_numpy(dtype="float64"))

        self.feature_names_out_ = (
            list(self._numeric_names())
            + self._categorical_names()
            + self._boolean_names()
        )
        return self

    # ------------------------------------------------------------- transform
    def transform(self, X: pd.DataFrame) -> pd.DataFrame:
        """Apply the fitted preprocessing without touching val/test statistics."""
        if not hasattr(self, "feature_names_out_"):
            raise NotFittedError("FlatPricePreprocessor has not been fitted yet.")

        frame = self._sanitise(X)
        frame = self._winsorise(frame)
        frame = self._log1p(frame)
        frame = self._apply_structural_missing(frame)

        numeric = self._numeric_matrix(frame)
        categorical = self._categorical_matrix(frame)
        boolean = self._boolean_matrix(frame)

        if self.config.scale_numeric:
            scaled = self.scaler_.transform(numeric.to_numpy(dtype="float64"))
            numeric = pd.DataFrame(
                scaled, index=frame.index, columns=numeric.columns
            )

        output = pd.concat([numeric, categorical, boolean], axis=1)
        output = output.loc[:, list(self.feature_names_out_)].astype("float64")
        self._validate_output(output)
        return output

    def get_feature_names_out(self, input_features: object | None = None) -> np.ndarray:
        """Return the fitted output feature names in matrix order."""
        if not hasattr(self, "feature_names_out_"):
            raise NotFittedError("FlatPricePreprocessor has not been fitted yet.")
        return np.asarray(self.feature_names_out_, dtype=object)

    # -------------------------------------------------------------- sanitise
    def _sanitise(self, X: pd.DataFrame) -> pd.DataFrame:
        """Select feature columns and normalise dtypes/sentinels."""
        if not isinstance(X, pd.DataFrame):
            raise TypeError("FlatPricePreprocessor expects a pandas DataFrame.")

        expected = (
            self.config.numeric_features
            + self.config.categorical_features
            + self.config.boolean_features
            + self.config.tri_state_features
        )
        missing = [column for column in expected if column not in X.columns]
        if missing:
            raise ValueError(f"Missing feature columns: {missing}")

        frame = X.loc[:, list(expected)].copy()

        for column in self.config.numeric_features:
            frame[column] = pd.to_numeric(frame[column], errors="coerce").astype(
                "float64"
            )
        for column in self.config.boolean_features + self.config.tri_state_features:
            frame[column] = _coerce_bool(frame[column])
        for column in self.config.categorical_features:
            frame[column] = self._normalise_categories(frame[column])

        return frame.replace([np.inf, -np.inf], np.nan)

    def _normalise_categories(self, series: pd.Series) -> pd.Series:
        """Map nulls and textual sentinels to the reserved unknown token."""
        token = self.config.unknown_token
        text = series.astype("object").map(
            lambda value: "" if pd.isna(value) else str(value).strip()
        )
        text = text.map(lambda value: token if value.lower() in _SENTINELS else value)
        return text.astype("object")

    # ------------------------------------------------------------- numeric
    def _fit_winsor_bounds(self, frame: pd.DataFrame) -> None:
        """Learn train percentile bounds for heavy-tailed numeric columns."""
        low, high = self.config.winsor_limits
        self.winsor_bounds_: dict[str, tuple[float, float]] = {}
        for column in self.config.winsorize_features:
            values = frame[column].to_numpy(dtype="float64")
            finite = values[np.isfinite(values)]
            if finite.size == 0:
                self.winsor_bounds_[column] = (-np.inf, np.inf)
            else:
                lower, upper = np.percentile(finite, [low, high])
                self.winsor_bounds_[column] = (float(lower), float(upper))

    def _winsorise(self, frame: pd.DataFrame) -> pd.DataFrame:
        """Clip learned columns to the fitted train bounds."""
        for column, (lower, upper) in self.winsor_bounds_.items():
            frame[column] = frame[column].clip(lower=lower, upper=upper)
        return frame

    def _log1p(self, frame: pd.DataFrame) -> pd.DataFrame:
        """Apply a non-negative-preserving log1p to the configured columns."""
        for column in self.config.log1p_features:
            frame[column] = np.log1p(frame[column].clip(lower=0.0))
        return frame

    def _apply_structural_missing(self, frame: pd.DataFrame) -> pd.DataFrame:
        """Fill missingness that is structural, not unknown."""
        frame["ancillary_area"] = frame["ancillary_area"].fillna(0.0)
        frame["ancillary_usable_ratio"] = frame["ancillary_usable_ratio"].fillna(0.0)

        zero_rooms = frame["rooms"].fillna(0.0).eq(0.0)
        frame.loc[zero_rooms, "average_room_size"] = frame.loc[
            zero_rooms, "average_room_size"
        ].fillna(0.0)
        return frame

    @staticmethod
    def _safe_median(series: pd.Series) -> float:
        """Return the train median, or zero for an all-missing column."""
        median = series.median()
        return 0.0 if pd.isna(median) else float(median)

    def _numeric_matrix(self, frame: pd.DataFrame) -> pd.DataFrame:
        """Impute numeric columns and append indicators, in stable order."""
        indicators = pd.DataFrame(
            {
                f"{column}_was_missing": frame[column].isna().astype("float64")
                for column in self.missing_indicators_
            },
            index=frame.index,
        )
        rooms_is_zero = pd.Series(
            frame["rooms"].fillna(0.0).eq(0.0).astype("float64"),
            index=frame.index,
            name="rooms_is_zero",
        )

        filled = frame.loc[:, list(self.config.numeric_features)].copy()
        for column in self.config.numeric_features:
            filled[column] = filled[column].fillna(self.medians_[column])

        return pd.concat([filled, indicators, rooms_is_zero], axis=1)

    def _numeric_names(self) -> tuple[str, ...]:
        """Return numeric output names in matrix order."""
        indicators = [
            f"{column}_was_missing" for column in self.missing_indicators_
        ]
        return (
            tuple(self.config.numeric_features)
            + tuple(indicators)
            + ("rooms_is_zero",)
        )

    # --------------------------------------------------------- categorical
    def _fit_categories(self, frame: pd.DataFrame) -> None:
        """Learn kept levels, rare levels and unknown/other tokens per column."""
        unknown = self.config.unknown_token
        other = self.config.other_token

        self.categories_: dict[str, list[str]] = {}
        self.rare_values_: dict[str, set[str]] = {}
        for column in self.config.categorical_features:
            values = frame[column].astype(str)
            counts = values.value_counts()
            kept = {
                value
                for value, count in counts.items()
                if count >= self.config.cat_min_frequency
            }
            # Keep __unknown__ only when the training split actually contains
            # it; otherwise unseen val/test values safely produce all-zero
            # one-hot rows instead of a constant train column.
            if unknown in counts.index:
                kept.add(unknown)
            rare = {value for value in counts.index if value not in kept}

            levels = sorted(kept - {unknown})
            if unknown in kept:
                levels.append(unknown)
            if rare:
                levels.append(other)

            self.categories_[column] = levels
            self.rare_values_[column] = rare

    def _categorical_matrix(self, frame: pd.DataFrame) -> pd.DataFrame:
        """One-hot encode categoricals using the fitted train vocabulary."""
        unknown = self.config.unknown_token
        other = self.config.other_token
        blocks: list[pd.Series] = []

        for column in self.config.categorical_features:
            kept = set(self.categories_[column]) - {unknown, other}
            rare = self.rare_values_[column]
            values = frame[column].astype(str)

            def clean(value: str) -> str:
                if value in kept:
                    return value
                if value in rare:
                    return other
                return unknown

            cleaned = values.map(clean)
            for level in self.categories_[column]:
                blocks.append(
                    pd.Series(
                        cleaned.eq(level).astype("float64"),
                        index=frame.index,
                        name=self._category_name(column, level),
                    )
                )

        if not blocks:
            return pd.DataFrame(index=frame.index)
        return pd.concat(blocks, axis=1)

    def _category_name(self, column: str, level: str) -> str:
        """Return the plan's stable one-hot column name."""
        if level == self.config.unknown_token:
            return f"{column}__unknown"
        if level == self.config.other_token:
            return f"{column}__other"
        return f"{column}_{level}"

    def _categorical_names(self) -> list[str]:
        """Return categorical output names in matrix order."""
        return [
            self._category_name(column, level)
            for column in self.config.categorical_features
            for level in self.categories_[column]
        ]

    # ------------------------------------------------------------- boolean
    def _boolean_matrix(self, frame: pd.DataFrame) -> pd.DataFrame:
        """Convert booleans to 0/1 and nullable booleans to tri-state columns."""
        blocks: list[pd.Series] = []

        for column in self.config.boolean_features:
            values = frame[column]
            blocks.append(
                pd.Series(
                    values.eq(1.0).astype("float64"),
                    index=frame.index,
                    name=column,
                )
            )
            if self.bool_missing_[column]:
                blocks.append(
                    pd.Series(
                        values.isna().astype("float64"),
                        index=frame.index,
                        name=f"{column}_was_missing",
                    )
                )

        for column in self.config.tri_state_features:
            values = frame[column]
            blocks.extend(
                [
                    pd.Series(
                        values.eq(1.0).astype("float64"),
                        index=frame.index,
                        name=f"{column}_1",
                    ),
                    pd.Series(
                        values.eq(0.0).astype("float64"),
                        index=frame.index,
                        name=f"{column}_0",
                    ),
                    pd.Series(
                        values.isna().astype("float64"),
                        index=frame.index,
                        name=f"{column}__unknown",
                    ),
                ]
            )

        if not blocks:
            return pd.DataFrame(index=frame.index)
        return pd.concat(blocks, axis=1)

    def _boolean_names(self) -> list[str]:
        """Return boolean/tri-state output names in matrix order."""
        names: list[str] = []
        for column in self.config.boolean_features:
            names.append(column)
            if self.bool_missing_[column]:
                names.append(f"{column}_was_missing")
        for column in self.config.tri_state_features:
            names.extend(
                [f"{column}_1", f"{column}_0", f"{column}__unknown"]
            )
        return names

    # ------------------------------------------------------------ lifecycle
    @staticmethod
    def _validate_output(output: pd.DataFrame) -> None:
        """Fail loudly if the processed matrix is not model-ready."""
        if output.columns.duplicated().any():
            duplicates = output.columns[output.columns.duplicated()].tolist()
            raise ValueError(f"Duplicate output columns: {duplicates}")
        if output.isna().to_numpy().any():
            raise ValueError("Output contains NaN values after preprocessing.")
        values = output.to_numpy(dtype="float64")
        if not np.isfinite(values).all():
            raise ValueError("Output contains infinite values after preprocessing.")
