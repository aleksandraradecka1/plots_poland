"""Build model-ready train/validation/test matrices from the feature parquet.

Usage (from the repository root)::

    uv run python -m apartment_prices.modeling.run_preprocessing

The preprocessor is fitted on the training split only, then applied unchanged to
validation and test.  Raw features, targets and validation helpers are also
written so a model-side spatial CV can refit the preprocessor inside each fold.
"""

from __future__ import annotations

import argparse
from dataclasses import asdict
from datetime import datetime, timezone
import json
import logging
from pathlib import Path

import joblib
import numpy as np
import pandas as pd

from apartment_prices.modeling.config import PreprocessingConfig
from apartment_prices.modeling.dataset import (
    SPLIT_NAMES,
    helper_frame,
    load_source,
    prepare_modeling_frame,
    raw_features_frame,
    targets_frame,
)
from apartment_prices.modeling.preprocessing import FlatPricePreprocessor
from apartment_prices.modeling.schema import (
    DATE_COLUMN,
    DROPPED_COLUMN_REASONS,
    FEATURE_COLUMNS,
    TARGET,
)
from price_data.utils import setup_file_logger

LOGGER = logging.getLogger("apartment_prices.modeling")


def run(config: PreprocessingConfig | None = None) -> dict[str, object]:
    """Execute preparation, fit-on-train preprocessing and persist all outputs."""
    config = config or PreprocessingConfig()
    _configure_logging(config)

    LOGGER.info("Loading source parquet %s", config.source)
    source = load_source(config)
    prepared = prepare_modeling_frame(source, config)
    frame = prepared.frame

    LOGGER.info(
        "Prepared %s rows: %s",
        len(frame),
        prepared.report["split_rows"],
    )

    preprocessor = FlatPricePreprocessor(config)
    train = frame.loc[frame["split"] == "train"]
    LOGGER.info("Fitting preprocessing on %s training rows", len(train))
    preprocessor.fit(train.loc[:, list(FEATURE_COLUMNS)])

    processed: dict[str, pd.DataFrame] = {}
    for split in SPLIT_NAMES:
        subset = frame.loc[frame["split"] == split]
        transformed = preprocessor.transform(subset.loc[:, list(FEATURE_COLUMNS)])
        transformed.index.name = frame.index.name
        processed[split] = transformed
        LOGGER.info(
            "Transformed %s: %s rows x %s features",
            split,
            transformed.shape[0],
            transformed.shape[1],
        )
        _check_split(transformed, targets_frame(subset))

    checks = _run_checks(processed, preprocessor)
    outputs = _write_outputs(config, frame, processed, preprocessor, prepared.report, checks)

    report = _build_report(
        config=config,
        prepared_report=prepared.report,
        frame=frame,
        processed=processed,
        preprocessor=preprocessor,
        checks=checks,
        outputs=outputs + ["preprocessing_report.json"],
    )
    report_path = config.output_dir / "preprocessing_report.json"
    _write_json(report, report_path)
    LOGGER.info("Wrote report to %s", report_path)
    return report


def _configure_logging(config: PreprocessingConfig) -> None:
    """Send progress to the console and to ``apartment_prices/logs``."""
    setup_file_logger(LOGGER, "FlatPricePreprocessing", log_dir=config.log_dir)
    if not any(type(handler) is logging.StreamHandler for handler in LOGGER.handlers):
        console = logging.StreamHandler()
        console.setFormatter(
            logging.Formatter("%(asctime)s  %(levelname)s  %(message)s")
        )
        LOGGER.addHandler(console)
    LOGGER.setLevel(logging.INFO)


def _check_split(features: pd.DataFrame, targets: pd.DataFrame) -> None:
    """Assert the core model-ready invariants for one split."""
    if len(features) != len(targets):
        raise ValueError("Feature/target row count mismatch.")
    if not features.index.equals(targets.index):
        raise ValueError("Feature/target index mismatch.")
    if features.columns.duplicated().any():
        raise ValueError("Duplicate output feature columns.")
    values = features.to_numpy(dtype="float64")
    if not np.isfinite(values).all():
        raise ValueError("Non-finite value in processed features.")
    target_values = targets[TARGET].to_numpy(dtype="float64")
    if not np.isfinite(target_values).all() or (target_values <= 0).any():
        raise ValueError("Invalid target values after preparation.")


def _run_checks(
    processed: dict[str, pd.DataFrame], preprocessor: FlatPricePreprocessor
) -> dict[str, object]:
    """Collect the plan's sanity checks as reportable facts."""
    feature_names = list(preprocessor.get_feature_names_out())
    all_index = pd.Index([])
    for split in SPLIT_NAMES:
        all_index = all_index.append(processed[split].index)
    if all_index.duplicated().any():
        raise ValueError("A transaction id appears in more than one split.")

    constant_columns = [
        column
        for column in processed["train"].columns
        if processed["train"][column].nunique(dropna=False) <= 1
    ]
    if constant_columns:
        raise ValueError(f"Constant columns in the training matrix: {constant_columns}")

    return {
        "no_nan_or_inf": True,
        "no_duplicate_columns": True,
        "no_duplicate_transactions": True,
        "no_constant_train_columns": True,
        "n_output_features": len(feature_names),
        "train_fit_rows": int(len(processed["train"])),
    }


def _write_outputs(
    config: PreprocessingConfig,
    frame: pd.DataFrame,
    processed: dict[str, pd.DataFrame],
    preprocessor: FlatPricePreprocessor,
    prepared_report: dict[str, object],
    checks: dict[str, object],
) -> list[str]:
    """Persist processed splits, raw tables, preprocessor and metadata."""
    output_dir = config.output_dir
    output_dir.mkdir(parents=True, exist_ok=True)
    written: list[str] = []

    def write_parquet(data: pd.DataFrame, name: str) -> None:
        path = output_dir / name
        data.to_parquet(path)
        written.append(name)

    for split in SPLIT_NAMES:
        subset = frame.loc[frame["split"] == split]
        write_parquet(processed[split], f"X_{split}.parquet")
        write_parquet(
            targets_frame(subset).loc[:, [config.target]], f"y_{split}.parquet"
        )
        write_parquet(helper_frame(subset), f"helpers_{split}.parquet")

    # Raw tables keep the per-fold refit possible: join on transaction_id, use
    # only FEATURE_COLUMNS as X, and refit a fresh preprocessor per spatial fold.
    write_parquet(raw_features_frame(frame), "raw_features.parquet")
    write_parquet(targets_frame(frame), "targets.parquet")
    write_parquet(helper_frame(frame), "helpers.parquet")

    joblib.dump(preprocessor, output_dir / "preprocessor.joblib")
    written.append("preprocessor.joblib")

    feature_metadata = {
        "target": TARGET,
        "transaction_id_index": frame.index.name,
        "source_features": {
            "numeric": list(config.numeric_features),
            "categorical": list(config.categorical_features),
            "boolean": list(config.boolean_features),
            "tri_state": list(config.tri_state_features),
        },
        "log1p_features": list(config.log1p_features),
        "winsorize_features": list(config.winsorize_features),
        "output_features": list(preprocessor.get_feature_names_out()),
    }
    _write_json(feature_metadata, output_dir / "feature_names.json")
    written.append("feature_names.json")

    run_config = asdict(config)
    run_config["generated_at"] = datetime.now(timezone.utc).isoformat()
    run_config["preparation_report"] = prepared_report
    run_config["checks"] = checks
    _write_json(run_config, output_dir / "run_config.json")
    written.append("run_config.json")

    _write_output_readme(output_dir)
    written.append("README.md")
    return written


def _build_report(
    config: PreprocessingConfig,
    prepared_report: dict[str, object],
    frame: pd.DataFrame,
    processed: dict[str, pd.DataFrame],
    preprocessor: FlatPricePreprocessor,
    checks: dict[str, object],
    outputs: list[str],
) -> dict[str, object]:
    """Assemble a human-readable JSON report of the run."""
    return {
        "generated_at": datetime.now(timezone.utc).isoformat(),
        "source": str(config.source),
        "target": TARGET,
        "preparation": prepared_report,
        "split_summary": _split_summary(frame),
        "target_summary": {
            split: _target_summary(frame.loc[frame["split"] == split])
            for split in SPLIT_NAMES
        },
        "missingness_percent": _missingness(frame),
        "spatial_groups": {
            "cell_size_m": config.split.spatial_cell_size_m,
            "n_groups": int(frame["spatial_group_id"].nunique()),
            "max_rows_per_group": int(
                frame["spatial_group_id"].value_counts().max()
            ),
        },
        "feature_roles": {
            "numeric": list(config.numeric_features),
            "categorical": list(config.categorical_features),
            "boolean": list(config.boolean_features),
            "tri_state": list(config.tri_state_features),
            "dropped": DROPPED_COLUMN_REASONS,
        },
        "output_features": list(preprocessor.get_feature_names_out()),
        "checks": checks,
        "split_shapes": {
            split: list(processed[split].shape) for split in SPLIT_NAMES
        },
        "outputs": outputs,
    }


def _split_summary(frame: pd.DataFrame) -> dict[str, object]:
    """Summarise date coverage and yearly volume for each split."""
    summary: dict[str, object] = {}
    for split in SPLIT_NAMES:
        subset = frame.loc[frame["split"] == split]
        years = subset[DATE_COLUMN].dt.year.value_counts().sort_index()
        summary[split] = {
            "rows": int(len(subset)),
            "start": str(subset[DATE_COLUMN].min().date()),
            "end": str(subset[DATE_COLUMN].max().date()),
            "years": {str(int(year)): int(count) for year, count in years.items()},
        }
    return summary


def _target_summary(frame: pd.DataFrame) -> dict[str, float | int]:
    """Return compact target statistics for one split."""
    values = pd.to_numeric(frame[TARGET], errors="coerce").dropna()
    return {
        "rows": int(len(values)),
        "mean": round(float(values.mean()), 4),
        "std": round(float(values.std()), 4),
        "min": round(float(values.min()), 4),
        "p01": round(float(values.quantile(0.01)), 4),
        "median": round(float(values.median()), 4),
        "p99": round(float(values.quantile(0.99)), 4),
        "max": round(float(values.max()), 4),
    }


def _missingness(frame: pd.DataFrame) -> dict[str, dict[str, float]]:
    """Report raw-feature missingness overall and per split."""
    report: dict[str, dict[str, float]] = {}
    for column in FEATURE_COLUMNS:
        entry = {
            "overall": round(float(frame[column].isna().mean() * 100), 2),
        }
        for split in SPLIT_NAMES:
            subset = frame.loc[frame["split"] == split]
            entry[split] = round(float(subset[column].isna().mean() * 100), 2)
        report[column] = entry
    return report


def _write_json(payload: object, path: Path) -> None:
    """Write JSON with dates, paths and numpy scalars converted to primitives."""
    with Path(path).open("w", encoding="utf-8") as stream:
        json.dump(payload, stream, indent=2, ensure_ascii=False, default=_json_default)
        stream.write("\n")


def _json_default(value: object) -> object:
    """Serialise the few non-JSON types used in the report."""
    if isinstance(value, Path):
        return str(value)
    if isinstance(value, (datetime, pd.Timestamp)):
        return value.isoformat()
    if isinstance(value, (np.integer, np.floating)):
        return value.item()
    return str(value)


def _write_output_readme(output_dir: Path) -> None:
    """Explain the generated artifact layout next to the artifacts themselves."""
    text = """# Model-ready flat-price data

Generated by `python -m apartment_prices.modeling.run_preprocessing`.

- `X_train.parquet`, `X_validation.parquet`, `X_test.parquet` — processed numeric
  feature matrices, index = `transaction_id`. Feed directly to a model.
- `y_train.parquet`, `y_validation.parquet`, `y_test.parquet` — target
  `price_per_sqm_norm`, index = `transaction_id`, same row order as `X_*`.
- `helpers_{split}.parquet` — dates, coordinates, building key and
  `spatial_group_id` for validation/CV only. Never model features.
- `raw_features.parquet` — raw selected feature columns plus `split`, for
  refitting the preprocessor inside each spatial CV fold.
- `targets.parquet` — target plus `split` for all rows.
- `helpers.parquet` — helper side table for all rows.
- `preprocessor.joblib` — fitted `FlatPricePreprocessor` (fit on train only).
- `feature_names.json` — source/output feature names and roles.
- `run_config.json` — exact configuration and preparation counts.
- `preprocessing_report.json` — split coverage, target stats, missingness,
  dropped-column reasons and checks.

Use `spatial_group_id` with `GroupKFold` and fit a **fresh**
`FlatPricePreprocessor` on each fold's training rows. Do not refit on
validation/test.
"""
    (Path(output_dir) / "README.md").write_text(text, encoding="utf-8")


def main() -> None:
    """Parse optional path arguments and run the preprocessing."""
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument(
        "--source",
        type=Path,
        default=PreprocessingConfig.source,
        help="Enriched feature parquet.",
    )
    parser.add_argument(
        "--output-dir",
        type=Path,
        default=PreprocessingConfig.output_dir,
        help="Directory for model-ready outputs.",
    )
    args = parser.parse_args()

    config = PreprocessingConfig(source=args.source, output_dir=args.output_dir)
    run(config)


if __name__ == "__main__":
    main()
