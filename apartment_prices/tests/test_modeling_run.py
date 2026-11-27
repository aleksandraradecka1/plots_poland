"""End-to-end test of the model-ready output writer."""

import pandas as pd

from apartment_prices.modeling.config import PreprocessingConfig
from apartment_prices.modeling.run_preprocessing import run
from apartment_prices.modeling.schema import TARGET


def test_run_writes_processed_splits_and_raw_tables(
    tmp_path, source_frame: pd.DataFrame
) -> None:
    """Fit on train and write X/y/helpers plus reusable metadata."""
    source = tmp_path / "source.parquet"
    source_frame.to_parquet(source)
    output_dir = tmp_path / "model_ready"

    config = PreprocessingConfig(
        source=source,
        output_dir=output_dir,
        log_dir=tmp_path / "logs",
        cat_min_frequency=5,
    )
    report = run(config)

    expected = {
        "X_train.parquet",
        "X_validation.parquet",
        "X_test.parquet",
        "y_train.parquet",
        "y_validation.parquet",
        "y_test.parquet",
        "helpers_train.parquet",
        "raw_features.parquet",
        "targets.parquet",
        "helpers.parquet",
        "preprocessor.joblib",
        "feature_names.json",
        "run_config.json",
        "preprocessing_report.json",
        "README.md",
    }
    assert expected.issubset({path.name for path in output_dir.iterdir()})

    shapes = {}
    for split, rows in (("train", 40), ("validation", 10), ("test", 10)):
        features = pd.read_parquet(output_dir / f"X_{split}.parquet")
        target = pd.read_parquet(output_dir / f"y_{split}.parquet")
        helpers = pd.read_parquet(output_dir / f"helpers_{split}.parquet")

        assert len(features) == rows
        assert features.index.name == "transaction_id"
        assert features.index.equals(target.index)
        assert features.index.equals(helpers.index)
        assert not features.isna().to_numpy().any()
        assert list(target.columns) == [TARGET]
        assert target[TARGET].gt(0).all()
        shapes[split] = features.shape

    assert len(report["output_features"]) == shapes["train"][1]
    assert report["split_summary"]["train"]["rows"] == 40
    assert report["split_summary"]["validation"]["rows"] == 10
    assert report["split_summary"]["test"]["rows"] == 10
    assert report["checks"]["no_nan_or_inf"] is True
