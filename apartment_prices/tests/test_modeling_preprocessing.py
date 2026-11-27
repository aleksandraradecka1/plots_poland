"""Test train-fitted preprocessing for the flat-price model."""

import numpy as np
import pandas as pd

from apartment_prices.modeling.config import PreprocessingConfig
from apartment_prices.modeling.preprocessing import FlatPricePreprocessor


def _preprocessor(**overrides: object) -> FlatPricePreprocessor:
    return FlatPricePreprocessor(PreprocessingConfig(**overrides))


def test_output_is_finite_dense_and_named(feature_frame: pd.DataFrame) -> None:
    """Produce a model-ready float matrix with stable fitted names."""
    preprocessor = _preprocessor()
    output = preprocessor.fit_transform(feature_frame)

    assert list(output.columns) == list(preprocessor.get_feature_names_out())
    assert output.shape == (len(feature_frame), len(preprocessor.get_feature_names_out()))
    assert output.index.equals(feature_frame.index)
    assert output.dtypes.eq("float64").all()
    assert not output.isna().to_numpy().any()
    assert np.isfinite(output.to_numpy()).all()
    assert not output.columns.duplicated().any()


def test_structural_missing_is_zero_not_median(feature_frame: pd.DataFrame) -> None:
    """Fill ancillary and zero-room values structurally and flag zero rooms."""
    frame = feature_frame.copy()
    frame["ancillary_area"] = np.nan
    frame["ancillary_usable_ratio"] = np.nan
    frame["rooms"] = 0.0
    frame["average_room_size"] = np.nan

    preprocessor = _preprocessor()
    output = preprocessor.fit_transform(frame)

    assert preprocessor.medians_["ancillary_area"] == 0.0
    assert preprocessor.medians_["ancillary_usable_ratio"] == 0.0
    assert preprocessor.medians_["average_room_size"] == 0.0
    assert "ancillary_area_was_missing" not in output.columns
    assert "average_room_size_was_missing" not in output.columns
    assert "rooms_is_zero" in output.columns


def test_rare_category_becomes_other_and_unseen_is_safe(
    feature_frame: pd.DataFrame,
) -> None:
    """Merge train-rare levels into __other__ and keep unseen levels all-zero."""
    frame = feature_frame.copy()
    frame["floor_band"] = ["1"] * 55 + ["2-3"] * 5

    preprocessor = _preprocessor(cat_min_frequency=20)
    preprocessor.fit(frame)
    names = list(preprocessor.get_feature_names_out())

    assert "floor_band__other" in names
    assert "floor_band__unknown" not in names

    probe = frame.head(2).copy()
    probe["floor_band"] = ["2-3", "brand-new-level"]
    output = preprocessor.transform(probe)

    assert output.loc[output.index[0], "floor_band__other"] == 1.0
    assert output.loc[output.index[1], "floor_band__other"] == 0.0
    floor_columns = [name for name in names if name.startswith("floor_band_")]
    assert output.loc[output.index[1], floor_columns].sum() == 0.0


def test_unknown_category_is_kept_when_present_in_train(
    feature_frame: pd.DataFrame,
) -> None:
    """Keep a __unknown__ level when the training split contains nulls."""
    frame = feature_frame.copy()
    frame["transaction_type"] = [None, "wolnyRynek"] * 30

    preprocessor = _preprocessor()
    preprocessor.fit(frame)
    probe = frame.head(1).copy()
    probe["transaction_type"] = None
    output = preprocessor.transform(probe)

    assert "transaction_type__unknown" in output.columns
    assert output.loc[output.index[0], "transaction_type__unknown"] == 1.0


def test_unseen_category_is_all_zero_without_unknown_level(
    feature_frame: pd.DataFrame,
) -> None:
    """Fall back to an all-zero one-hot row when no unknown level was seen."""
    frame = feature_frame.copy()
    frame["vat_status"] = ["not_reported", "vat_charged"] * 30

    preprocessor = _preprocessor()
    preprocessor.fit(frame)
    probe = frame.head(1).copy()
    probe["vat_status"] = "never-seen"
    output = preprocessor.transform(probe)

    status_columns = [
        name for name in output.columns if name.startswith("vat_status_")
    ]
    assert output.loc[output.index[0], status_columns].sum() == 0.0


def test_winsor_bounds_are_learned_on_train_only(feature_frame: pd.DataFrame) -> None:
    """Clip val/test values to the train bound instead of using their own stats."""
    preprocessor = _preprocessor()
    preprocessor.fit(feature_frame)
    upper = preprocessor.winsor_bounds_["usable_area"][1]

    probe = feature_frame.head(5).copy()
    outrageous = probe.copy()
    outrageous["usable_area"] = 1e12
    at_bound = probe.copy()
    at_bound["usable_area"] = upper

    pd.testing.assert_frame_equal(
        preprocessor.transform(outrageous), preprocessor.transform(at_bound)
    )


def test_tri_state_elevator_keeps_unknown_state(feature_frame: pd.DataFrame) -> None:
    """Encode has_elevator as 1/0/unknown rather than imputing it."""
    preprocessor = _preprocessor()
    preprocessor.fit(feature_frame)
    probe = feature_frame.head(1).copy()
    probe["has_elevator"] = None
    output = preprocessor.transform(probe)

    assert output.loc[output.index[0], "has_elevator__unknown"] == 1.0
    assert output.loc[output.index[0], "has_elevator_1"] == 0.0
    assert output.loc[output.index[0], "has_elevator_0"] == 0.0
