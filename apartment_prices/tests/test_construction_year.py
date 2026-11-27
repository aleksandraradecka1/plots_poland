"""Cover construction-year intervals, flat joins and surrounding age."""

from dataclasses import replace
from pathlib import Path

import geopandas as gpd
import numpy as np
import pandas as pd
import pytest
from shapely.geometry import Point

from apartment_prices.config import load_config
from apartment_prices.construction_year import (
    ConstructionYearEstimator,
    ConstructionYearJoiner,
    SurroundingAgeExtractor,
)


EPOCHS = pd.to_datetime(["2005-01-01", "2010-09-23", "2016-04-21", "2020-09-21", "2025-08-15"])
SCORES = {"not_exists": 0.05, "construction": 0.5, "exists": 0.95, "unknown": float("nan")}


@pytest.fixture
def config() -> object:
    """Return the test config."""
    loaded = load_config(Path("config/flat_features_config.yaml"))
    return replace(loaded.construction_year, surrounding_radius_m=100.0)


def _labels(*states: str, building: str = "B-1") -> pd.DataFrame:
    """Build label rows from a sequence of state names."""
    return pd.DataFrame(
        {
            "building_id": [building] * len(states),
            "acquired": EPOCHS[: len(states)],
            "score": [SCORES[state] for state in states],
            "raw_state": list(states),
            "state": list(states),
            "confidence": [0.8] * len(states),
        }
    )


def test_estimator_derives_interval_from_last_absent_and_first_present(config: object) -> None:
    """Verify estimator derives interval from last absent and first present."""
    labels = _labels("not_exists", "not_exists", "construction", "exists", "exists")

    result = ConstructionYearEstimator(config).estimate(labels)

    assert result["construction_year_min"].iloc[0] == 2016
    assert result["construction_year_max"].iloc[0] == 2020
    assert result["construction_year_mid"].iloc[0] == 2018
    assert result["bound_source"].iloc[0] == "interval"


def test_estimator_leaves_lower_bound_open_for_pre_2005_buildings(config: object) -> None:
    """Verify estimator leaves lower bound open for pre 2005 buildings."""
    result = ConstructionYearEstimator(config).estimate(_labels(*(["exists"] * 5)))

    assert pd.isna(result["construction_year_min"].iloc[0])
    assert result["construction_year_max"].iloc[0] == 2005
    assert result["construction_year_mid"].iloc[0] == 2005
    assert result["bound_source"].iloc[0] == "open_lower"


def test_estimator_marks_buildings_absent_in_final_epoch_as_open_upper(config: object) -> None:
    """Verify estimator marks buildings absent in final epoch as open upper."""
    result = ConstructionYearEstimator(config).estimate(_labels(*(["not_exists"] * 5)))

    assert result["construction_year_min"].iloc[0] == 2025
    assert pd.isna(result["construction_year_max"].iloc[0])
    assert result["bound_source"].iloc[0] == "open_upper"


def test_estimator_returns_unknown_when_no_usable_observation(config: object) -> None:
    """Verify estimator returns unknown when no usable observation."""
    result = ConstructionYearEstimator(config).estimate(_labels(*(["unknown"] * 5)))

    assert pd.isna(result["construction_year_min"].iloc[0])
    assert pd.isna(result["construction_year_max"].iloc[0])
    assert result["bound_source"].iloc[0] == "unknown"


def test_joiner_maps_years_and_age_intervals_onto_flats(config: object) -> None:
    """Verify joiner maps years and age intervals onto flats."""
    loaded = load_config(Path("config/flat_features_config.yaml"))
    flats = pd.DataFrame(
        {
            "lok_id_lokalu": [
                "146513_8.1079.10_BUD.1_LOK",
                "146513_8.1010.50_BUD.2_LOK",
                "unknown",
            ],
            "dok_data": ["2010-05-01", "2024-06-01", "2020-01-01"],
        }
    )
    years = pd.DataFrame(
        {
            "building_id": ["146513_8.1079.10_BUD", "146513_8.1010.50_BUD"],
            "construction_year_min": [2000, 2010],
            "construction_year_max": [2005, 2015],
            "construction_year_mid": [2002.5, 2012.5],
        }
    )

    result = ConstructionYearJoiner(loaded).join(flats, years)

    assert result["construction_year_min"].iloc[0] == 2000
    assert result["building_age_min"].iloc[0] == 5
    assert result["building_age_max"].iloc[0] == 10
    assert result["building_age_mid"].iloc[0] == 7.5
    assert result["building_age_min"].iloc[1] == 9
    assert result["building_age_max"].iloc[1] == 14
    assert pd.isna(result["construction_year_min"].iloc[2])
    assert pd.isna(result["building_age_mid"].iloc[2])


def test_joiner_handles_missing_table_and_open_bounds(config: object) -> None:
    """Verify joiner handles missing table and open bounds."""
    loaded = load_config(Path("config/flat_features_config.yaml"))
    flats = pd.DataFrame(
        {
            "lok_id_lokalu": ["146513_8.1079.10_BUD.1_LOK", "146513_8.1010.50_BUD.2_LOK"],
            "transaction_year": [2020, 2020],
        }
    )
    years = pd.DataFrame(
        {
            "building_id": ["146513_8.1079.10_BUD"],
            "construction_year_min": [pd.NA],
            "construction_year_max": [2005],
            "construction_year_mid": [2005.0],
        }
    )

    joined = ConstructionYearJoiner(loaded).join(flats, years)
    assert joined["building_age_min"].iloc[0] == 15
    assert pd.isna(joined["building_age_max"].iloc[0])
    assert pd.isna(joined["building_age_mid"].iloc[0])
    assert pd.isna(joined["building_age_min"].iloc[1])

    empty = ConstructionYearJoiner(loaded).join(flats, pd.DataFrame())
    assert empty["construction_year_min"].isna().all()
    assert empty["building_age_mid"].isna().all()


def _flat_and_buildings() -> tuple[gpd.GeoDataFrame, gpd.GeoDataFrame, pd.DataFrame]:
    """Return  flat and buildings."""
    flats = gpd.GeoDataFrame(
        {
            "lok_id_lokalu": ["F_BUD.1_LOK", "F2_BUD.1_LOK"],
            "dok_data": ["2020-06-01", "2020-06-01"],
        },
        geometry=[Point(0, 0), Point(100, 100)],
        crs="EPSG:2180",
    )
    buildings = gpd.GeoDataFrame(
        {
            "building_id": ["F_BUD", "F2_BUD", "N1", "N2", "N3", "N4", "N5"],
        },
        geometry=[
            Point(0, 0),
            Point(100, 100),
            Point(50, 0),
            Point(60, 0),
            Point(70, 0),
            Point(80, 0),
            Point(90, 0),
        ],
        crs="EPSG:2180",
    )
    years = pd.DataFrame(
        {
            "building_id": ["F_BUD", "F2_BUD", "N1", "N2", "N3", "N4", "N5"],
            "construction_year_min": [2010, 2010, pd.NA, 2010, 2015, pd.NA, 2006],
            "construction_year_max": [2015, 2015, 2005, 2015, 2020, pd.NA, 2010],
            "construction_year_mid": [2012.5, 2012.5, 2005.0, 2012.5, 2017.5, np.nan, 2008.0],
        }
    )
    return flats, buildings, years


def test_surrounding_age_summarises_known_neighbours(config: object) -> None:
    """Verify surrounding age summarises known neighbours."""
    flats, buildings, years = _flat_and_buildings()

    result = SurroundingAgeExtractor(config).extract(flats, buildings, years)

    first = result.iloc[0]
    assert first["surrounding_buildings_count"] == 5
    assert first["surrounding_year_known_share"] == pytest.approx(0.6)
    assert first["surrounding_age_mean"] == pytest.approx((7.5 + 2.5 + 12) / 3)
    assert first["surrounding_age_median"] == pytest.approx(7.5)
    assert first["surrounding_age_iqr"] == pytest.approx(4.75)
    assert first["surrounding_age_std"] > 0
    assert first["surrounding_share_le_2005"] == 0
    assert first["surrounding_share_2006_2010"] == pytest.approx(1 / 3)
    assert first["surrounding_share_2011_2015"] == pytest.approx(1 / 3)
    assert first["surrounding_share_2016_2020"] == pytest.approx(1 / 3)
    assert first["surrounding_share_2021_plus"] == 0
    assert result.iloc[1]["surrounding_buildings_count"] == 0
    assert pd.isna(result.iloc[1]["surrounding_age_mean"])


def test_surrounding_age_suppresses_stats_with_too_few_known_neighbours(config: object) -> None:
    """Verify surrounding age suppresses stats with too few known neighbours."""
    flats, buildings, years = _flat_and_buildings()
    strict = replace(config, min_surrounding_known=4)

    result = SurroundingAgeExtractor(strict).extract(flats, buildings, years)

    assert result.iloc[0]["surrounding_buildings_count"] == 5
    assert result.iloc[0]["surrounding_year_known_share"] == pytest.approx(0.6)
    assert pd.isna(result.iloc[0]["surrounding_age_mean"])
    assert pd.isna(result.iloc[0]["surrounding_share_le_2005"])
