"""Test flat-level physical and transaction feature extraction."""

from pathlib import Path

import geopandas as gpd
import pandas as pd
import pytest
from shapely.geometry import Point

from apartment_prices.config import load_config
from apartment_prices.flat_features import FlatFeatureExtractor


@pytest.fixture
def extractor() -> FlatFeatureExtractor:
    config = load_config(Path("config/flat_features_config.yaml"))
    return FlatFeatureExtractor(config)


def test_extracts_projected_coordinates(extractor: FlatFeatureExtractor) -> None:
    """Expose the EPSG:2180 geometry as numeric x and y columns."""
    flats = gpd.GeoDataFrame(
        {"geometry": [Point(100.0, 200.0), Point(300.0, 400.0)]}, crs="EPSG:2180"
    )

    features = extractor.extract(flats)

    assert features["x"].tolist() == [100.0, 300.0]
    assert features["y"].tolist() == [200.0, 400.0]


def test_extracts_area_and_room_features(extractor: FlatFeatureExtractor) -> None:
    flats = pd.DataFrame(
        {
            "lok_pow_uzyt": [50.0, 40.0, None, 80.0],
            "lok_pow_przyn": [5.0, None, 3.0, 0.0],
            "lok_liczba_izb": [2.0, 3.0, 1.0, 0.0],
        }
    )

    features = extractor.extract(flats)

    assert features["usable_area"].iloc[:2].tolist() == [50.0, 40.0]
    assert features["usable_area"].iloc[3] == 80.0
    assert pd.isna(features["usable_area"].iloc[2])
    assert features["ancillary_area"].iloc[0] == 5.0
    assert pd.isna(features["ancillary_area"].iloc[1])
    assert features["has_ancillary_area"].tolist() == [True, False, True, True]
    assert features["total_area"].iloc[[0, 1, 3]].tolist() == [55.0, 40.0, 80.0]
    assert pd.isna(features["total_area"].iloc[2])
    assert features["ancillary_usable_ratio"].iloc[0] == pytest.approx(0.1)
    assert pd.isna(features["ancillary_usable_ratio"].iloc[1])
    assert features["average_room_size"].iloc[:2].tolist() == pytest.approx([25.0, 40.0 / 3])
    assert features["average_room_size"].iloc[2:].isna().all()
    assert features["rooms_per_10_sqm"].iloc[0] == pytest.approx(0.4)
    assert pd.isna(features["rooms_per_10_sqm"].iloc[2])


def test_extracts_floor_features_from_resolved_building_floors(extractor: FlatFeatureExtractor) -> None:
    flats = pd.DataFrame(
        {
            "lok_nr_kond": [1.0, 3.0, 9.0, -1.0, None],
            "building_floor_count": [4.0, 4.0, 9.0, 4.0, 4.0],
            "building_floor_source": ["cadastre", "osm", "cadastre", "cadastre", None],
            "building_floor_date": ["2024-01-01"] * 4 + [None],
        }
    )

    features = extractor.extract(flats)

    assert features["floor"].iloc[:4].tolist() == [1.0, 3.0, 9.0, -1.0]
    assert pd.isna(features["floor"].iloc[4])
    assert features["floor_band"].iloc[:4].tolist() == ["1", "2-3", "7+", "below_ground"]
    assert pd.isna(features["floor_band"].iloc[4])
    assert features["is_ground_floor"].tolist() == [True, False, False, False, False]
    assert features["is_top_floor"].tolist() == [False, False, True, False, False]
    assert features["relative_floor"].iloc[1] == pytest.approx(0.75)
    assert pd.isna(features["relative_floor"].iloc[3])
    assert features["has_elevator"].tolist()[:4] == [True, True, True, True]
    assert features["building_floor_source"].tolist() == ["cadastre", "osm", "cadastre", "cadastre", None]


def test_nulls_impossible_building_floor_and_its_derivatives(
    extractor: FlatFeatureExtractor,
) -> None:
    flats = pd.DataFrame(
        {
            "lok_nr_kond": [7.0, 3.0],
            "building_floor_count": [1.0, 4.0],
            "building_floor_source": ["osm", "osm"],
            "building_floor_date": ["2021-03-28", "2025-01-01"],
        }
    )

    features = extractor.extract(flats)

    assert features["floor"].iloc[0] == 7.0
    assert pd.isna(features["building_floor_count"].iloc[0])
    assert pd.isna(features["building_floor_source"].iloc[0])
    assert pd.isna(features["building_floor_date"].iloc[0])
    assert pd.isna(features["relative_floor"].iloc[0])
    assert not features["is_top_floor"].iloc[0]
    assert pd.isna(features["has_elevator"].iloc[0])
    assert features["building_floor_count"].iloc[1] == 4.0
    assert features["building_floor_date"].iloc[1] == "2025-01-01"


def test_copies_transaction_categoricals_and_garage_flag(extractor: FlatFeatureExtractor) -> None:
    flats = pd.DataFrame(
        {
            "tran_vat": [23.0, None],
            "lok_vat": [None, 8.0],
            "tran_rodzaj_trans": ["wolnyRynek", "inne"],
            "tran_sprzedajacy": ["osobaFizyczna", "osobaPrawna"],
            "tran_kupujacy": ["osobaFizyczna", "osobaFizyczna"],
            "has_garage": [True, False],
        }
    )

    features = extractor.extract(flats)

    assert features["vat_status"].tolist() == ["vat_charged", "vat_charged"]
    assert flats["tran_vat"].iloc[0] == 23.0
    assert flats["lok_vat"].iloc[1] == 8.0
    assert features["transaction_type"].tolist() == ["wolnyRynek", "inne"]
    assert features["seller_type"].tolist() == ["osobaFizyczna", "osobaPrawna"]
    assert features["buyer_type"].tolist() == ["osobaFizyczna", "osobaFizyczna"]
    assert features["has_garage"].tolist() == [True, False]


def test_derives_vat_status_categories(extractor: FlatFeatureExtractor) -> None:
    flats = pd.DataFrame(
        {
            "tran_vat": [100.0, None, 0.0, None],
            "lok_vat": [None, 50.0, 0.0, None],
        }
    )

    features = extractor.extract(flats)

    assert features["vat_status"].tolist() == [
        "vat_charged",
        "vat_charged",
        "no_vat",
        "not_reported",
    ]


def test_does_not_mutate_input(extractor: FlatFeatureExtractor) -> None:
    flats = pd.DataFrame({"lok_pow_uzyt": [50.0]})

    extractor.extract(flats)

    assert list(flats.columns) == ["lok_pow_uzyt"]
