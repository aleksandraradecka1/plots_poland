"""Test building footprint and parking-area feature derivation."""

from pathlib import Path

import geopandas as gpd
import pytest
from shapely.geometry import Point, box

from apartment_prices.building_features import BuildingFeatureExtractor
from apartment_prices.config import load_config


def _config() -> object:
    """Load the repository feature configuration."""
    return load_config(Path("config/flat_features_config.yaml"))


def _flats() -> gpd.GeoDataFrame:
    """Return one flat on a metric grid."""
    return gpd.GeoDataFrame(
        {"lok_id_lokalu": ["146513_8.1079.10_BUD.1_LOK"]},
        geometry=[Point(600000, 450000)],
        crs="EPSG:2180",
    )


def _buildings() -> gpd.GeoDataFrame:
    """Return one cadastral building with a matching key."""
    return gpd.GeoDataFrame(
        {"ID_BUDYNKU": ["146513_8.1079.10_BUD"]},
        geometry=[box(599990, 449990, 600010, 450010)],
        crs="EPSG:2180",
    )


def test_spatial_join_matches_flats_without_building_id() -> None:
    """Match flats to buildings by location when the RCN identifier is missing."""
    config = _config()
    flats = _flats().drop(columns=["lok_id_lokalu"])

    features = BuildingFeatureExtractor(config).extract(flats, _buildings())

    assert features["building_footprint_area_m2"].iloc[0] == pytest.approx(400.0)
    assert features["building_shape_index"].notna().all()


def test_osm_buildings_fill_flats_without_cadastral_footprints() -> None:
    """Use OSM footprints for flats outside any cadastral building."""
    config = _config()
    flats = gpd.GeoDataFrame(
        {"lok_id_lokalu": [None, None, None]},
        geometry=[Point(600000, 450000), Point(600500, 450000), Point(603000, 450000)],
        crs="EPSG:2180",
    )
    osm = gpd.GeoDataFrame(
        {"ID_BUDYNKU": ["osm:way:1"], "RODZAJ": ["apartments"]},
        geometry=[box(600490, 449990, 600510, 450010)],
        crs="EPSG:2180",
    )

    features = BuildingFeatureExtractor(config).extract(
        flats, _buildings(), osm_buildings=osm
    )

    assert features["building_source"].tolist() == ["cadastre", "osm", None]
    assert features["building_footprint_area_m2"].notna().tolist() == [True, True, False]
    assert features["building_type"].iloc[1] == "apartments"


def test_parking_ratio_uses_polygon_area() -> None:
    """Sum parking polygon areas rather than counting the polygons."""
    config = _config()
    parking = gpd.GeoDataFrame(
        geometry=[
            box(600020, 450020, 600030, 450030),
            box(600040, 450020, 600050, 450030),
        ],
        crs="EPSG:2180",
    )

    features = BuildingFeatureExtractor(config).extract(
        _flats(), _buildings(), parking
    )

    assert features["building_shape_index"].notna().all()
    assert features["parking_ratio_200m"].iloc[0] == pytest.approx(200.0)


def test_parking_is_reprojected_to_building_crs() -> None:
    """Reproject parking polygons before intersecting metric buffers."""
    config = _config()
    parking = _buildings().to_crs("EPSG:4326").geometry.buffer(0.0002)
    parking_frame = gpd.GeoDataFrame(geometry=list(parking), crs="EPSG:4326")

    features = BuildingFeatureExtractor(config).extract(
        _flats(), _buildings(), parking_frame
    )

    assert features["parking_ratio_200m"].iloc[0] > 0
