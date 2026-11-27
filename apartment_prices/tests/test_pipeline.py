"""Test the end-to-end flat-feature pipeline with injected data sources."""

from dataclasses import replace
from pathlib import Path

import geopandas as gpd
import pandas as pd
import pytest
from shapely.geometry import Point, box

from apartment_prices.accessibility_features import AccessibilityData
from apartment_prices.street_features import StreetData
from apartment_prices.roof_features import RoofData
from apartment_prices.config import load_config
from apartment_prices.pipeline import FlatFeaturePipeline
from apartment_prices.transit_features import TransitData


class FakeTransactionSource:
    """Return prepared RCN transactions."""

    def __init__(self, transactions: gpd.GeoDataFrame) -> None:
        self.transactions = transactions

    def download(self) -> gpd.GeoDataFrame:
        """Return the prepared transactions."""
        return self.transactions.copy()


class FakeCadastreSource:
    """Return prepared cadastral floors and snapshot date."""

    def snapshot_date(self) -> str:
        """Return the prepared snapshot date."""
        return "2024-06-01"

    def download(self, bbox: tuple[float, float, float, float]) -> gpd.GeoDataFrame:
        """Return the prepared cadastral floors."""
        return gpd.GeoDataFrame(
            {
                "ID_BUDYNKU": ["146513_8.1079.10_BUD"],
                "KONDYGNACJE_NADZIEMNE": [4],
            },
            geometry=[Point(100, 100)],
            crs="EPSG:2180",
        )


class FakeOsmSource:
    """Return prepared OSM building floors."""

    def download(self, bbox: tuple[float, float, float, float]) -> gpd.GeoDataFrame:
        """Return the prepared OSM floors."""
        return gpd.GeoDataFrame(
            {
                "osm_floor_count": [12],
                "osm_floor_date": ["2025-01-01"],
                "geometry": [box(90, 90, 110, 110)],
            },
            crs="EPSG:2180",
        )


class FakeAccessibilitySource:
    """Return prepared accessibility data."""

    def download(self, bbox: tuple[float, float, float, float]) -> AccessibilityData:
        """Return one metro station and an empty walk network."""
        return AccessibilityData(
            pois={
                "metro_station": gpd.GeoDataFrame(
                    {"geometry": [Point(100, 100)]}, crs="EPSG:2180"
                )
            },
            walk_network=gpd.GeoDataFrame(
                columns=["nodes", "geometry"], geometry="geometry", crs="EPSG:2180"
            ),
        )


class FakeTransitSource:
    """Return prepared transit data."""

    def download(self, bbox: tuple[float, float, float, float]) -> TransitData:
        """Return empty transit data to keep the pipeline offline."""
        return TransitData.empty("EPSG:2180")


class FakeStreetSource:
    """Return empty street data to keep the pipeline offline."""

    def download(self, bbox: tuple[float, float, float, float]) -> StreetData:
        """Return empty street data."""
        import geopandas as gpd

        return StreetData(
            roads=gpd.GeoDataFrame(columns=["highway", "geometry"], geometry="geometry", crs="EPSG:2180"),
            unavailable=False,
        )


class FakeRoofSource:
    """Return empty roof data to keep the pipeline offline."""

    def download(self, bbox: tuple[float, float, float, float]) -> RoofData:
        """Return empty roof data."""
        import geopandas as gpd

        return RoofData(
            roofs=gpd.GeoDataFrame(columns=["roof_type", "geometry"], geometry="geometry", crs="EPSG:2180"),
            unavailable=False,
        )

def test_pipeline_writes_enriched_parquet(tmp_path: Path) -> None:
    """Combine physical, garage and accessibility features into one parquet."""
    config = load_config(Path("config/flat_features_config.yaml"))
    config = replace(
        config,
        paths=replace(
            config.paths,
            area_file=tmp_path / "area.geojson",
            flat_transactions=tmp_path / "flats.parquet",
            enriched_transactions=tmp_path / "enriched.parquet",
            checkpoint_file=tmp_path / "checkpoint.parquet",
            checkpoint_interval_s=0.0,
        ),
        construction_year=replace(
            config.construction_year, output_file=tmp_path / "years.parquet"
        ),
    )
    gpd.GeoDataFrame(
        geometry=[Point(21.0, 52.0), Point(21.1, 52.1)], crs="EPSG:4326"
    ).to_file(config.paths.area_file)
    flats = gpd.GeoDataFrame(
        {
            "lok_id_lokalu": [
                "146513_8.1079.10_BUD.186_LOK",
                "146513_8.1106.3_BUD.16_LOK",
            ],
            "dok_data": ["2024-02-01", "2024-02-01"],
            "lok_pow_uzyt": [50.0, 70.0],
            "lok_pow_przyn": [5.0, None],
            "lok_liczba_izb": [2.0, 3.0],
            "lok_nr_kond": [3.0, 5.0],
            "tran_vat": [23.0, None],
            "lok_vat": [None, 8.0],
            "tran_rodzaj_trans": ["wolnyRynek", "inne"],
            "tran_sprzedajacy": ["osobaFizyczna", "osobaPrawna"],
            "tran_kupujacy": ["osobaFizyczna", "osobaFizyczna"],
            "geometry": [Point(100, 100), Point(300, 300)],
        },
        crs="EPSG:2180",
    )
    flats.to_parquet(config.paths.flat_transactions)
    pd.DataFrame(
        {
            "building_id": ["146513_8.1079.10_BUD"],
            "construction_year_min": [2000],
            "construction_year_max": [2005],
            "construction_year_mid": [2002.5],
        }
    ).to_parquet(config.construction_year.output_file, index=False)
    garages = gpd.GeoDataFrame(
        {
            "lok_funkcja": ["garaz"],
            "lok_id_lokalu": ["146513_8.1079.10_BUD.9_LOK"],
            "dok_data": ["2024-01-01"],
        }
    )

    pipeline = FlatFeaturePipeline(
        config,
        transaction_source=FakeTransactionSource(garages),
        cadastral_source=FakeCadastreSource(),
        osm_source=FakeOsmSource(),
        accessibility_source=FakeAccessibilitySource(),
        transit_source=FakeTransitSource(),
        street_source=FakeStreetSource(),
        roof_source=FakeRoofSource(),
    )
    enriched = pipeline.run()

    assert config.paths.enriched_transactions.exists()
    written = gpd.read_parquet(config.paths.enriched_transactions)
    assert len(written) == 2
    assert written["has_garage"].tolist() == [True, False]
    assert written["building_floor_count"].iloc[0] == 12
    assert written["building_floor_source"].iloc[0] == "osm"
    assert written["total_area"].iloc[0] == 55.0
    assert written["relative_floor"].iloc[0] == pytest.approx(0.25)
    assert written["lok_pow_uzyt"].tolist() == [50.0, 70.0]
    assert written["centre_distance_m"].notna().all()
    assert written["metro_station_distance_m"].iloc[0] == 0.0
    assert written["metro_station_distance_m"].iloc[1] == pytest.approx(282.842712)
    assert written["walkability_score"].tolist() == [1, 1]
    assert pd.isna(written["metro_walk_time_min"]).all()
    assert pd.isna(written["pt_lines_count"]).all()
    assert pd.isna(written["pt_centre_travel_time_peak_min"]).all()
    assert enriched.equals(written)

    assert written["construction_year_min"].notna().any()
    assert written["surrounding_buildings_count"].notna().any()
    assert (tmp_path / "checkpoint.parquet").exists()

    config.construction_year.output_file.unlink()
    without_years = pipeline.run()
    assert without_years["construction_year_min"].isna().all()
