"""Orchestrate flat-level feature extraction and write the enriched dataset."""

from dataclasses import dataclass
import logging
from pathlib import Path

import geopandas as gpd
import pandas as pd

from apartment_prices.accessibility_features import (
    AccessibilityExtractor,
    AccessibilitySource,
    OsmPoiSource,
)
from apartment_prices.building_features import BuildingFeatureExtractor
from apartment_prices.building_floors import BuildingFloorResolver, CadastralFloorSource, OsmFloorSource
from apartment_prices.roof_features import (
    OsmRoofSource,
    RoofFeatureExtractor,
    RoofSource,
)
from apartment_prices.config import FlatFeatureConfig
from apartment_prices.construction_year import ConstructionYearJoiner, SurroundingAgeExtractor
from apartment_prices.flat_features import FlatFeatureExtractor
from apartment_prices.garage_features import GarageFeatureExtractor, RcnTransactionSource, TransactionSource
from apartment_prices.geo_utils import area_bbox
from apartment_prices.street_features import (
    OsmStreetSource,
    StreetFeatureExtractor,
    StreetSource,
)
from apartment_prices.transit_features import (
    GtfsTransitSource,
    TransitExtractor,
    TransitSource,
)


LOGGER = logging.getLogger(__name__)


def _concat(flats: gpd.GeoDataFrame, *frames: pd.DataFrame) -> gpd.GeoDataFrame:
    """Concatenate feature frames onto the flats and restore their geometry."""
    return gpd.GeoDataFrame(
        pd.concat([flats, *frames], axis=1),
        geometry=flats.geometry,
        crs=flats.crs,
    )


def _load_construction_years(path: Path) -> pd.DataFrame | None:
    """Load the optional building-level construction-year table."""
    if not path.exists():
        return None
    try:
        years = pd.read_parquet(path)
    except Exception as error:
        LOGGER.warning("Could not read construction-year table: %s", error)
        return None
    return years if "building_id" in years.columns else None


@dataclass
class FlatFeaturePipeline:
    """Build flat-level features from local transactions and injected data sources."""

    config: FlatFeatureConfig
    transaction_source: TransactionSource | None = None
    cadastral_source: CadastralFloorSource | None = None
    osm_source: OsmFloorSource | None = None
    accessibility_source: AccessibilitySource | None = None
    street_source: StreetSource | None = None
    transit_source: TransitSource | None = None
    roof_source: RoofSource | None = None

    def run(self) -> gpd.GeoDataFrame:
        """Download external features, derive them and save the enriched parquet."""
        flats = gpd.read_parquet(self.config.paths.flat_transactions)
        bbox = area_bbox(self.config.paths.area_file, self.config.rcn.bbox_crs)
        cadastre = self.cadastral_source or CadastralFloorSource(
            self.config.cadastre, self.config.features
        )
        osm = self.osm_source or OsmFloorSource(self.config.osm)
        transaction_source = self.transaction_source or RcnTransactionSource(
            self.config.rcn,
            self.config.paths.area_file,
            self.config.cadastre.target_crs,
        )
        accessibility_source = self.accessibility_source or OsmPoiSource(
            self.config.accessibility
        )
        street_source = self.street_source or OsmStreetSource(self.config.street)
        transit_source = self.transit_source or GtfsTransitSource(
            self.config.transit
        )
        roof_source = self.roof_source or OsmRoofSource(self.config)

        cadastre_buildings = cadastre.download(bbox)
        resolved = BuildingFloorResolver(self.config).resolve(
            flats,
            cadastre_buildings,
            osm.download(bbox),
            cadastre.snapshot_date(),
        )
        garage_flags = GarageFeatureExtractor(self.config, transaction_source).build(flats)
        prepared = _concat(flats, resolved)
        garage_column = self.config.features.output_columns["has_garage"]
        prepared[garage_column] = garage_flags.set_axis(prepared.index)

        accessibility_data = accessibility_source.download(bbox)
        street_data = street_source.download(bbox)
        roof_data = roof_source.download(bbox)
        building_features = BuildingFeatureExtractor(self.config).extract(
            prepared, cadastre_buildings, accessibility_data.pois.get("parking")
        )
        roof_features = RoofFeatureExtractor(self.config).extract(prepared, roof_data)
        features = FlatFeatureExtractor(self.config).extract(prepared)
        accessibility = AccessibilityExtractor(self.config.accessibility).extract(
            prepared, accessibility_data
        )
        street = StreetFeatureExtractor(self.config.street).extract(prepared, street_data)
        transit = TransitExtractor(self.config.transit).extract(
            prepared, transit_source.download(bbox)
        )
        years = _load_construction_years(self.config.construction_year.output_file)
        construction = ConstructionYearJoiner(self.config).join(flats, years)
        surrounding = SurroundingAgeExtractor(
            self.config.construction_year,
            flat_id_column=self.config.features.local_id_column,
            building_id_column=self.config.cadastre.building_id_attribute,
            building_key_pattern=self.config.features.building_key_pattern,
            transaction_date_column=self.config.features.transaction_date_column,
        ).extract(flats, cadastre_buildings, years)
        enriched = _concat(
            flats,
            features,
            accessibility,
            street,
            transit,
            building_features,
            construction,
            surrounding,
        )
        enriched.to_parquet(self.config.paths.enriched_transactions)
        return enriched
