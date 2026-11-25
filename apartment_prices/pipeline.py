"""Orchestrate flat-level feature extraction and write the enriched dataset."""

from dataclasses import dataclass

import geopandas as gpd
import pandas as pd

from apartment_prices.accessibility_features import (
    AccessibilityExtractor,
    AccessibilitySource,
    OsmPoiSource,
)
from apartment_prices.building_floors import BuildingFloorResolver, CadastralFloorSource, OsmFloorSource
from apartment_prices.config import FlatFeatureConfig
from apartment_prices.flat_features import FlatFeatureExtractor
from apartment_prices.garage_features import GarageFeatureExtractor, RcnTransactionSource, TransactionSource
from apartment_prices.geo_utils import area_bbox


def _concat(flats: gpd.GeoDataFrame, *frames: pd.DataFrame) -> gpd.GeoDataFrame:
    """Concatenate feature frames onto the flats and restore their geometry."""
    return gpd.GeoDataFrame(
        pd.concat([flats, *frames], axis=1),
        geometry=flats.geometry,
        crs=flats.crs,
    )


@dataclass
class FlatFeaturePipeline:
    """Build flat-level features from local transactions and injected data sources."""

    config: FlatFeatureConfig
    transaction_source: TransactionSource | None = None
    cadastral_source: CadastralFloorSource | None = None
    osm_source: OsmFloorSource | None = None
    accessibility_source: AccessibilitySource | None = None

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

        resolved = BuildingFloorResolver(self.config).resolve(
            flats,
            cadastre.download(bbox),
            osm.download(bbox),
            cadastre.snapshot_date(),
        )
        garage_flags = GarageFeatureExtractor(self.config, transaction_source).build(flats)
        prepared = _concat(flats, resolved)
        garage_column = self.config.features.output_columns["has_garage"]
        prepared[garage_column] = garage_flags.set_axis(prepared.index)

        features = FlatFeatureExtractor(self.config).extract(prepared)
        accessibility = AccessibilityExtractor(self.config.accessibility).extract(
            prepared, accessibility_source.download(bbox)
        )
        enriched = _concat(flats, features, accessibility)
        enriched.to_parquet(self.config.paths.enriched_transactions)
        return enriched
