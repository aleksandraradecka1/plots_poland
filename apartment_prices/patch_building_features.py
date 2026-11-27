"""Refresh cadastral-derived building features in the enriched parquet."""

from pathlib import Path
import logging

import geopandas as gpd

from apartment_prices.accessibility_features import OsmPoiSource
from apartment_prices.building_features import BuildingFeatureExtractor
from apartment_prices.building_floors import CadastralFloorSource
from apartment_prices.building_utils import extract_building_key
from apartment_prices.config import FlatFeatureConfig, load_config
from apartment_prices.geo_utils import area_bbox
from apartment_prices.osm_buildings import OsmBuildingSource


LOGGER = logging.getLogger(__name__)


def patch(config: FlatFeatureConfig) -> gpd.GeoDataFrame:
    """Recompute cadastral building features and update the enriched parquet."""
    enriched = gpd.read_parquet(config.paths.enriched_transactions)
    bbox = area_bbox(config.paths.area_file, config.rcn.bbox_crs)
    buildings = CadastralFloorSource(config.cadastre, config.features).download(bbox)
    LOGGER.info("Cadastral patch source has %s buildings", len(buildings))
    if buildings.empty or config.cadastre.building_id_attribute not in buildings.columns:
        raise RuntimeError("No usable cadastral buildings; refusing to patch")
    keys = enriched[config.features.local_id_column].map(
        lambda value: extract_building_key(value, config.features.building_key_pattern)
    )
    matches = int(keys.isin(buildings[config.cadastre.building_id_attribute]).sum())
    LOGGER.info("Cadastral keys matching flats: %s", matches)
    if matches == 0:
        raise RuntimeError("No cadastral buildings matched the flats; refusing to patch")
    parking_category = next(
        category
        for category in config.accessibility.categories
        if category.name == "parking"
    )
    parking = OsmPoiSource(config.accessibility).download_category(
        parking_category, bbox
    )
    LOGGER.info("Parking patch source has %s polygons", len(parking))
    osm_buildings = OsmBuildingSource(config.osm).download(bbox)
    LOGGER.info("OSM building patch source has %s footprints", len(osm_buildings))

    features = BuildingFeatureExtractor(config).extract(
        enriched, buildings, parking, osm_buildings
    )
    for column in features.columns:
        enriched[column] = features[column].set_axis(enriched.index)
        LOGGER.info(
            "Patched %s: %s non-null values", column, int(enriched[column].notna().sum())
        )
    path = config.paths.enriched_transactions
    staged = path.with_suffix(".patch.parquet")
    enriched.to_parquet(staged)
    staged.replace(path)
    LOGGER.info("Updated %s with %s building columns", path, len(features.columns))
    return enriched


def main() -> None:
    """Patch the configured enriched transaction file in place."""
    logging.basicConfig(level=logging.INFO, format="%(levelname)s  %(message)s")
    config = load_config(Path("config/flat_features_config.yaml"))
    patch(config)


if __name__ == "__main__":
    main()
