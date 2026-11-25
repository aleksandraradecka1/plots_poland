"""Load the flat-price feature configuration from YAML into typed dataclasses."""

from dataclasses import dataclass
from pathlib import Path
from typing import Any, Literal, cast

import yaml


GeometryKind = Literal["point", "line", "area", "mixed"]


@dataclass(frozen=True)
class PathsConfig:
    """Hold input and output file paths for the flat-feature pipeline."""

    area_file: Path
    flat_transactions: Path
    enriched_transactions: Path


@dataclass(frozen=True)
class RcnConfig:
    """Hold RCN WFS settings used to re-download garage transactions."""

    wfs_url: str
    wfs_version: str
    bbox_crs: str
    layer: str
    garage_function: str
    garage_match_days: int
    request_timeout_s: int


@dataclass(frozen=True)
class CadastreConfig:
    """Hold cadastral building and BDOT10k metadata service settings."""

    wfs_url: str
    wfs_version: str
    layer: str
    bdot_metadata_url: str
    bdot_metadata_layer: str
    county_teryt: str
    building_id_attribute: str
    floors_attribute: str
    snapshot_attribute: str
    target_crs: str
    page_size: int
    max_pages: int
    request_timeout_s: int


@dataclass(frozen=True)
class OsmConfig:
    """Hold Overpass settings for OSM building floor counts."""

    overpass_url: str
    fallback_urls: tuple[str, ...]
    source_crs: str
    levels_tag: str
    match_distance_m: float
    tile_divisions: int
    max_endpoints_per_tile: int
    request_timeout_s: int


@dataclass(frozen=True)
class FloorBandConfig:
    """Hold one inclusive floor band and its label."""

    label: str
    min: int | None
    max: int | None


@dataclass(frozen=True)
class FeaturesConfig:
    """Hold source column names, thresholds and output feature names."""

    usable_area_column: str
    ancillary_area_column: str
    rooms_column: str
    floor_column: str
    local_id_column: str
    building_key_pattern: str
    transaction_date_column: str
    transaction_type_column: str
    seller_column: str
    buyer_column: str
    vat_columns: tuple[str, ...]
    vat_charged_label: str
    vat_zero_label: str
    vat_missing_label: str
    floor_bands: tuple[FloorBandConfig, ...]
    below_ground_label: str
    min_building_floors: int
    max_building_floors: int
    elevator_min_floors: int
    output_columns: dict[str, str]


@dataclass(frozen=True)
class PoiCategoryConfig:
    """Hold one OpenStreetMap point-of-interest category and its output column."""

    name: str
    geometry_kind: GeometryKind
    output_column: str
    filters: tuple[str, ...]


@dataclass(frozen=True)
class AccessibilityConfig:
    """Hold Overpass and walking settings for accessibility features."""

    overpass_url: str
    fallback_urls: tuple[str, ...]
    source_crs: str
    target_crs: str
    request_timeout_s: int
    request_pause_s: float
    bbox_buffer_m: float
    max_snap_distance_m: float
    centre_lat: float
    centre_lon: float
    walking_speed_kmh: float
    walk_score_minutes: float
    metro_category: str
    walk_score_categories: tuple[str, ...]
    walk_network_filters: tuple[str, ...]
    categories: tuple[PoiCategoryConfig, ...]
    output_columns: dict[str, str]

    @property
    def metres_per_minute(self) -> float:
        """Return the configured walking speed in metres per minute."""
        return self.walking_speed_kmh * 1000 / 60


@dataclass(frozen=True)
class FlatFeatureConfig:
    """Hold all configuration for flat-level feature extraction."""

    paths: PathsConfig
    rcn: RcnConfig
    cadastre: CadastreConfig
    osm: OsmConfig
    features: FeaturesConfig
    accessibility: AccessibilityConfig


def _section(raw: dict[str, Any], name: str) -> dict[str, Any]:
    """Return a required top-level configuration section."""
    value = raw.get(name)
    if not isinstance(value, dict):
        raise ValueError(f"Missing or invalid config section: {name}")
    return value


def load_config(path: Path) -> FlatFeatureConfig:
    """Load and validate the flat-feature configuration from YAML."""
    with Path(path).open(encoding="utf-8") as stream:
        raw = yaml.safe_load(stream)
    if not isinstance(raw, dict):
        raise ValueError(f"Config file must contain a mapping: {path}")

    paths_raw = _section(raw, "PATHS")
    rcn_raw = _section(raw, "RCN")
    cadastre_raw = _section(raw, "CADASTRE")
    osm_raw = _section(raw, "OSM")
    features_raw = _section(raw, "FEATURES")
    accessibility_raw = _section(raw, "ACCESSIBILITY")

    paths = PathsConfig(
        area_file=Path(paths_raw["area_file"]),
        flat_transactions=Path(paths_raw["flat_transactions"]),
        enriched_transactions=Path(paths_raw["enriched_transactions"]),
    )
    rcn = RcnConfig(
        wfs_url=rcn_raw["wfs_url"],
        wfs_version=rcn_raw["wfs_version"],
        bbox_crs=rcn_raw["bbox_crs"],
        layer=rcn_raw["layer"],
        garage_function=rcn_raw["garage_function"],
        garage_match_days=int(rcn_raw["garage_match_days"]),
        request_timeout_s=int(rcn_raw["request_timeout_s"]),
    )
    cadastre = CadastreConfig(
        wfs_url=cadastre_raw["wfs_url"],
        wfs_version=cadastre_raw["wfs_version"],
        layer=cadastre_raw["layer"],
        bdot_metadata_url=cadastre_raw["bdot_metadata_url"],
        bdot_metadata_layer=cadastre_raw["bdot_metadata_layer"],
        county_teryt=str(cadastre_raw["county_teryt"]),
        building_id_attribute=cadastre_raw["building_id_attribute"],
        floors_attribute=cadastre_raw["floors_attribute"],
        snapshot_attribute=cadastre_raw["snapshot_attribute"],
        target_crs=cadastre_raw["target_crs"],
        page_size=int(cadastre_raw["page_size"]),
        max_pages=int(cadastre_raw["max_pages"]),
        request_timeout_s=int(cadastre_raw["request_timeout_s"]),
    )
    osm = OsmConfig(
        overpass_url=osm_raw["overpass_url"],
        fallback_urls=tuple(osm_raw["fallback_urls"]),
        source_crs=osm_raw["source_crs"],
        levels_tag=osm_raw["levels_tag"],
        match_distance_m=float(osm_raw["match_distance_m"]),
        tile_divisions=int(osm_raw["tile_divisions"]),
        max_endpoints_per_tile=int(osm_raw["max_endpoints_per_tile"]),
        request_timeout_s=int(osm_raw["request_timeout_s"]),
    )
    bands = tuple(
        FloorBandConfig(
            label=str(band["label"]),
            min=None if band["min"] is None else int(band["min"]),
            max=None if band["max"] is None else int(band["max"]),
        )
        for band in features_raw["floor_bands"]
    )
    features = FeaturesConfig(
        usable_area_column=features_raw["usable_area_column"],
        ancillary_area_column=features_raw["ancillary_area_column"],
        rooms_column=features_raw["rooms_column"],
        floor_column=features_raw["floor_column"],
        local_id_column=features_raw["local_id_column"],
        building_key_pattern=features_raw["building_key_pattern"],
        transaction_date_column=features_raw["transaction_date_column"],
        transaction_type_column=features_raw["transaction_type_column"],
        seller_column=features_raw["seller_column"],
        buyer_column=features_raw["buyer_column"],
        vat_columns=tuple(features_raw["vat_columns"]),
        vat_charged_label=features_raw["vat_charged_label"],
        vat_zero_label=features_raw["vat_zero_label"],
        vat_missing_label=features_raw["vat_missing_label"],
        floor_bands=bands,
        below_ground_label=features_raw["below_ground_label"],
        min_building_floors=int(features_raw["min_building_floors"]),
        max_building_floors=int(features_raw["max_building_floors"]),
        elevator_min_floors=int(features_raw["elevator_min_floors"]),
        output_columns=dict(features_raw["output_columns"]),
    )
    categories = tuple(
        PoiCategoryConfig(
            name=str(category["name"]),
            geometry_kind=cast(GeometryKind, str(category["geometry_kind"])),
            output_column=str(category["output_column"]),
            filters=tuple(str(flt) for flt in category["filters"]),
        )
        for category in accessibility_raw["categories"]
    )
    accessibility = AccessibilityConfig(
        overpass_url=osm.overpass_url,
        fallback_urls=osm.fallback_urls,
        source_crs=osm.source_crs,
        target_crs=cadastre.target_crs,
        request_timeout_s=int(accessibility_raw["request_timeout_s"]),
        request_pause_s=float(accessibility_raw["request_pause_s"]),
        bbox_buffer_m=float(accessibility_raw["bbox_buffer_m"]),
        max_snap_distance_m=float(accessibility_raw["max_snap_distance_m"]),
        centre_lat=float(accessibility_raw["centre_lat"]),
        centre_lon=float(accessibility_raw["centre_lon"]),
        walking_speed_kmh=float(accessibility_raw["walking_speed_kmh"]),
        walk_score_minutes=float(accessibility_raw["walk_score_minutes"]),
        metro_category=str(accessibility_raw["metro_category"]),
        walk_score_categories=tuple(accessibility_raw["walk_score_categories"]),
        walk_network_filters=tuple(accessibility_raw["walk_network_filters"]),
        categories=categories,
        output_columns=dict(accessibility_raw["output_columns"]),
    )
    return FlatFeatureConfig(
        paths=paths,
        rcn=rcn,
        cadastre=cadastre,
        osm=osm,
        features=features,
        accessibility=accessibility,
    )
