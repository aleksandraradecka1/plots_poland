"""Load the flat-price feature configuration from YAML into typed dataclasses."""

from dataclasses import dataclass
from pathlib import Path
from typing import Any, Literal, cast

import yaml

from apartment_prices.transit_utils import clock_seconds


GeometryKind = Literal["point", "line", "area", "mixed"]


@dataclass(frozen=True)
class PathsConfig:
    """Hold input and output file paths for the flat-feature pipeline."""

    area_file: Path
    flat_transactions: Path
    enriched_transactions: Path
    checkpoint_file: Path
    checkpoint_interval_s: float
    log_dir: Path = Path("apartment_prices/logs")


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
    request_retries: int
    retry_backoff_s: float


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
    request_retries: int
    retry_backoff_s: float


@dataclass(frozen=True)
class OsmConfig:
    """Hold Overpass settings for OSM building floor counts."""

    overpass_url: str
    fallback_urls: tuple[str, ...]
    source_crs: str
    levels_tag: str
    match_distance_m: float
    tile_divisions: int
    min_shared_nodes: int
    max_endpoints_per_tile: int
    request_timeout_s: int
    http_timeout_s: int
    request_pause_s: float
    retry_backoff_s: float
    retry_statuses: tuple[int, ...]


@dataclass(frozen=True)
class FloorBandConfig:
    """Hold one inclusive floor band and its label."""

    label: str
    min: int | None
    max: int | None


@dataclass(frozen=True)
class BuildingConfig:
    """Hold buffer and output settings for building-level features."""

    buffer_m: float
    cadastral_match_distance_m: float
    osm_roof_tag: str
    osm_roof_match_distance_m: float
    output_columns: dict[str, str]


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
    market_segment_column: str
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
    http_timeout_s: int
    request_pause_s: float
    retry_backoff_s: float
    retry_statuses: tuple[int, ...]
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
class StreetClassConfig:
    """Hold one road-class group used for street feature extraction."""

    name: str
    highway_values: tuple[str, ...]


@dataclass(frozen=True)
class StreetConfig:
    """Hold Overpass and classification settings for street features."""

    overpass_url: str
    fallback_urls: tuple[str, ...]
    source_crs: str
    target_crs: str
    request_timeout_s: int
    http_timeout_s: int
    request_pause_s: float
    retry_backoff_s: float
    retry_statuses: tuple[int, ...]
    bbox_buffer_m: float
    road_filters: tuple[str, ...]
    major_road_classes: tuple[str, ...]
    road_classes: tuple[StreetClassConfig, ...]
    major_road_buffer_m: float
    output_columns: dict[str, str]


@dataclass(frozen=True)
class JobHubConfig:
    """Hold one public-transport job destination."""

    name: str
    lat: float
    lon: float


@dataclass(frozen=True)
class TransitConfig:
    """Hold GTFS download, service-day and routing settings."""

    gtfs_url: str
    gtfs_cache: Path
    cache_max_age_days: int
    source_crs: str
    target_crs: str
    request_timeout_s: int
    service_weekday: str
    peak_departure_time: str
    offpeak_departure_time: str
    frequency_start_time: str
    frequency_end_time: str
    connection_window_start_time: str
    max_journey_minutes: float
    access_walk_radius_m: float
    max_access_distance_m: float
    destination_walk_radius_m: float
    transfer_walk_radius_m: float
    min_transfer_time_s: int
    walking_speed_kmh: float
    line_column: str
    centre_lat: float
    centre_lon: float
    job_hubs: tuple[JobHubConfig, ...]
    output_columns: dict[str, str]

    @property
    def walking_speed_m_per_s(self) -> float:
        """Return the configured walking speed in metres per second."""
        return self.walking_speed_kmh * 1000 / 3600

    @property
    def peak_departure_seconds(self) -> int:
        """Return the peak departure time as seconds after midnight."""
        return clock_seconds(self.peak_departure_time)

    @property
    def offpeak_departure_seconds(self) -> int:
        """Return the off-peak departure time as seconds after midnight."""
        return clock_seconds(self.offpeak_departure_time)

    @property
    def frequency_start_seconds(self) -> int:
        """Return the start of the frequency window as seconds after midnight."""
        return clock_seconds(self.frequency_start_time)

    @property
    def frequency_end_seconds(self) -> int:
        """Return the end of the frequency window as seconds after midnight."""
        return clock_seconds(self.frequency_end_time)

    @property
    def frequency_window_hours(self) -> float:
        """Return the length of the frequency observation window in hours."""
        return (
            self.frequency_end_seconds - self.frequency_start_seconds
        ) / 3600

    @property
    def max_journey_seconds(self) -> int:
        """Return the maximum journey duration in seconds."""
        return int(self.max_journey_minutes * 60)

    @property
    def connection_window_start_seconds(self) -> int:
        """Return the start of the connection window as seconds after midnight."""
        return clock_seconds(self.connection_window_start_time)


@dataclass(frozen=True)
class ConstructionYearConfig:
    """Hold orthophoto index, presence labeling and surrounding-age settings."""

    index_wfs_url: str
    wfs_version: str
    layer_prefix: str
    target_crs: str
    page_size: int
    max_pages: int
    request_timeout_s: int
    request_pause_s: float
    request_retries: int
    download_timeout_s: int
    download_workers: int
    clip_to_area: bool
    imagery_dir: Path
    sheets_file: Path
    index_file: Path
    buildings_file: Path
    labels_file: Path
    output_file: Path
    scope: str
    epoch_grouping: str
    sheet_columns: tuple[str, ...]
    manifest_columns: tuple[str, ...]
    filled_false_values: tuple[str, ...]
    label_columns: tuple[str, ...]
    presence_states: tuple[str, ...]
    score_scale: float
    advance_cost: float
    year_columns: tuple[str, ...]
    year_frame_columns: tuple[str, ...]
    age_columns: tuple[str, ...]
    bound_source_values: dict[str, str]
    default_flat_id_column: str
    default_building_id_column: str
    default_building_key_pattern: str
    default_transaction_date_column: str
    transaction_year_column: str
    crop_margin_m: float
    min_building_area_m2: float
    max_crop_px: int
    crop_pixel_size_m: float
    color_change_low: float
    color_change_high: float
    shape_iou_low: float
    shape_iou_high: float
    score_low: float
    score_high: float
    sam_enabled: bool
    sam_model_type: str
    sam_weights_url: str
    sam_weights_file: Path
    sam_max_buildings: int
    surrounding_radius_m: float
    min_surrounding_known: int
    age_cohort_bounds: tuple[int, ...]
    output_columns: dict[str, str]


@dataclass(frozen=True)
class FlatFeatureConfig:
    """Hold all configuration for flat-level feature extraction."""

    paths: PathsConfig
    rcn: RcnConfig
    cadastre: CadastreConfig
    osm: OsmConfig
    features: FeaturesConfig
    building: BuildingConfig
    accessibility: AccessibilityConfig
    street: StreetConfig
    construction_year: ConstructionYearConfig
    transit: TransitConfig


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
    building_raw = _section(raw, "BUILDING")
    accessibility_raw = _section(raw, "ACCESSIBILITY")
    street_raw = _section(raw, "STREET")
    construction_year_raw = _section(raw, "CONSTRUCTION_YEAR")
    transit_raw = _section(raw, "TRANSIT")

    paths = PathsConfig(
        area_file=Path(paths_raw["area_file"]),
        flat_transactions=Path(paths_raw["flat_transactions"]),
        enriched_transactions=Path(paths_raw["enriched_transactions"]),
        checkpoint_file=Path(paths_raw["checkpoint_file"]),
        checkpoint_interval_s=float(paths_raw["checkpoint_interval_s"]),
        log_dir=Path(paths_raw.get("log_dir", "apartment_prices/logs")),
    )
    rcn = RcnConfig(
        wfs_url=rcn_raw["wfs_url"],
        wfs_version=rcn_raw["wfs_version"],
        bbox_crs=rcn_raw["bbox_crs"],
        layer=rcn_raw["layer"],
        garage_function=rcn_raw["garage_function"],
        garage_match_days=int(rcn_raw["garage_match_days"]),
        request_timeout_s=int(rcn_raw["request_timeout_s"]),
        request_retries=int(rcn_raw["request_retries"]),
        retry_backoff_s=float(rcn_raw["retry_backoff_s"]),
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
        request_retries=int(cadastre_raw["request_retries"]),
        retry_backoff_s=float(cadastre_raw["retry_backoff_s"]),
    )
    osm = OsmConfig(
        overpass_url=osm_raw["overpass_url"],
        fallback_urls=tuple(osm_raw["fallback_urls"]),
        source_crs=osm_raw["source_crs"],
        levels_tag=osm_raw["levels_tag"],
        match_distance_m=float(osm_raw["match_distance_m"]),
        tile_divisions=int(osm_raw["tile_divisions"]),
        min_shared_nodes=int(osm_raw["min_shared_nodes"]),
        max_endpoints_per_tile=int(osm_raw["max_endpoints_per_tile"]),
        request_timeout_s=int(osm_raw["request_timeout_s"]),
        http_timeout_s=int(osm_raw["http_timeout_s"]),
        request_pause_s=float(osm_raw["request_pause_s"]),
        retry_backoff_s=float(osm_raw["retry_backoff_s"]),
        retry_statuses=tuple(int(code) for code in osm_raw["retry_statuses"]),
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
        market_segment_column=features_raw["market_segment_column"],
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
    building = BuildingConfig(
        buffer_m=float(building_raw["buffer_m"]),
        cadastral_match_distance_m=float(building_raw["cadastral_match_distance_m"]),
        osm_roof_tag=str(building_raw["osm_roof_tag"]),
        osm_roof_match_distance_m=float(building_raw["osm_roof_match_distance_m"]),
        output_columns=dict(building_raw["output_columns"]),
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
        http_timeout_s=int(accessibility_raw["http_timeout_s"]),
        request_pause_s=float(accessibility_raw["request_pause_s"]),
        retry_backoff_s=float(accessibility_raw["retry_backoff_s"]),
        retry_statuses=tuple(int(code) for code in accessibility_raw["retry_statuses"]),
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
    road_classes = tuple(
        StreetClassConfig(
            name=str(item["name"]),
            highway_values=tuple(str(value) for value in item["highway_values"]),
        )
        for item in street_raw["road_classes"]
    )
    street = StreetConfig(
        overpass_url=osm.overpass_url,
        fallback_urls=osm.fallback_urls,
        source_crs=osm.source_crs,
        target_crs=cadastre.target_crs,
        request_timeout_s=int(street_raw["request_timeout_s"]),
        http_timeout_s=int(street_raw["http_timeout_s"]),
        request_pause_s=float(street_raw["request_pause_s"]),
        retry_backoff_s=float(street_raw["retry_backoff_s"]),
        retry_statuses=tuple(int(code) for code in street_raw["retry_statuses"]),
        bbox_buffer_m=float(street_raw["bbox_buffer_m"]),
        road_filters=tuple(str(flt) for flt in street_raw["road_filters"]),
        major_road_classes=tuple(str(value) for value in street_raw["major_road_classes"]),
        road_classes=road_classes,
        major_road_buffer_m=float(street_raw["major_road_buffer_m"]),
        output_columns=dict(street_raw["output_columns"]),
    )
    construction_year = ConstructionYearConfig(
        index_wfs_url=construction_year_raw["index_wfs_url"],
        wfs_version=construction_year_raw["wfs_version"],
        layer_prefix=construction_year_raw["layer_prefix"],
        target_crs=construction_year_raw["target_crs"],
        page_size=int(construction_year_raw["page_size"]),
        max_pages=int(construction_year_raw["max_pages"]),
        request_timeout_s=int(construction_year_raw["request_timeout_s"]),
        request_pause_s=float(construction_year_raw["request_pause_s"]),
        request_retries=int(construction_year_raw["request_retries"]),
        download_timeout_s=int(construction_year_raw["download_timeout_s"]),
        download_workers=int(construction_year_raw["download_workers"]),
        clip_to_area=bool(construction_year_raw["clip_to_area"]),
        imagery_dir=Path(construction_year_raw["imagery_dir"]),
        sheets_file=Path(construction_year_raw["sheets_file"]),
        index_file=Path(construction_year_raw["index_file"]),
        buildings_file=Path(construction_year_raw["buildings_file"]),
        labels_file=Path(construction_year_raw["labels_file"]),
        output_file=Path(construction_year_raw["output_file"]),
        scope=str(construction_year_raw["scope"]),
        epoch_grouping=str(construction_year_raw["epoch_grouping"]),
        sheet_columns=tuple(str(value) for value in construction_year_raw["sheet_columns"]),
        manifest_columns=tuple(str(value) for value in construction_year_raw["manifest_columns"]),
        filled_false_values=tuple(
            str(value) for value in construction_year_raw["filled_false_values"]
        ),
        label_columns=tuple(str(value) for value in construction_year_raw["label_columns"]),
        presence_states=tuple(str(value) for value in construction_year_raw["presence_states"]),
        score_scale=float(construction_year_raw["score_scale"]),
        advance_cost=float(construction_year_raw["advance_cost"]),
        year_columns=tuple(str(value) for value in construction_year_raw["year_columns"]),
        year_frame_columns=tuple(
            str(value) for value in construction_year_raw["year_frame_columns"]
        ),
        age_columns=tuple(str(value) for value in construction_year_raw["age_columns"]),
        bound_source_values=dict(construction_year_raw["bound_source_values"]),
        default_flat_id_column=str(construction_year_raw["default_flat_id_column"]),
        default_building_id_column=str(construction_year_raw["default_building_id_column"]),
        default_building_key_pattern=str(construction_year_raw["default_building_key_pattern"]),
        default_transaction_date_column=str(
            construction_year_raw["default_transaction_date_column"]
        ),
        transaction_year_column=str(construction_year_raw["transaction_year_column"]),
        crop_margin_m=float(construction_year_raw["crop_margin_m"]),
        min_building_area_m2=float(construction_year_raw["min_building_area_m2"]),
        max_crop_px=int(construction_year_raw["max_crop_px"]),
        crop_pixel_size_m=float(construction_year_raw["crop_pixel_size_m"]),
        color_change_low=float(construction_year_raw["color_change_low"]),
        color_change_high=float(construction_year_raw["color_change_high"]),
        shape_iou_low=float(construction_year_raw["shape_iou_low"]),
        shape_iou_high=float(construction_year_raw["shape_iou_high"]),
        score_low=float(construction_year_raw["score_low"]),
        score_high=float(construction_year_raw["score_high"]),
        sam_enabled=bool(construction_year_raw["sam_enabled"]),
        sam_model_type=str(construction_year_raw["sam_model_type"]),
        sam_weights_url=str(construction_year_raw["sam_weights_url"]),
        sam_weights_file=Path(construction_year_raw["sam_weights_file"]),
        sam_max_buildings=int(construction_year_raw["sam_max_buildings"]),
        surrounding_radius_m=float(construction_year_raw["surrounding_radius_m"]),
        min_surrounding_known=int(construction_year_raw["min_surrounding_known"]),
        age_cohort_bounds=tuple(
            int(value) for value in construction_year_raw["age_cohort_bounds"]
        ),
        output_columns=dict(construction_year_raw["output_columns"]),
    )
    job_hubs = tuple(
        JobHubConfig(
            name=str(hub["name"]),
            lat=float(hub["lat"]),
            lon=float(hub["lon"]),
        )
        for hub in transit_raw["job_hubs"]
    )
    transit = TransitConfig(
        gtfs_url=transit_raw["gtfs_url"],
        gtfs_cache=Path(transit_raw["gtfs_cache"]),
        cache_max_age_days=int(transit_raw["cache_max_age_days"]),
        source_crs=transit_raw["source_crs"],
        target_crs=transit_raw["target_crs"],
        request_timeout_s=int(transit_raw["request_timeout_s"]),
        service_weekday=str(transit_raw["service_weekday"]),
        peak_departure_time=str(transit_raw["peak_departure_time"]),
        offpeak_departure_time=str(transit_raw["offpeak_departure_time"]),
        frequency_start_time=str(transit_raw["frequency_start_time"]),
        frequency_end_time=str(transit_raw["frequency_end_time"]),
        connection_window_start_time=str(transit_raw["connection_window_start_time"]),
        max_journey_minutes=float(transit_raw["max_journey_minutes"]),
        access_walk_radius_m=float(transit_raw["access_walk_radius_m"]),
        max_access_distance_m=float(transit_raw["max_access_distance_m"]),
        destination_walk_radius_m=float(transit_raw["destination_walk_radius_m"]),
        transfer_walk_radius_m=float(transit_raw["transfer_walk_radius_m"]),
        min_transfer_time_s=int(transit_raw["min_transfer_time_s"]),
        walking_speed_kmh=float(transit_raw["walking_speed_kmh"]),
        line_column=str(transit_raw["line_column"]),
        centre_lat=float(transit_raw["centre_lat"]),
        centre_lon=float(transit_raw["centre_lon"]),
        job_hubs=job_hubs,
        output_columns=dict(transit_raw["output_columns"]),
    )
    return FlatFeatureConfig(
        paths=paths,
        rcn=rcn,
        cadastre=cadastre,
        osm=osm,
        features=features,
        building=building,
        accessibility=accessibility,
        street=street,
        construction_year=construction_year,
        transit=transit,
    )
