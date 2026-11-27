"""Feature roles for the flat-price model.

The lists follow ``apartment_prices/plans/flat_price_preprocessing_plan.md`` and
``flat_price_model_variables.md``.  The source parquet contains more engineered
features than the 65-column extract the plan was written against, so every
``Implemented`` feature that is physically present and usable is included here.

Rules kept from the plans:

* the target is ``price_per_sqm_norm`` and is never a predictor;
* only engineered/pipeline features are used, plus the created ``market_segment``
  (which is identical to the requested original ``tran_rodzaj_rynku``);
* raw prices, VAT amounts, identifiers, dates, geometry, helpers, constants and
  all-null columns are excluded;
* ``transaction_year``/``transaction_month`` are helpers, never features.
"""

from __future__ import annotations

TARGET = "price_per_sqm_norm"
TRANSACTION_ID = "transaction_id"
DATE_COLUMN = "dok_data"

# Created numeric features.  ``x``/``y`` are kept as features (scaled) and also
# duplicated into the helper side table for spatial grouping.
NUMERIC_FEATURES: tuple[str, ...] = (
    "usable_area",
    "ancillary_area",
    "ancillary_usable_ratio",
    "total_area",
    "rooms",
    "average_room_size",
    "rooms_per_10_sqm",
    "floor",
    "relative_floor",
    "building_floor_count",
    "x",
    "y",
    "building_footprint_area_m2",
    "building_perimeter_m",
    "building_shape_index",
    "floor_area_ratio_200m",
    "building_nearest_building_distance_m",
    "parking_ratio_200m",
    "centre_distance_m",
    "metro_station_distance_m",
    "tram_bus_stop_distance_m",
    "park_distance_m",
    "forest_distance_m",
    "river_distance_m",
    "school_kindergarten_distance_m",
    "university_distance_m",
    "healthcare_distance_m",
    "supermarket_mall_distance_m",
    "restaurant_cafe_service_distance_m",
    "sport_culture_distance_m",
    "arterial_road_distance_m",
    "open_land_distance_m",
    "cycleway_distance_m",
    "green_area_distance_m",
    "industrial_distance_m",
    "brownfield_distance_m",
    "water_body_distance_m",
    "power_line_distance_m",
    "cemetery_distance_m",
    "parking_distance_m",
    "walkability_score",
    "metro_walk_distance_m",
    "metro_walk_time_min",
    "nearest_road_distance_m",
    "nearest_major_road_distance_m",
    "major_road_count_200m",
    "pt_lines_count",
    "pt_peak_departures_per_hour",
    "pt_centre_travel_time_peak_min",
    "pt_job_hub_travel_time_peak_min",
    "pt_centre_travel_time_offpeak_min",
    "pt_job_hub_travel_time_offpeak_min",
)

CATEGORICAL_FEATURES: tuple[str, ...] = (
    "floor_band",
    "vat_status",
    "transaction_type",
    "market_segment",
    "seller_type",
    "buyer_type",
    "building_type",
    "roof_type",
    "nearest_road_class",
)

BOOLEAN_FEATURES: tuple[str, ...] = (
    "has_ancillary_area",
    "is_ground_floor",
    "is_top_floor",
    "has_garage",
)

# Nullable boolean from the upstream elevator heuristic: 1, 0 or unknown.
TRI_STATE_FEATURES: tuple[str, ...] = ("has_elevator",)

FEATURE_COLUMNS: tuple[str, ...] = (
    NUMERIC_FEATURES
    + CATEGORICAL_FEATURES
    + BOOLEAN_FEATURES
    + TRI_STATE_FEATURES
)

# Non-negative, heavy-tailed columns.  ``x``/``y`` are deliberately not clipped
# (clamping coordinates would distort edge locations) and discrete/ordinal
# columns such as ``floor`` (which legitimately contains -1 for basements) are
# not winsorised either.
LOG1P_FEATURES: tuple[str, ...] = (
    "usable_area",
    "total_area",
    "ancillary_area",
    "average_room_size",
)

WINSORIZE_FEATURES: tuple[str, ...] = (
    "usable_area",
    "ancillary_area",
    "ancillary_usable_ratio",
    "total_area",
    "average_room_size",
    "rooms_per_10_sqm",
    "building_footprint_area_m2",
    "building_perimeter_m",
    "building_shape_index",
    "floor_area_ratio_200m",
    "building_nearest_building_distance_m",
    "parking_ratio_200m",
    "centre_distance_m",
    "metro_station_distance_m",
    "tram_bus_stop_distance_m",
    "park_distance_m",
    "forest_distance_m",
    "river_distance_m",
    "school_kindergarten_distance_m",
    "university_distance_m",
    "healthcare_distance_m",
    "supermarket_mall_distance_m",
    "restaurant_cafe_service_distance_m",
    "sport_culture_distance_m",
    "arterial_road_distance_m",
    "open_land_distance_m",
    "cycleway_distance_m",
    "green_area_distance_m",
    "industrial_distance_m",
    "brownfield_distance_m",
    "water_body_distance_m",
    "power_line_distance_m",
    "cemetery_distance_m",
    "parking_distance_m",
    "metro_walk_distance_m",
    "metro_walk_time_min",
    "nearest_road_distance_m",
    "nearest_major_road_distance_m",
    "pt_peak_departures_per_hour",
    "pt_centre_travel_time_peak_min",
    "pt_job_hub_travel_time_peak_min",
    "pt_centre_travel_time_offpeak_min",
    "pt_job_hub_travel_time_offpeak_min",
)

# Source columns kept only for splitting, spatial grouping and auditing.
HELPER_SOURCE_COLUMNS: tuple[str, ...] = (
    "transaction_id",
    "dok_data",
    "transaction_year",
    "transaction_month",
    "x",
    "y",
    "lon",
    "lat",
    "lok_id_lokalu",
    "tran_wersja_id",
    "geometry",
)

# Every source column that is neither a feature, the target, nor a helper.  The
# loader asserts this covers the full parquet so a future extract cannot slip a
# raw/leaky column into X silently.
DROPPED_COLUMN_REASONS: dict[str, str] = {
    # identifiers, documents, record metadata
    "gml_id": "identifier",
    "gid": "identifier",
    "tran_lokalny_id_iip": "identifier",
    "tran_oznaczenie_trans": "identifier",
    "dok_oznaczenie": "document metadata",
    "dok_tworca": "document metadata",
    "lok_adres": "address/identifier",
    "lok_info": "all-null",
    "serwis_rcn": "all-null",
    # duplicates of created pipeline columns
    "lok_pow_uzyt": "duplicate of usable_area",
    "lok_pow_przyn": "duplicate of ancillary_area",
    "lok_liczba_izb": "duplicate of rooms",
    "lok_nr_kond": "duplicate of floor",
    "tran_rodzaj_trans": "duplicate of transaction_type",
    "tran_rodzaj_rynku": "duplicate of market_segment",
    "tran_sprzedajacy": "duplicate of seller_type",
    "tran_kupujacy": "duplicate of buyer_type",
    # raw prices and VAT amounts (target leakage / not predictors)
    "tran_cena_brutto": "raw price",
    "tran_cena_brutto_norm": "raw price",
    "tran_vat": "raw VAT amount",
    "nier_cena_brutto": "raw price",
    "nier_vat": "raw VAT amount",
    "lok_cena_brutto": "raw price",
    "lok_vat": "raw VAT amount",
    "price_per_sqm": "raw price",
    # constants / all-null / metadata
    "teryt": "constant",
    "tran_przestrzen_nazw": "constant",
    "nier_rodzaj": "constant",
    "nier_udzial": "constant",
    "nier_pow_gruntu": "all-null",
    "nier_opis": "all-null",
    "building_floor_source": "constant metadata",
    "building_floor_date": "metadata, not a predictor",
    "building_source": "provenance metadata, not a listed predictor",
    "construction_year_min": "all-null",
    "construction_year_max": "all-null",
    "construction_year_mid": "all-null",
    "building_age_min": "all-null",
    "building_age_max": "all-null",
    "building_age_mid": "all-null",
    "surrounding_buildings_count": "constant",
    "surrounding_year_known_share": "all-null",
    "surrounding_age_mean": "all-null",
    "surrounding_age_median": "all-null",
    "surrounding_age_std": "all-null",
    "surrounding_age_iqr": "all-null",
    "surrounding_share_le_2005": "all-null",
    "surrounding_share_2006_2010": "all-null",
    "surrounding_share_2011_2015": "all-null",
    "surrounding_share_2016_2020": "all-null",
    "surrounding_share_2021_plus": "all-null",
}
