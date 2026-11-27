"""Derive flat-level physical and transaction attributes for the price model."""

from dataclasses import dataclass

import geopandas as gpd
import pandas as pd

from apartment_prices.config import FlatFeatureConfig


@dataclass
class FlatFeatureExtractor:
    """Derive flat-level feature columns from cleaned RCN transaction rows."""

    config: FlatFeatureConfig

    def _numeric(self, flats: pd.DataFrame, column: str) -> pd.Series:
        """Return a column coerced to numeric values, or a missing series."""
        if column not in flats.columns:
            return pd.Series(float("nan"), index=flats.index, dtype="float64")
        return pd.to_numeric(flats[column], errors="coerce")

    def _floor_band(self, floor: pd.Series) -> pd.Series:
        """Assign the configured label for each floor, including below-ground floors."""
        labels = pd.Series(pd.NA, index=floor.index, dtype="object")
        for band in self.config.features.floor_bands:
            if band.min is None and band.max is None:
                continue
            if band.min is None:
                mask = floor <= band.max
            elif band.max is None:
                mask = floor >= band.min
            else:
                mask = floor.between(band.min, band.max)
            labels.loc[mask & floor.notna()] = band.label
        lowest = min(
            band.min for band in self.config.features.floor_bands if band.min is not None
        )
        labels.loc[(floor < lowest) & floor.notna()] = self.config.features.below_ground_label
        return labels

    def extract(self, flats: pd.DataFrame) -> pd.DataFrame:
        """Return one feature column per configured flat-level attribute."""
        features_cfg = self.config.features
        names = features_cfg.output_columns

        usable_area = self._numeric(flats, features_cfg.usable_area_column)
        ancillary_area = self._numeric(flats, features_cfg.ancillary_area_column)
        rooms = self._numeric(flats, features_cfg.rooms_column)
        floor = self._numeric(flats, features_cfg.floor_column)
        floors = self._numeric(flats, names["building_floor_count"])
        impossible_floors = floor.notna() & floors.notna() & (floor > floors)
        floors = floors.mask(impossible_floors)
        valid_floors = floors.between(
            features_cfg.min_building_floors, features_cfg.max_building_floors
        )

        total_area = usable_area + ancillary_area.fillna(0)
        total_area = total_area.where(usable_area.notna())
        ratio = (ancillary_area / usable_area).where(usable_area > 0)
        average_room_size = (usable_area / rooms).where(rooms > 0)
        rooms_per_10_sqm = (rooms * 10 / usable_area).where(usable_area > 0)

        relative_floor = (floor / floors).where(floor > 0)
        relative_floor = relative_floor.where(valid_floors)
        is_top_floor = (
            floor.eq(floors) & floor.gt(0) & valid_floors
        ).fillna(False).astype(bool)
        has_elevator = pd.Series(pd.NA, index=flats.index, dtype="boolean")
        has_elevator.loc[valid_floors] = floors.loc[valid_floors] >= features_cfg.elevator_min_floors

        vat_amounts = [self._numeric(flats, column) for column in features_cfg.vat_columns]
        vat_status = pd.Series(
            features_cfg.vat_missing_label, index=flats.index, dtype="object"
        )
        if vat_amounts:
            amounts = pd.concat(vat_amounts, axis=1)
            all_zero = amounts.eq(0).all(axis=1) & amounts.notna().any(axis=1)
            any_positive = amounts.gt(0).any(axis=1)
            vat_status.loc[all_zero] = features_cfg.vat_zero_label
            vat_status.loc[any_positive] = features_cfg.vat_charged_label

        garage_column = names["has_garage"]
        has_garage = flats[garage_column] if garage_column in flats.columns else False
        building_source = flats.get(names["building_floor_source"], None)
        building_date = flats.get(names["building_floor_date"], None)
        if isinstance(building_source, pd.Series):
            building_source = building_source.mask(impossible_floors)
        if isinstance(building_date, pd.Series):
            building_date = building_date.mask(impossible_floors)
        geometry = flats.get("geometry")
        coordinate_x = (
            geometry.x
            if isinstance(geometry, gpd.GeoSeries)
            else pd.Series(float("nan"), index=flats.index, dtype="float64")
        )
        coordinate_y = (
            geometry.y
            if isinstance(geometry, gpd.GeoSeries)
            else pd.Series(float("nan"), index=flats.index, dtype="float64")
        )

        features = {
            names["usable_area"]: usable_area,
            names["ancillary_area"]: ancillary_area,
            names["has_ancillary_area"]: ancillary_area.notna(),
            names["total_area"]: total_area,
            names["ancillary_usable_ratio"]: ratio,
            names["rooms"]: rooms,
            names["average_room_size"]: average_room_size,
            names["rooms_per_10_sqm"]: rooms_per_10_sqm,
            names["floor"]: floor,
            names["floor_band"]: self._floor_band(floor),
            names["is_ground_floor"]: floor.eq(1).fillna(False).astype(bool),
            names["is_top_floor"]: is_top_floor,
            names["relative_floor"]: relative_floor,
            names["has_elevator"]: has_elevator,
            names["building_floor_count"]: floors,
            names["building_floor_source"]: building_source,
            names["building_floor_date"]: building_date,
            names["vat_status"]: vat_status,
            names["transaction_type"]: flats.get(features_cfg.transaction_type_column, None),
            names["market_segment"]: flats.get(features_cfg.market_segment_column, None),
            names["seller_type"]: flats.get(features_cfg.seller_column, None),
            names["buyer_type"]: flats.get(features_cfg.buyer_column, None),
            names["has_garage"]: has_garage,
            names["coordinate_x"]: coordinate_x,
            names["coordinate_y"]: coordinate_y,
        }
        return pd.DataFrame(features, index=flats.index)
