"""Derive building-level and immediate-surrounding features for the price model."""

from dataclasses import dataclass
import logging

import geopandas as gpd
import numpy as np
import pandas as pd
from shapely.geometry import box

from apartment_prices.building_utils import extract_building_key
from apartment_prices.config import FlatFeatureConfig


LOGGER = logging.getLogger(__name__)


@dataclass
class BuildingFeatureExtractor:
    """Derive building footprint, type and buffer aggregates for every flat."""

    config: FlatFeatureConfig

    def _building_frame(self, buildings: gpd.GeoDataFrame) -> gpd.GeoDataFrame:
        """Return buildings with computed per-building geometry features."""
        cfg = self.config.building
        names = cfg.output_columns
        id_attr = self.config.cadastre.building_id_attribute
        frame = buildings.copy()
        if id_attr not in frame.columns:
            frame[id_attr] = None
        frame["_building_key"] = frame[id_attr].astype("string")
        frame[names["footprint_area"]] = frame.geometry.area
        frame[names["perimeter"]] = frame.geometry.length
        area = frame[names["footprint_area"]]
        perimeter = frame[names["perimeter"]]
        frame[names["shape_index"]] = (perimeter / np.sqrt(area.where(area > 0))).replace(
            [np.inf, -np.inf], np.nan
        )
        if "RODZAJ" in frame.columns:
            frame[names["type"]] = frame["RODZAJ"].astype("object")
        else:
            frame[names["type"]] = pd.Series(None, index=frame.index, dtype="object")
        return frame

    def _adjacency(self, frame: gpd.GeoDataFrame) -> pd.Series:
        """Return nearest-building distance for each building key."""
        if frame.empty:
            return pd.Series(dtype="float64")
        centroids = np.column_stack(
            [frame.geometry.centroid.x.to_numpy(), frame.geometry.centroid.y.to_numpy()]
        )
        count = len(centroids)
        if count <= 1:
            nearest = np.array([float("nan")] * count)
        else:
            nearest = np.empty(count, dtype="float64")
            for index in range(count):
                deltas = centroids - centroids[index]
                distances = np.sqrt((deltas * deltas).sum(axis=1))
                distances[index] = np.inf
                nearest[index] = distances.min()
        return pd.Series(nearest, index=frame["_building_key"], dtype="float64")

    def _buffer_aggregates(
        self,
        frame: gpd.GeoDataFrame,
        parking: gpd.GeoDataFrame | None,
    ) -> tuple[pd.Series, pd.Series]:
        """Return FAR and parking area per building for each building key."""
        cfg = self.config.building
        names = cfg.output_columns
        buffer_m = cfg.buffer_m
        far: dict[str, float] = {}
        parking_ratio: dict[str, float] = {}
        if frame.empty:
            return pd.Series(dtype="float64"), pd.Series(dtype="float64")

        sindex = frame.sindex
        parking_sindex = parking.sindex if (parking is not None and not parking.empty) else None

        for _, row in frame.iterrows():
            key = row["_building_key"]
            geometry = row.geometry
            buffer_geom = geometry.buffer(buffer_m)
            candidate_idx = list(sindex.intersection(buffer_geom.bounds))
            total_area = 0.0
            building_count = 0
            for idx in candidate_idx:
                candidate = frame.iloc[idx]
                if candidate.geometry.intersects(buffer_geom):
                    total_area += float(candidate.geometry.area)
                    building_count += 1
            buffer_area = float(buffer_geom.area)
            far[key] = total_area / buffer_area if buffer_area > 0 else float("nan")

            if parking_sindex is not None and parking is not None:
                parking_idx = list(parking_sindex.intersection(buffer_geom.bounds))
                parking_area = 0.0
                parking_capacity = 0.0
                has_capacity = "capacity" in parking.columns
                for idx in parking_idx:
                    candidate = parking.iloc[idx]
                    if candidate.geometry.intersects(buffer_geom):
                        parking_area += float(candidate.geometry.area)
                        if has_capacity:
                            try:
                                parking_capacity += float(candidate["capacity"])
                            except (TypeError, ValueError):
                                pass
                denominator = building_count if building_count > 0 else 1
                if parking_area > 0:
                    parking_ratio[key] = parking_area / denominator
                elif has_capacity and parking_capacity > 0:
                    parking_ratio[key] = parking_capacity / denominator
                else:
                    parking_ratio[key] = 0.0
            else:
                parking_ratio[key] = float("nan")

        return (
            pd.Series(far, dtype="float64"),
            pd.Series(parking_ratio, dtype="float64"),
        )

    def _spatial_keys(
        self, flats: pd.DataFrame, buildings: gpd.GeoDataFrame, distance: float
    ) -> pd.Series:
        """Match each flat point to its building, then to the nearest one nearby."""
        missing = pd.Series(pd.NA, index=flats.index, dtype="object")
        target = gpd.GeoDataFrame(
            {"position": range(len(flats))},
            geometry=flats.geometry.values,
            crs=flats.crs,
        )
        source = buildings[["_building_key", "geometry"]]
        within = gpd.sjoin(target, source, predicate="within", how="inner")
        within = within.drop_duplicates("position").set_index("position")
        unmatched = target[~target["position"].isin(within.index)]
        nearest = gpd.sjoin_nearest(
            unmatched,
            source,
            max_distance=distance,
            how="inner",
        )
        nearest = nearest.drop_duplicates("position").set_index("position")
        keys = pd.concat([within["_building_key"], nearest["_building_key"]])
        keys = keys.reindex(range(len(flats)))
        keys.index = flats.index
        return keys.where(keys.notna(), missing)

    def extract(
        self,
        flats: pd.DataFrame,
        buildings: gpd.GeoDataFrame,
        parking: gpd.GeoDataFrame | None = None,
        osm_buildings: gpd.GeoDataFrame | None = None,
    ) -> pd.DataFrame:
        """Return one feature column per building-level attribute."""
        cfg = self.config.building
        names = cfg.output_columns
        local_id_col = self.config.features.local_id_column
        key_pattern = self.config.features.building_key_pattern
        feature_names = [
            name
            for key, name in names.items()
            if key not in ("roof_type", "source")
        ]

        empty_values = {names["source"]: pd.Series(None, index=flats.index, dtype="object")}
        for key, name in names.items():
            if key in ("roof_type", "source"):
                continue
            if name == names["type"]:
                empty_values[name] = pd.Series(None, index=flats.index, dtype="object")
            else:
                empty_values[name] = pd.Series(float("nan"), index=flats.index, dtype="float64")
        empty = pd.DataFrame(empty_values, index=flats.index)

        if buildings is None or buildings.empty:
            return empty

        buildings = buildings.copy()
        if buildings.crs is not None and hasattr(flats, "crs") and flats.crs is not None and buildings.crs != flats.crs:
            buildings = buildings.to_crs(flats.crs)
        if parking is not None and parking.crs is not None and parking.crs != buildings.crs:
            parking = parking.to_crs(buildings.crs)

        frame = self._building_frame(buildings)
        adjacency = self._adjacency(frame)
        far_series, parking_series = self._buffer_aggregates(frame, parking)

        frame[names["adjacency"]] = frame["_building_key"].map(adjacency)
        frame[names["far"]] = frame["_building_key"].map(far_series)
        frame[names["parking_ratio"]] = frame["_building_key"].map(parking_series)

        lookup = frame.set_index("_building_key")

        keys = self._spatial_keys(flats, frame, cfg.cadastral_match_distance_m)
        if local_id_col in flats.columns:
            id_keys = flats[local_id_col].map(
                lambda value: extract_building_key(value, key_pattern)
            )
            keys = keys.fillna(id_keys)

        features: dict[str, pd.Series] = {}
        for column_name in feature_names:
            missing = None if column_name == names["type"] else float("nan")
            features[column_name] = (
                keys.map(lambda value, col=column_name, m=missing: lookup[col].get(value, m))
                if column_name in lookup.columns
                else pd.Series(missing, index=flats.index, dtype=features_dtype(column_name, names))
            )

        cadastral = features[names["footprint_area"]].notna()
        features[names["source"]] = pd.Series(
            "cadastre", index=flats.index, dtype="object"
        ).where(cadastral, None)

        if osm_buildings is not None and not osm_buildings.empty and not cadastral.all():
            osm = osm_buildings.copy()
            if osm.crs is not None and osm.crs != flats.crs:
                osm = osm.to_crs(flats.crs)
            osm_frame = self._building_frame(osm)
            osm_frame[names["adjacency"]] = osm_frame["_building_key"].map(
                self._adjacency(osm_frame)
            )
            osm_far, osm_parking = self._buffer_aggregates(osm_frame, parking)
            osm_frame[names["far"]] = osm_frame["_building_key"].map(osm_far)
            osm_frame[names["parking_ratio"]] = osm_frame["_building_key"].map(osm_parking)
            osm_lookup = osm_frame.set_index("_building_key")
            osm_keys = self._spatial_keys(
                flats.loc[~cadastral],
                osm_frame,
                self.config.osm.match_distance_m,
            )
            for column_name in feature_names:
                if column_name not in osm_lookup.columns:
                    continue
                missing = None if column_name == names["type"] else float("nan")
                values = osm_keys.map(
                    lambda value, col=column_name, m=missing: osm_lookup[col].get(value, m)
                )
                features[column_name] = features[column_name].fillna(values)
            osm_matched = features[names["footprint_area"]].notna() & ~cadastral
            features[names["source"]] = features[names["source"]].fillna(
                pd.Series("osm", index=flats.index, dtype="object").where(osm_matched, None)
            )
            LOGGER.info(
                "OSM building fallback matched %s flats", int(osm_matched.sum())
            )
        return pd.DataFrame(features, index=flats.index)


def features_dtype(column_name: str, names: dict[str, str]) -> str:
    """Return the pandas dtype for a configured building feature column."""
    return "object" if column_name == names["type"] else "float64"