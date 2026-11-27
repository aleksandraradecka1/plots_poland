"""Estimate construction-year intervals and derive flat-level age features."""

from dataclasses import dataclass
import logging
from pathlib import Path

import geopandas as gpd
import numpy as np
import pandas as pd

from apartment_prices.building_floors import CadastralFloorSource
from apartment_prices.building_utils import extract_building_key
from apartment_prices.config import (
    ConstructionYearConfig,
    FlatFeatureConfig,
    load_config,
)
from apartment_prices.geo_utils import area_bbox
from apartment_prices.ortho_imagery import OrthoDownloader, OrthoSheetIndexSource
from apartment_prices.presence_labels import (
    EpochRasterStore,
    PresenceLabeler,
    SamMaskRefiner,
    decode_monotone,
)


LOGGER = logging.getLogger(__name__)


@dataclass
class ConstructionYearEstimator:
    """Turn decoded presence sequences into construction-year intervals."""

    config: ConstructionYearConfig

    def estimate(self, labels: pd.DataFrame) -> pd.DataFrame:
        """Return one interval per building with its bound source."""
        if labels.empty:
            return pd.DataFrame({column: [] for column in self.config.year_frame_columns})
        results: list[dict[str, object]] = []
        for building_id, group in labels.groupby("building_id", sort=False):
            frame = group.sort_values("acquired").reset_index(drop=True)
            if "score" in frame.columns:
                states = decode_monotone(
                    frame["score"].astype(float).tolist(), self.config
                )
            else:
                states = frame["state"].tolist()
            years = pd.to_datetime(frame["acquired"]).dt.year.tolist()
            first_exists = next(
                (index for index, state in enumerate(states) if state == "exists"), None
            )
            if first_exists is None:
                observed = [
                    index
                    for index, state in enumerate(states)
                    if state in {"not_exists", "construction"}
                ]
                if not observed:
                    minimum = maximum = None
                    source = self.config.bound_source_values["unknown"]
                else:
                    minimum, maximum = years[observed[-1]], None
                    source = self.config.bound_source_values["open_upper"]
            else:
                maximum = years[first_exists]
                preceding = [
                    index
                    for index in range(first_exists)
                    if states[index] in {"not_exists", "construction"}
                ]
                minimum = years[preceding[-1]] if preceding else None
                source = (
                    self.config.bound_source_values["interval"]
                    if preceding
                    else self.config.bound_source_values["open_lower"]
                )
            midpoint = (
                (float(minimum) + float(maximum)) / 2
                if minimum is not None and maximum is not None
                else (
                    float(maximum)
                    if maximum is not None
                    else (float(minimum) if minimum is not None else None)
                )
            )
            results.append(
                {
                    "building_id": building_id,
                    "construction_year_min": minimum,
                    "construction_year_max": maximum,
                    "construction_year_mid": midpoint,
                    "bound_source": source,
                }
            )
        return pd.DataFrame(results, columns=list(self.config.year_frame_columns))


def _transaction_year(
    flats: pd.DataFrame,
    config: ConstructionYearConfig,
    date_column: str,
) -> pd.Series:
    """Return the transaction year from a prepared column or source date."""
    if config.transaction_year_column in flats.columns:
        return pd.to_numeric(flats[config.transaction_year_column], errors="coerce")
    if date_column in flats.columns:
        dates = pd.to_datetime(flats[date_column], errors="coerce")
        return dates.dt.year
    return pd.Series(np.nan, index=flats.index, dtype="float64")


def _building_keys(values: pd.Series, pattern: str) -> pd.Series:
    """Extract cadastral building keys from flat identifiers."""
    return values.map(lambda value: extract_building_key(value, pattern))


@dataclass
class ConstructionYearJoiner:
    """Join building-year intervals onto flats and derive age columns."""

    config: FlatFeatureConfig

    def join(self, flats: pd.DataFrame, years: pd.DataFrame | None) -> pd.DataFrame:
        """Return construction-year and building-age columns aligned to flats."""
        settings = self.config.construction_year
        names = settings.output_columns
        columns = [
            names[column]
            for column in (*settings.year_columns, *settings.age_columns)
            if column in names
        ]
        result = pd.DataFrame(
            {column: pd.Series(np.nan, index=flats.index, dtype="float64") for column in columns},
            index=flats.index,
        )
        if years is None or years.empty:
            return result
        features = self.config.features
        local_id = features.local_id_column
        keys = (
            _building_keys(flats[local_id], features.building_key_pattern)
            if local_id in flats.columns
            else pd.Series(None, index=flats.index, dtype="object")
        )
        building_id = settings.default_building_id_column
        lookup = years.drop_duplicates(subset=building_id).set_index(building_id)
        for column in settings.year_columns:
            values = lookup[column] if column in lookup.columns else pd.Series(dtype="float64")
            result[names[column]] = pd.to_numeric(keys.map(values), errors="coerce")
        transaction_year = _transaction_year(flats, settings, features.transaction_date_column)
        result[names["building_age_min"]] = transaction_year - result[names["construction_year_max"]]
        result[names["building_age_max"]] = transaction_year - result[names["construction_year_min"]]
        both_bounds = result[names["construction_year_min"]].notna() & result[
            names["construction_year_max"]
        ].notna()
        result[names["building_age_mid"]] = (
            transaction_year - result[names["construction_year_mid"]]
        ).where(both_bounds)
        return result


@dataclass
class SurroundingAgeExtractor:
    """Aggregate neighbouring buildings' ages at each transaction date."""

    config: ConstructionYearConfig
    flat_id_column: str | None = None
    building_id_column: str | None = None
    building_key_pattern: str | None = None
    transaction_date_column: str | None = None

    def __post_init__(self) -> None:
        """Fill column and key defaults from configuration."""
        self.flat_id_column = self.flat_id_column or self.config.default_flat_id_column
        self.building_id_column = self.building_id_column or self.config.default_building_id_column
        self.building_key_pattern = (
            self.building_key_pattern or self.config.default_building_key_pattern
        )
        self.transaction_date_column = (
            self.transaction_date_column or self.config.default_transaction_date_column
        )

    def _surrounding_columns(self) -> list[str]:
        """Return the configured output names owned by this extractor."""
        return [
            name
            for name in self.config.output_columns.values()
            if name.startswith("surrounding_")
        ]

    def _empty(self, index: pd.Index) -> pd.DataFrame:
        """Return null surrounding-age columns for every flat."""
        return pd.DataFrame(
            {
                name: pd.Series(np.nan, index=index, dtype="float64")
                for name in self._surrounding_columns()
            },
            index=index,
        )

    def extract(
        self,
        flats: gpd.GeoDataFrame,
        buildings: gpd.GeoDataFrame | None,
        years: pd.DataFrame | None,
    ) -> pd.DataFrame:
        """Return leave-one-out buffer statistics for each flat."""
        result = self._empty(flats.index)
        if buildings is None or buildings.empty or years is None or years.empty:
            for name in self._surrounding_columns():
                if name == self.config.output_columns["surrounding_buildings_count"]:
                    result[name] = 0.0
            return result
        count_name = self.config.output_columns["surrounding_buildings_count"]
        share_name = self.config.output_columns["surrounding_year_known_share"]
        share_columns = [
            name
            for name in self.config.output_columns.values()
            if name.startswith("surrounding_share_")
        ]
        frame = buildings.copy()
        work_flats = flats.to_crs(frame.crs) if frame.crs and flats.crs != frame.crs else flats
        building_id = self.config.default_building_id_column
        minimum, maximum, midpoint = self.config.year_columns
        known_years = years.drop_duplicates(subset=building_id).set_index(building_id)
        point_year = pd.Series(np.nan, index=frame.index, dtype="float64")
        complete = pd.Series(False, index=known_years.index)
        if {minimum, maximum, midpoint}.issubset(known_years.columns):
            complete = known_years[minimum].notna() & known_years[maximum].notna()
        if self.building_id_column in frame.columns and midpoint in known_years.columns:
            mapped = frame[self.building_id_column].map(known_years.loc[complete, midpoint])
            point_year = pd.to_numeric(mapped, errors="coerce")
        frame["_point_year"] = point_year
        sindex = frame.sindex
        radius = self.config.surrounding_radius_m
        bounds = self.config.age_cohort_bounds

        for index, flat in work_flats.iterrows():
            geometry = flat.geometry
            own_key = (
                _building_keys(
                    pd.Series([flat.get(self.flat_id_column)]), self.building_key_pattern
                ).iloc[0]
                if self.flat_id_column in flats.columns
                else None
            )
            if geometry is None or geometry.is_empty:
                result.loc[index, count_name] = 0.0
                result.loc[index, share_name] = 0.0
                continue
            buffer = geometry.buffer(radius)
            candidates = frame.iloc[list(sindex.intersection(buffer.bounds))]
            candidates = candidates[candidates.geometry.intersects(buffer)]
            neighbours = candidates[candidates[self.building_id_column] != own_key]
            known = neighbours[neighbours["_point_year"].notna()]
            count = len(neighbours)
            result.loc[index, count_name] = float(count)
            result.loc[index, share_name] = float(len(known) / count) if count else 0.0
            if len(known) < self.config.min_surrounding_known:
                continue
            transaction_year = _transaction_year(
                flats.loc[[index]], self.config, self.transaction_date_column
            ).iloc[0]
            ages = transaction_year - known["_point_year"].astype(float)
            result.loc[index, self.config.output_columns["surrounding_age_mean"]] = float(ages.mean())
            result.loc[index, self.config.output_columns["surrounding_age_median"]] = float(ages.median())
            result.loc[index, self.config.output_columns["surrounding_age_std"]] = float(ages.std() or 0.0)
            quartiles = np.percentile(ages.to_numpy(dtype=float), [25, 75])
            result.loc[index, self.config.output_columns["surrounding_age_iqr"]] = float(quartiles[1] - quartiles[0])
            point_years = known["_point_year"].to_numpy(dtype=float)
            edges = [-np.inf, *bounds, np.inf]
            counts = [
                int(((point_years > lower) & (point_years <= upper)).sum())
                for lower, upper in zip(edges, edges[1:])
            ]
            for name, count_in_bin in zip(share_columns, counts):
                result.loc[index, name] = float(count_in_bin / len(known))
        return result


def main() -> None:
    """Download imagery, label buildings and write the construction-year table."""
    config = load_config(Path("config/flat_features_config.yaml"))
    settings = config.construction_year
    area = gpd.read_file(config.paths.area_file).to_crs(settings.target_crs)
    minx, miny, maxx, maxy = area.geometry.union_all().convex_hull.bounds
    sheets_file = settings.sheets_file
    if sheets_file.exists():
        sheets = gpd.read_parquet(sheets_file)
        LOGGER.info("Reusing %d cached orthophoto sheets", len(sheets))
    else:
        sheets = OrthoSheetIndexSource(settings).download((minx, miny, maxx, maxy), area)
        if sheets.empty:
            raise RuntimeError("No GUGiK orthophoto sheets were discovered for the district")
        sheets_file.parent.mkdir(parents=True, exist_ok=True)
        sheets.to_parquet(sheets_file, index=False)
    if sheets.empty:
        raise RuntimeError("No GUGiK orthophoto sheets are available for the district")
    LOGGER.info(
        "Discovered %d orthophoto sheets across %d epochs",
        len(sheets),
        sheets["acquired"].dt.year.nunique(),
    )
    manifest = OrthoDownloader(settings).run(sheets, area)
    usable = manifest[manifest["path"].notna()]
    if usable.empty:
        raise RuntimeError("No orthophoto tiles could be clipped to the district")
    epoch_count = (
        pd.to_datetime(usable["acquired"]).dt.year.nunique()
        if settings.epoch_grouping == "year"
        else pd.to_datetime(usable["acquired"]).nunique()
    )
    LOGGER.info(
        "Using %d clipped tiles across %d epochs",
        len(usable),
        epoch_count,
    )

    id_column = config.cadastre.building_id_attribute
    district_geometry = area.geometry.union_all()
    if settings.buildings_file.exists():
        buildings = gpd.read_parquet(settings.buildings_file)
    else:
        buildings = CadastralFloorSource(config.cadastre, config.features).download(
            area_bbox(config.paths.area_file, config.rcn.bbox_crs)
        )
        settings.buildings_file.parent.mkdir(parents=True, exist_ok=True)
        buildings.to_parquet(settings.buildings_file, index=False)
    if buildings.crs != area.crs:
        buildings = buildings.to_crs(area.crs)
    buildings = buildings[buildings.geometry.intersects(district_geometry)].copy()
    buildings = buildings.drop_duplicates(subset=[id_column]).reset_index(drop=True)
    LOGGER.info("Using %d cadastral buildings overlapping the district", len(buildings))
    if settings.scope == "flats":
        flats = gpd.read_parquet(config.paths.flat_transactions)
        keys = set(
            _building_keys(
                flats[config.features.local_id_column], config.features.building_key_pattern
            )
        )
        buildings = buildings[buildings[id_column].isin(keys)].copy()

    flats_keys = set(
        _building_keys(
            gpd.read_parquet(config.paths.flat_transactions)[config.features.local_id_column],
            config.features.building_key_pattern,
        )
    )
    priority = buildings[id_column].isin(flats_keys)
    ordered = pd.concat([buildings[priority], buildings[~priority]]).reset_index(drop=True)
    store = EpochRasterStore(
        manifest,
        epoch_grouping=settings.epoch_grouping,
        crop_pixel_size_m=settings.crop_pixel_size_m,
    )

    existing_labels = pd.DataFrame({column: [] for column in settings.label_columns})
    if settings.labels_file.exists():
        try:
            existing_labels = pd.read_parquet(settings.labels_file).reindex(
                columns=list(settings.label_columns)
            )
        except Exception as error:
            LOGGER.warning("Could not read existing construction-year labels: %s", error)
    processed_ids = set()
    if not existing_labels.empty and id_column in ordered.columns:
        processed_ids = set(existing_labels["building_id"].dropna().astype(str))
    ordered_ids = ordered[id_column].astype(str)
    pending = ordered[~ordered_ids.isin(processed_ids)].reset_index(drop=True)
    if processed_ids:
        LOGGER.info(
            "Skipping %d already processed buildings; %d pending",
            int(ordered_ids.isin(processed_ids).sum()),
            len(pending),
        )

    if pending.empty:
        labels = existing_labels
    else:
        sam_count = settings.sam_max_buildings if settings.sam_enabled else 0
        if sam_count:
            LOGGER.info(
                "Segmenting roof masks per epoch for %d buildings with SAM",
                min(sam_count, len(pending)),
            )
            refined = PresenceLabeler(
                settings, store, SamMaskRefiner(settings), building_id_column=id_column
            ).label(pending.iloc[:sam_count])
            remaining = PresenceLabeler(settings, store, building_id_column=id_column).label(
                pending.iloc[sam_count:]
            )
            new_labels = pd.concat([refined, remaining], ignore_index=True)
        else:
            new_labels = PresenceLabeler(settings, store, building_id_column=id_column).label(pending)
        labels = pd.concat([existing_labels, new_labels], ignore_index=True)
        labels = labels.drop_duplicates(subset=["building_id", "acquired"], keep="last")
    settings.labels_file.parent.mkdir(parents=True, exist_ok=True)
    labels.to_parquet(settings.labels_file, index=False)

    years = ConstructionYearEstimator(settings).estimate(labels)
    settings.output_file.parent.mkdir(parents=True, exist_ok=True)
    years.to_parquet(settings.output_file, index=False)
    LOGGER.info("Wrote construction-year intervals for %d buildings", len(years))


if __name__ == "__main__":
    logging.basicConfig(level=logging.INFO)
    main()
