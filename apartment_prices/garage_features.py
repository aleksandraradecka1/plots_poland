"""Download RCN garage transactions and flag flats with a nearby garage sale."""

from dataclasses import dataclass, field
import io
from pathlib import Path
from typing import Callable, Protocol, cast

import geopandas as gpd
import pandas as pd
from owslib.wfs import WebFeatureService

from apartment_prices.building_utils import extract_building_key
from apartment_prices.config import FlatFeatureConfig, RcnConfig
from apartment_prices.geo_utils import area_bbox


class TransactionSource(Protocol):
    """Define the download seam used to inject fake RCN transactions."""

    def download(self) -> gpd.GeoDataFrame:
        """Return raw RCN transactions for the analysis area."""
        ...


class WfsClient(Protocol):
    """Define the WFS seam used to inject a fake Geoportal connection."""

    def getfeature(self, **kwargs: object) -> object:
        """Return a response with features matching the request."""
        ...


class WfsResponse(Protocol):
    """Define the response seam used to inject fake WFS payloads."""

    def read(self) -> bytes:
        """Return the response body as bytes."""
        ...


def _connect_wfs(url: str, version: str) -> WfsClient:
    """Open a WFS connection to the configured Geoportal endpoint."""
    return WebFeatureService(url=url, version=version)


@dataclass
class RcnTransactionSource:
    """Download raw RCN transactions from WFS for the configured area."""

    config: RcnConfig
    area_file: Path
    target_crs: str
    wfs_factory: Callable[[str, str], WfsClient] = field(default=_connect_wfs, repr=False)

    def download(self) -> gpd.GeoDataFrame:
        """Download and normalise raw transactions clipped to the analysis area."""
        wfs = self.wfs_factory(self.config.wfs_url, self.config.wfs_version)
        response = cast(
            WfsResponse,
            wfs.getfeature(
                typename=self.config.layer,
                srsname=self.target_crs,
                bbox=(*area_bbox(self.area_file, self.config.bbox_crs), self.config.bbox_crs),
            ),
        )
        transactions = gpd.read_file(io.BytesIO(response.read()))
        transactions.columns = [column.lower() for column in transactions.columns]
        return transactions


@dataclass
class GarageFeatureExtractor:
    """Flag flats with a garage transaction in the same building and time window."""

    config: FlatFeatureConfig
    source: TransactionSource

    def download_garages(self) -> gpd.GeoDataFrame:
        """Download transactions again and keep only garage units."""
        transactions = self.source.download()
        function_column = "lok_funkcja"
        if function_column not in transactions.columns:
            return transactions.iloc[0:0]
        return transactions[
            transactions[function_column].eq(self.config.rcn.garage_function)
        ].copy()

    def flag_flats(self, flats: pd.DataFrame, garages: gpd.GeoDataFrame) -> pd.Series:
        """Mark flats whose building had a garage sale within the configured window."""
        flags = pd.Series(False, index=flats.index, dtype=bool)
        if garages.empty:
            return flags

        features = self.config.features
        id_column = features.local_id_column
        date_column = features.transaction_date_column
        if id_column not in flats.columns or date_column not in flats.columns:
            return flags
        if id_column not in garages.columns or date_column not in garages.columns:
            return flags

        flat_keys = flats[id_column].map(
            lambda value: extract_building_key(value, features.building_key_pattern)
        )
        garage_keys = garages[id_column].map(
            lambda value: extract_building_key(value, features.building_key_pattern)
        )
        flat_dates = pd.to_datetime(flats[date_column], errors="coerce", utc=True)
        garage_dates = pd.to_datetime(garages[date_column], errors="coerce", utc=True)

        flat_side = pd.DataFrame(
            {"position": range(len(flats)), "building": flat_keys, "date": flat_dates}
        ).dropna()
        garage_side = pd.DataFrame(
            {"building": garage_keys, "date": garage_dates}
        ).dropna()
        if garage_side.empty or flat_side.empty:
            return flags

        pairs = flat_side.merge(garage_side, on="building", suffixes=("_flat", "_garage"))
        day_gaps = (pairs["date_flat"] - pairs["date_garage"]).abs().dt.days
        matched = pairs.loc[
            day_gaps <= self.config.rcn.garage_match_days, "position"
        ].astype(int)
        flags.iloc[matched.to_numpy()] = True
        return flags

    def build(self, flats: pd.DataFrame) -> pd.Series:
        """Download garages and return the per-flat garage flags."""
        return self.flag_flats(flats, self.download_garages())
