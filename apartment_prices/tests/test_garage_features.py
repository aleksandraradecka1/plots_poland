from dataclasses import replace
from pathlib import Path

import geopandas as gpd
import pandas as pd
import pytest

from apartment_prices.config import load_config
from apartment_prices.garage_features import GarageFeatureExtractor, RcnTransactionSource


class FakeTransactionSource:
    """Return a fixed set of raw RCN transactions."""

    def __init__(self, transactions: gpd.GeoDataFrame) -> None:
        self.transactions = transactions
        self.calls = 0

    def download(self) -> gpd.GeoDataFrame:
        """Count the download and return the fixed transactions."""
        self.calls += 1
        return self.transactions.copy()


def test_download_garages_filters_by_function() -> None:
    config = load_config(Path("config/flat_features_config.yaml"))
    transactions = gpd.GeoDataFrame(
        {
            "lok_funkcja": ["mieszkalna", "garaz", "garaz", None],
            "lok_id_lokalu": ["a", "b", "c", "d"],
        }
    )
    source = FakeTransactionSource(transactions)

    garages = GarageFeatureExtractor(config, source).download_garages()

    assert source.calls == 1
    assert garages["lok_id_lokalu"].tolist() == ["b", "c"]


def test_flags_garages_by_building_and_transaction_window() -> None:
    config = load_config(Path("config/flat_features_config.yaml"))
    garages = gpd.GeoDataFrame(
        {
            "lok_funkcja": ["garaz", "garaz", "garaz"],
            "lok_id_lokalu": [
                "146513_8.1079.10_BUD.186_LOK",
                "146513_8.1010.50_BUD.7_LOK",
                "146513_8.1106.3_BUD.16_LOK",
            ],
            "dok_data": ["2024-01-01", "2024-01-01", "2024-01-01"],
            "tran_cena_brutto": [40000.0, None, 45000.0],
        }
    )
    extractor = GarageFeatureExtractor(config, FakeTransactionSource(garages))

    flats = gpd.GeoDataFrame(
        {
            "lok_id_lokalu": [
                "146513_8.1079.10_BUD.186_LOK",
                "146513_8.1079.10_BUD.999_LOK",
                "146513_8.1010.50_BUD.9_LOK",
                "146513_8.1106.3_BUD.16_LOK",
                None,
            ],
            "dok_data": ["2024-02-01", "2024-02-01", "2026-02-01", "2024-02-01", "2024-02-01"],
        }
    )

    flags = extractor.flag_flats(flats, garages)

    assert flags.tolist() == [True, True, False, True, False]


def test_builds_garage_flags_from_injected_source() -> None:
    config = load_config(Path("config/flat_features_config.yaml"))
    garages = gpd.GeoDataFrame(
        {
            "lok_funkcja": ["garaz", "mieszkalna"],
            "lok_id_lokalu": ["146513_8.1079.10_BUD.186_LOK", "x"],
            "dok_data": ["2024-01-01", "2024-01-01"],
        }
    )
    extractor = GarageFeatureExtractor(config, FakeTransactionSource(garages))
    flats = pd.DataFrame(
        {
            "lok_id_lokalu": ["146513_8.1079.10_BUD.1_LOK"],
            "dok_data": ["2024-02-01"],
        }
    )

    flags = extractor.build(flats)

    assert flags.tolist() == [True]


def test_rcn_source_passes_bbox_in_lat_lon_order(tmp_path: Path) -> None:
    config = load_config(Path("config/flat_features_config.yaml"))
    area_file = tmp_path / "area.geojson"
    gpd.GeoDataFrame(
        geometry=gpd.points_from_xy([21.0, 21.2], [52.0, 52.1]), crs="EPSG:4326"
    ).to_file(area_file)

    class FakeWfs:
        """Capture WFS request arguments."""

        def __init__(self) -> None:
            self.kwargs: dict = {}

        def getfeature(self, **kwargs: object) -> object:
            """Record and return a minimal GeoJSON response."""
            self.kwargs = kwargs
            payload = (
                b'{"type":"FeatureCollection","name":"lokale","crs":'
                b'{"type":"name","properties":{"name":"urn:ogc:def:crs:EPSG::2180"}},'
                b'"features":[{"type":"Feature","geometry":{"type":"Point","coordinates":'
                b'[630000,480000]},"properties":{"LOK_FUNKCJA":"garaz"}}]}'
            )
            return type("Response", (), {"read": lambda self: payload})()

    wfs = FakeWfs()
    source = RcnTransactionSource(
        config.rcn,
        area_file,
        config.cadastre.target_crs,
        wfs_factory=lambda url, version: wfs,
    )

    downloads = source.download()

    assert "lok_funkcja" in downloads.columns
    assert downloads["lok_funkcja"].tolist() == ["garaz"]
    assert wfs.kwargs["bbox"] == pytest.approx((52.0, 21.0, 52.1, 21.2, "EPSG:4326"))
    assert wfs.kwargs["typename"] == config.rcn.layer


def test_rcn_source_retries_transient_wfs_failure(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    """Retry a transient WFS disconnect before returning transactions."""
    config = load_config(Path("config/flat_features_config.yaml"))
    area_file = tmp_path / "area.geojson"
    gpd.GeoDataFrame(
        geometry=gpd.points_from_xy([21.0, 21.2], [52.0, 52.1]), crs="EPSG:4326"
    ).to_file(area_file)
    payload = (
        b'{"type":"FeatureCollection","features":[{"type":"Feature",'
        b'"geometry":{"type":"Point","coordinates":[630000,480000]},'
        b'"properties":{"LOK_FUNKCJA":"garaz"}}]}'
    )
    calls = 0

    class FakeWfs:
        """Fail once and then return a minimal response."""

        def getfeature(self, **kwargs: object) -> object:
            """Raise on the first attempt and succeed afterwards."""
            nonlocal calls
            calls += 1
            if calls == 1:
                raise ConnectionError("remote end closed connection")
            return type("Response", (), {"read": lambda self: payload})()

    monkeypatch.setattr("apartment_prices.garage_features.time.sleep", lambda _: None)
    rcn = replace(config.rcn, request_retries=3, retry_backoff_s=0.0)
    source = RcnTransactionSource(
        rcn, area_file, config.cadastre.target_crs, wfs_factory=lambda url, version: FakeWfs()
    )

    downloads = source.download()

    assert calls == 2
    assert downloads["lok_funkcja"].tolist() == ["garaz"]


def test_rcn_source_returns_empty_after_all_retries_fail(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    """Return an empty frame instead of crashing when WFS stays unavailable."""
    config = load_config(Path("config/flat_features_config.yaml"))
    area_file = tmp_path / "area.geojson"
    gpd.GeoDataFrame(
        geometry=gpd.points_from_xy([21.0, 21.2], [52.0, 52.1]), crs="EPSG:4326"
    ).to_file(area_file)
    monkeypatch.setattr("apartment_prices.garage_features.time.sleep", lambda _: None)
    rcn = replace(config.rcn, request_retries=2, retry_backoff_s=0.0)
    source = RcnTransactionSource(
        rcn,
        area_file,
        config.cadastre.target_crs,
        wfs_factory=lambda url, version: type(
            "BrokenWfs", (), {"getfeature": lambda self, **kwargs: (_ for _ in ()).throw(ConnectionError("offline"))}
        )(),
    )

    assert source.download().empty
