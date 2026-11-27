"""Test Overpass timeout and endpoint behaviour for street and roof downloads."""

from dataclasses import replace
from pathlib import Path

import pytest

from apartment_prices.config import load_config
from apartment_prices.roof_features import OsmRoofSource
from apartment_prices.street_features import OsmStreetSource


@pytest.fixture
def config() -> object:
    """Load the repository feature configuration without request pauses."""
    loaded = load_config(Path("config/flat_features_config.yaml"))
    return replace(loaded, street=replace(loaded.street, request_pause_s=0.0))


def test_street_source_uses_query_and_http_timeouts(config: object) -> None:
    """Send the Overpass timeout in the query and use the client timeout for HTTP."""
    captured: dict = {}

    class FakeHttp:
        """Capture the query body and client timeout."""

        def post(self, url: str, data: bytes, timeout: int) -> object:
            captured.update(data=data, timeout=timeout)
            return type("Response", (), {"json": lambda self: {"elements": []}})()

    OsmStreetSource(config.street, http_client=FakeHttp()).download(
        (52.0, 21.0, 52.001, 21.001)
    )

    assert f"[timeout:{config.street.request_timeout_s}]".encode() in captured["data"]
    assert captured["timeout"] == config.street.http_timeout_s


def test_roof_source_uses_query_and_http_timeouts(config: object) -> None:
    """Send the Overpass timeout in the query and use the client timeout for HTTP."""
    captured: dict = {}

    class FakeHttp:
        """Capture the query body and client timeout."""

        def post(self, url: str, data: bytes, timeout: int) -> object:
            captured.update(data=data, timeout=timeout)
            return type("Response", (), {"json": lambda self: {"elements": []}})()

    OsmRoofSource(config, http_client=FakeHttp()).download((52.0, 21.0, 52.001, 21.001))

    assert f"[timeout:{config.osm.request_timeout_s}]".encode() in captured["data"]
    assert captured["timeout"] == config.osm.http_timeout_s
