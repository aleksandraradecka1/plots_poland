"""Download OSM building footprints used as cadastral fallback geometry."""

from dataclasses import dataclass, field
import logging
from typing import cast

import geopandas as gpd
import requests

from apartment_prices.accessibility_utils import element_geometry
from apartment_prices.building_floors import HttpPoster, JsonResponse, RequestsHttpClient
from apartment_prices.config import OsmConfig
from apartment_prices.overpass_utils import OverpassPacer


LOGGER = logging.getLogger(__name__)


@dataclass
class OsmBuildingSource:
    """Download all OSM building polygons and their building tags."""

    config: OsmConfig
    http_client: HttpPoster = field(default_factory=RequestsHttpClient, repr=False)

    @property
    def _pacer(self) -> OverpassPacer:
        """Return the configured Overpass pacing and retry helper."""
        return OverpassPacer(
            self.config.request_pause_s,
            self.config.retry_backoff_s,
            self.config.retry_statuses,
        )

    def _query(self, bbox: tuple[float, float, float, float]) -> str:
        """Build an Overpass query for all buildings in the bbox."""
        lat_min, lon_min, lat_max, lon_max = bbox
        area = f"({lat_min},{lon_min},{lat_max},{lon_max})"
        return (
            f"[out:json][timeout:{self.config.request_timeout_s}];"
            f'(way["building"]{area};relation["building"]{area};);'
            "out body geom;"
        )

    def download(self, bbox: tuple[float, float, float, float]) -> gpd.GeoDataFrame:
        """Download building footprints keyed by OSM element identifier."""
        columns = ["ID_BUDYNKU", "RODZAJ", "geometry"]
        empty = gpd.GeoDataFrame(columns=columns, geometry="geometry", crs=self.config.source_crs)
        query = self._query(bbox).encode("utf-8")
        elements: list[object] | None = None
        for url in tuple(dict.fromkeys((self.config.overpass_url, *self.config.fallback_urls))):
            try:
                response = cast(
                    JsonResponse,
                    self.http_client.post(url, query, self.config.http_timeout_s),
                )
                payload = response.json()
                if not isinstance(payload, dict):
                    raise ValueError("Overpass response is not a JSON object")
                candidates = payload.get("elements") or []
                elements = candidates if isinstance(candidates, list) else []
                LOGGER.info(
                    "OSM buildings query succeeded via %s: %s elements", url, len(elements)
                )
                break
            except (requests.RequestException, ValueError) as exc:
                LOGGER.warning("Overpass endpoint %s failed: %s", url, exc)
                self._pacer.backoff(exc)
        if elements is None:
            return empty

        records: list[dict[str, object]] = []
        for element in elements:
            if not isinstance(element, dict) or element.get("id") is None:
                continue
            geometry = element_geometry(element, "area")
            if geometry is None:
                continue
            tags = element.get("tags") or {}
            if not isinstance(tags, dict):
                tags = {}
            records.append(
                {
                    "ID_BUDYNKU": f"osm:{element.get('type')}:{element.get('id')}",
                    "RODZAJ": tags.get("building"),
                    "geometry": geometry,
                }
            )
        if not records:
            return empty
        LOGGER.info("Downloaded %s OSM building footprints", len(records))
        return gpd.GeoDataFrame(
            records, columns=columns, geometry="geometry", crs=self.config.source_crs
        )
