"""OpenStreetMap Nominatim Geocoding REST API Client (1 req/sec rate limit)."""

from __future__ import annotations

import logging
import os
import time
from typing import Optional

import requests

logger = logging.getLogger(__name__)

NOMINATIM_URL = "https://nominatim.openstreetmap.org/search"
INDONESIA_LAT_BOUNDS = (-11.5, 6.5)
INDONESIA_LON_BOUNDS = (94.5, 141.5)

_CITY_CENTROID_CACHE: dict[str, tuple[float, float]] = {
    "malang": (-7.9666, 112.6326),
    "klaten": (-7.7056, 110.7138),
    "lombok barat": (-8.6458, 116.1228),
    "cirebon": (-6.7320, 108.5523),
    "bandung": (-6.9175, 107.6191),
    "surakarta": (-7.5696, 110.8012),
    "surabaya": (-7.2575, 112.7521),
    "medan": (3.5952, 98.6722),
    "yogyakarta": (-7.7956, 110.3695),
    "palembang": (-2.9909, 104.7566),
    "gorontalo": (0.5435, 123.0568),
    "toraja utara": (-2.9712, 119.9001),
    "lebak": (-6.5824, 106.1977),
}


def is_within_indonesia(lat: float, lon: float) -> bool:
    return (
        INDONESIA_LAT_BOUNDS[0] <= lat <= INDONESIA_LAT_BOUNDS[1]
        and INDONESIA_LON_BOUNDS[0] <= lon <= INDONESIA_LON_BOUNDS[1]
    )


class NominatimClient:
    """Rate-limited (1 req/sec) spatial enrichment client for Indonesian UMKM addresses."""

    def __init__(self, live_geocode: bool | None = None) -> None:
        self.live_geocode = (
            live_geocode
            if live_geocode is not None
            else os.getenv("LIVE_GEOCODE_ENABLED", "false").lower() == "true"
        )
        self._last_call_ts = 0.0
        self._cache: dict[str, tuple[float, float]] = {}

    def geocode(self, address: str, city: str, province: str = "") -> Optional[tuple[float, float]]:
        cache_key = f"{address.strip().lower()}|{city.strip().lower()}"
        if cache_key in self._cache:
            return self._cache[cache_key]

        if self.live_geocode:
            elapsed = time.monotonic() - self._last_call_ts
            if elapsed < 1.0:
                time.sleep(1.0 - elapsed)
            query = ", ".join(p for p in (address, city, province, "Indonesia") if p)
            try:
                self._last_call_ts = time.monotonic()
                resp = requests.get(
                    NOMINATIM_URL,
                    params={"q": query, "format": "json", "limit": 1, "countrycodes": "id"},
                    headers={"User-Agent": "UMKM-DataPulse-ETL/1.0"},
                    timeout=5.0,
                )
                if resp.ok and resp.json():
                    item = resp.json()[0]
                    lat, lon = float(item["lat"]), float(item["lon"])
                    if is_within_indonesia(lat, lon):
                        self._cache[cache_key] = (lat, lon)
                        return lat, lon
            except Exception as exc:
                logger.info("Nominatim API fallback to city cache (%s)", exc)

        city_coords = _CITY_CENTROID_CACHE.get(city.strip().lower())
        if city_coords:
            self._cache[cache_key] = city_coords
            return city_coords
        return None
