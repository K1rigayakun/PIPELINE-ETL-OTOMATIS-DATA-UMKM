"""OpenStreetMap Nominatim Geocoding REST API Client (1 req/sec rate limit)."""

from __future__ import annotations

import json
import logging
import os
import time
from pathlib import Path
from typing import Optional

import requests

logger = logging.getLogger(__name__)

NOMINATIM_URL = "https://nominatim.openstreetmap.org/search"
DEFAULT_NOMINATIM_CACHE = Path(__file__).resolve().parent.parent / "data" / "nominatim_geocache.json"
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
    "semarang": (-6.9667, 110.4167),
    "medan": (3.5952, 98.6722),
    "padang": (-0.9471, 100.4172),
    "yogyakarta": (-7.7956, 110.3695),
    "sleman": (-7.6881, 110.4152),
    "palembang": (-2.9909, 104.7566),
    "denpasar": (-8.6705, 115.2126),
    "makassar": (-5.1477, 119.4327),
    "manado": (1.4748, 124.8421),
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

    def __init__(
        self,
        live_geocode: bool | None = None,
        cache_path: Path = DEFAULT_NOMINATIM_CACHE,
    ) -> None:
        self.live_geocode = (
            live_geocode
            if live_geocode is not None
            else os.getenv("LIVE_GEOCODE_ENABLED", "false").lower() == "true"
        )
        self._last_call_ts = 0.0
        self._cache: dict[str, tuple[float, float]] = {}
        self._osm_cache: dict[str, dict] = {}
        if cache_path.exists():
            try:
                raw_cache = json.loads(cache_path.read_text(encoding="utf-8"))
                if isinstance(raw_cache, dict):
                    self._osm_cache = raw_cache
            except Exception as exc:
                logger.warning("Failed to load Nominatim cache (%s): %s", cache_path, exc)

    def _lookup_osm_cache(self, city: str, province: str) -> Optional[tuple[float, float]]:
        ck = city.strip().lower()
        candidates = [ck]
        bare = ck.replace("kab. ", "").replace("kabupaten ", "").replace("kota ", "").strip()
        if bare and bare != ck:
            candidates.extend([bare, f"kota {bare}", f"kab. {bare}"])
        if province:
            candidates.append(f"__prov__{province.strip().lower()}")
        for key in candidates:
            entry = self._osm_cache.get(key)
            if isinstance(entry, dict) and entry.get("lat") is not None and entry.get("lon") is not None:
                lat, lon = float(entry["lat"]), float(entry["lon"])
                if is_within_indonesia(lat, lon):
                    return lat, lon
        return None

    def geocode(self, address: str, city: str, province: str = "") -> Optional[tuple[float, float]]:
        cache_key = f"{address.strip().lower()}|{city.strip().lower()}"
        if cache_key in self._cache:
            return self._cache[cache_key]

        cached_osm = self._lookup_osm_cache(city, province)
        if cached_osm is not None and not self.live_geocode:
            self._cache[cache_key] = cached_osm
            return cached_osm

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
                logger.info("Nominatim API fallback to OSM cache (%s)", exc)

        if cached_osm is not None:
            self._cache[cache_key] = cached_osm
            return cached_osm

        city_coords = _CITY_CENTROID_CACHE.get(city.strip().lower())
        if city_coords:
            self._cache[cache_key] = city_coords
            return city_coords
        return None
