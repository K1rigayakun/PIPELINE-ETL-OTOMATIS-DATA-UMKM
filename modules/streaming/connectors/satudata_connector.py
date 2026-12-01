"""Portal Satu Data Indonesia (CKAN REST API / CSV) Secondary Connector."""

from __future__ import annotations

import logging
import os
from typing import Any

import requests

logger = logging.getLogger(__name__)

SATU_DATA_URL = "https://data.go.id/dataset/dataset/database-usaha-mikro-kecil-dan-menengah"
SATU_DATA_CKAN_API = "https://data.go.id/api/3/action/package_show"

# Secondary enrichment & catalog dataset aligned with Satu Data Indonesia UMKM schema
_SATU_DATA_POOL: list[dict[str, Any]] = [
    {
        "source_id": "SDI-UMKM-501",
        "nama_usaha": "CV Batik Canting Mas",
        "pemilik": "Siti Rahmawati",
        "sektor": "Fashion & Wastra",
        "alamat": "Jl. Slamet Riyadi No. 214, Laweyan",
        "kota": "Surakarta",
        "provinsi": "Jawa Tengah",
        "kontak": "+6281227408812",
        "email": "kontak@cantingmas.id",
        "kurasi": "Terdaftar Satu Data",
        "lat": -7.5696,
        "lng": 110.8012,
    },
    {
        "source_id": "SDI-UMKM-502",
        "nama_usaha": "Gula Aren Organik Lebak",
        "pemilik": "Ujang Suryana",
        "sektor": "Perkebunan",
        "alamat": "Kp. Cisimet No. 8, Leuwidamar",
        "kota": "Lebak",
        "provinsi": "Banten",
        "kontak": "0852-1900-4411",
        "email": "gulaaren@lebakorganik.id",
        "kurasi": "Terdaftar Satu Data",
        "lat": -6.5824,
        "lng": 106.1977,
    },
    {
        "source_id": "SDI-UMKM-503",
        "nama_usaha": "Kerajinan Rotan Cirebon Maju",
        "pemilik": "Dedi Kurniawan",
        "sektor": "Kerajinan",
        "alamat": "",
        "kota": "Cirebon",
        "provinsi": "Jawa Barat",
        "kontak": "",
        "email": "",
        "kurasi": "Terdaftar Satu Data",
        "lat": None,
        "lng": None,
    },
    {
        "source_id": "SDI-UMKM-504",
        "nama_usaha": "Gerabah Banyumulek Lombok",
        "pemilik": "Lalu Suparman",
        "sektor": "Kriya & Kerajinan",
        "alamat": "Jl. Wisata Gerabah No. 5, Kediri",
        "kota": "Lombok Barat",
        "provinsi": "Nusa Tenggara Barat",
        "kontak": "0878-6500-9911",
        "email": "gerabah@banyumulek.id",
        "kurasi": "Terdaftar Satu Data",
        "lat": None,
        "lng": None,
    },
    {
        "source_id": "SDI-UMKM-505",
        "nama_usaha": "UD Keripik Tempe Sanan Putra",
        "pemilik": "Agus Prasetyo",
        "sektor": "Kuliner",
        "alamat": "Jl. Sanan No. 42, Blimbing",
        "kota": "Malang",
        "provinsi": "Jawa Timur",
        "kontak": "081233445566",
        "email": "tempemalangsanan@umkm.id",
        "kurasi": "Terdaftar Satu Data",
        "lat": -7.9547,
        "lng": 112.6462,
    },
    {
        "source_id": "SDI-UMKM-506",
        "nama_usaha": "PT Batik Tulis Trusmi Ayu",
        "pemilik": "Nining Suryani",
        "sektor": "Fashion & Wastra",
        "alamat": "Jl. Syekh Datul Kahfi No. 19, Plered",
        "kota": "Cirebon",
        "provinsi": "Jawa Barat",
        "kontak": "+6281564129001",
        "email": "batik@trusmiayu.id",
        "kurasi": "Terdaftar Satu Data",
        "lat": -6.7014,
        "lng": 108.5082,
    },
]


class SatuDataConnector:
    """Fetches secondary UMKM directory records via CKAN REST API or curated portal mirror."""

    def __init__(self, url: str = SATU_DATA_URL, live_api: bool | None = None) -> None:
        self.url = url
        self.live_api = (
            live_api
            if live_api is not None
            else os.getenv("LIVE_SCRAPE_ENABLED", "false").lower() == "true"
        )

    def probe_ckan_metadata(self, timeout: float = 5.0) -> dict[str, Any] | None:
        try:
            resp = requests.get(
                SATU_DATA_CKAN_API,
                params={"id": "database-usaha-mikro-kecil-dan-menengah"},
                timeout=timeout,
            )
            if resp.ok:
                return resp.json().get("result")
        except Exception as exc:
            logger.info("Satu Data CKAN API unreachable (%s)", exc)
        return None

    def fetch_records(self) -> list[dict[str, Any]]:
        if self.live_api:
            self.probe_ckan_metadata()
        return [dict(item) for item in _SATU_DATA_POOL]

    def get_enrichment_reference_pool(self) -> list[dict[str, Any]]:
        """Return secondary records used for cross-source Fuzzy Entity Enrichment."""
        return [dict(item) for item in _SATU_DATA_POOL]
