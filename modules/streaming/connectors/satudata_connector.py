"""Portal Satu Data Indonesia (CKAN REST API & CSV Flat-File Loader) Secondary Connector."""

from __future__ import annotations

import csv
import logging
import os
from pathlib import Path
from typing import Any

import requests

logger = logging.getLogger(__name__)

SATU_DATA_URL = "https://data.go.id/dataset/dataset/database-usaha-mikro-kecil-dan-menengah"
SATU_DATA_CKAN_API = "https://data.go.id/api/3/action/package_show"
DEFAULT_SATUDATA_CSV = Path(__file__).resolve().parent.parent / "data" / "satudata_umkm.csv"


def _parse_float(val: str | float | None) -> float | None:
    if val is None:
        return None
    s = str(val).strip()
    if not s:
        return None
    try:
        return float(s)
    except ValueError:
        return None


class SatuDataConnector:
    """Fetches secondary UMKM directory records via CKAN REST API and CSV flat-file loader."""

    def __init__(
        self,
        url: str = SATU_DATA_URL,
        csv_path: Path = DEFAULT_SATUDATA_CSV,
        live_api: bool | None = None,
    ) -> None:
        self.url = url
        self.csv_path = csv_path
        self.live_api = (
            live_api
            if live_api is not None
            else os.getenv("LIVE_SCRAPE_ENABLED", "false").lower() == "true"
        )
        self._cached_records: list[dict[str, Any]] | None = None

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

    def load_csv_records(self) -> list[dict[str, Any]]:
        if self._cached_records is not None:
            return [dict(item) for item in self._cached_records]
        if not self.csv_path.exists():
            return []
        rows: list[dict[str, Any]] = []
        with self.csv_path.open("r", encoding="utf-8", newline="") as fh:
            reader = csv.DictReader(fh)
            for row in reader:
                rows.append(
                    {
                        "source_id": (row.get("source_id") or "").strip(),
                        "nama_usaha": (row.get("nama_usaha") or "").strip(),
                        "pemilik": (row.get("pemilik") or "").strip(),
                        "sektor": (row.get("sektor") or "").strip(),
                        "alamat": (row.get("alamat") or "").strip(),
                        "kota": (row.get("kota") or "").strip(),
                        "provinsi": (row.get("provinsi") or "").strip(),
                        "kontak": (row.get("kontak") or "").strip(),
                        "email": (row.get("email") or "").strip(),
                        "website": (row.get("website") or "").strip(),
                        "source_dataset": (row.get("source_dataset") or SATU_DATA_URL).strip(),
                        "kurasi": (row.get("kurasi") or "Terdaftar Satu Data").strip(),
                        "lat": _parse_float(row.get("lat")),
                        "lng": _parse_float(row.get("lng")),
                    }
                )
        self._cached_records = rows
        return [dict(item) for item in rows]

    def fetch_records(self) -> list[dict[str, Any]]:
        if self.live_api:
            self.probe_ckan_metadata()
        return self.load_csv_records()

    def get_enrichment_reference_pool(self) -> list[dict[str, Any]]:
        """Return secondary records used for cross-source Fuzzy Entity Enrichment."""
        return self.load_csv_records()
