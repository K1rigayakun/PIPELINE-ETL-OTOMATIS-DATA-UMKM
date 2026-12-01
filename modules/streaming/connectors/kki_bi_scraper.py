"""Katalog UMKM Karya Kreatif Indonesia (KKI) Bank Indonesia HTML Web Scraper."""

from __future__ import annotations

import json
import logging
import os
import re
from pathlib import Path
from typing import Any

import requests
from bs4 import BeautifulSoup

logger = logging.getLogger(__name__)

KKI_BI_URL = "https://www.karyakreatifindonesia.co.id/umkm-unggulan"
DEFAULT_KKI_JSON = Path(__file__).resolve().parent.parent / "data" / "kki_bi_catalog.json"

_CITY_RE = re.compile(
    r"\b(?:Kabupaten|Kab\.?|Kota)\s+([A-Za-z][A-Za-z\s]{2,28}?)(?=\s*(?:,|\.|;|-|\(|\d|Prov|Indonesia|$))",
    re.IGNORECASE,
)


def _extract_city(alamat: str, provinsi: str) -> str:
    if alamat:
        m = _CITY_RE.search(alamat)
        if m:
            prefix = m.group(0).split()[0].lower()
            name = m.group(1).strip(" .,-")
            if len(name) >= 3:
                return ("Kab. " if prefix.startswith("kab") else "Kota ") + name.title()
    return f"Kota {provinsi}" if provinsi else "Jakarta"


class KkiBiScraper:
    """Extracts UMKM profiles from Katalog KKI Bank Indonesia via HTML + BeautifulSoup4 or real snapshot."""

    def __init__(
        self,
        url: str = KKI_BI_URL,
        catalog_path: Path = DEFAULT_KKI_JSON,
        live_scrape: bool | None = None,
    ) -> None:
        self.url = url
        self.catalog_path = catalog_path
        self.live_scrape = (
            live_scrape
            if live_scrape is not None
            else os.getenv("LIVE_SCRAPE_ENABLED", "false").lower() == "true"
        )

    def _parse_detail_page(
        self, idx: int, card_url: str, card_name: str, prov: str, sektor: str, timeout: float = 10.0
    ) -> dict[str, Any]:
        headers = {"User-Agent": "UMKM-DataPulse-ETL/1.0 (Capstone MSBD D3TI USU)"}
        slug = card_url.rstrip("/").rsplit("/", 1)[-1]
        pemilik = ""
        kontak = ""
        email = ""
        alamat = ""
        nama = card_name
        try:
            r = requests.get(card_url, headers=headers, timeout=timeout)
            r.raise_for_status()
            sd = BeautifulSoup(r.text, "html.parser")
            h1 = sd.select_one("h1")
            if h1 and h1.get_text(strip=True):
                nama = h1.get_text(" ", strip=True)
            hp = ""
            tlp = ""
            wa = ""
            for li in sd.select("ul.sosmed li"):
                img = li.find("img")
                a = li.find("a")
                src = (img.get("src", "") if img else "").lower()
                href = (a.get("href", "") if a else "").strip()
                txt = li.get_text(" ", strip=True)
                if "logo-user" in src:
                    pemilik = txt
                elif "logo-hp" in src:
                    hp = href.replace("tel:", "").strip() if href.startswith("tel:") else txt
                elif "logo-tlp" in src:
                    tlp = href.replace("tel:", "").strip() if href.startswith("tel:") else txt
                elif "logo-wa" in src and "wa.me/" in href:
                    wa = href.split("wa.me/")[-1].split("?")[0].strip("/")
                elif "logo-mail" in src:
                    email = href.replace("mailto:", "").strip() if href.startswith("mailto:") else txt
                elif "logo-loc" in src:
                    alamat = txt
            kontak = hp or tlp or wa
        except Exception as exc:
            logger.debug("KKI detail fetch fallback (%s): %s", card_url, exc)

        return {
            "source_id": f"BI-LIVE-{idx:04d}-{slug[:20]}",
            "detail_url": card_url,
            "nama_usaha": nama,
            "pemilik": pemilik,
            "sektor": sektor or "Jasa & Lainnya",
            "alamat": alamat,
            "kota": _extract_city(alamat, prov),
            "provinsi": prov or "Indonesia",
            "kontak": kontak,
            "email": email,
            "kurasi": "Kurasi KKI BI",
            "lat": None,
            "lng": None,
        }

    def fetch_live_html(self, max_pages: int = 2, timeout: float = 10.0) -> list[dict[str, Any]]:
        """Extract real UMKM directory profiles from karyakreatifindonesia.co.id (.listing-umkm .col)."""
        headers = {"User-Agent": "UMKM-DataPulse-ETL/1.0 (Capstone MSBD D3TI USU)"}
        parsed: list[dict[str, Any]] = []
        seen_urls: set[str] = set()
        idx = 0
        for page in range(1, max_pages + 1):
            resp = requests.get(f"{self.url}?page={page}", headers=headers, timeout=timeout)
            resp.raise_for_status()
            soup = BeautifulSoup(resp.text, "html.parser")
            cards = soup.select(".listing-umkm .col")
            if not cards:
                break
            for card in cards:
                a = card.find("a", href=True)
                if not a:
                    continue
                detail_url = a["href"].strip()
                if detail_url in seen_urls:
                    continue
                seen_urls.add(detail_url)
                h4 = card.select_one("figcaption h4")
                loc = card.select_one("figcaption .location")
                cat = card.select_one("figcaption .category")
                idx += 1
                parsed.append(
                    self._parse_detail_page(
                        idx=idx,
                        card_url=detail_url,
                        card_name=h4.get_text(" ", strip=True) if h4 else "",
                        prov=loc.get_text(" ", strip=True) if loc else "",
                        sektor=cat.get_text(" ", strip=True) if cat else "",
                        timeout=timeout,
                    )
                )
        return parsed

    def load_catalog_file(self) -> list[dict[str, Any]]:
        if self.catalog_path.exists():
            data = json.loads(self.catalog_path.read_text(encoding="utf-8"))
            if isinstance(data, list):
                return [dict(item) for item in data]
        return []

    def fetch_records(self) -> list[dict[str, Any]]:
        # Always include verified scraped KKI BI snapshot (1,159 entities); merge any new live items when enabled
        snapshot = self.load_catalog_file()
        if self.live_scrape:
            try:
                live_items = self.fetch_live_html(max_pages=2)
                existing_urls = {str(r.get("detail_url", "")) for r in snapshot}
                extras = [r for r in live_items if r.get("detail_url") not in existing_urls]
                if extras or not snapshot:
                    return extras + snapshot
            except Exception as exc:
                logger.info("Live KKI BI scrape unavailable (%s); using local catalog snapshot.", exc)
        return snapshot
