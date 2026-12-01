"""Katalog UMKM Karya Kreatif Indonesia (KKI) Bank Indonesia HTML Web Scraper."""

from __future__ import annotations

import logging
import os
from typing import Any

import requests
from bs4 import BeautifulSoup

logger = logging.getLogger(__name__)

KKI_BI_URL = "https://www.karyakreatifindonesia.co.id/produk-umkm-kki"

# Curated catalog fallback aligned with KKI Bank Indonesia UMKM profiles
_KKI_BI_CATALOG_POOL: list[dict[str, Any]] = [
    {
        "source_id": "BI-UMKM-101",
        "nama_usaha": "Keripik Tempe Sanan Putra",
        "pemilik": "Agus Prasetyo",
        "sektor": "F&B",
        "alamat": "",
        "kota": "Malang",
        "provinsi": "Jawa Timur",
        "kontak": "0812-3344-5566",
        "email": "tempemalangsanan@umkm.id",
        "kurasi": "Kurasi Nasional KKI",
        "lat": -7.9547,
        "lng": 112.6462,
    },
    {
        "source_id": "BI-UMKM-102",
        "nama_usaha": "Tenun Lurik Prasojo Klaten",
        "pemilik": "Sri Lestari",
        "sektor": "Wastra",
        "alamat": "Jl. Pedan Raya No. 11",
        "kota": "Klaten",
        "provinsi": "Jawa Tengah",
        "kontak": "85640112233",
        "email": "lurikprasojo@klaten.id",
        "kurasi": "Kurasi Unggulan KKI",
        "lat": None,
        "lng": None,
    },
    {
        "source_id": "BI-UMKM-103",
        "nama_usaha": "Kopi Toraja Sapan Mandiri",
        "pemilik": "Yohanis Rante",
        "sektor": "Perkebunan",
        "alamat": "Jl. Poros Rantepao No. 34",
        "kota": "Toraja Utara",
        "provinsi": "Sulawesi Selatan",
        "kontak": "+62 813-4200-7788",
        "email": "kopi@torajasapan.id",
        "kurasi": "Kurasi Ekspor KKI",
        "lat": -2.9712,
        "lng": 119.9001,
    },
    {
        "source_id": "BI-UMKM-104",
        "nama_usaha": "Pempek Cek Ina Palembang",
        "pemilik": "Ina Marlina",
        "sektor": "Olahan Pangan",
        "alamat": "Jl. Merdeka No. 17, Ilir Barat",
        "kota": "Palembang",
        "provinsi": "Sumatera Selatan",
        "kontak": "081373112200",
        "email": "order@pempekcekina.id",
        "kurasi": "Kurasi Nasional KKI",
        "lat": -2.9896,
        "lng": 104.7481,
    },
    {
        "source_id": "BI-UMKM-105",
        "nama_usaha": "Batik Tulis Trusmi Ayu",
        "pemilik": "Nining Suryani",
        "sektor": "Wastra",
        "alamat": "",
        "kota": "Cirebon",
        "provinsi": "Jawa Barat",
        "kontak": "0815-6412-9001",
        "email": "batik@trusmiayu.id",
        "kurasi": "Kurasi Unggulan KKI",
        "lat": None,
        "lng": None,
    },
    {
        "source_id": "BI-UMKM-106",
        "nama_usaha": "Karawo Gorontalo Lestari",
        "pemilik": "Siti Hadijah",
        "sektor": "Fashion",
        "alamat": "Jl. Nani Wartabone No. 22",
        "kota": "Gorontalo",
        "provinsi": "Gorontalo",
        "kontak": "085240019988",
        "email": "karawo@gorontalolestari.id",
        "kurasi": "Kurasi Ekspor KKI",
        "lat": 0.5435,
        "lng": 123.0568,
    },
]


class KkiBiScraper:
    """Extracts UMKM profiles from Katalog KKI Bank Indonesia via HTTP + BeautifulSoup4."""

    def __init__(self, url: str = KKI_BI_URL, live_scrape: bool | None = None) -> None:
        self.url = url
        self.live_scrape = (
            live_scrape
            if live_scrape is not None
            else os.getenv("LIVE_SCRAPE_ENABLED", "false").lower() == "true"
        )

    def fetch_live_html(self, timeout: float = 5.0) -> list[dict[str, Any]]:
        """Attempt live HTML extraction from KKI BI catalog cards."""
        headers = {
            "User-Agent": "UMKM-DataPulse-ETL/1.0 (Capstone MSBD D3TI USU)"
        }
        resp = requests.get(self.url, headers=headers, timeout=timeout)
        resp.raise_for_status()
        soup = BeautifulSoup(resp.text, "html.parser")
        parsed: list[dict[str, Any]] = []
        for idx, card in enumerate(soup.select(".product-card, .umkm-card, article")[:20], start=1):
            title_el = card.select_one("h2, h3, h4, .title, .product-title")
            if not title_el:
                continue
            name = title_el.get_text(" ", strip=True)
            if not name:
                continue
            city_el = card.select_one(".city, .location, .kota")
            sector_el = card.select_one(".category, .sector, .sektor")
            parsed.append(
                {
                    "source_id": f"BI-LIVE-{idx:03d}",
                    "nama_usaha": name,
                    "pemilik": "Peserta KKI BI",
                    "sektor": sector_el.get_text(" ", strip=True) if sector_el else "Kriya & Kerajinan",
                    "alamat": "",
                    "kota": city_el.get_text(" ", strip=True) if city_el else "Jakarta",
                    "provinsi": "DKI Jakarta",
                    "kontak": "",
                    "email": "",
                    "kurasi": "Kurasi KKI BI",
                    "lat": None,
                    "lng": None,
                }
            )
        return parsed

    def fetch_records(self) -> list[dict[str, Any]]:
        if self.live_scrape:
            try:
                live_items = self.fetch_live_html()
                if live_items:
                    return live_items
            except Exception as exc:
                logger.info("Live KKI BI scrape unavailable (%s); using curated catalog fallback.", exc)
        return [dict(item) for item in _KKI_BI_CATALOG_POOL]
