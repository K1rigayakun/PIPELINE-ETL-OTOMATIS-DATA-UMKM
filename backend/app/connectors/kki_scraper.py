from __future__ import annotations

import argparse
import json
import logging
import os
import re
import tempfile
import time
from datetime import datetime, timezone
from pathlib import Path
from typing import Any
from urllib.parse import parse_qs, unquote, urljoin, urlparse

import requests
from bs4 import BeautifulSoup
from requests.adapters import HTTPAdapter
from urllib3.util.retry import Retry

logger = logging.getLogger(__name__)

BASE_URL = "https://www.karyakreatifindonesia.co.id"
CATALOG_URL = f"{BASE_URL}/produk-umkm-kki"
SOURCE_NAME = "Bank Indonesia - Karya Kreatif Indonesia"
SOURCE_TYPE = "web_scraper"

MAX_ALLOWED_PAGES = 20
MAX_ALLOWED_BUSINESSES = 100

DEFAULT_HEADERS = {
    "User-Agent": (
        "Mozilla/5.0 (Windows NT 10.0; Win64; x64) "
        "AppleWebKit/537.36 (KHTML, like Gecko) "
        "Chrome/131.0.0.0 Safari/537.36"
    )
}

_EMAIL_PATTERN = re.compile(r"^[^@\s]+@[^@\s]+\.[^@\s]+$")


class KKIScraper:
    """
    Scraper Katalog UMKM Karya Kreatif Indonesia (KKI).

    Fitur:
    - Mengambil halaman katalog dengan batas aman & rate limiting per request
    - Mengidentifikasi profil UMKM unik dan mengambil detail profil + produk
    - Memisahkan raw_data dari normalized_data
    - Menyertakan metadata provenance di level batch & dokumen UMKM
    - Menyediakan mapper ke skema MongoDB `raw_umkm_documents` dan atomic JSON export
    """

    def __init__(
        self,
        delay: float = 1.5,
        timeout: int = 30,
        max_pages: int = 1,
        max_businesses: int = 5,
        max_retries: int = 2,
    ) -> None:
        if delay < 0:
            raise ValueError("delay must be >= 0")
        if timeout <= 0:
            raise ValueError("timeout must be > 0")
        if max_pages < 1 or max_pages > MAX_ALLOWED_PAGES:
            raise ValueError(
                f"max_pages must be between 1 and {MAX_ALLOWED_PAGES}"
            )
        self._validate_business_limit(max_businesses)
        if max_retries < 0:
            raise ValueError("max_retries must be >= 0")

        self.delay = delay
        self.timeout = timeout
        self.max_pages = max_pages
        self.max_businesses = max_businesses
        self.max_retries = max_retries
        self._last_request_at: float | None = None

        self.session = requests.Session()
        self.session.headers.update(DEFAULT_HEADERS)
        retry_strategy = Retry(
            total=max_retries,
            backoff_factor=0.5,
            status_forcelist=[429, 500, 502, 503, 504],
            allowed_methods=["GET"],
        )
        adapter = HTTPAdapter(max_retries=retry_strategy)
        self.session.mount("https://", adapter)
        self.session.mount("http://", adapter)

    def __enter__(self) -> KKIScraper:
        return self

    def __exit__(self, exc_type: Any, exc_val: Any, exc_tb: Any) -> None:
        self.close()

    def close(self) -> None:
        """Close the underlying HTTP session."""
        self.session.close()

    @staticmethod
    def _validate_business_limit(limit: int) -> None:
        if limit < 1 or limit > MAX_ALLOWED_BUSINESSES:
            raise ValueError(
                f"max_businesses must be between 1 and {MAX_ALLOWED_BUSINESSES}"
            )

    # ---------------------------------------------------------
    # HTTP & RATE LIMITING
    # ---------------------------------------------------------

    def _respect_rate_limit(self) -> None:
        if self._last_request_at is None or self.delay <= 0:
            return
        elapsed = time.monotonic() - self._last_request_at
        remaining = self.delay - elapsed
        if remaining > 0:
            time.sleep(remaining)

    def _fetch_html(self, url: str) -> str:
        self._respect_rate_limit()
        try:
            response = self.session.get(url, timeout=self.timeout)
            response.raise_for_status()
            return response.text
        finally:
            self._last_request_at = time.monotonic()

    def _get_soup(self, url: str) -> BeautifulSoup:
        return BeautifulSoup(self._fetch_html(url), "html.parser")

    # ---------------------------------------------------------
    # NORMALIZATION & EXTRACTION HELPERS
    # ---------------------------------------------------------

    @staticmethod
    def normalize_phone(phone: str | None) -> str | None:
        """
        Normalisasi nomor telepon ke format E.164 (prioritas Indonesia +62).

        Mengembalikan None bila input kosong, bukan angka telepon valid,
        atau panjang digit di luar rentang standar ITU-T E.164.
        """
        if not phone:
            return None

        stripped = phone.strip()
        if not stripped:
            return None

        has_plus = stripped.startswith("+")
        digits = re.sub(r"\D", "", stripped)
        if not digits:
            return None

        if has_plus:
            if digits.startswith("620"):
                digits = "62" + digits[3:]
            min_len = 9 if digits.startswith("62") else 8
            if not (min_len <= len(digits) <= 15):
                return None
            return f"+{digits}"

        if digits.startswith("0062"):
            digits = "62" + digits[4:]
        elif digits.startswith("620"):
            digits = "62" + digits[3:]
        elif digits.startswith("0"):
            digits = "62" + digits[1:]
        elif digits.startswith("62"):
            pass
        elif digits.startswith("8"):
            digits = "62" + digits
        else:
            return None

        if not (9 <= len(digits) <= 15):
            return None

        return f"+{digits}"

    @staticmethod
    def normalize_email(email: str | None) -> str | None:
        """Normalisasi email dari teks mentah atau href mailto."""
        if not email:
            return None

        cleaned = unquote(email).strip()
        if cleaned.lower().startswith("mailto:"):
            cleaned = cleaned[7:]
        cleaned = cleaned.split("?", 1)[0].strip().lower()

        if not cleaned or not _EMAIL_PATTERN.match(cleaned):
            return None
        return cleaned

    @staticmethod
    def extract_phone_from_href(href: str | None) -> str | None:
        """Ekstrak nomor telepon mentah dari tautan tel:, wa.me, atau api.whatsapp.com."""
        if not href:
            return None

        raw_href = href.strip()
        if not raw_href:
            return None

        lower_href = raw_href.lower()
        if lower_href.startswith("tel:"):
            phone_part = unquote(raw_href[4:]).split("?", 1)[0].strip()
            return phone_part or None

        parsed = urlparse(raw_href)
        host = parsed.netloc.lower()

        if "wa.me" in host:
            path_segments = [seg for seg in parsed.path.split("/") if seg]
            if not path_segments:
                return None
            candidate = unquote(path_segments[0]).strip()
            return candidate or None

        if "whatsapp.com" in host:
            query_params = parse_qs(parsed.query)
            phone_values = query_params.get("phone", [])
            if phone_values:
                candidate = phone_values[0].strip()
                return candidate or None

        return None

    @staticmethod
    def clean_text(element: Any) -> str | None:
        """Ambil teks terbersih dari elemen BeautifulSoup."""
        if not element:
            return None

        text = element.get_text(" ", strip=True)
        normalized = " ".join(text.split())
        return normalized or None

    @staticmethod
    def _extract_image_url(image_element: Any) -> str | None:
        if not image_element:
            return None
        src = (image_element.get("src") or "").strip()
        if not src:
            return None
        return urljoin(BASE_URL, src)

    # ---------------------------------------------------------
    # CATALOG PARSING
    # ---------------------------------------------------------

    @classmethod
    def parse_catalog_html(cls, html: str, page: int = 1) -> list[dict[str, Any]]:
        """Parse HTML halaman katalog KKI menjadi daftar item produk mentah."""
        soup = BeautifulSoup(html, "html.parser")
        products: list[dict[str, Any]] = []

        for card in soup.select(".box-product"):
            name_element = card.select_one(".desc-product h5 a")
            if not name_element:
                continue

            raw_href = (name_element.get("href") or "").strip()
            if not raw_href:
                continue

            product_url = urljoin(BASE_URL, raw_href)
            parsed_url = urlparse(product_url)
            path_parts = [part for part in parsed_url.path.split("/") if part]

            # Format URL produk: /umkm/{slug}/{product_id}
            if len(path_parts) < 3:
                continue

            business_slug = path_parts[1]
            business_url = f"{BASE_URL}/umkm/{business_slug}"

            price_element = card.select_one(".desc-product .price")
            business_element = card.select_one(".desc-product .name-ukm")
            region_element = card.select_one(".desc-product .location")
            image_element = card.select_one("figure img")

            products.append(
                {
                    "product_name": cls.clean_text(name_element),
                    "product_url": product_url,
                    "price_raw": cls.clean_text(price_element),
                    "business_name": cls.clean_text(business_element),
                    "business_slug": business_slug,
                    "business_url": business_url,
                    "region": cls.clean_text(region_element),
                    "image_url": cls._extract_image_url(image_element),
                    "catalog_page": page,
                }
            )

        return products

    def scrape_catalog_page(self, page: int = 1) -> list[dict[str, Any]]:
        url = f"{CATALOG_URL}?page={page}"
        logger.info("Mengambil katalog halaman %d (%s)", page, url)

        html = self._fetch_html(url)
        products = self.parse_catalog_html(html, page=page)

        logger.info("Halaman %d: %d produk ditemukan", page, len(products))
        return products

    # ---------------------------------------------------------
    # PROFILE PARSING
    # ---------------------------------------------------------

    @classmethod
    def parse_business_profile_html(
        cls,
        html: str,
        business_url: str,
    ) -> dict[str, Any] | None:
        """
        Parse HTML halaman profil UMKM KKI dengan pemisahan eksplisit
        antara `raw_data` dan `normalized_data`.
        """
        soup = BeautifulSoup(html, "html.parser")

        name_element = soup.select_one(".dec-detail-umkm h1")
        business_name = cls.clean_text(name_element)
        if not business_name:
            logger.warning("Nama UMKM tidak ditemukan pada %s", business_url)
            return None

        category = cls.clean_text(soup.select_one(".info-umkm-desc .category"))
        region = cls.clean_text(soup.select_one(".info-umkm-desc .pin"))
        description = cls.clean_text(soup.select_one(".ck-editor-text"))

        contact = soup.select_one(".box-umkm-info.contact-info")
        owner_name: str | None = None
        email_raw: str | None = None
        address: str | None = None
        social_media: dict[str, str] = {}
        phone_numbers_raw: list[str] = []

        if contact:
            for item in contact.select("li"):
                image = item.select_one("img")
                link = item.select_one("a")
                image_src = (image.get("src") or "").lower() if image else ""

                if "logo-user" in image_src and link:
                    owner_name = cls.clean_text(link)

                email_link = item.select_one("a[href^='mailto:']")
                if email_link:
                    raw_mailto = (email_link.get("href") or "").strip()
                    email_raw = (
                        re.sub(r"^mailto:", "", raw_mailto, flags=re.IGNORECASE).strip()
                        or None
                    )

                if "address" in (item.get("class") or []):
                    address = cls.clean_text(item)

            for link in contact.select("ul.sosmed a"):
                href = (link.get("href") or "").strip()
                if not href:
                    continue

                href_lower = href.lower()
                if "instagram.com" in href_lower:
                    social_media["instagram"] = href
                elif "facebook.com" in href_lower:
                    social_media["facebook"] = href
                elif "tiktok.com" in href_lower:
                    social_media["tiktok"] = href
                elif "youtube.com" in href_lower:
                    social_media["youtube"] = href
                else:
                    extracted_phone = cls.extract_phone_from_href(href)
                    if extracted_phone:
                        phone_numbers_raw.append(extracted_phone)

        unique_phones = list(dict.fromkeys(phone_numbers_raw))
        normalized_phones = list(
            dict.fromkeys(
                phone
                for phone in (cls.normalize_phone(number) for number in unique_phones)
                if phone
            )
        )
        normalized_email = cls.normalize_email(email_raw)

        profile_products: list[dict[str, Any]] = []
        for card in soup.select(".box-product"):
            product_element = card.select_one(".desc-product h5 a")
            if not product_element:
                continue

            raw_href = (product_element.get("href") or "").strip()
            if not raw_href:
                continue

            price_element = card.select_one(".desc-product .price")
            image_element = card.select_one("figure img")

            profile_products.append(
                {
                    "product_name": cls.clean_text(product_element),
                    "product_url": urljoin(BASE_URL, raw_href),
                    "price_raw": cls.clean_text(price_element),
                    "image_url": cls._extract_image_url(image_element),
                }
            )

        business_slug = urlparse(business_url).path.rstrip("/").split("/")[-1]
        source_id = f"kki:{business_slug}"

        return {
            "source_id": source_id,
            "business_slug": business_slug,
            "raw_data": {
                "business_name": business_name,
                "business_url": business_url,
                "owner_name": owner_name,
                "category": category,
                "region": region,
                "description": description,
                "address": address,
                "email": email_raw,
                "phone_numbers": unique_phones,
                "social_media": social_media,
                "products": profile_products,
                "catalog_products": [],
            },
            "normalized_data": {
                "business_name": business_name,
                "email": normalized_email,
                "phone_numbers_e164": normalized_phones,
                "primary_phone_e164": normalized_phones[0] if normalized_phones else None,
                "products_count": len(profile_products),
                "catalog_products_count": 0,
            },
        }

    def scrape_business_profile(self, business_url: str) -> dict[str, Any] | None:
        logger.info("Mengambil profil UMKM: %s", business_url)
        html = self._fetch_html(business_url)
        return self.parse_business_profile_html(html, business_url=business_url)

    # ---------------------------------------------------------
    # MAIN SCRAPING FLOW
    # ---------------------------------------------------------

    def scrape(self, max_businesses: int | None = None) -> dict[str, Any]:
        business_limit = (
            max_businesses if max_businesses is not None else self.max_businesses
        )
        self._validate_business_limit(business_limit)

        started_at = datetime.now(timezone.utc)
        batch_id = f"kki-{started_at.strftime('%Y%m%dT%H%M%SZ')}"

        discovered_businesses: dict[str, dict[str, Any]] = {}
        catalog_products: list[dict[str, Any]] = []
        errors: list[dict[str, Any]] = []
        pages_requested = 0
        pages_succeeded = 0

        for page in range(1, self.max_pages + 1):
            pages_requested += 1
            page_url = f"{CATALOG_URL}?page={page}"
            try:
                products = self.scrape_catalog_page(page)
                pages_succeeded += 1
            except requests.RequestException as exc:
                logger.error("Gagal mengambil katalog halaman %d: %s", page, exc)
                errors.append(
                    {
                        "stage": "catalog",
                        "url": page_url,
                        "business_name": None,
                        "error_type": type(exc).__name__,
                        "message": str(exc),
                        "occurred_at": datetime.now(timezone.utc).isoformat(),
                    }
                )
                continue
            except Exception as exc:  # pragma: no cover - defensive guard
                logger.exception(
                    "Unexpected error saat parsing katalog halaman %d", page
                )
                errors.append(
                    {
                        "stage": "catalog_parse",
                        "url": page_url,
                        "business_name": None,
                        "error_type": type(exc).__name__,
                        "message": str(exc),
                        "occurred_at": datetime.now(timezone.utc).isoformat(),
                    }
                )
                continue

            catalog_products.extend(products)

            for product in products:
                business_url = product["business_url"]
                if business_url not in discovered_businesses:
                    discovered_businesses[business_url] = {
                        "business_name": product["business_name"],
                        "business_slug": product["business_slug"],
                        "business_url": business_url,
                        "catalog_products": [],
                    }
                discovered_businesses[business_url]["catalog_products"].append(product)

            if len(discovered_businesses) >= business_limit:
                break

        selected_businesses = list(discovered_businesses.values())[:business_limit]
        logger.info(
            "UMKM unik ditemukan: %d | Diproses: %d",
            len(discovered_businesses),
            len(selected_businesses),
        )

        results: list[dict[str, Any]] = []

        for index, business in enumerate(selected_businesses, start=1):
            logger.info(
                "Memproses %d/%d: %s",
                index,
                len(selected_businesses),
                business["business_name"],
            )
            try:
                profile = self.scrape_business_profile(business["business_url"])
                if not profile:
                    errors.append(
                        {
                            "stage": "profile_parse",
                            "url": business["business_url"],
                            "business_name": business["business_name"],
                            "error_type": "EmptyProfileError",
                            "message": "Nama UMKM tidak ditemukan pada halaman profil",
                            "occurred_at": datetime.now(timezone.utc).isoformat(),
                        }
                    )
                    continue

                profile["raw_data"]["catalog_products"] = business["catalog_products"]
                profile["normalized_data"]["catalog_products_count"] = len(
                    business["catalog_products"]
                )
                profile["provenance"] = {
                    "source_name": SOURCE_NAME,
                    "source_type": SOURCE_TYPE,
                    "source_url": business["business_url"],
                    "catalog_url": CATALOG_URL,
                    "scraped_at": datetime.now(timezone.utc).isoformat(),
                }
                results.append(profile)

            except requests.RequestException as exc:
                logger.error(
                    "Error HTTP saat scraping profil %s: %s",
                    business["business_name"],
                    exc,
                )
                errors.append(
                    {
                        "stage": "profile",
                        "url": business["business_url"],
                        "business_name": business["business_name"],
                        "error_type": type(exc).__name__,
                        "message": str(exc),
                        "occurred_at": datetime.now(timezone.utc).isoformat(),
                    }
                )
            except Exception as exc:
                logger.exception(
                    "Unexpected error saat parsing profil %s",
                    business["business_name"],
                )
                errors.append(
                    {
                        "stage": "profile_parse",
                        "url": business["business_url"],
                        "business_name": business["business_name"],
                        "error_type": type(exc).__name__,
                        "message": str(exc),
                        "occurred_at": datetime.now(timezone.utc).isoformat(),
                    }
                )

        if not errors:
            status = "SUCCESS"
        elif results:
            status = "PARTIAL"
        else:
            status = "FAILED"

        finished_at = datetime.now(timezone.utc).isoformat()

        return {
            "batch_id": batch_id,
            "provenance": {
                "source_name": SOURCE_NAME,
                "source_type": SOURCE_TYPE,
                "source_url": CATALOG_URL,
                "scraped_at": finished_at,
            },
            "config": {
                "delay_seconds": self.delay,
                "timeout_seconds": self.timeout,
                "max_pages": self.max_pages,
                "max_businesses": business_limit,
            },
            "summary": {
                "pages_requested": pages_requested,
                "pages_succeeded": pages_succeeded,
                "total_catalog_products": len(catalog_products),
                "total_businesses_discovered": len(discovered_businesses),
                "total_businesses_scraped": len(results),
                "total_errors": len(errors),
                "status": status,
            },
            "errors": errors,
            "businesses": results,
        }

    # ---------------------------------------------------------
    # MONGODB RAW MAPPER & ATOMIC JSON EXPORT
    # ---------------------------------------------------------

    @staticmethod
    def to_mongo_raw_documents(
        scrape_result: dict[str, Any],
        batch_id: str | None = None,
    ) -> list[dict[str, Any]]:
        """
        Konversi output `scrape()` menjadi list dokumen yang sesuai
        dengan koleksi MongoDB `raw_umkm_documents` / skema `RawUmkmDocument`.
        """
        effective_batch_id = batch_id or scrape_result.get("batch_id") or "kki-manual"
        documents: list[dict[str, Any]] = []

        for business in scrape_result.get("businesses", []):
            provenance = business.get("provenance", {})
            raw_data = business.get("raw_data", {})
            normalized_data = business.get("normalized_data", {})
            source_id = business["source_id"]

            documents.append(
                {
                    "_id": f"{effective_batch_id}:{source_id}",
                    "source_id": source_id,
                    "source_name": provenance.get("source_name", SOURCE_NAME),
                    "source_url": provenance.get(
                        "source_url", raw_data.get("business_url", CATALOG_URL)
                    ),
                    "source_type": provenance.get("source_type", SOURCE_TYPE),
                    "batch_id": effective_batch_id,
                    "extracted_at": provenance.get(
                        "scraped_at",
                        scrape_result.get("provenance", {}).get("scraped_at"),
                    ),
                    "raw_payload": {
                        "nama_usaha": raw_data.get("business_name"),
                        "raw_data": raw_data,
                        "normalized_data": normalized_data,
                        "provenance": provenance,
                    },
                }
            )

        return documents

    @staticmethod
    def export_json(data: dict[str, Any] | list[Any], output_path: str | Path) -> Path:
        """
        Ekspor data ke file JSON UTF-8 secara atomik menggunakan temporary file
        dan `os.replace` untuk mencegah file korup jika penulisan terhenti.
        """
        target = Path(output_path)
        target.parent.mkdir(parents=True, exist_ok=True)

        serialized = json.dumps(data, ensure_ascii=False, indent=2, default=str)

        tmp_path: str | None = None
        try:
            with tempfile.NamedTemporaryFile(
                mode="w",
                encoding="utf-8",
                dir=target.parent,
                prefix=f".{target.name}.",
                suffix=".tmp",
                delete=False,
            ) as tmp_file:
                tmp_path = tmp_file.name
                tmp_file.write(serialized)
                tmp_file.write("\n")
                tmp_file.flush()
                os.fsync(tmp_file.fileno())

            os.replace(tmp_path, target)
            return target
        except Exception:
            if tmp_path and os.path.exists(tmp_path):
                try:
                    os.unlink(tmp_path)
                except OSError:
                    pass
            raise


# -------------------------------------------------------------
# STANDALONE CLI
# -------------------------------------------------------------


def _build_cli_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(
        description="Safe sample runner for Karya Kreatif Indonesia (KKI) scraper."
    )
    parser.add_argument("--max-pages", type=int, default=1)
    parser.add_argument("--max-businesses", type=int, default=4)
    parser.add_argument("--delay", type=float, default=1.5)
    parser.add_argument("--timeout", type=int, default=30)
    parser.add_argument("--output", type=str, default=None)
    return parser


if __name__ == "__main__":
    logging.basicConfig(
        level=logging.INFO,
        format="%(asctime)s [%(levelname)s] %(message)s",
    )
    args = _build_cli_parser().parse_args()

    with KKIScraper(
        delay=args.delay,
        timeout=args.timeout,
        max_pages=args.max_pages,
        max_businesses=args.max_businesses,
    ) as scraper:
        result = scraper.scrape()

    if args.output:
        saved_path = KKIScraper.export_json(result, args.output)
        logger.info("JSON hasil scraping disimpan ke %s", saved_path)

    summary = result["summary"]
    print("\n=== SCRAPING SUMMARY ===")
    print(f"Batch ID: {result['batch_id']}")
    print(f"Status: {summary['status']}")
    print(f"Products: {summary['total_catalog_products']}")
    print(f"Businesses discovered: {summary['total_businesses_discovered']}")
    print(f"Businesses scraped: {summary['total_businesses_scraped']}")
    print(f"Errors: {summary['total_errors']}")

    for business in result["businesses"]:
        raw = business["raw_data"]
        norm = business["normalized_data"]
        print(
            f"\n- {raw['business_name']}"
            f" | {raw['region']}"
            f" | {norm['phone_numbers_e164']}"
            f" | Products: {norm['products_count']}"
        )
