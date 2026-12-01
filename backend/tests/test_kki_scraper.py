"""Unit tests for KKIScraper normalization, HTML parsing, error handling, and JSON export."""

from __future__ import annotations

import json
from pathlib import Path

import pytest
import requests

from app.connectors.kki_scraper import (
    BASE_URL,
    CATALOG_URL,
    MAX_ALLOWED_BUSINESSES,
    MAX_ALLOWED_PAGES,
    SOURCE_NAME,
    SOURCE_TYPE,
    KKIScraper,
)
from app.schemas.umkm import RawUmkmDocument

SAMPLE_CATALOG_HTML = """
<html>
  <body>
    <div class="box-product">
      <figure><img src="/storage/products/kopi.jpg" alt="Kopi"></figure>
      <div class="desc-product">
        <h5><a href="/umkm/golu-rade/101">Kopi Arabika Flores</a></h5>
        <div class="price">Rp 75.000</div>
        <div class="name-ukm">Golu Rade</div>
        <div class="location">Nusa Tenggara Timur</div>
      </div>
    </div>
    <div class="box-product">
      <figure><img src="" alt="Empty Src"></figure>
      <div class="desc-product">
        <h5><a href="/umkm/golu-rade/102">Kopi Robusta Flores</a></h5>
        <div class="price">Rp 65.000</div>
        <div class="name-ukm">Golu Rade</div>
        <div class="location">Nusa Tenggara Timur</div>
      </div>
    </div>
    <div class="box-product">
      <figure><img src="/storage/products/tenun.jpg" alt="Tenun"></figure>
      <div class="desc-product">
        <h5><a href="/umkm/kain-bentenan/201">Kain Bentenan Asli</a></h5>
        <div class="price">Rp 450.000</div>
        <div class="name-ukm">Kain Bentenan</div>
        <div class="location">Sulawesi Utara</div>
      </div>
    </div>
    <div class="box-product">
      <div class="desc-product">
        <h5><a href="/umkm/invalid-path">Invalid Product Link</a></h5>
      </div>
    </div>
    <div class="box-product">
      <div class="desc-product">
        <h5><span>Missing Anchor</span></h5>
      </div>
    </div>
  </body>
</html>
"""

SAMPLE_PROFILE_HTML_1 = """
<html>
  <body>
    <div class="dec-detail-umkm">
      <h1>Golu Rade</h1>
    </div>
    <div class="info-umkm-desc">
      <div class="category">Kuliner &amp; Kopi</div>
      <div class="pin">Nusa Tenggara Timur</div>
    </div>
    <div class="ck-editor-text">
      <p>Kopi   olahan petani   Flores.</p>
    </div>
    <div class="box-umkm-info contact-info">
      <ul>
        <li>
          <img src="/assets/img/logo-user.png" alt="owner">
          <a href="#">Yohanes Rade</a>
        </li>
        <li>
          <a href="mailto:Halo@GoluRade.id?subject=Tanya">Halo@GoluRade.id</a>
        </li>
        <li class="address">Jl. Trans Flores No. 12, Bajawa</li>
      </ul>
      <ul class="sosmed">
        <li><a href="https://www.instagram.com/golurade">IG</a></li>
        <li><a href="https://wa.me/081234567890?text=Halo%20KKI">WA 1</a></li>
        <li><a href="https://api.whatsapp.com/send?phone=6281234567890&text=Hi">WA Duplicate</a></li>
        <li><a href="tel:+62%20813-9999-8888">Tel</a></li>
      </ul>
    </div>
    <div class="box-product">
      <figure><img src="/storage/products/kopi.jpg" alt="Kopi"></figure>
      <div class="desc-product">
        <h5><a href="/umkm/golu-rade/101">Kopi Arabika Flores</a></h5>
        <div class="price">Rp 75.000</div>
      </div>
    </div>
  </body>
</html>
"""

SAMPLE_PROFILE_HTML_2 = """
<html>
  <body>
    <div class="dec-detail-umkm">
      <h1>Kain Bentenan</h1>
    </div>
    <div class="info-umkm-desc">
      <div class="category">Kriya &amp; Wastra</div>
      <div class="pin">Sulawesi Utara</div>
    </div>
    <div class="box-umkm-info contact-info">
      <ul class="sosmed">
        <li><a href="https://facebook.com/kainbentenan">FB</a></li>
        <li><a href="https://wa.me/628114301234/">WA</a></li>
      </ul>
    </div>
  </body>
</html>
"""


# ---------------------------------------------------------------------------
# NORMALIZATION & EXTRACTION TESTS
# ---------------------------------------------------------------------------


@pytest.mark.parametrize(
    ("raw_phone", "expected"),
    [
        ("081237409986", "+6281237409986"),
        ("6281237409986", "+6281237409986"),
        ("+6281237409986", "+6281237409986"),
        ("0812-3740-9986", "+6281237409986"),
        ("+62 812 3740 9986", "+6281237409986"),
        ("006281237409986", "+6281237409986"),
        ("+62081237409986", "+6281237409986"),
        ("62081237409986", "+6281237409986"),
        ("81237409986", "+6281237409986"),
        ("(021) 555-1234", "+62215551234"),
        ("+65 9123 4567", "+6591234567"),
        (None, None),
        ("", None),
        ("   ", None),
        ("---", None),
        ("0", None),
        ("123", None),
        ("0812", None),
        ("081234567890123456", None),
    ],
)
def test_normalize_phone_cases(raw_phone: str | None, expected: str | None) -> None:
    assert KKIScraper.normalize_phone(raw_phone) == expected


@pytest.mark.parametrize(
    ("href", "expected"),
    [
        ("https://wa.me/6281234567890", "6281234567890"),
        ("https://wa.me/081234567890?text=Halo%202026", "081234567890"),
        ("https://wa.me/628114301234/", "628114301234"),
        ("https://api.whatsapp.com/send?phone=6281234567890&text=Hi", "6281234567890"),
        ("tel:+62%20813-9999-8888", "+62 813-9999-8888"),
        ("TEL:08123456789", "08123456789"),
        ("https://instagram.com/umkm", None),
        ("", None),
        (None, None),
    ],
)
def test_extract_phone_from_href(href: str | None, expected: str | None) -> None:
    assert KKIScraper.extract_phone_from_href(href) == expected


@pytest.mark.parametrize(
    ("raw_email", "expected"),
    [
        ("mailto:Halo@GoluRade.id?subject=Tanya", "halo@golurade.id"),
        ("  Info@UMKM.co.id ", "info@umkm.co.id"),
        ("not-an-email", None),
        ("", None),
        (None, None),
    ],
)
def test_normalize_email(raw_email: str | None, expected: str | None) -> None:
    assert KKIScraper.normalize_email(raw_email) == expected


# ---------------------------------------------------------------------------
# HTML PARSING TESTS
# ---------------------------------------------------------------------------


def test_parse_catalog_html_extracts_valid_cards_and_handles_empty_image() -> None:
    products = KKIScraper.parse_catalog_html(SAMPLE_CATALOG_HTML, page=1)

    assert len(products) == 3
    assert products[0]["product_name"] == "Kopi Arabika Flores"
    assert products[0]["business_slug"] == "golu-rade"
    assert products[0]["business_url"] == f"{BASE_URL}/umkm/golu-rade"
    assert products[0]["image_url"] == f"{BASE_URL}/storage/products/kopi.jpg"

    # Empty img src must yield None instead of BASE_URL
    assert products[1]["product_name"] == "Kopi Robusta Flores"
    assert products[1]["image_url"] is None


def test_parse_business_profile_html_separates_raw_and_normalized() -> None:
    profile = KKIScraper.parse_business_profile_html(
        SAMPLE_PROFILE_HTML_1,
        business_url=f"{BASE_URL}/umkm/golu-rade",
    )

    assert profile is not None
    assert profile["source_id"] == "kki:golu-rade"
    assert profile["business_slug"] == "golu-rade"

    raw = profile["raw_data"]
    assert raw["business_name"] == "Golu Rade"
    assert raw["owner_name"] == "Yohanes Rade"
    assert raw["category"] == "Kuliner & Kopi"
    assert raw["region"] == "Nusa Tenggara Timur"
    assert raw["description"] == "Kopi olahan petani Flores."
    assert raw["address"] == "Jl. Trans Flores No. 12, Bajawa"
    assert raw["email"] == "Halo@GoluRade.id?subject=Tanya"
    assert raw["phone_numbers"] == [
        "081234567890",
        "6281234567890",
        "+62 813-9999-8888",
    ]
    assert raw["social_media"] == {"instagram": "https://www.instagram.com/golurade"}
    assert len(raw["products"]) == 1

    norm = profile["normalized_data"]
    assert norm["email"] == "halo@golurade.id"
    # 081234567890 and 6281234567890 deduplicate to a single +6281234567890
    assert norm["phone_numbers_e164"] == ["+6281234567890", "+6281399998888"]
    assert norm["primary_phone_e164"] == "+6281234567890"
    assert norm["products_count"] == 1


def test_parse_business_profile_html_returns_none_when_name_missing() -> None:
    assert (
        KKIScraper.parse_business_profile_html(
            "<html><body><div>No title</div></body></html>",
            business_url=f"{BASE_URL}/umkm/unknown",
        )
        is None
    )


# ---------------------------------------------------------------------------
# SAFETY LIMITS, SCRAPE FLOW, ERROR HANDLING & EXPORT TESTS
# ---------------------------------------------------------------------------


@pytest.mark.parametrize(
    "kwargs",
    [
        {"delay": -0.1},
        {"timeout": 0},
        {"max_pages": 0},
        {"max_pages": MAX_ALLOWED_PAGES + 1},
        {"max_businesses": 0},
        {"max_businesses": MAX_ALLOWED_BUSINESSES + 1},
        {"max_retries": -1},
    ],
)
def test_init_rejects_invalid_safety_limits(kwargs: dict) -> None:
    with pytest.raises(ValueError):
        KKIScraper(**kwargs)


def test_scrape_happy_path_and_mongo_raw_mapping(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    pages = {
        f"{CATALOG_URL}?page=1": SAMPLE_CATALOG_HTML,
        f"{BASE_URL}/umkm/golu-rade": SAMPLE_PROFILE_HTML_1,
        f"{BASE_URL}/umkm/kain-bentenan": SAMPLE_PROFILE_HTML_2,
    }

    with KKIScraper(delay=0, timeout=10, max_pages=1, max_businesses=2) as scraper:
        monkeypatch.setattr(scraper, "_fetch_html", lambda url: pages[url])
        result = scraper.scrape()

    assert result["summary"]["status"] == "SUCCESS"
    assert result["summary"]["total_catalog_products"] == 3
    assert result["summary"]["total_businesses_discovered"] == 2
    assert result["summary"]["total_businesses_scraped"] == 2
    assert result["summary"]["total_errors"] == 0

    assert result["provenance"]["source_name"] == SOURCE_NAME
    assert result["provenance"]["source_type"] == SOURCE_TYPE
    assert result["provenance"]["source_url"] == CATALOG_URL
    assert result["provenance"]["scraped_at"]

    first = result["businesses"][0]
    assert first["provenance"]["source_name"] == SOURCE_NAME
    assert first["provenance"]["source_type"] == SOURCE_TYPE
    assert first["provenance"]["source_url"] == f"{BASE_URL}/umkm/golu-rade"
    assert len(first["raw_data"]["catalog_products"]) == 2
    assert first["normalized_data"]["catalog_products_count"] == 2

    mongo_docs = KKIScraper.to_mongo_raw_documents(result)
    assert len(mongo_docs) == 2
    for doc_dict in mongo_docs:
        validated = RawUmkmDocument(**doc_dict)
        assert validated.source_name == SOURCE_NAME
        assert validated.batch_id == result["batch_id"]
        assert "nama_usaha" in validated.raw_payload


def test_scrape_partial_error_continues_remaining_profiles(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    def fake_fetch(url: str) -> str:
        if url == f"{CATALOG_URL}?page=1":
            return SAMPLE_CATALOG_HTML
        if url == f"{BASE_URL}/umkm/golu-rade":
            raise requests.Timeout("timed out")
        return SAMPLE_PROFILE_HTML_2

    with KKIScraper(delay=0, timeout=5, max_pages=1, max_businesses=2) as scraper:
        monkeypatch.setattr(scraper, "_fetch_html", fake_fetch)
        result = scraper.scrape()

    assert result["summary"]["status"] == "PARTIAL"
    assert result["summary"]["total_businesses_scraped"] == 1
    assert result["summary"]["total_errors"] == 1
    assert result["errors"][0]["stage"] == "profile"
    assert result["errors"][0]["error_type"] == "Timeout"
    assert result["businesses"][0]["raw_data"]["business_name"] == "Kain Bentenan"


def test_scrape_catalog_error_returns_failed_without_crashing(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    def fake_fetch(url: str) -> str:
        raise requests.ConnectionError("connection refused")

    with KKIScraper(delay=0, timeout=5, max_pages=1, max_businesses=2) as scraper:
        monkeypatch.setattr(scraper, "_fetch_html", fake_fetch)
        result = scraper.scrape()

    assert result["summary"]["status"] == "FAILED"
    assert result["summary"]["pages_succeeded"] == 0
    assert result["summary"]["total_businesses_scraped"] == 0
    assert result["summary"]["total_errors"] == 1
    assert result["errors"][0]["stage"] == "catalog"


def test_export_json_is_atomic_and_preserves_unicode(tmp_path: Path) -> None:
    output_file = tmp_path / "nested" / "kki_raw.json"
    payload = {"source": SOURCE_NAME, "sample": "Kopi Flores — Rp 75.000"}

    written_path = KKIScraper.export_json(payload, output_file)
    assert written_path == output_file
    assert output_file.exists()

    loaded = json.loads(output_file.read_text(encoding="utf-8"))
    assert loaded == payload

    # No leftover temporary files
    leftover = [p for p in output_file.parent.iterdir() if p.name != output_file.name]
    assert leftover == []
