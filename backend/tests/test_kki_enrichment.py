"""Tests for Stage 4 — Address & Category Enrichment (`KKIEnricher`)."""

from __future__ import annotations

from datetime import datetime, timezone
from typing import Any

import pytest

from app.connectors.kki_extractor_adapter import KKIExtractorAdapter
from app.connectors.kki_scraper import BASE_URL, CATALOG_URL, SOURCE_NAME, SOURCE_TYPE
from app.core.config import Settings
from app.orchestrator.kafka_bus import EventBusOrchestrator
from app.orchestrator.pipeline_runner import PipelineOrchestrator
from app.realtime.ws_manager import WebSocketManager
from app.repositories.hybrid_store import HybridStoreFacade
from app.schemas.umkm import RawUmkmDocument, UmkmEnrichmentLog
from app.transforms.kki_basic_transformer import KKIBasicTransformer
from app.transforms.kki_enrichment import (
    KKIEnricher,
    enrich_kabupaten_kota,
    enrich_kategori_sektor,
    parse_kabupaten_kota_from_address,
)


def _make_raw_doc(
    *,
    source_id: str = "kki:golu-rade",
    nama_usaha: str = "Golu Rade",
    category: str | None = "Pesona Kopi & Teh Nusantara",
    address: str | None = (
        "Jln. Simpang Pasar Omba Rade, Desa Omba Rade, Kec. Wewewa Tengah, Kab. Sumba Barat Daya"
    ),
    region: str | None = "Nusa Tenggara Timur",
    extra_raw_data: dict[str, Any] | None = None,
) -> RawUmkmDocument:
    now = datetime.now(timezone.utc)
    raw_data: dict[str, Any] = {
        "business_name": nama_usaha,
        "business_url": f"{BASE_URL}/umkm/{source_id.split(':')[-1]}",
        "owner_name": "Soleman Wolla Mawo",
        "category": category,
        "region": region,
        "address": address,
        "email": "radegollu@gmail.com",
        "phone_numbers": ["6281237409986"],
    }
    if extra_raw_data:
        raw_data.update(extra_raw_data)

    return RawUmkmDocument(
        _id=f"BATCH-01:{source_id}",
        source_id=source_id,
        source_name=SOURCE_NAME,
        source_url=raw_data["business_url"],
        batch_id="BATCH-01",
        extracted_at=now,
        raw_payload={
            "nama_usaha": nama_usaha,
            "raw_data": raw_data,
            "normalized_data": {
                "business_name": nama_usaha,
                "email": "radegollu@gmail.com",
                "primary_phone_e164": "+6281237409986",
            },
            "provenance": {
                "source_name": SOURCE_NAME,
                "source_type": SOURCE_TYPE,
                "source_url": raw_data["business_url"],
                "catalog_url": CATALOG_URL,
                "scraped_at": now.isoformat(),
            },
        },
    )


# ---------------------------------------------------------------------------
# ADDRESS ENRICHMENT UNIT TESTS
# ---------------------------------------------------------------------------


@pytest.mark.parametrize(
    ("address", "expected"),
    [
        ("Jl. Gatot Subroto No. 12, Kota Medan, Sumatera Utara", "Kota Medan"),
        ("Jl. Lintas Sumatera KM 15, Kabupaten Deli Serdang", "Kabupaten Deli Serdang"),
        ("Jl. Lintas Sumatera KM 15, Kab. Deli Serdang", "Kabupaten Deli Serdang"),
        ("Jl. Lintas Sumatera KM 15, Kab Deli Serdang", "Kabupaten Deli Serdang"),
        ("Jl. Malioboro No. 5, Kota Yogyakarta", "Kota Yogyakarta"),
        ("Jl. Kaliurang KM 14, Kabupaten Sleman, DI Yogyakarta", "Kabupaten Sleman"),
        (
            "Jln. Simpang Pasar Omba Rade, Desa Omba Rade, Kec. Wewewa Tengah, Kab. Sumba Barat Daya",
            "Kabupaten Sumba Barat Daya",
        ),
        ("jl. kaliurang km 10, kab. sleman, diy", "Kabupaten Sleman"),
        ("KOTA MEDAN", "Kota Medan"),
        ("  Jl. Merdeka,   Kab.   Deli   Serdang  ", "Kabupaten Deli Serdang"),
        (None, None),
        ("", None),
        ("   ", None),
        ("Jl. Sudirman No. 10, RT 02 RW 03", None),
        ("Jl. Kota Baru No. 5, Kec. Gondokusuman", None),
        ("Perumahan Kota Wisata Blok A1", None),
        ("Cabang Kota Medan dan Kabupaten Deli Serdang", None),
    ],
)
def test_parse_kabupaten_kota_from_address(
    address: str | None, expected: str | None
) -> None:
    assert parse_kabupaten_kota_from_address(address) == expected


def test_enrich_kabupaten_kota_explicit_city_and_regency_fields() -> None:
    city_outcome = enrich_kabupaten_kota(
        raw_data={"kota": "medan"},
        alamat_lengkap="Jl. Contoh No. 1",
    )
    assert city_outcome.changed is True
    assert city_outcome.value == "Kota Medan"
    assert city_outcome.rule == "Explicit Structured Field (kota)"

    regency_outcome = enrich_kabupaten_kota(
        raw_data={"regency": "deli serdang"},
        alamat_lengkap="Jl. Contoh No. 1",
    )
    assert regency_outcome.changed is True
    assert regency_outcome.value == "Kabupaten Deli Serdang"
    assert regency_outcome.rule == "Explicit Structured Field (regency)"

    prefixed_regency = enrich_kabupaten_kota(
        raw_data={"kabupaten": "Kab. Sleman"},
        alamat_lengkap="",
    )
    assert prefixed_regency.changed is True
    assert prefixed_regency.value == "Kabupaten Sleman"


def test_enrich_kabupaten_kota_preserves_existing_valid_value() -> None:
    outcome = enrich_kabupaten_kota(
        raw_data={"kota": "Medan"},
        alamat_lengkap="Jl. Gatot Subroto, Kota Medan",
        existing_kabupaten_kota="  Kota Bandung  ",
    )
    assert outcome.changed is False
    assert outcome.value == "Kota Bandung"


# ---------------------------------------------------------------------------
# CATEGORY NORMALIZATION UNIT TESTS
# ---------------------------------------------------------------------------


@pytest.mark.parametrize(
    ("raw_category", "expected_value", "expected_changed"),
    [
        ("Kuliner & F&B", "Kuliner & F&B", False),
        ("Fashion & Wastra", "Fashion & Wastra", False),
        ("Kriya & Kerajinan", "Kriya & Kerajinan", False),
        ("Agribisnis", "Agribisnis", False),
        ("Pesona Kopi & Teh Nusantara", "Kuliner & F&B", True),
        ("makanan", "Kuliner & F&B", True),
        ("KULINER", "Kuliner & F&B", True),
        ("  makanan   olahan  ", "Kuliner & F&B", True),
        ("FaShIoN", "Fashion & Wastra", True),
        ("wastra", "Fashion & Wastra", True),
        ("tekstil", "Fashion & Wastra", True),
        ("kerajinan", "Kriya & Kerajinan", True),
        ("  craft  ", "Kriya & Kerajinan", True),
        ("perkebunan", "Agribisnis", True),
        ("Jasa Desain Interior", "Jasa Desain Interior", False),
        ("  Jasa   Logistik  ", "Jasa Logistik", False),
        ("", "", False),
        ("   ", "", False),
        (None, "", False),
    ],
)
def test_enrich_kategori_sektor(
    raw_category: str | None, expected_value: str, expected_changed: bool
) -> None:
    outcome = enrich_kategori_sektor(raw_category)
    assert outcome.value == expected_value
    assert outcome.changed is expected_changed


@pytest.mark.asyncio
async def test_category_never_inferred_from_business_name() -> None:
    doc = _make_raw_doc(
        source_id="kki:warung-makan",
        nama_usaha="Warung Makan Nusantara Batik",
        category="",
        address="Jl. Sudirman No. 1",
    )
    transformer = KKIBasicTransformer(enricher=KKIEnricher())

    result = await transformer.transform_batch(
        run_id="RUN-NO-INFER",
        batch_id="BATCH-01",
        raw_docs=[doc],
        existing_clean=[],
    )

    assert len(result.clean_records) == 1
    assert result.clean_records[0].kategori_sektor == ""
    assert result.clean_records[0].kabupaten_kota == ""
    assert result.enrichment_logs == []


# ---------------------------------------------------------------------------
# TRANSFORMER & ORCHESTRATOR INTEGRATION TESTS
# ---------------------------------------------------------------------------


@pytest.mark.asyncio
async def test_transformer_with_enricher_enriches_and_logs_meaningful_changes() -> None:
    doc = _make_raw_doc()
    transformer = KKIBasicTransformer(enricher=KKIEnricher())

    result = await transformer.transform_batch(
        run_id="RUN-ENR-01",
        batch_id="BATCH-01",
        raw_docs=[doc],
        existing_clean=[],
    )

    assert len(result.clean_records) == 1
    assert result.rejected_records == []

    rec = result.clean_records[0]
    assert rec.alamat_lengkap == (
        "Jln. Simpang Pasar Omba Rade, Desa Omba Rade, Kec. Wewewa Tengah, Kab. Sumba Barat Daya"
    )
    assert rec.kabupaten_kota == "Kabupaten Sumba Barat Daya"
    assert rec.kategori_sektor == "Kuliner & F&B"

    assert len(result.enrichment_logs) == 2
    assert all(isinstance(log, UmkmEnrichmentLog) for log in result.enrichment_logs)

    city_log = result.enrichment_logs[0]
    assert city_log.id_umkm == "kki:golu-rade"
    assert city_log.field_diperkaya == "kabupaten_kota"
    assert city_log.nilai_lama == "(kosong)"
    assert city_log.nilai_baru == "Kabupaten Sumba Barat Daya"
    assert city_log.metode_matching == "Rule-Based Address Prefix Parser"
    assert city_log.sumber_pengaya == SOURCE_NAME
    assert city_log.action_status == "ENRICHED"

    cat_log = result.enrichment_logs[1]
    assert cat_log.field_diperkaya == "kategori_sektor"
    assert cat_log.nilai_lama == "Pesona Kopi & Teh Nusantara"
    assert cat_log.nilai_baru == "Kuliner & F&B"
    assert cat_log.metode_matching == "Canonical Category Alias Map"
    assert cat_log.action_status == "ENRICHED"


@pytest.mark.asyncio
async def test_transformer_with_enricher_safe_on_unrecognized_address_and_category() -> None:
    doc = _make_raw_doc(
        source_id="kki:unik",
        nama_usaha="Usaha Unik",
        category="Konsultan Teknologi",
        address="Komplek Ruko Kota Indah Blok C2",
    )
    transformer = KKIBasicTransformer(enricher=KKIEnricher())

    result = await transformer.transform_batch(
        run_id="RUN-SAFE",
        batch_id="BATCH-01",
        raw_docs=[doc],
        existing_clean=[],
    )

    assert len(result.clean_records) == 1
    rec = result.clean_records[0]
    assert rec.kabupaten_kota == ""
    assert rec.kategori_sektor == "Konsultan Teknologi"
    assert rec.alamat_lengkap == "Komplek Ruko Kota Indah Blok C2"
    assert result.enrichment_logs == []


class _FakeScraper:
    def __init__(self, scrape_result: dict[str, Any]) -> None:
        self._scrape_result = scrape_result

    def __enter__(self) -> _FakeScraper:
        return self

    def __exit__(self, exc_type: Any, exc_val: Any, exc_tb: Any) -> None:
        return None

    def scrape(self, max_businesses: int | None = None) -> dict[str, Any]:
        del max_businesses
        return self._scrape_result


@pytest.mark.asyncio
async def test_orchestrator_integration_with_enriched_kki_transformer() -> None:
    now_iso = datetime.now(timezone.utc).isoformat()
    scrape_result = {
        "batch_id": "kki-enr-int",
        "provenance": {
            "source_name": SOURCE_NAME,
            "source_type": SOURCE_TYPE,
            "source_url": CATALOG_URL,
            "scraped_at": now_iso,
        },
        "summary": {"status": "SUCCESS", "total_errors": 0},
        "businesses": [
            {
                "source_id": "kki:indo-risakti",
                "business_slug": "indo-risakti",
                "raw_data": {
                    "business_name": "Indo Risakti",
                    "business_url": f"{BASE_URL}/umkm/indo-risakti",
                    "owner_name": "Owner Sleman",
                    "category": "Kerajinan",
                    "region": "DI Yogyakarta",
                    "address": "Jl. Palagan Tentara Pelajar, Kab. Sleman, DI Yogyakarta",
                    "email": "info@indorisakti.id",
                    "phone_numbers": ["087843126448"],
                    "products": [],
                    "catalog_products": [],
                },
                "normalized_data": {
                    "business_name": "Indo Risakti",
                    "email": "info@indorisakti.id",
                    "phone_numbers_e164": ["+6287843126448"],
                    "primary_phone_e164": "+6287843126448",
                },
                "provenance": {
                    "source_name": SOURCE_NAME,
                    "source_type": SOURCE_TYPE,
                    "source_url": f"{BASE_URL}/umkm/indo-risakti",
                    "catalog_url": CATALOG_URL,
                    "scraped_at": now_iso,
                },
            }
        ],
    }

    adapter = KKIExtractorAdapter(
        delay=0.0,
        max_businesses=5,
        scraper_factory=lambda **_: _FakeScraper(scrape_result),
    )
    transformer = KKIBasicTransformer(enricher=KKIEnricher())
    store = HybridStoreFacade(Settings(storage_mode="sandbox"))
    bus = EventBusOrchestrator(
        bootstrap_servers="localhost:9092",
        topic_raw="umkm.raw.events",
        kafka_enabled=False,
    )
    orchestrator = PipelineOrchestrator(
        store=store,
        bus=bus,
        ws_manager=WebSocketManager(),
        extractor=adapter,
        transformer=transformer,
    )

    response = await orchestrator.execute_micro_batch(
        batch_size=1, source_mode="kki_bi"
    )

    assert response.audit.rows_in == 1
    assert response.audit.rows_enriched == 2
    assert response.audit.rows_rejected == 0

    detail = await store.get_umkm_detail("kki:indo-risakti")
    assert detail is not None
    assert detail.record.kabupaten_kota == "Kabupaten Sleman"
    assert detail.record.kategori_sektor == "Kriya & Kerajinan"
    assert (
        detail.record.alamat_lengkap
        == "Jl. Palagan Tentara Pelajar, Kab. Sleman, DI Yogyakarta"
    )
    assert len(detail.enrichment_history) == 2
    assert detail.raw_provenance is not None
    assert detail.raw_provenance.raw_payload["raw_data"]["category"] == "Kerajinan"
