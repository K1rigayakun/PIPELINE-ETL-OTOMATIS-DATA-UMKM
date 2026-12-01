"""Unit and integration tests for KKIBasicTransformer (TransformPort)."""

from __future__ import annotations

import copy
from datetime import datetime, timezone
from typing import Any

import pytest

from app.connectors.kki_extractor_adapter import KKIExtractorAdapter
from app.connectors.kki_scraper import BASE_URL, CATALOG_URL, SOURCE_NAME, SOURCE_TYPE
from app.core.config import Settings
from app.core.contracts import TransformPort
from app.orchestrator.kafka_bus import EventBusOrchestrator
from app.orchestrator.pipeline_runner import PipelineOrchestrator
from app.realtime.ws_manager import WebSocketManager
from app.repositories.hybrid_store import HybridStoreFacade
from app.schemas.umkm import RawUmkmDocument, TransformResult, UmkmCleanRecord
from app.transforms.kki_basic_transformer import KKIBasicTransformer


def _make_raw_doc(
    *,
    doc_id: str = "BATCH-01:kki:golu-rade",
    source_id: str = "kki:golu-rade",
    source_name: str = SOURCE_NAME,
    batch_id: str = "BATCH-01",
    raw_payload: dict[str, Any] | None = None,
) -> RawUmkmDocument:
    now = datetime.now(timezone.utc)
    default_payload: dict[str, Any] = {
        "nama_usaha": "Golu Rade",
        "raw_data": {
            "business_name": "Golu Rade",
            "business_url": f"{BASE_URL}/umkm/golu-rade",
            "owner_name": "Soleman Wolla Mawo",
            "category": "Pesona Kopi & Teh Nusantara",
            "region": "Nusa Tenggara Timur",
            "description": "UMKM pengolahan jahe dan kelor.",
            "address": "Jln. Simpang Pasar Omba Rade, Kab. Sumba Barat Daya",
            "email": "radegollu@gmail.com",
            "phone_numbers": ["6281237409986", "081237409986"],
            "social_media": {"instagram": "https://instagram.com/gollurade"},
            "products": [
                {
                    "product_name": "Tepung kelor",
                    "product_url": f"{BASE_URL}/umkm/golu-rade/29964",
                    "price_raw": "Rp 35.000,-",
                    "image_url": f"{BASE_URL}/download/img.jpg",
                }
            ],
            "catalog_products": [
                {
                    "product_name": "Tepung kelor",
                    "product_url": f"{BASE_URL}/umkm/golu-rade/29964",
                    "price_raw": "Rp 35.000,-",
                    "catalog_page": 1,
                }
            ],
        },
        "normalized_data": {
            "business_name": "Golu Rade",
            "email": "radegollu@gmail.com",
            "phone_numbers_e164": ["+6281237409986"],
            "primary_phone_e164": "+6281237409986",
            "products_count": 1,
            "catalog_products_count": 1,
        },
        "provenance": {
            "source_name": SOURCE_NAME,
            "source_type": SOURCE_TYPE,
            "source_url": f"{BASE_URL}/umkm/golu-rade",
            "catalog_url": CATALOG_URL,
            "scraped_at": now.isoformat(),
        },
    }
    return RawUmkmDocument(
        _id=doc_id,
        source_id=source_id,
        source_name=source_name,
        source_url=f"{BASE_URL}/umkm/golu-rade",
        batch_id=batch_id,
        extracted_at=now,
        raw_payload=default_payload if raw_payload is None else raw_payload,
    )


# ---------------------------------------------------------------------------
# PROTOCOL & VALIDATION TESTS
# ---------------------------------------------------------------------------


def test_transformer_implements_transform_port_protocol() -> None:
    transformer = KKIBasicTransformer()
    assert isinstance(transformer, TransformPort)


@pytest.mark.asyncio
@pytest.mark.parametrize(
    ("run_id", "batch_id"),
    [("", "BATCH-01"), ("   ", "BATCH-01"), ("RUN-01", ""), ("RUN-01", "   ")],
)
async def test_transform_batch_rejects_empty_ids(run_id: str, batch_id: str) -> None:
    transformer = KKIBasicTransformer()
    with pytest.raises(ValueError):
        await transformer.transform_batch(
            run_id=run_id, batch_id=batch_id, raw_docs=[], existing_clean=[]
        )


@pytest.mark.asyncio
async def test_transform_empty_batch_returns_empty_result() -> None:
    transformer = KKIBasicTransformer()
    result = await transformer.transform_batch(
        run_id="RUN-01", batch_id="BATCH-01", raw_docs=[], existing_clean=[]
    )
    assert isinstance(result, TransformResult)
    assert result.clean_records == []
    assert result.enrichment_logs == []
    assert result.rejected_records == []
    assert result.merged_count == 0
    assert result.avg_dq_score == 0.0


# ---------------------------------------------------------------------------
# CANONICAL MAPPING & CLEANING TESTS
# ---------------------------------------------------------------------------


@pytest.mark.asyncio
async def test_transform_valid_kki_payload() -> None:
    doc = _make_raw_doc()
    original_payload = copy.deepcopy(doc.raw_payload)
    transformer = KKIBasicTransformer()

    result = await transformer.transform_batch(
        run_id="RUN-01", batch_id="BATCH-01", raw_docs=[doc], existing_clean=[]
    )

    assert len(result.clean_records) == 1
    assert result.rejected_records == []
    assert result.enrichment_logs == []
    assert result.merged_count == 0
    assert result.avg_dq_score == 0.0

    rec = result.clean_records[0]
    assert isinstance(rec, UmkmCleanRecord)
    assert rec.id_umkm == "kki:golu-rade"
    assert rec.nama_usaha == "Golu Rade"
    assert rec.nama_pemilik == "Soleman Wolla Mawo"
    assert rec.kategori_sektor == "Pesona Kopi & Teh Nusantara"
    assert rec.alamat_lengkap == "Jln. Simpang Pasar Omba Rade, Kab. Sumba Barat Daya"
    assert rec.kabupaten_kota == ""
    assert rec.provinsi == "Nusa Tenggara Timur"
    assert rec.nomor_kontak == "+6281237409986"
    assert rec.email == "radegollu@gmail.com"
    assert rec.latitude is None
    assert rec.longitude is None
    assert rec.status_kurasi_bi == "Terverifikasi"
    assert rec.data_quality_score == 0.0
    assert rec.source_primary == SOURCE_NAME
    assert rec.mongo_raw_id == "BATCH-01:kki:golu-rade"

    # Original raw_payload must remain untouched
    assert doc.raw_payload == original_payload


@pytest.mark.asyncio
async def test_transform_missing_optional_fields_no_fabricated_values() -> None:
    doc = _make_raw_doc(
        raw_payload={
            "nama_usaha": "Kain Bentenan",
            "raw_data": {"business_name": "Kain Bentenan"},
        }
    )
    transformer = KKIBasicTransformer()

    result = await transformer.transform_batch(
        run_id="RUN-02", batch_id="BATCH-02", raw_docs=[doc], existing_clean=[]
    )

    assert len(result.clean_records) == 1
    assert result.rejected_records == []
    rec = result.clean_records[0]
    assert rec.nama_usaha == "Kain Bentenan"
    assert rec.nama_pemilik == ""
    assert rec.kategori_sektor == ""
    assert rec.alamat_lengkap == ""
    assert rec.kabupaten_kota == ""
    assert rec.provinsi == ""
    assert rec.nomor_kontak is None
    assert rec.email is None


@pytest.mark.asyncio
async def test_transform_missing_required_business_name_rejected() -> None:
    doc = _make_raw_doc(
        raw_payload={
            "nama_usaha": "   ",
            "raw_data": {"business_name": "", "region": "Bali"},
            "normalized_data": {"business_name": None},
        }
    )
    transformer = KKIBasicTransformer()

    result = await transformer.transform_batch(
        run_id="RUN-03", batch_id="BATCH-03", raw_docs=[doc], existing_clean=[]
    )

    assert result.clean_records == []
    assert len(result.rejected_records) == 1
    rej = result.rejected_records[0]
    assert rej.reject_id == "REJ-RUN-03-001"
    assert rej.run_id == "RUN-03"
    assert rej.source_id == "kki:golu-rade"
    assert rej.failed_rule == "MISSING_BUSINESS_NAME"


@pytest.mark.asyncio
async def test_transform_trims_whitespace_and_normalizes_empty_strings() -> None:
    doc = _make_raw_doc(
        raw_payload={
            "nama_usaha": "  Tanahwari  ",
            "raw_data": {
                "business_name": "  Tanahwari  ",
                "owner_name": "   ",
                "category": "  Kriya  ",
                "address": "  Jl. Depati Amir  ",
                "region": "  Bangka Belitung  ",
                "email": "   ",
                "phone_numbers": ["   "],
            },
            "normalized_data": {
                "business_name": "  Tanahwari  ",
                "email": "   ",
                "primary_phone_e164": "   ",
                "phone_numbers_e164": [],
            },
            "provenance": {"source_name": f"  {SOURCE_NAME}  "},
        }
    )
    transformer = KKIBasicTransformer()

    result = await transformer.transform_batch(
        run_id="RUN-04", batch_id="BATCH-04", raw_docs=[doc], existing_clean=[]
    )

    assert len(result.clean_records) == 1
    rec = result.clean_records[0]
    assert rec.nama_usaha == "Tanahwari"
    assert rec.nama_pemilik == ""
    assert rec.kategori_sektor == "Kriya"
    assert rec.alamat_lengkap == "Jl. Depati Amir"
    assert rec.provinsi == "Bangka Belitung"
    assert rec.email is None
    assert rec.nomor_kontak is None
    assert rec.source_primary == SOURCE_NAME


@pytest.mark.asyncio
@pytest.mark.parametrize(
    ("normalized_data", "raw_data", "expected_phone"),
    [
        (
            {
                "business_name": "A",
                "primary_phone_e164": "+628111111111",
                "phone_numbers_e164": ["+628222222222"],
            },
            {"phone_numbers": ["083333333333"]},
            "+628111111111",
        ),
        (
            {
                "business_name": "B",
                "primary_phone_e164": None,
                "phone_numbers_e164": ["  ", "+628222222222"],
            },
            {"phone_numbers": ["083333333333"]},
            "+628222222222",
        ),
        (
            {"business_name": "C", "primary_phone_e164": None, "phone_numbers_e164": []},
            {"phone_numbers": [" 083333333333 "]},
            "083333333333",
        ),
        (
            {"business_name": "D"},
            {},
            None,
        ),
    ],
)
async def test_transform_phone_number_mapping(
    normalized_data: dict[str, Any],
    raw_data: dict[str, Any],
    expected_phone: str | None,
) -> None:
    doc = _make_raw_doc(
        raw_payload={"raw_data": raw_data, "normalized_data": normalized_data}
    )
    transformer = KKIBasicTransformer()

    result = await transformer.transform_batch(
        run_id="RUN-05", batch_id="BATCH-05", raw_docs=[doc], existing_clean=[]
    )

    assert len(result.clean_records) == 1
    assert result.clean_records[0].nomor_kontak == expected_phone


@pytest.mark.asyncio
async def test_transform_preserves_products_and_provenance_reference() -> None:
    doc = _make_raw_doc(
        doc_id="BATCH-06:kki:indo-risakti",
        source_id="kki:indo-risakti",
        source_name="Fallback Source",
    )
    doc.raw_payload["provenance"]["source_name"] = "Bank Indonesia - Karya Kreatif Indonesia"
    products_snapshot = copy.deepcopy(doc.raw_payload["raw_data"]["products"])

    transformer = KKIBasicTransformer()
    result = await transformer.transform_batch(
        run_id="RUN-06", batch_id="BATCH-06", raw_docs=[doc], existing_clean=[]
    )

    assert len(result.clean_records) == 1
    rec = result.clean_records[0]
    assert rec.mongo_raw_id == "BATCH-06:kki:indo-risakti"
    assert rec.source_primary == "Bank Indonesia - Karya Kreatif Indonesia"
    assert doc.raw_payload["raw_data"]["products"] == products_snapshot

    # Verify fallback to doc.source_name when provenance.source_name is absent
    doc_no_prov = _make_raw_doc(
        doc_id="BATCH-06:kki:no-prov",
        source_id="kki:no-prov",
        source_name="Bank Indonesia - KKI Fallback",
        raw_payload={"raw_data": {"business_name": "No Prov UMKM"}},
    )
    result2 = await transformer.transform_batch(
        run_id="RUN-06B", batch_id="BATCH-06", raw_docs=[doc_no_prov], existing_clean=[]
    )
    assert result2.clean_records[0].source_primary == "Bank Indonesia - KKI Fallback"


# ---------------------------------------------------------------------------
# MALFORMED & MIXED BATCH ERROR HANDLING TESTS
# ---------------------------------------------------------------------------


@pytest.mark.asyncio
@pytest.mark.parametrize(
    "bad_payload",
    [
        {"nama_usaha": "Bad Raw", "raw_data": ["not-a-dict"]},
        {"nama_usaha": "Bad Norm", "raw_data": {"business_name": "Bad Norm"}, "normalized_data": "bad"},
        {"nama_usaha": "Bad Prov", "raw_data": {"business_name": "Bad Prov"}, "provenance": 123},
    ],
)
async def test_transform_malformed_payload_rejected_safely(
    bad_payload: dict[str, Any],
) -> None:
    doc = _make_raw_doc(raw_payload=bad_payload)
    transformer = KKIBasicTransformer()

    result = await transformer.transform_batch(
        run_id="RUN-07", batch_id="BATCH-07", raw_docs=[doc], existing_clean=[]
    )

    assert result.clean_records == []
    assert len(result.rejected_records) == 1
    assert result.rejected_records[0].failed_rule == "MALFORMED_RAW_PAYLOAD"


@pytest.mark.asyncio
async def test_transform_mixed_valid_and_invalid_records() -> None:
    valid_1 = _make_raw_doc(
        doc_id="BATCH-08:kki:golu-rade", source_id="kki:golu-rade"
    )
    invalid_missing_name = _make_raw_doc(
        doc_id="BATCH-08:kki:empty-name",
        source_id="kki:empty-name",
        raw_payload={"raw_data": {"region": "Jawa Timur"}},
    )
    invalid_malformed = _make_raw_doc(
        doc_id="BATCH-08:kki:bad-struct",
        source_id="kki:bad-struct",
        raw_payload={"nama_usaha": "Rusak", "raw_data": "invalid"},
    )
    valid_2 = _make_raw_doc(
        doc_id="BATCH-08:kki:tanahwari",
        source_id="kki:tanahwari",
        raw_payload={
            "nama_usaha": "Tanahwari",
            "raw_data": {"business_name": "Tanahwari", "region": "Bangka Belitung"},
            "normalized_data": {"business_name": "Tanahwari", "primary_phone_e164": "+6282282299344"},
        },
    )

    transformer = KKIBasicTransformer()
    result = await transformer.transform_batch(
        run_id="RUN-08",
        batch_id="BATCH-08",
        raw_docs=[valid_1, invalid_missing_name, invalid_malformed, valid_2],
        existing_clean=[],
    )

    assert [r.id_umkm for r in result.clean_records] == [
        "kki:golu-rade",
        "kki:tanahwari",
    ]
    assert len(result.rejected_records) == 2
    assert result.rejected_records[0].failed_rule == "MISSING_BUSINESS_NAME"
    assert result.rejected_records[1].failed_rule == "MALFORMED_RAW_PAYLOAD"
    assert result.rejected_records[0].reject_id != result.rejected_records[1].reject_id


# ---------------------------------------------------------------------------
# PHASE 3 — PIPELINE ORCHESTRATOR INTEGRATION TESTS
# ---------------------------------------------------------------------------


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


def _make_scraped_business(
    slug: str, name: str, region: str, phone: str
) -> dict[str, Any]:
    now_iso = datetime.now(timezone.utc).isoformat()
    business_url = f"{BASE_URL}/umkm/{slug}"
    return {
        "source_id": f"kki:{slug}",
        "business_slug": slug,
        "raw_data": {
            "business_name": name,
            "business_url": business_url,
            "owner_name": "Pemilik Usaha",
            "category": "Kriya",
            "region": region,
            "description": "Deskripsi produk",
            "address": "Jl. Utama No. 10",
            "email": f"kontak@{slug}.id",
            "phone_numbers": [phone],
            "social_media": {},
            "products": [
                {
                    "product_name": f"Produk {name}",
                    "product_url": f"{business_url}/1",
                    "price_raw": "Rp 50.000",
                    "image_url": f"{BASE_URL}/img.jpg",
                }
            ],
            "catalog_products": [],
        },
        "normalized_data": {
            "business_name": name,
            "email": f"kontak@{slug}.id",
            "phone_numbers_e164": [phone],
            "primary_phone_e164": phone,
            "products_count": 1,
            "catalog_products_count": 0,
        },
        "provenance": {
            "source_name": SOURCE_NAME,
            "source_type": SOURCE_TYPE,
            "source_url": business_url,
            "catalog_url": CATALOG_URL,
            "scraped_at": now_iso,
        },
    }


@pytest.mark.asyncio
async def test_orchestrator_integration_with_kki_adapter_and_basic_transformer() -> None:
    scrape_result = {
        "batch_id": "kki-int-01",
        "provenance": {
            "source_name": SOURCE_NAME,
            "source_type": SOURCE_TYPE,
            "source_url": CATALOG_URL,
            "scraped_at": datetime.now(timezone.utc).isoformat(),
        },
        "summary": {"status": "SUCCESS", "total_errors": 0},
        "businesses": [
            _make_scraped_business(
                "golu-rade", "Golu Rade", "Nusa Tenggara Timur", "+6281237409986"
            ),
            _make_scraped_business(
                "tanahwari", "Tanahwari", "Bangka Belitung", "+6282282299344"
            ),
        ],
    }

    adapter = KKIExtractorAdapter(
        delay=0.0,
        max_businesses=5,
        scraper_factory=lambda **_: _FakeScraper(scrape_result),
    )
    transformer = KKIBasicTransformer()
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
        batch_size=2, source_mode="kki_bi"
    )

    assert response.audit.rows_in == 2
    assert response.audit.rows_rejected == 0
    assert response.audit.rows_enriched == 0
    assert response.audit.rows_merged == 0
    assert all(stage["status"] == "completed" for stage in orchestrator.stage_states)

    detail = await store.get_umkm_detail("kki:golu-rade")
    assert detail is not None
    assert detail.record.nama_usaha == "Golu Rade"
    assert detail.record.provinsi == "Nusa Tenggara Timur"
    assert detail.record.nomor_kontak == "+6281237409986"
    assert detail.raw_provenance is not None
    assert len(detail.raw_provenance.raw_payload["raw_data"]["products"]) == 1


@pytest.mark.asyncio
async def test_orchestrator_integration_handles_mixed_valid_and_rejected_records() -> None:
    bad_biz = _make_scraped_business(
        "empty-name", "   ", "Jawa Barat", "+628111111111"
    )
    bad_biz["raw_data"]["business_name"] = "   "
    bad_biz["normalized_data"]["business_name"] = ""

    good_biz = _make_scraped_business(
        "kain-bentenan", "Kain Bentenan", "Sulawesi Utara", "+6289504953787"
    )

    scrape_result = {
        "batch_id": "kki-int-02",
        "provenance": {
            "source_name": SOURCE_NAME,
            "source_type": SOURCE_TYPE,
            "source_url": CATALOG_URL,
            "scraped_at": datetime.now(timezone.utc).isoformat(),
        },
        "summary": {"status": "SUCCESS", "total_errors": 0},
        "businesses": [good_biz, bad_biz],
    }

    adapter = KKIExtractorAdapter(
        delay=0.0,
        max_businesses=5,
        scraper_factory=lambda **_: _FakeScraper(scrape_result),
    )
    transformer = KKIBasicTransformer()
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
        batch_size=2, source_mode="kki_bi"
    )

    assert response.audit.rows_in == 2
    assert response.audit.rows_rejected == 1

    good_detail = await store.get_umkm_detail("kki:kain-bentenan")
    assert good_detail is not None
    assert good_detail.record.nama_usaha == "Kain Bentenan"

    _, rejected = await store.get_audit_runs(limit=10)
    assert any(
        r.source_id == "kki:empty-name" and r.failed_rule == "MISSING_BUSINESS_NAME"
        for r in rejected
    )
