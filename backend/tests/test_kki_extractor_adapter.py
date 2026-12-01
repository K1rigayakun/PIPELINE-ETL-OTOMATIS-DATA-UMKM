"""Unit & integration tests for KKIExtractorAdapter (ExtractorPort)."""

from __future__ import annotations

import asyncio
import time
from datetime import datetime, timezone
from typing import Any

import pytest
import requests

from app.connectors.kki_extractor_adapter import KKIExtractorAdapter
from app.connectors.kki_scraper import BASE_URL, CATALOG_URL, SOURCE_NAME, SOURCE_TYPE
from app.core.config import Settings
from app.core.contracts import ExtractorPort
from app.orchestrator.kafka_bus import EventBusOrchestrator
from app.orchestrator.pipeline_runner import PipelineOrchestrator
from app.orchestrator.sandbox_provider import SandboxPipelineProvider
from app.realtime.ws_manager import WebSocketManager
from app.repositories.hybrid_store import HybridStoreFacade
from app.schemas.umkm import (
    RawUmkmDocument,
    SourceMetadataLog,
    TransformResult,
    UmkmCleanRecord,
)


def _make_business_entry(slug: str, name: str, phone: str) -> dict[str, Any]:
    now_iso = datetime.now(timezone.utc).isoformat()
    business_url = f"{BASE_URL}/umkm/{slug}"
    return {
        "source_id": f"kki:{slug}",
        "business_slug": slug,
        "raw_data": {
            "business_name": name,
            "business_url": business_url,
            "owner_name": "Pemilik Contoh",
            "category": "Kuliner",
            "region": "Jawa Tengah",
            "description": "Produk UMKM binaan BI.",
            "address": "Jl. Merdeka No. 1",
            "email": f"info@{slug}.id",
            "phone_numbers": [phone],
            "social_media": {},
            "products": [],
            "catalog_products": [],
        },
        "normalized_data": {
            "business_name": name,
            "email": f"info@{slug}.id",
            "phone_numbers_e164": [phone],
            "primary_phone_e164": phone,
            "products_count": 0,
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


def _make_scrape_result(
    businesses: list[dict[str, Any]],
    status: str = "SUCCESS",
    total_errors: int = 0,
) -> dict[str, Any]:
    return {
        "batch_id": "kki-20261201T140000Z",
        "provenance": {
            "source_name": SOURCE_NAME,
            "source_type": SOURCE_TYPE,
            "source_url": CATALOG_URL,
            "scraped_at": datetime.now(timezone.utc).isoformat(),
        },
        "config": {
            "delay_seconds": 0.0,
            "timeout_seconds": 10,
            "max_pages": 1,
            "max_businesses": 5,
        },
        "summary": {
            "pages_requested": 1,
            "pages_succeeded": 1 if status != "FAILED" else 0,
            "total_catalog_products": len(businesses),
            "total_businesses_discovered": len(businesses),
            "total_businesses_scraped": len(businesses),
            "total_errors": total_errors,
            "status": status,
        },
        "errors": [{"stage": "profile", "message": "err"}] * total_errors,
        "businesses": businesses,
    }


class _FakeScraper:
    def __init__(
        self,
        result: dict[str, Any] | None = None,
        exc: BaseException | None = None,
        sleep_seconds: float = 0.0,
    ) -> None:
        self._result = result
        self._exc = exc
        self._sleep_seconds = sleep_seconds
        self.called_limits: list[int] = []

    def __enter__(self) -> _FakeScraper:
        return self

    def __exit__(self, exc_type: Any, exc_val: Any, exc_tb: Any) -> None:
        return None

    def scrape(self, max_businesses: int | None = None) -> dict[str, Any]:
        if max_businesses is not None:
            self.called_limits.append(max_businesses)
        if self._sleep_seconds > 0:
            time.sleep(self._sleep_seconds)
        if self._exc is not None:
            raise self._exc
        assert self._result is not None
        return self._result


# ---------------------------------------------------------------------------
# CONTRACT & PARAMETER VALIDATION TESTS
# ---------------------------------------------------------------------------


def test_adapter_implements_extractor_port_protocol() -> None:
    adapter = KKIExtractorAdapter()
    assert isinstance(adapter, ExtractorPort)


@pytest.mark.parametrize(
    "kwargs",
    [
        {"max_businesses": 0},
        {"max_businesses": 101},
        {"extraction_timeout": 0},
        {"extraction_timeout": -1.5},
    ],
)
def test_adapter_init_validates_bounds(kwargs: dict[str, Any]) -> None:
    with pytest.raises(ValueError):
        KKIExtractorAdapter(**kwargs)


@pytest.mark.asyncio
@pytest.mark.parametrize(
    ("batch_id", "batch_size", "source_mode"),
    [
        ("", 5, "kki_bi"),
        ("   ", 5, "kki_bi"),
        ("BATCH-01", 0, "kki_bi"),
        ("BATCH-01", 5, "unknown_mode"),
    ],
)
async def test_extract_batch_rejects_invalid_arguments(
    batch_id: str, batch_size: int, source_mode: str
) -> None:
    adapter = KKIExtractorAdapter()
    with pytest.raises(ValueError):
        await adapter.extract_batch(
            batch_id=batch_id, batch_size=batch_size, source_mode=source_mode
        )


# ---------------------------------------------------------------------------
# EXTRACTION OUTCOME & METADATA TESTS
# ---------------------------------------------------------------------------


@pytest.mark.asyncio
async def test_extract_batch_success_and_batch_limit_clamping() -> None:
    businesses = [
        _make_business_entry("golu-rade", "Golu Rade", "+6281237409986"),
        _make_business_entry("kain-bentenan", "Kain Bentenan", "+6289504953787"),
    ]
    fake_scraper = _FakeScraper(
        result=_make_scrape_result(businesses, status="SUCCESS", total_errors=0)
    )
    adapter = KKIExtractorAdapter(
        delay=0.0,
        max_businesses=4,
        scraper_factory=lambda **_: fake_scraper,
    )

    docs, logs = await adapter.extract_batch(
        batch_id="BATCH-2026-01", batch_size=10, source_mode="kki_bi"
    )

    assert fake_scraper.called_limits == [4]
    assert len(docs) == 2
    assert all(isinstance(doc, RawUmkmDocument) for doc in docs)
    assert docs[0].id == "BATCH-2026-01:kki:golu-rade"
    assert docs[0].batch_id == "BATCH-2026-01"
    assert docs[0].source_id == "kki:golu-rade"
    assert docs[0].source_name == SOURCE_NAME
    assert docs[0].raw_payload["nama_usaha"] == "Golu Rade"

    assert len(logs) == 1
    assert isinstance(logs[0], SourceMetadataLog)
    assert logs[0].batch_id == "BATCH-2026-01"
    assert logs[0].source_name == SOURCE_NAME
    assert logs[0].source_url == CATALOG_URL
    assert logs[0].fetched_count == 2
    assert logs[0].status == "SUCCESS"
    assert logs[0].duration_ms >= 0


@pytest.mark.asyncio
async def test_extract_batch_partial_from_scraper_errors() -> None:
    businesses = [
        _make_business_entry("kain-bentenan", "Kain Bentenan", "+6289504953787"),
    ]
    fake_scraper = _FakeScraper(
        result=_make_scrape_result(businesses, status="PARTIAL", total_errors=1)
    )
    adapter = KKIExtractorAdapter(
        delay=0.0, scraper_factory=lambda **_: fake_scraper
    )

    docs, logs = await adapter.extract_batch(
        batch_id="BATCH-PARTIAL-1", batch_size=3, source_mode="mixed"
    )

    assert len(docs) == 1
    assert len(logs) == 1
    assert logs[0].status == "PARTIAL"
    assert logs[0].fetched_count == 1


@pytest.mark.asyncio
async def test_extract_batch_partial_when_one_document_fails_validation() -> None:
    valid_biz = _make_business_entry("golu-rade", "Golu Rade", "+6281237409986")
    invalid_biz = _make_business_entry("bad-biz", "Bad Biz", "+628111111111")
    invalid_biz["provenance"]["scraped_at"] = "not-a-valid-iso-timestamp"

    fake_scraper = _FakeScraper(
        result=_make_scrape_result(
            [valid_biz, invalid_biz], status="SUCCESS", total_errors=0
        )
    )
    adapter = KKIExtractorAdapter(
        delay=0.0, scraper_factory=lambda **_: fake_scraper
    )

    docs, logs = await adapter.extract_batch(
        batch_id="BATCH-PARTIAL-VAL", batch_size=5, source_mode="kki_bi"
    )

    assert len(docs) == 1
    assert docs[0].source_id == "kki:golu-rade"
    assert len(logs) == 1
    assert logs[0].status == "PARTIAL"
    assert logs[0].fetched_count == 1


@pytest.mark.asyncio
async def test_extract_batch_empty_extraction_marks_failed() -> None:
    fake_scraper = _FakeScraper(
        result=_make_scrape_result([], status="SUCCESS", total_errors=0)
    )
    adapter = KKIExtractorAdapter(
        delay=0.0, scraper_factory=lambda **_: fake_scraper
    )

    docs, logs = await adapter.extract_batch(
        batch_id="BATCH-EMPTY", batch_size=5, source_mode="kki_bi"
    )

    assert docs == []
    assert len(logs) == 1
    assert logs[0].fetched_count == 0
    assert logs[0].status == "FAILED"


@pytest.mark.asyncio
async def test_extract_batch_scraper_failed_status() -> None:
    fake_scraper = _FakeScraper(
        result=_make_scrape_result([], status="FAILED", total_errors=1)
    )
    adapter = KKIExtractorAdapter(
        delay=0.0, scraper_factory=lambda **_: fake_scraper
    )

    docs, logs = await adapter.extract_batch(
        batch_id="BATCH-SCRAPE-FAIL", batch_size=5, source_mode="kki_bi"
    )

    assert docs == []
    assert len(logs) == 1
    assert logs[0].status == "FAILED"
    assert logs[0].fetched_count == 0


@pytest.mark.asyncio
async def test_extract_batch_handles_request_exception() -> None:
    fake_scraper = _FakeScraper(
        exc=requests.ConnectionError("connection refused")
    )
    adapter = KKIExtractorAdapter(
        delay=0.0, scraper_factory=lambda **_: fake_scraper
    )

    docs, logs = await adapter.extract_batch(
        batch_id="BATCH-CONN-ERR", batch_size=5, source_mode="kki_bi"
    )

    assert docs == []
    assert len(logs) == 1
    assert logs[0].status == "FAILED"
    assert logs[0].fetched_count == 0


@pytest.mark.asyncio
async def test_extract_batch_handles_extraction_timeout() -> None:
    fake_scraper = _FakeScraper(
        result=_make_scrape_result([]), sleep_seconds=0.25
    )
    adapter = KKIExtractorAdapter(
        delay=0.0,
        extraction_timeout=0.05,
        scraper_factory=lambda **_: fake_scraper,
    )

    docs, logs = await adapter.extract_batch(
        batch_id="BATCH-TIMEOUT", batch_size=5, source_mode="kki_bi"
    )

    assert docs == []
    assert len(logs) == 1
    assert logs[0].status == "FAILED"
    assert logs[0].fetched_count == 0


@pytest.mark.asyncio
async def test_extract_batch_reraises_unexpected_exception() -> None:
    fake_scraper = _FakeScraper(exc=RuntimeError("unexpected internal bug"))
    adapter = KKIExtractorAdapter(
        delay=0.0, scraper_factory=lambda **_: fake_scraper
    )

    with pytest.raises(RuntimeError, match="unexpected internal bug"):
        await adapter.extract_batch(
            batch_id="BATCH-UNEXPECTED", batch_size=5, source_mode="kki_bi"
        )


@pytest.mark.asyncio
async def test_extract_batch_skips_when_source_mode_is_satu_data() -> None:
    invoked = False

    def fail_if_called(**_: Any) -> _FakeScraper:
        nonlocal invoked
        invoked = True
        return _FakeScraper(result=_make_scrape_result([]))

    adapter = KKIExtractorAdapter(scraper_factory=fail_if_called)
    docs, logs = await adapter.extract_batch(
        batch_id="BATCH-SDI-ONLY", batch_size=5, source_mode="satu_data"
    )

    assert invoked is False
    assert docs == []
    assert logs == []


# ---------------------------------------------------------------------------
# EVENT LOOP NON-BLOCKING TEST
# ---------------------------------------------------------------------------


@pytest.mark.asyncio
async def test_extract_batch_does_not_block_event_loop() -> None:
    businesses = [
        _make_business_entry("golu-rade", "Golu Rade", "+6281237409986"),
    ]
    fake_scraper = _FakeScraper(
        result=_make_scrape_result(businesses), sleep_seconds=0.15
    )
    adapter = KKIExtractorAdapter(
        delay=0.0, scraper_factory=lambda **_: fake_scraper
    )

    ticks = 0
    done = False

    async def ticker() -> None:
        nonlocal ticks
        while not done:
            ticks += 1
            await asyncio.sleep(0.02)

    async def run_extract() -> tuple[list[RawUmkmDocument], list[SourceMetadataLog]]:
        nonlocal done
        try:
            return await adapter.extract_batch(
                batch_id="BATCH-NONBLOCK", batch_size=1, source_mode="kki_bi"
            )
        finally:
            done = True

    (docs, logs), _ = await asyncio.gather(run_extract(), ticker())

    assert len(docs) == 1
    assert logs[0].status == "SUCCESS"
    assert ticks >= 3


# ---------------------------------------------------------------------------
# PIPELINE ORCHESTRATOR INTEGRATION TESTS
# ---------------------------------------------------------------------------


class _RecordingTransformer:
    """Minimal TransformPort stub capturing RawUmkmDocument batches received via orchestrator."""

    def __init__(self) -> None:
        self.received_batches: list[list[RawUmkmDocument]] = []

    async def transform_batch(
        self,
        run_id: str,
        batch_id: str,
        raw_docs: list[RawUmkmDocument],
        existing_clean: list[UmkmCleanRecord],
    ) -> TransformResult:
        self.received_batches.append(raw_docs)
        now = datetime.now(timezone.utc)
        clean_records = [
            UmkmCleanRecord(
                id_umkm=doc.source_id,
                nama_usaha=str(doc.raw_payload.get("nama_usaha") or doc.source_id),
                nama_pemilik=str(
                    doc.raw_payload.get("raw_data", {}).get("owner_name")
                    or "Pengelola UMKM"
                ),
                kategori_sektor=str(
                    doc.raw_payload.get("raw_data", {}).get("category") or "Lainnya"
                ),
                alamat_lengkap=str(
                    doc.raw_payload.get("raw_data", {}).get("address") or "Indonesia"
                ),
                kabupaten_kota="Sumba Barat Daya",
                provinsi=str(
                    doc.raw_payload.get("raw_data", {}).get("region") or "Indonesia"
                ),
                nomor_kontak=doc.raw_payload.get("normalized_data", {}).get(
                    "primary_phone_e164"
                ),
                email=doc.raw_payload.get("normalized_data", {}).get("email"),
                data_quality_score=90.0,
                updated_at=now,
                source_primary=doc.source_name,
                mongo_raw_id=doc.id,
            )
            for doc in raw_docs
        ]
        return TransformResult(
            clean_records=clean_records,
            enrichment_logs=[],
            rejected_records=[],
            merged_count=0,
            raw_completeness_pct=85.0,
            clean_completeness_pct=90.0,
            phone_validity_pct=100.0,
            avg_dq_score=90.0,
        )


@pytest.mark.asyncio
async def test_pipeline_orchestrator_integration_with_kki_adapter() -> None:
    businesses = [
        _make_business_entry("golu-rade", "Golu Rade", "+6281237409986"),
        _make_business_entry("tanahwari", "Tanahwari", "+6282282299344"),
    ]
    fake_scraper = _FakeScraper(result=_make_scrape_result(businesses))
    adapter = KKIExtractorAdapter(
        delay=0.0,
        max_businesses=5,
        scraper_factory=lambda **_: fake_scraper,
    )

    store = HybridStoreFacade(Settings(storage_mode="sandbox"))
    bus = EventBusOrchestrator(
        bootstrap_servers="localhost:9092",
        topic_raw="umkm.raw.events",
        kafka_enabled=False,
    )
    ws_manager = WebSocketManager()
    transformer = _RecordingTransformer()

    orchestrator = PipelineOrchestrator(
        store=store,
        bus=bus,
        ws_manager=ws_manager,
        extractor=adapter,
        transformer=transformer,
    )

    response = await orchestrator.execute_micro_batch(
        batch_size=2, source_mode="kki_bi"
    )

    assert response.audit.rows_in == 2
    assert response.audit.source_name == "KKI Bank Indonesia"
    assert len(transformer.received_batches) == 1
    received_docs = transformer.received_batches[0]
    assert [d.source_id for d in received_docs] == ["kki:golu-rade", "kki:tanahwari"]
    assert all(s["status"] == "completed" for s in orchestrator.stage_states)

    # Verify SandboxHybridStore persisted raw provenance and metadata logs
    detail = await store.get_umkm_detail("kki:golu-rade")
    assert detail is not None
    assert detail.raw_provenance is not None
    assert detail.raw_provenance.source_name == SOURCE_NAME


@pytest.mark.asyncio
async def test_pipeline_orchestrator_runs_without_crash_with_sandbox_transformer() -> None:
    businesses = [
        _make_business_entry("golu-rade", "Golu Rade", "+6281237409986"),
    ]
    fake_scraper = _FakeScraper(result=_make_scrape_result(businesses))
    adapter = KKIExtractorAdapter(
        delay=0.0,
        max_businesses=5,
        scraper_factory=lambda **_: fake_scraper,
    )

    store = HybridStoreFacade(Settings(storage_mode="sandbox"))
    bus = EventBusOrchestrator(
        bootstrap_servers="localhost:9092",
        topic_raw="umkm.raw.events",
        kafka_enabled=False,
    )
    ws_manager = WebSocketManager()
    sandbox_transformer = SandboxPipelineProvider()

    orchestrator = PipelineOrchestrator(
        store=store,
        bus=bus,
        ws_manager=ws_manager,
        extractor=adapter,
        transformer=sandbox_transformer,
    )

    response = await orchestrator.execute_micro_batch(
        batch_size=1, source_mode="kki_bi"
    )
    assert response.audit.rows_in == 1
    # SandboxPipelineProvider expects flat key `kontak` instead of nested KKI raw_payload
    assert response.audit.rows_rejected == 1
