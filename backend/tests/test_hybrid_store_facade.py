"""Offline tests for HybridStoreFacade, failure scenarios, and KKI pipeline compatibility (Stage 9A)."""

from __future__ import annotations

from datetime import datetime, timezone
from typing import Any

import pytest
from pymongo.errors import PyMongoError

from app.connectors.kki_extractor_adapter import KKIExtractorAdapter
from app.connectors.kki_scraper import BASE_URL, CATALOG_URL, SOURCE_NAME, SOURCE_TYPE
from app.core.config import Settings
from app.orchestrator.kafka_bus import EventBusOrchestrator
from app.orchestrator.pipeline_runner import PipelineOrchestrator
from app.realtime.ws_manager import WebSocketManager
from app.repositories.hybrid_store import HybridStoreFacade
from app.schemas.dashboard import RawSourceItem
from app.schemas.umkm import (
    DqMetricsSnapshot,
    EtlAuditLog,
    RawUmkmDocument,
    SourceMetadataLog,
    TransformResult,
    UmkmCleanRecord,
    UmkmEnrichmentLog,
)
from app.transforms import (
    KKIBasicTransformer,
    KKIDataQualityScorer,
    KKIEnricher,
    KKIFuzzyMatcher,
)


class _InMemoryMockMongo:
    """Offline mock replacing MongoAdapter methods while tracking calls & state."""

    def __init__(self, call_log: list[str] | None = None) -> None:
        self.call_log = call_log if call_log is not None else []
        self.ping_ok = True
        self.raw_docs_by_id: dict[str, dict[str, Any]] = {}
        self.metadata_logs: list[dict[str, Any]] = []
        self.fail_on_upsert: BaseException | None = None

    def ping(self) -> tuple[bool, str, float]:
        if self.ping_ok:
            return True, "MongoDB 7 terhubung", 1.2
        return False, "MongoDB tidak terjangkau", 1.5

    def upsert_raw_documents(
        self, docs: list[RawUmkmDocument], metadata_logs: list[SourceMetadataLog]
    ) -> int:
        self.call_log.append("mongo.upsert_raw_documents")
        if self.fail_on_upsert is not None:
            raise self.fail_on_upsert
        for d in docs:
            self.raw_docs_by_id[d.id] = d.model_dump(by_alias=True)
        for m in metadata_logs:
            self.metadata_logs.append(m.model_dump())
        return len(docs)

    def aggregate_sources(self) -> tuple[list[RawSourceItem], int]:
        total = len(self.raw_docs_by_id)
        if total == 0:
            return [], 0
        counts: dict[str, int] = {}
        for row in self.raw_docs_by_id.values():
            sn = row.get("source_name") or "Unknown"
            counts[sn] = counts.get(sn, 0) + 1
        items = [
            RawSourceItem(
                source_name=k,
                document_count=v,
                percentage=round((v / total) * 100, 1),
            )
            for k, v in counts.items()
        ]
        return items, total

    def get_raw_by_source_id(self, source_id: str) -> RawUmkmDocument | None:
        matches = [
            row
            for row in self.raw_docs_by_id.values()
            if row.get("source_id") == source_id
        ]
        if not matches:
            return None
        matches.sort(key=lambda r: r["extracted_at"], reverse=True)
        return RawUmkmDocument(**matches[0])


class _InMemoryMockPostgres:
    """Offline mock replacing PostgresAdapter methods while tracking calls & state."""

    def __init__(self, call_log: list[str] | None = None) -> None:
        self.call_log = call_log if call_log is not None else []
        self.ping_ok = True
        self.clean_by_id: dict[str, UmkmCleanRecord] = {}
        self.enrichment_logs: dict[str, UmkmEnrichmentLog] = {}
        self.audits: dict[str, EtlAuditLog] = {}
        self.snapshots: dict[str, DqMetricsSnapshot] = {}
        self.fail_on_upsert: BaseException | None = None

    def ping_and_verify_schema(self) -> tuple[bool, str, float]:
        if self.ping_ok:
            return True, "PostgreSQL 16 terhubung dan 5 tabel 3NF tersedia", 2.1
        return False, "PostgreSQL tidak terjangkau", 2.5

    def upsert_batch(
        self,
        transform_result: TransformResult,
        audit: EtlAuditLog,
        snapshot: DqMetricsSnapshot,
    ) -> None:
        self.call_log.append("postgres.upsert_batch")
        if self.fail_on_upsert is not None:
            raise self.fail_on_upsert
        for rec in transform_result.clean_records:
            self.clean_by_id[rec.id_umkm] = rec
        for log in transform_result.enrichment_logs:
            self.enrichment_logs.setdefault(log.id_log, log)
        self.audits.setdefault(audit.run_id, audit)
        self.snapshots.setdefault(snapshot.snapshot_id, snapshot)

    def fetch_overview_metrics(self) -> dict[str, Any]:
        total = len(self.clean_by_id)
        avg_dq = (
            sum(r.data_quality_score for r in self.clean_by_id.values()) / total
            if total
            else 0.0
        )
        latest_snap = (
            list(self.snapshots.values())[-1].model_dump() if self.snapshots else None
        )
        latest_audit = (
            list(self.audits.values())[-1].model_dump() if self.audits else None
        )
        return {
            "clean": {"total_clean": total, "avg_dq": avg_dq},
            "enriched": len(self.enrichment_logs),
            "rejected": 0,
            "merged": 0,
            "snapshot": latest_snap,
            "audit": latest_audit,
        }

    def fetch_umkm_by_id(
        self, id_umkm: str
    ) -> tuple[UmkmCleanRecord | None, list[UmkmEnrichmentLog]]:
        rec = self.clean_by_id.get(id_umkm)
        if not rec:
            return None, []
        hist = [e for e in self.enrichment_logs.values() if e.id_umkm == id_umkm]
        return rec, hist

    def list_all_clean(self) -> list[UmkmCleanRecord]:
        return list(self.clean_by_id.values())


def _build_facade(
    mode: str,
    call_log: list[str] | None = None,
) -> tuple[HybridStoreFacade, _InMemoryMockMongo, _InMemoryMockPostgres]:
    facade = HybridStoreFacade(Settings(storage_mode=mode))  # type: ignore[arg-type]
    mock_mongo = _InMemoryMockMongo(call_log=call_log)
    mock_postgres = _InMemoryMockPostgres(call_log=call_log)
    facade.mongo = mock_mongo  # type: ignore[assignment]
    facade.postgres = mock_postgres  # type: ignore[assignment]
    return facade, mock_mongo, mock_postgres


def _sample_batch_objects(
    batch_id: str = "BATCH-01",
    run_id: str = "RUN-01",
) -> tuple[
    list[RawUmkmDocument],
    list[SourceMetadataLog],
    TransformResult,
    EtlAuditLog,
    DqMetricsSnapshot,
]:
    now = datetime.now(timezone.utc)
    raw_doc = RawUmkmDocument(
        _id=f"{batch_id}:kki:golu-rade",
        source_id="kki:golu-rade",
        source_name=SOURCE_NAME,
        source_url=f"{BASE_URL}/umkm/golu-rade",
        batch_id=batch_id,
        extracted_at=now,
        raw_payload={"nama_usaha": "Golu Rade"},
    )
    meta = SourceMetadataLog(
        batch_id=batch_id,
        source_name=SOURCE_NAME,
        source_url=CATALOG_URL,
        fetched_count=1,
        status="SUCCESS",
        duration_ms=50.0,
        logged_at=now,
    )
    clean = UmkmCleanRecord(
        id_umkm="kki:golu-rade",
        nama_usaha="Golu Rade",
        nama_pemilik="Soleman Wolla Mawo",
        kategori_sektor="Kuliner & F&B",
        alamat_lengkap="Jln. Simpang Pasar Omba Rade, Kab. Sumba Barat Daya",
        kabupaten_kota="Kabupaten Sumba Barat Daya",
        provinsi="Nusa Tenggara Timur",
        nomor_kontak="+6281237409986",
        email="radegollu@gmail.com",
        data_quality_score=100.0,
        updated_at=now,
        source_primary=SOURCE_NAME,
        mongo_raw_id=raw_doc.id,
    )
    enr = UmkmEnrichmentLog(
        id_log=f"ENR-{run_id}-001-kabupaten_kota",
        id_umkm="kki:golu-rade",
        nama_usaha="Golu Rade",
        field_diperkaya="kabupaten_kota",
        nilai_lama="(kosong)",
        nilai_baru="Kabupaten Sumba Barat Daya",
        sumber_pengaya=SOURCE_NAME,
        metode_matching="Rule-Based Address Prefix Parser",
        confidence_score=0.9,
        action_status="ENRICHED",
        timestamp_enrichment=now,
    )
    tr = TransformResult(
        clean_records=[clean],
        enrichment_logs=[enr],
        rejected_records=[],
        merged_count=0,
        raw_completeness_pct=100.0,
        clean_completeness_pct=100.0,
        phone_validity_pct=100.0,
        avg_dq_score=100.0,
    )
    audit = EtlAuditLog(
        run_id=run_id,
        batch_id=batch_id,
        source_name="KKI Bank Indonesia",
        rows_in=1,
        rows_enriched=1,
        rows_merged=0,
        rows_rejected=0,
        avg_dq_score=100.0,
        latency_ms=100.0,
        throughput_rps=10.0,
        created_at=now,
    )
    snap = DqMetricsSnapshot(
        snapshot_id=f"SNAP-{run_id}",
        batch_id=batch_id,
        raw_completeness_pct=100.0,
        clean_completeness_pct=100.0,
        phone_validity_pct=100.0,
        avg_dq_score=100.0,
        recorded_at=now,
    )
    return [raw_doc], [meta], tr, audit, snap


# ---------------------------------------------------------------------------
# PHASE 4 — MODE ROUTING, PERSISTENCE ORDER & READS
# ---------------------------------------------------------------------------


@pytest.mark.asyncio
async def test_hybrid_store_mode_resolution_sandbox_auto_and_hybrid() -> None:
    # 1. Sandbox mode never probes or calls DB adapters
    sb_facade, sb_mongo, sb_pg = _build_facade("sandbox")
    sb_health = await sb_facade.probe_connections()
    assert sb_facade.active_mode == "sandbox"
    assert sb_health["postgresql"].status == "sandbox"

    raw_docs, meta, tr, audit, snap = _sample_batch_objects()
    await sb_facade.persist_pipeline_batch(raw_docs, meta, tr, audit, snap)
    assert sb_mongo.call_log == []
    assert sb_pg.call_log == []

    # 2. Auto mode resolves to hybrid when both ping OK, falls back to sandbox when PG offline
    auto_facade, _, auto_pg = _build_facade("auto")
    await auto_facade.probe_connections()
    assert auto_facade.active_mode == "hybrid"

    auto_pg.ping_ok = False
    auto_health_fb = await auto_facade.probe_connections()
    assert auto_facade.active_mode == "sandbox"
    assert auto_health_fb["postgresql"].status == "sandbox"

    # 3. Hybrid mode resolves to hybrid
    hyb_facade, _, _ = _build_facade("hybrid")
    hyb_health = await hyb_facade.probe_connections()
    assert hyb_facade.active_mode == "hybrid"
    assert hyb_health["postgresql"].status == "connected"
    assert hyb_health["mongodb"].status == "connected"


@pytest.mark.asyncio
async def test_hybrid_persistence_order_overview_and_umkm_detail() -> None:
    call_log: list[str] = []
    facade, _, _ = _build_facade("hybrid", call_log=call_log)
    await facade.probe_connections()

    raw_docs, meta, tr, audit, snap = _sample_batch_objects()
    await facade.persist_pipeline_batch(raw_docs, meta, tr, audit, snap)

    # Strict write order: 1. Mongo raw -> 2. PostgreSQL clean
    assert call_log == ["mongo.upsert_raw_documents", "postgres.upsert_batch"]

    overview = await facade.get_overview()
    assert overview.storage_mode == "hybrid"
    assert overview.total_clean_umkm == 1
    assert overview.total_raw_documents == 1
    assert overview.avg_dq_score == 100.0
    assert overview.last_batch_id == "BATCH-01"

    detail = await facade.get_umkm_detail("kki:golu-rade")
    assert detail is not None
    assert detail.record.nama_usaha == "Golu Rade"
    assert len(detail.enrichment_history) == 1
    assert detail.raw_provenance is not None
    assert detail.raw_provenance.id == "BATCH-01:kki:golu-rade"


# ---------------------------------------------------------------------------
# PHASE 5 — FAILURE & RETRY SCENARIOS
# ---------------------------------------------------------------------------


@pytest.mark.asyncio
async def test_failure_scenario_a_mongo_fails_propagates_and_skips_postgres() -> None:
    call_log: list[str] = []
    facade, mock_mongo, mock_pg = _build_facade("hybrid", call_log=call_log)
    await facade.probe_connections()

    mock_mongo.fail_on_upsert = PyMongoError("mongo unavailable")
    raw_docs, meta, tr, audit, snap = _sample_batch_objects()

    with pytest.raises(PyMongoError, match="mongo unavailable"):
        await facade.persist_pipeline_batch(raw_docs, meta, tr, audit, snap)

    assert call_log == ["mongo.upsert_raw_documents"]
    assert mock_pg.clean_by_id == {}


@pytest.mark.asyncio
async def test_failure_scenario_b_mongo_succeeds_postgres_fails_non_atomic() -> None:
    call_log: list[str] = []
    facade, mock_mongo, mock_pg = _build_facade("hybrid", call_log=call_log)
    await facade.probe_connections()

    mock_pg.fail_on_upsert = RuntimeError("postgres constraint violation")
    raw_docs, meta, tr, audit, snap = _sample_batch_objects()

    with pytest.raises(RuntimeError, match="postgres constraint violation"):
        await facade.persist_pipeline_batch(raw_docs, meta, tr, audit, snap)

    # Confirm non-atomic split behavior: Mongo retains raw doc while Postgres has none
    assert call_log == ["mongo.upsert_raw_documents", "postgres.upsert_batch"]
    assert "BATCH-01:kki:golu-rade" in mock_mongo.raw_docs_by_id
    assert mock_pg.clean_by_id == {}


@pytest.mark.asyncio
async def test_failure_scenario_c_batch_retry_idempotency_behavior() -> None:
    facade, mock_mongo, mock_pg = _build_facade("hybrid")
    await facade.probe_connections()

    raw_docs, meta, tr, audit, snap = _sample_batch_objects(
        batch_id="BATCH-RETRY", run_id="RUN-RETRY"
    )
    await facade.persist_pipeline_batch(raw_docs, meta, tr, audit, snap)
    await facade.persist_pipeline_batch(raw_docs, meta, tr, audit, snap)

    # raw_umkm_documents & postgres tables remain deduplicated on retry
    assert len(mock_mongo.raw_docs_by_id) == 1
    assert len(mock_pg.clean_by_id) == 1
    assert len(mock_pg.enrichment_logs) == 1
    assert len(mock_pg.audits) == 1
    # source_metadata_logs appends via insert_many on retry (documented non-idempotent path)
    assert len(mock_mongo.metadata_logs) == 2


# ---------------------------------------------------------------------------
# PHASE 6 — KKI PIPELINE END-TO-END COMPATIBILITY WITH MOCKED HYBRID STORE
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


@pytest.mark.asyncio
async def test_kki_pipeline_end_to_end_with_mocked_hybrid_persistence() -> None:
    now_iso = datetime.now(timezone.utc).isoformat()
    scrape_result = {
        "batch_id": "kki-9a",
        "provenance": {
            "source_name": SOURCE_NAME,
            "source_type": SOURCE_TYPE,
            "source_url": CATALOG_URL,
            "scraped_at": now_iso,
        },
        "summary": {"status": "SUCCESS", "total_errors": 0},
        "businesses": [
            {
                "source_id": "kki:golu-rade",
                "business_slug": "golu-rade",
                "raw_data": {
                    "business_name": "Golu Rade",
                    "business_url": f"{BASE_URL}/umkm/golu-rade",
                    "owner_name": "Soleman Wolla Mawo",
                    "category": "Pesona Kopi & Teh Nusantara",
                    "region": "Nusa Tenggara Timur",
                    "address": "Jln. Simpang Pasar Omba Rade, Kab. Sumba Barat Daya",
                    "email": "radegollu@gmail.com",
                    "phone_numbers": ["+6281237409986"],
                    "products": [],
                    "catalog_products": [],
                },
                "normalized_data": {
                    "business_name": "Golu Rade",
                    "email": "radegollu@gmail.com",
                    "primary_phone_e164": "+6281237409986",
                },
                "provenance": {
                    "source_name": SOURCE_NAME,
                    "source_type": SOURCE_TYPE,
                    "source_url": f"{BASE_URL}/umkm/golu-rade",
                    "catalog_url": CATALOG_URL,
                    "scraped_at": now_iso,
                },
            }
        ],
    }

    call_log: list[str] = []
    facade, mock_mongo, mock_pg = _build_facade("hybrid", call_log=call_log)
    await facade.probe_connections()

    adapter = KKIExtractorAdapter(
        delay=0.0,
        max_businesses=5,
        scraper_factory=lambda **_: _FakeScraper(scrape_result),
    )
    transformer = KKIBasicTransformer(
        enricher=KKIEnricher(),
        matcher=KKIFuzzyMatcher(),
        scorer=KKIDataQualityScorer(),
    )
    orchestrator = PipelineOrchestrator(
        store=facade,
        bus=EventBusOrchestrator(
            bootstrap_servers="localhost:9092",
            topic_raw="umkm.raw.events",
            kafka_enabled=False,
        ),
        ws_manager=WebSocketManager(),
        extractor=adapter,
        transformer=transformer,
    )

    response = await orchestrator.execute_micro_batch(
        batch_size=1, source_mode="kki_bi"
    )

    assert call_log == ["mongo.upsert_raw_documents", "postgres.upsert_batch"]
    assert response.audit.rows_in == 1
    assert response.audit.rows_enriched == 2
    assert response.audit.rows_merged == 0
    assert response.audit.avg_dq_score == 100.0
    assert response.snapshot.batch_id == response.audit.batch_id

    # Verify Mongo raw & Postgres clean persisted
    assert len(mock_mongo.raw_docs_by_id) == 1
    saved_raw = next(iter(mock_mongo.raw_docs_by_id.values()))
    assert saved_raw["source_id"] == "kki:golu-rade"
    assert saved_raw["batch_id"] == response.audit.batch_id

    saved_clean = mock_pg.clean_by_id["kki:golu-rade"]
    assert saved_clean.kabupaten_kota == "Kabupaten Sumba Barat Daya"
    assert saved_clean.kategori_sektor == "Kuliner & F&B"
    assert saved_clean.data_quality_score == 100.0

    detail = await facade.get_umkm_detail("kki:golu-rade")
    assert detail is not None
    assert detail.raw_provenance is not None
    assert detail.raw_provenance.batch_id == response.audit.batch_id
