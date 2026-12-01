"""ETL Pipeline Orchestrator coordinating Extract -> Kafka -> Raw NoSQL -> Transform -> Clean RDBMS -> WS Broadcast."""

from __future__ import annotations

import asyncio
import time
from datetime import datetime, timedelta, timezone

from app.core.contracts import ExtractorPort, TransformPort
from app.orchestrator.kafka_bus import EventBusOrchestrator
from app.realtime.ws_manager import WebSocketManager
from app.repositories.hybrid_store import HybridStoreFacade
from app.schemas.dashboard import EtlTriggerResponse, LiveLogItem
from app.schemas.umkm import DqMetricsSnapshot, EtlAuditLog

WIB = timezone(timedelta(hours=7))


class PipelineOrchestrator:
    """Core ETL orchestration engine owned by Backend & ETL Lead (Backend & ETL Architecture Lead)."""

    def __init__(
        self,
        store: HybridStoreFacade,
        bus: EventBusOrchestrator,
        ws_manager: WebSocketManager,
        extractor: ExtractorPort,
        transformer: TransformPort,
    ) -> None:
        self.store = store
        self.bus = bus
        self.ws_manager = ws_manager
        self.extractor = extractor
        self.transformer = transformer
        self._run_lock = asyncio.Lock()
        self.is_executing = False
        self.total_batches_executed = 0
        self.last_audit: EtlAuditLog | None = None
        self.stage_states: list[dict[str, str]] = [
            {"stage": "1. Extract & Provenance", "status": "idle"},
            {"stage": "2. Kafka Micro-Batch Bus", "status": "idle"},
            {"stage": "3. MongoDB Raw Store", "status": "idle"},
            {"stage": "4. Transform & DQ Audit", "status": "idle"},
            {"stage": "5. PostgreSQL UPSERT & Broadcast", "status": "idle"},
        ]

    def _set_stage(self, index: int, status: str) -> None:
        if 0 <= index < len(self.stage_states):
            self.stage_states[index]["status"] = status

    async def execute_micro_batch(
        self, batch_size: int = 6, source_mode: str = "mixed"
    ) -> EtlTriggerResponse:
        async with self._run_lock:
            self.is_executing = True
            start_ts = time.perf_counter()
            now = datetime.now(WIB)
            self.total_batches_executed += 1
            seq = self.total_batches_executed + 6
            batch_id = f"BATCH-{now.strftime('%Y%m%d%H%M%S')}-{seq:02d}"
            run_id = f"RUN-{seq:03d}-{now.strftime('%H%M%S')}"

            try:
                # Stage 1: Extract & Provenance Wrapping
                self._set_stage(0, "running")
                raw_docs, metadata_logs = await self.extractor.extract_batch(
                    batch_id=batch_id, batch_size=batch_size, source_mode=source_mode
                )
                self._set_stage(0, "completed")

                # Stage 2: Publish & Consume via Kafka KRaft / In-Memory Bus
                self._set_stage(1, "running")
                consumed_docs = await self.bus.publish_and_consume_batch(raw_docs)
                self._set_stage(1, "completed")

                # Stage 3 & 4: Transform, Fuzzy Match, E.164, Deduplicate, Compute DQ Score
                self._set_stage(2, "running")
                self._set_stage(3, "running")
                existing_clean = await self.store.list_all_clean_records()
                transform_result = await self.transformer.transform_batch(
                    run_id=run_id,
                    batch_id=batch_id,
                    raw_docs=consumed_docs,
                    existing_clean=existing_clean,
                )
                self._set_stage(2, "completed")
                self._set_stage(3, "completed")

                # Stage 5: Hybrid Persistence (MongoDB Raw + PostgreSQL Clean + Audit/Snapshot)
                self._set_stage(4, "running")
                elapsed_ms = max(12.0, round((time.perf_counter() - start_ts) * 1000, 1))
                throughput_rps = round((len(consumed_docs) / (elapsed_ms / 1000.0)), 1)

                audit = EtlAuditLog(
                    run_id=run_id,
                    batch_id=batch_id,
                    source_name=(
                        "KKI Bank Indonesia"
                        if source_mode == "kki_bi"
                        else ("Portal Satu Data" if source_mode == "satu_data" else "KKI BI + Satu Data Indonesia")
                    ),
                    rows_in=len(consumed_docs),
                    rows_enriched=len(transform_result.enrichment_logs),
                    rows_merged=transform_result.merged_count,
                    rows_rejected=len(transform_result.rejected_records),
                    avg_dq_score=transform_result.avg_dq_score,
                    latency_ms=elapsed_ms,
                    throughput_rps=throughput_rps,
                    created_at=now,
                )

                snapshot = DqMetricsSnapshot(
                    snapshot_id=f"SNAP-{seq:03d}-{now.strftime('%H%M%S')}",
                    batch_id=batch_id,
                    raw_completeness_pct=transform_result.raw_completeness_pct,
                    clean_completeness_pct=transform_result.clean_completeness_pct,
                    phone_validity_pct=transform_result.phone_validity_pct,
                    avg_dq_score=transform_result.avg_dq_score,
                    recorded_at=now,
                )

                await self.store.persist_pipeline_batch(
                    raw_docs=consumed_docs,
                    metadata_logs=metadata_logs,
                    transform_result=transform_result,
                    audit=audit,
                    snapshot=snapshot,
                )
                self.last_audit = audit
                self._set_stage(4, "completed")

                new_logs: list[LiveLogItem] = []
                for log in transform_result.enrichment_logs:
                    new_logs.append(
                        LiveLogItem(
                            log_id=log.id_log,
                            timestamp=log.timestamp_enrichment,
                            id_umkm=log.id_umkm,
                            nama_usaha=log.nama_usaha,
                            action_description=f"{log.field_diperkaya}: {log.nilai_baru} ({log.metode_matching})",
                            field_name=log.field_diperkaya,
                            old_value=log.nilai_lama,
                            new_value=log.nilai_baru,
                            source_enricher=log.sumber_pengaya,
                            confidence_score=log.confidence_score,
                            status=log.action_status,
                        )
                    )
                for rej in transform_result.rejected_records:
                    new_logs.append(
                        LiveLogItem(
                            log_id=rej.reject_id,
                            timestamp=rej.created_at,
                            id_umkm=rej.source_id,
                            nama_usaha=rej.nama_usaha,
                            action_description=f"{rej.raw_reason} [{rej.failed_rule}]",
                            field_name="validation_gate",
                            old_value="invalid/missing",
                            new_value="REJECTED",
                            source_enricher="Quality Auditor",
                            confidence_score=None,
                            status="REJECTED",
                        )
                    )

                overview = await self.store.get_overview()
                await self.ws_manager.broadcast_json(
                    {
                        "event": "batch_completed",
                        "timestamp": now.isoformat(),
                        "audit": audit.model_dump(mode="json"),
                        "snapshot": snapshot.model_dump(mode="json"),
                        "overview": overview.model_dump(mode="json"),
                        "new_logs": [item.model_dump(mode="json") for item in new_logs[:100]],
                    }
                )

                return EtlTriggerResponse(
                    message=f"Micro-batch {batch_id} selesai diproses ({len(consumed_docs)} record)",
                    audit=audit,
                    snapshot=snapshot,
                    new_logs=new_logs[:100],
                )
            finally:
                self.is_executing = False
