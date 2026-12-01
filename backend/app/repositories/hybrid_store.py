"""Hybrid Store Facade bridging PostgreSQL 16 + MongoDB 7 with seamless Sandbox fallback."""

from __future__ import annotations

import asyncio
from datetime import datetime, timedelta, timezone

from app.core.config import Settings
from app.repositories.mongo_adapter import MongoAdapter
from app.repositories.postgres_adapter import PostgresAdapter
from app.repositories.sandbox_store import SandboxHybridStore
from app.schemas.dashboard import (
    DashboardOverviewResponse,
    DashboardSectorsResponse,
    HealthComponent,
    LiveLogItem,
    UmkmDetailResponse,
    UmkmListResponse,
)
from app.schemas.umkm import (
    DqMetricsSnapshot,
    EtlAuditLog,
    RawUmkmDocument,
    RejectedRecord,
    SourceMetadataLog,
    TransformResult,
    UmkmCleanRecord,
)

WIB = timezone(timedelta(hours=7))


class HybridStoreFacade:
    """Unified Hybrid Repository consumed by FastAPI routes and ETL Orchestrator."""

    def __init__(self, settings: Settings) -> None:
        self.settings = settings
        self.postgres = PostgresAdapter(
            settings.effective_postgres_dsn,
            schema=settings.effective_postgres_schema,
        )
        self.mongo = MongoAdapter(settings.mongo_uri, settings.mongo_db)
        self.sandbox = SandboxHybridStore()
        self._resolved_mode: str = "sandbox"
        self._last_probe_details: dict[str, HealthComponent] = {}
        self._last_latency_ms: float = 1240.0
        self._last_throughput_rps: float = 56.0

    @property
    def active_mode(self) -> str:
        return self._resolved_mode

    def ensure_cloud_schemas(self) -> dict[str, object]:
        """Idempotently initialize Supabase/PostgreSQL schema and MongoDB validators/indexes."""
        from modules.postgres.config import PostgresSettings, is_cloud_postgres_dsn
        from modules.postgres.warehouse_port import PostgresWarehouseService

        pg_info: dict[str, object] = {"executed": [], "skipped": True}
        pg_ok, _, _ = self.postgres.ping_and_verify_schema()
        if not pg_ok:
            dsn = self.settings.effective_postgres_dsn
            pg_settings = PostgresSettings(
                dsn_env=dsn,
                schema=self.settings.effective_postgres_schema,
            )
            svc = PostgresWarehouseService(
                dsn=dsn,
                settings=pg_settings,
                schema=self.settings.effective_postgres_schema,
            )
            executed = svc.apply_sql_scripts()
            pg_info = {"executed": executed, "skipped": False, "schema": svc.schema}

        mg_info: dict[str, object] = {"skipped": True}
        mg_ok, mg_msg, _ = self.mongo.ping()
        if mg_ok and ("siap inisialisasi" in mg_msg or self.settings.auto_init_schema):
            try:
                mg_info = self.mongo.ensure_initialized()
            except Exception as exc:
                mg_info = {"error": f"{type(exc).__name__}: {exc}"}

        return {
            "postgres": pg_info,
            "mongodb": mg_info,
            "is_cloud_pg": is_cloud_postgres_dsn(self.settings.effective_postgres_dsn),
        }

    async def probe_connections(self) -> dict[str, HealthComponent]:
        if self.settings.storage_mode == "sandbox":
            self._resolved_mode = "sandbox"
            self._last_probe_details = {
                "postgresql": HealthComponent(
                    status="sandbox",
                    detail="Mode sandbox aktif; PostgreSQL 16 siap disambungkan via STORAGE_MODE=auto|hybrid",
                ),
                "mongodb": HealthComponent(
                    status="sandbox",
                    detail="Mode sandbox aktif; MongoDB 7 siap disambungkan via STORAGE_MODE=auto|hybrid",
                ),
            }
            return self._last_probe_details

        (pg_ok, pg_msg, pg_ms), (mg_ok, mg_msg, mg_ms) = await asyncio.gather(
            asyncio.to_thread(self.postgres.ping_and_verify_schema),
            asyncio.to_thread(self.mongo.ping),
        )

        if pg_ok and mg_ok:
            self._resolved_mode = "hybrid"
        elif self.settings.storage_mode == "hybrid":
            self._resolved_mode = "hybrid"
        else:
            self._resolved_mode = "sandbox"

        self._last_probe_details = {
            "postgresql": HealthComponent(
                status="connected" if pg_ok else ("offline" if self.settings.storage_mode == "hybrid" else "sandbox"),
                detail=pg_msg if pg_ok else f"{pg_msg} (fallback ke Sandbox Hybrid Store)",
                latency_ms=pg_ms,
            ),
            "mongodb": HealthComponent(
                status="connected" if mg_ok else ("offline" if self.settings.storage_mode == "hybrid" else "sandbox"),
                detail=mg_msg if mg_ok else f"{mg_msg} (fallback ke Sandbox Hybrid Store)",
                latency_ms=mg_ms,
            ),
        }
        return self._last_probe_details

    async def get_overview(self) -> DashboardOverviewResponse:
        if self._resolved_mode == "sandbox":
            return await self.sandbox.get_overview()

        pg_data = await asyncio.to_thread(self.postgres.fetch_overview_metrics)
        _, total_raw = await asyncio.to_thread(self.mongo.aggregate_sources)

        total_clean = int(pg_data["clean"]["total_clean"])
        avg_dq = float(pg_data["clean"]["avg_dq"])
        snap = pg_data["snapshot"]
        audit = pg_data["audit"]
        raw_comp = float(snap["raw_completeness_pct"]) if snap else 75.0
        phone_valid = float(snap["phone_validity_pct"]) if snap else 95.0
        merged_count = int(pg_data["merged"])
        rejected_count = int(pg_data["rejected"])

        return DashboardOverviewResponse(
            total_clean_umkm=total_clean,
            total_raw_documents=total_raw,
            avg_dq_score=round(avg_dq, 1),
            raw_completeness_pct=round(raw_comp, 1),
            dq_delta_vs_raw=round(avg_dq - raw_comp, 1),
            enriched_fields_count=int(pg_data["enriched"]),
            rejected_count=rejected_count,
            merged_count=merged_count,
            rejected_and_merged_count=rejected_count + merged_count,
            phone_validity_pct=round(phone_valid, 1),
            avg_latency_ms=round(self._last_latency_ms, 1),
            throughput_rps=round(self._last_throughput_rps, 1),
            last_batch_id=audit["batch_id"] if audit else None,
            last_updated_at=datetime.now(WIB),
            storage_mode="hybrid",
        )

    async def get_trends(self, limit: int = 12) -> list[DqMetricsSnapshot]:
        if self._resolved_mode == "sandbox":
            return await self.sandbox.get_trends(limit)
        return await asyncio.to_thread(self.postgres.fetch_trends, limit)

    async def get_sectors(self) -> DashboardSectorsResponse:
        if self._resolved_mode == "sandbox":
            return await self.sandbox.get_sectors()
        sectors, provinces, total_clean = await asyncio.to_thread(
            self.postgres.fetch_sectors_and_provinces
        )
        raw_sources, total_raw = await asyncio.to_thread(self.mongo.aggregate_sources)
        return DashboardSectorsResponse(
            sectors=sectors,
            provinces=provinces,
            raw_sources=raw_sources,
            total_clean=total_clean,
            total_raw=total_raw,
        )

    async def get_live_logs(
        self, status: str = "ALL", search: str = "", limit: int = 50
    ) -> list[LiveLogItem]:
        if self._resolved_mode == "sandbox":
            return await self.sandbox.get_live_logs(status, search, limit)
        return await asyncio.to_thread(self.postgres.fetch_live_logs, status, search, limit)

    async def list_umkm(
        self,
        search: str = "",
        sector: str = "",
        province: str = "",
        min_dq: float = 0.0,
        limit: int = 50,
        offset: int = 0,
    ) -> UmkmListResponse:
        if self._resolved_mode == "sandbox":
            return await self.sandbox.list_umkm(search, sector, province, min_dq, limit, offset)
        return await asyncio.to_thread(
            self.postgres.list_umkm, search, sector, province, min_dq, limit, offset
        )

    async def get_umkm_detail(self, id_umkm: str) -> UmkmDetailResponse | None:
        if self._resolved_mode == "sandbox":
            return await self.sandbox.get_umkm_detail(id_umkm)
        rec, hist = await asyncio.to_thread(self.postgres.fetch_umkm_by_id, id_umkm)
        if not rec:
            return None
        raw_doc = await asyncio.to_thread(self.mongo.get_raw_by_source_id, id_umkm)
        return UmkmDetailResponse(record=rec, enrichment_history=hist, raw_provenance=raw_doc)

    async def get_audit_runs(self, limit: int = 20) -> tuple[list[EtlAuditLog], list[RejectedRecord]]:
        if self._resolved_mode == "sandbox":
            return await self.sandbox.get_audit_runs(limit)
        return await asyncio.to_thread(self.postgres.fetch_audit_runs, limit)

    async def list_all_clean_records(self) -> list[UmkmCleanRecord]:
        if self._resolved_mode == "sandbox":
            return await self.sandbox.list_all_clean_records()
        return await asyncio.to_thread(self.postgres.list_all_clean)

    async def persist_pipeline_batch(
        self,
        raw_docs: list[RawUmkmDocument],
        metadata_logs: list[SourceMetadataLog],
        transform_result: TransformResult,
        audit: EtlAuditLog,
        snapshot: DqMetricsSnapshot,
    ) -> None:
        self._last_latency_ms = audit.latency_ms
        self._last_throughput_rps = audit.throughput_rps
        if self._resolved_mode == "sandbox":
            await self.sandbox.persist_pipeline_batch(
                raw_docs, metadata_logs, transform_result, audit, snapshot
            )
            return

        await asyncio.to_thread(self.mongo.upsert_raw_documents, raw_docs, metadata_logs)
        await asyncio.to_thread(self.postgres.upsert_batch, transform_result, audit, snapshot)
