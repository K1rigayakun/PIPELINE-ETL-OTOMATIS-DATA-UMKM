"""API response and request schemas for FastAPI Dashboard, ETL Controls, and Architecture."""

from datetime import datetime
from typing import Any, Literal
from pydantic import BaseModel, Field

from app.schemas.umkm import (
    DqMetricsSnapshot,
    EtlAuditLog,
    RawUmkmDocument,
    RejectedRecord,
    UmkmCleanRecord,
    UmkmEnrichmentLog,
)


class HealthComponent(BaseModel):
    status: Literal["connected", "sandbox", "degraded", "offline"]
    detail: str
    latency_ms: float | None = None


class HealthResponse(BaseModel):
    status: Literal["healthy", "degraded"]
    storage_mode: Literal["hybrid", "sandbox"]
    app_version: str
    timestamp: datetime
    components: dict[str, HealthComponent]


class DashboardOverviewResponse(BaseModel):
    total_clean_umkm: int
    total_raw_documents: int
    avg_dq_score: float
    raw_completeness_pct: float
    dq_delta_vs_raw: float
    enriched_fields_count: int
    rejected_count: int
    merged_count: int
    rejected_and_merged_count: int
    phone_validity_pct: float
    avg_latency_ms: float
    throughput_rps: float
    last_batch_id: str | None = None
    last_updated_at: datetime
    storage_mode: Literal["hybrid", "sandbox"]


class SectorBreakdownItem(BaseModel):
    sector: str
    count: int
    percentage: float
    avg_dq_score: float


class ProvinceBreakdownItem(BaseModel):
    provinsi: str
    count: int
    avg_dq_score: float


class RawSourceItem(BaseModel):
    source_name: str
    document_count: int
    percentage: float


class DashboardSectorsResponse(BaseModel):
    sectors: list[SectorBreakdownItem]
    provinces: list[ProvinceBreakdownItem]
    raw_sources: list[RawSourceItem]
    total_clean: int
    total_raw: int


class LiveLogItem(BaseModel):
    log_id: str
    timestamp: datetime
    id_umkm: str
    nama_usaha: str
    action_description: str
    field_name: str | None = None
    old_value: str | None = None
    new_value: str | None = None
    source_enricher: str
    confidence_score: float | None = None
    status: Literal["ENRICHED", "MERGED", "REJECTED", "CLEAN"]


class UmkmDetailResponse(BaseModel):
    record: UmkmCleanRecord
    enrichment_history: list[UmkmEnrichmentLog]
    raw_provenance: RawUmkmDocument | None = None


class UmkmListResponse(BaseModel):
    items: list[UmkmCleanRecord]
    total: int
    limit: int
    offset: int


class EtlTriggerRequest(BaseModel):
    batch_size: int = Field(default=6, ge=1, le=2000)
    source_mode: Literal["mixed", "kki_bi", "satu_data"] = "mixed"


class EtlSchedulerToggleRequest(BaseModel):
    enabled: bool
    interval_seconds: int | None = Field(default=None, ge=5, le=3600)


class EtlStatusResponse(BaseModel):
    scheduler_enabled: bool
    is_executing: bool
    interval_seconds: int
    next_run_at: datetime | None = None
    total_batches_executed: int
    kafka_mode: Literal["kafka_kraft", "in_memory_bus"]
    kafka_topic_raw: str
    events_published: int
    events_consumed: int
    last_audit: EtlAuditLog | None = None
    stage_states: list[dict[str, str]]


class EtlTriggerResponse(BaseModel):
    message: str
    audit: EtlAuditLog
    snapshot: DqMetricsSnapshot
    new_logs: list[LiveLogItem]


class AuditRunsResponse(BaseModel):
    runs: list[EtlAuditLog]
    rejected_records: list[RejectedRecord]


class ModuleOwnershipItem(BaseModel):
    member_name: str
    nim: str
    role: str
    module_path: str
    status: Literal["completed", "interface_ready"]
    summary: str


class ArchitectureSummaryResponse(BaseModel):
    storage_mode: Literal["hybrid", "sandbox"]
    postgres_tables: list[dict[str, Any]]
    mongo_collections: list[dict[str, Any]]
    team_modules: list[ModuleOwnershipItem]
