"""Pydantic v2 data contracts aligned with PostgreSQL 3NF & MongoDB provenance schemas."""

from datetime import datetime
from typing import Any, Literal
from pydantic import BaseModel, Field


class RawUmkmDocument(BaseModel):
    """Schema matching MongoDB collection `raw_umkm_documents`."""

    id: str = Field(..., alias="_id")
    source_id: str
    source_name: str
    source_url: str
    batch_id: str
    extracted_at: datetime
    raw_payload: dict[str, Any]

    model_config = {"populate_by_name": True}


class SourceMetadataLog(BaseModel):
    """Schema matching MongoDB collection `source_metadata_logs`."""

    batch_id: str
    source_name: str
    source_url: str
    fetched_count: int
    status: Literal["SUCCESS", "PARTIAL", "FAILED"]
    duration_ms: float
    logged_at: datetime


class UmkmCleanRecord(BaseModel):
    """Schema matching PostgreSQL table `umkm_clean`."""

    id_umkm: str
    nama_usaha: str
    nama_pemilik: str
    kategori_sektor: str
    alamat_lengkap: str
    kabupaten_kota: str
    provinsi: str
    nomor_kontak: str | None = None
    email: str | None = None
    latitude: float | None = None
    longitude: float | None = None
    status_kurasi_bi: str = "Terverifikasi"
    data_quality_score: float = Field(..., ge=0, le=100)
    updated_at: datetime
    source_primary: str = "Bank Indonesia - Karya Kreatif Indonesia"
    mongo_raw_id: str | None = None


class UmkmEnrichmentLog(BaseModel):
    """Schema matching PostgreSQL table `umkm_enrichment_log`."""

    id_log: str
    id_umkm: str
    nama_usaha: str = ""
    field_diperkaya: str
    nilai_lama: str
    nilai_baru: str
    sumber_pengaya: str
    metode_matching: str
    confidence_score: float = Field(..., ge=0.0, le=1.0)
    action_status: Literal["ENRICHED", "MERGED", "CLEAN"] = "ENRICHED"
    timestamp_enrichment: datetime


class EtlAuditLog(BaseModel):
    """Schema matching PostgreSQL table `etl_audit_log`."""

    run_id: str
    batch_id: str
    source_name: str
    rows_in: int
    rows_enriched: int
    rows_merged: int
    rows_rejected: int
    avg_dq_score: float
    latency_ms: float = 0.0
    throughput_rps: float = 0.0
    created_at: datetime


class RejectedRecord(BaseModel):
    """Schema matching PostgreSQL table `rejected_records`."""

    reject_id: str
    run_id: str
    source_id: str
    nama_usaha: str
    raw_reason: str
    failed_rule: str
    created_at: datetime


class DqMetricsSnapshot(BaseModel):
    """Schema matching PostgreSQL table `dq_metrics_snapshot`."""

    snapshot_id: str
    batch_id: str
    raw_completeness_pct: float
    clean_completeness_pct: float
    phone_validity_pct: float
    avg_dq_score: float
    recorded_at: datetime


class TransformResult(BaseModel):
    """Unified output emitted by TransformPort for clean/enrichment/rejected persistence."""

    clean_records: list[UmkmCleanRecord] = Field(default_factory=list)
    enrichment_logs: list[UmkmEnrichmentLog] = Field(default_factory=list)
    rejected_records: list[RejectedRecord] = Field(default_factory=list)
    merged_count: int = 0
    raw_completeness_pct: float = 0.0
    clean_completeness_pct: float = 0.0
    phone_validity_pct: float = 0.0
    avg_dq_score: float = 0.0
