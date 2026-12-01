"""Hexagonal Architecture Ports (Interface Contracts) designed by Backend & ETL Lead (Lead Architect).

Teammates plug their concrete implementations from `modules/postgres`, `modules/mongodb`,
`modules/streaming`, and `modules/qa` into these exact protocols without changing
FastAPI routes, the ETL orchestrator, or the Next.js dashboard.
"""

from typing import Protocol, runtime_checkable

from app.schemas.dashboard import (
    DashboardOverviewResponse,
    DashboardSectorsResponse,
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
    UmkmEnrichmentLog,
)


@runtime_checkable
class ExtractorPort(Protocol):
    """Port for M. Fikri Ramadhan Sembiring (modules/streaming): Public data connectors."""

    async def extract_batch(
        self, batch_id: str, batch_size: int = 6, source_mode: str = "mixed"
    ) -> tuple[list[RawUmkmDocument], list[SourceMetadataLog]]:
        """Extract raw UMKM records wrapped with provenance metadata."""
        ...


@runtime_checkable
class TransformPort(Protocol):
    """Port for M. Fikri Ramadhan Sembiring (modules/streaming): Cleansing, Fuzzy Match & DQ Score."""

    async def transform_batch(
        self,
        run_id: str,
        batch_id: str,
        raw_docs: list[RawUmkmDocument],
        existing_clean: list[UmkmCleanRecord],
    ) -> TransformResult:
        """Transform raw documents into golden records, enrichment logs, and rejected entries."""
        ...


@runtime_checkable
class MongoRawPort(Protocol):
    """Port for Tegar Madya Shafwan (modules/mongodb): Raw NoSQL Data Lake & Provenance."""

    async def upsert_raw_documents(
        self, docs: list[RawUmkmDocument], metadata_logs: list[SourceMetadataLog]
    ) -> int:
        """Idempotently store raw documents with provenance in MongoDB."""
        ...

    async def get_raw_document(self, doc_id: str) -> RawUmkmDocument | None:
        """Fetch raw provenance document by _id or source_id."""
        ...

    async def count_documents(self) -> int:
        """Count total raw documents stored in MongoDB."""
        ...


@runtime_checkable
class PostgresWarehousePort(Protocol):
    """Port for Reza Pahlepi (modules/postgres): 3NF Clean Warehouse & Audit Logs."""

    async def upsert_clean_batch(
        self,
        audit: EtlAuditLog,
        snapshot: DqMetricsSnapshot,
        clean_records: list[UmkmCleanRecord],
        enrichment_logs: list[UmkmEnrichmentLog],
        rejected_records: list[RejectedRecord],
    ) -> None:
        """Idempotently load clean records (ON CONFLICT DO UPDATE) and audit metrics."""
        ...


@runtime_checkable
class HybridStorePort(Protocol):
    """Unified read/write gateway consumed by FastAPI & ETL Orchestrator."""

    @property
    def active_mode(self) -> str: ...

    async def get_overview(self) -> DashboardOverviewResponse: ...
    async def get_trends(self, limit: int = 12) -> list[DqMetricsSnapshot]: ...
    async def get_sectors(self) -> DashboardSectorsResponse: ...
    async def get_live_logs(
        self, status: str = "ALL", search: str = "", limit: int = 50
    ) -> list[LiveLogItem]: ...
    async def list_umkm(
        self, search: str = "", sector: str = "", province: str = "", min_dq: float = 0.0, limit: int = 50, offset: int = 0
    ) -> UmkmListResponse: ...
    async def get_umkm_detail(self, id_umkm: str) -> UmkmDetailResponse | None: ...
    async def get_audit_runs(self, limit: int = 20) -> tuple[list[EtlAuditLog], list[RejectedRecord]]: ...
    async def list_all_clean_records(self) -> list[UmkmCleanRecord]: ...
    async def persist_pipeline_batch(
        self,
        raw_docs: list[RawUmkmDocument],
        metadata_logs: list[SourceMetadataLog],
        transform_result: TransformResult,
        audit: EtlAuditLog,
        snapshot: DqMetricsSnapshot,
    ) -> None: ...


@runtime_checkable
class ReconciliationPort(Protocol):
    """Port for Habil Rizky Tazir (modules/qa): Cross-DB Reconciliation & Backup Verification."""

    async def reconcile_counts(self) -> dict[str, int]:
        """Verify MongoDB raw documents match PostgreSQL clean + merged + rejected counts."""
        ...
