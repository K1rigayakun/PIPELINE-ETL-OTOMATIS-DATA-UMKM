"""Konfigurasi koneksi dan kontrak skema untuk Modul PostgreSQL 16 (umkm_warehouse).

Selaras dengan `.env.example`, `docker-compose.yml`, `backend/app/repositories/postgres_adapter.py`,
dan `modules/qa/config.py`.
"""

from __future__ import annotations

import os
from dataclasses import dataclass, field
from pathlib import Path


POSTGRES_MODULE_DIR = Path(__file__).resolve().parent
REPO_ROOT = POSTGRES_MODULE_DIR.parent.parent


def _load_dotenv(env_path: Path) -> None:
    if not env_path.exists():
        return
    for raw_line in env_path.read_text(encoding="utf-8").splitlines():
        line = raw_line.strip()
        if not line or line.startswith("#") or "=" not in line:
            continue
        key, value = line.split("=", 1)
        key = key.strip()
        value = value.strip().strip('"').strip("'")
        if key and key not in os.environ:
            os.environ[key] = value


_load_dotenv(REPO_ROOT / ".env")


REQUIRED_TABLES: tuple[str, ...] = (
    "umkm_clean",
    "umkm_enrichment_log",
    "etl_audit_log",
    "rejected_records",
    "dq_metrics_snapshot",
)

REQUIRED_INDEXES: tuple[str, ...] = (
    "idx_umkm_clean_kategori_sektor",
    "idx_umkm_clean_wilayah",
    "idx_umkm_clean_nomor_kontak",
    "idx_umkm_clean_dq_score",
    "idx_umkm_clean_updated_at",
    "idx_enrichment_log_id_umkm",
    "idx_enrichment_log_timestamp",
    "idx_etl_audit_log_created_at",
    "idx_etl_audit_log_batch_id",
    "idx_rejected_records_run_id",
    "idx_rejected_records_failed_rule",
    "idx_rejected_records_created_at",
    "idx_dq_metrics_snapshot_recorded_at",
    "idx_dq_metrics_snapshot_batch_id",
)

REQUIRED_VIEWS: tuple[str, ...] = (
    "vw_dashboard_kpi_overview",
    "vw_dashboard_dq_trends",
    "vw_dashboard_sector_distribution",
    "vw_dashboard_province_distribution",
    "vw_dashboard_live_stream_logs",
    "vw_reconciliation_summary",
)

REQUIRED_FUNCTIONS: tuple[str, ...] = (
    "fn_upsert_umkm_clean",
    "fn_upsert_etl_audit_log",
    "fn_insert_enrichment_log_idempotent",
    "fn_insert_rejected_record_idempotent",
    "fn_upsert_dq_metrics_snapshot",
    "fn_upsert_umkm_batch_jsonb",
)


@dataclass
class PostgresSettings:
    """Konfigurasi runtime untuk PostgreSQL 16 Warehouse."""

    host: str = field(default_factory=lambda: os.getenv("POSTGRES_HOST", "localhost"))
    port: int = field(default_factory=lambda: int(os.getenv("POSTGRES_PORT", "5432")))
    database: str = field(default_factory=lambda: os.getenv("POSTGRES_DB", "umkm_warehouse"))
    user: str = field(default_factory=lambda: os.getenv("POSTGRES_USER", "umkm_admin"))
    password: str = field(
        default_factory=lambda: os.getenv("POSTGRES_PASSWORD", "umkm_secret_password")
    )
    dsn_env: str = field(default_factory=lambda: os.getenv("POSTGRES_DSN", ""))
    container_name: str = field(
        default_factory=lambda: os.getenv("POSTGRES_CONTAINER", "umkm-postgres")
    )
    backup_dir: Path = field(default_factory=lambda: REPO_ROOT / "backups")

    @property
    def dsn(self) -> str:
        if self.dsn_env:
            return self.dsn_env
        return f"postgresql://{self.user}:{self.password}@{self.host}:{self.port}/{self.database}"


def get_postgres_settings() -> PostgresSettings:
    return PostgresSettings()
