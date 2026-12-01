"""Konfigurasi koneksi dan kontrak skema untuk Modul PostgreSQL 16 (umkm_warehouse).

Selaras dengan `.env.example`, `docker-compose.yml`, `backend/app/repositories/postgres_adapter.py`,
dan `modules/qa/config.py`.
"""

from __future__ import annotations

import os
import re
from dataclasses import dataclass, field
from pathlib import Path
from typing import Any
from urllib.parse import parse_qsl, urlencode, urlparse, urlunparse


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


_SCHEMA_IDENT_RE = re.compile(r"^[a-z_][a-z0-9_]{0,62}$")


def validate_schema_name(schema: str) -> str:
    """Validate PostgreSQL identifier for safe schema isolation (`public` or `umkm_warehouse`)."""
    cleaned = (schema or "public").strip().lower()
    if not _SCHEMA_IDENT_RE.match(cleaned):
        raise ValueError(f"Nama schema PostgreSQL tidak valid: {schema!r}")
    return cleaned


def is_cloud_postgres_dsn(dsn: str) -> bool:
    """Detect whether DSN targets Supabase or remote TLS PostgreSQL."""
    lower = (dsn or "").lower()
    if "supabase." in lower or "sslmode=require" in lower or ":6543" in lower:
        return True
    parsed = urlparse(dsn or "")
    host = (parsed.hostname or "").lower()
    return bool(host) and host not in {"localhost", "127.0.0.1", "postgres", "host.docker.internal", "::1"}


def normalize_postgres_dsn(dsn: str) -> str:
    """Append `sslmode=require` automatically when targeting Supabase Cloud."""
    raw = (dsn or "").strip()
    if not raw:
        return raw
    parsed = urlparse(raw)
    host = (parsed.hostname or "").lower()
    if "supabase." in host:
        qs = dict(parse_qsl(parsed.query, keep_blank_values=True))
        if "sslmode" not in qs:
            qs["sslmode"] = "require"
            parsed = parsed._replace(query=urlencode(qs))
            return urlunparse(parsed)
    return raw


def open_pg_connection(
    dsn: str,
    schema: str = "public",
    *,
    row_factory: Any = None,
    connect_timeout: int | None = None,
):
    """Open a psycopg3 connection compatible with local PostgreSQL and Supabase PgBouncer poolers."""
    import psycopg

    norm_dsn = normalize_postgres_dsn(dsn)
    cloud = is_cloud_postgres_dsn(norm_dsn)
    timeout = connect_timeout if connect_timeout is not None else (10 if cloud else 3)
    kwargs: dict[str, Any] = {
        "connect_timeout": timeout,
        "prepare_threshold": None if cloud else 5,
    }
    if row_factory is not None:
        kwargs["row_factory"] = row_factory
    conn = psycopg.connect(norm_dsn, **kwargs)
    safe_schema = validate_schema_name(schema)
    if safe_schema != "public":
        with conn.cursor() as cur:
            cur.execute(f"SET search_path TO {safe_schema}, public")
    return conn


@dataclass
class PostgresSettings:
    """Konfigurasi runtime untuk PostgreSQL 16 / Supabase Warehouse."""

    host: str = field(default_factory=lambda: os.getenv("POSTGRES_HOST", "localhost"))
    port: int = field(default_factory=lambda: int(os.getenv("POSTGRES_PORT", "5432")))
    database: str = field(default_factory=lambda: os.getenv("POSTGRES_DB", "umkm_warehouse"))
    user: str = field(default_factory=lambda: os.getenv("POSTGRES_USER", "umkm_admin"))
    password: str = field(
        default_factory=lambda: os.getenv("POSTGRES_PASSWORD", "umkm_secret_password")
    )
    schema: str = field(default_factory=lambda: validate_schema_name(os.getenv("POSTGRES_SCHEMA", "public")))
    dsn_env: str = field(
        default_factory=lambda: (
            os.getenv("POSTGRES_DSN", "").strip()
            or os.getenv("SUPABASE_DB_URL", "").strip()
            or os.getenv("DATABASE_URL", "").strip()
        )
    )
    container_name: str = field(
        default_factory=lambda: os.getenv("POSTGRES_CONTAINER", "umkm-postgres")
    )
    backup_dir: Path = field(default_factory=lambda: REPO_ROOT / "backups")

    @property
    def dsn(self) -> str:
        if self.dsn_env:
            return normalize_postgres_dsn(self.dsn_env)
        return f"postgresql://{self.user}:{self.password}@{self.host}:{self.port}/{self.database}"


def get_postgres_settings() -> PostgresSettings:
    return PostgresSettings()
