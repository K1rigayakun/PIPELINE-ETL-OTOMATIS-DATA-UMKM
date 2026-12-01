"""Konfigurasi terpusat modul QA, Rekonsiliasi Lintas DB, dan Verifikasi Restore ZIP.

Selaras 100% dengan:
- `.env.example` & `docker-compose.yml` (container `umkm-postgres`, `umkm-mongodb`)
- `backend/app/core/contracts.py` & `backend/app/schemas/umkm.py`
- `docs/api-contracts.md` (`/api/v1/...`)
- Proposal Capstone Project MSBD Bagian B, D, E, dan G
"""

from __future__ import annotations

import os
from dataclasses import dataclass, field
from pathlib import Path
from typing import Dict, List


QA_DIR = Path(__file__).resolve().parent
REPO_ROOT = QA_DIR.parent.parent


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


from modules.postgres.config import normalize_postgres_dsn, validate_schema_name


@dataclass
class QASettings:
    """Konfigurasi runtime untuk QA, Rekonsiliasi, dan Verifikasi Restore."""

    # Koneksi PostgreSQL 16 / Supabase (mengikuti .env.example & docker-compose.yml)
    postgres_host: str = field(default_factory=lambda: os.getenv("POSTGRES_HOST", "localhost"))
    postgres_port: int = field(default_factory=lambda: int(os.getenv("POSTGRES_PORT", "5432")))
    postgres_db: str = field(default_factory=lambda: os.getenv("POSTGRES_DB", "umkm_warehouse"))
    postgres_user: str = field(default_factory=lambda: os.getenv("POSTGRES_USER", "umkm_admin"))
    postgres_password: str = field(
        default_factory=lambda: os.getenv("POSTGRES_PASSWORD", "umkm_secret_password")
    )
    postgres_schema: str = field(
        default_factory=lambda: validate_schema_name(os.getenv("POSTGRES_SCHEMA", "public"))
    )
    postgres_dsn_env: str = field(
        default_factory=lambda: (
            os.getenv("POSTGRES_DSN", "").strip()
            or os.getenv("SUPABASE_DB_URL", "").strip()
            or os.getenv("DATABASE_URL", "").strip()
        )
    )
    postgres_container: str = field(
        default_factory=lambda: os.getenv("POSTGRES_CONTAINER", "umkm-postgres")
    )

    # Koneksi MongoDB 7 (mengikuti .env.example & docker-compose.yml)
    mongo_uri: str = field(default_factory=lambda: os.getenv("MONGO_URI", "mongodb://localhost:27017"))
    mongo_db: str = field(default_factory=lambda: os.getenv("MONGO_DB", "umkm_datalake"))
    mongo_container: str = field(
        default_factory=lambda: os.getenv("MONGO_CONTAINER", "umkm-mongodb")
    )

    # Backend FastAPI (mengikuti docs/api-contracts.md)
    api_base_url: str = field(
        default_factory=lambda: os.getenv("NEXT_PUBLIC_API_BASE_URL", "http://localhost:8000")
    )

    # Target Evaluasi (Proposal Bagian B & G)
    target_scale_min: int = 500
    target_scale_max: int = 1500
    target_completeness_pct: float = 95.0
    target_avg_dq_score: float = 90.0
    target_e2e_latency_sec: float = 5.0
    target_throughput_rps: float = 50.0
    target_dashboard_query_sec: float = 1.0
    target_min_fuzzy_score: float = 0.65

    # Direktori Output Modul QA
    report_dir: Path = field(default_factory=lambda: QA_DIR / "reports")
    fixture_dir: Path = field(default_factory=lambda: QA_DIR / ".qa_fixture")

    @property
    def postgres_dsn(self) -> str:
        if self.postgres_dsn_env:
            return normalize_postgres_dsn(self.postgres_dsn_env)
        return (
            f"postgresql://{self.postgres_user}:{self.postgres_password}"
            f"@{self.postgres_host}:{self.postgres_port}/{self.postgres_db}"
        )


# Kontrak 5 tabel PostgreSQL 16 (Proposal Bagian D & backend/app/repositories/postgres_adapter.py)
POSTGRES_SCHEMA_CONTRACT: Dict[str, List[str]] = {
    "umkm_clean": [
        "id_umkm",
        "nama_usaha",
        "nama_pemilik",
        "kategori_sektor",
        "alamat_lengkap",
        "kabupaten_kota",
        "provinsi",
        "nomor_kontak",
        "email",
        "latitude",
        "longitude",
        "status_kurasi_bi",
        "data_quality_score",
        "updated_at",
    ],
    "umkm_enrichment_log": [
        "id_log",
        "id_umkm",
        "field_diperkaya",
        "nilai_lama",
        "nilai_baru",
        "sumber_pengaya",
        "metode_matching",
        "confidence_score",
        "timestamp_enrichment",
    ],
    "etl_audit_log": [
        "run_id",
        "batch_id",
        "source_name",
        "rows_in",
        "rows_enriched",
        "rows_merged",
        "rows_rejected",
        "avg_dq_score",
        "created_at",
    ],
    "rejected_records": [
        "reject_id",
        "run_id",
        "source_id",
        "nama_usaha",
        "raw_reason",
        "failed_rule",
        "created_at",
    ],
    "dq_metrics_snapshot": [
        "snapshot_id",
        "batch_id",
        "raw_completeness_pct",
        "clean_completeness_pct",
        "phone_validity_pct",
        "avg_dq_score",
        "recorded_at",
    ],
}

# Kontrak 2 koleksi MongoDB 7 (Proposal Bagian D & backend/app/schemas/umkm.py)
MONGO_COLLECTIONS_CONTRACT: Dict[str, List[str]] = {
    "raw_umkm_documents": [
        "_id",
        "source_id",
        "source_name",
        "source_url",
        "batch_id",
        "extracted_at",
        "raw_payload",
    ],
    "source_metadata_logs": [
        "batch_id",
        "source_name",
        "source_url",
        "fetched_count",
        "status",
    ],
}

# Taksonomi sektor baku hasil harmonisasi (Proposal Bagian E, F & sandbox_provider.py)
STANDARD_SECTORS: List[str] = [
    "Kuliner & F&B",
    "Fashion & Wastra",
    "Kriya & Kerajinan",
    "Agribisnis",
    "Jasa & Lainnya",
]

# Batas geografis wilayah Indonesia (untuk validasi koordinat Nominatim OSM)
INDONESIA_LAT_BOUNDS = (-11.5, 6.5)
INDONESIA_LON_BOUNDS = (94.5, 141.5)

# Endpoint FastAPI aktual sesuai docs/api-contracts.md
FASTAPI_BENCHMARK_ENDPOINTS: List[str] = [
    "/api/v1/health",
    "/api/v1/dashboard/overview",
    "/api/v1/dashboard/trends?limit=12",
    "/api/v1/dashboard/sectors",
    "/api/v1/dashboard/logs?status=ALL&limit=50",
    "/api/v1/umkm?limit=50",
    "/api/v1/audit/runs?limit=20",
]

GITHUB_REPO_URL = "https://github.com/K1rigayakun/PIPELINE-ETL-OTOMATIS-DATA-UMKM"


def get_qa_settings() -> QASettings:
    return QASettings()
