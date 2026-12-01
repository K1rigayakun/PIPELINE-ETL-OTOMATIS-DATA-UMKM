"""Konfigurasi koneksi dan kontrak skema untuk Modul MongoDB 7 (umkm_datalake).

Selaras dengan `.env.example`, `docker-compose.yml`, `backend/app/repositories/mongo_adapter.py`,
dan `modules/qa/config.py`. Tidak ada kredensial hardcoded.
"""

from __future__ import annotations

import json
import os
from dataclasses import dataclass
from pathlib import Path
from typing import Any
from urllib.parse import quote_plus

MONGO_MODULE_DIR = Path(__file__).resolve().parent
REPO_ROOT = MONGO_MODULE_DIR.parent.parent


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

REQUIRED_COLLECTIONS: tuple[str, ...] = (
    "raw_umkm_documents",
    "source_metadata_logs",
    "raw_umkm_quarantine",
)

REQUIRED_INDEXES_RAW: tuple[str, ...] = (
    "uniq_entity_payload",
    "idx_source_id_extracted",
    "idx_entity_latest_sort",
    "idx_extracted_at",
    "idx_batch_id",
    "idx_source_reliability",
    "txt_raw_payload_nama_usaha",
)


@dataclass(frozen=True)
class MongoSettings:
    """Runtime settings for MongoDB Raw Data Lake module."""

    mongo_host: str
    mongo_port: int
    mongo_db: str
    mongo_user: str
    mongo_password: str
    mongo_auth_source: str
    mongo_uri_override: str
    raw_collection: str
    log_collection: str
    quarantine_collection: str
    source_name_sidt: str
    source_name_kki: str
    reliability_config_path: Path
    synthetic_data_dir: Path
    script_version: str
    backup_mode: str
    mongo_container_name: str
    backup_dir: Path
    backup_retention_days: int
    backup_retention_keep_min: int

    def build_mongo_uri(self) -> str:
        """Build MongoDB connection URI without exposing credentials in logs."""
        if self.mongo_uri_override:
            return self.mongo_uri_override
        if self.mongo_user and self.mongo_password:
            user = quote_plus(self.mongo_user)
            pwd = quote_plus(self.mongo_password)
            return (
                f"mongodb://{user}:{pwd}@{self.mongo_host}:{self.mongo_port}/"
                f"?authSource={quote_plus(self.mongo_auth_source)}"
            )
        return f"mongodb://{self.mongo_host}:{self.mongo_port}/"

    def masked_mongo_target(self) -> str:
        """Return safe non-secret target string for console/batch logs."""
        if self.mongo_uri_override:
            scheme = self.mongo_uri_override.split("://", 1)[0]
            return f"{scheme}://<redacted>/{self.mongo_db}"
        return f"mongodb://{self.mongo_host}:{self.mongo_port}/{self.mongo_db}"


def get_mongo_settings() -> MongoSettings:
    """Load MongoSettings from environment variables with repository defaults."""
    rel_path = Path(
        os.getenv("MONGO_RELIABILITY_CONFIG", str(MONGO_MODULE_DIR / "config" / "reliability_mapping.json"))
    )
    if not rel_path.is_absolute():
        rel_path = REPO_ROOT / rel_path

    synth_dir = Path(os.getenv("SYNTHETIC_DATA_DIR", str(MONGO_MODULE_DIR / "data" / "synthetic")))
    if not synth_dir.is_absolute():
        synth_dir = REPO_ROOT / synth_dir

    backup_dir = Path(os.getenv("MONGO_BACKUP_DIR", str(MONGO_MODULE_DIR / "backups")))
    if not backup_dir.is_absolute():
        backup_dir = REPO_ROOT / backup_dir

    return MongoSettings(
        mongo_host=os.getenv("MONGO_HOST", "localhost"),
        mongo_port=int(os.getenv("MONGO_PORT", "27017")),
        mongo_db=os.getenv("MONGO_DB", "umkm_datalake"),
        mongo_user=os.getenv("MONGO_USER", ""),
        mongo_password=os.getenv("MONGO_PASSWORD", ""),
        mongo_auth_source=os.getenv("MONGO_AUTH_SOURCE", "admin"),
        mongo_uri_override=os.getenv("MONGO_URI", "").strip(),
        raw_collection=os.getenv("MONGO_RAW_COLLECTION", "raw_umkm_documents"),
        log_collection=os.getenv("MONGO_LOG_COLLECTION", "source_metadata_logs"),
        quarantine_collection=os.getenv("MONGO_QUARANTINE_COLLECTION", "raw_umkm_quarantine"),
        source_name_sidt=os.getenv("SOURCE_NAME_SIDT", "sidt_kumkm"),
        source_name_kki=os.getenv("SOURCE_NAME_KKI", "kki_bi_2026"),
        reliability_config_path=rel_path,
        synthetic_data_dir=synth_dir,
        script_version=os.getenv("BATCH_SCRIPT_VERSION", "1.0.0"),
        backup_mode=os.getenv("MONGO_BACKUP_MODE", "docker").lower(),
        mongo_container_name=os.getenv("MONGO_CONTAINER_NAME", "umkm-mongodb"),
        backup_dir=backup_dir,
        backup_retention_days=int(os.getenv("MONGO_BACKUP_RETENTION_DAYS", "7")),
        backup_retention_keep_min=int(os.getenv("MONGO_BACKUP_RETENTION_KEEP_MIN", "3")),
    )


def load_reliability_mapping(config_path: Path) -> dict[str, Any]:
    """Load centralized source_reliability -> reliability_weight mapping file."""
    with config_path.open("r", encoding="utf-8") as fh:
        data = json.load(fh)
    if "mappings" not in data or not isinstance(data["mappings"], dict):
        raise ValueError(f"Invalid reliability mapping format in {config_path}")
    return data
