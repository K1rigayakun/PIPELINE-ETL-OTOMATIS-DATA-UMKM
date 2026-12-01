"""Application configuration powered by pydantic-settings."""

from functools import lru_cache
from pathlib import Path
import sys
from typing import Literal

from pydantic import Field
from pydantic_settings import BaseSettings, SettingsConfigDict

REPO_ROOT = Path(__file__).resolve().parent.parent.parent.parent
if str(REPO_ROOT) not in sys.path:
    sys.path.insert(0, str(REPO_ROOT))

from modules.postgres.config import normalize_postgres_dsn, validate_schema_name


class Settings(BaseSettings):
    """Runtime settings for FastAPI backend, hybrid storage, and ETL orchestrator."""

    model_config = SettingsConfigDict(
        env_file=".env",
        env_file_encoding="utf-8",
        extra="ignore",
    )

    app_name: str = "UMKM Hybrid ETL & Data Quality API"
    app_version: str = "1.0.0"
    api_v1_prefix: str = "/api/v1"

    storage_mode: Literal["auto", "hybrid", "sandbox"] = "auto"
    pipeline_provider: Literal["streaming", "kki", "sandbox"] = "streaming"

    kki_delay_seconds: float = Field(default=1.5, ge=0.0)
    kki_timeout_seconds: int = Field(default=30, gt=0)
    kki_max_pages: int = Field(default=1, ge=1, le=20)
    kki_max_businesses: int = Field(default=5, ge=1, le=100)
    kki_max_retries: int = Field(default=2, ge=0)
    kki_extraction_timeout: float | None = Field(default=60.0, gt=0.0)

    postgres_dsn: str = "postgresql://umkm_admin:umkm_secret_password@localhost:5432/umkm_warehouse"
    supabase_db_url: str = ""
    database_url: str = ""
    postgres_schema: str = "public"
    auto_init_schema: bool = False

    mongo_uri: str = "mongodb://localhost:27017"
    mongo_db: str = "umkm_datalake"

    kafka_enabled: bool = False
    kafka_bootstrap_servers: str = "localhost:29092"
    kafka_topic_raw: str = "umkm.raw.events"
    kafka_topic_enrich: str = "umkm.enriched.events"
    kafka_group_id: str = "umkm-etl-orchestrator"

    etl_scheduler_enabled: bool = True
    etl_interval_seconds: int = 15
    etl_batch_size: int = 6
    initial_seed_batch_size: int = 1280

    cors_origins: str = "http://localhost:3000,http://127.0.0.1:3000"

    @property
    def effective_postgres_dsn(self) -> str:
        raw = self.supabase_db_url.strip() or self.database_url.strip() or self.postgres_dsn.strip()
        return normalize_postgres_dsn(raw)

    @property
    def effective_postgres_schema(self) -> str:
        return validate_schema_name(self.postgres_schema)

    @property
    def cors_origin_list(self) -> list[str]:
        return [origin.strip() for origin in self.cors_origins.split(",") if origin.strip()]


@lru_cache
def get_settings() -> Settings:
    return Settings()
