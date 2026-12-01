"""Unit tests for Supabase PostgreSQL and MongoDB Atlas cloud connector helpers."""

from __future__ import annotations

import pytest

from app.core.config import Settings
from app.repositories.mongo_adapter import MongoAdapter
from app.repositories.postgres_adapter import PostgresAdapter
from modules.postgres.config import (
    is_cloud_postgres_dsn,
    normalize_postgres_dsn,
    validate_schema_name,
)


def test_supabase_dsn_normalization_and_detection() -> None:
    raw = "postgresql://postgres.ref:secret@aws-0-ap-southeast-1.pooler.supabase.com:6543/postgres"
    norm = normalize_postgres_dsn(raw)
    assert "sslmode=require" in norm
    assert is_cloud_postgres_dsn(norm) is True
    assert is_cloud_postgres_dsn("postgresql://umkm_admin:pw@localhost:5433/umkm_warehouse") is False
    assert is_cloud_postgres_dsn("postgresql://umkm_admin:pw@postgres:5432/umkm_warehouse") is False


def test_settings_prioritizes_supabase_db_url_and_schema() -> None:
    cfg = Settings(
        supabase_db_url="postgresql://postgres.abc:pwd@aws-0-ap-southeast-1.pooler.supabase.com:5432/postgres",
        postgres_schema="umkm_warehouse",
    )
    assert "sslmode=require" in cfg.effective_postgres_dsn
    assert cfg.effective_postgres_schema == "umkm_warehouse"

    pg = PostgresAdapter(cfg.effective_postgres_dsn, schema=cfg.effective_postgres_schema)
    assert pg.schema == "umkm_warehouse"
    assert "sslmode=require" in pg.dsn


def test_invalid_schema_name_rejected() -> None:
    with pytest.raises(ValueError):
        validate_schema_name("public; DROP TABLE umkm_clean;")


def test_mongo_atlas_srv_detection() -> None:
    atlas = MongoAdapter("mongodb+srv://user:pw@cluster0.xyz.mongodb.net/?retryWrites=true", "umkm_datalake")
    local = MongoAdapter("mongodb://localhost:27017", "umkm_datalake")
    assert atlas._is_cloud is True
    assert local._is_cloud is False
