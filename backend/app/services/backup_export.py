"""Portable Backup ZIP Generator (SQL dump + MongoDB JSON exports + SHA-256 manifest)."""

from __future__ import annotations

import asyncio
import hashlib
import io
import json
import zipfile
from datetime import datetime, timedelta, timezone
from typing import Any

from app.repositories.hybrid_store import HybridStoreFacade

WIB = timezone(timedelta(hours=7))

PORTABLE_SCHEMA_DDL = """
CREATE TABLE IF NOT EXISTS umkm_clean (
    id_umkm VARCHAR(64) PRIMARY KEY,
    nama_usaha VARCHAR(255) NOT NULL,
    nama_pemilik VARCHAR(255) NOT NULL,
    kategori_sektor VARCHAR(100) NOT NULL,
    alamat_lengkap TEXT NOT NULL,
    kabupaten_kota VARCHAR(120) NOT NULL,
    provinsi VARCHAR(120) NOT NULL,
    nomor_kontak VARCHAR(32),
    email VARCHAR(255),
    latitude DOUBLE PRECISION,
    longitude DOUBLE PRECISION,
    status_kurasi_bi VARCHAR(100) NOT NULL,
    data_quality_score NUMERIC(5, 2) NOT NULL,
    updated_at TIMESTAMPTZ NOT NULL
);

CREATE TABLE IF NOT EXISTS umkm_enrichment_log (
    id_log VARCHAR(64) PRIMARY KEY,
    id_umkm VARCHAR(64) NOT NULL REFERENCES umkm_clean(id_umkm) ON DELETE CASCADE,
    field_diperkaya VARCHAR(100) NOT NULL,
    nilai_lama TEXT NOT NULL,
    nilai_baru TEXT NOT NULL,
    sumber_pengaya VARCHAR(150) NOT NULL,
    metode_matching VARCHAR(150) NOT NULL,
    confidence_score NUMERIC(4, 3) NOT NULL,
    timestamp_enrichment TIMESTAMPTZ NOT NULL
);

CREATE TABLE IF NOT EXISTS etl_audit_log (
    run_id VARCHAR(64) PRIMARY KEY,
    batch_id VARCHAR(64) NOT NULL,
    source_name VARCHAR(150) NOT NULL,
    rows_in INTEGER NOT NULL,
    rows_enriched INTEGER NOT NULL,
    rows_merged INTEGER NOT NULL,
    rows_rejected INTEGER NOT NULL,
    avg_dq_score NUMERIC(5, 2) NOT NULL,
    created_at TIMESTAMPTZ NOT NULL
);

CREATE TABLE IF NOT EXISTS rejected_records (
    reject_id VARCHAR(64) PRIMARY KEY,
    run_id VARCHAR(64) NOT NULL REFERENCES etl_audit_log(run_id) ON DELETE CASCADE,
    source_id VARCHAR(64) NOT NULL,
    nama_usaha VARCHAR(255) NOT NULL,
    raw_reason TEXT NOT NULL,
    failed_rule VARCHAR(100) NOT NULL,
    created_at TIMESTAMPTZ NOT NULL
);

CREATE TABLE IF NOT EXISTS dq_metrics_snapshot (
    snapshot_id VARCHAR(64) PRIMARY KEY,
    batch_id VARCHAR(64) NOT NULL,
    raw_completeness_pct NUMERIC(5, 2) NOT NULL,
    clean_completeness_pct NUMERIC(5, 2) NOT NULL,
    phone_validity_pct NUMERIC(5, 2) NOT NULL,
    avg_dq_score NUMERIC(5, 2) NOT NULL,
    recorded_at TIMESTAMPTZ NOT NULL
);
""".strip()


def _sql_literal(val: Any) -> str:
    if val is None:
        return "NULL"
    if isinstance(val, bool):
        return "TRUE" if val else "FALSE"
    if isinstance(val, (int, float)):
        return str(val)
    if isinstance(val, datetime):
        return "'" + val.isoformat().replace("'", "''") + "'"
    return "'" + str(val).replace("'", "''") + "'"


def _build_inserts(table: str, cols: list[str], rows: list[dict[str, Any]]) -> list[str]:
    stmts: list[str] = []
    col_list = ", ".join(cols)
    for row in rows:
        vals = ", ".join(_sql_literal(row.get(c)) for c in cols)
        stmts.append(f"INSERT INTO {table} ({col_list}) VALUES ({vals});")
    return stmts


def _sha256_bytes(data: bytes) -> str:
    return hashlib.sha256(data).hexdigest()


async def build_backup_zip_bytes(store: HybridStoreFacade) -> tuple[bytes, str]:
    """Generate an in-memory ZIP backup archive compatible with `modules/qa/verify_restore_zip.py`."""
    ts = datetime.now(WIB).strftime("%Y%m%d_%H%M%S")
    filename = f"umkm_hybrid_backup_{ts}.zip"

    if store.active_mode == "sandbox":
        sb = store.sandbox
        pg_tables: dict[str, list[dict[str, Any]]] = {
            "umkm_clean": [r.model_dump() for r in sb.clean_records.values()],
            "umkm_enrichment_log": [e.model_dump() for e in sb.enrichment_logs],
            "etl_audit_log": [a.model_dump() for a in sb.audit_runs],
            "rejected_records": [r.model_dump() for r in sb.rejected_records],
            "dq_metrics_snapshot": [s.model_dump() for s in sb.dq_snapshots],
        }
        raw_docs = [d.model_dump(by_alias=True, mode="json") for d in sb.raw_documents.values()]
        meta_logs = [m.model_dump(mode="json") for m in sb.source_metadata_logs]
    else:
        pg_tables = await asyncio.to_thread(store.postgres.export_table_rows)
        raw_docs = await asyncio.to_thread(store.mongo.export_collection_docs, "raw_umkm_documents")
        meta_logs = await asyncio.to_thread(store.mongo.export_collection_docs, "source_metadata_logs")

    table_cols: dict[str, list[str]] = {
        "umkm_clean": [
            "id_umkm", "nama_usaha", "nama_pemilik", "kategori_sektor",
            "alamat_lengkap", "kabupaten_kota", "provinsi", "nomor_kontak",
            "email", "latitude", "longitude", "status_kurasi_bi",
            "data_quality_score", "updated_at",
        ],
        "umkm_enrichment_log": [
            "id_log", "id_umkm", "field_diperkaya", "nilai_lama", "nilai_baru",
            "sumber_pengaya", "metode_matching", "confidence_score", "timestamp_enrichment",
        ],
        "etl_audit_log": [
            "run_id", "batch_id", "source_name", "rows_in", "rows_enriched",
            "rows_merged", "rows_rejected", "avg_dq_score", "created_at",
        ],
        "rejected_records": [
            "reject_id", "run_id", "source_id", "nama_usaha",
            "raw_reason", "failed_rule", "created_at",
        ],
        "dq_metrics_snapshot": [
            "snapshot_id", "batch_id", "raw_completeness_pct",
            "clean_completeness_pct", "phone_validity_pct", "avg_dq_score", "recorded_at",
        ],
    }

    sql_lines = [
        f"-- UMKM Hybrid Warehouse Backup ({ts})",
        PORTABLE_SCHEMA_DDL,
        "",
    ]
    for tbl in ("umkm_clean", "umkm_enrichment_log", "etl_audit_log", "rejected_records", "dq_metrics_snapshot"):
        sql_lines.extend(_build_inserts(tbl, table_cols[tbl], pg_tables[tbl]))

    sql_bytes = ("\n".join(sql_lines) + "\n").encode("utf-8")
    raw_ndjson = "\n".join(json.dumps(d, default=str, ensure_ascii=False) for d in raw_docs)
    meta_ndjson = "\n".join(json.dumps(m, default=str, ensure_ascii=False) for m in meta_logs)
    raw_bytes = (raw_ndjson + ("\n" if raw_ndjson else "")).encode("utf-8")
    meta_bytes = (meta_ndjson + ("\n" if meta_ndjson else "")).encode("utf-8")

    manifest = {
        "generated_at": datetime.now(WIB).isoformat(),
        "storage_mode": store.active_mode,
        "expected_counts": {
            "postgres": {tbl: len(rows) for tbl, rows in pg_tables.items()},
            "mongodb": {
                "raw_umkm_documents": len(raw_docs),
                "source_metadata_logs": len(meta_logs),
            },
        },
        "checksums": {
            "postgres/umkm_warehouse.sql": _sha256_bytes(sql_bytes),
            "mongodb/raw_umkm_documents.json": _sha256_bytes(raw_bytes),
            "mongodb/source_metadata_logs.json": _sha256_bytes(meta_bytes),
        },
    }
    manifest_bytes = json.dumps(manifest, indent=2, ensure_ascii=False).encode("utf-8")

    buf = io.BytesIO()
    with zipfile.ZipFile(buf, "w", compression=zipfile.ZIP_DEFLATED) as zf:
        zf.writestr("postgres/umkm_warehouse.sql", sql_bytes)
        zf.writestr("mongodb/raw_umkm_documents.json", raw_bytes)
        zf.writestr("mongodb/source_metadata_logs.json", meta_bytes)
        zf.writestr("manifest.json", manifest_bytes)
    return buf.getvalue(), filename
