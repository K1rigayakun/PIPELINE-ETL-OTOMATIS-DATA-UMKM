"""Layer abstraksi akses baca data hibrida khusus untuk modul QA & Rekonsiliasi.

Mendukung 3 sumber data tanpa mengubah modul milik anggota tim lain:
1. `LiveHybridQAAdapter`   : Membaca langsung PostgreSQL 16 (psycopg) & MongoDB 7 (pymongo).
2. `FixtureHybridQAAdapter`: Membaca fixture uji skala penuh (500-1.500 UMKM) berbasis SQLite + NDJSON.
3. `StoreObjectQAAdapter`  : Membaca langsung state `SandboxHybridStore` / `HybridStoreFacade`
                             dari backend Michael agar `ReconciliationPort` siap dipakai di FastAPI.
"""

from __future__ import annotations

import json
import sqlite3
import time
from abc import ABC, abstractmethod
from pathlib import Path
from typing import Any, Dict, List, Optional, Tuple

from modules.qa.config import POSTGRES_SCHEMA_CONTRACT, QASettings


def _dump_model(obj: Any) -> Dict[str, Any]:
    if isinstance(obj, dict):
        return dict(obj)
    if hasattr(obj, "model_dump"):
        return obj.model_dump(by_alias=True)
    return dict(vars(obj))


class QADataAdapter(ABC):
    """Antarmuka baca-saja untuk QA kualitas data, rekonsiliasi, dan benchmark query."""

    @abstractmethod
    def fetch_pg_table(self, table_name: str) -> List[Dict[str, Any]]:
        """Ambil semua baris dari tabel RDBMS."""

    @abstractmethod
    def get_pg_schema_columns(self) -> Dict[str, List[str]]:
        """Ambil daftar kolom per tabel untuk validasi kontrak skema."""

    @abstractmethod
    def execute_pg_timed_query(self, sql: str) -> Tuple[List[Dict[str, Any]], float]:
        """Eksekusi query SQL dan kembalikan (hasil, waktu_detik)."""

    @abstractmethod
    def fetch_mongo_collection(self, collection_name: str) -> List[Dict[str, Any]]:
        """Ambil semua dokumen dari koleksi MongoDB."""

    @abstractmethod
    def count_mongo_by_source(self) -> Tuple[Dict[str, int], float]:
        """Hitung agregasi jumlah dokumen mentah per source_name beserta waktu eksekusi."""

    def close(self) -> None:
        """Tutup resource koneksi bila ada."""


class FixtureHybridQAAdapter(QADataAdapter):
    """Adapter lokal untuk pengujian skala penuh (500-1.500 UMKM) tanpa Docker."""

    def __init__(self, fixture_dir: Path) -> None:
        self.fixture_dir = fixture_dir
        self.sqlite_path = fixture_dir / "qa_umkm_warehouse.db"
        if not self.sqlite_path.exists():
            raise FileNotFoundError(
                f"Fixture QA tidak ditemukan di {self.sqlite_path}. "
                "Jalankan test harness skala penuh terlebih dahulu."
            )
        self.conn = sqlite3.connect(str(self.sqlite_path))
        self.conn.row_factory = sqlite3.Row

    def fetch_pg_table(self, table_name: str) -> List[Dict[str, Any]]:
        if table_name not in POSTGRES_SCHEMA_CONTRACT:
            raise ValueError(f"Tabel tidak dikenal dalam kontrak skema: {table_name}")
        cur = self.conn.execute(f"SELECT * FROM {table_name}")
        return [dict(row) for row in cur.fetchall()]

    def get_pg_schema_columns(self) -> Dict[str, List[str]]:
        cur = self.conn.execute(
            "SELECT name FROM sqlite_master WHERE type='table' AND name NOT LIKE 'sqlite_%'"
        )
        tables = [r["name"] for r in cur.fetchall()]
        schema: Dict[str, List[str]] = {}
        for tbl in tables:
            col_cur = self.conn.execute(f"PRAGMA table_info({tbl})")
            schema[tbl] = [c["name"] for c in col_cur.fetchall()]
        return schema

    def execute_pg_timed_query(self, sql: str) -> Tuple[List[Dict[str, Any]], float]:
        start = time.perf_counter()
        cur = self.conn.execute(sql)
        rows = [dict(row) for row in cur.fetchall()]
        return rows, time.perf_counter() - start

    def fetch_mongo_collection(self, collection_name: str) -> List[Dict[str, Any]]:
        path = self.fixture_dir / f"{collection_name}.json"
        if not path.exists():
            raise FileNotFoundError(f"Koleksi fixture MongoDB tidak ditemukan: {path}")
        raw = path.read_text(encoding="utf-8").strip()
        if not raw:
            return []
        if raw.startswith("["):
            return json.loads(raw)
        return [json.loads(line) for line in raw.splitlines() if line.strip()]

    def count_mongo_by_source(self) -> Tuple[Dict[str, int], float]:
        start = time.perf_counter()
        docs = self.fetch_mongo_collection("raw_umkm_documents")
        counts: Dict[str, int] = {}
        for doc in docs:
            src = str(doc.get("source_name", "UNKNOWN"))
            counts[src] = counts.get(src, 0) + 1
        return counts, time.perf_counter() - start

    def close(self) -> None:
        self.conn.close()


class LiveHybridQAAdapter(QADataAdapter):
    """Adapter produksi yang membaca langsung PostgreSQL 16 dan MongoDB 7."""

    def __init__(self, settings: QASettings) -> None:
        try:
            import psycopg
            from psycopg.rows import dict_row
        except ImportError as exc:
            raise ImportError(
                "Paket 'psycopg' diperlukan untuk mode live. Pasang via `pip install psycopg[binary]`."
            ) from exc

        try:
            from pymongo import MongoClient
        except ImportError as exc:
            raise ImportError(
                "Paket 'pymongo' diperlukan untuk mode live. Pasang via `pip install pymongo`."
            ) from exc

        self.settings = settings
        from modules.postgres.config import open_pg_connection

        self.pg_conn = open_pg_connection(
            settings.postgres_dsn,
            settings.postgres_schema,
            row_factory=dict_row,
            connect_timeout=10,
        )
        mongo_timeout = 8000 if (settings.mongo_uri.startswith("mongodb+srv://") or ".mongodb.net" in settings.mongo_uri.lower()) else 5000
        self.mongo_client = MongoClient(settings.mongo_uri, serverSelectionTimeoutMS=mongo_timeout)
        self.mongo_client.admin.command("ping")
        self.mongo_db = self.mongo_client[settings.mongo_db]

    def fetch_pg_table(
        self, table_name: str, columns: Optional[List[str]] = None
    ) -> List[Dict[str, Any]]:
        if table_name not in POSTGRES_SCHEMA_CONTRACT:
            raise ValueError(f"Tabel tidak dikenal dalam kontrak skema: {table_name}")
        select_clause = "*"
        if columns:
            safe_cols = [c for c in columns if c.isidentifier()]
            if safe_cols:
                select_clause = ", ".join(safe_cols)
        with self.pg_conn.cursor() as cur:
            cur.execute(f"SELECT {select_clause} FROM {table_name}")
            return [dict(r) for r in cur.fetchall()]

    def get_pg_schema_columns(self) -> Dict[str, List[str]]:
        sql = """
            SELECT table_name, column_name
            FROM information_schema.columns
            WHERE table_schema = %s
            ORDER BY table_name, ordinal_position
        """
        schema: Dict[str, List[str]] = {}
        with self.pg_conn.cursor() as cur:
            cur.execute(sql, (self.settings.postgres_schema,))
            for row in cur.fetchall():
                schema.setdefault(row["table_name"], []).append(row["column_name"])
        return schema

    def execute_pg_timed_query(self, sql: str) -> Tuple[List[Dict[str, Any]], float]:
        start = time.perf_counter()
        with self.pg_conn.cursor() as cur:
            cur.execute(sql)
            rows = [dict(r) for r in cur.fetchall()]
        return rows, time.perf_counter() - start

    def fetch_mongo_collection(
        self, collection_name: str, projection: Optional[Dict[str, int]] = None
    ) -> List[Dict[str, Any]]:
        docs: List[Dict[str, Any]] = []
        cursor = (
            self.mongo_db[collection_name].find({}, projection).batch_size(5000)
            if projection
            else self.mongo_db[collection_name].find({}).batch_size(5000)
        )
        for doc in cursor:
            if "_id" in doc:
                doc["_id"] = str(doc["_id"])
            docs.append(doc)
        return docs

    def count_mongo_by_source(self) -> Tuple[Dict[str, int], float]:
        start = time.perf_counter()
        pipeline = [{"$group": {"_id": "$source_name", "total": {"$sum": 1}}}]
        rows = list(self.mongo_db["raw_umkm_documents"].aggregate(pipeline))
        counts = {str(r["_id"]): int(r["total"]) for r in rows}
        return counts, time.perf_counter() - start

    def close(self) -> None:
        self.pg_conn.close()
        self.mongo_client.close()


class StoreObjectQAAdapter(QADataAdapter):
    """Adapter langsung untuk objek `SandboxHybridStore` milik backend Michael."""

    def __init__(self, sandbox_store: Any) -> None:
        self.store = sandbox_store

    def fetch_pg_table(self, table_name: str) -> List[Dict[str, Any]]:
        mapping = {
            "umkm_clean": lambda: [_dump_model(v) for v in self.store.clean_records.values()],
            "umkm_enrichment_log": lambda: [_dump_model(v) for v in self.store.enrichment_logs],
            "etl_audit_log": lambda: [_dump_model(v) for v in self.store.audit_runs],
            "rejected_records": lambda: [_dump_model(v) for v in self.store.rejected_records],
            "dq_metrics_snapshot": lambda: [_dump_model(v) for v in self.store.dq_snapshots],
        }
        if table_name not in mapping:
            raise ValueError(f"Tabel tidak dikenal: {table_name}")
        return mapping[table_name]()

    def get_pg_schema_columns(self) -> Dict[str, List[str]]:
        return {k: list(v) for k, v in POSTGRES_SCHEMA_CONTRACT.items()}

    def execute_pg_timed_query(self, sql: str) -> Tuple[List[Dict[str, Any]], float]:
        start = time.perf_counter()
        rows = self.fetch_pg_table("umkm_clean")
        return rows, time.perf_counter() - start

    def fetch_mongo_collection(self, collection_name: str) -> List[Dict[str, Any]]:
        if collection_name == "raw_umkm_documents":
            return [_dump_model(v) for v in self.store.raw_documents.values()]
        if collection_name == "source_metadata_logs":
            return [_dump_model(v) for v in self.store.source_metadata_logs]
        raise ValueError(f"Koleksi tidak dikenal: {collection_name}")

    def count_mongo_by_source(self) -> Tuple[Dict[str, int], float]:
        start = time.perf_counter()
        counts: Dict[str, int] = {}
        for doc in self.fetch_mongo_collection("raw_umkm_documents"):
            src = str(doc.get("source_name", "UNKNOWN"))
            counts[src] = counts.get(src, 0) + 1
        return counts, time.perf_counter() - start


def create_qa_adapter(
    settings: QASettings,
    mode: str = "fixture",
    fixture_dir: Optional[Path] = None,
) -> QADataAdapter:
    if mode == "live":
        return LiveHybridQAAdapter(settings)
    if mode == "fixture":
        return FixtureHybridQAAdapter(fixture_dir or settings.fixture_dir)
    raise ValueError(f"Mode QA tidak dikenal: {mode}. Gunakan 'live' atau 'fixture'.")
