"""Implementasi konkret `PostgresWarehousePort` untuk Warehouse PostgreSQL 16.

Modul            : modules/postgres/warehouse_port.py
Penanggung Jawab : Reza Pahlepi (241712010) - Data Modeling & PostgreSQL Lead

Mengimplementasikan protokol `PostgresWarehousePort` pada `backend/app/core/contracts.py`
menggunakan stored function UPSERT idempoten (`fn_upsert_umkm_batch_jsonb`) serta menyediakan
helper verifikasi skema, query agregasi dasbor, dan benchmark latensi query.
"""

from __future__ import annotations

import asyncio
import json
import time
from datetime import datetime
from decimal import Decimal
from typing import Any, Sequence

from modules.postgres.config import (
    POSTGRES_MODULE_DIR,
    REQUIRED_FUNCTIONS,
    REQUIRED_INDEXES,
    REQUIRED_TABLES,
    REQUIRED_VIEWS,
    PostgresSettings,
    get_postgres_settings,
    open_pg_connection,
    validate_schema_name,
)


def _to_plain_dict(obj: Any) -> dict[str, Any]:
    """Mengonversi objek Pydantic v2, dataclass, atau dict menjadi dict siap JSON."""
    if isinstance(obj, dict):
        data = dict(obj)
    elif hasattr(obj, "model_dump"):
        data = obj.model_dump(mode="json")
    else:
        raise TypeError(f"Objek tidak didukung untuk serialisasi warehouse: {type(obj).__name__}")

    normalized: dict[str, Any] = {}
    for k, v in data.items():
        if isinstance(v, datetime):
            normalized[k] = v.isoformat()
        elif isinstance(v, Decimal):
            normalized[k] = float(v)
        else:
            normalized[k] = v
    return normalized


class PostgresWarehouseService:
    """Implementasi `PostgresWarehousePort` (Ports & Adapters) berbasis PostgreSQL 16 & psycopg v3."""

    def __init__(
        self,
        dsn: str | None = None,
        settings: PostgresSettings | None = None,
        schema: str | None = None,
    ) -> None:
        self.settings = settings or get_postgres_settings()
        self.dsn = dsn or self.settings.dsn
        self.schema = validate_schema_name(schema or self.settings.schema)

    def _connect(self, connect_timeout: int | None = None):
        from psycopg.rows import dict_row

        return open_pg_connection(
            self.dsn,
            self.schema,
            row_factory=dict_row,
            connect_timeout=connect_timeout,
        )

    def apply_sql_scripts(self) -> list[str]:
        """Menjalankan seluruh file inisialisasi SQL (`01_*.sql` s.d. `04_*.sql`) secara idempoten."""
        sql_files = sorted(POSTGRES_MODULE_DIR.glob("[0-9][0-9]_*.sql"))
        executed: list[str] = []
        with self._connect(connect_timeout=15) as conn:
            if self.schema != "public":
                with conn.cursor() as cur:
                    cur.execute(f"CREATE SCHEMA IF NOT EXISTS {self.schema};")
                conn.commit()
            with conn.cursor() as cur:
                for sql_path in sql_files:
                    sql_text = sql_path.read_text(encoding="utf-8")
                    if self.schema != "public":
                        sql_text = sql_text.replace(
                            "BEGIN;",
                            f"BEGIN;\nSET LOCAL search_path TO {self.schema}, public;",
                            1,
                        )
                    cur.execute(sql_text)
                    executed.append(sql_path.name)
            conn.commit()
        return executed

    def verify_warehouse_objects(self) -> dict[str, Any]:
        """Memverifikasi keberadaan 5 tabel, 14 indeks B-Tree, 6 view, dan 6 fungsi UPSERT."""
        start = time.perf_counter()
        with self._connect() as conn:
            with conn.cursor() as cur:
                cur.execute(
                    """
                    SELECT table_name
                    FROM information_schema.tables
                    WHERE table_schema = %s AND table_type = 'BASE TABLE'
                    """,
                    (self.schema,),
                )
                tables = {row["table_name"] for row in cur.fetchall()}

                cur.execute(
                    """
                    SELECT indexname
                    FROM pg_indexes
                    WHERE schemaname = %s
                    """,
                    (self.schema,),
                )
                indexes = {row["indexname"] for row in cur.fetchall()}

                cur.execute(
                    """
                    SELECT table_name
                    FROM information_schema.views
                    WHERE table_schema = %s
                    """,
                    (self.schema,),
                )
                views = {row["table_name"] for row in cur.fetchall()}

                cur.execute(
                    """
                    SELECT routine_name
                    FROM information_schema.routines
                    WHERE specific_schema = %s
                    """,
                    (self.schema,),
                )
                functions = {row["routine_name"] for row in cur.fetchall()}

        elapsed_ms = round((time.perf_counter() - start) * 1000, 2)
        missing_tables = sorted(set(REQUIRED_TABLES) - tables)
        missing_indexes = sorted(set(REQUIRED_INDEXES) - indexes)
        missing_views = sorted(set(REQUIRED_VIEWS) - views)
        missing_functions = sorted(set(REQUIRED_FUNCTIONS) - functions)

        return {
            "ok": not (missing_tables or missing_indexes or missing_views or missing_functions),
            "latency_ms": elapsed_ms,
            "tables_found": sorted(tables & set(REQUIRED_TABLES)),
            "missing_tables": missing_tables,
            "indexes_found": sorted(indexes & set(REQUIRED_INDEXES)),
            "missing_indexes": missing_indexes,
            "views_found": sorted(views & set(REQUIRED_VIEWS)),
            "missing_views": missing_views,
            "functions_found": sorted(functions & set(REQUIRED_FUNCTIONS)),
            "missing_functions": missing_functions,
        }

    def upsert_clean_batch_sync(
        self,
        audit: Any,
        snapshot: Any,
        clean_records: Sequence[Any],
        enrichment_logs: Sequence[Any],
        rejected_records: Sequence[Any],
    ) -> dict[str, Any]:
        """Eksekusi sinkron pemuatan micro-batch atomik via `fn_upsert_umkm_batch_jsonb`."""
        audit_json = json.dumps(_to_plain_dict(audit)) if audit is not None else None
        snapshot_json = json.dumps(_to_plain_dict(snapshot)) if snapshot is not None else None
        clean_json = json.dumps([_to_plain_dict(r) for r in clean_records])
        enr_json = json.dumps([_to_plain_dict(e) for e in enrichment_logs])
        rej_json = json.dumps([_to_plain_dict(x) for x in rejected_records])

        with self._connect() as conn:
            with conn.cursor() as cur:
                cur.execute(
                    """
                    SELECT fn_upsert_umkm_batch_jsonb(
                        %s::jsonb,
                        %s::jsonb,
                        %s::jsonb,
                        %s::jsonb,
                        %s::jsonb
                    ) AS summary
                    """,
                    (audit_json, snapshot_json, clean_json, enr_json, rej_json),
                )
                row = cur.fetchone() or {"summary": {}}
            conn.commit()
        return dict(row["summary"])

    async def upsert_clean_batch(
        self,
        audit: Any,
        snapshot: Any,
        clean_records: list[Any],
        enrichment_logs: list[Any],
        rejected_records: list[Any],
    ) -> None:
        """Kontrak resmi `PostgresWarehousePort.upsert_clean_batch` (async, idempoten)."""
        await asyncio.to_thread(
            self.upsert_clean_batch_sync,
            audit,
            snapshot,
            clean_records,
            enrichment_logs,
            rejected_records,
        )

    def fetch_dashboard_snapshot(self, trend_limit: int = 12, log_limit: int = 50) -> dict[str, Any]:
        """Membaca 4 panel analitik dasbor langsung dari SQL Views optimal."""
        with self._connect() as conn:
            with conn.cursor() as cur:
                cur.execute("SELECT * FROM vw_dashboard_kpi_overview")
                kpi = cur.fetchone() or {}

                cur.execute(
                    """
                    SELECT * FROM (
                        SELECT * FROM dq_metrics_snapshot
                        ORDER BY recorded_at DESC
                        LIMIT %s
                    ) t
                    ORDER BY recorded_at ASC
                    """,
                    (trend_limit,),
                )
                trends = cur.fetchall()

                cur.execute("SELECT * FROM vw_dashboard_sector_distribution")
                sectors = cur.fetchall()

                cur.execute("SELECT * FROM vw_dashboard_province_distribution")
                provinces = cur.fetchall()

                cur.execute(
                    """
                    SELECT * FROM vw_dashboard_live_stream_logs
                    ORDER BY event_timestamp DESC
                    LIMIT %s
                    """,
                    (log_limit,),
                )
                live_logs = cur.fetchall()

                cur.execute("SELECT * FROM vw_reconciliation_summary")
                reconciliation = cur.fetchone() or {}

        return {
            "kpi": dict(kpi),
            "trends": [dict(r) for r in trends],
            "sectors": [dict(r) for r in sectors],
            "provinces": [dict(r) for r in provinces],
            "live_logs": [dict(r) for r in live_logs],
            "reconciliation": dict(reconciliation),
        }

    def benchmark_dashboard_queries(self) -> list[dict[str, Any]]:
        """Mengukur waktu eksekusi setiap query panel dasbor (target <= 1000 ms)."""
        queries = [
            ("panel_1_kpi_overview", "SELECT * FROM vw_dashboard_kpi_overview"),
            (
                "panel_2_dq_trends",
                "SELECT * FROM vw_dashboard_dq_trends LIMIT 12",
            ),
            (
                "panel_3a_sector_distribution",
                "SELECT * FROM vw_dashboard_sector_distribution",
            ),
            (
                "panel_3b_province_distribution",
                "SELECT * FROM vw_dashboard_province_distribution",
            ),
            (
                "panel_4_live_stream_logs",
                "SELECT * FROM vw_dashboard_live_stream_logs ORDER BY event_timestamp DESC LIMIT 50",
            ),
            (
                "reconciliation_summary",
                "SELECT * FROM vw_reconciliation_summary",
            ),
        ]
        results: list[dict[str, Any]] = []
        with self._connect() as conn:
            with conn.cursor() as cur:
                for name, sql in queries:
                    t0 = time.perf_counter()
                    cur.execute(sql)
                    rows = cur.fetchall()
                    elapsed_ms = round((time.perf_counter() - t0) * 1000, 3)
                    results.append(
                        {
                            "query": name,
                            "rows": len(rows),
                            "elapsed_ms": elapsed_ms,
                            "within_1s_target": elapsed_ms <= 1000.0,
                        }
                    )
        return results

    def get_table_row_counts(self) -> dict[str, int]:
        """Mengembalikan jumlah baris aktual pada kelima tabel warehouse."""
        counts: dict[str, int] = {}
        with self._connect() as conn:
            with conn.cursor() as cur:
                for tbl in REQUIRED_TABLES:
                    cur.execute(f"SELECT COUNT(*) AS cnt FROM {tbl}")
                    counts[tbl] = int((cur.fetchone() or {"cnt": 0})["cnt"])
        return counts
