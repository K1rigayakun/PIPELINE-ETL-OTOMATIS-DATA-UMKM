"""PostgreSQL 16 Warehouse Adapter integrated with Reza's `modules/postgres/` schema & UPSERT functions.

Connects to the 5 relational 3NF tables (`umkm_clean`, `umkm_enrichment_log`, `etl_audit_log`,
`rejected_records`, `dq_metrics_snapshot`) and invokes `fn_upsert_umkm_batch_jsonb` / SQL views
from `modules/postgres/` when available.
"""

from __future__ import annotations

from contextlib import contextmanager
import json
import sys
import threading
import time
from datetime import datetime
from pathlib import Path
from typing import Any

import psycopg
from psycopg.rows import dict_row, tuple_row

try:
    from psycopg_pool import ConnectionPool
except ImportError:  # pragma: no cover
    ConnectionPool = None  # type: ignore[assignment,misc]

from app.schemas.dashboard import (
    LiveLogItem,
    ProvinceBreakdownItem,
    SectorBreakdownItem,
    UmkmListResponse,
)
from app.schemas.umkm import (
    DqMetricsSnapshot,
    EtlAuditLog,
    RejectedRecord,
    TransformResult,
    UmkmCleanRecord,
    UmkmEnrichmentLog,
)

REPO_ROOT = Path(__file__).resolve().parent.parent.parent.parent
if str(REPO_ROOT) not in sys.path:
    sys.path.insert(0, str(REPO_ROOT))

from modules.postgres.config import (
    is_cloud_postgres_dsn,
    normalize_postgres_dsn,
    open_pg_connection,
    validate_schema_name,
)


class PostgresAdapter:
    """Psycopg3 adapter bridging FastAPI/Orchestrator with `modules/postgres/` 3NF warehouse."""

    REQUIRED_TABLES = (
        "umkm_clean",
        "umkm_enrichment_log",
        "etl_audit_log",
        "rejected_records",
        "dq_metrics_snapshot",
    )

    def __init__(self, dsn: str, schema: str = "public") -> None:
        self.dsn = normalize_postgres_dsn(dsn)
        self.schema = validate_schema_name(schema)
        self._pool_lock = threading.Lock()
        self._pool: Any = None

    def _get_pool(self):
        if ConnectionPool is None:
            return None
        if self._pool is None:
            with self._pool_lock:
                if self._pool is None:
                    cloud = is_cloud_postgres_dsn(self.dsn)
                    self._pool = ConnectionPool(
                        self.dsn,
                        min_size=1,
                        max_size=6,
                        timeout=12.0,
                        open=True,
                        kwargs={
                            "prepare_threshold": None if cloud else 5,
                            "connect_timeout": 10 if cloud else 3,
                        },
                    )
        return self._pool

    def close(self) -> None:
        if self._pool is not None:
            self._pool.close()
            self._pool = None

    @contextmanager
    def _connect(self, *, row_factory: Any = None, connect_timeout: int | None = None):
        pool = self._get_pool()
        if pool is not None:
            with pool.connection() as conn:
                prev_factory = conn.row_factory
                if row_factory is not None:
                    conn.row_factory = row_factory
                try:
                    if self.schema != "public":
                        with conn.cursor() as cur:
                            cur.execute(f"SET search_path TO {self.schema}, public")
                    yield conn
                finally:
                    conn.row_factory = prev_factory if prev_factory is not None else tuple_row
            return

        with open_pg_connection(
            self.dsn,
            self.schema,
            row_factory=row_factory,
            connect_timeout=connect_timeout,
        ) as conn:
            yield conn

    def ping_and_verify_schema(self) -> tuple[bool, str, float]:
        start = time.perf_counter()
        try:
            with open_pg_connection(
                self.dsn,
                self.schema,
                connect_timeout=8 if is_cloud_postgres_dsn(self.dsn) else 2,
            ) as conn:
                with conn.cursor() as cur:
                    cur.execute(
                        """
                        SELECT table_name
                        FROM information_schema.tables
                        WHERE table_schema = %s
                          AND table_name = ANY(%s)
                        """,
                        (self.schema, list(self.REQUIRED_TABLES)),
                    )
                    found = {row[0] for row in cur.fetchall()}
            elapsed = round((time.perf_counter() - start) * 1000, 2)
            missing = set(self.REQUIRED_TABLES) - found
            label = "Supabase PostgreSQL" if "supabase." in self.dsn.lower() else "PostgreSQL 16"
            if missing:
                return (
                    False,
                    f"Terhubung ke {label} (schema `{self.schema}`), menunggu skema modules/postgres: {sorted(missing)}",
                    elapsed,
                )
            return True, f"{label} terhubung dan 5 tabel 3NF tersedia (schema `{self.schema}`)", elapsed
        except Exception as exc:
            elapsed = round((time.perf_counter() - start) * 1000, 2)
            return False, f"PostgreSQL tidak terjangkau ({type(exc).__name__})", elapsed

    def _has_upsert_proc(self, cur: psycopg.Cursor[Any]) -> bool:
        cur.execute(
            """
            SELECT 1
            FROM pg_proc p
            JOIN pg_namespace n ON n.oid = p.pronamespace
            WHERE n.nspname = %s
              AND p.proname = 'fn_upsert_umkm_batch_jsonb'
            LIMIT 1
            """,
            (self.schema,),
        )
        return cur.fetchone() is not None

    def upsert_batch(
        self,
        transform_result: TransformResult,
        audit: EtlAuditLog,
        snapshot: DqMetricsSnapshot,
    ) -> None:
        with self._connect(connect_timeout=12 if is_cloud_postgres_dsn(self.dsn) else 5) as conn:
            with conn.cursor() as cur:
                if self._has_upsert_proc(cur):
                    cur.execute(
                        "SELECT fn_upsert_umkm_batch_jsonb(%s::jsonb, %s::jsonb, %s::jsonb, %s::jsonb, %s::jsonb)",
                        (
                            json.dumps(audit.model_dump(mode="json")),
                            json.dumps(snapshot.model_dump(mode="json")),
                            json.dumps([r.model_dump(mode="json") for r in transform_result.clean_records]),
                            json.dumps([l.model_dump(mode="json") for l in transform_result.enrichment_logs]),
                            json.dumps([r.model_dump(mode="json") for r in transform_result.rejected_records]),
                        ),
                    )
                    conn.commit()
                    return

                for rec in transform_result.clean_records:
                    cur.execute(
                        """
                        INSERT INTO umkm_clean (
                            id_umkm, nama_usaha, nama_pemilik, kategori_sektor,
                            alamat_lengkap, kabupaten_kota, provinsi, nomor_kontak,
                            email, latitude, longitude, status_kurasi_bi,
                            data_quality_score, updated_at
                        )
                        VALUES (%s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s)
                        ON CONFLICT (id_umkm) DO UPDATE SET
                            nama_usaha = EXCLUDED.nama_usaha,
                            nama_pemilik = EXCLUDED.nama_pemilik,
                            kategori_sektor = EXCLUDED.kategori_sektor,
                            alamat_lengkap = EXCLUDED.alamat_lengkap,
                            kabupaten_kota = EXCLUDED.kabupaten_kota,
                            provinsi = EXCLUDED.provinsi,
                            nomor_kontak = COALESCE(EXCLUDED.nomor_kontak, umkm_clean.nomor_kontak),
                            email = COALESCE(EXCLUDED.email, umkm_clean.email),
                            latitude = COALESCE(EXCLUDED.latitude, umkm_clean.latitude),
                            longitude = COALESCE(EXCLUDED.longitude, umkm_clean.longitude),
                            status_kurasi_bi = EXCLUDED.status_kurasi_bi,
                            data_quality_score = EXCLUDED.data_quality_score,
                            updated_at = EXCLUDED.updated_at
                        """,
                        (
                            rec.id_umkm,
                            rec.nama_usaha,
                            rec.nama_pemilik,
                            rec.kategori_sektor,
                            rec.alamat_lengkap,
                            rec.kabupaten_kota,
                            rec.provinsi,
                            rec.nomor_kontak,
                            rec.email,
                            rec.latitude,
                            rec.longitude,
                            rec.status_kurasi_bi,
                            rec.data_quality_score,
                            rec.updated_at,
                        ),
                    )

                for log in transform_result.enrichment_logs:
                    cur.execute(
                        """
                        INSERT INTO umkm_enrichment_log (
                            id_log, id_umkm, field_diperkaya, nilai_lama, nilai_baru,
                            sumber_pengaya, metode_matching, confidence_score, timestamp_enrichment
                        )
                        VALUES (%s, %s, %s, %s, %s, %s, %s, %s, %s)
                        ON CONFLICT (id_log) DO NOTHING
                        """,
                        (
                            log.id_log,
                            log.id_umkm,
                            log.field_diperkaya,
                            log.nilai_lama,
                            log.nilai_baru,
                            log.sumber_pengaya,
                            log.metode_matching,
                            log.confidence_score,
                            log.timestamp_enrichment,
                        ),
                    )

                cur.execute(
                    """
                    INSERT INTO etl_audit_log (
                        run_id, batch_id, source_name, rows_in, rows_enriched,
                        rows_merged, rows_rejected, avg_dq_score, created_at
                    )
                    VALUES (%s, %s, %s, %s, %s, %s, %s, %s, %s)
                    ON CONFLICT (run_id) DO NOTHING
                    """,
                    (
                        audit.run_id,
                        audit.batch_id,
                        audit.source_name,
                        audit.rows_in,
                        audit.rows_enriched,
                        audit.rows_merged,
                        audit.rows_rejected,
                        audit.avg_dq_score,
                        audit.created_at,
                    ),
                )

                for rej in transform_result.rejected_records:
                    cur.execute(
                        """
                        INSERT INTO rejected_records (
                            reject_id, run_id, source_id, nama_usaha,
                            raw_reason, failed_rule, created_at
                        )
                        VALUES (%s, %s, %s, %s, %s, %s, %s)
                        ON CONFLICT (reject_id) DO NOTHING
                        """,
                        (
                            rej.reject_id,
                            rej.run_id,
                            rej.source_id,
                            rej.nama_usaha,
                            rej.raw_reason,
                            rej.failed_rule,
                            rej.created_at,
                        ),
                    )

                cur.execute(
                    """
                    INSERT INTO dq_metrics_snapshot (
                        snapshot_id, batch_id, raw_completeness_pct,
                        clean_completeness_pct, phone_validity_pct, avg_dq_score, recorded_at
                    )
                    VALUES (%s, %s, %s, %s, %s, %s, %s)
                    ON CONFLICT (snapshot_id) DO NOTHING
                    """,
                    (
                        snapshot.snapshot_id,
                        snapshot.batch_id,
                        snapshot.raw_completeness_pct,
                        snapshot.clean_completeness_pct,
                        snapshot.phone_validity_pct,
                        snapshot.avg_dq_score,
                        snapshot.recorded_at,
                    ),
                )
            conn.commit()

    def fetch_overview_metrics(self) -> dict[str, Any]:
        with self._connect(row_factory=dict_row) as conn:
            with conn.cursor() as cur:
                cur.execute(
                    "SELECT COUNT(*) AS total_clean, COALESCE(AVG(data_quality_score), 0) AS avg_dq FROM umkm_clean"
                )
                clean_row = cur.fetchone() or {"total_clean": 0, "avg_dq": 0}
                cur.execute("SELECT COUNT(*) AS total_enriched FROM umkm_enrichment_log")
                enr_row = cur.fetchone() or {"total_enriched": 0}
                cur.execute("SELECT COUNT(*) AS total_rejected FROM rejected_records")
                rej_row = cur.fetchone() or {"total_rejected": 0}
                cur.execute("SELECT COALESCE(SUM(rows_merged), 0) AS total_merged FROM etl_audit_log")
                mrg_row = cur.fetchone() or {"total_merged": 0}
                cur.execute(
                    "SELECT * FROM dq_metrics_snapshot ORDER BY recorded_at DESC LIMIT 1"
                )
                snap_row = cur.fetchone()
                cur.execute("SELECT * FROM etl_audit_log ORDER BY created_at DESC LIMIT 1")
                audit_row = cur.fetchone()
        return {
            "clean": clean_row,
            "enriched": enr_row["total_enriched"],
            "rejected": rej_row["total_rejected"],
            "merged": mrg_row["total_merged"],
            "snapshot": snap_row,
            "audit": audit_row,
        }

    def fetch_trends(self, limit: int = 12) -> list[DqMetricsSnapshot]:
        with self._connect(row_factory=dict_row) as conn:
            with conn.cursor() as cur:
                cur.execute(
                    "SELECT * FROM dq_metrics_snapshot ORDER BY recorded_at DESC LIMIT %s",
                    (limit,),
                )
                rows = cur.fetchall()
        rows.reverse()
        return [DqMetricsSnapshot(**r) for r in rows]

    def fetch_sectors_and_provinces(self) -> tuple[list[SectorBreakdownItem], list[ProvinceBreakdownItem], int]:
        with self._connect(row_factory=dict_row) as conn:
            with conn.cursor() as cur:
                cur.execute("SELECT COUNT(*) AS cnt FROM umkm_clean")
                total = (cur.fetchone() or {"cnt": 0})["cnt"] or 0
                denom = total or 1
                cur.execute(
                    """
                    SELECT kategori_sektor AS sector, COUNT(*) AS count,
                           ROUND(AVG(data_quality_score)::numeric, 1) AS avg_dq
                    FROM umkm_clean
                    GROUP BY kategori_sektor
                    ORDER BY count DESC
                    """
                )
                sec_rows = cur.fetchall()
                cur.execute(
                    """
                    SELECT provinsi, COUNT(*) AS count,
                           ROUND(AVG(data_quality_score)::numeric, 1) AS avg_dq
                    FROM umkm_clean
                    GROUP BY provinsi
                    ORDER BY count DESC
                    """
                )
                prov_rows = cur.fetchall()

        sectors = [
            SectorBreakdownItem(
                sector=r["sector"],
                count=r["count"],
                percentage=round((r["count"] / denom) * 100, 1),
                avg_dq_score=float(r["avg_dq"]),
            )
            for r in sec_rows
        ]
        provinces = [
            ProvinceBreakdownItem(
                provinsi=r["provinsi"],
                count=r["count"],
                avg_dq_score=float(r["avg_dq"]),
            )
            for r in prov_rows
        ]
        return sectors, provinces, total

    def fetch_live_logs(self, status: str = "ALL", search: str = "", limit: int = 50) -> list[LiveLogItem]:
        items: list[LiveLogItem] = []
        with self._connect(row_factory=dict_row) as conn:
            with conn.cursor() as cur:
                cur.execute(
                    """
                    SELECT e.id_log, e.id_umkm, COALESCE(u.nama_usaha, e.id_umkm) AS nama_usaha,
                           e.field_diperkaya, e.nilai_lama, e.nilai_baru,
                           e.sumber_pengaya, e.metode_matching, e.confidence_score, e.timestamp_enrichment
                    FROM umkm_enrichment_log e
                    LEFT JOIN umkm_clean u ON u.id_umkm = e.id_umkm
                    ORDER BY e.timestamp_enrichment DESC
                    LIMIT %s
                    """,
                    (limit,),
                )
                for r in cur.fetchall():
                    st = "MERGED" if "dedup" in r["field_diperkaya"].lower() else "ENRICHED"
                    items.append(
                        LiveLogItem(
                            log_id=r["id_log"],
                            timestamp=r["timestamp_enrichment"],
                            id_umkm=r["id_umkm"],
                            nama_usaha=r["nama_usaha"],
                            action_description=f"{r['field_diperkaya']}: {r['nilai_baru']} ({r['metode_matching']})",
                            field_name=r["field_diperkaya"],
                            old_value=r["nilai_lama"],
                            new_value=r["nilai_baru"],
                            source_enricher=r["sumber_pengaya"],
                            confidence_score=float(r["confidence_score"]),
                            status=st,  # type: ignore[arg-type]
                        )
                    )
                cur.execute(
                    "SELECT * FROM rejected_records ORDER BY created_at DESC LIMIT %s",
                    (limit,),
                )
                for r in cur.fetchall():
                    items.append(
                        LiveLogItem(
                            log_id=r["reject_id"],
                            timestamp=r["created_at"],
                            id_umkm=r["source_id"],
                            nama_usaha=r["nama_usaha"],
                            action_description=f"{r['raw_reason']} [{r['failed_rule']}]",
                            field_name="validation_gate",
                            old_value="invalid/missing",
                            new_value="REJECTED",
                            source_enricher="Quality Auditor",
                            confidence_score=None,
                            status="REJECTED",
                        )
                    )
        items.sort(key=lambda x: x.timestamp, reverse=True)
        if status and status.upper() != "ALL":
            items = [i for i in items if i.status == status.upper()]
        if search:
            q = search.lower()
            items = [
                i
                for i in items
                if q in i.id_umkm.lower()
                or q in i.nama_usaha.lower()
                or q in i.action_description.lower()
            ]
        return items[:limit]

    def list_umkm(
        self, search: str = "", sector: str = "", province: str = "", min_dq: float = 0.0, limit: int = 50, offset: int = 0
    ) -> UmkmListResponse:
        clauses = ["data_quality_score >= %s"]
        params: list[Any] = [min_dq]
        if search:
            clauses.append("(id_umkm ILIKE %s OR nama_usaha ILIKE %s OR kabupaten_kota ILIKE %s)")
            like = f"%{search}%"
            params.extend([like, like, like])
        if sector and sector != "ALL":
            clauses.append("kategori_sektor = %s")
            params.append(sector)
        if province and province != "ALL":
            clauses.append("provinsi = %s")
            params.append(province)

        where_sql = " AND ".join(clauses)
        with self._connect(row_factory=dict_row) as conn:
            with conn.cursor() as cur:
                cur.execute(f"SELECT COUNT(*) AS cnt FROM umkm_clean WHERE {where_sql}", params)
                total = (cur.fetchone() or {"cnt": 0})["cnt"]
                cur.execute(
                    f"SELECT * FROM umkm_clean WHERE {where_sql} ORDER BY updated_at DESC LIMIT %s OFFSET %s",
                    [*params, limit, offset],
                )
                rows = cur.fetchall()
        return UmkmListResponse(
            items=[UmkmCleanRecord(**r) for r in rows],
            total=total,
            limit=limit,
            offset=offset,
        )

    def fetch_umkm_by_id(self, id_umkm: str) -> tuple[UmkmCleanRecord | None, list[UmkmEnrichmentLog]]:
        with self._connect(row_factory=dict_row) as conn:
            with conn.cursor() as cur:
                cur.execute("SELECT * FROM umkm_clean WHERE id_umkm = %s", (id_umkm,))
                rec_row = cur.fetchone()
                if not rec_row:
                    return None, []
                cur.execute(
                    "SELECT * FROM umkm_enrichment_log WHERE id_umkm = %s ORDER BY timestamp_enrichment DESC",
                    (id_umkm,),
                )
                hist_rows = cur.fetchall()
        return UmkmCleanRecord(**rec_row), [
            UmkmEnrichmentLog(
                **h,
                nama_usaha=rec_row["nama_usaha"],
                action_status="MERGED" if "dedup" in str(h["field_diperkaya"]).lower() else "ENRICHED",
            )
            for h in hist_rows
        ]

    def fetch_audit_runs(self, limit: int = 20) -> tuple[list[EtlAuditLog], list[RejectedRecord]]:
        with self._connect(row_factory=dict_row) as conn:
            with conn.cursor() as cur:
                cur.execute("SELECT * FROM etl_audit_log ORDER BY created_at DESC LIMIT %s", (limit,))
                runs = [EtlAuditLog(**r) for r in cur.fetchall()]
                cur.execute("SELECT * FROM rejected_records ORDER BY created_at DESC LIMIT %s", (limit,))
                rejs = [RejectedRecord(**r) for r in cur.fetchall()]
        return runs, rejs

    def list_all_clean(self) -> list[UmkmCleanRecord]:
        with self._connect(row_factory=dict_row) as conn:
            with conn.cursor() as cur:
                cur.execute("SELECT * FROM umkm_clean")
                return [UmkmCleanRecord(**r) for r in cur.fetchall()]

    def export_table_rows(self) -> dict[str, list[dict[str, Any]]]:
        """Fetch all rows from all 5 warehouse tables for portable SQL backup dump."""
        result: dict[str, list[dict[str, Any]]] = {}
        with self._connect(row_factory=dict_row, connect_timeout=10 if is_cloud_postgres_dsn(self.dsn) else 5) as conn:
            with conn.cursor() as cur:
                for tbl in self.REQUIRED_TABLES:
                    cur.execute(f"SELECT * FROM {tbl}")
                    result[tbl] = [dict(r) for r in cur.fetchall()]
        return result
