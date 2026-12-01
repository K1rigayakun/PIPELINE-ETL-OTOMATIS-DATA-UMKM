"""Unit & Integration Tests untuk Modul PostgreSQL (modules/postgres).

Penanggung Jawab: Reza Pahlepi (241712010) - Data Modeling & PostgreSQL Lead.

Cakupan uji:
1. Validasi kontrak statis SQL (5 tabel 3NF, seluruh kolom kontrak, PK/FK, 14 indeks B-Tree,
   fungsi UPSERT ON CONFLICT, dan 6 view analitik dasbor).
2. Validasi kepatuhan protokol `PostgresWarehousePort` dari `backend/app/core/contracts.py`.
3. Integration tests langsung ke PostgreSQL 16 (aktif bila koneksi DSN tersedia):
   - Verifikasi objek DB (`tables`, `indexes`, `views`, `functions`)
   - Kompatibilitas langsung dengan `PostgresAdapter.ping_and_verify_schema()` milik backend
   - Idempotensi UPSERT (eksekusi batch 2x tidak membuat duplikasi & mempertahankan enrichment)
   - Penegakan constraint (DQ Score 0-100, format telepon E.164 `+62`, Foreign Key)
   - Performa query 4 panel dasbor (`<= 1 detik`)
"""

from __future__ import annotations

import asyncio
import os
import re
import sys
import unittest
from datetime import datetime, timedelta, timezone
from pathlib import Path

REPO_ROOT = Path(__file__).resolve().parent.parent.parent.parent
BACKEND_DIR = REPO_ROOT / "backend"
if str(REPO_ROOT) not in sys.path:
    sys.path.insert(0, str(REPO_ROOT))
if str(BACKEND_DIR) not in sys.path:
    sys.path.insert(0, str(BACKEND_DIR))

from modules.postgres.config import (
    POSTGRES_MODULE_DIR,
    REQUIRED_FUNCTIONS,
    REQUIRED_INDEXES,
    REQUIRED_TABLES,
    REQUIRED_VIEWS,
    PostgresSettings,
    is_cloud_postgres_dsn,
)
from modules.postgres.warehouse_port import PostgresWarehouseService

WIB = timezone(timedelta(hours=7))

EXPECTED_COLUMNS: dict[str, list[str]] = {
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


class TestPostgresStaticContracts(unittest.TestCase):
    """Pengujian statis DDL SQL, fungsi UPSERT, views, dan kontrak port (tanpa koneksi DB)."""

    @classmethod
    def setUpClass(cls) -> None:
        cls.schema_sql = (POSTGRES_MODULE_DIR / "01_init_schema.sql").read_text(encoding="utf-8")
        cls.upsert_sql = (POSTGRES_MODULE_DIR / "02_upsert_functions.sql").read_text(encoding="utf-8")
        cls.views_sql = (POSTGRES_MODULE_DIR / "03_dashboard_views.sql").read_text(encoding="utf-8")

    def test_no_shell_scripts_in_initdb_root(self) -> None:
        """Pastikan tidak ada file .sh di root modules/postgres/ agar tidak ikut dieksekusi Docker init."""
        root_sh = list(POSTGRES_MODULE_DIR.glob("*.sh"))
        self.assertEqual(root_sh, [], f"File .sh tidak boleh di root initdb: {root_sh}")

    def test_all_five_tables_and_columns_defined(self) -> None:
        for table, columns in EXPECTED_COLUMNS.items():
            self.assertRegex(
                self.schema_sql,
                rf"CREATE\s+TABLE\s+IF\s+NOT\s+EXISTS\s+{table}\b",
                f"Tabel {table} belum didefinisikan di 01_init_schema.sql",
            )
            for col in columns:
                self.assertRegex(
                    self.schema_sql,
                    rf"\b{col}\b",
                    f"Kolom {table}.{col} tidak ditemukan di 01_init_schema.sql",
                )

    def test_foreign_keys_and_indexes_defined(self) -> None:
        self.assertIn("REFERENCES umkm_clean (id_umkm)", self.schema_sql)
        self.assertIn("REFERENCES etl_audit_log (run_id)", self.schema_sql)
        for idx in REQUIRED_INDEXES:
            self.assertIn(idx, self.schema_sql, f"Indeks wajib {idx} belum didefinisikan")

    def test_upsert_functions_use_on_conflict(self) -> None:
        self.assertIn("ON CONFLICT (id_umkm) DO UPDATE", self.upsert_sql)
        for fn_name in REQUIRED_FUNCTIONS:
            self.assertRegex(
                self.upsert_sql,
                rf"CREATE\s+OR\s+REPLACE\s+FUNCTION\s+{fn_name}\b",
                f"Fungsi {fn_name} belum didefinisikan di 02_upsert_functions.sql",
            )

    def test_dashboard_views_defined(self) -> None:
        for view_name in REQUIRED_VIEWS:
            self.assertRegex(
                self.views_sql,
                rf"CREATE\s+OR\s+REPLACE\s+VIEW\s+{view_name}\b",
                f"View {view_name} belum didefinisikan di 03_dashboard_views.sql",
            )

    def test_implements_backend_postgres_warehouse_port(self) -> None:
        """Pastikan PostgresWarehouseService memenuhi protokol runtime_checkable PostgresWarehousePort."""
        try:
            from app.core.contracts import PostgresWarehousePort
        except ImportError:
            self.skipTest("Dependensi backend (pydantic) tidak terpasang pada interpreter aktif.")

        service = PostgresWarehouseService(dsn="postgresql://umkm_admin:umkm_secret_password@localhost:5432/umkm_warehouse")
        self.assertIsInstance(service, PostgresWarehousePort)


def _resolve_live_dsn() -> str | None:
    dsn = os.getenv("TEST_POSTGRES_DSN", "").strip()
    if not dsn:
        return None
    if is_cloud_postgres_dsn(dsn) and os.getenv("ALLOW_DESTRUCTIVE_CLOUD_TESTS", "").lower() != "true":
        return None
    try:
        import psycopg

        with psycopg.connect(dsn, connect_timeout=2) as conn:
            with conn.cursor() as cur:
                cur.execute("SELECT 1")
        return dsn
    except Exception:
        return None


class TestPostgresLiveIntegration(unittest.TestCase):
    """Integration tests langsung ke PostgreSQL 16 (dijalankan otomatis bila PostgreSQL aktif)."""

    live_dsn: str | None = None
    service: PostgresWarehouseService

    @classmethod
    def setUpClass(cls) -> None:
        cls.live_dsn = _resolve_live_dsn()
        if not cls.live_dsn:
            raise unittest.SkipTest(
                "PostgreSQL 16 tidak terjangkau pada DSN aktif; set TEST_POSTGRES_DSN atau nyalakan Docker."
            )
        cls.service = PostgresWarehouseService(dsn=cls.live_dsn)
        cls.service.apply_sql_scripts()

    def setUp(self) -> None:
        with self.service._connect() as conn:
            with conn.cursor() as cur:
                cur.execute(
                    """
                    TRUNCATE TABLE
                        umkm_enrichment_log,
                        rejected_records,
                        dq_metrics_snapshot,
                        etl_audit_log,
                        umkm_clean
                    RESTART IDENTITY CASCADE
                    """
                )
            conn.commit()

    def test_01_all_warehouse_objects_present(self) -> None:
        report = self.service.verify_warehouse_objects()
        self.assertTrue(report["ok"], f"Objek warehouse tidak lengkap: {report}")
        self.assertEqual(len(report["tables_found"]), len(REQUIRED_TABLES))
        self.assertEqual(len(report["indexes_found"]), len(REQUIRED_INDEXES))
        self.assertEqual(len(report["views_found"]), len(REQUIRED_VIEWS))
        self.assertEqual(len(report["functions_found"]), len(REQUIRED_FUNCTIONS))

    def test_02_backend_postgres_adapter_compatibility(self) -> None:
        try:
            from app.repositories.postgres_adapter import PostgresAdapter
        except ImportError:
            self.skipTest("Dependensi backend (pydantic) tidak terpasang pada interpreter aktif.")

        adapter = PostgresAdapter(self.live_dsn)  # type: ignore[arg-type]
        ok, msg, _ = adapter.ping_and_verify_schema()
        self.assertTrue(ok, f"PostgresAdapter backend gagal memverifikasi skema: {msg}")

    def test_03_idempotent_upsert_batch_and_enrichment_preservation(self) -> None:
        now = datetime.now(WIB)
        batch_clean = [
            {
                "id_umkm": "BI-UMKM-TEST-001",
                "nama_usaha": "Batik Canting Mas",
                "nama_pemilik": "Siti Rahmawati",
                "kategori_sektor": "Fashion & Wastra",
                "alamat_lengkap": "Jl. Slamet Riyadi No. 214, Laweyan",
                "kabupaten_kota": "Surakarta",
                "provinsi": "Jawa Tengah",
                "nomor_kontak": "+6281227408812",
                "email": "kontak@cantingmas.id",
                "latitude": -7.5696,
                "longitude": 110.8012,
                "status_kurasi_bi": "Kurasi Nasional KKI",
                "data_quality_score": 96.5,
                "updated_at": now.isoformat(),
            },
            {
                "id_umkm": "BI-UMKM-TEST-002",
                "nama_usaha": "Keripik Tempe Sanan Putra",
                "nama_pemilik": "Agus Prasetyo",
                "kategori_sektor": "Kuliner & F&B",
                "alamat_lengkap": "Jl. Sanan No. 42, Blimbing",
                "kabupaten_kota": "Malang",
                "provinsi": "Jawa Timur",
                "nomor_kontak": "+6281233445566",
                "email": None,
                "latitude": -7.9547,
                "longitude": 112.6462,
                "status_kurasi_bi": "Kurasi Nasional KKI",
                "data_quality_score": 91.0,
                "updated_at": now.isoformat(),
            },
        ]
        batch_enr = [
            {
                "id_log": "LOG-TEST-001",
                "id_umkm": "BI-UMKM-TEST-002",
                "field_diperkaya": "alamat_lengkap",
                "nilai_lama": "(kosong)",
                "nilai_baru": "Jl. Sanan No. 42, Blimbing",
                "sumber_pengaya": "Satu Data Indonesia",
                "metode_matching": "Fuzzy Match (0.93)",
                "confidence_score": 0.93,
                "timestamp_enrichment": now.isoformat(),
            }
        ]
        batch_audit = {
            "run_id": "RUN-TEST-001",
            "batch_id": "BATCH-TEST-001",
            "source_name": "KKI BI + Satu Data Indonesia",
            "rows_in": 3,
            "rows_enriched": 1,
            "rows_merged": 0,
            "rows_rejected": 1,
            "avg_dq_score": 93.75,
            "created_at": now.isoformat(),
        }
        batch_rej = [
            {
                "reject_id": "REJ-TEST-001",
                "run_id": "RUN-TEST-001",
                "source_id": "SDI-UMKM-ERR-01",
                "nama_usaha": "Usaha Tanpa Kontak",
                "raw_reason": "Nomor kontak tidak valid/kosong",
                "failed_rule": "MANDATORY_CONTACT_E164",
                "created_at": now.isoformat(),
            }
        ]
        batch_snap = {
            "snapshot_id": "SNAP-TEST-001",
            "batch_id": "BATCH-TEST-001",
            "raw_completeness_pct": 72.5,
            "clean_completeness_pct": 95.0,
            "phone_validity_pct": 100.0,
            "avg_dq_score": 93.75,
            "recorded_at": now.isoformat(),
        }

        # Pemuatan pertama via async PostgresWarehousePort
        asyncio.run(
            self.service.upsert_clean_batch(
                batch_audit, batch_snap, batch_clean, batch_enr, batch_rej
            )
        )
        counts_first = self.service.get_table_row_counts()
        self.assertEqual(counts_first["umkm_clean"], 2)
        self.assertEqual(counts_first["umkm_enrichment_log"], 1)
        self.assertEqual(counts_first["etl_audit_log"], 1)
        self.assertEqual(counts_first["rejected_records"], 1)
        self.assertEqual(counts_first["dq_metrics_snapshot"], 1)

        # Replay batch yang sama dengan skor baru + email NULL (harus tetap pertahankan email lama)
        batch_clean_replay = [
            {
                **batch_clean[0],
                "email": None,
                "data_quality_score": 98.0,
                "updated_at": (now + timedelta(seconds=5)).isoformat(),
            },
            batch_clean[1],
        ]
        asyncio.run(
            self.service.upsert_clean_batch(
                batch_audit, batch_snap, batch_clean_replay, batch_enr, batch_rej
            )
        )
        counts_second = self.service.get_table_row_counts()
        self.assertEqual(counts_second, counts_first, "UPSERT harus idempoten tanpa baris duplikat")

        with self.service._connect() as conn:
            with conn.cursor() as cur:
                cur.execute(
                    "SELECT email, data_quality_score FROM umkm_clean WHERE id_umkm = %s",
                    ("BI-UMKM-TEST-001",),
                )
                row = cur.fetchone()
                self.assertEqual(row["email"], "kontak@cantingmas.id")
                self.assertEqual(float(row["data_quality_score"]), 98.0)

    def test_04_constraints_reject_invalid_data(self) -> None:
        import psycopg

        # Nomor telepon non-E.164 harus ditolak CHECK constraint
        with self.assertRaises(psycopg.errors.CheckViolation):
            with self.service._connect() as conn:
                with conn.cursor() as cur:
                    cur.execute(
                        """
                        INSERT INTO umkm_clean (
                            id_umkm, nama_usaha, nama_pemilik, kategori_sektor,
                            alamat_lengkap, kabupaten_kota, provinsi, nomor_kontak,
                            data_quality_score
                        )
                        VALUES (
                            'ERR-PHONE', 'Toko Uji', 'Budi', 'Kuliner & F&B',
                            'Jl. Uji 1', 'Medan', 'Sumatera Utara', '0812-3456-7890',
                            90.0
                        )
                        """
                    )
                conn.commit()

        # Data quality score > 100 harus ditolak CHECK constraint
        with self.assertRaises(psycopg.errors.CheckViolation):
            with self.service._connect() as conn:
                with conn.cursor() as cur:
                    cur.execute(
                        """
                        INSERT INTO umkm_clean (
                            id_umkm, nama_usaha, nama_pemilik, kategori_sektor,
                            alamat_lengkap, kabupaten_kota, provinsi, nomor_kontak,
                            data_quality_score
                        )
                        VALUES (
                            'ERR-DQ', 'Toko Uji 2', 'Ani', 'Kuliner & F&B',
                            'Jl. Uji 2', 'Medan', 'Sumatera Utara', '+6281234567890',
                            150.0
                        )
                        """
                    )
                conn.commit()

    def test_05_dashboard_views_and_query_latency(self) -> None:
        # Muat 1 batch uji lalu cek hasil seluruh 4 panel + performa < 1000 ms
        self.test_03_idempotent_upsert_batch_and_enrichment_preservation()
        snap = self.service.fetch_dashboard_snapshot()
        self.assertEqual(int(snap["kpi"]["total_clean_umkm"]), 2)
        self.assertEqual(int(snap["kpi"]["total_enriched_fields"]), 1)
        self.assertEqual(int(snap["kpi"]["total_rejected_records"]), 1)
        self.assertEqual(len(snap["sectors"]), 2)
        self.assertEqual(len(snap["provinces"]), 2)
        self.assertEqual(len(snap["live_logs"]), 2)
        self.assertEqual(int(snap["reconciliation"]["pg_accounted_total"]), 3)

        benchmarks = self.service.benchmark_dashboard_queries()
        for item in benchmarks:
            self.assertTrue(
                item["within_1s_target"],
                f"Query {item['query']} melebihi batas 1 detik: {item['elapsed_ms']} ms",
            )


if __name__ == "__main__":
    unittest.main()
