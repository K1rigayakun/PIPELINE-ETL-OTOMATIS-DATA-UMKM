"""Automated Unit & Integration Test Suite — Modul QA, Rekonsiliasi & Verifikasi Restore.

Penanggung Jawab: Habil Rizky Tazir (241712030)

Menjalankan seluruh verifikasi tanpa ketergantungan eksternal:
  python -m unittest discover -s modules/qa/tests -v
"""

from __future__ import annotations

import asyncio
import inspect
import shutil
import tempfile
import unittest
import zipfile
from pathlib import Path
from typing import Any, Dict, List

from modules.qa.adapter import FixtureHybridQAAdapter
from modules.qa.config import QASettings
from modules.qa.dq_validator import (
    DataQualityValidator,
    is_valid_e164_id,
    is_valid_indonesia_coord,
    normalize_business_name,
)
from modules.qa.performance_eval import PerformanceEvaluator
from modules.qa.reconciliation import HybridReconciliationService
from modules.qa.scale_test_harness import build_scale_test_fixture
from modules.qa.verify_restore_zip import verify_backup_zip


class _FakeSandboxStore:
    """Tiruan ringan struktur atribut `SandboxHybridStore` milik backend Michael."""

    active_mode = "sandbox"

    def __init__(self) -> None:
        self.raw_documents: Dict[str, Dict[str, Any]] = {
            "RAW_BI_BI-UMKM-001": {
                "_id": "RAW_BI_BI-UMKM-001",
                "source_id": "BI-UMKM-001",
                "source_name": "Bank Indonesia - Karya Kreatif Indonesia",
                "source_url": "https://www.karyakreatifindonesia.co.id/produk-umkm-kki",
                "batch_id": "BATCH-01",
                "extracted_at": "2026-12-01T10:00:00+07:00",
                "raw_payload": {"nama_usaha": "Kopi Kenangan Senja", "kota": "Bandung"},
            },
            "RAW_SDI_SDI-UMKM-501": {
                "_id": "RAW_SDI_SDI-UMKM-501",
                "source_id": "SDI-UMKM-501",
                "source_name": "Portal Satu Data Indonesia",
                "source_url": "https://data.go.id/dataset",
                "batch_id": "BATCH-01",
                "extracted_at": "2026-12-01T10:00:01+07:00",
                "raw_payload": {"nama_usaha": "CV Kopi Kenangan Senja", "kota": "Bandung"},
            },
            "RAW_SDI_SDI-UMKM-503": {
                "_id": "RAW_SDI_SDI-UMKM-503",
                "source_id": "SDI-UMKM-503",
                "source_name": "Portal Satu Data Indonesia",
                "source_url": "https://data.go.id/dataset",
                "batch_id": "BATCH-01",
                "extracted_at": "2026-12-01T10:00:02+07:00",
                "raw_payload": {"nama_usaha": "Rotan Cirebon", "kota": "Cirebon", "kontak": ""},
            },
        }
        self.source_metadata_logs: List[Dict[str, Any]] = [
            {
                "batch_id": "BATCH-01",
                "source_name": "Mixed",
                "source_url": "https://data.go.id",
                "fetched_count": 3,
                "status": "SUCCESS",
            }
        ]
        self.clean_records: Dict[str, Dict[str, Any]] = {
            "BI-UMKM-001": {
                "id_umkm": "BI-UMKM-001",
                "nama_usaha": "Kopi Kenangan Senja",
                "kabupaten_kota": "Bandung",
            }
        }
        self.enrichment_logs: List[Dict[str, Any]] = [
            {
                "id_log": "LOG-01",
                "id_umkm": "BI-UMKM-001",
                "field_diperkaya": "entity_deduplication",
                "nilai_lama": "CV Kopi Kenangan Senja (SDI-UMKM-501)",
                "nilai_baru": "Digabung ke golden record BI-UMKM-001",
                "action_status": "MERGED",
            }
        ]
        self.rejected_records: List[Dict[str, Any]] = [
            {
                "reject_id": "REJ-01",
                "run_id": "RUN-01",
                "source_id": "SDI-UMKM-503",
                "nama_usaha": "Rotan Cirebon",
                "raw_reason": "Kontak kosong",
                "failed_rule": "MANDATORY_CONTACT_E164",
            }
        ]
        self.audit_runs: List[Dict[str, Any]] = [
            {"run_id": "RUN-01", "batch_id": "BATCH-01", "rows_in": 3, "rows_merged": 1, "rows_rejected": 1}
        ]
        self.dq_snapshots: List[Dict[str, Any]] = []


class TestDQRulesUnit(unittest.TestCase):
    """Pengujian unit aturan validasi E.164, normalisasi prefiks usaha, dan koordinat GPS."""

    def test_phone_e164_validation(self) -> None:
        self.assertTrue(is_valid_e164_id("+6281227408812"))
        self.assertTrue(is_valid_e164_id("+62217890123"))
        self.assertFalse(is_valid_e164_id("0812-2740-8812"))
        self.assertFalse(is_valid_e164_id("81804223311"))
        self.assertFalse(is_valid_e164_id("+62081227408812"))
        self.assertFalse(is_valid_e164_id(""))
        self.assertFalse(is_valid_e164_id(None))

    def test_business_name_prefix_normalization(self) -> None:
        self.assertEqual(normalize_business_name("CV Batik Canting Mas"), "batik canting mas")
        self.assertEqual(normalize_business_name("PT. Songket Palembang"), "songket palembang")
        self.assertEqual(normalize_business_name("UD Anyaman Bambu"), "anyaman bambu")

    def test_indonesia_coordinate_bounds(self) -> None:
        self.assertTrue(is_valid_indonesia_coord(-7.5696, 110.8012))  # Surakarta
        self.assertTrue(is_valid_indonesia_coord(4.6275, 96.8469))    # Takengon, Aceh
        self.assertFalse(is_valid_indonesia_coord(35.6762, 139.6503)) # Tokyo
        self.assertFalse(is_valid_indonesia_coord(None, 110.0))


class TestReconciliationPortContract(unittest.TestCase):
    """Memastikan `HybridReconciliationService` memenuhi kontrak `ReconciliationPort` Michael."""

    def test_implements_reconciliation_port_async_signature(self) -> None:
        store = _FakeSandboxStore()
        service = HybridReconciliationService(hybrid_store=store, mode="sandbox")
        self.assertTrue(hasattr(service, "reconcile_counts"))
        self.assertTrue(inspect.iscoroutinefunction(service.reconcile_counts))

        counts = asyncio.run(service.reconcile_counts())
        self.assertIsInstance(counts, dict)
        self.assertTrue(all(isinstance(k, str) and isinstance(v, int) for k, v in counts.items()))
        self.assertEqual(counts["mongo_unique_source_ids"], 3)
        self.assertEqual(counts["pg_clean_total"], 1)
        self.assertEqual(counts["pg_merged_total"], 1)
        self.assertEqual(counts["pg_rejected_total"], 1)
        self.assertEqual(counts["orphan_in_mongo"], 0)
        self.assertEqual(counts["orphan_in_postgres"], 0)
        self.assertEqual(counts["unaccounted_delta"], 0)


class TestFullScaleQAAndRestoreVerification(unittest.TestCase):
    """Pengujian integrasi skala target proposal (500-1.500 UMKM), deteksi anomali, & restore ZIP."""

    def setUp(self) -> None:
        self.tmp_dir = Path(tempfile.mkdtemp(prefix="habil_qa_test_"))
        self.fixture_dir = self.tmp_dir / "fixture"
        self.settings = QASettings(fixture_dir=self.fixture_dir, report_dir=self.tmp_dir / "reports")

    def tearDown(self) -> None:
        shutil.rmtree(self.tmp_dir, ignore_errors=True)

    def test_scale_600_umkm_passes_all_dq_reconciliation_and_perf(self) -> None:
        build_scale_test_fixture(self.fixture_dir, total_raw=600, seed=101, inject_anomalies=False)
        adapter = FixtureHybridQAAdapter(self.fixture_dir)
        try:
            dq = DataQualityValidator(adapter, self.settings, "fixture").run()
            self.assertTrue(dq.overall_passed, msg=f"DQ failed: {dq.to_dict()}")
            self.assertTrue(dq.summary["scale_target_met"])
            self.assertGreaterEqual(dq.summary["clean_completeness_pct"], 95.0)
            self.assertGreaterEqual(dq.summary["avg_dq_score"], 90.0)

            recon_svc = HybridReconciliationService(adapter=adapter, settings=self.settings, mode="fixture")
            recon = recon_svc.reconcile_sync()
            self.assertTrue(recon.passed, msg=f"Reconciliation failed: {recon.to_dict()}")
            self.assertEqual(recon.orphan_in_mongo_count, 0)
            self.assertEqual(recon.orphan_in_postgres_count, 0)

            perf = PerformanceEvaluator(adapter, self.settings, "fixture").run()
            self.assertTrue(perf.overall_passed)
            self.assertGreaterEqual(perf.throughput_rps, 50.0)
            self.assertLessEqual(perf.e2e_latency_p95_sec, 5.0)
        finally:
            adapter.close()

    def test_anomaly_injection_caught_by_dq_and_reconciler(self) -> None:
        build_scale_test_fixture(self.fixture_dir, total_raw=200, seed=202, inject_anomalies=True)
        adapter = FixtureHybridQAAdapter(self.fixture_dir)
        try:
            dq = DataQualityValidator(adapter, self.settings, "fixture").run()
            self.assertFalse(dq.overall_passed)
            by_id = {c.check_id: c for c in dq.checks}
            self.assertFalse(by_id["DQ-03"].passed)  # telepon non-E.164
            self.assertFalse(by_id["DQ-05"].passed)  # koordinat Tokyo
            self.assertFalse(by_id["DQ-07"].passed)  # sektor tak baku

            recon = HybridReconciliationService(adapter=adapter, settings=self.settings, mode="fixture").reconcile_sync()
            self.assertFalse(recon.passed)
            self.assertEqual(recon.orphan_in_mongo_count, 1)
            self.assertIn("BI-ORPHAN-9999", recon.orphan_in_mongo_samples)
            self.assertEqual(recon.orphan_in_postgres_count, 1)
            self.assertIn("BI-ANOMALI-0001", recon.orphan_in_postgres_samples)
        finally:
            adapter.close()

    def test_restore_zip_100_percent_with_and_without_manifest(self) -> None:
        info = build_scale_test_fixture(self.fixture_dir, total_raw=200, seed=303, inject_anomalies=False)
        zip_with_manifest = Path(info["test_backup_zip"])

        # 1. Uji arsip ZIP dengan manifest SHA-256
        res1 = verify_backup_zip(zip_with_manifest, settings=self.settings, mode="sandbox-verify")
        self.assertTrue(res1.passed, msg=f"Restore errors: {res1.errors}")
        self.assertEqual(res1.recovery_pct, 100.0)
        self.assertTrue(res1.checksums_checked)
        self.assertTrue(res1.checksums_ok)

        # 2. Uji arsip ZIP polos (hanya pg_dump .sql + mongoexport .json tanpa manifest.json)
        plain_zip = self.tmp_dir / "plain_backup.zip"
        with zipfile.ZipFile(zip_with_manifest, "r") as zin, zipfile.ZipFile(plain_zip, "w") as zout:
            for item in zin.infolist():
                if item.filename != "manifest.json":
                    zout.writestr(item, zin.read(item.filename))

        res2 = verify_backup_zip(plain_zip, settings=self.settings, mode="sandbox-verify")
        self.assertTrue(res2.passed, msg=f"Plain restore errors: {res2.errors}")
        self.assertEqual(res2.recovery_pct, 100.0)
        self.assertFalse(res2.checksums_checked)

    def test_restore_zip_detects_corrupted_checksum(self) -> None:
        info = build_scale_test_fixture(self.fixture_dir, total_raw=100, seed=404, inject_anomalies=False)
        orig_zip = Path(info["test_backup_zip"])
        tampered_zip = self.tmp_dir / "tampered.zip"

        with zipfile.ZipFile(orig_zip, "r") as zin, zipfile.ZipFile(tampered_zip, "w") as zout:
            for item in zin.infolist():
                raw = zin.read(item.filename)
                if item.filename.endswith("source_metadata_logs.json"):
                    raw += b"\n"
                zout.writestr(item, raw)

        res = verify_backup_zip(tampered_zip, settings=self.settings, mode="sandbox-verify")
        self.assertFalse(res.passed)
        self.assertFalse(res.checksums_ok)


if __name__ == "__main__":
    unittest.main()
