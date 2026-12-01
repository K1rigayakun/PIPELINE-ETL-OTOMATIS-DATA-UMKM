"""Orkestrator CLI Terpadu Modul QA, Rekonsiliasi & Verifikasi Restore ZIP.

Penanggung Jawab: Habil Rizky Tazir (241712030) — QA, Rekonsiliasi & Dokumentasi.

Contoh penggunaan:
  # 1. Uji skala penuh 1.000 entitas UMKM (mode fixture mandiri, tanpa Docker):
  python -m modules.qa.run_qa_suite --mode fixture --scale 1000

  # 2. Uji produksi terintegrasi dengan Docker Compose tim (PostgreSQL + MongoDB + FastAPI):
  python -m modules.qa.run_qa_suite --mode live --check-api --backup-zip backups/backup_umkm.zip --restore-mode docker
"""

from __future__ import annotations

import argparse
import json
import shutil
import sys
from datetime import datetime, timedelta, timezone
from pathlib import Path
from typing import Any, Dict, Optional

REPO_ROOT = Path(__file__).resolve().parent.parent.parent
if str(REPO_ROOT) not in sys.path:
    sys.path.insert(0, str(REPO_ROOT))

from modules.qa.adapter import create_qa_adapter
from modules.qa.config import get_qa_settings
from modules.qa.dq_validator import DataQualityValidator, render_dq_markdown
from modules.qa.performance_eval import PerformanceEvaluator, render_perf_markdown
from modules.qa.reconciliation import HybridReconciliationService, render_reconciliation_markdown
from modules.qa.scale_test_harness import build_scale_test_fixture
from modules.qa.verify_restore_zip import render_restore_markdown, verify_backup_zip

WIB = timezone(timedelta(hours=7))


def build_consolidated_markdown(
    generated_at: str,
    mode: str,
    dq_report: Any,
    recon_report: Any,
    perf_report: Any,
    restore_report: Optional[Any],
) -> str:
    restore_ok = restore_report.passed if restore_report is not None else True
    all_pass = dq_report.overall_passed and recon_report.passed and perf_report.overall_passed and restore_ok
    max_panel_ms = max((p.max_ms for p in perf_report.dashboard_query_timings), default=0.0)
    s = dq_report.summary

    restore_val = (
        f"{restore_report.recovery_pct}% pulih utuh (SHA-256 {'OK' if restore_report.checksums_ok else 'N/A'})"
        if restore_report is not None
        else "Belum diuji (sertakan `--backup-zip`)"
    )
    restore_status = ("PASS" if restore_report.passed else "FAIL") if restore_report is not None else "SKIPPED"

    lines = [
        "# Laporan Konsolidasi QA, Rekonsiliasi & Verifikasi Restore Capstone MSBD",
        "",
        "- **Penanggung Jawab**: Habil Rizky Tazir (241712030) — QA, Rekonsiliasi & Dokumentasi",
        f"- **Waktu Eksekusi**: `{generated_at}`",
        f"- **Mode Pengujian**: `{mode}`",
        f"- **Skala Data Diuji**: `{s['mongo_raw_documents']}` dokumen mentah lintas `{s['provinces_covered']}` provinsi",
        f"- **Status Keseluruhan**: **{'LULUS SEMUA TARGET (ALL PASS)' if all_pass else 'PERLU PERBAIKAN (FAILED)'}**",
        "",
        "## Matriks Hasil Evaluasi vs Target Proposal (Bagian G)",
        "",
        "| Aspek Evaluasi | Metrik Pengukuran | Target Proposal | Hasil Aktual | Status |",
        "| --- | --- | --- | --- | :-: |",
        f"| Latensi End-to-End | Waktu event masuk hingga siap di warehouse/dasbor | <= 5 detik | Avg {perf_report.e2e_latency_avg_sec:.3f} dtk (P95: {perf_report.e2e_latency_p95_sec:.3f} dtk) | **{'PASS' if perf_report.e2e_latency_passed else 'FAIL'}** |",
        f"| Throughput ETL | Kecepatan pemrosesan transformasi & validasi | >= 50 record/detik | {perf_report.throughput_rps:,.2f} record/detik | **{'PASS' if perf_report.throughput_passed else 'FAIL'}** |",
        f"| Kualitas Data | Completeness & rata-rata Data Quality Score | Completeness >= 95%, DQ >= 90/100 | Completeness {s['clean_completeness_pct']}% (+{s['completeness_gain_pct']} poin), Avg DQ {s['avg_dq_score']}/100 | **{'PASS' if dq_report.overall_passed else 'FAIL'}** |",
        f"| Konsistensi Lintas DB | Rekonsiliasi MongoDB vs PostgreSQL | 0 orphan / selisih tak tercatat | {recon_report.orphan_in_mongo_count} orphan MongoDB, {recon_report.orphan_in_postgres_count} orphan PG | **{'PASS' if recon_report.passed else 'FAIL'}** |",
        f"| Performa Dasbor | Waktu eksekusi query API/DB tiap panel | <= 1 detik (1.000 ms) | Maksimum {max_panel_ms:.3f} ms | **{'PASS' if all(p.passed for p in perf_report.dashboard_query_timings) else 'FAIL'}** |",
        f"| Pemulihan (Backup/Restore) | Uji restore arsip ZIP (`pg_dump` + `mongoexport`) | 100% data & skema pulih utuh | {restore_val} | **{restore_status}** |",
        "",
        "---",
        "",
        render_dq_markdown(dq_report),
        "---",
        "",
        render_reconciliation_markdown(recon_report),
        "---",
        "",
        render_perf_markdown(perf_report),
    ]
    if restore_report is not None:
        lines.extend(["---", "", render_restore_markdown(restore_report)])
    return "\n".join(lines)


def main() -> None:
    parser = argparse.ArgumentParser(description="Orkestrator QA, Rekonsiliasi & Verifikasi Restore (Habil)")
    parser.add_argument("--mode", choices=["fixture", "live"], default="fixture")
    parser.add_argument("--scale", type=int, default=1000, help="Skala uji fixture UMKM (target 500-1500, default: 1000)")
    parser.add_argument("--backup-zip", type=Path, default=None, help="Path file arsip backup ZIP untuk verifikasi restore")
    parser.add_argument(
        "--restore-mode",
        choices=["sandbox-verify", "docker", "local-pg-mongo"],
        default=None,
        help="Mode uji restore ZIP",
    )
    parser.add_argument("--check-api", action="store_true", help="Benchmark HTTP endpoint FastAPI live")
    parser.add_argument("--keep-fixture", action="store_true", help="Pertahankan direktori sementara fixture QA")
    args = parser.parse_args()

    settings = get_qa_settings()
    settings.report_dir.mkdir(parents=True, exist_ok=True)

    zip_to_verify: Optional[Path] = args.backup_zip
    created_fixture = False

    if args.mode == "fixture":
        print(f"[1/4] Membangun fixture uji skala penuh ({args.scale} entitas UMKM lintas 12 provinsi)...")
        info = build_scale_test_fixture(settings.fixture_dir, total_raw=args.scale, seed=42)
        created_fixture = True
        if zip_to_verify is None:
            zip_to_verify = Path(info["test_backup_zip"])
        restore_mode = args.restore_mode or "sandbox-verify"
    else:
        print("[1/4] Mode LIVE: membaca langsung PostgreSQL 16 & MongoDB 7...")
        restore_mode = args.restore_mode or "docker"

    try:
        adapter = create_qa_adapter(settings, mode=args.mode, fixture_dir=settings.fixture_dir)
        try:
            print("[2/4] Menjalankan Data Quality QA Suite (8 dimensi validasi)...")
            dq_report = DataQualityValidator(adapter, settings, args.mode).run()

            print("[3/4] Menjalankan Job Rekonsiliasi Lintas Database (ReconciliationPort)...")
            recon_service = HybridReconciliationService(adapter=adapter, settings=settings, mode=args.mode)
            recon_report = recon_service.reconcile_sync()

            print("[4/4] Menjalankan Evaluasi Performa (Query Dasbor, Throughput & Latensi)...")
            perf_report = PerformanceEvaluator(adapter, settings, args.mode).run(check_api=args.check_api)
        finally:
            adapter.close()

        restore_report = None
        if zip_to_verify is not None:
            print(f"[+] Menjalankan Verifikasi Restore Backup ZIP ({restore_mode}): {zip_to_verify.name}")
            restore_report = verify_backup_zip(zip_to_verify, settings=settings, mode=restore_mode)

        generated_at = datetime.now(WIB).isoformat()
        all_passed = (
            dq_report.overall_passed
            and recon_report.passed
            and perf_report.overall_passed
            and (restore_report.passed if restore_report is not None else True)
        )

        payload: Dict[str, Any] = {
            "generated_at": generated_at,
            "mode": args.mode,
            "scale_tested": dq_report.summary["mongo_raw_documents"],
            "all_passed": all_passed,
            "dq": dq_report.to_dict(),
            "reconciliation": recon_report.to_dict(),
            "performance": perf_report.to_dict(),
            "restore": restore_report.to_dict() if restore_report is not None else None,
        }

        summary_json = settings.report_dir / "qa_summary.json"
        summary_md = settings.report_dir / "qa_evaluation_report.md"
        summary_json.write_text(json.dumps(payload, indent=2, ensure_ascii=False), encoding="utf-8")
        summary_md.write_text(
            build_consolidated_markdown(
                generated_at, args.mode, dq_report, recon_report, perf_report, restore_report
            ),
            encoding="utf-8",
        )

        print("\n" + "=" * 72)
        print(f"STATUS KESELURUHAN : {'ALL PASS' if all_passed else 'FAILED'}")
        print(f"Skala Diuji        : {dq_report.summary['mongo_raw_documents']} entitas UMKM")
        print(f"Laporan Markdown   : {summary_md}")
        print(f"Ringkasan JSON     : {summary_json}")
        print("=" * 72)

        if not all_passed:
            sys.exit(1)
    finally:
        if created_fixture and not args.keep_fixture:
            shutil.rmtree(settings.fixture_dir, ignore_errors=True)


if __name__ == "__main__":
    main()
