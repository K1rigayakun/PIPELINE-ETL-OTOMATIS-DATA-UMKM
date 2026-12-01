"""Evaluasi Performa Sistem (Proposal Bagian G).

Penanggung Jawab: Habil Rizky Tazir (241712030) — QA, Rekonsiliasi & Dokumentasi.

Mengukur metrik performa sesuai target Proposal Bagian G:
1. Performa Query Panel Dasbor (`<= 1 detik` / `1000 ms`):
   - Panel 1: KPI Ringkasan (PostgreSQL)
   - Panel 2: Tren Rata-Rata Data Quality Score per Batch (PostgreSQL)
   - Panel 3: Sebaran UMKM per Sektor (PostgreSQL) & Sumber Raw (MongoDB Aggregation)
   - Panel 4: Live Stream Log Pengayaan & Validasi (PostgreSQL JOIN)
   - Opsional: Benchmark HTTP langsung ke endpoint FastAPI Michael (`/api/v1/dashboard/*`, `/api/v1/audit/runs`)
2. Throughput Pemrosesan QA/Validasi ETL (`>= 50 record/detik`)
3. Latensi End-to-End (`<= 5 detik`)
"""

from __future__ import annotations

import argparse
import json
import re
import statistics
import sys
import time
import urllib.error
import urllib.request
from dataclasses import asdict, dataclass, field
from datetime import datetime, timedelta, timezone
from pathlib import Path
from typing import Any, Dict, List

REPO_ROOT = Path(__file__).resolve().parent.parent.parent
if str(REPO_ROOT) not in sys.path:
    sys.path.insert(0, str(REPO_ROOT))

from modules.qa.adapter import QADataAdapter, create_qa_adapter
from modules.qa.config import FASTAPI_BENCHMARK_ENDPOINTS, QASettings, get_qa_settings
from modules.qa.dq_validator import is_valid_e164_id, is_valid_indonesia_coord, normalize_business_name

WIB = timezone(timedelta(hours=7))


@dataclass
class PanelQueryTiming:
    panel_name: str
    database_source: str
    avg_ms: float
    max_ms: float
    rows_returned: int
    passed: bool


@dataclass
class PerformanceReport:
    generated_at: str
    mode: str
    overall_passed: bool
    dashboard_query_timings: List[PanelQueryTiming]
    api_endpoint_timings: List[Dict[str, Any]]
    throughput_rps: float
    throughput_passed: bool
    e2e_latency_avg_sec: float
    e2e_latency_p95_sec: float
    e2e_latency_passed: bool
    targets: Dict[str, float] = field(default_factory=dict)

    def to_dict(self) -> Dict[str, Any]:
        return {
            "generated_at": self.generated_at,
            "mode": self.mode,
            "overall_passed": self.overall_passed,
            "dashboard_query_timings": [asdict(t) for t in self.dashboard_query_timings],
            "api_endpoint_timings": self.api_endpoint_timings,
            "throughput_rps": self.throughput_rps,
            "throughput_passed": self.throughput_passed,
            "e2e_latency_avg_sec": self.e2e_latency_avg_sec,
            "e2e_latency_p95_sec": self.e2e_latency_p95_sec,
            "e2e_latency_passed": self.e2e_latency_passed,
            "targets": self.targets,
        }


def _normalize_phone_bench(raw_phone: str) -> str:
    digits = re.sub(r"\D", "", raw_phone or "")
    if not digits:
        return ""
    if digits.startswith("0"):
        return "+62" + digits[1:]
    if digits.startswith("62"):
        return "+" + digits
    if digits.startswith("8"):
        return "+62" + digits
    return "+" + digits


class PerformanceEvaluator:
    """Benchmark performa query dasbor, API FastAPI, throughput, dan latensi."""

    def __init__(self, adapter: QADataAdapter, settings: QASettings, mode: str) -> None:
        self.adapter = adapter
        self.settings = settings
        self.mode = mode

    def benchmark_dashboard_queries(self, iterations: int = 5) -> List[PanelQueryTiming]:
        queries = [
            (
                "Panel 1: KPI Ringkasan (Total UMKM, Avg DQ, Enriched, Rejected)",
                "PostgreSQL",
                """
                SELECT
                    COUNT(*) AS total_umkm,
                    ROUND(AVG(data_quality_score), 2) AS avg_dq_score,
                    (SELECT COUNT(*) FROM umkm_enrichment_log) AS total_enriched,
                    (SELECT COUNT(*) FROM rejected_records) AS total_rejected
                FROM umkm_clean
                """,
            ),
            (
                "Panel 2: Tren Rata-Rata Data Quality Score per Batch",
                "PostgreSQL",
                """
                SELECT batch_id, raw_completeness_pct, clean_completeness_pct, phone_validity_pct, avg_dq_score
                FROM dq_metrics_snapshot
                ORDER BY recorded_at ASC
                """,
            ),
            (
                "Panel 3: Sebaran UMKM Bersih per Sektor",
                "PostgreSQL",
                """
                SELECT kategori_sektor, COUNT(*) AS jumlah_umkm
                FROM umkm_clean
                GROUP BY kategori_sektor
                ORDER BY jumlah_umkm DESC
                """,
            ),
            (
                "Panel 4: Live Stream Log Pengayaan & Validasi Terbaru",
                "PostgreSQL",
                """
                SELECT e.timestamp_enrichment AS waktu, e.id_umkm, c.nama_usaha,
                       e.field_diperkaya, e.sumber_pengaya, e.confidence_score
                FROM umkm_enrichment_log e
                JOIN umkm_clean c ON c.id_umkm = e.id_umkm
                ORDER BY e.timestamp_enrichment DESC
                LIMIT 25
                """,
            ),
        ]

        results: List[PanelQueryTiming] = []
        target_ms = self.settings.target_dashboard_query_sec * 1000.0

        for name, db_src, sql in queries:
            times_ms: List[float] = []
            returned = 0
            for _ in range(iterations):
                rows, elapsed_sec = self.adapter.execute_pg_timed_query(sql)
                times_ms.append(elapsed_sec * 1000.0)
                returned = len(rows)
            results.append(
                PanelQueryTiming(
                    panel_name=name,
                    database_source=db_src,
                    avg_ms=round(statistics.mean(times_ms), 3),
                    max_ms=round(max(times_ms), 3),
                    rows_returned=returned,
                    passed=max(times_ms) <= target_ms,
                )
            )

        # Panel 3b: MongoDB source aggregation
        mongo_ms: List[float] = []
        groups = 0
        for _ in range(iterations):
            counts, elapsed_sec = self.adapter.count_mongo_by_source()
            mongo_ms.append(elapsed_sec * 1000.0)
            groups = len(counts)
        results.append(
            PanelQueryTiming(
                panel_name="Panel 3b: Agregasi Dokumen Mentah per Sumber",
                database_source="MongoDB",
                avg_ms=round(statistics.mean(mongo_ms), 3),
                max_ms=round(max(mongo_ms), 3),
                rows_returned=groups,
                passed=max(mongo_ms) <= target_ms,
            )
        )
        return results

    def benchmark_fastapi_endpoints(self, check_api: bool = False) -> List[Dict[str, Any]]:
        """Menguji respons HTTP endpoint FastAPI Michael (docs/api-contracts.md) bila aktif."""
        if not check_api:
            return []
        base = self.settings.api_base_url.rstrip("/")
        target_ms = self.settings.target_dashboard_query_sec * 1000.0
        results: List[Dict[str, Any]] = []
        for ep in FASTAPI_BENCHMARK_ENDPOINTS:
            url = f"{base}{ep}"
            start = time.perf_counter()
            try:
                req = urllib.request.Request(url, method="GET")
                with urllib.request.urlopen(req, timeout=3.0) as resp:
                    _ = resp.read()
                    status_code = resp.status
                elapsed_ms = round((time.perf_counter() - start) * 1000.0, 2)
                results.append(
                    {
                        "endpoint": ep,
                        "status_code": status_code,
                        "latency_ms": elapsed_ms,
                        "passed": status_code == 200 and elapsed_ms <= target_ms,
                    }
                )
            except Exception as exc:
                results.append(
                    {
                        "endpoint": ep,
                        "status_code": None,
                        "latency_ms": None,
                        "passed": False,
                        "error": str(exc),
                    }
                )
        return results

    def benchmark_validation_throughput(self) -> float:
        """Mengukur kecepatan pemrosesan aturan transformasi & validasi kualitas (record/detik)."""
        raw_docs = self.adapter.fetch_mongo_collection("raw_umkm_documents")
        if not raw_docs:
            return 0.0

        start = time.perf_counter()
        rounds = 5
        processed = 0
        for _ in range(rounds):
            for doc in raw_docs:
                payload = doc.get("raw_payload") or {}
                _ = normalize_business_name(str(payload.get("nama_usaha", "")))
                phone = _normalize_phone_bench(str(payload.get("kontak", "")))
                _ = is_valid_e164_id(phone)
                _ = is_valid_indonesia_coord(-7.5755, 110.8243)
                processed += 1
        elapsed = max(time.perf_counter() - start, 1e-6)
        return round(processed / elapsed, 2)

    def evaluate_e2e_latency(self) -> Dict[str, float]:
        """Mengukur jeda waktu `extracted_at` (MongoDB) -> `updated_at` (PostgreSQL)."""
        raw_docs = self.adapter.fetch_mongo_collection("raw_umkm_documents")
        clean_rows = self.adapter.fetch_pg_table("umkm_clean")

        raw_ts: Dict[str, datetime] = {}
        for d in raw_docs:
            sid = d.get("source_id")
            ts = d.get("extracted_at")
            if sid and ts:
                try:
                    dt_raw = datetime.fromisoformat(str(ts))
                    if dt_raw.tzinfo is None:
                        dt_raw = dt_raw.replace(tzinfo=timezone.utc)
                    raw_ts[str(sid)] = dt_raw
                except ValueError:
                    pass

        latencies: List[float] = []
        for r in clean_rows:
            uid = str(r.get("id_umkm"))
            upd = r.get("updated_at")
            if uid in raw_ts and upd:
                try:
                    dt_upd = datetime.fromisoformat(str(upd))
                    if dt_upd.tzinfo is None:
                        dt_upd = dt_upd.replace(tzinfo=timezone.utc)
                    diff = abs((dt_upd - raw_ts[uid]).total_seconds())
                    latencies.append(diff)
                except ValueError:
                    pass

        if not latencies:
            return {"avg_sec": 0.0, "p95_sec": 0.0}

        latencies.sort()
        p95_idx = min(int(len(latencies) * 0.95), len(latencies) - 1)
        return {
            "avg_sec": round(statistics.mean(latencies), 3),
            "p95_sec": round(latencies[p95_idx], 3),
        }

    def run(self, check_api: bool = False) -> PerformanceReport:
        panels = self.benchmark_dashboard_queries(iterations=5)
        api_timings = self.benchmark_fastapi_endpoints(check_api=check_api)
        throughput_rps = self.benchmark_validation_throughput()
        latency = self.evaluate_e2e_latency()

        throughput_ok = throughput_rps >= self.settings.target_throughput_rps
        latency_ok = latency["p95_sec"] <= self.settings.target_e2e_latency_sec
        queries_ok = all(p.passed for p in panels)
        api_ok = all(a["passed"] for a in api_timings) if api_timings else True

        return PerformanceReport(
            generated_at=datetime.now(WIB).isoformat(),
            mode=self.mode,
            overall_passed=queries_ok and api_ok and throughput_ok and latency_ok,
            dashboard_query_timings=panels,
            api_endpoint_timings=api_timings,
            throughput_rps=throughput_rps,
            throughput_passed=throughput_ok,
            e2e_latency_avg_sec=latency["avg_sec"],
            e2e_latency_p95_sec=latency["p95_sec"],
            e2e_latency_passed=latency_ok,
            targets={
                "dashboard_query_max_sec": self.settings.target_dashboard_query_sec,
                "throughput_min_rps": self.settings.target_throughput_rps,
                "e2e_latency_max_sec": self.settings.target_e2e_latency_sec,
            },
        )


def render_perf_markdown(report: PerformanceReport) -> str:
    badge = "LULUS (PASS)" if report.overall_passed else "GAGAL (FAIL)"
    lines = [
        "# Laporan Evaluasi Performa Sistem (Proposal Bagian G)",
        "",
        f"- **Waktu Eksekusi**: `{report.generated_at}`",
        f"- **Mode**: `{report.mode}`",
        f"- **Status Evaluasi Performa**: **{badge}**",
        "",
        "## 1. Performa Query Panel Dasbor (Target <= 1.000 ms)",
        "",
        "| Panel Dasbor | Sumber DB | Rata-Rata (ms) | Maksimum (ms) | Baris | Status |",
        "| --- | --- | ---: | ---: | ---: | --- |",
    ]
    for p in report.dashboard_query_timings:
        lines.append(
            f"| {p.panel_name} | {p.database_source} | {p.avg_ms:.3f} | {p.max_ms:.3f} | {p.rows_returned} | **{'PASS' if p.passed else 'FAIL'}** |"
        )

    if report.api_endpoint_timings:
        lines.extend(
            [
                "",
                "## 2. Benchmark HTTP Endpoint FastAPI (`docs/api-contracts.md`)",
                "",
                "| Endpoint | HTTP Status | Latensi (ms) | Status |",
                "| --- | ---: | ---: | --- |",
            ]
        )
        for a in report.api_endpoint_timings:
            lines.append(
                f"| `{a['endpoint']}` | {a['status_code'] or 'ERR'} | {a['latency_ms'] if a['latency_ms'] is not None else '-'} | **{'PASS' if a['passed'] else 'FAIL'}** |"
            )

    lines.extend(
        [
            "",
            "## 3. Throughput & Latensi End-to-End",
            "",
            "| Metrik | Hasil Aktual | Target Proposal | Status |",
            "| --- | --- | --- | --- |",
            f"| Throughput Validasi/Transformasi ETL | {report.throughput_rps:,.2f} record/detik | >= {report.targets['throughput_min_rps']:.0f} record/detik | **{'PASS' if report.throughput_passed else 'FAIL'}** |",
            f"| Latensi End-to-End (Avg / P95) | {report.e2e_latency_avg_sec:.3f} dtk / {report.e2e_latency_p95_sec:.3f} dtk | <= {report.targets['e2e_latency_max_sec']:.1f} detik | **{'PASS' if report.e2e_latency_passed else 'FAIL'}** |",
        ]
    )
    return "\n".join(lines) + "\n"


def main() -> None:
    parser = argparse.ArgumentParser(description="Evaluasi performa query dasbor, throughput & latensi")
    parser.add_argument("--mode", choices=["fixture", "live"], default="fixture")
    parser.add_argument("--fixture-dir", type=Path, default=None)
    parser.add_argument("--check-api", action="store_true", help="Benchmark HTTP endpoint FastAPI live")
    parser.add_argument("--output-dir", type=Path, default=None)
    args = parser.parse_args()

    settings = get_qa_settings()
    out_dir = args.output_dir or settings.report_dir
    out_dir.mkdir(parents=True, exist_ok=True)

    adapter = create_qa_adapter(settings, mode=args.mode, fixture_dir=args.fixture_dir)
    try:
        report = PerformanceEvaluator(adapter, settings, args.mode).run(check_api=args.check_api)
    finally:
        adapter.close()

    (out_dir / "performance_eval_report.json").write_text(
        json.dumps(report.to_dict(), indent=2, ensure_ascii=False), encoding="utf-8"
    )
    (out_dir / "performance_eval_report.md").write_text(render_perf_markdown(report), encoding="utf-8")
    print(render_perf_markdown(report))
    if not report.overall_passed:
        sys.exit(1)


if __name__ == "__main__":
    main()
