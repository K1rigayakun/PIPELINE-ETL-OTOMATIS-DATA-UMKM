"""Job Rekonsiliasi Lintas Database (MongoDB 7 <-> PostgreSQL 16).

Penanggung Jawab: Habil Rizky Tazir (241712030) — QA, Rekonsiliasi & Dokumentasi.

Mengimplementasikan kontrak `ReconciliationPort` dari `backend/app/core/contracts.py`:
    class ReconciliationPort(Protocol):
        async def reconcile_counts(self) -> dict[str, int]: ...

Mekanisme Rekonsiliasi (Proposal Bagian C & G — Target: 0 orphan record):
1. Forward Check  : Memastikan setiap `source_id` unik di MongoDB (`raw_umkm_documents`)
                    terakuntansi di PostgreSQL sebagai salah satu dari:
                    - `umkm_clean.id_umkm` (golden record bersih)
                    - `rejected_records.source_id` (ditolak validasi)
                    - `umkm_enrichment_log` (entri hasil deduplikasi/merge)
2. Reverse Check  : Memastikan setiap `id_umkm` di PostgreSQL `umkm_clean` memiliki
                    dokumen provenance asal di MongoDB `raw_umkm_documents`.
3. Batch Check    : Memverifikasi jumlah per `batch_id` antara `raw_umkm_documents`,
                    `source_metadata_logs.fetched_count`, dan `etl_audit_log.rows_in`.
4. Penjadwalan    : Mendukung eksekusi berkala via `APScheduler` (`--schedule`).
"""

from __future__ import annotations

import argparse
import asyncio
import json
import re
import sys
import time
from dataclasses import asdict, dataclass, field
from datetime import datetime, timedelta, timezone
from pathlib import Path
from typing import Any, Dict, List, Optional, Set

REPO_ROOT = Path(__file__).resolve().parent.parent.parent
if str(REPO_ROOT) not in sys.path:
    sys.path.insert(0, str(REPO_ROOT))

from modules.qa.adapter import (
    LiveHybridQAAdapter,
    QADataAdapter,
    StoreObjectQAAdapter,
    create_qa_adapter,
)
from modules.qa.config import QASettings, get_qa_settings

WIB = timezone(timedelta(hours=7))

# Pola ekstraksi source_id dari log merge (kompatibel dengan sandbox_provider.py & modul streaming)
# Contoh nilai_lama: "CV Batik Canting Mas (SDI-UMKM-501)" atau "SDI-UMKM-501"
MERGED_SOURCE_ID_PAREN = re.compile(r"\(([A-Za-z0-9_-]+)\)\s*$")
SOURCE_ID_TOKEN = re.compile(r"^[A-Z]{2,6}-[A-Z0-9-]+$")


def _extract_merged_source_id(enrichment_row: Dict[str, Any]) -> Optional[str]:
    """Mengekstrak source_id duplikat dari baris log deduplikasi pada umkm_enrichment_log."""
    field_name = str(enrichment_row.get("field_diperkaya", "")).lower()
    action_status = str(enrichment_row.get("action_status", "")).upper()
    if "dedup" not in field_name and action_status != "MERGED":
        return None

    nilai_lama = str(enrichment_row.get("nilai_lama") or "").strip()
    if not nilai_lama:
        return None

    paren_match = MERGED_SOURCE_ID_PAREN.search(nilai_lama)
    if paren_match:
        return paren_match.group(1).strip()
    if SOURCE_ID_TOKEN.match(nilai_lama):
        return nilai_lama
    return None


@dataclass
class BatchReconciliationItem:
    batch_id: str
    mongo_raw_count: int
    mongo_metadata_fetched: int
    pg_audit_rows_in: int
    delta: int
    consistent: bool


@dataclass
class ReconciliationReport:
    reconcile_id: str
    run_timestamp: str
    mode: str
    consistency_status: str  # "CONSISTENT" | "DISCREPANCY_FOUND"
    passed: bool
    mongo_raw_total: int
    mongo_unique_source_ids: int
    pg_clean_total: int
    pg_merged_total: int
    pg_rejected_total: int
    accounted_total: int
    unaccounted_delta: int
    orphan_in_mongo_count: int
    orphan_in_postgres_count: int
    orphan_in_mongo_samples: List[str] = field(default_factory=list)
    orphan_in_postgres_samples: List[str] = field(default_factory=list)
    batch_reconciliation: List[BatchReconciliationItem] = field(default_factory=list)
    source_breakdown_mongo: Dict[str, int] = field(default_factory=dict)

    def to_counts_dict(self) -> Dict[str, int]:
        """Format ringkas dict[str, int] sesuai kontrak ReconciliationPort.reconcile_counts()."""
        return {
            "mongo_raw_total": self.mongo_raw_total,
            "mongo_unique_source_ids": self.mongo_unique_source_ids,
            "pg_clean_total": self.pg_clean_total,
            "pg_merged_total": self.pg_merged_total,
            "pg_rejected_total": self.pg_rejected_total,
            "accounted_total": self.accounted_total,
            "unaccounted_delta": self.unaccounted_delta,
            "orphan_in_mongo": self.orphan_in_mongo_count,
            "orphan_in_postgres": self.orphan_in_postgres_count,
            "batch_mismatch_count": sum(1 for b in self.batch_reconciliation if not b.consistent),
        }

    def to_dict(self) -> Dict[str, Any]:
        return {
            "reconcile_id": self.reconcile_id,
            "run_timestamp": self.run_timestamp,
            "mode": self.mode,
            "consistency_status": self.consistency_status,
            "passed": self.passed,
            "counts": self.to_counts_dict(),
            "orphan_in_mongo_samples": self.orphan_in_mongo_samples,
            "orphan_in_postgres_samples": self.orphan_in_postgres_samples,
            "batch_reconciliation": [asdict(b) for b in self.batch_reconciliation],
            "source_breakdown_mongo": self.source_breakdown_mongo,
        }


class HybridReconciliationService:
    """Implementasi resmi `ReconciliationPort` untuk integrasi ke backend Michael & CLI QA.

    Dapat diinisialisasi dengan:
    - `adapter` langsung (`LiveHybridQAAdapter`, `FixtureHybridQAAdapter`, `StoreObjectQAAdapter`), ATAU
    - `hybrid_store` (instance `HybridStoreFacade` / `SandboxHybridStore` dari backend FastAPI), ATAU
    - `settings` + `mode` (`live` / `fixture`).
    """

    def __init__(
        self,
        adapter: Optional[QADataAdapter] = None,
        hybrid_store: Any = None,
        settings: Optional[QASettings] = None,
        mode: str = "live",
    ) -> None:
        if settings is not None:
            self.settings = settings
        elif hybrid_store is not None and hasattr(hybrid_store, "postgres") and hasattr(hybrid_store, "mongo"):
            cfg = get_qa_settings()
            cfg.postgres_dsn_env = hybrid_store.postgres.dsn
            cfg.postgres_schema = hybrid_store.postgres.schema
            cfg.mongo_uri = hybrid_store.mongo.uri
            cfg.mongo_db = hybrid_store.mongo.db_name
            self.settings = cfg
        else:
            self.settings = get_qa_settings()
        self._external_adapter = adapter
        self._hybrid_store = hybrid_store
        self.mode = mode

    def _resolve_adapter(self) -> tuple[QADataAdapter, bool]:
        if self._external_adapter is not None:
            return self._external_adapter, False

        if self._hybrid_store is not None:
            # Kompatibel dengan HybridStoreFacade (memiliki active_mode & sandbox) atau SandboxHybridStore langsung
            active = getattr(self._hybrid_store, "active_mode", "sandbox")
            if active == "sandbox":
                sandbox_obj = getattr(self._hybrid_store, "sandbox", self._hybrid_store)
                return StoreObjectQAAdapter(sandbox_obj), False
            return create_qa_adapter(self.settings, mode="live"), True

        return create_qa_adapter(self.settings, mode=self.mode), True

    def reconcile_sync(self) -> ReconciliationReport:
        """Menjalankan rekonsiliasi lengkap dua arah secara sinkron."""
        now = datetime.now(WIB)
        reconcile_id = f"RECON-{now.strftime('%Y%m%d%H%M%S')}"
        adapter, should_close = self._resolve_adapter()

        try:
            if isinstance(adapter, LiveHybridQAAdapter):
                raw_docs = adapter.fetch_mongo_collection(
                    "raw_umkm_documents",
                    {"_id": 0, "source_id": 1, "source_name": 1, "batch_id": 1},
                )
                meta_docs = adapter.fetch_mongo_collection(
                    "source_metadata_logs",
                    {"_id": 0, "batch_id": 1, "fetched_count": 1, "record_count": 1},
                )
                clean_rows = adapter.fetch_pg_table("umkm_clean", ["id_umkm"])
                rejected_rows = adapter.fetch_pg_table("rejected_records", ["source_id"])
                enrich_rows = adapter.fetch_pg_table(
                    "umkm_enrichment_log", ["id_umkm", "field_diperkaya", "nilai_lama"]
                )
                audit_rows = adapter.fetch_pg_table("etl_audit_log", ["batch_id", "rows_in"])
            else:
                raw_docs = adapter.fetch_mongo_collection("raw_umkm_documents")
                meta_docs = adapter.fetch_mongo_collection("source_metadata_logs")
                clean_rows = adapter.fetch_pg_table("umkm_clean")
                rejected_rows = adapter.fetch_pg_table("rejected_records")
                enrich_rows = adapter.fetch_pg_table("umkm_enrichment_log")
                audit_rows = adapter.fetch_pg_table("etl_audit_log")
        finally:
            if should_close:
                adapter.close()

        # 1. Himpunan source_id di MongoDB
        mongo_source_ids: Set[str] = set()
        source_breakdown: Dict[str, int] = {}
        mongo_by_batch: Dict[str, int] = {}

        for doc in raw_docs:
            sid = str(doc.get("source_id", "")).strip()
            if sid:
                mongo_source_ids.add(sid)
            src = str(doc.get("source_name", "UNKNOWN"))
            source_breakdown[src] = source_breakdown.get(src, 0) + 1
            bid = str(doc.get("batch_id", "UNKNOWN"))
            mongo_by_batch[bid] = mongo_by_batch.get(bid, 0) + 1

        # 2. Himpunan ID terakuntansi di PostgreSQL (Clean + Rejected + Merged)
        pg_clean_ids: Set[str] = {str(r["id_umkm"]).strip() for r in clean_rows if r.get("id_umkm")}
        pg_rejected_ids: Set[str] = {
            str(r["source_id"]).strip() for r in rejected_rows if r.get("source_id")
        }
        pg_merged_ids: Set[str] = set()
        for e in enrich_rows:
            merged_sid = _extract_merged_source_id(e)
            if merged_sid:
                pg_merged_ids.add(merged_sid)

        accounted_ids = pg_clean_ids | pg_rejected_ids | pg_merged_ids

        # 3. Deteksi orphan dua arah
        orphan_in_mongo = sorted(mongo_source_ids - accounted_ids)
        orphan_in_postgres = sorted(pg_clean_ids - mongo_source_ids)

        # 4. Rekonsiliasi per batch
        meta_by_batch: Dict[str, int] = {}
        for m in meta_docs:
            bid = str(m.get("batch_id", "UNKNOWN"))
            cnt = int(m.get("fetched_count", m.get("record_count", 0)) or 0)
            meta_by_batch[bid] = meta_by_batch.get(bid, 0) + cnt

        audit_by_batch: Dict[str, int] = {}
        for a in audit_rows:
            bid = str(a.get("batch_id", "UNKNOWN"))
            audit_by_batch[bid] = audit_by_batch.get(bid, 0) + int(a.get("rows_in", 0) or 0)

        all_batches = sorted(set(mongo_by_batch) | set(meta_by_batch) | set(audit_by_batch))
        batch_rows: List[BatchReconciliationItem] = []
        for bid in all_batches:
            m_cnt = mongo_by_batch.get(bid, 0)
            meta_cnt = meta_by_batch.get(bid, 0)
            a_cnt = audit_by_batch.get(bid, 0)
            delta = m_cnt - a_cnt
            # Konsisten bila raw count sama dengan audit rows_in dan (bila metadata ada) sama dengan fetched_count
            is_ok = (m_cnt == a_cnt) and (meta_cnt == 0 or m_cnt == meta_cnt)
            batch_rows.append(
                BatchReconciliationItem(
                    batch_id=bid,
                    mongo_raw_count=m_cnt,
                    mongo_metadata_fetched=meta_cnt,
                    pg_audit_rows_in=a_cnt,
                    delta=delta,
                    consistent=is_ok,
                )
            )

        all_batches_ok = all(b.consistent for b in batch_rows)
        unaccounted_delta = len(mongo_source_ids) - len(accounted_ids & mongo_source_ids)
        passed = (
            len(orphan_in_mongo) == 0
            and len(orphan_in_postgres) == 0
            and unaccounted_delta == 0
            and all_batches_ok
        )

        return ReconciliationReport(
            reconcile_id=reconcile_id,
            run_timestamp=now.isoformat(),
            mode=self.mode,
            consistency_status="CONSISTENT" if passed else "DISCREPANCY_FOUND",
            passed=passed,
            mongo_raw_total=len(raw_docs),
            mongo_unique_source_ids=len(mongo_source_ids),
            pg_clean_total=len(pg_clean_ids),
            pg_merged_total=len(pg_merged_ids),
            pg_rejected_total=len(pg_rejected_ids),
            accounted_total=len(accounted_ids & mongo_source_ids),
            unaccounted_delta=unaccounted_delta,
            orphan_in_mongo_count=len(orphan_in_mongo),
            orphan_in_postgres_count=len(orphan_in_postgres),
            orphan_in_mongo_samples=orphan_in_mongo[:20],
            orphan_in_postgres_samples=orphan_in_postgres[:20],
            batch_reconciliation=batch_rows,
            source_breakdown_mongo=source_breakdown,
        )

    async def reconcile_counts(self) -> Dict[str, int]:
        """Kontrak resmi `ReconciliationPort.reconcile_counts()` (async)."""
        report = await asyncio.to_thread(self.reconcile_sync)
        return report.to_counts_dict()

    async def reconcile_detailed(self) -> ReconciliationReport:
        """Versi async yang mengembalikan objek laporan rekonsiliasi lengkap."""
        return await asyncio.to_thread(self.reconcile_sync)


def render_reconciliation_markdown(report: ReconciliationReport) -> str:
    status_label = "KONSISTEN (0 ORPHAN)" if report.passed else "TERDAPAT SELISIH / ORPHAN"
    lines = [
        "# Laporan Rekonsiliasi Lintas Database (MongoDB 7 <-> PostgreSQL 16)",
        "",
        f"- **ID Rekonsiliasi**: `{report.reconcile_id}`",
        f"- **Waktu Eksekusi**: `{report.run_timestamp}`",
        f"- **Mode**: `{report.mode}`",
        f"- **Status Konsistensi**: **{status_label}**",
        "",
        "## 1. Neraca Akuntansi Entitas",
        "",
        "| Komponen | Jumlah Record | Keterangan |",
        "| --- | ---: | --- |",
        f"| MongoDB `raw_umkm_documents` (unik `source_id`) | {report.mongo_unique_source_ids} | Total dokumen mentah di Data Lake |",
        f"| PostgreSQL `umkm_clean` | {report.pg_clean_total} | Entitas profil bersih tervalidasi |",
        f"| PostgreSQL `umkm_enrichment_log` (Merged Duplicates) | {report.pg_merged_total} | Duplikat digabung ke golden record |",
        f"| PostgreSQL `rejected_records` | {report.pg_rejected_total} | Entitas gagal validasi yang dikarantina |",
        f"| **Total Terakuntansi di PostgreSQL** | **{report.accounted_total}** | Harus sama dengan total dokumen mentah unik |",
        f"| **Orphan di MongoDB (Hilang di PG)** | **{report.orphan_in_mongo_count}** | Target Proposal: 0 |",
        f"| **Orphan di PostgreSQL (Tanpa Provenance MongoDB)** | **{report.orphan_in_postgres_count}** | Target Proposal: 0 |",
        "",
        "## 2. Rekonsiliasi per Micro-Batch",
        "",
        "| Batch ID | MongoDB Raw | Metadata `fetched_count` | PG Audit `rows_in` | Selisih | Status |",
        "| --- | ---: | ---: | ---: | ---: | --- |",
    ]
    for b in report.batch_reconciliation:
        lines.append(
            f"| {b.batch_id} | {b.mongo_raw_count} | {b.mongo_metadata_fetched} | "
            f"{b.pg_audit_rows_in} | {b.delta} | **{'CONSISTENT' if b.consistent else 'MISMATCH'}** |"
        )

    if report.orphan_in_mongo_samples:
        lines.extend(["", "## 3. Sampel Orphan di MongoDB", "", ", ".join(f"`{s}`" for s in report.orphan_in_mongo_samples)])
    if report.orphan_in_postgres_samples:
        lines.extend(["", "## 4. Sampel Orphan di PostgreSQL", "", ", ".join(f"`{s}`" for s in report.orphan_in_postgres_samples)])
    return "\n".join(lines) + "\n"


def run_once_cli(mode: str, fixture_dir: Optional[Path], out_dir: Path) -> ReconciliationReport:
    settings = get_qa_settings()
    out_dir.mkdir(parents=True, exist_ok=True)
    adapter = create_qa_adapter(settings, mode=mode, fixture_dir=fixture_dir)
    try:
        service = HybridReconciliationService(adapter=adapter, settings=settings, mode=mode)
        report = service.reconcile_sync()
    finally:
        adapter.close()

    (out_dir / "reconciliation_report.json").write_text(
        json.dumps(report.to_dict(), indent=2, ensure_ascii=False), encoding="utf-8"
    )
    (out_dir / "reconciliation_report.md").write_text(render_reconciliation_markdown(report), encoding="utf-8")
    print(render_reconciliation_markdown(report))
    return report


def run_scheduled_cli(mode: str, fixture_dir: Optional[Path], out_dir: Path, interval_minutes: int) -> None:
    """Menjalankan job rekonsiliasi berkala via APScheduler (atau fallback interval loop)."""
    try:
        from apscheduler.schedulers.blocking import BlockingScheduler

        scheduler = BlockingScheduler()
        scheduler.add_job(
            run_once_cli,
            "interval",
            minutes=interval_minutes,
            args=[mode, fixture_dir, out_dir],
            next_run_time=datetime.now(WIB),
        )
        print(f"[APScheduler] Job rekonsiliasi lintas DB aktif setiap {interval_minutes} menit (Ctrl+C berhenti).")
        scheduler.start()
    except ImportError:
        print(f"[Fallback Loop] APScheduler belum terpasang; menjalankan rekonsiliasi setiap {interval_minutes} menit.")
        try:
            while True:
                run_once_cli(mode, fixture_dir, out_dir)
                time.sleep(interval_minutes * 60)
        except KeyboardInterrupt:
            print("Job rekonsiliasi berkala dihentikan.")


def main() -> None:
    parser = argparse.ArgumentParser(description="Job Rekonsiliasi Lintas DB MongoDB <-> PostgreSQL")
    parser.add_argument("--mode", choices=["fixture", "live"], default="fixture")
    parser.add_argument("--fixture-dir", type=Path, default=None)
    parser.add_argument("--output-dir", type=Path, default=None)
    parser.add_argument("--schedule", action="store_true", help="Jalankan sebagai job berkala")
    parser.add_argument("--interval-minutes", type=int, default=5)
    args = parser.parse_args()

    settings = get_qa_settings()
    out_dir = args.output_dir or settings.report_dir

    if args.schedule:
        run_scheduled_cli(args.mode, args.fixture_dir, out_dir, args.interval_minutes)
        return

    report = run_once_cli(args.mode, args.fixture_dir, out_dir)
    if not report.passed:
        sys.exit(1)


if __name__ == "__main__":
    main()
