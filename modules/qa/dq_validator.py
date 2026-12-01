"""Pengujian Kualitas Data (Data Quality QA Suite — 8 Dimensi Validasi).

Penanggung Jawab: Habil Rizky Tazir (241712030) — QA, Rekonsiliasi & Dokumentasi.

Memvalidasi seluruh ketentuan Proposal Bagian B, D, E, dan G:
- DQ-01: Kepatuhan kontrak skema 5 tabel PostgreSQL & provenance 2 koleksi MongoDB
- DQ-02: Integritas Primary Key (`id_umkm`) & Foreign Key (`umkm_enrichment_log -> umkm_clean`)
- DQ-03: Standarisasi nomor telepon ITU-T E.164 (`+62...`)
- DQ-04: Kelengkapan atribut (`Completeness >= 95%`), kenaikan vs data mentah, & `Avg DQ Score >= 90/100`
- DQ-05: Validitas koordinat spasial GPS Nominatim dalam batas wilayah Indonesia
- DQ-06: Deteksi duplikasi residu (normalisasi prefiks badan usaha CV/PT/UD/PD + kabupaten/kota)
- DQ-07: Harmonisasi kategori sektor usaha terhadap 5 sektor baku
- DQ-08: Kepatuhan ambang batas Fuzzy Matching (`>= 0.65`) & konsistensi akuntansi `etl_audit_log` vs `rejected_records`
"""

from __future__ import annotations

import argparse
import json
import re
import sys
from dataclasses import asdict, dataclass, field
from datetime import datetime, timedelta, timezone
from pathlib import Path
from typing import Any, Dict, List, Optional, Tuple

REPO_ROOT = Path(__file__).resolve().parent.parent.parent
if str(REPO_ROOT) not in sys.path:
    sys.path.insert(0, str(REPO_ROOT))

from modules.qa.adapter import QADataAdapter, create_qa_adapter
from modules.qa.config import (
    INDONESIA_LAT_BOUNDS,
    INDONESIA_LON_BOUNDS,
    MONGO_COLLECTIONS_CONTRACT,
    POSTGRES_SCHEMA_CONTRACT,
    STANDARD_SECTORS,
    QASettings,
    get_qa_settings,
)

WIB = timezone(timedelta(hours=7))

E164_ID_PATTERN = re.compile(r"^\+62[1-9][0-9]{7,12}$")
ENTITY_PREFIX_PATTERN = re.compile(
    r"^(?:cv|pt|ud|tb|pd|fa|koperasi|toko|warung|usaha)\.?\s+",
    re.IGNORECASE,
)


def normalize_business_name(name: str) -> str:
    """Normalisasi nama usaha untuk mendeteksi duplikasi dengan variasi prefiks CV/PT/UD."""
    cleaned = re.sub(r"[^a-zA-Z0-9\s]", " ", (name or "").strip()).lower()
    cleaned = re.sub(r"\s+", " ", cleaned).strip()
    cleaned = ENTITY_PREFIX_PATTERN.sub("", cleaned)
    return cleaned.strip()


def is_valid_e164_id(phone: Optional[str]) -> bool:
    """Validasi nomor telepon standar ITU-T E.164 Indonesia (+62...)."""
    if not phone or not isinstance(phone, str):
        return False
    return bool(E164_ID_PATTERN.match(phone.strip()))


def is_valid_indonesia_coord(lat: Any, lon: Any) -> bool:
    """Validasi koordinat GPS berada di wilayah geografis Indonesia."""
    try:
        lat_f = float(lat)
        lon_f = float(lon)
    except (TypeError, ValueError):
        return False
    return (
        INDONESIA_LAT_BOUNDS[0] <= lat_f <= INDONESIA_LAT_BOUNDS[1]
        and INDONESIA_LON_BOUNDS[0] <= lon_f <= INDONESIA_LON_BOUNDS[1]
    )


@dataclass
class DQCheckResult:
    check_id: str
    name: str
    passed: bool
    metric_value: str
    target: str
    details: Dict[str, Any] = field(default_factory=dict)


@dataclass
class DQReport:
    generated_at: str
    mode: str
    overall_passed: bool
    summary: Dict[str, Any]
    checks: List[DQCheckResult]

    def to_dict(self) -> Dict[str, Any]:
        return {
            "generated_at": self.generated_at,
            "mode": self.mode,
            "overall_passed": self.overall_passed,
            "summary": self.summary,
            "checks": [asdict(c) for c in self.checks],
        }


class DataQualityValidator:
    """Validator otomatis 8 dimensi kualitas data untuk arsitektur hibrida UMKM."""

    def __init__(self, adapter: QADataAdapter, settings: QASettings, mode: str) -> None:
        self.adapter = adapter
        self.settings = settings
        self.mode = mode

    def _check_schema_contract(
        self, raw_docs: List[Dict[str, Any]], meta_docs: List[Dict[str, Any]]
    ) -> DQCheckResult:
        actual_pg = self.adapter.get_pg_schema_columns()
        missing_tables: List[str] = []
        missing_cols: Dict[str, List[str]] = {}

        for tbl, expected_cols in POSTGRES_SCHEMA_CONTRACT.items():
            if tbl not in actual_pg:
                missing_tables.append(tbl)
            else:
                absent = [c for c in expected_cols if c not in actual_pg[tbl]]
                if absent:
                    missing_cols[tbl] = absent

        mongo_issues: Dict[str, int] = {}
        for coll_name, docs in [("raw_umkm_documents", raw_docs), ("source_metadata_logs", meta_docs)]:
            req_fields = MONGO_COLLECTIONS_CONTRACT[coll_name]
            bad = 0
            for d in docs:
                # Kompatibel dengan field fetched_count (skema Michael) maupun record_count
                for f in req_fields:
                    val = d.get(f)
                    if f == "fetched_count" and val is None:
                        val = d.get("record_count")
                    if val in (None, ""):
                        bad += 1
                        break
            if bad > 0:
                mongo_issues[coll_name] = bad

        passed = not missing_tables and not missing_cols and not mongo_issues
        return DQCheckResult(
            check_id="DQ-01",
            name="Kepatuhan Kontrak Skema PostgreSQL (5 Tabel) & Provenance MongoDB",
            passed=passed,
            metric_value="100% Sesuai" if passed else "Ada Ketidaksesuaian",
            target="5 Tabel PG + 2 Koleksi MongoDB lengkap",
            details={
                "missing_pg_tables": missing_tables,
                "missing_pg_columns": missing_cols,
                "mongo_provenance_violations": mongo_issues,
            },
        )

    def _check_pk_fk_integrity(
        self, clean_rows: List[Dict[str, Any]], enrich_rows: List[Dict[str, Any]]
    ) -> DQCheckResult:
        seen_ids = set()
        dup_pks: List[str] = []
        for r in clean_rows:
            uid = r.get("id_umkm")
            if uid in seen_ids:
                dup_pks.append(str(uid))
            seen_ids.add(uid)

        broken_fks = [
            str(e.get("id_log")) for e in enrich_rows if e.get("id_umkm") not in seen_ids
        ]
        passed = len(dup_pks) == 0 and len(broken_fks) == 0
        return DQCheckResult(
            check_id="DQ-02",
            name="Integritas Kunci Primer (PK) & Kunci Tamu (FK)",
            passed=passed,
            metric_value=f"{len(dup_pks)} duplikat PK, {len(broken_fks)} FK putus",
            target="0 duplikat PK & 0 FK putus",
            details={
                "duplicate_pk_samples": dup_pks[:10],
                "broken_fk_log_samples": broken_fks[:10],
            },
        )

    def _check_phone_e164(self, clean_rows: List[Dict[str, Any]]) -> DQCheckResult:
        total = len(clean_rows)
        invalid: List[Dict[str, Any]] = []
        for r in clean_rows:
            if not is_valid_e164_id(r.get("nomor_kontak")):
                invalid.append({"id_umkm": r.get("id_umkm"), "nomor_kontak": r.get("nomor_kontak")})
        valid_pct = round(((total - len(invalid)) / max(total, 1)) * 100.0, 2)
        passed = len(invalid) == 0 and valid_pct == 100.0
        return DQCheckResult(
            check_id="DQ-03",
            name="Standarisasi Nomor Telepon ITU-T E.164 (+62)",
            passed=passed,
            metric_value=f"{valid_pct}% ({total - len(invalid)}/{total})",
            target="100% sesuai standar +62...",
            details={
                "valid_pct": valid_pct,
                "invalid_count": len(invalid),
                "invalid_samples": invalid[:10],
            },
        )

    def _check_completeness_and_dq_score(
        self, raw_docs: List[Dict[str, Any]], clean_rows: List[Dict[str, Any]]
    ) -> Tuple[DQCheckResult, Dict[str, float]]:
        raw_fields = ["nama_usaha", "pemilik", "kota", "alamat", "kontak", "email"]
        raw_total = len(raw_docs) * len(raw_fields)
        raw_filled = 0
        for d in raw_docs:
            payload = d.get("raw_payload") or {}
            if isinstance(payload, dict):
                raw_filled += sum(
                    1
                    for f in raw_fields
                    if payload.get(f) not in (None, "", [])
                    or (f == "kota" and payload.get("kab_kota") not in (None, ""))
                    or (f == "kontak" and payload.get("telp") not in (None, ""))
                )
        raw_comp_pct = round((raw_filled / max(raw_total, 1)) * 100.0, 2)

        clean_fields = [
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
        ]
        clean_total = len(clean_rows) * len(clean_fields)
        clean_filled = 0
        per_field: Dict[str, float] = {}
        for f in clean_fields:
            cnt = sum(1 for r in clean_rows if r.get(f) not in (None, ""))
            clean_filled += cnt
            per_field[f] = round((cnt / max(len(clean_rows), 1)) * 100.0, 2)

        clean_comp_pct = round((clean_filled / max(clean_total, 1)) * 100.0, 2)
        dq_scores = [float(r["data_quality_score"]) for r in clean_rows if r.get("data_quality_score") is not None]
        avg_dq = round(sum(dq_scores) / max(len(dq_scores), 1), 2)
        delta_comp = round(clean_comp_pct - raw_comp_pct, 2)

        passed = (
            clean_comp_pct >= self.settings.target_completeness_pct
            and avg_dq >= self.settings.target_avg_dq_score
        )
        metrics = {
            "raw_completeness_pct": raw_comp_pct,
            "clean_completeness_pct": clean_comp_pct,
            "completeness_gain_pct": delta_comp,
            "avg_dq_score": avg_dq,
            "min_dq_score": round(min(dq_scores), 2) if dq_scores else 0.0,
            "max_dq_score": round(max(dq_scores), 2) if dq_scores else 0.0,
        }
        check = DQCheckResult(
            check_id="DQ-04",
            name="Kelengkapan Atribut & Rata-Rata Data Quality Score",
            passed=passed,
            metric_value=f"Completeness {clean_comp_pct}% (+{delta_comp} poin), Avg DQ {avg_dq}/100",
            target=(
                f"Completeness >= {self.settings.target_completeness_pct}%, "
                f"Avg DQ >= {self.settings.target_avg_dq_score}/100"
            ),
            details={**metrics, "per_field_completeness_pct": per_field},
        )
        return check, metrics

    def _check_geospatial_coords(self, clean_rows: List[Dict[str, Any]]) -> DQCheckResult:
        invalid: List[Dict[str, Any]] = []
        for r in clean_rows:
            if not is_valid_indonesia_coord(r.get("latitude"), r.get("longitude")):
                invalid.append(
                    {"id_umkm": r.get("id_umkm"), "latitude": r.get("latitude"), "longitude": r.get("longitude")}
                )
        total = len(clean_rows)
        valid_pct = round(((total - len(invalid)) / max(total, 1)) * 100.0, 2)
        passed = len(invalid) == 0
        return DQCheckResult(
            check_id="DQ-05",
            name="Validitas Koordinat GPS Wilayah Indonesia (Nominatim)",
            passed=passed,
            metric_value=f"{valid_pct}% valid ({len(invalid)} di luar batas)",
            target="100% dalam lat [-11.5, 6.5] & lon [94.5, 141.5]",
            details={"valid_pct": valid_pct, "invalid_count": len(invalid), "invalid_samples": invalid[:10]},
        )

    def _check_residual_duplicates(self, clean_rows: List[Dict[str, Any]]) -> DQCheckResult:
        buckets: Dict[Tuple[str, str], List[str]] = {}
        for r in clean_rows:
            key = (
                normalize_business_name(str(r.get("nama_usaha", ""))),
                str(r.get("kabupaten_kota", "")).strip().lower(),
            )
            buckets.setdefault(key, []).append(str(r.get("id_umkm")))
        duplicates = {f"{k[0]} ({k[1]})": ids for k, ids in buckets.items() if len(ids) > 1}
        passed = len(duplicates) == 0
        return DQCheckResult(
            check_id="DQ-06",
            name="Deteksi Duplikasi Residu (Normalisasi Prefiks CV/PT/UD + Kota)",
            passed=passed,
            metric_value=f"{len(duplicates)} kelompok duplikat residu",
            target="0 duplikat residu pada umkm_clean",
            details={"duplicate_groups_sample": dict(list(duplicates.items())[:10])},
        )

    def _check_sector_harmonization(self, clean_rows: List[Dict[str, Any]]) -> DQCheckResult:
        allowed = set(STANDARD_SECTORS)
        non_std: Dict[str, int] = {}
        dist: Dict[str, int] = {}
        for r in clean_rows:
            sec = str(r.get("kategori_sektor", "")).strip()
            dist[sec] = dist.get(sec, 0) + 1
            if sec not in allowed:
                non_std[sec] = non_std.get(sec, 0) + 1
        passed = len(non_std) == 0
        return DQCheckResult(
            check_id="DQ-07",
            name="Harmonisasi Kategori Sektor Usaha",
            passed=passed,
            metric_value="100% Sektor Baku" if passed else f"{len(non_std)} sektor tidak baku",
            target=f"Seluruh nilai termasuk dalam {len(STANDARD_SECTORS)} sektor baku",
            details={"sector_distribution": dist, "non_standard_sectors": non_std},
        )

    def _check_enrichment_and_audit(
        self,
        enrich_rows: List[Dict[str, Any]],
        audit_rows: List[Dict[str, Any]],
        rejected_rows: List[Dict[str, Any]],
    ) -> DQCheckResult:
        low_conf = [
            {"id_log": e.get("id_log"), "confidence_score": e.get("confidence_score")}
            for e in enrich_rows
            if float(e.get("confidence_score", 0.0)) < self.settings.target_min_fuzzy_score
        ]
        audit_rej_sum = sum(int(a.get("rows_rejected", 0)) for a in audit_rows)
        actual_rej_cnt = len(rejected_rows)
        rej_diff = abs(audit_rej_sum - actual_rej_cnt)

        passed = len(low_conf) == 0 and rej_diff == 0
        return DQCheckResult(
            check_id="DQ-08",
            name="Ambang Batas Fuzzy Matching (>= 0.65) & Akuntansi Audit Log",
            passed=passed,
            metric_value=f"{len(low_conf)} skor < 0.65, selisih rejected_records={rej_diff}",
            target=f"0 skor < {self.settings.target_min_fuzzy_score} & selisih audit = 0",
            details={
                "total_enrichment_logs": len(enrich_rows),
                "below_threshold_count": len(low_conf),
                "below_threshold_samples": low_conf[:10],
                "audit_rows_rejected_sum": audit_rej_sum,
                "actual_rejected_table_count": actual_rej_cnt,
            },
        )

    def run(self) -> DQReport:
        raw_docs = self.adapter.fetch_mongo_collection("raw_umkm_documents")
        meta_docs = self.adapter.fetch_mongo_collection("source_metadata_logs")
        clean_rows = self.adapter.fetch_pg_table("umkm_clean")
        enrich_rows = self.adapter.fetch_pg_table("umkm_enrichment_log")
        audit_rows = self.adapter.fetch_pg_table("etl_audit_log")
        rejected_rows = self.adapter.fetch_pg_table("rejected_records")

        checks: List[DQCheckResult] = [
            self._check_schema_contract(raw_docs, meta_docs),
            self._check_pk_fk_integrity(clean_rows, enrich_rows),
            self._check_phone_e164(clean_rows),
        ]
        comp_check, comp_metrics = self._check_completeness_and_dq_score(raw_docs, clean_rows)
        checks.append(comp_check)
        checks.append(self._check_geospatial_coords(clean_rows))
        checks.append(self._check_residual_duplicates(clean_rows))
        checks.append(self._check_sector_harmonization(clean_rows))
        checks.append(self._check_enrichment_and_audit(enrich_rows, audit_rows, rejected_rows))

        provinces = sorted({str(r.get("provinsi", "")) for r in clean_rows if r.get("provinsi")})
        overall_passed = all(c.passed for c in checks)
        summary = {
            "total_checks": len(checks),
            "passed_checks": sum(1 for c in checks if c.passed),
            "failed_checks": sum(1 for c in checks if not c.passed),
            "mongo_raw_documents": len(raw_docs),
            "pg_umkm_clean": len(clean_rows),
            "pg_enrichment_logs": len(enrich_rows),
            "pg_rejected_records": len(rejected_rows),
            "provinces_covered": len(provinces),
            "scale_target_met": self.settings.target_scale_min <= len(raw_docs) <= self.settings.target_scale_max
            or len(raw_docs) >= self.settings.target_scale_min,
            **comp_metrics,
        }
        return DQReport(
            generated_at=datetime.now(WIB).isoformat(),
            mode=self.mode,
            overall_passed=overall_passed,
            summary=summary,
            checks=checks,
        )


def render_dq_markdown(report: DQReport) -> str:
    badge = "LULUS (PASS)" if report.overall_passed else "GAGAL (FAIL)"
    s = report.summary
    lines = [
        "# Laporan Pengujian Kualitas Data (Data Quality QA)",
        "",
        f"- **Waktu Eksekusi**: `{report.generated_at}`",
        f"- **Mode Pengujian**: `{report.mode}`",
        f"- **Status Keseluruhan**: **{badge}** ({s['passed_checks']}/{s['total_checks']} pengecekan lulus)",
        "",
        "## Ringkasan Metrik Utama",
        "",
        "| Metrik | Nilai |",
        "| --- | --- |",
        f"| Total Dokumen Mentah (MongoDB `raw_umkm_documents`) | {s['mongo_raw_documents']} |",
        f"| Total UMKM Bersih (PostgreSQL `umkm_clean`) | {s['pg_umkm_clean']} |",
        f"| Cakupan Wilayah Provinsi | {s['provinces_covered']} provinsi |",
        f"| Total Log Pengayaan (`umkm_enrichment_log`) | {s['pg_enrichment_logs']} |",
        f"| Total Record Ditolak (`rejected_records`) | {s['pg_rejected_records']} |",
        f"| Completeness Data Mentah | {s['raw_completeness_pct']}% |",
        f"| Completeness Data Bersih | {s['clean_completeness_pct']}% (+{s['completeness_gain_pct']} poin) |",
        f"| Rata-Rata Data Quality Score | {s['avg_dq_score']} / 100 |",
        "",
        "## Rincian Hasil Validasi Aturan Kualitas Data",
        "",
        "| ID | Dimensi Pengujian | Hasil Aktual | Target | Status |",
        "| --- | --- | --- | --- | --- |",
    ]
    for c in report.checks:
        lines.append(
            f"| {c.check_id} | {c.name} | {c.metric_value} | {c.target} | **{'PASS' if c.passed else 'FAIL'}** |"
        )
    return "\n".join(lines) + "\n"


def main() -> None:
    parser = argparse.ArgumentParser(description="Jalankan Data Quality QA Suite (Habil - 241712030)")
    parser.add_argument("--mode", choices=["fixture", "live"], default="fixture")
    parser.add_argument("--fixture-dir", type=Path, default=None)
    parser.add_argument("--output-dir", type=Path, default=None)
    args = parser.parse_args()

    settings = get_qa_settings()
    out_dir = args.output_dir or settings.report_dir
    out_dir.mkdir(parents=True, exist_ok=True)

    adapter = create_qa_adapter(settings, mode=args.mode, fixture_dir=args.fixture_dir)
    try:
        report = DataQualityValidator(adapter, settings, args.mode).run()
    finally:
        adapter.close()

    (out_dir / "dq_qa_report.json").write_text(
        json.dumps(report.to_dict(), indent=2, ensure_ascii=False), encoding="utf-8"
    )
    (out_dir / "dq_qa_report.md").write_text(render_dq_markdown(report), encoding="utf-8")
    print(render_dq_markdown(report))
    if not report.overall_passed:
        sys.exit(1)


if __name__ == "__main__":
    main()
