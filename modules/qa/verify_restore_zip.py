"""Verifikasi Restore Arsip Backup ZIP (pg_dump + mongoexport) pada Container/DB Bersih.

Penanggung Jawab: Habil Rizky Tazir (241712030) — QA, Rekonsiliasi & Dokumentasi.

Catatan Batas Peran (Sesuai Proposal Bagian H):
- Skrip backup `pg_dump` (.sql) disiapkan oleh Reza Pahlepi (`modules/postgres/`).
- Skrip ekspor `mongoexport` (.json) disiapkan oleh Tegar Madya Shafwan (`modules/mongodb/`).
- Modul ini khusus menjalankan **verifikasi integritas & uji restore arsip backup ZIP**
  pada container/database bersih untuk memenuhi target Proposal Bagian G:
  "Uji restore file backup ZIP (pg_dump dan mongoexport) di container bersih -> 100% data dan skema pulih utuh."

Mendukung 3 mode uji restore:
1. `docker`         : Restore .sql ke DB sementara bersih di container `umkm-postgres` (`psql`)
                      dan restore .json ke DB sementara bersih di container `umkm-mongodb` (`mongoimport`),
                      bandingkan seluruh tabel & koleksi, lalu hapus DB sementara.
2. `local-pg-mongo` : Restore ke instance PostgreSQL & MongoDB lokal bersih sementara.
3. `sandbox-verify` : Uji restore SQL ke SQLite bersih sementara + validasi penuh NDJSON/JSON MongoDB
                      (untuk CI/unit test otomatis dan verifikasi tanpa Docker).
"""

from __future__ import annotations

import argparse
import hashlib
import json
import os
import re
import sqlite3
import subprocess
import sys
import tempfile
import zipfile
from dataclasses import asdict, dataclass, field
from datetime import datetime, timedelta, timezone
from pathlib import Path
from typing import Any, Dict, List, Optional

REPO_ROOT = Path(__file__).resolve().parent.parent.parent
if str(REPO_ROOT) not in sys.path:
    sys.path.insert(0, str(REPO_ROOT))

from modules.qa.config import (
    MONGO_COLLECTIONS_CONTRACT,
    POSTGRES_SCHEMA_CONTRACT,
    QASettings,
    get_qa_settings,
)

WIB = timezone(timedelta(hours=7))


def sha256_file(path: Path) -> str:
    h = hashlib.sha256()
    with path.open("rb") as f:
        for chunk in iter(lambda: f.read(65536), b""):
            h.update(chunk)
    return h.hexdigest()


@dataclass
class RestoreVerificationReport:
    verified_at: str
    zip_path: str
    mode: str
    passed: bool
    recovery_pct: float
    zip_integrity_ok: bool
    checksums_checked: bool
    checksums_ok: bool
    sql_dump_found: Optional[str]
    mongo_exports_found: Dict[str, str]
    schema_tables_restored: List[str]
    schema_missing_tables: List[str]
    postgres_comparison: Dict[str, Dict[str, Any]]
    mongodb_comparison: Dict[str, Dict[str, Any]]
    errors: List[str] = field(default_factory=list)

    def to_dict(self) -> Dict[str, Any]:
        return asdict(self)


def _discover_backup_files(extract_dir: Path) -> tuple[Optional[Path], Dict[str, Path]]:
    """Menemukan file pg_dump (.sql) dan mongoexport (.json) secara fleksibel di dalam ZIP."""
    sql_files = sorted(extract_dir.rglob("*.sql"))
    pg_sql_path = sql_files[0] if sql_files else None

    mongo_files: Dict[str, Path] = {}
    for coll in MONGO_COLLECTIONS_CONTRACT:
        for candidate in sorted(extract_dir.rglob("*.json")):
            if candidate.name.lower() == "manifest.json":
                continue
            if coll.lower() in candidate.stem.lower():
                mongo_files[coll] = candidate
                break
    return pg_sql_path, mongo_files


def _parse_mongoexport_file(json_path: Path) -> List[Dict[str, Any]]:
    raw = json_path.read_text(encoding="utf-8").strip()
    if not raw:
        return []
    if raw.startswith("["):
        return json.loads(raw)
    return [json.loads(line) for line in raw.replace("\r\n", "\n").split("\n") if line.strip()]


def _pg_sql_to_sqlite_sql(pg_sql: str) -> str:
    """Adaptasi sintaks DDL PostgreSQL agar dapat diuji restore pada SQLite bersih sementara."""
    out: List[str] = []
    for line in pg_sql.splitlines():
        stripped = line.strip()
        if stripped.upper().startswith(("BEGIN;", "COMMIT;", "SET ", "SELECT PG_CATALOG", "--")):
            continue
        line = re.sub(r"\bCASCADE\s*;", ";", line, flags=re.IGNORECASE)
        line = re.sub(r"\bDOUBLE PRECISION\b", "REAL", line, flags=re.IGNORECASE)
        line = re.sub(r"\bTIMESTAMPTZ\b", "TEXT", line, flags=re.IGNORECASE)
        line = re.sub(r"\bTIMESTAMP WITH TIME ZONE\b", "TEXT", line, flags=re.IGNORECASE)
        line = re.sub(r"\bNUMERIC\(\d+,\s*\d+\)", "REAL", line, flags=re.IGNORECASE)
        line = re.sub(r"\bVARCHAR\(\d+\)", "TEXT", line, flags=re.IGNORECASE)
        out.append(line)
    return "\n".join(out)


def _estimate_sql_insert_counts(pg_sql: str) -> Dict[str, int]:
    """Menghitung jumlah pernyataan INSERT per tabel saat manifest.json tidak disediakan."""
    counts = {tbl: 0 for tbl in POSTGRES_SCHEMA_CONTRACT}
    pattern = re.compile(r"INSERT\s+INTO\s+(?:public\.)?\"?([a-zA-Z0-9_]+)\"?", re.IGNORECASE)
    for m in pattern.finditer(pg_sql):
        tbl = m.group(1).lower()
        if tbl in counts:
            counts[tbl] += 1
    return counts


def _verify_restore_sandbox(
    extract_dir: Path,
    pg_sql_path: Path,
    mongo_files: Dict[str, Path],
    manifest: Optional[Dict[str, Any]],
    errors: List[str],
) -> Dict[str, Any]:
    pg_sql = pg_sql_path.read_text(encoding="utf-8")
    pg_expected = (
        manifest.get("expected_counts", {}).get("postgres", {})
        if manifest
        else _estimate_sql_insert_counts(pg_sql)
    )

    clean_db = extract_dir / "clean_restore_verify.db"
    conn = sqlite3.connect(str(clean_db))
    try:
        conn.execute("PRAGMA foreign_keys = ON;")
        conn.executescript(_pg_sql_to_sqlite_sql(pg_sql))

        cur = conn.execute(
            "SELECT name FROM sqlite_master WHERE type='table' AND name NOT LIKE 'sqlite_%'"
        )
        restored_tables = sorted(r[0] for r in cur.fetchall())
        expected_tables = sorted(POSTGRES_SCHEMA_CONTRACT.keys())
        missing_tables = [t for t in expected_tables if t not in restored_tables]

        pg_comparison: Dict[str, Dict[str, Any]] = {}
        for tbl in expected_tables:
            exp_cnt = int(pg_expected.get(tbl, 0))
            act_cnt = (
                int(conn.execute(f"SELECT COUNT(*) FROM {tbl}").fetchone()[0])
                if tbl in restored_tables
                else 0
            )
            matched = (tbl in restored_tables) and (exp_cnt == act_cnt)
            if not matched:
                errors.append(
                    f"Restore PostgreSQL '{tbl}' tidak cocok: expected={exp_cnt}, restored={act_cnt}"
                )
            pg_comparison[tbl] = {"expected": exp_cnt, "restored": act_cnt, "matched": matched}
    finally:
        conn.close()

    mongo_expected = manifest.get("expected_counts", {}).get("mongodb", {}) if manifest else {}
    mongo_comparison: Dict[str, Dict[str, Any]] = {}
    for coll, req_fields in MONGO_COLLECTIONS_CONTRACT.items():
        coll_path = mongo_files.get(coll)
        if not coll_path or not coll_path.exists():
            errors.append(f"File mongoexport tidak ditemukan dalam ZIP untuk koleksi '{coll}'")
            mongo_comparison[coll] = {
                "expected": int(mongo_expected.get(coll, 0)),
                "restored": 0,
                "valid_provenance": False,
                "matched": False,
            }
            continue

        docs = _parse_mongoexport_file(coll_path)
        act_cnt = len(docs)
        exp_cnt = int(mongo_expected.get(coll, act_cnt))
        ids = [str(d.get("_id")) for d in docs if d.get("_id") is not None]
        unique_ok = (len(ids) == len(set(ids))) if ids else True
        prov_ok = all(
            all(
                (f in d and d[f] not in (None, ""))
                or (f == "fetched_count" and d.get("record_count") not in (None, ""))
                for f in req_fields
            )
            for d in docs
        )
        matched = (exp_cnt == act_cnt) and unique_ok and prov_ok
        if not matched:
            errors.append(
                f"Restore MongoDB '{coll}' tidak valid: expected={exp_cnt}, restored={act_cnt}, "
                f"unique_ids={unique_ok}, provenance_ok={prov_ok}"
            )
        mongo_comparison[coll] = {
            "expected": exp_cnt,
            "restored": act_cnt,
            "unique_ids_ok": unique_ok,
            "valid_provenance": prov_ok,
            "matched": matched,
        }

    return {
        "restored_tables": restored_tables,
        "missing_tables": missing_tables,
        "pg_comparison": pg_comparison,
        "mongo_comparison": mongo_comparison,
    }


def _verify_restore_real_db(
    pg_sql_path: Path,
    mongo_files: Dict[str, Path],
    manifest: Optional[Dict[str, Any]],
    settings: QASettings,
    mode: str,
    errors: List[str],
) -> Dict[str, Any]:
    """Uji restore aktual pada database sementara bersih di container `umkm-postgres` & `umkm-mongodb`."""
    stamp = datetime.now(WIB).strftime("%Y%m%d%H%M%S")
    temp_pg_db = f"umkm_restore_verify_{stamp}"
    temp_mongo_db = f"umkm_restore_verify_{stamp}"
    pg_sql_text = pg_sql_path.read_text(encoding="utf-8")

    pg_env = os.environ.copy()
    pg_env["PGPASSWORD"] = settings.postgres_password

    def run_psql(db_name: str, sql_cmd: Optional[str] = None, sql_file: Optional[Path] = None) -> str:
        if mode == "local-pg-mongo":
            base = [
                "psql", "-h", settings.postgres_host, "-p", str(settings.postgres_port),
                "-U", settings.postgres_user, "-d", db_name, "-t", "-A",
            ]
            if sql_cmd:
                return subprocess.run(base + ["-c", sql_cmd], env=pg_env, capture_output=True, text=True, check=True).stdout.strip()
            assert sql_file is not None
            return subprocess.run(base + ["-f", str(sql_file)], env=pg_env, capture_output=True, text=True, check=True).stdout.strip()
        else:
            base = [
                "docker", "exec", "-i",
                "-e", f"PGPASSWORD={settings.postgres_password}",
                settings.postgres_container,
                "psql", "-U", settings.postgres_user, "-d", db_name, "-t", "-A",
            ]
            if sql_cmd:
                return subprocess.run(base + ["-c", sql_cmd], capture_output=True, text=True, check=True).stdout.strip()
            assert sql_file is not None
            return subprocess.run(base, input=sql_file.read_text(encoding="utf-8"), capture_output=True, text=True, check=True).stdout.strip()

    restored_tables: List[str] = []
    missing_tables: List[str] = []
    pg_comparison: Dict[str, Dict[str, Any]] = {}
    mongo_comparison: Dict[str, Dict[str, Any]] = {}

    # 1. Restore PostgreSQL ke database bersih sementara
    try:
        run_psql("postgres", sql_cmd=f'CREATE DATABASE "{temp_pg_db}";')
        run_psql(temp_pg_db, sql_file=pg_sql_path)

        tbl_out = run_psql(
            temp_pg_db,
            sql_cmd="SELECT tablename FROM pg_tables WHERE schemaname='public' ORDER BY tablename;",
        )
        restored_tables = [t.strip() for t in tbl_out.splitlines() if t.strip()]
        expected_tables = sorted(POSTGRES_SCHEMA_CONTRACT.keys())
        missing_tables = [t for t in expected_tables if t not in restored_tables]

        pg_expected = (
            manifest.get("expected_counts", {}).get("postgres", {})
            if manifest
            else _estimate_sql_insert_counts(pg_sql_text)
        )
        for tbl in expected_tables:
            act_cnt = (
                int(run_psql(temp_pg_db, sql_cmd=f"SELECT COUNT(*) FROM {tbl};"))
                if tbl in restored_tables
                else 0
            )
            exp_cnt = int(pg_expected.get(tbl, act_cnt))
            matched = (tbl in restored_tables) and (exp_cnt == act_cnt)
            if not matched:
                errors.append(f"Selisih restore PostgreSQL '{tbl}': expected={exp_cnt}, restored={act_cnt}")
            pg_comparison[tbl] = {"expected": exp_cnt, "restored": act_cnt, "matched": matched}
    finally:
        drop_cmd = (
            ["psql", "-h", settings.postgres_host, "-p", str(settings.postgres_port), "-U", settings.postgres_user, "-d", "postgres", "-c", f'DROP DATABASE IF EXISTS "{temp_pg_db}";']
            if mode == "local-pg-mongo"
            else ["docker", "exec", "-e", f"PGPASSWORD={settings.postgres_password}", settings.postgres_container, "psql", "-U", settings.postgres_user, "-d", "postgres", "-c", f'DROP DATABASE IF EXISTS "{temp_pg_db}";']
        )
        subprocess.run(drop_cmd, env=pg_env, capture_output=True, check=False)

    # 2. Restore MongoDB ke database bersih sementara
    from pymongo import MongoClient

    mongo_client = MongoClient(settings.mongo_uri, serverSelectionTimeoutMS=5000)
    try:
        mongo_expected = manifest.get("expected_counts", {}).get("mongodb", {}) if manifest else {}
        for coll in MONGO_COLLECTIONS_CONTRACT:
            coll_file = mongo_files.get(coll)
            if not coll_file or not coll_file.exists():
                errors.append(f"File mongoexport hilang untuk koleksi '{coll}'")
                mongo_comparison[coll] = {"expected": int(mongo_expected.get(coll, 0)), "restored": 0, "matched": False}
                continue

            raw_text = coll_file.read_text(encoding="utf-8").strip()
            json_array_flag = ["--jsonArray"] if raw_text.startswith("[") else []
            if mode == "local-pg-mongo":
                subprocess.run(
                    [
                        "mongoimport",
                        f"--uri={settings.mongo_uri}",
                        f"--db={temp_mongo_db}",
                        f"--collection={coll}",
                        *json_array_flag,
                        f"--file={coll_file}",
                    ],
                    check=True,
                    capture_output=True,
                )
            else:
                subprocess.run(
                    [
                        "docker", "exec", "-i",
                        settings.mongo_container,
                        "mongoimport",
                        f"--db={temp_mongo_db}",
                        f"--collection={coll}",
                        *json_array_flag,
                    ],
                    input=raw_text,
                    text=True,
                    check=True,
                    capture_output=True,
                )

            act_cnt = mongo_client[temp_mongo_db][coll].count_documents({})
            exp_cnt = int(mongo_expected.get(coll, len(_parse_mongoexport_file(coll_file))))
            matched = exp_cnt == act_cnt
            if not matched:
                errors.append(f"Selisih restore MongoDB '{coll}': expected={exp_cnt}, restored={act_cnt}")
            mongo_comparison[coll] = {"expected": exp_cnt, "restored": act_cnt, "matched": matched}
    finally:
        mongo_client.drop_database(temp_mongo_db)
        mongo_client.close()

    return {
        "restored_tables": restored_tables,
        "missing_tables": missing_tables,
        "pg_comparison": pg_comparison,
        "mongo_comparison": mongo_comparison,
    }


def verify_backup_zip(
    zip_path: Path,
    settings: Optional[QASettings] = None,
    mode: str = "sandbox-verify",
) -> RestoreVerificationReport:
    """Memverifikasi integritas arsip backup ZIP & menguji restore 100% pada database bersih."""
    cfg = settings or get_qa_settings()
    errors: List[str] = []
    if not zip_path.exists():
        raise FileNotFoundError(f"Arsip backup ZIP tidak ditemukan: {zip_path}")

    with tempfile.TemporaryDirectory(prefix="umkm_restore_verify_") as tmp_str:
        extract_dir = Path(tmp_str)
        with zipfile.ZipFile(zip_path, "r") as zf:
            bad_entry = zf.testzip()
            zip_ok = bad_entry is None
            if not zip_ok:
                errors.append(f"Arsip ZIP rusak pada entry: {bad_entry}")
            zf.extractall(extract_dir)

        manifest_path = extract_dir / "manifest.json"
        manifest: Optional[Dict[str, Any]] = None
        checksums_checked = False
        checksums_ok = True

        if manifest_path.exists():
            manifest = json.loads(manifest_path.read_text(encoding="utf-8"))
            files_list = manifest.get("files", [])
            if files_list:
                checksums_checked = True
                for fm in files_list:
                    target = extract_dir / fm["path"]
                    if not target.exists():
                        checksums_ok = False
                        errors.append(f"File pada manifest tidak ditemukan: {fm['path']}")
                        continue
                    if sha256_file(target) != fm["sha256"]:
                        checksums_ok = False
                        errors.append(f"Checksum SHA-256 tidak cocok untuk: {fm['path']}")

        pg_sql_path, mongo_files = _discover_backup_files(extract_dir)
        if pg_sql_path is None:
            errors.append("File dump PostgreSQL (.sql hasil pg_dump) tidak ditemukan dalam arsip ZIP.")
            return RestoreVerificationReport(
                verified_at=datetime.now(WIB).isoformat(),
                zip_path=str(zip_path),
                mode=mode,
                passed=False,
                recovery_pct=0.0,
                zip_integrity_ok=zip_ok,
                checksums_checked=checksums_checked,
                checksums_ok=checksums_ok,
                sql_dump_found=None,
                mongo_exports_found={k: str(v.relative_to(extract_dir)) for k, v in mongo_files.items()},
                schema_tables_restored=[],
                schema_missing_tables=sorted(POSTGRES_SCHEMA_CONTRACT.keys()),
                postgres_comparison={},
                mongodb_comparison={},
                errors=errors,
            )

        if mode == "sandbox-verify":
            res = _verify_restore_sandbox(extract_dir, pg_sql_path, mongo_files, manifest, errors)
        elif mode in ("docker", "local-pg-mongo"):
            res = _verify_restore_real_db(pg_sql_path, mongo_files, manifest, cfg, mode, errors)
        else:
            raise ValueError(f"Mode verifikasi restore tidak dikenal: {mode}")

        sql_rel = pg_sql_path.relative_to(extract_dir).as_posix()
        mongo_rel = {k: v.relative_to(extract_dir).as_posix() for k, v in mongo_files.items()}

    total_exp = sum(v["expected"] for v in res["pg_comparison"].values()) + sum(
        v["expected"] for v in res["mongo_comparison"].values()
    )
    total_restored = sum(v["restored"] for v in res["pg_comparison"].values()) + sum(
        v["restored"] for v in res["mongo_comparison"].values()
    )
    recovery_pct = round((min(total_restored, total_exp) / max(total_exp, 1)) * 100.0, 2)

    all_pg_ok = all(v["matched"] for v in res["pg_comparison"].values())
    all_mongo_ok = all(v["matched"] for v in res["mongo_comparison"].values())
    passed = (
        zip_ok
        and checksums_ok
        and not res["missing_tables"]
        and all_pg_ok
        and all_mongo_ok
        and not errors
    )

    return RestoreVerificationReport(
        verified_at=datetime.now(WIB).isoformat(),
        zip_path=str(zip_path),
        mode=mode,
        passed=passed,
        recovery_pct=recovery_pct,
        zip_integrity_ok=zip_ok,
        checksums_checked=checksums_checked,
        checksums_ok=checksums_ok,
        sql_dump_found=sql_rel,
        mongo_exports_found=mongo_rel,
        schema_tables_restored=res["restored_tables"],
        schema_missing_tables=res["missing_tables"],
        postgres_comparison=res["pg_comparison"],
        mongodb_comparison=res["mongo_comparison"],
        errors=errors,
    )


def render_restore_markdown(report: RestoreVerificationReport) -> str:
    badge = "LULUS 100% (PASS)" if report.passed else "GAGAL (FAIL)"
    sha_status = (
        ("OK" if report.checksums_ok else "FAILED")
        if report.checksums_checked
        else "N/A (tanpa manifest.json)"
    )
    lines = [
        "# Laporan Verifikasi Restore Arsip Backup ZIP (`pg_dump` + `mongoexport`)",
        "",
        f"- **Waktu Verifikasi**: `{report.verified_at}`",
        f"- **Arsip ZIP**: `{report.zip_path}`",
        f"- **Mode Uji Restore**: `{report.mode}`",
        f"- **Integritas ZIP**: `{'OK' if report.zip_integrity_ok else 'FAILED'}` | **SHA-256**: `{sha_status}`",
        f"- **Persentase Pemulihan Data & Skema**: **{report.recovery_pct}%**",
        f"- **Status Verifikasi**: **{badge}**",
        "",
        "## 1. Pemulihan Tabel PostgreSQL (`pg_dump`)",
        "",
        "| Nama Tabel | Expected Rows | Restored Rows | Status |",
        "| --- | ---: | ---: | --- |",
    ]
    for tbl, info in report.postgres_comparison.items():
        lines.append(
            f"| `{tbl}` | {info['expected']} | {info['restored']} | **{'MATCH' if info['matched'] else 'MISMATCH'}** |"
        )

    lines.extend(
        [
            "",
            "## 2. Pemulihan Koleksi MongoDB (`mongoexport`)",
            "",
            "| Nama Koleksi | Expected Docs | Restored Docs | Status |",
            "| --- | ---: | ---: | --- |",
        ]
    )
    for coll, info in report.mongodb_comparison.items():
        lines.append(
            f"| `{coll}` | {info['expected']} | {info['restored']} | **{'MATCH' if info['matched'] else 'MISMATCH'}** |"
        )

    if report.errors:
        lines.extend(["", "## 3. Daftar Error", ""])
        for err in report.errors:
            lines.append(f"- {err}")

    return "\n".join(lines) + "\n"


def main() -> None:
    parser = argparse.ArgumentParser(
        description="Verifikasi restore file backup ZIP (pg_dump + mongoexport) pada DB/container bersih"
    )
    parser.add_argument("--zip", type=Path, required=True, help="Path file arsip backup .zip")
    parser.add_argument(
        "--mode",
        choices=["sandbox-verify", "docker", "local-pg-mongo"],
        default="docker",
        help="Mode uji restore (default: docker menggunakan container umkm-postgres & umkm-mongodb)",
    )
    parser.add_argument("--output-dir", type=Path, default=None)
    args = parser.parse_args()

    settings = get_qa_settings()
    out_dir = args.output_dir or settings.report_dir
    out_dir.mkdir(parents=True, exist_ok=True)

    report = verify_backup_zip(args.zip, settings=settings, mode=args.mode)
    (out_dir / "restore_verification_report.json").write_text(
        json.dumps(report.to_dict(), indent=2, ensure_ascii=False), encoding="utf-8"
    )
    (out_dir / "restore_verification_report.md").write_text(render_restore_markdown(report), encoding="utf-8")
    print(render_restore_markdown(report))
    if not report.passed:
        sys.exit(1)


if __name__ == "__main__":
    main()
