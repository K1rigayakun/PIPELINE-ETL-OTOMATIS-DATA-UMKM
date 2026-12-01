"""Skrip Backup `pg_dump` dan Verifikasi Restore 100% Database `umkm_warehouse`.

Modul            : modules/postgres/scripts/backup_restore.py
Penanggung Jawab : Reza Pahlepi (241712010) - Data Modeling & PostgreSQL Lead

Catatan:
- Ditempatkan di subfolder `scripts/` agar tidak ikut tereksekusi secara otomatis oleh
  `/docker-entrypoint-initdb.d` saat container PostgreSQL 16 pertama kali booting.
- Menghasilkan dump SQL portabel (`--inserts --no-owner --no-privileges --encoding=UTF8`)
  yang kompatibel 100% dengan `psql` maupun `modules/qa/verify_restore_zip.py`.
- Menyediakan subcommand `backup` dan `verify-restore` untuk mode `docker` dan `local`.
"""

from __future__ import annotations

import argparse
import hashlib
import json
import os
import subprocess
import sys
import zipfile
from datetime import datetime, timedelta, timezone
from pathlib import Path
from typing import Any

REPO_ROOT = Path(__file__).resolve().parent.parent.parent.parent
if str(REPO_ROOT) not in sys.path:
    sys.path.insert(0, str(REPO_ROOT))

from modules.postgres.config import (
    REQUIRED_FUNCTIONS,
    REQUIRED_TABLES,
    REQUIRED_VIEWS,
    PostgresSettings,
    get_postgres_settings,
)

WIB = timezone(timedelta(hours=7))


def sha256_file(path: Path) -> str:
    digest = hashlib.sha256()
    with path.open("rb") as fh:
        for chunk in iter(lambda: fh.read(65536), b""):
            digest.update(chunk)
    return digest.hexdigest()


def _run_cmd(
    cmd: list[str],
    *,
    env: dict[str, str] | None = None,
    input_bytes: bytes | None = None,
) -> subprocess.CompletedProcess[bytes]:
    proc = subprocess.run(
        cmd,
        input=input_bytes,
        stdout=subprocess.PIPE,
        stderr=subprocess.PIPE,
        env=env,
        check=False,
    )
    if proc.returncode != 0:
        err_msg = proc.stderr.decode("utf-8", errors="replace").strip()
        raise RuntimeError(f"Perintah gagal (exit {proc.returncode}): {' '.join(cmd)}\n{err_msg}")
    return proc


def _psql_exec(
    settings: PostgresSettings,
    mode: str,
    database: str,
    sql: str,
    *,
    tuples_only: bool = False,
) -> str:
    if mode == "docker":
        cmd = [
            "docker",
            "exec",
            "-i",
            "-e",
            f"PGPASSWORD={settings.password}",
            settings.container_name,
            "psql",
            "-v",
            "ON_ERROR_STOP=1",
            "-U",
            settings.user,
            "-d",
            database,
        ]
        if tuples_only:
            cmd.extend(["-t", "-A"])
        proc = _run_cmd(cmd, input_bytes=sql.encode("utf-8"))
        return proc.stdout.decode("utf-8", errors="replace").strip()

    env = dict(os.environ)
    env["PGPASSWORD"] = settings.password
    cmd = [
        "psql",
        "-v",
        "ON_ERROR_STOP=1",
        "-h",
        settings.host,
        "-p",
        str(settings.port),
        "-U",
        settings.user,
        "-d",
        database,
    ]
    if tuples_only:
        cmd.extend(["-t", "-A"])
    proc = _run_cmd(cmd, env=env, input_bytes=sql.encode("utf-8"))
    return proc.stdout.decode("utf-8", errors="replace").strip()


def _query_table_counts(settings: PostgresSettings, mode: str, database: str) -> dict[str, int]:
    counts: dict[str, int] = {}
    for tbl in REQUIRED_TABLES:
        out = _psql_exec(
            settings,
            mode,
            database,
            f"SELECT COUNT(*) FROM {tbl};",
            tuples_only=True,
        )
        counts[tbl] = int(out.strip() or "0")
    return counts


def _query_object_names(
    settings: PostgresSettings, mode: str, database: str, query: str
) -> set[str]:
    out = _psql_exec(settings, mode, database, query, tuples_only=True)
    return {line.strip() for line in out.splitlines() if line.strip()}


def create_backup(
    settings: PostgresSettings,
    *,
    mode: str = "docker",
    output_dir: Path | None = None,
    include_zip: bool = False,
) -> dict[str, Any]:
    """Menjalankan `pg_dump` dan membuat file `.sql` beserta manifest SHA-256 & jumlah baris."""
    out_dir = output_dir or settings.backup_dir
    out_dir.mkdir(parents=True, exist_ok=True)
    ts = datetime.now(WIB).strftime("%Y%m%d_%H%M%S")

    sql_path = out_dir / f"{settings.database}_{ts}.sql"
    manifest_path = out_dir / f"{settings.database}_{ts}.manifest.json"

    table_counts = _query_table_counts(settings, mode, settings.database)

    dump_flags = [
        "--format=plain",
        "--encoding=UTF8",
        "--no-owner",
        "--no-privileges",
        "--inserts",
        "--column-inserts",
    ]

    if mode == "docker":
        cmd = [
            "docker",
            "exec",
            "-e",
            f"PGPASSWORD={settings.password}",
            settings.container_name,
            "pg_dump",
            "-U",
            settings.user,
            "-d",
            settings.database,
            *dump_flags,
        ]
        proc = _run_cmd(cmd)
    else:
        env = dict(os.environ)
        env["PGPASSWORD"] = settings.password
        cmd = [
            "pg_dump",
            "-h",
            settings.host,
            "-p",
            str(settings.port),
            "-U",
            settings.user,
            "-d",
            settings.database,
            *dump_flags,
        ]
        proc = _run_cmd(cmd, env=env)

    sql_path.write_bytes(proc.stdout)
    checksum = sha256_file(sql_path)

    manifest = {
        "created_at": datetime.now(WIB).isoformat(),
        "database": settings.database,
        "mode": mode,
        "sql_file": sql_path.name,
        "sql_size_bytes": sql_path.stat().st_size,
        "sha256": {sql_path.name: checksum},
        "postgres_table_counts": table_counts,
        "total_rows": sum(table_counts.values()),
    }
    manifest_path.write_text(json.dumps(manifest, indent=2, ensure_ascii=False), encoding="utf-8")

    zip_path: Path | None = None
    if include_zip:
        zip_path = out_dir / f"{settings.database}_{ts}.zip"
        with zipfile.ZipFile(zip_path, "w", compression=zipfile.ZIP_DEFLATED) as zf:
            zf.write(sql_path, arcname=sql_path.name)
            zf.write(manifest_path, arcname="manifest.json")
        manifest["zip_file"] = str(zip_path)

    manifest["sql_path"] = str(sql_path)
    manifest["manifest_path"] = str(manifest_path)
    return manifest


def verify_restore(
    settings: PostgresSettings,
    *,
    sql_path: Path,
    mode: str = "docker",
    manifest_path: Path | None = None,
) -> dict[str, Any]:
    """Menguji restore file `.sql` ke database sementara bersih dan memverifikasi pemulihan 100%."""
    if not sql_path.exists():
        raise FileNotFoundError(f"File backup SQL tidak ditemukan: {sql_path}")

    expected_counts: dict[str, int] | None = None
    checksum_ok: bool | None = None

    if manifest_path is None:
        candidate = sql_path.with_suffix(".manifest.json")
        if candidate.exists():
            manifest_path = candidate

    if manifest_path and manifest_path.exists():
        manifest = json.loads(manifest_path.read_text(encoding="utf-8"))
        expected_counts = manifest.get("postgres_table_counts")
        expected_sha = manifest.get("sha256", {}).get(sql_path.name)
        if expected_sha:
            checksum_ok = sha256_file(sql_path) == expected_sha
    else:
        # Bandingkan terhadap database sumber yang sedang aktif
        expected_counts = _query_table_counts(settings, mode, settings.database)

    ts = datetime.now(WIB).strftime("%Y%m%d%H%M%S")
    temp_db = f"umkm_restore_verify_{ts}"

    try:
        _psql_exec(settings, mode, "postgres", f'DROP DATABASE IF EXISTS "{temp_db}";')
        _psql_exec(settings, mode, "postgres", f'CREATE DATABASE "{temp_db}";')

        sql_content = sql_path.read_text(encoding="utf-8")
        _psql_exec(settings, mode, temp_db, sql_content)

        restored_tables = _query_object_names(
            settings,
            mode,
            temp_db,
            "SELECT table_name FROM information_schema.tables "
            "WHERE table_schema = 'public' AND table_type = 'BASE TABLE';",
        )
        restored_views = _query_object_names(
            settings,
            mode,
            temp_db,
            "SELECT table_name FROM information_schema.views WHERE table_schema = 'public';",
        )
        restored_functions = _query_object_names(
            settings,
            mode,
            temp_db,
            "SELECT routine_name FROM information_schema.routines WHERE specific_schema = 'public';",
        )
        restored_counts = _query_table_counts(settings, mode, temp_db)

        missing_tables = sorted(set(REQUIRED_TABLES) - restored_tables)
        missing_views = sorted(set(REQUIRED_VIEWS) - restored_views)
        missing_functions = sorted(set(REQUIRED_FUNCTIONS) - restored_functions)

        comparison: dict[str, dict[str, Any]] = {}
        for tbl in REQUIRED_TABLES:
            exp = int((expected_counts or {}).get(tbl, restored_counts[tbl]))
            got = restored_counts[tbl]
            comparison[tbl] = {"expected": exp, "restored": got, "matched": exp == got}

        total_exp = sum(v["expected"] for v in comparison.values())
        total_got = sum(v["restored"] for v in comparison.values())
        recovery_pct = (
            100.0
            if total_exp == 0 and total_got == 0 and not missing_tables
            else round((min(total_got, total_exp) / max(total_exp, 1)) * 100.0, 2)
        )

        passed = (
            (checksum_ok is not False)
            and not missing_tables
            and not missing_views
            and not missing_functions
            and all(v["matched"] for v in comparison.values())
        )

        return {
            "verified_at": datetime.now(WIB).isoformat(),
            "mode": mode,
            "sql_file": str(sql_path),
            "temp_database": temp_db,
            "checksum_ok": checksum_ok,
            "missing_tables": missing_tables,
            "missing_views": missing_views,
            "missing_functions": missing_functions,
            "table_comparison": comparison,
            "recovery_pct": recovery_pct,
            "passed": passed,
        }
    finally:
        # Bersihkan database sementara setelah verifikasi selesai
        try:
            _psql_exec(
                settings,
                mode,
                "postgres",
                f"""
                SELECT pg_terminate_backend(pid)
                FROM pg_stat_activity
                WHERE datname = '{temp_db}' AND pid <> pg_backend_pid();
                DROP DATABASE IF EXISTS "{temp_db}";
                """,
            )
        except Exception:
            pass


def main() -> None:
    parser = argparse.ArgumentParser(
        description="Backup pg_dump & Verifikasi Restore PostgreSQL 16 (umkm_warehouse)"
    )
    sub = parser.add_subparsers(dest="command", required=True)

    p_backup = sub.add_parser("backup", help="Ekspor backup SQL menggunakan pg_dump")
    p_backup.add_argument("--mode", choices=["docker", "local"], default="docker")
    p_backup.add_argument("--container", default=None, help="Nama container Docker PostgreSQL")
    p_backup.add_argument("--output-dir", type=Path, default=None)
    p_backup.add_argument("--zip", action="store_true", help="Kemas juga ke arsip .zip")

    p_verify = sub.add_parser(
        "verify-restore", help="Uji restore file .sql pada database sementara bersih"
    )
    p_verify.add_argument("--sql", type=Path, required=True, help="Path file backup .sql")
    p_verify.add_argument("--manifest", type=Path, default=None, help="Path manifest JSON opsional")
    p_verify.add_argument("--mode", choices=["docker", "local"], default="docker")
    p_verify.add_argument("--container", default=None, help="Nama container Docker PostgreSQL")

    args = parser.parse_args()
    settings = get_postgres_settings()
    if getattr(args, "container", None):
        settings.container_name = args.container

    if args.command == "backup":
        res = create_backup(
            settings,
            mode=args.mode,
            output_dir=args.output_dir,
            include_zip=args.zip,
        )
        print(json.dumps(res, indent=2, ensure_ascii=False))
    elif args.command == "verify-restore":
        res = verify_restore(
            settings,
            sql_path=args.sql,
            mode=args.mode,
            manifest_path=args.manifest,
        )
        print(json.dumps(res, indent=2, ensure_ascii=False))
        if not res["passed"]:
            sys.exit(1)


if __name__ == "__main__":
    main()
