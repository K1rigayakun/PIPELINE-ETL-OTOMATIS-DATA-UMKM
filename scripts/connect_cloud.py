"""CLI Setup & Verification Wizard untuk Menghubungkan Pipeline ke Supabase + MongoDB (Atlas/Docker).

Fitur:
1. Memvalidasi koneksi TLS ke Supabase PostgreSQL (Direct / Session Pooler :5432 / Transaction Pooler :6543)
   dan MongoDB (Docker lokal atau MongoDB Atlas `mongodb+srv://...`).
2. Menjalankan inisialisasi skema idempoten:
   - PostgreSQL/Supabase: `01_init_schema.sql` s.d. `04_supabase_security.sql` (mendukung schema `public` maupun `umkm_warehouse`).
   - MongoDB: koleksi `raw_umkm_documents`, `source_metadata_logs`, `raw_umkm_quarantine` beserta `$jsonSchema` validator dan indeks.
3. Opsional `--seed-size`: memuat dataset riil (KKI BI, Satu Data Indonesia, Nominatim OSM) ke Supabase + MongoDB
   lalu memverifikasi rekonsiliasi lintas database (0 orphan record).
"""

from __future__ import annotations

import argparse
import asyncio
import os
import re
import sys
from pathlib import Path

REPO_ROOT = Path(__file__).resolve().parent.parent
BACKEND_DIR = REPO_ROOT / "backend"
for path in (str(REPO_ROOT), str(BACKEND_DIR)):
    if path not in sys.path:
        sys.path.insert(0, path)

from app.core.config import Settings
from app.core.container import build_container
from modules.postgres.config import normalize_postgres_dsn, validate_schema_name

_CRED_MASK_RE = re.compile(r"(://[^:/@]+:)[^@]+(@)")


def _load_dotenv(env_path: Path) -> None:
    if not env_path.exists():
        return
    for raw_line in env_path.read_text(encoding="utf-8").splitlines():
        line = raw_line.strip()
        if not line or line.startswith("#") or "=" not in line:
            continue
        key, value = line.split("=", 1)
        k = key.strip()
        v = value.strip().strip('"').strip("'")
        if k and k not in os.environ:
            os.environ[k] = v


def _mask_url(raw_url: str) -> str:
    if not raw_url:
        return "(kosong)"
    return _CRED_MASK_RE.sub(r"\1***\2", raw_url)


def _write_env_file(
    env_path: Path,
    supabase_url: str,
    schema: str,
    mongo_uri: str,
    mongo_db: str,
) -> None:
    lines: dict[str, str] = {}
    if env_path.exists():
        for raw in env_path.read_text(encoding="utf-8").splitlines():
            stripped = raw.strip()
            if stripped and not stripped.startswith("#") and "=" in stripped:
                k, v = stripped.split("=", 1)
                lines[k.strip()] = v.strip()

    lines["STORAGE_MODE"] = "hybrid"
    lines["AUTO_INIT_SCHEMA"] = "true"
    if supabase_url:
        lines["SUPABASE_DB_URL"] = normalize_postgres_dsn(supabase_url)
        lines["POSTGRES_DSN"] = normalize_postgres_dsn(supabase_url)
    lines["POSTGRES_SCHEMA"] = schema
    if mongo_uri:
        lines["MONGO_URI"] = mongo_uri
    lines["MONGO_DB"] = mongo_db

    out = [
        "# Konfigurasi Hybrid Cloud (Supabase + MongoDB) - jangan commit berkas .env ke Git",
        *(f"{k}={v}" for k, v in lines.items()),
        "",
    ]
    env_path.write_text("\n".join(out), encoding="utf-8")


async def _run(args: argparse.Namespace) -> int:
    _load_dotenv(REPO_ROOT / ".env")
    supabase_url = (
        args.supabase_url
        or os.getenv("SUPABASE_DB_URL", "").strip()
        or os.getenv("POSTGRES_DSN", "").strip()
        or os.getenv("DATABASE_URL", "").strip()
    )
    schema = validate_schema_name(args.schema or os.getenv("POSTGRES_SCHEMA", "public"))
    mongo_uri = args.mongo_uri or os.getenv("MONGO_URI", "mongodb://localhost:27017")
    mongo_db = args.mongo_db or os.getenv("MONGO_DB", "umkm_datalake")

    if not supabase_url:
        print("[ERROR] SUPABASE_DB_URL / POSTGRES_DSN kosong. Berikan via --supabase-url atau berkas .env.")
        return 1

    norm_pg = normalize_postgres_dsn(supabase_url)
    print(f"[1/4] Target Supabase/PostgreSQL : {_mask_url(norm_pg)} (schema={schema})")
    print(f"[1/4] Target MongoDB             : {_mask_url(mongo_uri)} (db={mongo_db})")

    if args.save_env:
        _write_env_file(REPO_ROOT / ".env", norm_pg, schema, mongo_uri, mongo_db)
        print(f"[INFO] Konfigurasi disimpan ke {REPO_ROOT / '.env'}")

    settings = Settings(
        storage_mode="hybrid",
        postgres_dsn=norm_pg,
        supabase_db_url=norm_pg,
        postgres_schema=schema,
        auto_init_schema=bool(args.init),
        mongo_uri=mongo_uri,
        mongo_db=mongo_db,
        kafka_enabled=False,
        etl_scheduler_enabled=False,
    )
    container = build_container(settings)

    if args.init:
        print("[2/4] Menjalankan inisialisasi skema PostgreSQL/Supabase & koleksi MongoDB...")
        res = await asyncio.to_thread(container.store.ensure_cloud_schemas)
        print(f"      Postgres init : {res.get('postgres')}")
        print(f"      MongoDB init  : {res.get('mongodb')}")
    else:
        print("[2/4] Melewati inisialisasi skema (gunakan --init untuk migrasi awal).")

    print("[3/4] Memeriksa konektivitas lintas basis data...")
    health = await container.store.probe_connections()
    for name, comp in health.items():
        print(f"      {name:10s} : status={comp.status} latency={comp.latency_ms}ms ({comp.detail})")

    if any(comp.status != "connected" for comp in health.values()):
        print("[ERROR] Salah satu koneksi belum berstatus 'connected'. Periksa DSN, password, whitelist IP Atlas, atau jalankan --init.")
        return 2

    target_seed = args.seed_size
    if args.seed_all:
        pool = getattr(container.orchestrator.extractor, "_mixed_pool", [])
        target_seed = len(pool) or 19244

    if target_seed > 0:
        print(f"[4/4] Memuat {target_seed} entitas UMKM riil (KKI BI + Satu Data + Nominatim OSM)...")
        remaining = target_seed
        chunk_idx = 0
        total_chunks = (target_seed + 1999) // 2000
        while remaining > 0:
            chunk = min(remaining, 2000)
            chunk_idx += 1
            trigger_res = await container.orchestrator.execute_micro_batch(
                batch_size=chunk,
                source_mode="mixed",
            )
            print(
                f"      [Chunk {chunk_idx}/{total_chunks}] {trigger_res.audit.batch_id}: "
                f"masuk={trigger_res.audit.rows_in}, "
                f"merged={trigger_res.audit.rows_merged}, "
                f"ditolak={trigger_res.audit.rows_rejected}, "
                f"avg_dq={trigger_res.audit.avg_dq_score}"
            )
            remaining -= chunk
    else:
        print("[4/4] Melewati muat data awal (tambahkan --seed-all atau --seed-size 1280 untuk mengisi data riil).")

    container.reconciler.mode = container.store.active_mode
    rec = await container.reconciler.reconcile_detailed()
    counts = rec.to_counts_dict()
    print(
        f"[OK] Rekonsiliasi: {rec.consistency_status} "
        f"(mongo_unik={counts['mongo_unique_source_ids']}, "
        f"pg_clean={counts['pg_clean_total']}, "
        f"orphan_mongo={counts['orphan_in_mongo']}, "
        f"orphan_pg={counts['orphan_in_postgres']})"
    )
    return 0 if rec.passed else 3


def main() -> None:
    parser = argparse.ArgumentParser(
        description="Inisialisasi & uji koneksi Hybrid ETL UMKM ke Supabase + MongoDB Atlas/Docker"
    )
    parser.add_argument("--supabase-url", default="", help="URI PostgreSQL Supabase (Direct/Session/Transaction Pooler)")
    parser.add_argument("--schema", default="", help="Nama schema PostgreSQL target (default: public; pakai umkm_warehouse bila berbagi project)")
    parser.add_argument("--mongo-uri", default="", help="URI MongoDB (mongodb+srv://... Atlas atau mongodb://localhost:27017)")
    parser.add_argument("--mongo-db", default="", help="Nama database MongoDB target (default: umkm_datalake)")
    parser.add_argument("--init", action="store_true", help="Terapkan migrasi tabel, view, fungsi, RLS Supabase & validator MongoDB")
    parser.add_argument("--seed-size", type=int, default=0, help="Jumlah record UMKM riil untuk dimuat awal (mis. 600 atau 1280)")
    parser.add_argument("--seed-all", action="store_true", help="Muat 100%% seluruh dataset riil gabungan (KKI BI + Satu Data) ke Supabase & MongoDB")
    parser.add_argument("--save-env", action="store_true", help="Simpan konfigurasi koneksi ke berkas .env lokal")
    args = parser.parse_args()
    raise SystemExit(asyncio.run(_run(args)))


if __name__ == "__main__":
    main()
