"""Test Harness Skala Penuh QA (Target Proposal: 500 - 1.500 Entitas UMKM Lintas Provinsi).

Penanggung Jawab: Habil Rizky Tazir (241712030) — QA, Rekonsiliasi & Dokumentasi.

Menyediakan dataset fixture QA sementara (default 1.000 entitas UMKM lintas 12 provinsi,
10 micro-batch) beserta fixture arsip backup ZIP untuk menguji:
- `dq_validator.py` (8 dimensi kualitas data + uji injeksi anomali)
- `reconciliation.py` (`ReconciliationPort`, deteksi orphan dua arah)
- `performance_eval.py` (benchmark query 4 panel, throughput & latensi)
- `verify_restore_zip.py` (uji restore 100% & deteksi korupsi arsip ZIP)

Catatan: File ini khusus fixture QA internal, bukan pengganti skema produksi Reza
(`modules/postgres/`), Tegar (`modules/mongodb/`), maupun Fikri (`modules/streaming/`).
"""

from __future__ import annotations

import hashlib
import json
import random
import sqlite3
import zipfile
from datetime import datetime, timedelta, timezone
from pathlib import Path
from typing import Any, Dict, List, Tuple

from modules.qa.config import STANDARD_SECTORS

WIB = timezone(timedelta(hours=7))

PROVINCE_CITIES: List[Tuple[str, str, float, float]] = [
    ("Surakarta", "Jawa Tengah", -7.5755, 110.8243),
    ("Bandung", "Jawa Barat", -6.9175, 107.6191),
    ("Sleman", "DI Yogyakarta", -7.7156, 110.3556),
    ("Surabaya", "Jawa Timur", -7.2575, 112.7521),
    ("Medan", "Sumatera Utara", 3.5952, 98.6722),
    ("Denpasar", "Bali", -8.6705, 115.2126),
    ("Makassar", "Sulawesi Selatan", -5.1477, 119.4327),
    ("Padang", "Sumatera Barat", -0.9471, 100.4172),
    ("Palembang", "Sumatera Selatan", -2.9761, 104.7754),
    ("Balikpapan", "Kalimantan Timur", -1.2379, 116.8529),
    ("Manado", "Sulawesi Utara", 1.4748, 124.8421),
    ("Banda Aceh", "Aceh", 5.5483, 95.3238),
]

BRAND_STEMS: Dict[str, List[str]] = {
    "Kuliner & F&B": [
        "Kopi Kenangan Senja",
        "Keripik Tempe Sanan",
        "Rendang Minang Makmur",
        "Sambal Roa Nusantara",
        "Pempek Cek Ina",
        "Cokelat Pod Bali",
        "Bakpia Pathok Lestari",
        "Teh Rempah Keraton",
    ],
    "Fashion & Wastra": [
        "Batik Canting Mas",
        "Tenun Ikat Sikka",
        "Songket Sriwijaya",
        "Ulos Batak Lestari",
        "Lurik Prasojo Klaten",
        "Kebaya Bordir Melati",
    ],
    "Kriya & Kerajinan": [
        "Anyaman Bambu Merapi",
        "Keramik Kasongan Asri",
        "Ukiran Jati Jepara",
        "Tas Kulit Garut Prima",
        "Perak Kotagede Heritage",
        "Gerabah Banyumulek",
    ],
    "Agribisnis": [
        "Kopi Arabika Gayo",
        "Madu Hutan Sumbawa",
        "Gula Aren Lebak",
        "Rempah Pala Maluku",
        "Beras Organik Cianjur",
    ],
    "Jasa & Lainnya": [
        "Kemasan Karton Mandiri",
        "Sablon Ramah Lingkungan",
        "Logistik Dingin Daerah",
        "Desain Kemasan Lokal",
    ],
}

RAW_SECTOR_VARIANTS: Dict[str, List[str]] = {
    "Kuliner & F&B": ["F&B", "Kuliner", "Olahan Pangan"],
    "Fashion & Wastra": ["Wastra", "Fashion", "Batik & Tenun"],
    "Kriya & Kerajinan": ["Kerajinan", "Kriya", "Handicraft"],
    "Agribisnis": ["Perkebunan", "Pertanian", "Hasil Bumi"],
    "Jasa & Lainnya": ["Jasa", "Layanan", "Lainnya"],
}

OWNERS_FIRST = ["Budi", "Siti", "Agus", "Dewi", "Hendra", "Rina", "Taufik", "Lestari", "Fajar", "Nadia", "Yusuf", "Fitri"]
OWNERS_LAST = ["Santoso", "Rahmawati", "Wijaya", "Kusuma", "Pratama", "Hidayat", "Siregar", "Nugroho", "Sartika", "Putri"]
STREETS = ["Jl. Slamet Riyadi", "Jl. Braga", "Jl. Sudirman", "Jl. Ahmad Yani", "Jl. Diponegoro", "Jl. Merdeka", "Jl. Kartini"]


def _sql_lit(val: Any) -> str:
    if val is None:
        return "NULL"
    if isinstance(val, (int, float)):
        return str(val)
    return "'" + str(val).replace("'", "''") + "'"


def _sha256(path: Path) -> str:
    h = hashlib.sha256()
    with path.open("rb") as f:
        for chunk in iter(lambda: f.read(65536), b""):
            h.update(chunk)
    return h.hexdigest()


def _create_fixture_sqlite(conn: sqlite3.Connection) -> None:
    conn.executescript(
        """
        PRAGMA foreign_keys = ON;
        DROP TABLE IF EXISTS umkm_enrichment_log;
        DROP TABLE IF EXISTS rejected_records;
        DROP TABLE IF EXISTS dq_metrics_snapshot;
        DROP TABLE IF EXISTS etl_audit_log;
        DROP TABLE IF EXISTS umkm_clean;

        CREATE TABLE umkm_clean (
            id_umkm TEXT PRIMARY KEY,
            nama_usaha TEXT NOT NULL,
            nama_pemilik TEXT NOT NULL,
            kategori_sektor TEXT NOT NULL,
            alamat_lengkap TEXT NOT NULL,
            kabupaten_kota TEXT NOT NULL,
            provinsi TEXT NOT NULL,
            nomor_kontak TEXT NOT NULL,
            email TEXT,
            latitude REAL NOT NULL,
            longitude REAL NOT NULL,
            status_kurasi_bi TEXT NOT NULL,
            data_quality_score REAL NOT NULL,
            updated_at TEXT NOT NULL
        );
        CREATE INDEX idx_umkm_sektor ON umkm_clean (kategori_sektor);
        CREATE INDEX idx_umkm_wilayah ON umkm_clean (provinsi, kabupaten_kota);
        CREATE INDEX idx_umkm_kontak ON umkm_clean (nomor_kontak);

        CREATE TABLE umkm_enrichment_log (
            id_log TEXT PRIMARY KEY,
            id_umkm TEXT NOT NULL REFERENCES umkm_clean(id_umkm),
            field_diperkaya TEXT NOT NULL,
            nilai_lama TEXT,
            nilai_baru TEXT NOT NULL,
            sumber_pengaya TEXT NOT NULL,
            metode_matching TEXT NOT NULL,
            confidence_score REAL NOT NULL,
            timestamp_enrichment TEXT NOT NULL
        );
        CREATE INDEX idx_enrich_umkm ON umkm_enrichment_log (id_umkm);

        CREATE TABLE etl_audit_log (
            run_id TEXT PRIMARY KEY,
            batch_id TEXT NOT NULL,
            source_name TEXT NOT NULL,
            rows_in INTEGER NOT NULL,
            rows_enriched INTEGER NOT NULL,
            rows_merged INTEGER NOT NULL,
            rows_rejected INTEGER NOT NULL,
            avg_dq_score REAL NOT NULL,
            created_at TEXT NOT NULL
        );
        CREATE INDEX idx_audit_created_at ON etl_audit_log (created_at);

        CREATE TABLE rejected_records (
            reject_id TEXT PRIMARY KEY,
            run_id TEXT NOT NULL,
            source_id TEXT NOT NULL,
            nama_usaha TEXT NOT NULL,
            raw_reason TEXT NOT NULL,
            failed_rule TEXT NOT NULL,
            created_at TEXT NOT NULL
        );
        CREATE INDEX idx_reject_run_id ON rejected_records (run_id);
        CREATE INDEX idx_reject_failed_rule ON rejected_records (failed_rule);

        CREATE TABLE dq_metrics_snapshot (
            snapshot_id TEXT PRIMARY KEY,
            batch_id TEXT NOT NULL,
            raw_completeness_pct REAL NOT NULL,
            clean_completeness_pct REAL NOT NULL,
            phone_validity_pct REAL NOT NULL,
            avg_dq_score REAL NOT NULL,
            recorded_at TEXT NOT NULL
        );
        CREATE INDEX idx_snapshot_recorded_at ON dq_metrics_snapshot (recorded_at);
        """
    )


def _export_fixture_sql(conn: sqlite3.Connection, sql_path: Path) -> None:
    lines = [
        "-- QA Fixture PostgreSQL-Compatible Dump (umkm_warehouse)",
        f"-- Generated at: {datetime.now(WIB).isoformat()}",
        "BEGIN;",
        "DROP TABLE IF EXISTS umkm_enrichment_log CASCADE;",
        "DROP TABLE IF EXISTS rejected_records CASCADE;",
        "DROP TABLE IF EXISTS dq_metrics_snapshot CASCADE;",
        "DROP TABLE IF EXISTS etl_audit_log CASCADE;",
        "DROP TABLE IF EXISTS umkm_clean CASCADE;",
        """CREATE TABLE umkm_clean (
    id_umkm VARCHAR(64) PRIMARY KEY,
    nama_usaha VARCHAR(255) NOT NULL,
    nama_pemilik VARCHAR(255) NOT NULL,
    kategori_sektor VARCHAR(100) NOT NULL,
    alamat_lengkap TEXT NOT NULL,
    kabupaten_kota VARCHAR(120) NOT NULL,
    provinsi VARCHAR(120) NOT NULL,
    nomor_kontak VARCHAR(32) NOT NULL,
    email VARCHAR(255),
    latitude DOUBLE PRECISION NOT NULL,
    longitude DOUBLE PRECISION NOT NULL,
    status_kurasi_bi VARCHAR(64) NOT NULL,
    data_quality_score NUMERIC(5,2) NOT NULL,
    updated_at TIMESTAMPTZ NOT NULL
);""",
        "CREATE INDEX idx_umkm_sektor ON umkm_clean (kategori_sektor);",
        "CREATE INDEX idx_umkm_wilayah ON umkm_clean (provinsi, kabupaten_kota);",
        "CREATE INDEX idx_umkm_kontak ON umkm_clean (nomor_kontak);",
        """CREATE TABLE umkm_enrichment_log (
    id_log VARCHAR(64) PRIMARY KEY,
    id_umkm VARCHAR(64) NOT NULL REFERENCES umkm_clean(id_umkm),
    field_diperkaya VARCHAR(100) NOT NULL,
    nilai_lama TEXT,
    nilai_baru TEXT NOT NULL,
    sumber_pengaya VARCHAR(120) NOT NULL,
    metode_matching VARCHAR(100) NOT NULL,
    confidence_score NUMERIC(4,3) NOT NULL,
    timestamp_enrichment TIMESTAMPTZ NOT NULL
);""",
        """CREATE TABLE etl_audit_log (
    run_id VARCHAR(64) PRIMARY KEY,
    batch_id VARCHAR(64) NOT NULL,
    source_name VARCHAR(150) NOT NULL,
    rows_in INTEGER NOT NULL,
    rows_enriched INTEGER NOT NULL,
    rows_merged INTEGER NOT NULL,
    rows_rejected INTEGER NOT NULL,
    avg_dq_score NUMERIC(5,2) NOT NULL,
    created_at TIMESTAMPTZ NOT NULL
);""",
        """CREATE TABLE rejected_records (
    reject_id VARCHAR(64) PRIMARY KEY,
    run_id VARCHAR(64) NOT NULL,
    source_id VARCHAR(64) NOT NULL,
    nama_usaha VARCHAR(255) NOT NULL,
    raw_reason TEXT NOT NULL,
    failed_rule VARCHAR(100) NOT NULL,
    created_at TIMESTAMPTZ NOT NULL
);""",
        """CREATE TABLE dq_metrics_snapshot (
    snapshot_id VARCHAR(64) PRIMARY KEY,
    batch_id VARCHAR(64) NOT NULL,
    raw_completeness_pct NUMERIC(5,2) NOT NULL,
    clean_completeness_pct NUMERIC(5,2) NOT NULL,
    phone_validity_pct NUMERIC(5,2) NOT NULL,
    avg_dq_score NUMERIC(5,2) NOT NULL,
    recorded_at TIMESTAMPTZ NOT NULL
);""",
    ]
    for tbl in ["umkm_clean", "etl_audit_log", "umkm_enrichment_log", "rejected_records", "dq_metrics_snapshot"]:
        cur = conn.execute(f"SELECT * FROM {tbl}")
        cols = [d[0] for d in cur.description]
        col_str = ", ".join(cols)
        for row in cur.fetchall():
            vals = ", ".join(_sql_lit(v) for v in row)
            lines.append(f"INSERT INTO {tbl} ({col_str}) VALUES ({vals});")
    lines.append("COMMIT;")
    sql_path.write_text("\n".join(lines) + "\n", encoding="utf-8")


def build_scale_test_fixture(
    fixture_dir: Path,
    total_raw: int = 1000,
    seed: int = 42,
    inject_anomalies: bool = False,
) -> Dict[str, Any]:
    """Membangun dataset fixture skala penuh (500-1.500 UMKM) & arsip ZIP simulasi uji restore."""
    rng = random.Random(seed)
    fixture_dir.mkdir(parents=True, exist_ok=True)

    db_path = fixture_dir / "qa_umkm_warehouse.db"
    conn = sqlite3.connect(str(db_path))
    _create_fixture_sqlite(conn)

    raw_docs: List[Dict[str, Any]] = []
    meta_logs: List[Dict[str, Any]] = []

    clean_rows: List[Tuple[Any, ...]] = []
    enrich_rows: List[Tuple[Any, ...]] = []
    audit_rows: List[Tuple[Any, ...]] = []
    rejected_rows: List[Tuple[Any, ...]] = []
    snapshot_rows: List[Tuple[Any, ...]] = []

    num_batches = 10
    per_batch = total_raw // num_batches
    base_time = datetime(2026, 12, 1, 10, 0, 0, tzinfo=WIB)

    seq_enrich = 0
    seq_reject = 0
    global_counter = 0

    for b_idx in range(1, num_batches + 1):
        batch_id = f"BATCH-20261201-{b_idx:02d}"
        batch_ts = base_time + timedelta(minutes=8 * b_idx)

        bi_n = int(per_batch * 0.52)
        sdi_n = per_batch - bi_n
        sources = [
            (
                "Bank Indonesia - Karya Kreatif Indonesia",
                "https://www.karyakreatifindonesia.co.id/produk-umkm-kki",
                "BI",
                bi_n,
            ),
            (
                "Portal Satu Data Indonesia",
                "https://data.go.id/dataset/dataset/database-usaha-mikro-kecil-dan-menengah",
                "SDI",
                sdi_n,
            ),
        ]

        batch_dq: List[float] = []
        raw_filled = 0
        raw_total = 0
        clean_filled = 0
        clean_total = 0

        for src_name, src_url, tag, count in sources:
            run_id = f"RUN-{batch_id}-{tag}"
            rows_enriched = 0
            rows_merged = 0
            rows_rejected = 0
            src_dq: List[float] = []
            pool_for_dup: List[Tuple[str, str, str, str]] = []

            for i in range(1, count + 1):
                global_counter += 1
                source_id = f"{tag}-UMKM-2026-{global_counter:04d}"
                extract_dt = batch_ts + timedelta(milliseconds=i * 150)
                # Simulasi latensi end-to-end realistis 0.6 - 1.9 detik (target <= 5 detik)
                load_dt = extract_dt + timedelta(milliseconds=rng.randint(620, 1850))

                sector = rng.choices(STANDARD_SECTORS, weights=[0.38, 0.27, 0.19, 0.11, 0.05], k=1)[0]
                stem = rng.choice(BRAND_STEMS[sector])
                nama_usaha = f"{stem} #{global_counter}"
                owner = f"{rng.choice(OWNERS_FIRST)} {rng.choice(OWNERS_LAST)}"
                kota, provinsi, base_lat, base_lon = rng.choice(PROVINCE_CITIES)
                lat = round(base_lat + rng.uniform(-0.07, 0.07), 6)
                lon = round(base_lon + rng.uniform(-0.07, 0.07), 6)
                alamat = f"{rng.choice(STREETS)} No. {rng.randint(1, 240)}, {kota}"

                digits = f"8{rng.randint(11, 59)}{rng.randint(10000000, 99999999)}"
                raw_phone = rng.choice([f"0{digits[:3]}-{digits[3:7]}-{digits[7:]}", f"+62{digits}", digits, f"0{digits}"])
                e164_phone = f"+62{digits}"
                email = f"umkm{global_counter}@nusantara.id"

                roll = rng.random()
                if roll < 0.04 and pool_for_dup:
                    # Duplikat berprefiks CV/PT/UD -> digabung ke golden record (format cocok sandbox_provider.py!)
                    target_id, target_name, target_kota, target_prov = rng.choice(pool_for_dup)
                    dup_name = f"{rng.choice(['CV ', 'PT ', 'UD '])}{target_name}"
                    raw_docs.append(
                        {
                            "_id": f"RAW_{tag}_{source_id}",
                            "source_id": source_id,
                            "source_name": src_name,
                            "source_url": src_url,
                            "batch_id": batch_id,
                            "extracted_at": extract_dt.isoformat(),
                            "raw_payload": {
                                "nama_usaha": dup_name,
                                "pemilik": owner,
                                "sektor": rng.choice(RAW_SECTOR_VARIANTS[sector]),
                                "kota": target_kota,
                                "provinsi": target_prov,
                                "alamat": alamat,
                                "kontak": raw_phone,
                                "email": "",
                            },
                        }
                    )
                    seq_enrich += 1
                    enrich_rows.append(
                        (
                            f"LOG-{seq_enrich:05d}",
                            target_id,
                            "entity_deduplication",
                            f"{dup_name} ({source_id})",
                            f"Digabung ke golden record {target_id}",
                            "Deduplication Engine",
                            "Prefix Strip + Fuzzy (>= 0.82)",
                            round(rng.uniform(0.88, 0.99), 3),
                            load_dt.isoformat(),
                        )
                    )
                    rows_merged += 1
                    raw_total += 6
                    raw_filled += 5
                    continue

                if roll < 0.09:
                    # Ditolak karena kontak kosong & tidak ada kecocokan sekunder
                    raw_docs.append(
                        {
                            "_id": f"RAW_{tag}_{source_id}",
                            "source_id": source_id,
                            "source_name": src_name,
                            "source_url": src_url,
                            "batch_id": batch_id,
                            "extracted_at": extract_dt.isoformat(),
                            "raw_payload": {
                                "nama_usaha": nama_usaha,
                                "pemilik": owner,
                                "sektor": rng.choice(RAW_SECTOR_VARIANTS[sector]),
                                "kota": kota,
                                "provinsi": provinsi,
                                "alamat": "",
                                "kontak": "",
                                "email": "",
                            },
                        }
                    )
                    seq_reject += 1
                    rejected_rows.append(
                        (
                            f"REJ-{seq_reject:05d}",
                            run_id,
                            source_id,
                            nama_usaha,
                            "Nomor kontak kosong & tidak ditemukan kecocokan di sumber sekunder",
                            "MANDATORY_CONTACT_E164",
                            load_dt.isoformat(),
                        )
                    )
                    rows_rejected += 1
                    raw_total += 6
                    raw_filled += 3
                    continue

                needs_enrich = rng.random() < 0.36
                raw_alamat = "" if needs_enrich else alamat
                raw_kontak = "" if (needs_enrich and rng.random() < 0.55) else raw_phone
                raw_email = "" if rng.random() < 0.45 else email

                raw_docs.append(
                    {
                        "_id": f"RAW_{tag}_{source_id}",
                        "source_id": source_id,
                        "source_name": src_name,
                        "source_url": src_url,
                        "batch_id": batch_id,
                        "extracted_at": extract_dt.isoformat(),
                        "raw_payload": {
                            "nama_usaha": nama_usaha,
                            "pemilik": owner,
                            "sektor": rng.choice(RAW_SECTOR_VARIANTS[sector]),
                            "kota": kota,
                            "provinsi": provinsi,
                            "alamat": raw_alamat,
                            "kontak": raw_kontak,
                            "email": raw_email,
                        },
                    }
                )
                raw_total += 6
                raw_filled += sum(1 for x in [nama_usaha, owner, kota, raw_alamat, raw_kontak, raw_email] if x)

                final_email = email if rng.random() < 0.94 else None
                dq_score = round(rng.uniform(93.5, 99.2) if final_email else rng.uniform(89.0, 92.5), 2)
                kurasi = rng.choice(["Kurasi Nasional KKI", "Kurasi Unggulan KKI"]) if tag == "BI" else "Terdaftar Satu Data"

                clean_rows.append(
                    (
                        source_id,
                        nama_usaha,
                        owner,
                        sector,
                        alamat,
                        kota,
                        provinsi,
                        e164_phone,
                        final_email,
                        lat,
                        lon,
                        kurasi,
                        dq_score,
                        load_dt.isoformat(),
                    )
                )
                pool_for_dup.append((source_id, nama_usaha, kota, provinsi))
                batch_dq.append(dq_score)
                src_dq.append(dq_score)
                clean_total += 10
                clean_filled += 10 if final_email else 9

                if needs_enrich:
                    rows_enriched += 1
                    seq_enrich += 1
                    enrich_rows.append(
                        (
                            f"LOG-{seq_enrich:05d}",
                            source_id,
                            "alamat_lengkap & nomor_kontak" if not raw_kontak else "alamat_lengkap",
                            raw_alamat or "(kosong)",
                            f"{alamat} | {e164_phone}",
                            "Portal Satu Data Indonesia",
                            "Fuzzy Entity Match (rapidfuzz)",
                            round(rng.uniform(0.75, 0.98), 3),
                            load_dt.isoformat(),
                        )
                    )
                    seq_enrich += 1
                    enrich_rows.append(
                        (
                            f"LOG-{seq_enrich:05d}",
                            source_id,
                            "latitude & longitude",
                            "null, null",
                            f"{lat}, {lon}",
                            "OpenStreetMap Nominatim API",
                            "Geocoding Alamat & Kota",
                            0.95,
                            load_dt.isoformat(),
                        )
                    )

            # Selaras dengan SourceMetadataLog (backend/app/schemas/umkm.py)
            meta_logs.append(
                {
                    "_id": f"META_{batch_id}_{tag}",
                    "batch_id": batch_id,
                    "source_name": src_name,
                    "source_url": src_url,
                    "fetched_count": count,
                    "status": "SUCCESS",
                    "duration_ms": round(rng.uniform(110.0, 240.0), 1),
                    "logged_at": batch_ts.isoformat(),
                }
            )
            audit_rows.append(
                (
                    run_id,
                    batch_id,
                    src_name,
                    count,
                    rows_enriched,
                    rows_merged,
                    rows_rejected,
                    round(sum(src_dq) / max(len(src_dq), 1), 2),
                    batch_ts.isoformat(),
                )
            )

        snapshot_rows.append(
            (
                f"SNAP-{b_idx:03d}",
                batch_id,
                round((raw_filled / max(raw_total, 1)) * 100.0, 2),
                round((clean_filled / max(clean_total, 1)) * 100.0, 2),
                100.0,
                round(sum(batch_dq) / max(len(batch_dq), 1), 2),
                (batch_ts + timedelta(seconds=30)).isoformat(),
            )
        )

    if inject_anomalies:
        # 1. Orphan record di MongoDB
        raw_docs.append(
            {
                "_id": "RAW_BI_BI-ORPHAN-9999",
                "source_id": "BI-ORPHAN-9999",
                "source_name": "Bank Indonesia - Karya Kreatif Indonesia",
                "source_url": "https://www.karyakreatifindonesia.co.id/produk-umkm-kki",
                "batch_id": "BATCH-20261201-10",
                "extracted_at": base_time.isoformat(),
                "raw_payload": {"nama_usaha": "Kerupuk Orphan QA", "kota": "Sidoarjo"},
            }
        )
        # 2. Record anomali di PostgreSQL (tanpa provenance MongoDB, telepon non-E.164, GPS Tokyo, sektor tak baku)
        clean_rows.append(
            (
                "BI-ANOMALI-0001",
                "Usaha Anomali QA",
                "QA Tester",
                "Sektor Tidak Baku",
                "Jl. Pengujian No. 1",
                "Surakarta",
                "Jawa Tengah",
                "0812-3456-7890",
                "qa@test.id",
                35.6762,
                139.6503,
                "Kurasi Nasional KKI",
                62.0,
                base_time.isoformat(),
            )
        )

    conn.executemany("INSERT INTO umkm_clean VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)", clean_rows)
    conn.executemany("INSERT INTO etl_audit_log VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?)", audit_rows)
    conn.executemany("INSERT INTO umkm_enrichment_log VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?)", enrich_rows)
    conn.executemany("INSERT INTO rejected_records VALUES (?, ?, ?, ?, ?, ?, ?)", rejected_rows)
    conn.executemany("INSERT INTO dq_metrics_snapshot VALUES (?, ?, ?, ?, ?, ?, ?)", snapshot_rows)
    conn.commit()

    raw_json_path = fixture_dir / "raw_umkm_documents.json"
    meta_json_path = fixture_dir / "source_metadata_logs.json"
    sql_dump_path = fixture_dir / "umkm_warehouse_pg_dump.sql"
    raw_json_path.write_text("\n".join(json.dumps(d, ensure_ascii=False) for d in raw_docs) + "\n", encoding="utf-8")
    meta_json_path.write_text("\n".join(json.dumps(m, ensure_ascii=False) for m in meta_logs) + "\n", encoding="utf-8")
    _export_fixture_sql(conn, sql_dump_path)
    conn.close()

    # Bangun arsip ZIP fixture khusus untuk menguji modul verify_restore_zip.py
    zip_path = fixture_dir / "qa_test_backup.zip"
    files_meta = [
        {"path": "postgres/umkm_warehouse_pg_dump.sql", "sha256": _sha256(sql_dump_path)},
        {"path": "mongodb/raw_umkm_documents.json", "sha256": _sha256(raw_json_path)},
        {"path": "mongodb/source_metadata_logs.json", "sha256": _sha256(meta_json_path)},
    ]
    manifest = {
        "backup_id": "QA-FIXTURE-BACKUP",
        "created_at": datetime.now(WIB).isoformat(),
        "expected_counts": {
            "postgres": {
                "umkm_clean": len(clean_rows),
                "umkm_enrichment_log": len(enrich_rows),
                "etl_audit_log": len(audit_rows),
                "rejected_records": len(rejected_rows),
                "dq_metrics_snapshot": len(snapshot_rows),
            },
            "mongodb": {
                "raw_umkm_documents": len(raw_docs),
                "source_metadata_logs": len(meta_logs),
            },
        },
        "files": files_meta,
    }
    with zipfile.ZipFile(zip_path, "w", compression=zipfile.ZIP_DEFLATED) as zf:
        zf.writestr("manifest.json", json.dumps(manifest, indent=2, ensure_ascii=False))
        zf.write(sql_dump_path, arcname="postgres/umkm_warehouse_pg_dump.sql")
        zf.write(raw_json_path, arcname="mongodb/raw_umkm_documents.json")
        zf.write(meta_json_path, arcname="mongodb/source_metadata_logs.json")

    return {
        "fixture_dir": str(fixture_dir),
        "test_backup_zip": str(zip_path),
        "raw_umkm_documents": len(raw_docs),
        "umkm_clean": len(clean_rows),
        "umkm_enrichment_log": len(enrich_rows),
        "rejected_records": len(rejected_rows),
    }
