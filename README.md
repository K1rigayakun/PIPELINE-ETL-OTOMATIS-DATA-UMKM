# Monitoring dan Audit Kualitas Data UMKM Real-Time Berbasis Arsitektur Basis Data Hibrida

Sistem pemantauan dan audit kualitas data UMKM *real-time* yang menggabungkan **MongoDB 7** (*Raw Data Lake & Provenance*), **PostgreSQL 16** (*Clean Relational Warehouse 3NF*), **Apache Kafka KRaft + APScheduler** (*Micro-Batch Streaming & Orchestration*), **FastAPI** (*REST + WebSocket Gateway*), **Modul QA & Rekonsiliasi**, serta **Next.js / React** (*Real-Time Analytics Dashboard*).

Studi kasus integrasi data publik: **Katalog UMKM Karya Kreatif Indonesia (KKI) Bank Indonesia**, **Portal Satu Data Indonesia**, dan **OpenStreetMap Nominatim**.

---

## Status Integrasi Modul Tim (Seluruh Modul Terintegrasi Penuh)

| Peran & Anggota | NIM | Direktori | Status |
|---|---|---|---|
| **Backend, ETL Architecture & Dashboard Lead** - Michael Deryl Aaron Matthew | `241712042` | `backend/`, `frontend/`, `docker-compose.yml`, `docs/` | **Terintegrasi & Teruji** |
| **Data Modeling & PostgreSQL Lead** - Reza Pahlepi | `241712010` | `modules/postgres/` | **Terintegrasi & Teruji** |
| **NoSQL & MongoDB Lead** - Tegar Madya Shafwan | `241712002` | `modules/mongodb/` | **Terintegrasi & Teruji** |
| **Streaming & Data Enrichment Engineer** - M. Fikri Ramadhan Sembiring | `241712027` | `modules/streaming/` | **Terintegrasi & Teruji** |
| **QA, Rekonsiliasi & Dokumentasi** - Habil Rizky Tazir | `241712030` | `modules/qa/`, `docs/` | **Terintegrasi & Teruji** |

---

## Fitur Utama Sistem Terintegrasi

1. **Ekstraksi Multi-Sumber & Streaming Kafka (`modules/streaming/` + `backend/app/orchestrator/`)**:
   - HTML scraper KKI Bank Indonesia (`requests` + `BeautifulSoup4`), konektor Portal Satu Data Indonesia (`CKAN REST API`), dan geocoding **OpenStreetMap Nominatim** (`1 req/detik` + validasi koordinat Indonesia).
   - Penyaluran event *micro-batch* melalui **Apache Kafka (KRaft)** pada topic `umkm.raw.events` dengan *manual offset commit* (serta fallback *in-memory async bus* bila dijalankan lokal tanpa Docker) dan penjadwalan berkala **APScheduler**.
2. **Pembersihan, Fuzzy Enrichment & Deduplikasi (`modules/streaming/transform/`)**:
   - Pengayaan lintas sumber dengan **RapidFuzz** (`token_sort_ratio >= 0.65`) dan filter kota/kabupaten.
   - Standarisasi nomor telepon **ITU-T E.164 (`+62`)**, normalisasi singkatan alamat, harmonisasi 5 sektor baku, deduplikasi prefiks (`CV`/`PT`/`UD`/`PD`), dan perhitungan *Data Quality Score* (`0-100`).
3. **Penyimpanan Basis Data Hibrida Poliglot (`modules/postgres/` + `modules/mongodb/`)**:
   - **MongoDB 7 (`umkm_datalake`)**: Koleksi `raw_umkm_documents`, `source_metadata_logs`, `raw_umkm_quarantine`, validator JSON Schema, 7 pipeline agregasi, serta ekspor/backup `mongoexport` & `mongodump`.
   - **PostgreSQL 16 (`umkm_warehouse`)**: 5 tabel 3NF (`umkm_clean`, `umkm_enrichment_log`, `etl_audit_log`, `rejected_records`, `dq_metrics_snapshot`), 6 SQL views dasbor, fungsi UPSERT atomik `fn_upsert_umkm_batch_jsonb`, dan backup `pg_dump`.
4. **QA, Rekonsiliasi Lintas DB & Ekspor Backup ZIP (`modules/qa/` + `backend/app/api/v1/qa.py`)**:
   - Endpoint `GET /api/v1/qa/reconcile` untuk audit konsistensi dua arah (`0 orphan record`, `0 batch mismatch`).
   - Endpoint `GET /api/v1/export/backup` untuk mengunduh arsip backup ZIP (`sql` + `json` + `manifest.json` SHA-256) yang lolos verifikasi restore 100% (`modules/qa/verify_restore_zip.py`).
5. **Dasbor Real-Time Next.js + FastAPI WebSocket (`frontend/`)**:
   - Empat tampilan interaktif: **Overview**, **Direktori UMKM & Provenance**, **Orkestrator ETL & Rekonsiliasi**, dan **Arsitektur Hibrida**.

---

## Cara Menjalankan Sistem Lengkap

### Opsi A - Full Stack via Docker Compose (Direkomendasikan)
```bash
cp .env.example .env
docker compose up -d --build
```
- Frontend Dashboard: `http://localhost:3000`
- FastAPI Swagger Docs: `http://localhost:8000/docs`
- PostgreSQL 16 (host port): `localhost:5433` (internal container `postgres:5432`)
- MongoDB 7: `localhost:27017`
- Apache Kafka KRaft: `localhost:29092` (internal container `kafka:9092`)

### Opsi B - Menjalankan Backend & Frontend Secara Lokal (Terhubung ke DB Docker atau Mode Auto)
```bash
# 1. Jalankan database container
docker compose up -d postgres mongodb kafka

# 2. Jalankan Backend FastAPI
cd backend
.\.venv\Scripts\uvicorn.exe app.main:app --reload --port 8000

# 3. Jalankan Frontend Next.js
cd frontend
npm run dev
```

### Opsi C - Terhubung ke Cloud (Supabase PostgreSQL + MongoDB Atlas)
```bash
cp .env.cloud.example .env
# Isi SUPABASE_DB_URL dan MONGO_URI di .env, lalu inisialisasi & uji koneksi:
./backend/.venv/Scripts/python.exe scripts/connect_cloud.py --init --seed-size 1280
docker compose -f docker-compose.cloud.yml up -d --build
```
Lihat panduan lengkap di [docs/cloud-setup.md](docs/cloud-setup.md).

---

## Pengujian Terintegrasi

```bash
# 1. Backend FastAPI + WebSocket + Reconciliation + ZIP Restore Roundtrip
cd backend
.\.venv\Scripts\pytest.exe -v

# 2. Modul Streaming & Enrichment
python -m unittest discover -s modules/streaming/tests -v

# 3. Modul MongoDB
python -m unittest discover -s modules/mongodb/tests -v

# 4. Modul PostgreSQL (termasuk live integration bila container menyala)
$env:TEST_POSTGRES_DSN="postgresql://umkm_admin:umkm_secret_password@localhost:5433/umkm_warehouse"
python -m unittest discover -s modules/postgres/tests -v

# 5. Modul QA, Rekonsiliasi & Verifikasi Restore ZIP
python -m unittest discover -s modules/qa/tests -v

# 6. Build Frontend Next.js
cd frontend
npm run build
```

---

## Dokumentasi Capstone
- [Desain Arsitektur Hibrida](docs/architecture.md)
- [Kontrak REST API & WebSocket](docs/api-contracts.md)
- [Laporan Teknis Akhir](docs/LAPORAN_TEKNIS_AKHIR.md)
- [Slide Presentasi Capstone](docs/PRESENTASI_CAPSTONE_UMKM.pdf)
- [Proposal Capstone Project](docs/Proposal_Project_MSBD_UMKM.docx)
