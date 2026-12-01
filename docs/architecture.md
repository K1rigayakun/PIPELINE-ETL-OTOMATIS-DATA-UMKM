# Arsitektur Basis Data Hibrida & Orkestrasi Pipeline ETL UMKM

Dokumen ini menjadi acuan arsitektur terpusat untuk seluruh komponen sistem Pipeline ETL Otomatis Data UMKM.

## 1. Gambaran Umum Arsitektur Poliglot

Sistem memisahkan beban kerja penyimpanan data berdasarkan karakteristik strukturnya (Polyglot Persistence):

1. **Raw Data Lake - MongoDB 7 (`umkm_datalake`)**:
   - Menampung dokumen semi-terstruktur dari berbagai sumber publik (Katalog KKI Bank Indonesia, Portal Satu Data Indonesia, Nominatim OSM) dengan pendekatan *schema-on-read*.
   - Menyimpan metadata *provenance* (`source_id`, `source_name`, `source_url`, `batch_id`, `extracted_at`, `raw_payload`) pada koleksi `raw_umkm_documents` dan `source_metadata_logs`.
2. **Clean Relational Warehouse - PostgreSQL 16 (`umkm_warehouse`)**:
   - Menampung data profil UMKM bersih ternormalisasi (3NF), integritas tipe data ketat (standar telepon E.164 `+62`, koordinat GPS, Data Quality Score `0-100`), relasi *Foreign Key*, serta log audit ACID.
   - Lima tabel inti: `umkm_clean`, `umkm_enrichment_log`, `etl_audit_log`, `rejected_records`, `dq_metrics_snapshot`.
3. **Streaming & Orkestrasi Micro-Batch - Apache Kafka (KRaft) + APScheduler**:
   - APScheduler mengeksekusi orkestrator micro-batch secara berkala atau melalui pemicu manual/replay API.
   - Event record mentah diterbitkan ke topic Kafka `umkm.raw.events`, diproses oleh worker consumer melalui tahapan Transform & Audit, lalu dimuat secara idempoten ke MongoDB (Raw Path) dan PostgreSQL (Clean Path).
4. **Backend API & Real-Time Gateway - FastAPI**:
   - Membaca metrik dan log dari PostgreSQL maupun MongoDB melalui `HybridStoreFacade` (Ports & Adapters).
   - Menyiarkan pembaruan batch dan live log secara instan melalui WebSocket `/ws/live` serta menyediakan endpoint REST untuk polling 3 detik.
5. **Dasbor Real-Time - Next.js / React + Tailwind CSS + Recharts**:
   - Mengimplementasikan sistem visual modern analitik dengan palet warna `#1B365D`, `#005A9C`, `#60C1E5`, `#A0E0EF`.

## 2. Alur Pipeline ETL (4 Tahap Terorkestrasi)

```mermaid
flowchart LR
    S["1. Sumber Publik<br/>KKI BI, Satu Data, Nominatim"] --> E["2. Extract & Ingest<br/>Provenance Wrapper"]
    E --> K["3. Kafka Broker KRaft<br/>topic: umkm.raw.events"]
    K --> T["4. Transform & Audit<br/>Fuzzy >= 0.65, E.164, Dedup, DQ Score"]
    T -->|"5a. Raw Path"| M[("MongoDB 7<br/>raw_umkm_documents")]
    T -->|"5b. Clean Path"| P[("PostgreSQL 16<br/>umkm_clean & audit logs")]
    M --> API["FastAPI Hybrid Gateway<br/>REST + WebSocket /ws/live"]
    P --> API
    API --> UI["6. Next.js Real-Time Dashboard"]
```

## 3. Arsitektur Ports & Adapters (Batas Modul Tim)

Agar seluruh anggota kelompok dapat bekerja paralel tanpa konflik kode, arsitektur backend menggunakan pola **Ports & Adapters** yang didefinisikan pada `backend/app/core/contracts.py`:

| Modul / Port | Penanggung Jawab | Lokasi Direktori Modul | Kontrak Utama |
|---|---|---|---|
| Arsitektur, Orkestrator ETL, FastAPI, Next.js Dashboard | **Backend, ETL Architecture & Dashboard Lead** | `backend/app/`, `frontend/`, `docker-compose.yml` | `HybridStorePort`, `PipelineOrchestrator`, REST & WS API |
| Skema 3NF PostgreSQL, Indeks, UPSERT, Agregasi, `pg_dump` | **Reza Pahlepi (241712010)** | `modules/postgres/` | `PostgresWarehousePort` |
| Koleksi MongoDB, Provenance, Text Index, Aggregation, `mongoexport` | **Tegar Madya Shafwan (241712002)** | `modules/mongodb/` | `MongoRawPort` |
| Scraper KKI BI, CKAN Satu Data, Nominatim, Kafka Producer/Consumer, Fuzzy & E.164 | **M. Fikri Ramadhan Sembiring (241712027)** | `modules/streaming/` | `ExtractorPort`, `TransformPort` |
| Uji Skala Penuh, Job Rekonsiliasi Lintas DB, Restore ZIP, Laporan & Slide | **Habil Rizky Tazir (241712030)** | `modules/qa/` | `ReconciliationPort` |

## 4. Strategi Runtime & Konsistensi Lintas Basis Data

- **Idempotent Load**: Setiap penulisan ke MongoDB menggunakan `_id = RAW_{SOURCE}_{source_id}`, sedangkan ke PostgreSQL menggunakan `ON CONFLICT (id_umkm) DO UPDATE`.
- **Skala Dataset & Pengujian Proposal (`500-1.500` Entitas)**: `modules/streaming/data/` menyediakan dataset terkurasi KKI BI (`350` entitas JSON) dan Satu Data (`350` entitas CSV) lintas 15 provinsi Indonesia, serta mendukung konektor HTTP langsung apabila `LIVE_SCRAPE_ENABLED=true` dan `LIVE_GEOCODE_ENABLED=true` diaktifkan.
- **Rekonsiliasi & Arsip Backup ZIP**: `HybridReconciliationService` (`GET /api/v1/qa/reconcile`) memverifikasi paritas record MongoDB vs PostgreSQL (termasuk jejak merge duplikat), dan `GET /api/v1/export/backup` menghasilkan arsip ZIP berisi dump PostgreSQL + JSON MongoDB (`raw_umkm_documents` & `source_metadata_logs`) + `manifest.json`.
- **Port & Koneksi Host Docker**: Layanan `umkm-postgres` memetakan port host `${POSTGRES_HOST_PORT:-5433}:5432` agar tidak berbenturan dengan service PostgreSQL lokal pada port `5432`, sedangkan komunikasi antarkontainer tetap memakai `postgres:5432`.
- **Mode Runtime (`STORAGE_MODE`)**:
  - `auto`: Menggunakan PostgreSQL 16 + MongoDB 7 bila container aktif; apabila dijalankan lokal tanpa Docker, secara otomatis beralih ke `SandboxHybridStore` agar alur orkestrasi ETL, WebSocket, dan dasbor dapat diuji sepenuhnya.
  - `hybrid`: Mewajibkan koneksi aktif ke PostgreSQL 16 dan MongoDB 7.
  - `sandbox`: Mode simulasi lokal deterministik untuk pengembangan UI dan demo cepat.
