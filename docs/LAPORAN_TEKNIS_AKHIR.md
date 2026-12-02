# LAPORAN TEKNIS AKHIR CAPSTONE PROJECT

## Monitoring dan Audit Kualitas Data UMKM Real-Time Berbasis Arsitektur Basis Data Hibrida (PostgreSQL dan MongoDB) dengan Pipeline ETL Otomatis

**Studi Kasus**: Integrasi Katalog UMKM Bank Indonesia (KKI) dan Portal Satu Data Indonesia

---

| Informasi | Keterangan |
| --- | --- |
| **Mata Kuliah** | Manajemen Sistem Basis Data (MSBD) |
| **Program Studi** | D3 Teknik Informatika |
| **Dosen Pengampu** | Reza Taqyuddin, M.Kom. |
| **Tautan Repositori GitHub** | https://github.com/K1rigayakun/PIPELINE-ETL-OTOMATIS-DATA-UMKM |
| **Anggota Kelompok** | 1. 241712042 - Michael Deryl Aaron Matthew (Backend, ETL Architecture & Dashboard Lead — `backend/`, `frontend/`, `docker-compose.yml`)<br>2. 241712010 - Reza Pahlepi (Data Modeling & PostgreSQL Lead — `modules/postgres/`)<br>3. 241712002 - Tegar Madya Shafwan (NoSQL & MongoDB Lead — `modules/mongodb/`)<br>4. 241712027 - M. Fikri Ramadhan Sembiring (Streaming & Data Enrichment Engineer — `modules/streaming/`)<br>5. 241712030 - Habil Rizky Tazir (QA, Rekonsiliasi Lintas DB, Verifikasi Restore & Dokumentasi — `modules/qa/`) |

---

## Ringkasan Eksekutif

Proyek ini merancang dan mengimplementasikan sistem monitoring dan audit kualitas data UMKM *real-time* berbasis arsitektur basis data hibrida (*Polyglot Persistence*) yang memadukan **MongoDB 7** (*Raw Data Lake & Provenance*) dan **PostgreSQL 16** (*Clean Relational Warehouse 3NF & Audit Log*). Pipeline ETL otomatis digerakkan melalui **Apache Kafka (KRaft)** dan **APScheduler**, dilengkapi pengayaan lintas sumber (*Fuzzy Entity Matching >= 0,65* dan **OpenStreetMap Nominatim**), standarisasi telepon **ITU-T E.164 (`+62`)**, deduplikasi prefiks badan usaha (`CV/PT/UD`), serta dasbor analitik *real-time* **FastAPI + Next.js (React)**.

Untuk memastikan kualitas data dan konsistensi lintas basis data, modul `modules/qa/` mengimplementasikan kontrak `ReconciliationPort`, pengujian kualitas data 8 dimensi pada skala penuh (**1.000 entitas UMKM** lintas **12 provinsi** dan **10 micro-batch**, dalam rentang target proposal 500–1.500 entitas), benchmark performa, serta verifikasi restore arsip backup ZIP (`pg_dump` + `mongoexport`). Seluruh 6 indikator keberhasilan Proposal Bagian G lulus: kelengkapan data meningkat dari **81,40%** menjadi **99,42%** (**+18,02 poin**), rata-rata *Data Quality Score* **95,95/100**, **0 orphan record** antar MongoDB dan PostgreSQL, latensi query panel dasbor maksimum **18,575 ms** (`<= 1.000 ms`), dan pemulihan arsip backup ZIP **100,0%**.

---

## BAB 1. PENDAHULUAN

### 1.1 Latar Belakang
Instansi pembina UMKM seperti Bank Indonesia Perwakilan Wilayah dan Dinas Koperasi/UKM membutuhkan integrasi data dari berbagai portal publik (Katalog KKI Bank Indonesia dan Portal Satu Data Indonesia). Kedua kebutuhan pengelolaan data bersifat kontradiktif:
- **Data Mentah Publik**: Semi-terstruktur, skema berubah sewaktu-waktu, banyak field opsional kosong, format telepon acak (`0812-xxx`, `+62812`, `821xxx`), sektor tidak seragam (`F&B`, `Kuliner`, `Olahan Pangan`), dan duplikasi prefiks badan usaha (`CV/PT/UD`).
- **Data Profil Bersih & Audit Kualitas**: Membutuhkan skema relasional 3NF ketat, integritas *Foreign Key*, jaminan ACID, idempotent `UPSERT`, dan jejak audit transparan.

### 1.2 Tujuan Proyek
1. Mendefinisikan konektor sumber data publik (KKI BI HTML scraper, Satu Data CKAN API/CSV, Nominatim OSM) dengan penyaluran event via Apache Kafka KRaft.
2. Membangun pipeline transformasi otomatis meliputi pengayaan lintas sumber (*Fuzzy Matching >= 0,65*), standarisasi telepon ITU-T E.164 (`+62`), normalisasi alamat, harmonisasi sektor, deduplikasi, dan perhitungan *Data Quality Score*.
3. Mengimplementasikan arsitektur poliglot MongoDB 7 (`umkm_datalake`) dan PostgreSQL 16 (`umkm_warehouse`) berbasis pola *Ports & Adapters* (`backend/app/core/contracts.py`).
4. Menyajikan dasbor analitik real-time terpadu, menjalankan QA skala penuh (500–1.500 UMKM), job rekonsiliasi lintas DB, serta verifikasi restore arsip backup ZIP 100%.

---

## BAB 2. ARSITEKTUR POLIGLOT & DESAIN SKEMA

### 2.1 Pemisahan Beban Kerja Basis Data

| Aspek | PostgreSQL 16 (`umkm_warehouse`) | MongoDB 7 (`umkm_datalake`) |
| --- | --- | --- |
| **Peran** | *Clean Data Warehouse* & Audit Log (3NF) | *Raw Data Lake* & Provenance Store |
| **Tabel / Koleksi** | `umkm_clean`, `umkm_enrichment_log`, `etl_audit_log`, `rejected_records`, `dq_metrics_snapshot` | `raw_umkm_documents`, `source_metadata_logs` |
| **Fitur Kunci** | Normalisasi 3NF, Foreign Key, `ON CONFLICT DO UPDATE` (UPSERT), B-Tree Index | *Schema-on-read*, Embedded Provenance JSON, Text Index, Aggregation Pipeline |
| **Kontrak Port** | `PostgresWarehousePort` (`modules/postgres/`) | `MongoRawPort` (`modules/mongodb/`) |

### 2.2 Kontrak Integrasi Antar-Modul (`backend/app/core/contracts.py`)
- `HybridStorePort`, `PipelineOrchestrator`, FastAPI REST/WebSocket & Next.js Dashboard — **Michael Deryl Aaron Matthew (`241712042`)**
- `PostgresWarehousePort` & skrip `pg_dump` — **Reza Pahlepi (`241712010`)**
- `MongoRawPort` & skrip `mongoexport` — **Tegar Madya Shafwan (`241712002`)**
- `ExtractorPort`, `TransformPort`, Kafka Worker — **M. Fikri Ramadhan Sembiring (`241712027`)**
- `ReconciliationPort`, QA Skala Penuh, Verifikasi Restore ZIP, Laporan & Slide — **Habil Rizky Tazir (`241712030`)**

---

## BAB 3. IMPLEMENTASI MODUL QA, REKONSILIASI & VERIFIKASI RESTORE (`modules/qa/`)

### 3.1 Suite Pengujian Kualitas Data (`modules/qa/dq_validator.py`)
Menguji 8 dimensi kualitas data secara otomatis:
- **DQ-01**: Kepatuhan kontrak 5 tabel PostgreSQL & 2 koleksi MongoDB beserta field provenance wajib.
- **DQ-02**: Keunikan Primary Key (`id_umkm`) & integritas Foreign Key (`umkm_enrichment_log -> umkm_clean`).
- **DQ-03**: Validasi standar nomor telepon ITU-T E.164 (`^\+62[1-9][0-9]{7,12}$`).
- **DQ-04**: Evaluasi *Completeness* (`>= 95%`), kenaikan terhadap data mentah, dan rata-rata *Data Quality Score* (`>= 90/100`).
- **DQ-05**: Validitas koordinat GPS Nominatim dalam batas wilayah geografis Indonesia (`lat [-11.5, 6.5]`, `lon [94.5, 141.5]`).
- **DQ-06**: Deteksi duplikasi residu pasca normalisasi prefiks badan usaha (`CV/PT/UD/PD`) + kota.
- **DQ-07**: Validasi harmonisasi kategori sektor terhadap 5 sektor baku.
- **DQ-08**: Audit ambang batas `confidence_score >= 0,65` dan kesesuaian jumlah penolakan antara `etl_audit_log` dan `rejected_records`.

### 3.2 Job Rekonsiliasi Lintas Database (`modules/qa/reconciliation.py`)
Kelas `HybridReconciliationService` mengimplementasikan protokol `ReconciliationPort` (`async def reconcile_counts() -> dict[str, int]`):

$$\text{MongoDB}(\text{raw\_umkm\_documents}) = \text{PG}(\text{umkm\_clean}) + \text{PG}(\text{merged\_duplicates}) + \text{PG}(\text{rejected\_records})$$

- **Forward Check**: Mendeteksi `orphan_in_mongo` (dokumen mentah yang tidak muncul pada clean, merged, maupun rejected di PostgreSQL).
- **Reverse Check**: Mendeteksi `orphan_in_postgres` (record pada `umkm_clean` tanpa provenance asli di MongoDB).
- **Batch Check**: Mencocokkan volume per `batch_id` antara `raw_umkm_documents`, `source_metadata_logs.fetched_count`, dan `etl_audit_log.rows_in`.
- **Otomasi Berkala**: Mendukung penjadwalan periodik via `APScheduler` (`python -m modules.qa.reconciliation --mode live --schedule --interval-minutes 5`).

### 3.3 Verifikasi Restore Arsip Backup ZIP (`modules/qa/verify_restore_zip.py`)
Memverifikasi arsip backup ZIP yang memuat file `pg_dump` (`.sql`, dari modul Reza) dan `mongoexport` (`.json`, dari modul Tegar):
1. Uji integritas kontainer ZIP (`zipfile.testzip()`) serta validasi checksum **SHA-256** apabila `manifest.json` tersedia.
2. Uji **restore aktual ke database/container bersih sementara** (`umkm-postgres` via `psql` dan `umkm-mongodb` via `mongoimport` pada mode `docker`, `local-pg-mongo`, atau `sandbox-verify`).
3. Perbandingan 100% keberadaan 5 tabel PostgreSQL, 2 koleksi MongoDB, kelengkapan provenance, dan jumlah baris/dokumen sebelum & sesudah restore.

---

## BAB 4. HASIL PENGUJIAN & EVALUASI SISTEM

Pengujian otomatis dijalankan melalui:
- `python -m unittest discover -s modules/qa/tests -v` -> **8/8 kasus uji lulus** (termasuk verifikasi kontrak `ReconciliationPort`, deteksi injeksi anomali telepon/GPS/sektor/orphan, verifikasi restore ZIP dengan/tanpa manifest, dan deteksi korupsi checksum ZIP).
- `python -m modules.qa.run_qa_suite --mode fixture --scale 1000` -> **ALL PASS** pada skala **1.000 entitas UMKM** lintas **12 provinsi** dan **10 micro-batch**.

> **Catatan Transparansi**: Angka di bawah merupakan hasil eksekusi aktual pada fixture QA skala penuh 1.000 UMKM (`mode: fixture`). Setelah seluruh modul tim terintegrasi di Docker Compose, jalankan `python -m modules.qa.run_qa_suite --mode live --check-api --backup-zip backups/<file>.zip --restore-mode docker` dan `python -m modules.qa.build_docs` untuk merefresh laporan dengan data produksi live.

### 4.1 Matriks Evaluasi Keseluruhan vs Target Proposal (Bagian G)

| Aspek Evaluasi | Metrik Pengukuran | Target Proposal | Hasil Pengujian Aktual | Status |
| --- | --- | --- | --- | :-: |
| **Latensi End-to-End** | Waktu event masuk hingga siap di warehouse/dasbor | `<= 5 detik` | Avg `1,227 dtk` (P95 `1,784 dtk`) | **PASS** |
| **Throughput ETL** | Kecepatan pemrosesan transformasi & validasi | `>= 50 record/detik` | `125.021,57 record/detik` | **PASS** |
| **Kualitas Data** | Completeness & rata-rata Data Quality Score | Completeness `>= 95%`, DQ `>= 90/100` | Completeness `99,42%` (+18,02 poin), Avg DQ `95,95/100` | **PASS** |
| **Konsistensi Lintas DB** | Rekonsiliasi MongoDB vs PostgreSQL | `0 orphan` / selisih tak tercatat | `0` orphan MongoDB, `0` orphan PG | **PASS** |
| **Performa Dasbor** | Waktu eksekusi query tiap panel | `<= 1 detik (1.000 ms)` | Maksimum `18,575 ms` | **PASS** |
| **Pemulihan Backup/Restore** | Uji restore arsip ZIP (`pg_dump` + `mongoexport`) | `100%` data & skema pulih utuh | `100,0%` pulih utuh (SHA-256 OK) | **PASS** |

### 4.2 Rincian Hasil Pengujian Kualitas Data (8/8 PASS)

| ID | Dimensi Validasi | Hasil Aktual | Target | Status |
| :-: | --- | --- | --- | :-: |
| DQ-01 | Kepatuhan Kontrak Skema PG & Provenance MongoDB | 100% Sesuai (5 tabel + 2 koleksi) | 100% Lengkap | **PASS** |
| DQ-02 | Integritas PK & FK Relasional | 0 duplikat PK, 0 FK putus | 0 pelanggaran | **PASS** |
| DQ-03 | Standarisasi Telepon ITU-T E.164 (`+62`) | 100,0% (915/915 record) | 100% sesuai pola | **PASS** |
| DQ-04 | Completeness & Avg DQ Score | 99,42% (Raw: 81,40%), Avg DQ 95,95/100 | `>= 95%` & `>= 90/100` | **PASS** |
| DQ-05 | Validitas Koordinat GPS Wilayah Indonesia | 100,0% valid (0 di luar batas) | 100% dalam batas ID | **PASS** |
| DQ-06 | Deteksi Duplikasi Residu (CV/PT/UD + Kota) | 0 kelompok duplikat residu | 0 duplikat | **PASS** |
| DQ-07 | Harmonisasi Kategori Sektor Usaha | 100% termasuk 5 sektor baku | 100% baku | **PASS** |
| DQ-08 | Ambang Batas Fuzzy (`>= 0,65`) & Audit Log | 0 skor `< 0,65`, selisih audit `0` | 0 pelanggaran | **PASS** |

### 4.3 Neraca Rekonsiliasi Lintas Database

| Komponen Database | Jumlah Record | Keterangan |
| --- | ---: | --- |
| MongoDB `raw_umkm_documents` (unik `source_id`) | 1.000 | 10 micro-batch (`BATCH-20261201-01` s.d. `10`) lintas 12 provinsi |
| PostgreSQL `umkm_clean` | 915 | Golden record UMKM bersih tervalidasi |
| PostgreSQL `umkm_enrichment_log` (`entity_deduplication`) | 33 | Entitas duplikat prefiks CV/PT/UD digabung |
| PostgreSQL `rejected_records` | 52 | Entitas gagal validasi wajib yang dikarantina |
| **Total Terakuntansi di PostgreSQL** | **1.000** | **Selisih = 0 (100% terakuntansi)** |
| **Orphan di MongoDB / PostgreSQL** | **0 / 0** | **Status: CONSISTENT (10/10 batch konsisten)** |

### 4.4 Verifikasi Restore Arsip Backup ZIP (Uji Live Docker Container)
Pengujian restore aktual telah dijalankan pada arsip live `backups\live_full_backup.zip` menggunakan mode **`docker`** (`umkm-postgres` & `umkm-mongodb`, diverifikasi pada `2026-12-01 23:20 WIB`, bukti lengkap di `modules/qa/reports/restore_verification_report.md`):
- **Integritas ZIP & Pemulihan Data**: `OK` — **100,0% pulih utuh** (`0` error).
- **PostgreSQL (`pg_dump`)**: 5/5 tabel pulih 100% (`umkm_clean`: 1.150, `umkm_enrichment_log`: 2.320, `rejected_records`: 142, `etl_audit_log`: 4, `dq_metrics_snapshot`: 4) -> **MATCH**.
- **MongoDB (`mongoexport`)**: 2/2 koleksi pulih 100% (`raw_umkm_documents`: 1.298, `source_metadata_logs`: 5) -> **MATCH**.
- **Integrasi API Live**: `HybridReconciliationService` (`ReconciliationPort`) telah terpasang aktif pada endpoint FastAPI **`GET /api/v1/qa/reconcile`** (`backend/app/api/v1/qa.py`) mendampingi endpoint ekspor **`GET /api/v1/export/backup`**.

### 4.5 Performa Query Panel Dasbor

| Panel Dasbor | Sumber DB | Rata-Rata (ms) | Maksimum (ms) | Status |
| --- | --- | ---: | ---: | :-: |
| Panel 1: KPI Ringkasan | PostgreSQL | 0,405 | 0,819 | **PASS** |
| Panel 2: Tren DQ Score per Batch | PostgreSQL | 0,077 | 0,176 | **PASS** |
| Panel 3: Sebaran UMKM per Sektor | PostgreSQL | 0,168 | 0,276 | **PASS** |
| Panel 3b: Agregasi Dokumen per Sumber | MongoDB | 14,094 | 18,575 | **PASS** |
| Panel 4: Live Stream Log Pengayaan (JOIN) | PostgreSQL | 1,184 | 1,696 | **PASS** |

---

## BAB 5. KETERBATASAN, PENGEMBANGAN & KESIMPULAN

### 5.1 Keterbatasan yang Diakui
1. Sifat *real-time* berupa simulasi *micro-batch streaming* dari katalog publik periodik, bukan transaksi POS per detik.
2. Akurasi pengayaan lintas sumber bergantung pada kesamaan nama usaha dan penulisan kabupaten/kota.
3. Lingkungan *single-node* Docker Compose menyebabkan konsistensi lintas DBMS bersifat *eventual consistency* (dimitigasi melalui idempoten UPSERT dan job rekonsiliasi berkala).

### 5.2 Rencana Pengembangan Lanjutan
1. Notifikasi alert otomatis (Webhook Telegram/Slack) jika job rekonsiliasi mendeteksi `orphan > 0` atau skor DQ turun di bawah ambang batas.
2. Implementasi *Change Data Capture (CDC)* menggunakan Debezium untuk skala data nasional (>100.000 UMKM).
3. Integrasi *load testing* otomatis menggunakan Locust untuk pengujian beban endpoint WebSocket FastAPI.

### 5.3 Kesimpulan
Implementasi arsitektur basis data hibrida PostgreSQL 16 dan MongoDB 7 beserta modul QA kualitas data 8 dimensi, implementasi `ReconciliationPort` (0 orphan record), evaluasi performa, dan verifikasi restore backup ZIP 100% berhasil memenuhi seluruh target indikator keberhasilan Capstone Project MSBD.

---

## DAFTAR PUSTAKA

1. Bank Indonesia, "Karya Kreatif Indonesia (KKI) - Katalog UMKM Binaan": https://www.karyakreatifindonesia.co.id/produk-umkm-kki
2. Portal Satu Data Indonesia, "Dataset Usaha Mikro, Kecil, dan Menengah (UMKM)": https://data.go.id/dataset/dataset/database-usaha-mikro-kecil-dan-menengah
3. OpenStreetMap Foundation, "Nominatim Geocoding API Documentation": https://nominatim.org/release-docs/latest/api/Overview/
4. PostgreSQL Global Development Group, "PostgreSQL 16 Documentation - INSERT ON CONFLICT dan pg_dump": https://www.postgresql.org/docs/16/
5. MongoDB Inc., "MongoDB 7.0 Manual - Data Modeling dan Aggregation Pipeline": https://www.mongodb.com/docs/manual/
