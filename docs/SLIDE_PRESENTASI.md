# Naskah & Panduan Presenter — Slide Presentasi Capstone Project MSBD

**Judul**: Monitoring & Audit Kualitas Data UMKM Real-Time Berbasis Arsitektur Basis Data Hibrida (PostgreSQL & MongoDB) dengan Pipeline ETL Otomatis  
**Repositori GitHub**: https://github.com/K1rigayakun/PIPELINE-ETL-OTOMATIS-DATA-UMKM  
**File Slide PDF Widescreen 16:9**: `docs/PRESENTASI_CAPSTONE_UMKM.pdf` (12 Slide, palet warna tim `#1B365D`, `#005A9C`, `#60C1E5`, `#A0E0EF`)

---

### Slide 1 — Sampul & Identitas Kelompok
- Judul proyek, studi kasus KKI Bank Indonesia & Portal Satu Data Indonesia, daftar 5 anggota tim, Dosen Pengampu (Reza Taqyuddin, M.Kom.), dan tautan repositori GitHub.

### Slide 2 — Latar Belakang & Permasalahan Data UMKM
- Perbandingan kontras antara data mentah publik (semi-terstruktur, field kosong, telepon acak, sektor tidak seragam, duplikasi CV/PT/UD) dan kebutuhan data bersih instansi pembina (3NF, ACID, FK, audit kualitas).

### Slide 3 — Arsitektur Poliglot & Alur Pipeline ETL (6 Tahap)
- Sumber Publik -> Extract & Provenance -> Apache Kafka KRaft + APScheduler -> Transform & DQ Audit -> Dual Load (MongoDB 7 & PostgreSQL 16) -> FastAPI WebSocket + Next.js Dashboard.
- Catatan kejujuran: real-time diwujudkan via micro-batch streaming untuk katalog publik periodik.

### Slide 4 — Desain Skema Basis Data Hibrida
- PostgreSQL 16 (`umkm_warehouse`): 5 tabel 3NF (`umkm_clean`, `umkm_enrichment_log`, `etl_audit_log`, `rejected_records`, `dq_metrics_snapshot`) + B-Tree Index & UPSERT.
- MongoDB 7 (`umkm_datalake`): `raw_umkm_documents` (provenance JSON) & `source_metadata_logs` + text index & aggregation pipeline.

### Slide 5 — Strategi Transformasi & Aturan Kualitas Data
- Fuzzy Entity Matching (`>= 0,65`), konversi telepon ITU-T E.164 (`+62`), geocoding Nominatim OSM, harmonisasi 5 sektor baku, deduplikasi prefiks `CV/PT/UD`, dan karantina `rejected_records`.

### Slide 6 — Dasbor Analitik Real-Time (FastAPI + Next.js)
- 4 panel utama terhubung ke `/api/v1/dashboard/overview`, `/trends`, `/sectors`, `/logs`, dan WebSocket `/ws/live`.

### Slide 7 — Pengujian Kualitas Data Otomatis (Modul QA — Habil)
- Uji skala penuh **1.000 entitas UMKM** lintas **12 provinsi** (`modules/qa/dq_validator.py`): **8/8 PASS** — Completeness naik **81,40% -> 99,42% (+18,02 poin)**, Avg DQ Score **95,95/100**, E.164 **100% (915/915)**.

### Slide 8 — Job Rekonsiliasi Lintas Database (`ReconciliationPort` — Habil)
- Implementasi `ReconciliationPort` (`modules/qa/reconciliation.py`): `1.000` raw MongoDB = `915` clean + `33` merged + `52` rejected -> **0 orphan MongoDB, 0 orphan PostgreSQL**, 10/10 micro-batch konsisten.

### Slide 9 — Verifikasi Restore Arsip Backup ZIP (Modul QA — Habil)
- `modules/qa/verify_restore_zip.py`: Uji integritas ZIP dan restore aktual pada container Docker bersih (`umkm-postgres` & `umkm-mongodb`) terhadap `backups\live_full_backup.zip` -> **100,0% pulih utuh** (`1.150` `umkm_clean`, `2.320` `umkm_enrichment_log`, `142` `rejected_records`, `1.298` `raw_umkm_documents` — 5/5 tabel PG & 2/2 koleksi MongoDB `MATCH`), serta `HybridReconciliationService` aktif di endpoint `GET /api/v1/qa/reconcile`.

### Slide 10 — Matriks Evaluasi Keseluruhan (Proposal Bagian G)
- Seluruh 6 aspek evaluasi mencapai **PASS**: Latensi Avg `1,227 dtk` (P95 `1,784 dtk`), Throughput `125.021 rec/dtk`, Completeness `99,42%` & DQ `95,95/100`, `0 orphan`, Query maks `18,575 ms`, Restore ZIP `100,0%`.

### Slide 11 — Keterbatasan yang Diakui & Rencana Pengembangan
- Keterbatasan: micro-batch periodik, ketergantungan nama/kota, *eventual consistency* single-node Docker.
- Pengembangan: Alert Telegram/Slack otomatis, CDC Debezium, load testing Locust.

### Slide 12 — Checklist Demo Live & Penutup
- Alur demo end-to-end (ETL + Dasbor -> `run_qa_suite` & `unittest` -> Verifikasi Restore ZIP -> Tautan GitHub) & sesi tanya jawab.
