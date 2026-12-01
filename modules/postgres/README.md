# Modul PostgreSQL (Data Modeling & Clean Relational Warehouse 3NF)

**Penanggung Jawab:** Reza Pahlepi (`241712010`) — *Data Modeling dan PostgreSQL Lead*

Modul ini mengimplementasikan seluruh komponen **Clean Relational Warehouse (`umkm_warehouse`)** berbasis **PostgreSQL 16** secara terisolasi di dalam direktori `modules/postgres/` tanpa mengubah kode modul anggota tim lain (`backend/`, `frontend/`, `modules/mongodb/`, `modules/streaming/`, `modules/qa/`).

---

## 1. Struktur Direktori `modules/postgres/`

```text
modules/postgres/
├── 01_init_schema.sql          # DDL 5 tabel 3NF, PK/FK, CHECK constraints & 14 B-Tree index
├── 02_upsert_functions.sql     # 6 stored function UPSERT idempoten (ON CONFLICT DO UPDATE/NOTHING)
├── 03_dashboard_views.sql      # 6 SQL Views analitik optimal untuk 4 panel dasbor & rekonsiliasi
├── __init__.py                 # Ekspor PostgresWarehouseService & PostgresSettings
├── config.py                   # Konfigurasi koneksi (.env / docker-compose.yml) & kontrak objek DB
├── warehouse_port.py           # Implementasi resmi PostgresWarehousePort (backend/app/core/contracts.py)
├── queries/
│   └── analytics_queries.sql   # Kumpulan query agregasi dasbor & contoh EXPLAIN ANALYZE indeks
├── scripts/
│   ├── backup_restore.py       # CLI backup pg_dump (--inserts, SHA-256 manifest, ZIP) & uji restore 100%
│   ├── backup_pg.ps1           # Skrip wrapper PowerShell (Windows) untuk backup & verifikasi restore
│   └── backup_pg.sh            # Skrip wrapper Bash (Linux/macOS) untuk backup & verifikasi restore
├── tests/
│   ├── __init__.py
│   └── test_postgres_module.py # Unit tests statis & live integration tests PostgreSQL 16
└── README.md
```

> **Catatan Integrasi Docker:** Di `docker-compose.yml`, direktori `./modules/postgres` di-mount ke `/docker-entrypoint-initdb.d:ro`. Hanya file `01_*.sql` s.d. `03_*.sql` yang berada di root folder agar dieksekusi otomatis secara berurutan saat container PostgreSQL 16 pertama kali diinisialisasi, sedangkan skrip `.sh`/`.ps1` backup ditempatkan aman di subfolder `scripts/`.

---

## 2. Desain Skema Relasional 3NF (ERD)

```mermaid
erDiagram
    umkm_clean ||--o{ umkm_enrichment_log : "has enrichment audit"
    etl_audit_log ||--o{ rejected_records : "records failed rows"

    umkm_clean {
        varchar id_umkm PK
        varchar nama_usaha
        varchar nama_pemilik
        varchar kategori_sektor
        text alamat_lengkap
        varchar kabupaten_kota
        varchar provinsi
        varchar nomor_kontak "E.164 +62"
        varchar email
        double latitude
        double longitude
        varchar status_kurasi_bi
        numeric data_quality_score "0.00 - 100.00"
        timestamptz updated_at
    }

    umkm_enrichment_log {
        varchar id_log PK
        varchar id_umkm FK
        varchar field_diperkaya
        text nilai_lama
        text nilai_baru
        varchar sumber_pengaya
        varchar metode_matching
        numeric confidence_score "0.000 - 1.000"
        timestamptz timestamp_enrichment
    }

    etl_audit_log {
        varchar run_id PK
        varchar batch_id
        varchar source_name
        integer rows_in
        integer rows_enriched
        integer rows_merged
        integer rows_rejected
        numeric avg_dq_score
        timestamptz created_at
    }

    rejected_records {
        varchar reject_id PK
        varchar run_id FK
        varchar source_id
        varchar nama_usaha
        text raw_reason
        varchar failed_rule
        timestamptz created_at
    }

    dq_metrics_snapshot {
        varchar snapshot_id PK
        varchar batch_id
        numeric raw_completeness_pct
        numeric clean_completeness_pct
        numeric phone_validity_pct
        numeric avg_dq_score
        timestamptz recorded_at
    }
```

### Ringkasan Constraint & 14 B-Tree Index (`01_init_schema.sql`)
- **Integritas Referensial (FK):**
  - `umkm_enrichment_log.id_umkm` → `umkm_clean(id_umkm)` (`ON UPDATE CASCADE ON DELETE CASCADE`)
  - `rejected_records.run_id` → `etl_audit_log(run_id)` (`ON UPDATE CASCADE ON DELETE CASCADE`)
- **Validasi Domain (`CHECK`):**
  - Format nomor telepon standar **ITU-T E.164 Indonesia** (`^\+62[0-9]{7,15}$`)
  - Skor kualitas data `0.00` – `100.00`, `confidence_score` `0.000` – `1.000`, rentang koordinat GPS (`latitude` -90..90, `longitude` -180..180), serta metrik jumlah baris non-negatif.
- **B-Tree Index (14 Indeks):**
  - `umkm_clean`: `kategori_sektor`, `(provinsi, kabupaten_kota)`, `nomor_kontak`, `data_quality_score`, `updated_at DESC`
  - `umkm_enrichment_log`: `id_umkm`, `timestamp_enrichment DESC`
  - `etl_audit_log`: `created_at DESC`, `batch_id`
  - `rejected_records`: `run_id`, `failed_rule`, `created_at DESC`
  - `dq_metrics_snapshot`: `recorded_at DESC`, `batch_id`

---

## 3. Fungsi UPSERT Idempoten & Views Analitik Dasbor

### Stored Functions (`02_upsert_functions.sql`)
- `fn_upsert_umkm_clean(...)` — melakukan `INSERT ... ON CONFLICT (id_umkm) DO UPDATE` sekaligus mempertahankan nilai atribut hasil pengayaan (`nomor_kontak`, `email`, `latitude`, `longitude`) melalui `COALESCE` bila payload ulang bernilai `NULL`.
- `fn_upsert_etl_audit_log(...)`, `fn_insert_enrichment_log_idempotent(...)`, `fn_insert_rejected_record_idempotent(...)`, `fn_upsert_dq_metrics_snapshot(...)`.
- `fn_upsert_umkm_batch_jsonb(p_audit, p_snapshot, p_clean_records, p_enrichment_logs, p_rejected_records)` — memuat seluruh micro-batch ke 5 tabel secara atomik dalam 1 transaksi database dengan urutan aman terhadap Foreign Key.

### Analytical Views (`03_dashboard_views.sql`)
1. `vw_dashboard_kpi_overview` — Panel 1 KPI Ringkasan
2. `vw_dashboard_dq_trends` — Panel 2 Tren Data Quality Score & Completeness Gain
3. `vw_dashboard_sector_distribution` — Panel 3a Sebaran per Sektor & Persentase
4. `vw_dashboard_province_distribution` — Panel 3b Sebaran per Provinsi & Cakupan Geocoding
5. `vw_dashboard_live_stream_logs` — Panel 4 *Live Stream* gabungan `umkm_enrichment_log` & `rejected_records`
6. `vw_reconciliation_summary` — Ringkasan jumlah terrekonsiliasi untuk mendukung modul QA (`modules/qa/`)

---

## 4. Integrasi dengan Arsitektur Inti (`PostgresWarehousePort`)

Kelas `PostgresWarehouseService` pada `modules/postgres/warehouse_port.py` mengimplementasikan protokol `PostgresWarehousePort` di `backend/app/core/contracts.py`:

```python
from modules.postgres import PostgresWarehouseService

warehouse = PostgresWarehouseService()
await warehouse.upsert_clean_batch(
    audit=audit,
    snapshot=snapshot,
    clean_records=clean_records,
    enrichment_logs=enrichment_logs,
    rejected_records=rejected_records,
)
```

---

## 5. Cara Menjalankan Pengujian & Backup/Restore `pg_dump`

### A. Menjalankan Unit & Integration Tests
```bash
# Mode statis (tanpa PostgreSQL) atau otomatis live jika container/DSN aktif
python -m unittest discover -s modules/postgres/tests -v

# Mengarah ke DSN PostgreSQL 16 tertentu
# PowerShell:
$env:TEST_POSTGRES_DSN="postgresql://umkm_admin:umkm_secret_password@localhost:5432/umkm_warehouse"
python -m unittest discover -s modules/postgres/tests -v
```

### B. Backup `pg_dump` & Verifikasi Restore 100%
Menghasilkan file `.sql` (`--inserts --column-inserts --no-owner --no-privileges --encoding=UTF8`), manifest SHA-256 + jumlah baris per tabel, opsional arsip `.zip`, serta uji *restore* pada database sementara bersih:

```powershell
# Windows PowerShell (Docker container umkm-postgres)
.\modules\postgres\scripts\backup_pg.ps1 -VerifyRestore -IncludeZip
```

```bash
# Linux / macOS Bash
./modules/postgres/scripts/backup_pg.sh --verify --zip

# Atau langsung via Python CLI
python modules/postgres/scripts/backup_restore.py backup --mode docker --zip
python modules/postgres/scripts/backup_restore.py verify-restore --mode docker --sql backups/<nama_file>.sql
```

---

## 6. Hasil Verifikasi Live pada PostgreSQL 16 (`postgres:16-alpine`)

| Aspek Verifikasi | Hasil Uji | Target Proposal | Status |
|---|---|---|---|
| Auto-Init Docker (`/docker-entrypoint-initdb.d`) | `01_init_schema.sql`, `02_upsert_functions.sql`, `03_dashboard_views.sql` sukses tanpa error | 5 tabel 3NF & indeks aktif otomatis | **LULUS** |
| Kompatibilitas `PostgresAdapter` Backend | `ping_and_verify_schema()` mengembalikan `True` & kompatibel penuh dengan `upsert_batch()` | Terhubung ke mode `hybrid` | **LULUS** |
| Unit & Live Integration Tests | `11/11` tes lulus (kontrak statis, `PostgresWarehousePort`, UPSERT idempoten, `CHECK` constraints) | Bebas duplikasi & validasi ketat | **LULUS** |
| Performa Query 4 Panel Dasbor (500+ entitas) | `2,45 ms` – `9,57 ms` per panel view | `<= 1.000 ms` (`<= 1 detik`) | **LULUS** |
| Uji Backup `pg_dump` & Restore DB Bersih | `648/648` baris di 5 tabel + 6 view + 6 fungsi pulih utuh (`SHA-256 OK`) | `100%` data dan skema pulih utuh | **LULUS** |
