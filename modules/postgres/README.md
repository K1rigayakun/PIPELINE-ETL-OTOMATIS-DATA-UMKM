# Modul PostgreSQL (Data Modeling & Warehouse)

**Penanggung Jawab:** Reza Pahlepi (241712010) — Data Modeling dan PostgreSQL Lead

## Ruang Lingkup Tugas
1. Merancang DDL skema relasional 3NF (`01_init_schema.sql`) pada database `umkm_warehouse` untuk lima tabel utama:
   - `umkm_clean`
   - `umkm_enrichment_log`
   - `etl_audit_log`
   - `rejected_records`
   - `dq_metrics_snapshot`
2. Mendefinisikan Primary Key, Foreign Key, serta B-Tree index (`kategori_sektor`, `(provinsi, kabupaten_kota)`, `nomor_kontak`, `created_at`, `failed_rule`, `recorded_at`).
3. Menyediakan fungsi/prosedur **UPSERT idempoten** (`INSERT ... ON CONFLICT (id_umkm) DO UPDATE`).
4. Menyediakan query agregasi optimal untuk kebutuhan analitik dasbor.
5. Menyediakan skrip backup `pg_dump` dan verifikasi restore.

## Integrasi dengan Arsitektur Michael
- File `.sql` yang ditempatkan di folder ini otomatis di-mount ke `/docker-entrypoint-initdb.d` pada service `postgres` di `docker-compose.yml`.
- Implementasi Python dapat mengimplementasikan antarmuka `PostgresWarehousePort` pada `backend/app/core/contracts.py`.
