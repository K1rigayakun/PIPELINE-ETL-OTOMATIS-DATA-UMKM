# Laporan Verifikasi Restore Arsip Backup ZIP (`pg_dump` + `mongoexport`)

- **Waktu Verifikasi**: `2026-12-01T23:20:47.223186+07:00`
- **Arsip ZIP**: `backups\live_full_backup.zip`
- **Mode Uji Restore**: `docker`
- **Integritas ZIP**: `OK` | **SHA-256**: `N/A (tanpa manifest.json)`
- **Persentase Pemulihan Data & Skema**: **100.0%**
- **Status Verifikasi**: **LULUS 100% (PASS)**

## 1. Pemulihan Tabel PostgreSQL (`pg_dump`)

| Nama Tabel | Expected Rows | Restored Rows | Status |
| --- | ---: | ---: | --- |
| `dq_metrics_snapshot` | 4 | 4 | **MATCH** |
| `etl_audit_log` | 4 | 4 | **MATCH** |
| `rejected_records` | 142 | 142 | **MATCH** |
| `umkm_clean` | 1150 | 1150 | **MATCH** |
| `umkm_enrichment_log` | 2320 | 2320 | **MATCH** |

## 2. Pemulihan Koleksi MongoDB (`mongoexport`)

| Nama Koleksi | Expected Docs | Restored Docs | Status |
| --- | ---: | ---: | --- |
| `raw_umkm_documents` | 1298 | 1298 | **MATCH** |
| `source_metadata_logs` | 5 | 5 | **MATCH** |
