# Dokumentasi Kontrak API FastAPI & WebSocket

Base URL lokal: `http://localhost:8000`
Prefix API v1: `/api/v1`

## 1. Health & Runtime Status
- `GET /api/v1/health`
  - Mengembalikan status koneksi `postgres`, `mongodb`, `kafka`, status `scheduler`, serta `storage_mode` aktif (`hybrid` atau `sandbox`).

## 2. Dashboard Monitoring Endpoints
- `GET /api/v1/dashboard/overview`
  - KPI ringkasan: `total_clean_umkm`, `total_raw_documents`, `avg_dq_score`, `dq_delta_vs_raw`, `enriched_fields_count`, `rejected_or_merged_count`, `merged_count`, `rejected_count`, `avg_latency_ms`, `throughput_rps`.
- `GET /api/v1/dashboard/trends?limit=12`
  - Data deret batch dari `dq_metrics_snapshot`: `batch_id`, `raw_completeness_pct`, `clean_completeness_pct`, `phone_validity_pct`, `avg_dq_score`, `recorded_at`.
- `GET /api/v1/dashboard/sectors`
  - Distribusi UMKM bersih per `kategori_sektor`, distribusi per `provinsi`, serta rekap dokumen mentah MongoDB per `source_name`.
- `GET /api/v1/dashboard/logs?status=ALL&search=&limit=50`
  - Gabungan live stream log dari `umkm_enrichment_log` dan `rejected_records` (status: `ENRICHED`, `MERGED`, `REJECTED`, `CLEAN`).

## 3. Direktori UMKM & Provenance Detail
- `GET /api/v1/umkm?search=&sector=&province=&min_dq=0&limit=50&offset=0`
  - Daftar entitas bersih `umkm_clean` beserta pagination dan filter.
- `GET /api/v1/umkm/{id_umkm}`
  - Detail lengkap satu entitas UMKM bersih, riwayat `umkm_enrichment_log` (field, nilai lama, nilai baru, metode matching, confidence score), serta dokumen mentah provenance dari MongoDB `raw_umkm_documents`.

## 4. Orkestrator ETL & Audit
- `GET /api/v1/etl/status`
  - Status APScheduler (`running`, `interval_seconds`, `next_run_at`, `total_batches_executed`), mode broker Kafka, serta tahapan terakhir.
- `POST /api/v1/etl/trigger`
  - Memicu eksekusi satu micro-batch ETL secara langsung (`batch_size` 1-2000, `source_mode`). Mengembalikan ringkasan `etl_audit_log` terbaru dan menyiarkan pembaruan via WebSocket.
- `POST /api/v1/etl/scheduler/toggle`
  - Mengubah status aktif/jeda scheduler otomatis atau memperbarui `interval_seconds`.
- `GET /api/v1/audit/runs?limit=20`
  - Daftar riwayat `etl_audit_log` dan `rejected_records`.
- `GET /api/v1/qa/reconcile`
  - Menjalankan job rekonsiliasi lintas database (MongoDB `raw_umkm_documents` vs PostgreSQL `umkm_clean` + `umkm_enrichment_log` merge + `rejected_records`) serta konsistensi per micro-batch (`0 orphan record`).
- `GET /api/v1/export/backup`
  - Mengunduh arsip backup ZIP berisi dump SQL PostgreSQL, ekspor NDJSON MongoDB (`raw_umkm_documents` dan `source_metadata_logs`), dan `manifest.json` SHA-256 yang siap diuji pada `modules/qa/verify_restore_zip.py`.
- `GET /api/v1/architecture/summary`
  - Metadata skema 5 tabel PostgreSQL, 2 koleksi MongoDB, kontrak modul tim, dan kesiapan masing-masing anggota.

## 5. Real-Time WebSocket Stream
- `WS /ws/live`
  - Event dikirim setiap kali micro-batch selesai diproses atau status scheduler berubah:
    ```json
    {
      "event": "batch_completed",
      "timestamp": "2026-12-01T19:30:00+07:00",
      "audit": { "run_id": "...", "batch_id": "...", "rows_in": 8, "avg_dq_score": 94.8 },
      "overview": { ... },
      "new_logs": [ ... ]
    }
    ```
