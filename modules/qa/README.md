# Modul QA, Rekonsiliasi Lintas DB, Verifikasi Restore & Dokumentasi

**Penanggung Jawab:** Habil Rizky Tazir (`241712030`) - *QA, Rekonsiliasi dan Dokumentasi*

Modul ini mengimplementasikan seluruh tanggung jawab QA, Rekonsiliasi Lintas Database, Verifikasi Restore Arsip Backup ZIP, dan Dokumentasi Akhir Capstone secara terisolasi di dalam `modules/qa/` dan dokumen final di `docs/` tanpa mengubah modul anggota tim lain (`backend/`, `frontend/`, `modules/postgres/`, `modules/mongodb/`, `modules/streaming/`).

---

## 1. Struktur Modul `modules/qa/`

```text
modules/qa/
├── __init__.py                   # Ekspor HybridReconciliationService (ReconciliationPort)
├── config.py                     # Kontrak 5 tabel PG, 2 koleksi MongoDB, endpoint API & ambang Bagian G
├── adapter.py                    # Abstraksi akses baca: live (PG+Mongo), hybrid_store, & fixture uji
├── dq_validator.py               # Pengujian kualitas data otomatis (8 dimensi: DQ-01 s.d. DQ-08)
├── reconciliation.py             # Implementasi ReconciliationPort + job rekonsiliasi berkala APScheduler
├── performance_eval.py           # Benchmark query 4 panel dasbor, endpoint FastAPI, throughput & latensi
├── verify_restore_zip.py         # Verifikasi integritas & uji restore 100% arsip ZIP (pg_dump + mongoexport)
├── scale_test_harness.py         # Fixture uji skala penuh (500–1.500 entitas UMKM lintas 12 provinsi)
├── run_qa_suite.py               # Orkestrator CLI terpadu untuk menjalankan seluruh rangkaian QA
├── build_docs.py                 # Generator Laporan Teknis Akhir (.docx) & Slide Presentasi 16:9 (.pdf)
├── reports/                      # Hasil laporan evaluasi (qa_evaluation_report.md & qa_summary.json)
└── tests/
    └── test_qa_module.py         # Unit & integration tests (ReconciliationPort, DQ, Anomali, Restore ZIP)
```

---

## 2. Integrasi dengan Arsitektur Michael (`ReconciliationPort`)

Kelas `HybridReconciliationService` di `modules/qa/reconciliation.py` mengimplementasikan protokol `ReconciliationPort` pada `backend/app/core/contracts.py`:

```python
from modules.qa import HybridReconciliationService

# Dapat dipasang ke HybridStoreFacade (mode sandbox maupun hybrid PG+MongoDB)
reconciler = HybridReconciliationService(hybrid_store=container.store)
counts: dict[str, int] = await reconciler.reconcile_counts()
# Contoh output:
# {
#   "mongo_raw_total": 1000,
#   "mongo_unique_source_ids": 1000,
#   "pg_clean_total": 906,
#   "pg_merged_total": 37,
#   "pg_rejected_total": 57,
#   "accounted_total": 1000,
#   "unaccounted_delta": 0,
#   "orphan_in_mongo": 0,
#   "orphan_in_postgres": 0,
#   "batch_mismatch_count": 0
# }
```

---

## 3. Cara Menjalankan Pengujian & Verifikasi

### A. Menjalankan Unit & Integration Tests (Mandiri, Tanpa Docker)
```bash
python -m unittest discover -s modules/qa/tests -v
```

### B. Menjalankan Uji Skala Penuh (1.000 Entitas UMKM - Rentang Proposal 500–1.500)
```bash
python -m modules.qa.run_qa_suite --mode fixture --scale 1000
```

### C. Menjalankan QA, Rekonsiliasi & Verifikasi Restore pada Stack Docker Compose Tim (`live`)
Setelah `docker compose up -d` aktif dan file backup ZIP (berisi `pg_dump` `.sql` dari `modules/postgres/` dan `mongoexport` `.json` dari `modules/mongodb/`) tersedia:
```bash
# 1. Jalankan seluruh QA + Rekonsiliasi + Benchmark FastAPI + Verifikasi Restore di container bersih
python -m modules.qa.run_qa_suite \
  --mode live \
  --check-api \
  --backup-zip backups/<nama_arsip_backup>.zip \
  --restore-mode docker

# 2. Atau jalankan masing-masing skrip secara terpisah:
python -m modules.qa.dq_validator --mode live
python -m modules.qa.reconciliation --mode live
python -m modules.qa.reconciliation --mode live --schedule --interval-minutes 5
python -m modules.qa.performance_eval --mode live --check-api
python -m modules.qa.verify_restore_zip --zip backups/<nama_arsip_backup>.zip --mode docker
```

### D. Regenerasi Laporan Teknis Akhir (`.docx`) & Slide Presentasi (`.pdf`)
Membaca metrik terbaru dari `modules/qa/reports/qa_summary.json` dan memperbarui dokumen final di `docs/`:
```bash
python -m modules.qa.build_docs
```

---

## 4. Batas Peran Antar Modul (Sesuai Proposal Bagian H)
- **Tidak mengubah** `backend/`, `frontend/`, `docker-compose.yml` (Michael), `modules/postgres/` termasuk skrip `pg_dump` (Reza), `modules/mongodb/` termasuk skrip `mongoexport` (Tegar), maupun `modules/streaming/` (Fikri).
- `verify_restore_zip.py` fokus **memverifikasi integritas & uji restore 100%** arsip backup ZIP yang dihasilkan oleh skrip backup milik Reza & Tegar pada database/container bersih (`umkm-postgres` & `umkm-mongodb`).

---

## 5. Luaran Dokumentasi & Bukti Verifikasi Live Capstone
- **Endpoint FastAPI Terintegrasi**: `GET /api/v1/qa/reconcile` (`backend/app/api/v1/qa.py`)
- [Bukti Verifikasi Restore Docker Live 100%](reports/restore_verification_report.md)
- [Laporan Evaluasi QA Skala 1.000 UMKM](reports/qa_evaluation_report.md)
- [Laporan Teknis Akhir (Markdown)](../../docs/LAPORAN_TEKNIS_AKHIR.md)
- [Laporan Teknis Akhir (Microsoft Word)](../../docs/LAPORAN_TEKNIS_AKHIR.docx)
- [Naskah Slide Presentasi (Markdown)](../../docs/SLIDE_PRESENTASI.md)
- [Slide Presentasi 16:9 (PDF)](../../docs/PRESENTASI_CAPSTONE_UMKM.pdf)
