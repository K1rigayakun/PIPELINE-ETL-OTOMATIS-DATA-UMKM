# Modul QA, Rekonsiliasi Lintas DB & Dokumentasi

**Penanggung Jawab:** Habil Rizky Tazir (241712030) — QA, Rekonsiliasi dan Dokumentasi

## Ruang Lingkup Tugas
1. Pengujian kualitas data pada skala target penuh (500 - 1.500 entitas UMKM lintas provinsi).
2. Implementasi job rekonsiliasi berkala untuk memverifikasi konsistensi jumlah dokumen valid di MongoDB (`raw_umkm_documents`) terhadap `umkm_clean` + `rejected_records` + merged count di PostgreSQL (target: `0 orphan record`).
3. Verifikasi pembuatan dan uji *restore* arsip backup ZIP (`pg_dump` + `mongoexport`) pada container bersih.
4. Penyusunan Laporan Teknis Akhir dan Slide Presentasi Capstone.

## Integrasi dengan Arsitektur Michael
- Implementasikan kontrak `ReconciliationPort` pada `backend/app/core/contracts.py` untuk mengintegrasikan hasil audit rekonsiliasi ke endpoint `/api/v1/audit/runs`.
