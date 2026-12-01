# Laporan Konsolidasi QA, Rekonsiliasi & Verifikasi Restore Capstone MSBD

- **Penanggung Jawab**: Habil Rizky Tazir (241712030) — QA, Rekonsiliasi & Dokumentasi
- **Waktu Eksekusi**: `2026-12-01T20:01:29.600963+07:00`
- **Mode Pengujian**: `fixture`
- **Skala Data Diuji**: `1000` dokumen mentah lintas `12` provinsi
- **Status Keseluruhan**: **LULUS SEMUA TARGET (ALL PASS)**

## Matriks Hasil Evaluasi vs Target Proposal (Bagian G)

| Aspek Evaluasi | Metrik Pengukuran | Target Proposal | Hasil Aktual | Status |
| --- | --- | --- | --- | :-: |
| Latensi End-to-End | Waktu event masuk hingga siap di warehouse/dasbor | <= 5 detik | Avg 1.227 dtk (P95: 1.784 dtk) | **PASS** |
| Throughput ETL | Kecepatan pemrosesan transformasi & validasi | >= 50 record/detik | 125,021.57 record/detik | **PASS** |
| Kualitas Data | Completeness & rata-rata Data Quality Score | Completeness >= 95%, DQ >= 90/100 | Completeness 99.42% (+18.02 poin), Avg DQ 95.95/100 | **PASS** |
| Konsistensi Lintas DB | Rekonsiliasi MongoDB vs PostgreSQL | 0 orphan / selisih tak tercatat | 0 orphan MongoDB, 0 orphan PG | **PASS** |
| Performa Dasbor | Waktu eksekusi query API/DB tiap panel | <= 1 detik (1.000 ms) | Maksimum 18.575 ms | **PASS** |
| Pemulihan (Backup/Restore) | Uji restore arsip ZIP (`pg_dump` + `mongoexport`) | 100% data & skema pulih utuh | 100.0% pulih utuh (SHA-256 OK) | **PASS** |

---

# Laporan Pengujian Kualitas Data (Data Quality QA)

- **Waktu Eksekusi**: `2026-12-01T20:01:17.075572+07:00`
- **Mode Pengujian**: `fixture`
- **Status Keseluruhan**: **LULUS (PASS)** (8/8 pengecekan lulus)

## Ringkasan Metrik Utama

| Metrik | Nilai |
| --- | --- |
| Total Dokumen Mentah (MongoDB `raw_umkm_documents`) | 1000 |
| Total UMKM Bersih (PostgreSQL `umkm_clean`) | 915 |
| Cakupan Wilayah Provinsi | 12 provinsi |
| Total Log Pengayaan (`umkm_enrichment_log`) | 729 |
| Total Record Ditolak (`rejected_records`) | 52 |
| Completeness Data Mentah | 81.4% |
| Completeness Data Bersih | 99.42% (+18.02 poin) |
| Rata-Rata Data Quality Score | 95.95 / 100 |

## Rincian Hasil Validasi Aturan Kualitas Data

| ID | Dimensi Pengujian | Hasil Aktual | Target | Status |
| --- | --- | --- | --- | --- |
| DQ-01 | Kepatuhan Kontrak Skema PostgreSQL (5 Tabel) & Provenance MongoDB | 100% Sesuai | 5 Tabel PG + 2 Koleksi MongoDB lengkap | **PASS** |
| DQ-02 | Integritas Kunci Primer (PK) & Kunci Tamu (FK) | 0 duplikat PK, 0 FK putus | 0 duplikat PK & 0 FK putus | **PASS** |
| DQ-03 | Standarisasi Nomor Telepon ITU-T E.164 (+62) | 100.0% (915/915) | 100% sesuai standar +62... | **PASS** |
| DQ-04 | Kelengkapan Atribut & Rata-Rata Data Quality Score | Completeness 99.42% (+18.02 poin), Avg DQ 95.95/100 | Completeness >= 95.0%, Avg DQ >= 90.0/100 | **PASS** |
| DQ-05 | Validitas Koordinat GPS Wilayah Indonesia (Nominatim) | 100.0% valid (0 di luar batas) | 100% dalam lat [-11.5, 6.5] & lon [94.5, 141.5] | **PASS** |
| DQ-06 | Deteksi Duplikasi Residu (Normalisasi Prefiks CV/PT/UD + Kota) | 0 kelompok duplikat residu | 0 duplikat residu pada umkm_clean | **PASS** |
| DQ-07 | Harmonisasi Kategori Sektor Usaha | 100% Sektor Baku | Seluruh nilai termasuk dalam 5 sektor baku | **PASS** |
| DQ-08 | Ambang Batas Fuzzy Matching (>= 0.65) & Akuntansi Audit Log | 0 skor < 0.65, selisih rejected_records=0 | 0 skor < 0.65 & selisih audit = 0 | **PASS** |

---

# Laporan Rekonsiliasi Lintas Database (MongoDB 7 <-> PostgreSQL 16)

- **ID Rekonsiliasi**: `RECON-20261201200117`
- **Waktu Eksekusi**: `2026-12-01T20:01:17.078565+07:00`
- **Mode**: `fixture`
- **Status Konsistensi**: **KONSISTEN (0 ORPHAN)**

## 1. Neraca Akuntansi Entitas

| Komponen | Jumlah Record | Keterangan |
| --- | ---: | --- |
| MongoDB `raw_umkm_documents` (unik `source_id`) | 1000 | Total dokumen mentah di Data Lake |
| PostgreSQL `umkm_clean` | 915 | Entitas profil bersih tervalidasi |
| PostgreSQL `umkm_enrichment_log` (Merged Duplicates) | 33 | Duplikat digabung ke golden record |
| PostgreSQL `rejected_records` | 52 | Entitas gagal validasi yang dikarantina |
| **Total Terakuntansi di PostgreSQL** | **1000** | Harus sama dengan total dokumen mentah unik |
| **Orphan di MongoDB (Hilang di PG)** | **0** | Target Proposal: 0 |
| **Orphan di PostgreSQL (Tanpa Provenance MongoDB)** | **0** | Target Proposal: 0 |

## 2. Rekonsiliasi per Micro-Batch

| Batch ID | MongoDB Raw | Metadata `fetched_count` | PG Audit `rows_in` | Selisih | Status |
| --- | ---: | ---: | ---: | ---: | --- |
| BATCH-20261201-01 | 100 | 100 | 100 | 0 | **CONSISTENT** |
| BATCH-20261201-02 | 100 | 100 | 100 | 0 | **CONSISTENT** |
| BATCH-20261201-03 | 100 | 100 | 100 | 0 | **CONSISTENT** |
| BATCH-20261201-04 | 100 | 100 | 100 | 0 | **CONSISTENT** |
| BATCH-20261201-05 | 100 | 100 | 100 | 0 | **CONSISTENT** |
| BATCH-20261201-06 | 100 | 100 | 100 | 0 | **CONSISTENT** |
| BATCH-20261201-07 | 100 | 100 | 100 | 0 | **CONSISTENT** |
| BATCH-20261201-08 | 100 | 100 | 100 | 0 | **CONSISTENT** |
| BATCH-20261201-09 | 100 | 100 | 100 | 0 | **CONSISTENT** |
| BATCH-20261201-10 | 100 | 100 | 100 | 0 | **CONSISTENT** |

---

# Laporan Evaluasi Performa Sistem (Proposal Bagian G)

- **Waktu Eksekusi**: `2026-12-01T20:01:17.268193+07:00`
- **Mode**: `fixture`
- **Status Evaluasi Performa**: **LULUS (PASS)**

## 1. Performa Query Panel Dasbor (Target <= 1.000 ms)

| Panel Dasbor | Sumber DB | Rata-Rata (ms) | Maksimum (ms) | Baris | Status |
| --- | --- | ---: | ---: | ---: | --- |
| Panel 1: KPI Ringkasan (Total UMKM, Avg DQ, Enriched, Rejected) | PostgreSQL | 0.405 | 0.819 | 1 | **PASS** |
| Panel 2: Tren Rata-Rata Data Quality Score per Batch | PostgreSQL | 0.077 | 0.176 | 10 | **PASS** |
| Panel 3: Sebaran UMKM Bersih per Sektor | PostgreSQL | 0.168 | 0.276 | 5 | **PASS** |
| Panel 4: Live Stream Log Pengayaan & Validasi Terbaru | PostgreSQL | 1.184 | 1.696 | 25 | **PASS** |
| Panel 3b: Agregasi Dokumen Mentah per Sumber | MongoDB | 14.094 | 18.575 | 2 | **PASS** |

## 3. Throughput & Latensi End-to-End

| Metrik | Hasil Aktual | Target Proposal | Status |
| --- | --- | --- | --- |
| Throughput Validasi/Transformasi ETL | 125,021.57 record/detik | >= 50 record/detik | **PASS** |
| Latensi End-to-End (Avg / P95) | 1.227 dtk / 1.784 dtk | <= 5.0 detik | **PASS** |

---

# Laporan Verifikasi Restore Arsip Backup ZIP (`pg_dump` + `mongoexport`)

- **Waktu Verifikasi**: `2026-12-01T20:01:29.600963+07:00`
- **Arsip ZIP**: `V:\Habil\MSBD Projek-Akhir\modules\qa\.qa_fixture\qa_test_backup.zip`
- **Mode Uji Restore**: `sandbox-verify`
- **Integritas ZIP**: `OK` | **SHA-256**: `OK`
- **Persentase Pemulihan Data & Skema**: **100.0%**
- **Status Verifikasi**: **LULUS 100% (PASS)**

## 1. Pemulihan Tabel PostgreSQL (`pg_dump`)

| Nama Tabel | Expected Rows | Restored Rows | Status |
| --- | ---: | ---: | --- |
| `dq_metrics_snapshot` | 10 | 10 | **MATCH** |
| `etl_audit_log` | 20 | 20 | **MATCH** |
| `rejected_records` | 52 | 52 | **MATCH** |
| `umkm_clean` | 915 | 915 | **MATCH** |
| `umkm_enrichment_log` | 729 | 729 | **MATCH** |

## 2. Pemulihan Koleksi MongoDB (`mongoexport`)

| Nama Koleksi | Expected Docs | Restored Docs | Status |
| --- | ---: | ---: | --- |
| `raw_umkm_documents` | 1000 | 1000 | **MATCH** |
| `source_metadata_logs` | 20 | 20 | **MATCH** |
