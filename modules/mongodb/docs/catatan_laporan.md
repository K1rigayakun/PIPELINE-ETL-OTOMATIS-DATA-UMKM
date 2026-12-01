# Catatan untuk Laporan Proyek (Layer MongoDB Raw Data Lake)

Dokumen ini merangkum argumen teknis, keputusan arsitektur, asumsi, dan risiko yang dapat langsung dimasukkan ke bab Perancangan, Implementasi, dan Evaluasi pada laporan tugas kelompok.

---

## 1. Justifikasi Penggunaan MongoDB vs PostgreSQL `JSONB`

1. **Validasi Hibrida (*Envelope Strict, Payload Schema-on-Read*):** Melalui `$jsonSchema` validator pada `raw_umkm_documents`, field *data provenance* tervalidasi di level engine, sementara `raw_payload` dibiarkan bebas (`additionalProperties: true`) untuk menampung struktur SIDT-KUMKM vs KKI serta dua rezim skala usaha (`PP 7/2021` dan `UU 20/2008`).
2. **Aggregation Pipeline & Text Index:** MongoDB dipakai langsung untuk profiling kelengkapan atribut (`pipeline_field_completeness`), distribusi wilayah (`pipeline_distribution_by_region`), distribusi rezim skala usaha (`pipeline_scale_regime_distribution`), deteksi kandidat duplikat (`pipeline_duplicate_candidates`), pencarian teks `nama_usaha`/`nama_brand`, dan view versi terbaru (`vw_raw_umkm_latest`).
3. **Workload Isolation:** Tulis berulang (*append-only snapshots*, *quarantine*, *batch logs*) terisolasi di MongoDB, sedangkan PostgreSQL 16 fokus pada tabel bersih 3NF dan constraint relasional.

---

## 2. Keputusan Desain Penting

- **Traceability ke PostgreSQL (`mongo_raw_id`):** `_id` deterministik sepanjang 64 karakter hex (SHA-256 penuh dari `source_name + source_id + payload_hash`), tepat muat di `VARCHAR(64)` Postgres, ditambah `entity_key` (`<source_name>:<source_id>`) untuk melacak seluruh riwayat versi entitas.
- **Immutability / Append-Only tanpa Flag `is_latest`:** Tidak pernah memodifikasi dokumen lama saat versi baru masuk (kasus tabel web vs `.xlsx`). Versi terbaru di-resolve lewat `(extracted_at DESC, ingested_at DESC, _id DESC)` atau view `vw_raw_umkm_latest`.
- **Metrik Agregasi Tanpa Ambiguitas:** Distribusi wilayah memisahkan `total_snapshots` vs `total_unique_entities` (`entity_key` unik). Deteksi kandidat duplikat memakai `distinct_entity_count > 1` (hanya kandidat, bukan merge otomatis) dan mengabaikan nama kosong/`null`.

---

## 3. Daftar Asumsi & Risiko

| Aspek | Kondisi Nyata | Risiko | Mitigasi |
|---|---|---|---|
| **Akses SIDT-KUMKM** | Portal tertutup untuk K/L/D/I (akun + CAPTCHA). | Tidak bisa diakses otomatis tanpa hak akses resmi. | Tidak membuat scraper/login; memakai dataset sintetis yang meniru atribut panduan SIDT. |
| **Sumber KKI BI 2026** | `bi.go.id/id/kki` hanya landing page; katalog di domain terpisah & PDF terkurasi. | Bias seleksi & status lisensi/ToS belum dicek. | Simulasi katalog terkurasi pada data sintetis. |
| **Privasi (UU PDP No. 27/2022)** | Data pelaku riil adalah data pribadi. | Risiko pelanggaran privasi. | Seluruh nama pelaku fiktif dan setiap dokumen wajib bertanda `data_origin: "synthetic"`. |
| **Inkonsistensi Multi-Format** | Web table vs ekspor `.xlsx` di panduan SIDT bisa berbeda. | Kehilangan jejak audit bila ditimpa. | Append-only via `payload_hash` + `source_format`. |
| **Bobot `reliability_weight`** | Bobot (`0.95`, `0.80`, `0.70`, `0.40`) di `config/reliability_mapping.json`. | Belum diukur secara empiris. | Ditandai eksplisit sebagai **ASUMSI** di file config terpusat. |
