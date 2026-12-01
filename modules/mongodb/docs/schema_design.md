# Desain Skema Dokumen MongoDB (`umkm_datalake`)

Dokumen ini mendefinisikan rancangan koleksi MongoDB 7 pada modul `modules/mongodb` sebagai **raw data lake (schema-on-read)** dengan prinsip **append-only / immutable** dan **idempotent**, selaras dengan `backend/app/core/contracts.py` (`MongoRawPort`).

---

## 1. Koleksi `raw_umkm_documents`

### A. Contoh Dokumen 1 — Sumber `sidt_kumkm` (Rezim PP 7/2021, Status PL-KUMKM Terverifikasi)

> Contoh di bawah dihasilkan langsung dari `generate_sidt_records()` dan `build_raw_document()` sehingga nilai `_id` (64-char SHA-256 penuh) dan `payload_hash` cocok persis dengan `raw_payload`-nya.

```json
{
  "_id": "1bfa527e3ae2cac39a61742b1ef4eaa799c13308ea099f1925e7fe7d7a4e481c",
  "entity_key": "sidt_kumkm:SIDT-01-1001",
  "source_id": "SIDT-01-1001",
  "source_name": "sidt_kumkm",
  "source_url": "https://satudata.kemenkopukm.go.id/umkm/sidt-simulasi",
  "source_format": "web_table_sim",
  "extracted_at": "2026-12-01T08:00:00Z",
  "ingested_at": "2026-12-01T08:01:12Z",
  "batch_id": "batch_sidt_kumkm_20261201T080110Z_01",
  "payload_hash": "8d679b5db1ac93811c7492f3fa1861ff5861b1e2362d85d65d13cd51ee967586",
  "schema_version": "1.0.0",
  "data_origin": "synthetic",
  "source_reliability": "pl_kumkm_verified",
  "ingest_status": "valid",
  "raw_payload": {
    "nama_usaha": "UD. Tenun Ulos Sibolga Jaya",
    "nama_pelaku_usaha": "Budi Santoso (Fiktif)",
    "status_pendataan": "PL-KUMKM (Terverifikasi)",
    "provinsi": "Sumatera Utara",
    "kabupaten_kota": "Kota Medan",
    "kecamatan": "Medan Baru",
    "kelurahan_desa": "Babura",
    "alamat_usaha": "Jl. Contoh Simulasi No. 10",
    "koordinat_peta": {
      "lat": 3.5678,
      "lng": 98.6543
    },
    "sektor_usaha": {
      "kode_kbli_kategori": "C",
      "deskripsi_lapangan_usaha": "Industri Pengolahan",
      "kegiatan_utama": "Produksi makanan ringan dan olahan kopi"
    },
    "skala_usaha": {
      "rezim_regulasi": "PP 7/2021",
      "basis_klasifikasi": "hasil_penjualan_tahunan",
      "klasifikasi": "Mikro",
      "rentang_skala": "< Rp 2 Miliar"
    }
  }
}
```

### B. Contoh Dokumen 2 — Sumber `kki_bi_2026` (Katalog Terkurasi, dengan Kontak & Rezim UU 20/2008)

```json
{
  "_id": "e1463dcfd9c5219d493027cf1b47b118cf35b1f27e2c5682952d9158ab49f436",
  "entity_key": "kki_bi_2026:KKI-2026-WAS-001",
  "source_id": "KKI-2026-WAS-001",
  "source_name": "kki_bi_2026",
  "source_url": "https://karyakreatifindonesia.co.id/katalog-simulasi/KKI-2026-WAS-001",
  "source_format": "catalog_pdf_sim",
  "extracted_at": "2026-12-01T08:30:00Z",
  "ingested_at": "2026-12-01T08:30:20Z",
  "batch_id": "batch_kki_bi_2026_20261201T080518Z_01",
  "payload_hash": "9fad0abd088430e1369cf5ab8837ffa9f8d2ee7a64d8c2aa5fa909b2e84c2e59",
  "schema_version": "1.0.0",
  "data_origin": "synthetic",
  "source_reliability": "kki_curated_catalog",
  "ingest_status": "valid",
  "raw_payload": {
    "nama_brand": "Tenun Ulos Sibolga Jaya",
    "nama_pemilik": "Dewi Lestari (Fiktif)",
    "kategori_kurasi": "Wastra",
    "kota_asal": "Kota Medan",
    "provinsi": "Sumatera Utara",
    "kontak_telepon": "0812-3456-7890",
    "email": "kontak.umkm01@contoh-fiktif.id",
    "produk_unggulan": [
      "Produk Wastra Unggulan 1"
    ],
    "skala_usaha": {
      "rezim_regulasi": "UU 20/2008",
      "basis_klasifikasi": "omzet_tahunan",
      "klasifikasi": "Kecil",
      "rentang_skala": "Rp 300 Juta - Rp 2,5 Miliar"
    },
    "catatan_kurasi": "Sampel katalog kurasi KKI 2026 (data sintetis)"
  }
}
```

### C. Penjelasan Field Envelope (Proposal + Tambahan)

| Field | Status | Alasan Desain |
|---|---|---|
| `_id` | Proposal (dimodifikasi deterministik) | Menggunakan hash penuh SHA-256 sepanjang 64 karakter hex dari `(source_name, source_id, payload_hash)`. Stabil, deterministik, dan tepat muat di kolom `umkm_clean.mongo_raw_id` / `VARCHAR(64)` di PostgreSQL untuk *traceability* per snapshot versi. |
| `entity_key` | Tambahan | Format `<source_name>:<source_id>`. Mengikat seluruh versi payload milik entitas yang sama tanpa menimpa dokumen lama (kasus inkonsistensi web vs `.xlsx`). |
| `source_id` | Proposal | ID asli entitas di sistem asal. |
| `source_name` | Proposal | Identitas sumber (`kki_bi_2026` atau `sidt_kumkm`). |
| `source_url` | Proposal | Asal URL/endpoint untuk audit *data provenance*. |
| `source_format` | Tambahan | Membedakan varian format (`web_table_sim`, `xlsx_export_sim`, `catalog_pdf_sim`) untuk menjelaskan sumber perbedaan antar snapshot. |
| `extracted_at` | Proposal | Timestamp ekstraksi/pembuatan snapshot di sumber. Dipakai sebagai penentu urutan versi. |
| `ingested_at` | Tambahan | Timestamp penulisan ke MongoDB raw lake. Menjadi *tie-breaker* bila dua versi punya `extracted_at` berdekatan. |
| `batch_id` | Proposal | Referensi ke dokumen log batch di `source_metadata_logs`. |
| `payload_hash` | Tambahan | SHA-256 JSON kanonik dari `raw_payload`. Fondasi **idempotency**: payload identik tidak akan disimpan ulang; payload berubah menghasilkan versi baru. |
| `schema_version` | Tambahan | Versi struktur *envelope* (`"1.0.0"`), mempermudah evolusi metadata tanpa merusak pembaca lama. |
| `data_origin` | Tambahan (wajib) | Selalu bernilai `"synthetic"` sebagai penanda eksplisit bahwa data bukan milik pelaku usaha riil (kepatuhan etika & UU PDP No. 27/2022). |
| `source_reliability` | Tambahan | Label kategori reliabilitas sumber (`pl_kumkm_verified`, `sidt_data_masuk`, `kki_curated_catalog`, `unverified_manual`). Bobot numerik (`reliability_weight`) **tidak di-hardcode di dokumen**, melainkan dipetakan terpusat di `modules/mongodb/config/reliability_mapping.json`. |
| `ingest_status` | Tambahan | Status penerimaan envelope (`"valid"` atau `"partial"` untuk payload dengan field opsional kosong). Record rusak/gagal envelope tidak masuk ke koleksi ini, melainkan ke `raw_umkm_quarantine`. |
| `raw_payload` | Proposal | Payload JSON asli apa adanya (schema-on-read), mampu menampung struktur SIDT maupun KKI sekaligus dua rezim skala usaha (`PP 7/2021` dan `UU 20/2008`). |

---

## 2. Koleksi `source_metadata_logs` & Kompatibilitas Integrasi

Koleksi ini mencatat batch pada level `(batch_id, source_name)`, menyimpan `fetched_count` (untuk rekonsiliasi QA `modules/qa/reconciliation.py`), `records_read`, `records_inserted`, `records_skipped_duplicate`, `records_quarantined`, `records_failed`, `errors`, `started_at`, `finished_at`, `logged_at`, `duration_ms`, dan `status`.

---

## 3. Hubungan Koleksi & Strategi Append-Only (Tanpa `is_latest`)

- `raw_umkm_documents` ↔ `source_metadata_logs` memakai **referencing** melalui `batch_id`, sementara `raw_payload` & `errors` memakai **embedding**.
- Raw data lake bersifat **append-only / immutable** (tidak pernah menurunkan flag `is_latest` pada dokumen lama). Versi terbaru tiap `entity_key` ditentukan saat baca lewat sort `(extracted_at DESC, ingested_at DESC, _id DESC)` atau melalui *read-only view* `vw_raw_umkm_latest`.
