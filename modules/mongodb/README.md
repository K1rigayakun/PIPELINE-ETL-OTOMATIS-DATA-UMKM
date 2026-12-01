# Modul MongoDB (NoSQL Raw Data Lake & Provenance)

**Penanggung Jawab:** Tegar Madya Shafwan (241712002) — NoSQL dan MongoDB Lead

## Ruang Lingkup Tugas
1. Merancang struktur koleksi NoSQL pada database `umkm_datalake`:
   - `raw_umkm_documents` (menyimpan payload mentah + metadata provenance: `source_id`, `source_name`, `source_url`, `batch_id`, `extracted_at`, `raw_payload`)
   - `source_metadata_logs`
2. Membuat text index pada `raw_payload.nama_usaha` serta index unik pada `source_id` / `batch_id`.
3. Menyusun MongoDB Aggregation Pipeline (misalnya rekap jumlah dokumen per `source_name` dan pengecekan kelengkapan atribut mentah).
4. Menyediakan skrip ekspor `mongoexport` dalam format JSON.

## Integrasi dengan Arsitektur Michael
- File inisialisasi `.js` yang ditempatkan di folder ini otomatis di-mount ke `/docker-entrypoint-initdb.d` pada service `mongodb` di `docker-compose.yml`.
- Implementasi Python dapat mengimplementasikan antarmuka `MongoRawPort` pada `backend/app/core/contracts.py`.
