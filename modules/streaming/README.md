# Modul Streaming & Data Enrichment

**Penanggung Jawab:** M. Fikri Ramadhan Sembiring (241712027) — Streaming dan Data Enrichment Engineer

## Ruang Lingkup Tugas
1. Membangun konektor sumber publik:
   - HTML Web Scraper Katalog UMKM KKI Bank Indonesia (`requests` + `BeautifulSoup4`)
   - CKAN REST API / CSV Loader Portal Satu Data Indonesia
   - OpenStreetMap Nominatim Geocoding API (`1 req/detik`)
2. Membangun Kafka Producer & Consumer (`confluent-kafka`) pada topic `umkm.raw.events`.
3. Membangun modul **Fuzzy Entity Matching** (`rapidfuzz >= 0.65`) dengan filter geografis kota/provinsi.
4. Membangun modul standarisasi nomor telepon **ITU-T E.164 (`+62`)**, normalisasi singkatan alamat, harmonisasi sektor usaha, deduplikasi entitas (CV/PT/UD), dan perhitungan **Data Quality Score (`0-100`)**.

## Integrasi dengan Arsitektur Michael
- Implementasikan `ExtractorPort` dan `TransformPort` pada `backend/app/core/contracts.py`, lalu daftarkan pada `PipelineOrchestrator` di `backend/app/orchestrator/pipeline_runner.py`.
