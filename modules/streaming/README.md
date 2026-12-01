# Modul Streaming & Data Enrichment

Penanggung Jawab Integrasi: Streaming & Data Enrichment (`modules/streaming/`)

## Komponen Terimplementasi
1. **Konektor Sumber Publik (`connectors/`)**:
   - `kki_bi_scraper.py`: HTML Web Scraper Katalog UMKM KKI Bank Indonesia (`requests` + `BeautifulSoup4`) dengan fallback katalog terkurasi.
   - `satudata_connector.py`: Konektor CKAN REST API / direktori sekunder Portal Satu Data Indonesia.
   - `nominatim_client.py`: Klien OpenStreetMap Nominatim Geocoding API (`1 req/detik` rate-limit + validasi bounding box Indonesia).
2. **Modul Transformasi & Kualitas Data (`transform/`)**:
   - `normalizer.py`: Standarisasi nomor telepon ITU-T E.164 (`+62`), normalisasi singkatan alamat, harmonisasi 5 sektor baku, dan pembersihan prefiks badan usaha (`CV`/`PT`/`UD`/`PD`).
   - `matcher.py`: Fuzzy Entity Matching (`rapidfuzz >= 0.65`) dengan filter kabupaten/kota dan deduplikasi entitas.
   - `dq_scorer.py`: Perhitungan kelengkapan dan Data Quality Score (`0-100`).
3. **Integrasi Kontrak (`streaming_port.py`)**:
   - `StreamingPipelineService` mengimplementasikan `ExtractorPort` dan `TransformPort` dari `backend/app/core/contracts.py`.
