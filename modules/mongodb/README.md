# Modul MongoDB (NoSQL Raw Data Lake & Provenance)

**Penanggung Jawab:** Tegar Madya Shafwan (241712002) - NoSQL dan MongoDB Lead

> **Catatan Etika & Data:** Generator dan pipeline *raw lake* pada modul ini memakai **data sintetis simulasi** (`data_origin: "synthetic"`) dengan nama pelaku fiktif demi kepatuhan **UU PDP No. 27 Tahun 2022**, serta tidak melakukan *scraping* atau *login* ke portal tertutup SIDT-KUMKM.

---

## Struktur Modul (`modules/mongodb/`)

```text
modules/mongodb/
├── 01_init_mongo.js                     # Auto-init MongoDB 7 (/docker-entrypoint-initdb.d)
├── README.md
├── config.py                            # Pengaturan env & target koleksi (tanpa kredensial hardcoded)
├── raw_port.py                          # Implementasi konkret MongoRawPort (contracts.py)
├── verify_pipeline.py                   # Self-check statis + live verification
├── config/
│   └── reliability_mapping.json         # Pemetaan source_reliability -> reliability_weight (ASUMSI)
├── schemas/
│   ├── raw_umkm_documents.validator.json
│   ├── source_metadata_logs.validator.json
│   └── raw_umkm_quarantine.validator.json
├── generator/
│   └── synthetic_umkm.py                # Generator >= 40 data sintetis (KKI & SIDT) + kasus nakal
├── db/
│   ├── mongo_client.py
│   └── setup_collections.py             # Validator $jsonSchema, indeks (termasuk text index), & view
├── ingest/
│   ├── hashing.py                       # SHA-256 penuh 64 karakter hex + entity_key
│   ├── validator.py                     # Validasi envelope ketat (raw_payload schema-on-read)
│   └── loader.py                        # bulk_write idempotent ($setOnInsert) + quarantine + logs
├── analytics/
│   ├── explain_indexes.py               # Verifikasi IXSCAN / TEXT_MATCH via .explain()
│   └── aggregations.py                  # 7 aggregation pipeline analitik & DQ
├── scripts/
│   ├── common.py
│   ├── backup_mongo.py                  # mongodump --archive --gzip + retensi + verifikasi CRC gzip
│   ├── restore_mongo.py                 # mongorestore (direct/docker) + --target-db (--nsFrom/--nsTo)
│   └── export_json.py                   # mongoexport JSON (direct/docker)
├── docs/
│   ├── schema_design.md
│   └── catatan_laporan.md
└── tests/
    └── test_mongodb_module.py           # Unit test offline & uji kepatuhan MongoRawPort
```

---

## Pemetaan Reliabilitas Sumber (`config/reliability_mapping.json`)

| Kategori (`source_reliability`) | `reliability_weight` (**ASUMSI**) | Keterangan |
|---|---:|---|
| `pl_kumkm_verified` | `0.95` | Status PL-KUMKM terverifikasi pada panduan SIDT |
| `kki_curated_catalog` | `0.80` | Katalog pameran terkurasi BI KKI |
| `sidt_data_masuk` | `0.70` | Status data masuk SIDT sebelum verifikasi PL-KUMKM |
| `unverified_manual` | `0.40` | Fallback apabila kategori belum terklasifikasi |

> **PENTING:** Nilai `reliability_weight` di atas merupakan **ASUMSI awal prototipe**, bukan hasil pengukuran empiris, dan disimpan terpusat di `modules/mongodb/config/reliability_mapping.json`.

---

## Integrasi dengan Arsitektur Inti

- `01_init_mongo.js` otomatis dijalankan oleh service `mongodb` (`mongo:7`) di `docker-compose.yml` melalui mount `./modules/mongodb:/docker-entrypoint-initdb.d:ro`, menciptakan koleksi `raw_umkm_documents`, `source_metadata_logs`, `raw_umkm_quarantine`, `$jsonSchema` validator (kompatibel dengan `MongoAdapter` backend maupun loader penuh), text index `raw_payload.nama_usaha`, indeks provenance, serta view `vw_raw_umkm_latest`.
- `raw_port.py` (`MongoRawLakeService`) mengimplementasikan kontrak `MongoRawPort` pada `backend/app/core/contracts.py`.
- `ingest/loader.py` juga mengisi `fetched_count`, `logged_at`, dan `duration_ms` pada `source_metadata_logs` agar selaras dengan job rekonsiliasi `modules/qa/reconciliation.py`.

---

## Cara Menjalankan (Dari Root Repository)

```powershell
# 1. Setup koleksi, validator $jsonSchema, indeks, dan view
python -m modules.mongodb.db.setup_collections

# 2. Generate dataset sintetis (>= 40 dokumen + kasus nakal)
python -m modules.mongodb.generator.synthetic_umkm

# 3. Jalankan ingest 2x untuk menguji idempotency
python -m modules.mongodb.ingest.loader --source all
python -m modules.mongodb.ingest.loader --source all

# 4. Uji explain() indeks & jalankan 7 aggregation pipeline
python -m modules.mongodb.analytics.explain_indexes
python -m modules.mongodb.analytics.aggregations

# 5. Backup, export JSON, dan restore terisolasi ke database berbeda
python -m modules.mongodb.scripts.backup_mongo --mode docker
python -m modules.mongodb.scripts.export_json --mode docker
python -m modules.mongodb.scripts.restore_mongo --latest --mode docker --target-db umkm_datalake_restore_test --drop --dry-run
python -m modules.mongodb.scripts.restore_mongo --latest --mode docker --target-db umkm_datalake_restore_test --drop

# 6. Jalankan unit test & self-check
python -m unittest discover -s modules/mongodb/tests -v
python -m modules.mongodb.verify_pipeline
```

### Definisi Metrik Agregasi Penting
- `pipeline_distribution_by_region`: memisahkan `total_snapshots` (jumlah dokumen raw, termasuk multi-versi) dari `total_unique_entities` (jumlah `entity_key` berbeda).
- `pipeline_duplicate_candidates`: memfilter `distinct_entity_count > 1` (jumlah `entity_key` unik) setelah normalisasi nama usaha dan kota, serta mengabaikan nama kosong/`null`. Hasil hanya berupa **kandidat**, bukan keputusan final atau merge otomatis.
