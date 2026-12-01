"""Architecture & Team Module Ownership summary route."""

from fastapi import APIRouter, Request

from app.schemas.dashboard import ArchitectureSummaryResponse, ModuleOwnershipItem

router = APIRouter(prefix="/architecture", tags=["Architecture"])


@router.get("/summary", response_model=ArchitectureSummaryResponse)
async def get_architecture_summary(request: Request) -> ArchitectureSummaryResponse:
    c = request.app.state.container
    return ArchitectureSummaryResponse(
        storage_mode=c.store.active_mode,
        postgres_tables=[
            {
                "name": "umkm_clean",
                "pk": "id_umkm",
                "indexes": ["kategori_sektor", "(provinsi, kabupaten_kota)", "nomor_kontak"],
                "columns": [
                    "id_umkm",
                    "nama_usaha",
                    "nama_pemilik",
                    "kategori_sektor",
                    "alamat_lengkap",
                    "kabupaten_kota",
                    "provinsi",
                    "nomor_kontak",
                    "email",
                    "latitude",
                    "longitude",
                    "status_kurasi_bi",
                    "data_quality_score",
                    "updated_at",
                ],
                "purpose": "Profil golden record UMKM bersih ternormalisasi 3NF dengan standar E.164",
            },
            {
                "name": "umkm_enrichment_log",
                "pk": "id_log",
                "fk": "id_umkm -> umkm_clean(id_umkm)",
                "indexes": ["id_umkm", "timestamp_enrichment"],
                "columns": [
                    "id_log",
                    "id_umkm",
                    "field_diperkaya",
                    "nilai_lama",
                    "nilai_baru",
                    "sumber_pengaya",
                    "metode_matching",
                    "confidence_score",
                    "timestamp_enrichment",
                ],
                "purpose": "Jejak audit pengayaan field dan penggabungan duplikasi lintas sumber",
            },
            {
                "name": "etl_audit_log",
                "pk": "run_id",
                "indexes": ["created_at"],
                "columns": [
                    "run_id",
                    "batch_id",
                    "source_name",
                    "rows_in",
                    "rows_enriched",
                    "rows_merged",
                    "rows_rejected",
                    "avg_dq_score",
                    "created_at",
                ],
                "purpose": "Ringkasan metrik eksekusi setiap batch ETL dan latensi pemrosesan",
            },
            {
                "name": "rejected_records",
                "pk": "reject_id",
                "indexes": ["run_id", "failed_rule"],
                "columns": [
                    "reject_id",
                    "run_id",
                    "source_id",
                    "nama_usaha",
                    "raw_reason",
                    "failed_rule",
                    "created_at",
                ],
                "purpose": "Karantina entri UMKM yang gagal validasi wajib atau skor di bawah ambang batas",
            },
            {
                "name": "dq_metrics_snapshot",
                "pk": "snapshot_id",
                "indexes": ["recorded_at"],
                "columns": [
                    "snapshot_id",
                    "batch_id",
                    "raw_completeness_pct",
                    "clean_completeness_pct",
                    "phone_validity_pct",
                    "avg_dq_score",
                    "recorded_at",
                ],
                "purpose": "Snapshot tren peningkatan kualitas data mentah vs sesudah ETL per batch",
            },
        ],
        mongo_collections=[
            {
                "name": "raw_umkm_documents",
                "indexes": ["_id", "source_id", "batch_id", "text(raw_payload.nama_usaha)"],
                "sample_fields": [
                    "_id",
                    "source_id",
                    "source_name",
                    "source_url",
                    "batch_id",
                    "extracted_at",
                    "raw_payload",
                ],
                "purpose": "Raw Data Lake semi-terstruktur (schema-on-read) beserta provenance metadata",
            },
            {
                "name": "source_metadata_logs",
                "indexes": ["batch_id", "logged_at"],
                "sample_fields": [
                    "batch_id",
                    "source_name",
                    "source_url",
                    "fetched_count",
                    "status",
                    "duration_ms",
                    "logged_at",
                ],
                "purpose": "Log provenance eksekusi konektor sumber publik per micro-batch",
            },
        ],
        team_modules=[
            ModuleOwnershipItem(
                member_name="Backend, ETL Architecture & Dashboard Lead",
                nim="CORE-LEAD",
                role="Backend, ETL Architecture & Dashboard Lead",
                module_path="backend/app/ + frontend/ + docker-compose.yml",
                status="completed",
                summary="Arsitektur hibrida, orkestrator ETL + APScheduler, FastAPI REST/WebSocket, dan dasbor Next.js real-time.",
            ),
            ModuleOwnershipItem(
                member_name="Reza Pahlepi",
                nim="241712010",
                role="Data Modeling & PostgreSQL Lead",
                module_path="modules/postgres/",
                status="completed",
                summary="Skema DDL 3NF, fungsi UPSERT JSONB idempoten, dashboard views, PostgresWarehousePort, dan skrip backup pg_dump terintegrasi.",
            ),
            ModuleOwnershipItem(
                member_name="Tegar Madya Shafwan",
                nim="241712002",
                role="NoSQL & MongoDB Lead",
                module_path="modules/mongodb/",
                status="completed",
                summary="Koleksi raw_umkm_documents & source_metadata_logs, validator schema, 7 aggregation pipelines, MongoRawPort, dan mongoexport terintegrasi.",
            ),
            ModuleOwnershipItem(
                member_name="M. Fikri Ramadhan Sembiring",
                nim="241712027",
                role="Streaming & Data Enrichment Engineer",
                module_path="modules/streaming/",
                status="completed",
                summary="Konektor KKI BI & Satu Data, Nominatim geocoding, Kafka KRaft worker, RapidFuzz matching (>= 0.65), dan normalizer E.164 terintegrasi.",
            ),
            ModuleOwnershipItem(
                member_name="Habil Rizky Tazir",
                nim="241712030",
                role="QA, Rekonsiliasi & Dokumentasi",
                module_path="modules/qa/",
                status="completed",
                summary="Validasi kualitas data 8 dimensi, job rekonsiliasi lintas DB (ReconciliationPort), verifikasi restore backup ZIP, dan laporan akhir terintegrasi.",
            ),
        ],
    )
