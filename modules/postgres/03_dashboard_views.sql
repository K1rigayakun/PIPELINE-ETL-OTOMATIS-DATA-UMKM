-- =============================================================================
-- 03_dashboard_views.sql
-- Analytical Views Optimal untuk 4 Panel Dasbor Real-Time & Rekonsiliasi Lintas DB
-- Modul            : modules/postgres/
-- Penanggung Jawab : Reza Pahlepi (241712010)
--
-- Selaras dengan Proposal Bagian F (Rancangan Tampilan Dasbor Real-Time):
--   1. vw_dashboard_kpi_overview        -> Panel KPI Ringkasan
--   2. vw_dashboard_dq_trends           -> Panel Tren Rata-Rata Data Quality Score
--   3. vw_dashboard_sector_distribution -> Panel Sebaran UMKM per Sektor
--   4. vw_dashboard_province_distribution -> Panel Sebaran UMKM per Provinsi
--   5. vw_dashboard_live_stream_logs    -> Panel Live Stream Log Pengayaan & Penolakan
--   6. vw_reconciliation_summary        -> Ringkasan Rekonsiliasi Lintas DB (QA)
-- =============================================================================

BEGIN;

-- -----------------------------------------------------------------------------
-- 1. Panel 1: KPI Ringkasan (Total UMKM, DQ Score, Diperkaya, Digabung, Ditolak)
-- -----------------------------------------------------------------------------
CREATE OR REPLACE VIEW vw_dashboard_kpi_overview AS
SELECT
    (SELECT COUNT(*) FROM umkm_clean) AS total_clean_umkm,
    COALESCE(
        (SELECT ROUND(AVG(data_quality_score), 2) FROM umkm_clean),
        0.00
    ) AS avg_dq_score,
    (SELECT COUNT(*) FROM umkm_enrichment_log) AS total_enriched_fields,
    COALESCE(
        (SELECT SUM(rows_merged) FROM etl_audit_log),
        0
    ) AS total_merged_records,
    (SELECT COUNT(*) FROM rejected_records) AS total_rejected_records,
    COALESCE(
        (
            SELECT raw_completeness_pct
            FROM dq_metrics_snapshot
            ORDER BY recorded_at DESC
            LIMIT 1
        ),
        0.00
    ) AS latest_raw_completeness_pct,
    COALESCE(
        (
            SELECT clean_completeness_pct
            FROM dq_metrics_snapshot
            ORDER BY recorded_at DESC
            LIMIT 1
        ),
        0.00
    ) AS latest_clean_completeness_pct,
    COALESCE(
        (
            SELECT phone_validity_pct
            FROM dq_metrics_snapshot
            ORDER BY recorded_at DESC
            LIMIT 1
        ),
        0.00
    ) AS latest_phone_validity_pct,
    (
        SELECT batch_id
        FROM etl_audit_log
        ORDER BY created_at DESC
        LIMIT 1
    ) AS last_batch_id,
    (
        SELECT MAX(updated_at)
        FROM umkm_clean
    ) AS last_umkm_updated_at;

-- -----------------------------------------------------------------------------
-- 2. Panel 2: Tren Data Quality Score & Completeness per Micro-Batch
-- -----------------------------------------------------------------------------
CREATE OR REPLACE VIEW vw_dashboard_dq_trends AS
SELECT
    snapshot_id,
    batch_id,
    raw_completeness_pct,
    clean_completeness_pct,
    ROUND(clean_completeness_pct - raw_completeness_pct, 2) AS completeness_gain_pct,
    phone_validity_pct,
    avg_dq_score,
    recorded_at
FROM dq_metrics_snapshot
ORDER BY recorded_at ASC;

-- -----------------------------------------------------------------------------
-- 3. Panel 3a: Sebaran UMKM per Kategori Sektor
-- -----------------------------------------------------------------------------
CREATE OR REPLACE VIEW vw_dashboard_sector_distribution AS
WITH total_cte AS (
    SELECT GREATEST(COUNT(*), 1) AS total_rows
    FROM umkm_clean
)
SELECT
    u.kategori_sektor AS sector,
    COUNT(*) AS total_umkm,
    ROUND((COUNT(*)::NUMERIC / t.total_rows) * 100.0, 2) AS percentage,
    ROUND(AVG(u.data_quality_score), 2) AS avg_dq_score,
    COUNT(u.nomor_kontak) AS valid_phone_count,
    COUNT(*) FILTER (WHERE u.latitude IS NOT NULL AND u.longitude IS NOT NULL) AS geocoded_count
FROM umkm_clean u
CROSS JOIN total_cte t
GROUP BY u.kategori_sektor, t.total_rows
ORDER BY total_umkm DESC, u.kategori_sektor ASC;

-- -----------------------------------------------------------------------------
-- 4. Panel 3b: Sebaran UMKM per Provinsi
-- -----------------------------------------------------------------------------
CREATE OR REPLACE VIEW vw_dashboard_province_distribution AS
SELECT
    provinsi,
    COUNT(*) AS total_umkm,
    COUNT(DISTINCT kabupaten_kota) AS total_kabupaten_kota,
    ROUND(AVG(data_quality_score), 2) AS avg_dq_score,
    ROUND(
        (COUNT(*) FILTER (WHERE latitude IS NOT NULL AND longitude IS NOT NULL)::NUMERIC
            / GREATEST(COUNT(*), 1)) * 100.0,
        2
    ) AS geocoded_pct
FROM umkm_clean
GROUP BY provinsi
ORDER BY total_umkm DESC, provinsi ASC;

-- -----------------------------------------------------------------------------
-- 5. Panel 4: Live Stream Gabungan Log Pengayaan/Deduplikasi & Penolakan
-- -----------------------------------------------------------------------------
CREATE OR REPLACE VIEW vw_dashboard_live_stream_logs AS
SELECT
    e.id_log AS log_id,
    e.timestamp_enrichment AS event_timestamp,
    e.id_umkm AS entity_id,
    COALESCE(u.nama_usaha, e.id_umkm) AS nama_usaha,
    e.field_diperkaya AS field_name,
    e.nilai_lama AS old_value,
    e.nilai_baru AS new_value,
    e.sumber_pengaya AS source_enricher,
    e.metode_matching AS matching_method,
    e.confidence_score,
    CASE
        WHEN LOWER(e.field_diperkaya) LIKE '%dedup%' THEN 'MERGED'
        ELSE 'ENRICHED'
    END AS status
FROM umkm_enrichment_log e
LEFT JOIN umkm_clean u ON u.id_umkm = e.id_umkm

UNION ALL

SELECT
    r.reject_id AS log_id,
    r.created_at AS event_timestamp,
    r.source_id AS entity_id,
    r.nama_usaha,
    'validation_gate'::VARCHAR(100) AS field_name,
    'invalid/missing'::TEXT AS old_value,
    r.raw_reason AS new_value,
    'Quality Auditor'::VARCHAR(150) AS source_enricher,
    r.failed_rule::VARCHAR(150) AS matching_method,
    NULL::NUMERIC(4, 3) AS confidence_score,
    'REJECTED' AS status
FROM rejected_records r;

-- -----------------------------------------------------------------------------
-- 6. Bonus View: Ringkasan Rekonsiliasi & Audit Kualitas Data (Support Modul QA)
-- -----------------------------------------------------------------------------
CREATE OR REPLACE VIEW vw_reconciliation_summary AS
SELECT
    (SELECT COUNT(*) FROM umkm_clean) AS pg_clean_total,
    COALESCE((SELECT SUM(rows_merged) FROM etl_audit_log), 0) AS pg_merged_total,
    (SELECT COUNT(*) FROM rejected_records) AS pg_rejected_total,
    (
        (SELECT COUNT(*) FROM umkm_clean)
        + COALESCE((SELECT SUM(rows_merged) FROM etl_audit_log), 0)
        + (SELECT COUNT(*) FROM rejected_records)
    ) AS pg_accounted_total,
    (SELECT COUNT(*) FROM etl_audit_log) AS total_etl_runs,
    (SELECT COUNT(*) FROM dq_metrics_snapshot) AS total_dq_snapshots;

COMMIT;
