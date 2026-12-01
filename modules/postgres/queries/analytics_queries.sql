-- =============================================================================
-- analytics_queries.sql
-- Kumpulan Query Agregasi Optimal untuk Dasbor Real-Time & Audit Performa Indeks
-- Modul            : modules/postgres/queries/
-- Penanggung Jawab : Reza Pahlepi (241712010)
-- =============================================================================

-- Q1. Panel KPI Ringkasan Dasbor
SELECT * FROM vw_dashboard_kpi_overview;

-- Q2. Panel Tren Data Quality Score (12 Micro-Batch Terakhir)
SELECT *
FROM (
    SELECT
        snapshot_id,
        batch_id,
        raw_completeness_pct,
        clean_completeness_pct,
        phone_validity_pct,
        avg_dq_score,
        recorded_at
    FROM dq_metrics_snapshot
    ORDER BY recorded_at DESC
    LIMIT 12
) recent_snapshots
ORDER BY recorded_at ASC;

-- Q3. Panel Distribusi UMKM per Kategori Sektor
SELECT * FROM vw_dashboard_sector_distribution;

-- Q4. Panel Distribusi UMKM per Provinsi (Top 15)
SELECT * FROM vw_dashboard_province_distribution LIMIT 15;

-- Q5. Panel Live Stream Log Pengayaan & Penolakan (50 Event Terbaru)
SELECT
    log_id,
    event_timestamp,
    entity_id,
    nama_usaha,
    field_name,
    old_value,
    new_value,
    source_enricher,
    confidence_score,
    status
FROM vw_dashboard_live_stream_logs
ORDER BY event_timestamp DESC
LIMIT 50;

-- Q6. Analisis Aturan Validasi yang Paling Sering Menyebabkan Penolakan
SELECT
    failed_rule,
    COUNT(*) AS total_rejected,
    MIN(created_at) AS first_seen,
    MAX(created_at) AS last_seen
FROM rejected_records
GROUP BY failed_rule
ORDER BY total_rejected DESC;

-- Q7. Analisis Efektivitas Sumber Pengaya (Enrichment) per Field
SELECT
    sumber_pengaya,
    field_diperkaya,
    COUNT(*) AS total_enrichments,
    ROUND(AVG(confidence_score), 3) AS avg_confidence
FROM umkm_enrichment_log
GROUP BY sumber_pengaya, field_diperkaya
ORDER BY total_enrichments DESC;

-- Q8. Contoh Uji Rencana Eksekusi B-Tree Index (Jalankan di psql/pgAdmin)
-- EXPLAIN (ANALYZE, BUFFERS)
-- SELECT id_umkm, nama_usaha, kategori_sektor, provinsi, data_quality_score
-- FROM umkm_clean
-- WHERE kategori_sektor = 'Kuliner & F&B'
--   AND provinsi = 'Jawa Tengah'
-- ORDER BY updated_at DESC
-- LIMIT 50;
