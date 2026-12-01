-- =============================================================================
-- 02_upsert_functions.sql
-- Fungsi & Prosedur UPSERT Idempoten untuk Warehouse UMKM (PostgreSQL 16)
-- Modul            : modules/postgres/
-- Penanggung Jawab : Reza Pahlepi (241712010)
--
-- Menjamin pemuatan ulang micro-batch (replay / retry Kafka consumer) bersifat
-- idempoten menggunakan INSERT ... ON CONFLICT DO UPDATE / DO NOTHING sehingga
-- bebas duplikasi dan konsisten secara ACID.
-- =============================================================================

BEGIN;

-- -----------------------------------------------------------------------------
-- 1. Fungsi UPSERT Idempoten untuk Satu Entitas umkm_clean
--    Mempertahankan atribut hasil pengayaan jika nilai baru bernilai NULL.
-- -----------------------------------------------------------------------------
CREATE OR REPLACE FUNCTION fn_upsert_umkm_clean(
    p_id_umkm            VARCHAR(64),
    p_nama_usaha         VARCHAR(255),
    p_nama_pemilik       VARCHAR(255),
    p_kategori_sektor    VARCHAR(100),
    p_alamat_lengkap     TEXT,
    p_kabupaten_kota     VARCHAR(120),
    p_provinsi           VARCHAR(120),
    p_nomor_kontak       VARCHAR(32),
    p_email              VARCHAR(255),
    p_latitude           DOUBLE PRECISION,
    p_longitude          DOUBLE PRECISION,
    p_status_kurasi_bi   VARCHAR(100),
    p_data_quality_score NUMERIC(5, 2),
    p_updated_at         TIMESTAMPTZ DEFAULT NOW()
)
RETURNS umkm_clean
LANGUAGE plpgsql
AS $$
DECLARE
    v_result umkm_clean;
BEGIN
    INSERT INTO umkm_clean (
        id_umkm,
        nama_usaha,
        nama_pemilik,
        kategori_sektor,
        alamat_lengkap,
        kabupaten_kota,
        provinsi,
        nomor_kontak,
        email,
        latitude,
        longitude,
        status_kurasi_bi,
        data_quality_score,
        updated_at
    )
    VALUES (
        p_id_umkm,
        p_nama_usaha,
        COALESCE(NULLIF(BTRIM(p_nama_pemilik), ''), 'Pengelola UMKM'),
        p_kategori_sektor,
        p_alamat_lengkap,
        p_kabupaten_kota,
        p_provinsi,
        NULLIF(BTRIM(p_nomor_kontak), ''),
        NULLIF(BTRIM(p_email), ''),
        p_latitude,
        p_longitude,
        COALESCE(NULLIF(BTRIM(p_status_kurasi_bi), ''), 'Terverifikasi'),
        p_data_quality_score,
        COALESCE(p_updated_at, NOW())
    )
    ON CONFLICT (id_umkm) DO UPDATE SET
        nama_usaha         = EXCLUDED.nama_usaha,
        nama_pemilik       = COALESCE(NULLIF(BTRIM(EXCLUDED.nama_pemilik), ''), umkm_clean.nama_pemilik),
        kategori_sektor    = EXCLUDED.kategori_sektor,
        alamat_lengkap     = CASE
                                 WHEN BTRIM(EXCLUDED.alamat_lengkap) <> '' THEN EXCLUDED.alamat_lengkap
                                 ELSE umkm_clean.alamat_lengkap
                             END,
        kabupaten_kota     = EXCLUDED.kabupaten_kota,
        provinsi           = EXCLUDED.provinsi,
        nomor_kontak       = COALESCE(EXCLUDED.nomor_kontak, umkm_clean.nomor_kontak),
        email              = COALESCE(EXCLUDED.email, umkm_clean.email),
        latitude           = COALESCE(EXCLUDED.latitude, umkm_clean.latitude),
        longitude          = COALESCE(EXCLUDED.longitude, umkm_clean.longitude),
        status_kurasi_bi   = EXCLUDED.status_kurasi_bi,
        data_quality_score = EXCLUDED.data_quality_score,
        updated_at         = GREATEST(umkm_clean.updated_at, EXCLUDED.updated_at)
    RETURNING * INTO v_result;

    RETURN v_result;
END;
$$;

-- -----------------------------------------------------------------------------
-- 2. Fungsi UPSERT Idempoten untuk Audit Run (etl_audit_log)
-- -----------------------------------------------------------------------------
CREATE OR REPLACE FUNCTION fn_upsert_etl_audit_log(
    p_run_id        VARCHAR(64),
    p_batch_id      VARCHAR(64),
    p_source_name   VARCHAR(150),
    p_rows_in       INTEGER,
    p_rows_enriched INTEGER,
    p_rows_merged   INTEGER,
    p_rows_rejected INTEGER,
    p_avg_dq_score  NUMERIC(5, 2),
    p_created_at    TIMESTAMPTZ DEFAULT NOW()
)
RETURNS etl_audit_log
LANGUAGE plpgsql
AS $$
DECLARE
    v_result etl_audit_log;
BEGIN
    INSERT INTO etl_audit_log (
        run_id,
        batch_id,
        source_name,
        rows_in,
        rows_enriched,
        rows_merged,
        rows_rejected,
        avg_dq_score,
        created_at
    )
    VALUES (
        p_run_id,
        p_batch_id,
        p_source_name,
        p_rows_in,
        p_rows_enriched,
        p_rows_merged,
        p_rows_rejected,
        p_avg_dq_score,
        COALESCE(p_created_at, NOW())
    )
    ON CONFLICT (run_id) DO UPDATE SET
        batch_id      = EXCLUDED.batch_id,
        source_name   = EXCLUDED.source_name,
        rows_in       = EXCLUDED.rows_in,
        rows_enriched = EXCLUDED.rows_enriched,
        rows_merged   = EXCLUDED.rows_merged,
        rows_rejected = EXCLUDED.rows_rejected,
        avg_dq_score  = EXCLUDED.avg_dq_score,
        created_at    = GREATEST(etl_audit_log.created_at, EXCLUDED.created_at)
    RETURNING * INTO v_result;

    RETURN v_result;
END;
$$;

-- -----------------------------------------------------------------------------
-- 3. Fungsi Insert Idempoten untuk Log Pengayaan, Penolakan, dan Snapshot DQ
-- -----------------------------------------------------------------------------
CREATE OR REPLACE FUNCTION fn_insert_enrichment_log_idempotent(
    p_id_log                VARCHAR(64),
    p_id_umkm               VARCHAR(64),
    p_field_diperkaya       VARCHAR(100),
    p_nilai_lama            TEXT,
    p_nilai_baru            TEXT,
    p_sumber_pengaya        VARCHAR(150),
    p_metode_matching       VARCHAR(150),
    p_confidence_score      NUMERIC(4, 3),
    p_timestamp_enrichment  TIMESTAMPTZ DEFAULT NOW()
)
RETURNS BOOLEAN
LANGUAGE plpgsql
AS $$
DECLARE
    v_inserted INTEGER;
BEGIN
    INSERT INTO umkm_enrichment_log (
        id_log,
        id_umkm,
        field_diperkaya,
        nilai_lama,
        nilai_baru,
        sumber_pengaya,
        metode_matching,
        confidence_score,
        timestamp_enrichment
    )
    VALUES (
        p_id_log,
        p_id_umkm,
        p_field_diperkaya,
        COALESCE(p_nilai_lama, ''),
        COALESCE(p_nilai_baru, ''),
        p_sumber_pengaya,
        p_metode_matching,
        p_confidence_score,
        COALESCE(p_timestamp_enrichment, NOW())
    )
    ON CONFLICT (id_log) DO NOTHING;

    GET DIAGNOSTICS v_inserted = ROW_COUNT;
    RETURN v_inserted > 0;
END;
$$;

CREATE OR REPLACE FUNCTION fn_insert_rejected_record_idempotent(
    p_reject_id   VARCHAR(64),
    p_run_id      VARCHAR(64),
    p_source_id   VARCHAR(64),
    p_nama_usaha  VARCHAR(255),
    p_raw_reason  TEXT,
    p_failed_rule VARCHAR(100),
    p_created_at  TIMESTAMPTZ DEFAULT NOW()
)
RETURNS BOOLEAN
LANGUAGE plpgsql
AS $$
DECLARE
    v_inserted INTEGER;
BEGIN
    INSERT INTO rejected_records (
        reject_id,
        run_id,
        source_id,
        nama_usaha,
        raw_reason,
        failed_rule,
        created_at
    )
    VALUES (
        p_reject_id,
        p_run_id,
        p_source_id,
        p_nama_usaha,
        p_raw_reason,
        p_failed_rule,
        COALESCE(p_created_at, NOW())
    )
    ON CONFLICT (reject_id) DO NOTHING;

    GET DIAGNOSTICS v_inserted = ROW_COUNT;
    RETURN v_inserted > 0;
END;
$$;

CREATE OR REPLACE FUNCTION fn_upsert_dq_metrics_snapshot(
    p_snapshot_id            VARCHAR(64),
    p_batch_id               VARCHAR(64),
    p_raw_completeness_pct   NUMERIC(5, 2),
    p_clean_completeness_pct NUMERIC(5, 2),
    p_phone_validity_pct     NUMERIC(5, 2),
    p_avg_dq_score           NUMERIC(5, 2),
    p_recorded_at            TIMESTAMPTZ DEFAULT NOW()
)
RETURNS dq_metrics_snapshot
LANGUAGE plpgsql
AS $$
DECLARE
    v_result dq_metrics_snapshot;
BEGIN
    INSERT INTO dq_metrics_snapshot (
        snapshot_id,
        batch_id,
        raw_completeness_pct,
        clean_completeness_pct,
        phone_validity_pct,
        avg_dq_score,
        recorded_at
    )
    VALUES (
        p_snapshot_id,
        p_batch_id,
        p_raw_completeness_pct,
        p_clean_completeness_pct,
        p_phone_validity_pct,
        p_avg_dq_score,
        COALESCE(p_recorded_at, NOW())
    )
    ON CONFLICT (snapshot_id) DO UPDATE SET
        batch_id               = EXCLUDED.batch_id,
        raw_completeness_pct   = EXCLUDED.raw_completeness_pct,
        clean_completeness_pct = EXCLUDED.clean_completeness_pct,
        phone_validity_pct     = EXCLUDED.phone_validity_pct,
        avg_dq_score           = EXCLUDED.avg_dq_score,
        recorded_at            = GREATEST(dq_metrics_snapshot.recorded_at, EXCLUDED.recorded_at)
    RETURNING * INTO v_result;

    RETURN v_result;
END;
$$;

-- -----------------------------------------------------------------------------
-- 4. Fungsi UPSERT Micro-Batch Atomik Berbasis JSONB
--    Memuat 5 tabel sekaligus dalam 1 transaksi database secara urut (FK-safe):
--      umkm_clean -> umkm_enrichment_log -> etl_audit_log -> rejected_records -> dq_metrics_snapshot
-- -----------------------------------------------------------------------------
CREATE OR REPLACE FUNCTION fn_upsert_umkm_batch_jsonb(
    p_audit            JSONB,
    p_snapshot         JSONB,
    p_clean_records    JSONB DEFAULT '[]'::jsonb,
    p_enrichment_logs  JSONB DEFAULT '[]'::jsonb,
    p_rejected_records JSONB DEFAULT '[]'::jsonb
)
RETURNS JSONB
LANGUAGE plpgsql
AS $$
DECLARE
    v_rec          JSONB;
    v_clean_count  INTEGER := 0;
    v_enr_inserted INTEGER := 0;
    v_rej_inserted INTEGER := 0;
BEGIN
    -- Tahap 1: UPSERT umkm_clean
    FOR v_rec IN SELECT * FROM jsonb_array_elements(COALESCE(p_clean_records, '[]'::jsonb))
    LOOP
        PERFORM fn_upsert_umkm_clean(
            v_rec->>'id_umkm',
            v_rec->>'nama_usaha',
            COALESCE(v_rec->>'nama_pemilik', 'Pengelola UMKM'),
            v_rec->>'kategori_sektor',
            v_rec->>'alamat_lengkap',
            v_rec->>'kabupaten_kota',
            v_rec->>'provinsi',
            v_rec->>'nomor_kontak',
            v_rec->>'email',
            NULLIF(v_rec->>'latitude', '')::DOUBLE PRECISION,
            NULLIF(v_rec->>'longitude', '')::DOUBLE PRECISION,
            COALESCE(v_rec->>'status_kurasi_bi', 'Terverifikasi'),
            (v_rec->>'data_quality_score')::NUMERIC(5, 2),
            COALESCE((v_rec->>'updated_at')::TIMESTAMPTZ, NOW())
        );
        v_clean_count := v_clean_count + 1;
    END LOOP;

    -- Tahap 2: Insert idempoten umkm_enrichment_log (FK -> umkm_clean)
    FOR v_rec IN SELECT * FROM jsonb_array_elements(COALESCE(p_enrichment_logs, '[]'::jsonb))
    LOOP
        IF fn_insert_enrichment_log_idempotent(
            v_rec->>'id_log',
            v_rec->>'id_umkm',
            v_rec->>'field_diperkaya',
            COALESCE(v_rec->>'nilai_lama', ''),
            COALESCE(v_rec->>'nilai_baru', ''),
            v_rec->>'sumber_pengaya',
            v_rec->>'metode_matching',
            (v_rec->>'confidence_score')::NUMERIC(4, 3),
            COALESCE((v_rec->>'timestamp_enrichment')::TIMESTAMPTZ, NOW())
        ) THEN
            v_enr_inserted := v_enr_inserted + 1;
        END IF;
    END LOOP;

    -- Tahap 3: UPSERT etl_audit_log
    IF p_audit IS NOT NULL THEN
        PERFORM fn_upsert_etl_audit_log(
            p_audit->>'run_id',
            p_audit->>'batch_id',
            p_audit->>'source_name',
            (p_audit->>'rows_in')::INTEGER,
            COALESCE((p_audit->>'rows_enriched')::INTEGER, 0),
            COALESCE((p_audit->>'rows_merged')::INTEGER, 0),
            COALESCE((p_audit->>'rows_rejected')::INTEGER, 0),
            (p_audit->>'avg_dq_score')::NUMERIC(5, 2),
            COALESCE((p_audit->>'created_at')::TIMESTAMPTZ, NOW())
        );
    END IF;

    -- Tahap 4: Insert idempoten rejected_records (FK -> etl_audit_log)
    FOR v_rec IN SELECT * FROM jsonb_array_elements(COALESCE(p_rejected_records, '[]'::jsonb))
    LOOP
        IF fn_insert_rejected_record_idempotent(
            v_rec->>'reject_id',
            v_rec->>'run_id',
            v_rec->>'source_id',
            v_rec->>'nama_usaha',
            v_rec->>'raw_reason',
            v_rec->>'failed_rule',
            COALESCE((v_rec->>'created_at')::TIMESTAMPTZ, NOW())
        ) THEN
            v_rej_inserted := v_rej_inserted + 1;
        END IF;
    END LOOP;

    -- Tahap 5: UPSERT dq_metrics_snapshot
    IF p_snapshot IS NOT NULL THEN
        PERFORM fn_upsert_dq_metrics_snapshot(
            p_snapshot->>'snapshot_id',
            p_snapshot->>'batch_id',
            (p_snapshot->>'raw_completeness_pct')::NUMERIC(5, 2),
            (p_snapshot->>'clean_completeness_pct')::NUMERIC(5, 2),
            (p_snapshot->>'phone_validity_pct')::NUMERIC(5, 2),
            (p_snapshot->>'avg_dq_score')::NUMERIC(5, 2),
            COALESCE((p_snapshot->>'recorded_at')::TIMESTAMPTZ, NOW())
        );
    END IF;

    RETURN jsonb_build_object(
        'clean_upserted', v_clean_count,
        'enrichment_inserted', v_enr_inserted,
        'rejected_inserted', v_rej_inserted,
        'run_id', COALESCE(p_audit->>'run_id', ''),
        'snapshot_id', COALESCE(p_snapshot->>'snapshot_id', '')
    );
END;
$$;

COMMIT;
