-- =============================================================================
-- 01_init_schema.sql
-- Skema Relasional 3NF Clean Warehouse UMKM (PostgreSQL 16)
-- Database : umkm_warehouse
-- Modul    : modules/postgres/ (Data Modeling & PostgreSQL Lead)
-- Penanggung Jawab : Reza Pahlepi (241712010)
--
-- File ini otomatis dijalankan oleh Docker entrypoint (/docker-entrypoint-initdb.d)
-- saat container PostgreSQL 16 pertama kali diinisialisasi.
-- Seluruh nama tabel dan kolom selaras 100% dengan:
--   - Proposal Capstone Project MSBD (Bagian D)
--   - backend/app/schemas/umkm.py
--   - backend/app/repositories/postgres_adapter.py
--   - modules/qa/config.py (POSTGRES_SCHEMA_CONTRACT)
-- =============================================================================

BEGIN;

-- -----------------------------------------------------------------------------
-- 1. Tabel Utama: umkm_clean (Golden Records Profil UMKM Bersih - 3NF)
-- -----------------------------------------------------------------------------
CREATE TABLE IF NOT EXISTS umkm_clean (
    id_umkm             VARCHAR(64)       PRIMARY KEY,
    nama_usaha          VARCHAR(255)      NOT NULL,
    nama_pemilik        VARCHAR(255)      NOT NULL DEFAULT 'Pengelola UMKM',
    kategori_sektor     VARCHAR(100)      NOT NULL,
    alamat_lengkap      TEXT              NOT NULL,
    kabupaten_kota      VARCHAR(120)      NOT NULL,
    provinsi            VARCHAR(120)      NOT NULL,
    nomor_kontak        VARCHAR(32),
    email               VARCHAR(255),
    latitude            DOUBLE PRECISION,
    longitude           DOUBLE PRECISION,
    status_kurasi_bi    VARCHAR(100)      NOT NULL DEFAULT 'Terverifikasi',
    data_quality_score  NUMERIC(5, 2)     NOT NULL,
    updated_at          TIMESTAMPTZ       NOT NULL DEFAULT NOW(),

    CONSTRAINT chk_umkm_clean_nama_usaha_not_blank
        CHECK (BTRIM(nama_usaha) <> ''),
    CONSTRAINT chk_umkm_clean_dq_score_range
        CHECK (data_quality_score >= 0.00 AND data_quality_score <= 100.00),
    CONSTRAINT chk_umkm_clean_nomor_kontak_e164
        CHECK (nomor_kontak IS NULL OR nomor_kontak ~ '^\+62[0-9]{7,15}$'),
    CONSTRAINT chk_umkm_clean_latitude_range
        CHECK (latitude IS NULL OR (latitude >= -90.0 AND latitude <= 90.0)),
    CONSTRAINT chk_umkm_clean_longitude_range
        CHECK (longitude IS NULL OR (longitude >= -180.0 AND longitude <= 180.0))
);

COMMENT ON TABLE umkm_clean IS
    'Golden records profil UMKM bersih ternormalisasi 3NF dengan standar telepon E.164 (+62) dan skor kualitas data.';

-- -----------------------------------------------------------------------------
-- 2. Tabel Audit Pengayaan: umkm_enrichment_log
-- -----------------------------------------------------------------------------
CREATE TABLE IF NOT EXISTS umkm_enrichment_log (
    id_log                VARCHAR(64)    PRIMARY KEY,
    id_umkm               VARCHAR(64)    NOT NULL,
    field_diperkaya       VARCHAR(100)   NOT NULL,
    nilai_lama            TEXT           NOT NULL DEFAULT '',
    nilai_baru            TEXT           NOT NULL DEFAULT '',
    sumber_pengaya        VARCHAR(150)   NOT NULL,
    metode_matching       VARCHAR(150)   NOT NULL,
    confidence_score      NUMERIC(4, 3)  NOT NULL,
    timestamp_enrichment  TIMESTAMPTZ    NOT NULL DEFAULT NOW(),

    CONSTRAINT fk_enrichment_log_umkm
        FOREIGN KEY (id_umkm)
        REFERENCES umkm_clean (id_umkm)
        ON UPDATE CASCADE
        ON DELETE CASCADE,
    CONSTRAINT chk_enrichment_confidence_range
        CHECK (confidence_score >= 0.000 AND confidence_score <= 1.000)
);

COMMENT ON TABLE umkm_enrichment_log IS
    'Jejak audit perubahan dan pengayaan atribut UMKM lintas sumber (Fuzzy Matching, E.164, Nominatim, Deduplikasi).';

-- -----------------------------------------------------------------------------
-- 3. Tabel Audit Eksekusi Pipeline: etl_audit_log
-- -----------------------------------------------------------------------------
CREATE TABLE IF NOT EXISTS etl_audit_log (
    run_id          VARCHAR(64)    PRIMARY KEY,
    batch_id        VARCHAR(64)    NOT NULL,
    source_name     VARCHAR(150)   NOT NULL,
    rows_in         INTEGER        NOT NULL,
    rows_enriched   INTEGER        NOT NULL DEFAULT 0,
    rows_merged     INTEGER        NOT NULL DEFAULT 0,
    rows_rejected   INTEGER        NOT NULL DEFAULT 0,
    avg_dq_score    NUMERIC(5, 2)  NOT NULL,
    created_at      TIMESTAMPTZ    NOT NULL DEFAULT NOW(),

    CONSTRAINT chk_etl_audit_rows_non_negative
        CHECK (
            rows_in >= 0
            AND rows_enriched >= 0
            AND rows_merged >= 0
            AND rows_rejected >= 0
        ),
    CONSTRAINT chk_etl_audit_avg_dq_range
        CHECK (avg_dq_score >= 0.00 AND avg_dq_score <= 100.00)
);

COMMENT ON TABLE etl_audit_log IS
    'Log ringkasan eksekusi setiap micro-batch pipeline ETL untuk pemantauan audit ACID dan rekonsiliasi lintas DB.';

-- -----------------------------------------------------------------------------
-- 4. Tabel Penolakan Validasi: rejected_records
-- -----------------------------------------------------------------------------
CREATE TABLE IF NOT EXISTS rejected_records (
    reject_id     VARCHAR(64)   PRIMARY KEY,
    run_id        VARCHAR(64)   NOT NULL,
    source_id     VARCHAR(64)   NOT NULL,
    nama_usaha    VARCHAR(255)  NOT NULL,
    raw_reason    TEXT          NOT NULL,
    failed_rule   VARCHAR(100)  NOT NULL,
    created_at    TIMESTAMPTZ   NOT NULL DEFAULT NOW(),

    CONSTRAINT fk_rejected_records_run
        FOREIGN KEY (run_id)
        REFERENCES etl_audit_log (run_id)
        ON UPDATE CASCADE
        ON DELETE CASCADE
);

COMMENT ON TABLE rejected_records IS
    'Entri data mentah UMKM yang gagal melewati gerbang validasi kualitas data beserta kode aturan yang dilanggar.';

-- -----------------------------------------------------------------------------
-- 5. Tabel Tren Metrik Kualitas Data: dq_metrics_snapshot
-- -----------------------------------------------------------------------------
CREATE TABLE IF NOT EXISTS dq_metrics_snapshot (
    snapshot_id             VARCHAR(64)    PRIMARY KEY,
    batch_id                VARCHAR(64)    NOT NULL,
    raw_completeness_pct    NUMERIC(5, 2)  NOT NULL,
    clean_completeness_pct  NUMERIC(5, 2)  NOT NULL,
    phone_validity_pct      NUMERIC(5, 2)  NOT NULL,
    avg_dq_score            NUMERIC(5, 2)  NOT NULL,
    recorded_at             TIMESTAMPTZ    NOT NULL DEFAULT NOW(),

    CONSTRAINT chk_dq_snapshot_percentages
        CHECK (
            raw_completeness_pct >= 0.00 AND raw_completeness_pct <= 100.00
            AND clean_completeness_pct >= 0.00 AND clean_completeness_pct <= 100.00
            AND phone_validity_pct >= 0.00 AND phone_validity_pct <= 100.00
            AND avg_dq_score >= 0.00 AND avg_dq_score <= 100.00
        )
);

COMMENT ON TABLE dq_metrics_snapshot IS
    'Snapshot time-series metrik kualitas data per micro-batch untuk grafik tren dasbor real-time.';

-- -----------------------------------------------------------------------------
-- 6. B-Tree Indexing untuk Optimasi Filter, JOIN, dan Query Agregasi Dasbor
--    (Target performa query panel dasbor <= 1 detik sesuai Proposal Bagian G)
-- -----------------------------------------------------------------------------

-- Indeks umkm_clean (Proposal Bagian D & query PostgresAdapter)
CREATE INDEX IF NOT EXISTS idx_umkm_clean_kategori_sektor
    ON umkm_clean USING btree (kategori_sektor);

CREATE INDEX IF NOT EXISTS idx_umkm_clean_wilayah
    ON umkm_clean USING btree (provinsi, kabupaten_kota);

CREATE INDEX IF NOT EXISTS idx_umkm_clean_nomor_kontak
    ON umkm_clean USING btree (nomor_kontak);

CREATE INDEX IF NOT EXISTS idx_umkm_clean_dq_score
    ON umkm_clean USING btree (data_quality_score);

CREATE INDEX IF NOT EXISTS idx_umkm_clean_updated_at
    ON umkm_clean USING btree (updated_at DESC);

-- Indeks umkm_enrichment_log (optimasi JOIN FK & live stream terbaru)
CREATE INDEX IF NOT EXISTS idx_enrichment_log_id_umkm
    ON umkm_enrichment_log USING btree (id_umkm);

CREATE INDEX IF NOT EXISTS idx_enrichment_log_timestamp
    ON umkm_enrichment_log USING btree (timestamp_enrichment DESC);

-- Indeks etl_audit_log (Proposal Bagian D)
CREATE INDEX IF NOT EXISTS idx_etl_audit_log_created_at
    ON etl_audit_log USING btree (created_at DESC);

CREATE INDEX IF NOT EXISTS idx_etl_audit_log_batch_id
    ON etl_audit_log USING btree (batch_id);

-- Indeks rejected_records (Proposal Bagian D)
CREATE INDEX IF NOT EXISTS idx_rejected_records_run_id
    ON rejected_records USING btree (run_id);

CREATE INDEX IF NOT EXISTS idx_rejected_records_failed_rule
    ON rejected_records USING btree (failed_rule);

CREATE INDEX IF NOT EXISTS idx_rejected_records_created_at
    ON rejected_records USING btree (created_at DESC);

-- Indeks dq_metrics_snapshot (Proposal Bagian D)
CREATE INDEX IF NOT EXISTS idx_dq_metrics_snapshot_recorded_at
    ON dq_metrics_snapshot USING btree (recorded_at DESC);

CREATE INDEX IF NOT EXISTS idx_dq_metrics_snapshot_batch_id
    ON dq_metrics_snapshot USING btree (batch_id);

COMMIT;
