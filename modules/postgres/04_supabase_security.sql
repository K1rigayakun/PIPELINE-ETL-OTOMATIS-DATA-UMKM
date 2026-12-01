-- =============================================================================
-- 04_supabase_security.sql
-- Hardening Keamanan Supabase Cloud (RLS, View Security Invoker & Function Search Path)
-- Aman dijalankan idempoten pada Supabase (PG 15-17) maupun PostgreSQL 16 lokal.
-- =============================================================================

BEGIN;

-- 1. Terapkan security_invoker = true pada seluruh 6 analytical views (PostgreSQL 15+)
ALTER VIEW vw_dashboard_kpi_overview SET (security_invoker = true);
ALTER VIEW vw_dashboard_dq_trends SET (security_invoker = true);
ALTER VIEW vw_dashboard_sector_distribution SET (security_invoker = true);
ALTER VIEW vw_dashboard_province_distribution SET (security_invoker = true);
ALTER VIEW vw_dashboard_live_stream_logs SET (security_invoker = true);
ALTER VIEW vw_reconciliation_summary SET (security_invoker = true);

-- 2. Kunci search_path seluruh 6 fungsi UPSERT agar bebas Peringatan Security Advisor
DO $$
DECLARE
    v_sig TEXT;
BEGIN
    FOR v_sig IN
        SELECT p.oid::regprocedure::text
        FROM pg_proc p
        WHERE p.pronamespace = current_schema()::regnamespace
          AND p.proname IN (
              'fn_upsert_umkm_clean',
              'fn_upsert_etl_audit_log',
              'fn_insert_enrichment_log_idempotent',
              'fn_insert_rejected_record_idempotent',
              'fn_upsert_dq_metrics_snapshot',
              'fn_upsert_umkm_batch_jsonb'
          )
    LOOP
        EXECUTE format('ALTER FUNCTION %s SET search_path = %I, pg_temp', v_sig, current_schema());
    END LOOP;
END;
$$;

-- 3. Aktifkan Row Level Security (RLS) dan kebijakan baca aman khusus lingkungan Supabase
DO $$
DECLARE
    v_tbl TEXT;
    v_pol TEXT;
    v_tables TEXT[] := ARRAY[
        'umkm_clean',
        'umkm_enrichment_log',
        'etl_audit_log',
        'rejected_records',
        'dq_metrics_snapshot'
    ];
BEGIN
    IF EXISTS (SELECT 1 FROM pg_roles WHERE rolname = 'authenticated') THEN
        FOREACH v_tbl IN ARRAY v_tables LOOP
            EXECUTE format('ALTER TABLE %I ENABLE ROW LEVEL SECURITY', v_tbl);

            -- Cabut akses tulis/publik dari peran anon secara eksplisit
            IF EXISTS (SELECT 1 FROM pg_roles WHERE rolname = 'anon') THEN
                EXECUTE format('REVOKE ALL ON TABLE %I FROM anon', v_tbl);
            END IF;

            -- Berikan akses baca terkontrol hanya untuk pengguna terautentikasi
            EXECUTE format('REVOKE INSERT, UPDATE, DELETE ON TABLE %I FROM authenticated', v_tbl);
            EXECUTE format('GRANT SELECT ON TABLE %I TO authenticated', v_tbl);

            v_pol := format('allow_authenticated_read_%s', v_tbl);
            IF NOT EXISTS (
                SELECT 1
                FROM pg_policies
                WHERE schemaname = current_schema()
                  AND tablename = v_tbl
                  AND policyname = v_pol
            ) THEN
                EXECUTE format(
                    'CREATE POLICY %I ON %I FOR SELECT TO authenticated USING (true)',
                    v_pol,
                    v_tbl
                );
            END IF;
        END LOOP;
    END IF;
END;
$$;

COMMIT;
