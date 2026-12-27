-- PREPARED / NOT EXECUTED. Reference DDL only; do not run before explicit approval.
-- Canonical revision: pm_arrangement_capture_002; parent: pm_muni_manager_unique_001.
-- The Alembic revision additionally requires config.attributes[
-- 'pm_arrangement_capture_approved'] is True in the explicitly approved context.
-- Verify production identity, all revision ancestry, physical names/rights and backup first.
-- Do not run this file as an alternative to Alembic revision tracking.
BEGIN;
SET LOCAL lock_timeout = '10s';
ALTER TABLE public.bil_municipal_arrangement
    ADD COLUMN capture_terms JSONB DEFAULT '{}'::jsonb NOT NULL;
ALTER TABLE public.bil_municipal_arrangement
    ADD CONSTRAINT ck_muni_arrangement_capture CHECK (
        jsonb_typeof(capture_terms)='object'
        AND (capture_terms='{}'::jsonb
             OR COALESCE(capture_terms->'schema_version'='1'::jsonb,false))
    );
ALTER TABLE public.bil_municipal_arrangement
    DROP CONSTRAINT ck_muni_arrangement_amounts;
ALTER TABLE public.bil_municipal_arrangement
    ADD CONSTRAINT ck_muni_arrangement_amounts CHECK (
        original_amount>0 AND instalment_amount>0
        AND instalments BETWEEN 1 AND 600
        AND original_amount>instalment_amount*(instalments-1)
        AND (COALESCE(capture_terms->'schema_version'='1'::jsonb,false)
             OR original_amount<=instalment_amount*instalments)
    );
-- No INSERT/UPDATE/DELETE/TRUNCATE, financial posting or legacy backfill.
-- Revision bookkeeping must come from the approved, ancestry-checked Alembic plan.
-- Its exact head transitions cannot be specified until the live heads are verified.
-- ROLLBACK deliberately makes this reference file non-persistent if reviewed in psql.
ROLLBACK;
