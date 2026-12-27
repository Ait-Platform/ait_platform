-- READ ONLY. Run only AFTER an approved migration, not as part of preparation.
BEGIN TRANSACTION ISOLATION LEVEL REPEATABLE READ READ ONLY;
SELECT current_database(),session_user,current_user,current_setting('role'),
       current_schema(),inet_server_port(),current_setting('transaction_read_only');
SELECT version_num FROM public.alembic_version ORDER BY version_num;
SELECT column_name,data_type,is_nullable,column_default
FROM information_schema.columns
WHERE table_schema='public' AND table_name='bil_municipal_arrangement'
  AND column_name='capture_terms';
-- Expected: jsonb, NO, '{}'::jsonb (equivalent PostgreSQL default expression accepted).
SELECT conname,convalidated,pg_get_constraintdef(oid) AS definition
FROM pg_constraint WHERE conrelid='public.bil_municipal_arrangement'::regclass
AND conname IN ('ck_muni_arrangement_capture','ck_muni_arrangement_amounts')
ORDER BY conname;
-- Expected: both constraints present/validated, exact reviewed definitions.
SELECT count(*) FILTER (WHERE capture_terms IS NULL) AS null_terms,
       count(*) FILTER (WHERE capture_terms<>'{}'::jsonb) AS nonempty_terms
FROM public.bil_municipal_arrangement;
-- Expected immediately after first migration and BEFORE new capture: 0 / 0.
-- A nonempty value later can be a legitimate subsequent deliberate Save; do not reset it.
SELECT count(*) AS payment_parent_or_account_mismatch
FROM public.bil_municipal_arrangement_payment p
LEFT JOIN public.bil_municipal_arrangement a ON a.id=p.arrangement_id
WHERE a.id IS NULL OR p.account_id IS DISTINCT FROM a.account_id;
SELECT count(*) AS event_parent_mismatch
FROM public.bil_municipal_arrangement_event e
LEFT JOIN public.bil_municipal_arrangement a ON a.id=e.arrangement_id WHERE a.id IS NULL;
-- Compare row counts, amount sums and every row fingerprint against the pre-migration
-- inventory in pm_arrangement_capture_preservation.sql, or the guarded preflight JSON.
-- Compare all Alembic heads through ancestry, preserving unrelated heads.
-- Review any differences; this file never repairs records or changes revision rows.
ROLLBACK;
