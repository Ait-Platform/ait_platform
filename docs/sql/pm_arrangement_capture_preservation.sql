-- Read-only baseline AND post-migration preservation inventory; compare saved outputs.
-- Execute only through the identity-verified assigned Render connection.
BEGIN TRANSACTION ISOLATION LEVEL REPEATABLE READ READ ONLY;
SET LOCAL TIME ZONE 'UTC';
SET LOCAL DateStyle='ISO, YMD';
SELECT current_database(),session_user,current_user,current_setting('role'),
       current_schema(),inet_server_port(),current_setting('transaction_read_only');
SELECT version_num FROM public.alembic_version ORDER BY version_num;
SELECT 'arrangements' AS source,count(*) AS rows,sum(original_amount) AS principal,
       sum(instalment_amount) AS stated_instalments FROM public.bil_municipal_arrangement
UNION ALL
SELECT 'payments',count(*),sum(amount),NULL::numeric
       FROM public.bil_municipal_arrangement_payment
UNION ALL
SELECT 'events',count(*),NULL::numeric,NULL::numeric
       FROM public.bil_municipal_arrangement_event;
-- No personal/financial fields are exported; stable ID + canonical row checksum only.
-- Removing the new key makes the agreement comparison identical before/after ADD COLUMN.
SELECT id,md5((to_jsonb(a)-'capture_terms')::text) AS preserved_row
FROM public.bil_municipal_arrangement a ORDER BY id;
SELECT id,md5(to_jsonb(p)::text) AS preserved_row
FROM public.bil_municipal_arrangement_payment p ORDER BY id;
SELECT id,md5(to_jsonb(e)::text) AS preserved_row
FROM public.bil_municipal_arrangement_event e ORDER BY id;
ROLLBACK;
