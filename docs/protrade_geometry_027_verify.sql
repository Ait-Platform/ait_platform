-- Separate read-only verification after a successful commit.
BEGIN READ ONLY;
SELECT current_database(),session_user,current_user,current_setting('role'),current_schema(),inet_server_port();
SELECT version_num FROM public.alembic_version ORDER BY version_num;
SELECT table_name,column_name,data_type,is_nullable,column_default FROM information_schema.columns
 WHERE table_schema='public' AND table_name IN ('protrade_boq_geometry','protrade_boq_geometry_cost_link') ORDER BY table_name,ordinal_position;
SELECT c.relname AS table_name,t.tgname,t.tgenabled FROM pg_trigger t JOIN pg_class c ON c.oid=t.tgrelid
 WHERE t.tgrelid IN ('public.protrade_boq_geometry'::regclass,'public.protrade_boq_geometry_cost_link'::regclass) AND NOT t.tgisinternal;
SELECT conname,contype,convalidated,pg_get_constraintdef(oid) FROM pg_constraint
 WHERE conrelid IN ('public.protrade_boq_geometry'::regclass,'public.protrade_boq_geometry_cost_link'::regclass) ORDER BY conname;
SELECT indexrelid::regclass,indisvalid,indisready FROM pg_index
 WHERE indrelid IN ('public.protrade_boq_geometry'::regclass,'public.protrade_boq_geometry_cost_link'::regclass);
SELECT count(*) AS invalid_geometry_ownership FROM public.protrade_boq_geometry g
 LEFT JOIN public.protrade_project_node n ON n.id=g.node_id AND n.project_id=g.project_id AND n.user_id=g.user_id WHERE n.id IS NULL;
SELECT count(*) AS invalid_cost_links FROM public.protrade_boq_geometry_cost_link l
 LEFT JOIN public.protrade_project_cost_item c ON c.id=l.cost_item_id AND c.project_id=l.project_id AND c.user_id=l.user_id
 LEFT JOIN public.protrade_boq_geometry g ON g.id=l.geometry_id AND g.project_id=l.project_id AND g.user_id=l.user_id WHERE c.id IS NULL OR g.id IS NULL;
COMMIT;
