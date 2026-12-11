-- Separate read-only verification after a successful commit.
BEGIN READ ONLY;
-- Canonical 027 constraint verification, shared by the Render wrapper and manual SQL.
-- PostgreSQL 18 catalogues NOT NULL as contype='n'; PostgreSQL 17 uses attnotnull.
DO $geometry_constraints$
DECLARE mismatch text;
BEGIN
 WITH expected(table_name,constraint_name,kind,definition) AS (VALUES
 ('protrade_boq_geometry','ck_boq_geometry_self','c','CHECK ((inherits_id IS DISTINCT FROM id))'),
 ('protrade_boq_geometry','protrade_boq_geometry_data_check','c','CHECK ((jsonb_typeof(data) = ''object''::text))'),
 ('protrade_boq_geometry','protrade_boq_geometry_inherits_id_fkey','f','FOREIGN KEY (inherits_id) REFERENCES protrade_boq_geometry(id) ON DELETE RESTRICT'),
 ('protrade_boq_geometry','protrade_boq_geometry_label_check','c','CHECK ((length(TRIM(BOTH FROM label)) > 0))'),
 ('protrade_boq_geometry','protrade_boq_geometry_node_id_fkey','f','FOREIGN KEY (node_id) REFERENCES protrade_project_node(id) ON DELETE CASCADE'),
 ('protrade_boq_geometry','protrade_boq_geometry_pkey','p','PRIMARY KEY (id)'),
 ('protrade_boq_geometry','protrade_boq_geometry_project_id_fkey','f','FOREIGN KEY (project_id) REFERENCES protrade_project_boq(id) ON DELETE CASCADE'),
 ('protrade_boq_geometry','protrade_boq_geometry_revision_check','c','CHECK ((revision > 0))'),
 ('protrade_boq_geometry','protrade_boq_geometry_user_id_fkey','f','FOREIGN KEY (user_id) REFERENCES "user"(id) ON DELETE CASCADE'),
 ('protrade_boq_geometry','uq_boq_geometry_node_structure','u','UNIQUE (project_id, node_id, structural_id)'),
 ('protrade_boq_geometry_cost_link','protrade_boq_geometry_cost_link_basis_check','c','CHECK (((basis)::text = ANY ((ARRAY[''gross''::character varying, ''net''::character varying])::text[])))'),
 ('protrade_boq_geometry_cost_link','protrade_boq_geometry_cost_link_cost_item_id_fkey','f','FOREIGN KEY (cost_item_id) REFERENCES protrade_project_cost_item(id) ON DELETE CASCADE'),
 ('protrade_boq_geometry_cost_link','protrade_boq_geometry_cost_link_geometry_id_fkey','f','FOREIGN KEY (geometry_id) REFERENCES protrade_boq_geometry(id) ON DELETE RESTRICT'),
 ('protrade_boq_geometry_cost_link','protrade_boq_geometry_cost_link_pkey','p','PRIMARY KEY (cost_item_id)'),
 ('protrade_boq_geometry_cost_link','protrade_boq_geometry_cost_link_project_id_fkey','f','FOREIGN KEY (project_id) REFERENCES protrade_project_boq(id) ON DELETE CASCADE'),
 ('protrade_boq_geometry_cost_link','protrade_boq_geometry_cost_link_user_id_fkey','f','FOREIGN KEY (user_id) REFERENCES "user"(id) ON DELETE CASCADE')
 ), actual AS (
 SELECT r.relname::text AS table_name,c.conname::text AS constraint_name,c.contype::text AS kind,
        pg_get_constraintdef(c.oid) AS definition,c.convalidated,c.condeferrable,c.condeferred,
        COALESCE((to_jsonb(c)->>'conenforced')::boolean,true) AS enforced
 FROM pg_constraint c JOIN pg_class r ON r.oid=c.conrelid
 WHERE c.conrelid IN ('public.protrade_boq_geometry'::regclass,'public.protrade_boq_geometry_cost_link'::regclass) AND c.contype<>'n'
 )
 SELECT string_agg(COALESCE(e.table_name,a.table_name)||'.'||COALESCE(e.constraint_name,a.constraint_name),', ' ORDER BY COALESCE(e.table_name,a.table_name),COALESCE(e.constraint_name,a.constraint_name)) INTO mismatch
 FROM expected e FULL JOIN actual a USING(table_name,constraint_name)
 WHERE e.definition IS DISTINCT FROM a.definition OR e.kind IS DISTINCT FROM a.kind
    OR a.convalidated IS DISTINCT FROM true OR a.enforced IS DISTINCT FROM true
    OR a.condeferrable IS DISTINCT FROM false OR a.condeferred IS DISTINCT FROM false;
 IF mismatch IS NOT NULL THEN
   RAISE EXCEPTION USING MESSAGE='Geometry constraint definitions missing or different: '||mismatch;
 END IF;

 WITH expected(table_name,column_name,required) AS (VALUES
 ('protrade_boq_geometry','id',true),('protrade_boq_geometry','project_id',true),
 ('protrade_boq_geometry','user_id',true),('protrade_boq_geometry','node_id',true),
 ('protrade_boq_geometry','structural_id',true),('protrade_boq_geometry','inherits_id',false),
 ('protrade_boq_geometry','label',true),('protrade_boq_geometry','data',true),
 ('protrade_boq_geometry','revision',true),('protrade_boq_geometry','created_at',true),
 ('protrade_boq_geometry','updated_at',true),
 ('protrade_boq_geometry_cost_link','cost_item_id',true),('protrade_boq_geometry_cost_link','project_id',true),
 ('protrade_boq_geometry_cost_link','user_id',true),('protrade_boq_geometry_cost_link','geometry_id',true),
 ('protrade_boq_geometry_cost_link','basis',true)
 ), actual AS (
 SELECT r.relname::text AS table_name,a.attname::text AS column_name,a.attnotnull AS required
 FROM pg_attribute a JOIN pg_class r ON r.oid=a.attrelid
 WHERE a.attrelid IN ('public.protrade_boq_geometry'::regclass,'public.protrade_boq_geometry_cost_link'::regclass) AND a.attnum>0 AND NOT a.attisdropped
 )
 SELECT string_agg(COALESCE(e.table_name,a.table_name)||'.'||COALESCE(e.column_name,a.column_name),', ') INTO mismatch
 FROM expected e FULL JOIN actual a USING(table_name,column_name)
 WHERE e.required IS DISTINCT FROM a.required;
 IF mismatch IS NOT NULL THEN
   RAISE EXCEPTION USING MESSAGE='Geometry column nullability missing or different: '||mismatch;
 END IF;

 -- Validate all entries, including PostgreSQL 18 NOT NULL entries, without a
 -- version-dependent blanket catalogue count. Check enforcement where supported.
 IF EXISTS(SELECT 1 FROM pg_constraint c WHERE c.conrelid IN ('public.protrade_boq_geometry'::regclass,'public.protrade_boq_geometry_cost_link'::regclass)
           AND (NOT c.convalidated OR NOT COALESCE((to_jsonb(c)->>'conenforced')::boolean,true))) THEN
   RAISE EXCEPTION 'Geometry constraint is unvalidated or unenforced';
 END IF;
 IF current_setting('server_version_num')::integer >= 180000 THEN
   WITH expected AS (
     SELECT a.attrelid,a.attnum FROM pg_attribute a
     WHERE a.attrelid IN ('public.protrade_boq_geometry'::regclass,'public.protrade_boq_geometry_cost_link'::regclass)
       AND a.attnum>0 AND NOT a.attisdropped AND a.attnotnull
   ), actual AS (
     SELECT c.conrelid AS attrelid,c.conkey[1] AS attnum FROM pg_constraint c
     WHERE c.conrelid IN ('public.protrade_boq_geometry'::regclass,'public.protrade_boq_geometry_cost_link'::regclass) AND c.contype='n'
   ), differences AS (
     (SELECT * FROM expected EXCEPT ALL SELECT * FROM actual)
     UNION ALL (SELECT * FROM actual EXCEPT ALL SELECT * FROM expected)
   ) SELECT string_agg(attrelid::regclass::text||'.'||attnum::text,', ') INTO mismatch FROM differences;
   IF mismatch IS NOT NULL OR EXISTS(
      SELECT 1 FROM pg_constraint c WHERE c.conrelid IN ('public.protrade_boq_geometry'::regclass,'public.protrade_boq_geometry_cost_link'::regclass)
      AND c.contype='n' AND (cardinality(c.conkey)<>1 OR c.condeferrable OR c.condeferred)) THEN
     RAISE EXCEPTION USING MESSAGE='Geometry NOT NULL catalogue entries missing or different: '||COALESCE(mismatch,'invalid NOT NULL definition');
   END IF;
 END IF;
END $geometry_constraints$;

SELECT current_database(),session_user,current_user,current_setting('role'),current_schema(),inet_server_port();
SELECT version_num FROM public.alembic_version ORDER BY version_num;
SELECT table_name,column_name,data_type,is_nullable,column_default FROM information_schema.columns
 WHERE table_schema='public' AND table_name IN ('protrade_boq_geometry','protrade_boq_geometry_cost_link') ORDER BY table_name,ordinal_position;
SELECT c.relname AS table_name,t.tgname,t.tgenabled FROM pg_trigger t JOIN pg_class c ON c.oid=t.tgrelid
 WHERE t.tgrelid IN ('public.protrade_boq_geometry'::regclass,'public.protrade_boq_geometry_cost_link'::regclass) AND NOT t.tgisinternal;
SELECT conname,contype,convalidated,COALESCE((to_jsonb(pg_constraint)->>'conenforced')::boolean,true) AS enforced,pg_get_constraintdef(oid) FROM pg_constraint
 WHERE conrelid IN ('public.protrade_boq_geometry'::regclass,'public.protrade_boq_geometry_cost_link'::regclass) ORDER BY conname;
SELECT indexrelid::regclass,indisvalid,indisready FROM pg_index
 WHERE indrelid IN ('public.protrade_boq_geometry'::regclass,'public.protrade_boq_geometry_cost_link'::regclass);
SELECT count(*) AS invalid_geometry_ownership FROM public.protrade_boq_geometry g
 LEFT JOIN public.protrade_project_node n ON n.id=g.node_id AND n.project_id=g.project_id AND n.user_id=g.user_id WHERE n.id IS NULL;
SELECT count(*) AS invalid_cost_links FROM public.protrade_boq_geometry_cost_link l
 LEFT JOIN public.protrade_project_cost_item c ON c.id=l.cost_item_id AND c.project_id=l.project_id AND c.user_id=l.user_id
 LEFT JOIN public.protrade_boq_geometry g ON g.id=l.geometry_id AND g.project_id=l.project_id AND g.user_id=l.user_id WHERE c.id IS NULL OR g.id IS NULL;
SELECT conrelid::regclass AS table_name,contype,count(*) FROM pg_constraint WHERE conrelid IN ('public.protrade_boq_geometry'::regclass,'public.protrade_boq_geometry_cost_link'::regclass) GROUP BY conrelid,contype ORDER BY conrelid,contype;
SELECT attrelid::regclass AS table_name,attname,attnotnull FROM pg_attribute WHERE attrelid IN ('public.protrade_boq_geometry'::regclass,'public.protrade_boq_geometry_cost_link'::regclass) AND attnum>0 AND NOT attisdropped ORDER BY attrelid,attnum;
COMMIT;
