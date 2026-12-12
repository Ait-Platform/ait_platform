-- Manual Render data correction. First run the guarded command in read-only plan mode.
-- Uses the deployed service identity. Do not use SET ROLE to bypass a SQL-editor mismatch.
BEGIN;
SET LOCAL lock_timeout='10s';
SET LOCAL statement_timeout='120s';
DO $identity$
BEGIN
 IF (current_database(),session_user::text,current_user::text,current_setting('role'),current_schema()::text,current_setting('port'),inet_server_port())
 IS DISTINCT FROM ('ait_platform_db','aitplatformdb_retirement','ait_platform_db_user','ait_platform_db_user','public','5432',5432) THEN
 RAISE EXCEPTION 'Production identity mismatch; stop and review the connection'; END IF;
 IF to_regclass('public.protrade_boq_geometry') IS NULL THEN RAISE EXCEPTION 'Migration 027 is required'; END IF;
END $identity$;
-- Data-only repair. No financial values, IDs, Item Codes or schema definitions are rewritten.
LOCK TABLE public.alembic_version IN SHARE MODE;
SELECT id FROM public.mech_shops WHERE trade='boq' ORDER BY id FOR UPDATE;
LOCK TABLE public.protrade_project_activity,public.protrade_boq_items IN SHARE ROW EXCLUSIVE MODE;
LOCK TABLE public.protrade_project_cost_item,public.protrade_boq_geometry IN SHARE MODE;
CREATE TEMP TABLE boq_code_plan ON COMMIT DROP AS
WITH aliases(code,name,normal) AS (VALUES
('GEN-P01','Site establishment & facilities','site establishment facilities'),
('GEN-P02','Supervision & site management','supervision site management'),
('GEN-P03','Plant & equipment hire','plant equipment hire'),
('GEN-P04','Health, safety & compliance','health safety compliance'),
('GEN-P05','Waste removal & site clean-up','waste removal site clean up'),
('FND-F01','Trench excavation','trench excavation'),
('FND-F01','Trench excavation','excavate trenches'),
('FND-F01','Trench excavation','excavate foundations'),
('FND-F01','Trench excavation','foundation trench excavation'),
('FND-F02','Concrete strip foundations','concrete strip foundations'),
('FND-F02','Concrete strip foundations','strip foundation concrete'),
('FND-F02','Concrete strip foundations','strip footing concrete'),
('FND-F02','Concrete strip foundations','concrete strip footings'),
('FND-F02','Concrete strip foundations','foundation concrete'),
('FND-F02','Concrete strip foundations','place concrete'),
('FND-F03','Column bases','column bases'),
('FND-F03','Column bases','column base concrete'),
('FND-F03','Column bases','column foundations'),
('FND-F03','Column bases','isolated column bases'),
('FND-F04','Reinforcement','reinforcement'),
('FND-F04','Reinforcement','reinforcement steel'),
('FND-F04','Reinforcement','foundation reinforcement'),
('FND-F04','Reinforcement','foundation reinforcement steel'),
('FND-F05','Formwork','formwork'),
('FND-F05','Formwork','foundation formwork'),
('FND-F05','Formwork','shuttering'),
('FND-F06','Backfilling','backfilling'),
('FND-F06','Backfilling','backfill'),
('FND-F06','Backfilling','backfill around foundations'),
('FND-F06','Backfilling','foundation backfilling')), raw AS (
 SELECT a.id,a.project_id,a.component_id,a.user_id,p.shop_id,a.activity_code AS old_code,a.activity_name,a.category,a.unit,
 trim(regexp_replace(lower(trim(a.activity_name)),'[^a-z0-9]+',' ','g')) AS normal,
 CASE n.component_category WHEN 'foundation' THEN 'FND' WHEN 'earthworks' THEN 'EWK' WHEN 'column' THEN 'COL' WHEN 'beam' THEN 'BEM'
 WHEN 'slab' THEN 'SLB' WHEN 'retaining_wall' THEN 'RTW' WHEN 'roofing' THEN 'ROF' WHEN 'general' THEN 'GEN' ELSE (CASE regexp_replace(lower(trim(n.name)),'[^a-z0-9]+',' ','g') WHEN 'earthworks' THEN 'EWK' WHEN 'foundation footings' THEN 'FND' WHEN 'foundation' THEN 'FND' WHEN 'foundations' THEN 'FND' WHEN 'footings' THEN 'FND' WHEN 'columns' THEN 'COL' WHEN 'column' THEN 'COL' WHEN 'beams' THEN 'BEM' WHEN 'beam' THEN 'BEM' WHEN 'beams lintels' THEN 'BEM' WHEN 'floor slabs' THEN 'SLB' WHEN 'floor slab' THEN 'SLB' WHEN 'slabs floors' THEN 'SLB' WHEN 'slabs' THEN 'SLB' WHEN 'retaining walls' THEN 'RTW' WHEN 'retaining wall' THEN 'RTW' WHEN 'roofing' THEN 'ROF' WHEN 'roof level' THEN 'ROF' WHEN 'roofing ceilings' THEN 'ROF' WHEN 'general works' THEN 'GEN' WHEN 'general' THEN 'GEN' ELSE NULL END) END AS prefix
 FROM public.protrade_project_activity a JOIN public.protrade_project_boq p ON p.id=a.project_id AND p.user_id=a.user_id
 JOIN public.protrade_project_node n ON n.id=a.component_id AND n.project_id=a.project_id AND n.user_id=a.user_id
 JOIN public.mech_shops s ON s.id=p.shop_id AND s.user_id=p.user_id
 WHERE a.activity_code ~ '^BOQ-STD(-[0-9]+)?$' AND s.trade='boq'
), existing AS (
 SELECT p.shop_id,a.user_id,a.activity_code AS code,a.activity_name AS name FROM public.protrade_project_activity a JOIN public.protrade_project_boq p ON p.id=a.project_id AND p.user_id=a.user_id
 UNION ALL SELECT shop_id,user_id,code,description FROM public.protrade_boq_items WHERE activity_code IS NULL
), scoped AS (
 SELECT raw.*,CASE prefix WHEN 'FND' THEN 'F' WHEN 'EWK' THEN 'E' WHEN 'COL' THEN 'C' WHEN 'BEM' THEN 'B'
 WHEN 'SLB' THEN 'S' WHEN 'RTW' THEN 'R' WHEN 'ROF' THEN 'R' WHEN 'GEN' THEN 'P' END AS letter FROM raw
), numbered AS (
 SELECT r.*,dense_rank() OVER(PARTITION BY shop_id,user_id,prefix ORDER BY normal) AS number,
 COALESCE((SELECT max(substring(e.code FROM '[0-9]+$')::bigint) FROM existing e WHERE e.shop_id=r.shop_id AND e.user_id=r.user_id AND e.code ~ ('^'||r.prefix||'-'||r.letter||'[0-9]{2}$')),CASE WHEN r.prefix='GEN' THEN 5 ELSE 0 END) AS high
 FROM scoped r
), proposed AS (
 SELECT n.*,CASE WHEN prefix='FND' THEN (SELECT x.code FROM aliases x WHERE x.normal=n.normal AND x.code LIKE 'FND-%')
 WHEN prefix='GEN' AND EXISTS(SELECT 1 FROM aliases x WHERE x.normal=n.normal AND x.code LIKE 'GEN-%') THEN (SELECT x.code FROM aliases x WHERE x.normal=n.normal AND x.code LIKE 'GEN-%')
 WHEN prefix IS NOT NULL AND normal NOT IN ('','measured work allowance','general work','general service') THEN
 COALESCE((SELECT min(e.code) FROM existing e WHERE e.shop_id=n.shop_id AND e.user_id=n.user_id AND e.code ~ ('^'||n.prefix||'-'||n.letter||'[0-9]{2}$') AND regexp_replace(lower(trim(e.name)),'[^a-z0-9]+',' ','g')=n.normal),CASE WHEN high+number<=99 THEN prefix||'-'||letter||lpad((high+number)::text,2,'0') END) END AS new_code
 FROM numbered n
)
SELECT q.*,CASE WHEN new_code IS NULL THEN 'Unclassified component/activity description'
 WHEN EXISTS(SELECT 1 FROM existing e WHERE e.shop_id=q.shop_id AND e.user_id=q.user_id AND e.code=q.new_code
 AND CASE WHEN q.prefix='FND' THEN NOT EXISTS(SELECT 1 FROM aliases x WHERE x.normal=regexp_replace(lower(trim(e.name)),'[^a-z0-9]+',' ','g') AND x.code=q.new_code)
 ELSE regexp_replace(lower(trim(e.name)),'[^a-z0-9]+',' ','g')<>q.normal END) THEN 'Target code belongs to a different established definition'
 WHEN EXISTS(SELECT 1 FROM public.protrade_project_activity a WHERE a.project_id=q.project_id AND a.component_id=q.component_id AND a.user_id=q.user_id AND a.id<>q.id AND a.activity_code=q.new_code)
 OR EXISTS(SELECT 1 FROM proposed p WHERE p.id<>q.id AND p.project_id=q.project_id AND p.component_id=q.component_id AND p.new_code=q.new_code) THEN 'Duplicate target within component; records require review'
 ELSE NULL END AS issue FROM proposed q ORDER BY shop_id,id;
DO $preflight$
DECLARE problems text;
BEGIN
 SELECT string_agg(id::text||': '||issue,'; ') INTO problems FROM boq_code_plan WHERE issue IS NOT NULL;
 IF problems IS NOT NULL THEN RAISE EXCEPTION USING MESSAGE='Activity code repair stopped: '||problems; END IF;
END $preflight$;
CREATE TEMP TABLE boq_parent_plan ON COMMIT DROP AS
SELECT i.id,i.activity_code AS old_code,
 COALESCE((SELECT array_agg(DISTINCT q.new_code) FROM public.protrade_project_cost_item c JOIN boq_code_plan q ON q.id=c.activity_id AND q.user_id=c.user_id AND q.project_id=c.project_id
 WHERE c.price_list_source='boq:'||i.id::text AND q.user_id=i.user_id AND q.shop_id=i.shop_id),
 (SELECT array_agg(DISTINCT q.new_code) FROM boq_code_plan q WHERE q.user_id=i.user_id AND q.shop_id=i.shop_id AND q.old_code=i.activity_code)) AS targets
FROM public.protrade_boq_items i WHERE i.activity_code ~ '^BOQ-STD(-[0-9]+)?$'
AND EXISTS(SELECT 1 FROM boq_code_plan q WHERE q.user_id=i.user_id AND q.shop_id=i.shop_id AND q.old_code=i.activity_code);
DO $parents$
BEGIN
 IF EXISTS(SELECT 1 FROM boq_parent_plan WHERE cardinality(targets) IS DISTINCT FROM 1) THEN
   RAISE EXCEPTION 'Ambiguous Price List parent links; review before correcting activity codes';
 END IF;
END $parents$;
CREATE TEMP TABLE boq_unchanged_cost ON COMMIT DROP AS SELECT id,to_jsonb(c) AS original FROM public.protrade_project_cost_item c;
CREATE TEMP TABLE boq_unchanged_geometry ON COMMIT DROP AS SELECT id,to_jsonb(g) AS original FROM public.protrade_boq_geometry g;
CREATE TEMP TABLE boq_unchanged_prices ON COMMIT DROP AS SELECT id,to_jsonb(i) AS original FROM public.protrade_boq_items i;
CREATE TEMP TABLE boq_unchanged_activities ON COMMIT DROP AS SELECT id,to_jsonb(a) AS original FROM public.protrade_project_activity a;
CREATE TEMP TABLE boq_unchanged_heads ON COMMIT DROP AS SELECT version_num FROM public.alembic_version;
UPDATE public.protrade_project_activity a SET activity_code=q.new_code FROM boq_code_plan q WHERE a.id=q.id AND a.user_id=q.user_id AND a.project_id=q.project_id AND a.activity_code=q.old_code;
UPDATE public.protrade_boq_items i SET activity_code=q.targets[1] FROM boq_parent_plan q WHERE i.id=q.id AND i.activity_code=q.old_code;
INSERT INTO public.protrade_boq_items(user_id,shop_id,trade,code,description,unit,unit_id,quantity,created_at)
SELECT DISTINCT ON (q.user_id,q.shop_id,q.category,q.new_code,q.unit) q.user_id,q.shop_id,q.category,q.new_code,q.activity_name,q.unit,u.unit_id,1,CURRENT_TIMESTAMP
FROM boq_code_plan q LEFT JOIN (VALUES
('Each','UNIT-001'),
('m','UNIT-002'),
('m²','UNIT-003'),
('m³','UNIT-004'),
('Hour','UNIT-005'),
('Hours','UNIT-006'),
('Days','UNIT-007'),
('kg','UNIT-008'),
('t','UNIT-009'),
('Loads','UNIT-010'),
('Sum','UNIT-011'),
('Item','UNIT-012'),
('Bags','UNIT-013'),
('Litres','UNIT-014')) AS u(unit,unit_id) ON u.unit=q.unit
WHERE NOT EXISTS(SELECT 1 FROM public.protrade_boq_items i WHERE i.user_id=q.user_id AND i.shop_id=q.shop_id AND i.trade=q.category AND i.code=q.new_code AND i.unit=q.unit)
ORDER BY q.user_id,q.shop_id,q.category,q.new_code,q.unit,q.id;
DO $verify$
BEGIN
 IF EXISTS(SELECT 1 FROM boq_code_plan q LEFT JOIN public.protrade_project_activity a ON a.id=q.id AND a.activity_code=q.new_code WHERE a.id IS NULL)
 OR EXISTS(SELECT 1 FROM boq_parent_plan q JOIN public.protrade_boq_items i ON i.id=q.id WHERE i.activity_code IS DISTINCT FROM q.targets[1])
 OR EXISTS(SELECT 1 FROM boq_unchanged_cost b FULL JOIN public.protrade_project_cost_item c USING(id) WHERE b.original IS DISTINCT FROM to_jsonb(c))
 OR EXISTS(SELECT 1 FROM boq_unchanged_geometry b FULL JOIN public.protrade_boq_geometry g USING(id) WHERE b.original IS DISTINCT FROM to_jsonb(g))
 OR EXISTS(SELECT 1 FROM boq_unchanged_prices b LEFT JOIN public.protrade_boq_items i USING(id) LEFT JOIN boq_parent_plan q ON q.id=b.id WHERE (CASE WHEN q.id IS NULL THEN b.original ELSE b.original||jsonb_build_object('activity_code',q.targets[1]) END) IS DISTINCT FROM to_jsonb(i))
 OR EXISTS(SELECT 1 FROM boq_unchanged_activities b FULL JOIN public.protrade_project_activity a USING(id) LEFT JOIN boq_code_plan q ON q.id=b.id WHERE (CASE WHEN q.id IS NULL THEN b.original ELSE b.original||jsonb_build_object('activity_code',q.new_code) END) IS DISTINCT FROM to_jsonb(a))
 OR EXISTS((SELECT version_num FROM boq_unchanged_heads EXCEPT SELECT version_num FROM public.alembic_version) UNION ALL (SELECT version_num FROM public.alembic_version EXCEPT SELECT version_num FROM boq_unchanged_heads)) THEN
   RAISE EXCEPTION 'Code repair verification failed: rollback required';
 END IF;
END $verify$;
SELECT id,shop_id,old_code,new_code,activity_name FROM boq_code_plan ORDER BY shop_id,id;

COMMIT;
