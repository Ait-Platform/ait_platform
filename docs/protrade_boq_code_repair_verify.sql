-- Read-only post-repair verification; use the verified deployed service connection.
BEGIN READ ONLY;
SELECT current_database(),session_user,current_user,current_setting('role'),current_schema(),inet_server_port();
SELECT version_num FROM public.alembic_version ORDER BY version_num;
-- Must return zero rows after a successful repair; any issue requires review.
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

COMMIT;
