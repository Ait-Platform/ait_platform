"""Code convention and transactional data-only repair on guarded local PostgreSQL."""
import ast
import hashlib
import os
from pathlib import Path
import re
import runpy
from unittest.mock import patch
import unittest
from dotenv import dotenv_values
import sqlalchemy as sa
from sqlalchemy.engine import make_url
from sqlalchemy.pool import NullPool

ROOT=Path(__file__).resolve().parents[1]


class CodeConventionTests(unittest.TestCase):
    def test_complete_prefixes_and_fixed_foundation_sequence(self):
        ns=dict(re=re,text=sa.text,UNIT_IDS={})
        for node in ast.parse((ROOT/'app/program_mechanic/boq_activity_codes.py').read_text()).body:
            if isinstance(node,(ast.Assign,ast.FunctionDef)):exec(compile(ast.Module(body=[node],type_ignores=[]),'coding_rules','exec'),ns)
        self.assertEqual({k:ns['COMPONENT_PREFIXES'][k] for k in ('earthworks','foundation','column','beam','slab','retaining_wall','roofing')},
                         dict(earthworks='EWK',foundation='FND',column='COL',beam='BEM',slab='SLB',retaining_wall='RTW',roofing='ROF'))
        names=['Trench excavation','Concrete strip foundations','Column bases','Reinforcement','Formwork','Backfilling']
        for number,name in enumerate(names,1):self.assertEqual(ns['foundation_activity_code'](name),f'FND-{number:03d}')
        self.assertIsNone(ns['foundation_activity_code']('Measured work allowance'))
        plan=(ROOT/'scripts/sql/protrade_boq_code_plan.sql').read_text()
        for code,(_,aliases) in ns['FOUNDATION_ACTIVITIES'].items():
            for alias in aliases:self.assertIn("'"+code+"'",plan);self.assertIn("'"+alias+"'",plan)

    def setUp(self):
        self.url=make_url(os.environ.get('PM_LEASE_TEST_DATABASE_URL') or dotenv_values(ROOT/'.env')['DATABASE_URL'])
        self.assertIn(self.url.host,('localhost','127.0.0.1'));self.assertEqual(self.url.database,'ait_local_db')

    def database(self):
        engine=sa.create_engine(self.url,poolclass=NullPool);conn=engine.connect()
        self.addCleanup(engine.dispose);self.addCleanup(conn.close)
        self.assertEqual(conn.exec_driver_sql('SELECT current_database()').scalar(),'ait_local_db')
        conn.exec_driver_sql('CREATE TEMP TABLE code_test_seed(id integer)')
        schema=conn.exec_driver_sql('SELECT pg_my_temp_schema()::regnamespace::text').scalar();conn.exec_driver_sql('SET search_path TO '+schema)
        conn.exec_driver_sql('CREATE TABLE mech_shops(id integer,user_id integer,trade text)')
        conn.exec_driver_sql('CREATE TABLE protrade_project_boq(id integer,user_id integer,shop_id integer)')
        conn.exec_driver_sql('CREATE TABLE protrade_project_node(id integer,project_id integer,user_id integer,component_category text,name text)')
        conn.exec_driver_sql('CREATE TABLE protrade_project_activity(id integer PRIMARY KEY,project_id integer,component_id integer,user_id integer,activity_code text,activity_name text,category text,unit text)')
        conn.exec_driver_sql('CREATE TABLE protrade_boq_items(id serial PRIMARY KEY,user_id integer,shop_id integer,trade text,code text,description text,unit text,activity_code text,unit_id text,quantity numeric,combined_rate numeric,material_rate numeric,labour_rate numeric,created_at timestamp,UNIQUE(shop_id,trade,code,unit))')
        conn.exec_driver_sql('CREATE TABLE protrade_project_cost_item(id integer PRIMARY KEY,project_id integer,user_id integer,activity_id integer,price_list_source text,manual_quantity numeric,combined_rate numeric)')
        conn.exec_driver_sql('CREATE TABLE protrade_boq_geometry(id integer PRIMARY KEY,data jsonb)')
        conn.exec_driver_sql('CREATE TABLE alembic_version(version_num varchar(64) PRIMARY KEY)')
        conn.exec_driver_sql("INSERT INTO mech_shops VALUES(11,1,'boq'),(12,2,'boq'),(13,3,'plumbing'); INSERT INTO protrade_project_boq VALUES(21,1,11),(22,2,12),(23,3,13); INSERT INTO protrade_project_node VALUES(41,21,1,'foundation','Footings'),(42,21,1,'foundation','Footings'),(43,21,1,'general','General'),(44,22,2,'beam','Beams'),(45,23,3,'foundation','Footings')")
        conn.exec_driver_sql("INSERT INTO protrade_project_activity VALUES(1,21,41,1,'BOQ-STD-001','Concrete strip foundations','boq','m³'),(2,21,42,1,'BOQ-STD-002','Trench excavation','boq','m³'),(3,21,43,1,'GEN-P03','TLB hire','boq','Hours'),(4,22,44,2,'BOQ-STD-001','Beam concrete','boq','m³'),(5,23,45,3,'BOQ-STD-001','Concrete strip foundations','boq','m³')")
        conn.exec_driver_sql("INSERT INTO protrade_boq_items(user_id,shop_id,trade,code,description,unit,activity_code,quantity,combined_rate) VALUES(1,11,'boq','BOQ-STD-001','Concrete strip foundations','m³',NULL,1,100),(1,11,'boq','BOQ-STD-001-001','Concrete 25MPa','m³','BOQ-STD-001',1,125),(1,11,'boq','GEN-P03','TLB hire','Hours',NULL,1,250)")
        conn.exec_driver_sql("INSERT INTO protrade_project_cost_item VALUES(201,21,1,1,'boq:2',1.5351,125); INSERT INTO protrade_boq_geometry VALUES(7,'{\"footprint\":{\"activities\":{\"1\":{\"dimensions\":{\"AB\":{\"width_mm\":600}}}}}}'); INSERT INTO alembic_version VALUES('protrade_geometry_027'),('unrelated_head')")
        conn.commit()
        def local(path):return (ROOT/path).read_text(encoding='utf-8').replace('public.',schema+'.')
        return conn,local

    def test_complete_repair_preserves_ids_measurements_prices_costs_heads_and_reruns(self):
        conn,local=self.database()
        plan=conn.exec_driver_sql(local('scripts/sql/protrade_boq_code_plan.sql')).mappings().all()
        self.assertEqual({r['id']:r['new_code'] for r in plan},{1:'FND-002',2:'FND-001',4:'BEM-001'});self.assertTrue(all(r['issue'] is None for r in plan))
        original=conn.exec_driver_sql('SELECT to_jsonb(c) FROM protrade_project_cost_item c').scalar()
        geometry=conn.exec_driver_sql('SELECT data FROM protrade_boq_geometry').scalar()
        conn.exec_driver_sql(local('scripts/sql/protrade_boq_code_repair.sql'));conn.commit()
        self.assertEqual(dict(conn.exec_driver_sql('SELECT id,activity_code FROM protrade_project_activity').all()),{1:'FND-002',2:'FND-001',3:'GEN-P03',4:'BEM-001',5:'BOQ-STD-001'})
        self.assertEqual(conn.exec_driver_sql('SELECT to_jsonb(c) FROM protrade_project_cost_item c').scalar(),original)
        self.assertEqual(conn.exec_driver_sql('SELECT data FROM protrade_boq_geometry').scalar(),geometry)
        self.assertEqual(conn.exec_driver_sql('SELECT code,activity_code,combined_rate FROM protrade_boq_items WHERE id=2').one(),('BOQ-STD-001-001','FND-002',125))
        self.assertEqual(set(conn.exec_driver_sql('SELECT version_num FROM alembic_version').scalars()),{'protrade_geometry_027','unrelated_head'})
        before=conn.exec_driver_sql('SELECT count(*) FROM protrade_boq_items').scalar()
        conn.exec_driver_sql(local('scripts/sql/protrade_boq_code_repair.sql'));conn.commit()
        self.assertEqual(conn.exec_driver_sql('SELECT count(*) FROM protrade_boq_items').scalar(),before)
        self.assertEqual(conn.exec_driver_sql(local('scripts/sql/protrade_boq_code_plan.sql')).all(),[])

    def test_collisions_ambiguous_descriptions_and_parents_roll_back_without_merging(self):
        conn,local=self.database()
        faults=["INSERT INTO protrade_project_activity VALUES(9,21,41,1,'FND-002','Backfilling','boq','m³')",
                "UPDATE protrade_project_activity SET activity_name='Measured work allowance' WHERE id=1",
                "INSERT INTO protrade_project_activity VALUES(9,21,41,1,'BOQ-STD-003','Concrete strip foundations','boq','m³')",
                "UPDATE protrade_project_activity SET activity_code='BOQ-STD-001' WHERE id=2; INSERT INTO protrade_boq_items(user_id,shop_id,trade,code,description,unit,activity_code) VALUES(1,11,'boq','orphan','Unknown rate','m³','BOQ-STD-001')"]
        for fault in faults:
            with self.subTest(fault=fault):
                sp=conn.begin_nested()
                try:
                    conn.exec_driver_sql(fault)
                    with self.assertRaises(sa.exc.DBAPIError):conn.exec_driver_sql(local('scripts/sql/protrade_boq_code_repair.sql'))
                finally:sp.rollback()
                self.assertEqual(conn.exec_driver_sql('SELECT activity_code FROM protrade_project_activity WHERE id=1').scalar(),'BOQ-STD-001')
                self.assertEqual(conn.exec_driver_sql('SELECT count(*) FROM protrade_project_cost_item').scalar(),1)

    def test_render_sql_matches_reviewed_source_and_production_wrapper_rejects_local_url(self):
        self.assertIn((ROOT/'scripts/sql/protrade_boq_code_repair.sql').read_text(),(ROOT/'docs/protrade_boq_code_repair_render.sql').read_text())
        wrapper=runpy.run_path(str(ROOT/'scripts/protrade_boq_code_repair.py'))
        self.assertTrue(wrapper['SOURCE_HASHES'])
        for path,digest in wrapper['SOURCE_HASHES'].items():self.assertEqual(hashlib.sha256((ROOT/path).read_text(encoding='utf-8-sig').encode()).hexdigest(),digest)
        import sys
        with patch.dict(os.environ,DATABASE_URL='postgresql://test@localhost/ait_local_db'),patch.object(sys,'argv',['repair']),patch.object(sa,'create_engine') as connect,patch('builtins.print'):
            with self.assertRaises(SystemExit):wrapper['main']()
            connect.assert_not_called()


if __name__=='__main__':unittest.main()
