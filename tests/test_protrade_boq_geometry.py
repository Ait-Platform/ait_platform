"""Focused shared-engine and local PostgreSQL migration checks; no production access."""
from pathlib import Path
from types import SimpleNamespace
from decimal import Decimal
import json
import ast
import os
import runpy
import unittest
import uuid
from dotenv import dotenv_values
from sqlalchemy import create_engine, text
from sqlalchemy.engine import make_url
from sqlalchemy.pool import NullPool
from alembic.migration import MigrationContext
from alembic.operations import Operations

ROOT=Path(__file__).resolve().parents[1]
ENGINE=runpy.run_path(str(ROOT/'app/program_mechanic/boq_measurement_engine.py'))
evaluate=ENGINE['evaluate_geometry']


def record(key=1, parent=None, sections=None, **data):
    return dict(id=key,project_id=1,user_id=1,node_id=key,structural_id='shared',inherits_id=parent,
                data=dict(sections=sections if sections is not None else [dict(id='A',shape='rectangle',length_mm='3000',width_mm='2000',height_mm='100')],**data))


class GeometryEngineTests(unittest.TestCase):
    def test_component_extension_requires_explicit_specifications(self):
        engine=runpy.run_path(str(ROOT/'app/program_mechanic/boq_measurement_engine.py'))
        self.assertEqual(engine['calculate_component']('Beams',{})['quantities'],{})
        engine['register_component_calculator']('Beams',lambda geometry,spec:dict(quantities={'test':spec['explicit']},warnings=[]),('explicit',))
        self.assertTrue(engine['calculate_component']('Beams',{})['warnings'])
        self.assertEqual(engine['calculate_component']('Beams',{},dict(explicit=7))['quantities'],{'test':7})

    def test_mm_precision_gross_overlap_net_and_far_independence(self):
        sections=[dict(id='A',length_mm='3000.123456',width_mm='2000',height_mm='100',classification='garage'),
                  dict(id='O',operation='overlap',length_mm='1000',width_mm='1000',height_mm='100')]
        result=evaluate([record(sections=sections,overlap_reviewed=True,far_exclusions=['garage'])])[1]
        self.assertEqual(result['gross']['area'],Decimal('6.000246912'))
        self.assertEqual(result['overlap']['area'],Decimal(1))
        self.assertEqual(result['net']['area'],Decimal('5.000246912'))
        self.assertEqual(result['gross']['volume'],Decimal('0.6000246912'))
        self.assertEqual(result['far_area'],0)

    def test_inheritance_modification_addition_deduction_and_live_recalculation(self):
        base=record(overlap_reviewed=True)
        child=record(2,1,[dict(id='M',operation='modify',target='A',length_mm='4000',width_mm='2000',height_mm='100'),
                          dict(id='B',length_mm='1000',width_mm='1000',height_mm='100'),
                          dict(id='D',operation='deduct',length_mm='500',width_mm='1000',height_mm='100')],overlap_reviewed=True)
        result=evaluate([base,child])
        self.assertEqual(result[1]['gross']['area'],6)
        self.assertEqual(result[2]['gross']['area'],9)
        self.assertEqual(result[2]['net']['area'],Decimal('8.5'))
        self.assertEqual(result[2]['sections'][0]['id'],'A')
        inherited=record(3,1,[],overlap_reviewed=True)
        base['data']['sections'][0]['length_mm']='5000'
        self.assertEqual(evaluate([base,inherited])[3]['gross']['area'],10)

    def test_missing_dimensions_overlap_review_and_height_consistency(self):
        row=record(sections=[dict(id='A',length_mm='3000',width_mm='',height_reference='underside_slab')],heights=dict(floor_to_floor='2800',underside_slab='3000'))
        result=evaluate([row])[1]
        self.assertIsNone(result['gross']['area']);self.assertIsNone(result['net']['linear'])
        self.assertTrue(any('exceeds' in w for w in result['warnings']))
        self.assertTrue(any('incomplete' in w for w in result['warnings']))

    def test_shapes_and_explicit_height_reference(self):
        row=record(sections=[dict(id='T',shape='triangle',length_mm='3000',width_mm='4000',height_reference='underside_beam')],heights=dict(underside_beam='2000'),overlap_reviewed=True)
        result=evaluate([row])[1]
        self.assertEqual(result['gross'],dict(linear=12,area=6,volume=12))
        line=evaluate([record(sections=[dict(id='L',shape='line',length_mm='1250.25')])])[1]
        self.assertEqual(line['gross']['linear'],Decimal('1.25025'));self.assertIsNone(line['gross']['area'])

    def test_cycles_duplicates_invalid_numbers_and_negative_net(self):
        with self.assertRaises(ValueError):evaluate([record(1,2),record(2,1)])
        with self.assertRaises(ValueError):evaluate([record(sections=[dict(id='A'),dict(id='A')])])
        for value in ('NaN','Infinity','-1'):
            with self.subTest(value=value),self.assertRaises(ValueError):ENGINE['number'](value)
        row=record(sections=[dict(id='A',length_mm=1,width_mm=1),dict(id='D',operation='deduct',length_mm=2,width_mm=2)],overlap_reviewed=True)
        self.assertIsNone(evaluate([row])[1]['net']['area'])

    def test_local_postgres_actual_migration_guards_and_rollback(self):
        url=make_url(os.environ.get('PM_LEASE_TEST_DATABASE_URL') or dotenv_values(ROOT/'.env').get('DATABASE_URL'))
        self.assertIn(url.host,('localhost','127.0.0.1'));self.assertEqual(url.database,'ait_local_db')
        engine=create_engine(url,poolclass=NullPool)
        schema='test_boq_geometry_'+uuid.uuid4().hex
        try:
            with engine.connect() as conn:
                self.assertEqual(conn.exec_driver_sql('SELECT current_database()').scalar(),'ait_local_db')
                conn.exec_driver_sql('CREATE TEMP TABLE geometry_test_bootstrap(id integer)')
                schema=conn.exec_driver_sql('SELECT pg_my_temp_schema()::regnamespace::text').scalar()
                conn.exec_driver_sql('SET LOCAL search_path TO '+schema)
                conn.exec_driver_sql('CREATE TABLE "user"(id integer PRIMARY KEY)')
                conn.exec_driver_sql('CREATE TABLE protrade_project_boq(id integer PRIMARY KEY,user_id integer,shop_id integer,updated_at timestamp)')
                conn.exec_driver_sql('CREATE TABLE protrade_project_node(id integer PRIMARY KEY,project_id integer,user_id integer,parent_id integer,name text,node_type text)')
                conn.exec_driver_sql('CREATE TABLE protrade_project_cost_item(id integer PRIMARY KEY,project_id integer,user_id integer,component_id integer,unit text)')
                conn.exec_driver_sql("INSERT INTO \"user\" VALUES(1),(2); INSERT INTO protrade_project_boq(id,user_id,shop_id) VALUES(1,1,11),(2,1,12),(3,2,13); INSERT INTO protrade_project_node VALUES(1,1,1,NULL,'Level 1','level'),(2,1,1,1,'Slab','component'),(3,2,1,NULL,'Other shop','level'); INSERT INTO protrade_project_cost_item VALUES(1,1,1,2,'m²'),(2,2,1,3,'m²')")
                migration=runpy.run_path(str(ROOT/'migrations/versions/protrade_geometry_027.py'))
                # PostgreSQL deliberately excludes pg_temp from function lookup.
                # Qualify only trigger function names for this temporary-schema rehearsal.
                def execute_schema(sql):
                    for name in ('protrade_boq_geometry_guard','protrade_boq_geometry_link_guard'):
                        sql=sql.replace(name+'()',schema+'.'+name+'()')
                    return conn.exec_driver_sql(sql)
                adapter=SimpleNamespace(execution_options=lambda **kw:SimpleNamespace(exec_driver_sql=execute_schema))
                migration['upgrade'].__globals__['op']=SimpleNamespace(get_bind=lambda:adapter)
                migration['upgrade']()
                sid=str(uuid.uuid4())
                params=dict(sid=sid,data=json.dumps(record()['data']))
                gid=conn.execute(text("INSERT INTO protrade_boq_geometry(project_id,user_id,node_id,structural_id,label,data) VALUES(1,1,1,CAST(:sid AS uuid),'Slab',CAST(:data AS jsonb)) RETURNING id"),params).scalar()
                conn.execute(text('INSERT INTO protrade_boq_geometry_cost_link VALUES(1,1,1,:gid,\'gross\')'),dict(gid=gid))
                for sql in ("INSERT INTO protrade_boq_geometry_cost_link VALUES(2,2,1,:gid,'gross')", "UPDATE protrade_boq_geometry SET node_id=2 WHERE id=:gid", "INSERT INTO protrade_boq_geometry(project_id,user_id,node_id,structural_id,label) VALUES(1,1,3,CAST(:sid AS uuid),'Wrong shop')"):
                    with self.subTest(sql=sql):
                        savepoint=conn.begin_nested()
                        with self.assertRaises(Exception):conn.execute(text(sql),dict(gid=gid,sid=sid))
                        savepoint.rollback()
                self.assertEqual(conn.exec_driver_sql('SELECT count(*) FROM protrade_boq_geometry').scalar(),1)
                self.assertEqual(conn.exec_driver_sql('SELECT count(*) FROM protrade_project_cost_item').scalar(),2)
                # Execute actual persistence helpers without importing the application factory.
                from flask import Flask, abort
                ns=dict(Decimal=Decimal,text=text,json=json,evaluate_geometry=evaluate,UNIT_METRIC=ENGINE['UNIT_METRIC'],COMPONENT_SCOPE=ENGINE['COMPONENT_SCOPE'],abort=abort)
                tree=ast.parse((ROOT/'app/program_mechanic/boq_geometry.py').read_text(encoding='utf-8'))
                for fn in tree.body:
                    if isinstance(fn,ast.FunctionDef) and fn.name!='register_routes':
                        exec(compile(ast.Module(body=[fn],type_ignores=[]),'actual_geometry_service','exec'),ns)
                with Flask(__name__).app_context():
                    costs=[dict(id=1,unit='m²'),dict(id=99,unit='Hours',manual_quantity=7)]
                    ns['apply_links'](conn,1,1,costs)
                    self.assertEqual(costs[0]['geometry_quantity'],6)
                    self.assertNotIn('geometry_id',costs[1])
                    self.assertEqual(ns['load_geometry'](conn,2,1),{})
                    self.assertEqual(ns['load_geometry'](conn,1,2),{})
                    ns['bind_cost'](conn,1,1,2,1,dict(geometry_id=str(gid),geometry_basis='net'))
                    costs=[dict(id=1,unit='m²')];ns['apply_links'](conn,1,1,costs)
                    self.assertIsNone(costs[0]['geometry_quantity'])  # Review not confirmed.
                    updated=record(overlap_reviewed=True)['data'];updated['sections'][0]['length_mm']='4000'
                    conn.execute(text('UPDATE protrade_boq_geometry SET data=CAST(:d AS jsonb) WHERE id=:gid'),dict(d=json.dumps(updated),gid=gid))
                    costs=[dict(id=1,unit='m²')];ns['apply_links'](conn,1,1,costs)
                    self.assertEqual(costs[0]['geometry_quantity'],8)
                    with self.assertRaises(Exception) as denied:
                        ns['bind_cost'](conn,2,1,3,2,dict(geometry_id=str(gid)))
                    self.assertEqual(denied.exception.code,400)
                    ns['bind_cost'](conn,1,1,2,1,dict(geometry_id=''))
                    self.assertEqual(conn.exec_driver_sql('SELECT count(*) FROM protrade_boq_geometry_cost_link').scalar(),0)
                # Actual save route: ownership, optimistic revision and inherited identities.
                from flask import Blueprint,request,redirect,url_for,flash
                app=Flask(__name__);app.secret_key='isolated'
                ns.update(db=SimpleNamespace(session=SimpleNamespace(execute=conn.execute,commit=lambda:None,rollback=lambda:None)),
                          uuid=uuid,current_user=SimpleNamespace(id=1),login_required=lambda fn:fn,
                          request=request,redirect=redirect,url_for=url_for,flash=flash,validate_data=ENGINE['validate_data'])
                register=next(fn for fn in tree.body if isinstance(fn,ast.FunctionDef) and fn.name=='register_routes')
                exec(compile(ast.Module(body=[register],type_ignores=[]),'actual_geometry_routes','exec'),ns)
                bp=Blueprint('mechanic_bp',__name__);ns['register_routes'](bp)
                bp.add_url_rule('/hub','project_boq_hub',lambda:'hub');app.register_blueprint(bp)
                client=app.test_client();path='/mechanic/project-boq/1/geometry/save'
                values=dict(geometry_id=gid,node_id=1,label='Updated',revision=0,geometry_data=json.dumps(updated))
                self.assertEqual(client.post(path,data=values).status_code,409)
                values['revision']=1;saved_response=client.post(path,data=values);self.assertEqual(saved_response.status_code,302)
                self.assertIn('geometry_id='+str(gid),saved_response.headers['Location'])
                self.assertEqual(conn.exec_driver_sql('SELECT revision FROM protrade_boq_geometry').scalar(),2)
                self.assertEqual(client.post('/mechanic/project-boq/3/geometry/save',data=values).status_code,404)
                inherited=dict(node_id=2,label='Upper slab',inherits_id=gid,geometry_data=json.dumps(dict(sections=[],overlap_reviewed=True)))
                self.assertEqual(client.post(path,data=inherited).status_code,302)
                saved=ns['load_geometry'](conn,1,1)
                self.assertEqual(len(saved),2);self.assertEqual(len({g['structural_id'] for g in saved.values()}),1)
                self.assertEqual(client.post(path,data=dict(inherited,node_id=3)).status_code,400)
                self.assertEqual(client.post(path,data=inherited).status_code,400)
                foundation=json.loads(json.dumps(updated))
                foundation['measurement_type']='foundations'
                foundation['sections'][0].update(reference='AB',purpose='trench',concrete_follows_segment=True,
                    concrete_width_mm='1000',concrete_depth_mm='200',
                    bars=[dict(bar_count='5',bar_length_mm='4000',bar_mass_kg_m='1.58')])
                values.update(revision=2,geometry_data=json.dumps(foundation))
                self.assertEqual(client.post(path,data=values).status_code,302)
                conn.exec_driver_sql("UPDATE protrade_project_cost_item SET unit='m³' WHERE id=1")
                ns['bind_cost'](conn,1,1,2,1,dict(geometry_id=str(gid),geometry_quantity='concrete'))
                costs=[dict(id=1,unit='m³')];ns['apply_links'](conn,1,1,costs)
                self.assertEqual(costs[0]['geometry_quantity'],Decimal('.8'))
                conn.exec_driver_sql("UPDATE protrade_project_cost_item SET unit='kg' WHERE id=1")
                ns['bind_cost'](conn,1,1,2,1,dict(geometry_id=str(gid),geometry_quantity='reinforcement'))
                costs=[dict(id=1,unit='kg')];ns['apply_links'](conn,1,1,costs)
                self.assertEqual(costs[0]['geometry_quantity'],Decimal('31.6'))
                conn.exec_driver_sql("UPDATE protrade_project_cost_item SET unit='t' WHERE id=1")
                costs=[dict(id=1,unit='t')];ns['apply_links'](conn,1,1,costs)
                self.assertEqual(costs[0]['geometry_quantity'],Decimal('.0316'))
                revision=conn.execute(text('SELECT revision FROM protrade_boq_geometry WHERE id=:id'),dict(id=gid)).scalar()
                foundation['sections'][0]['bars'][0]['bar_length_mm']='5000'
                foundation['cost_quantities']={str(1):'excavation'}  # Capture cannot overwrite server-owned cost bindings.
                values.update(revision=revision,geometry_data=json.dumps(foundation))
                self.assertEqual(client.post(path,data=values).status_code,302)
                costs=[dict(id=1,unit='t')];ns['apply_links'](conn,1,1,costs)
                self.assertEqual(costs[0]['geometry_quantity'],Decimal('.0395'))
                self.assertEqual(ns['load_geometry'](conn,1,1)[gid]['data']['cost_quantities']['1'],'reinforcement')
                self.assertEqual(conn.exec_driver_sql('SELECT count(*) FROM protrade_project_cost_item').scalar(),2)
                with Flask(__name__).app_context():
                    with self.assertRaises(Exception) as invalid:
                        ns['bind_cost'](conn,1,1,2,1,dict(geometry_id=str(gid),geometry_quantity='concrete'))
                    self.assertEqual(invalid.exception.code,400)  # A concrete volume cannot feed a tonne item.
                # Rehearse the delivered SQL's schema/revision transaction body, then rerun it.
                conn.exec_driver_sql('DROP TABLE protrade_boq_geometry_cost_link; DROP TABLE protrade_boq_geometry')
                conn.exec_driver_sql('DROP FUNCTION '+schema+'.protrade_boq_geometry_guard(); DROP FUNCTION '+schema+'.protrade_boq_geometry_link_guard()')
                conn.exec_driver_sql("CREATE TABLE alembic_version(version_num varchar(64) PRIMARY KEY); INSERT INTO alembic_version VALUES('protrade_dynamic_prices_026'),('unrelated_head')")
                manual=(ROOT/'docs/protrade_geometry_027_render.sql').read_text()
                self.assertIn((ROOT/'migrations/sql/protrade_geometry_027_schema.sql').read_text(),manual)
                body=manual[manual.index('DO $migration$'):manual.rindex('COMMIT;')]
                body=body.replace('public.',schema+'.').replace("'public'","'"+schema+"'")
                execute_schema(body)
                self.assertEqual(set(conn.exec_driver_sql('SELECT version_num FROM alembic_version').scalars()),{'protrade_geometry_027','unrelated_head'})
                execute_schema(body)  # Already applied: no table recreation or head mutation.
                self.assertEqual(conn.exec_driver_sql('SELECT count(*) FROM protrade_boq_geometry').scalar(),0)
                conn.rollback()  # Everything, including the test schema, is removed.
                self.assertEqual(conn.execute(text("SELECT count(*) FROM pg_class c JOIN pg_namespace n ON n.oid=c.relnamespace WHERE n.nspname=:s AND c.relname='protrade_boq_geometry'"),dict(s=schema)).scalar(),0)
        finally:
            engine.dispose()


if __name__=='__main__':unittest.main()
