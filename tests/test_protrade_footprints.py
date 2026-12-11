"""Focused footprint generation, local PostgreSQL persistence and browser capture."""
import ast
from copy import deepcopy
from decimal import Decimal
import json
import os
from pathlib import Path
import runpy
from types import SimpleNamespace
import unittest
import uuid
from dotenv import dotenv_values
from flask import Flask,Blueprint,abort,request,redirect,url_for,flash
from sqlalchemy import create_engine,text
from sqlalchemy.engine import make_url
from sqlalchemy.pool import NullPool
from tests.test_protrade_boq_direct_hub import DirectShopBoqTests

ROOT=Path(__file__).resolve().parents[1]
ENGINE=runpy.run_path(str(ROOT/'app/program_mechanic/boq_measurement_engine.py'))


def footprint():
    refs=ENGINE['footprint_references']('ABCDE')[1]
    return dict(labels='ABCDE',segments=[dict(id='stable-'+ref,reference=ref,length_mm='1000',x_mm='-1000' if i==4 else '1000',y_mm='0') for i,ref in enumerate(refs)],
        activities={'61':dict(name='Concrete Strip Foundations',component_id=41,profile='strip_concrete',
            dimensions={'stable-'+ref:dict(width_mm='500',thickness_mm='200') for ref in refs})})


class FootprintEngineTests(unittest.TestCase):
    def test_closed_segments_precision_missing_dimensions_and_direction_capture(self):
        self.assertEqual(ENGINE['footprint_references']('ABCDE')[1],['AB','BC','CD','DE','EA'])
        data=footprint();data['segments'][0]['length_mm']='1234.56789'
        q=ENGINE['evaluate_footprint'](data)['quantities']['activity_61']
        self.assertEqual(q['rows'][0]['quantity'],Decimal('.123456789'))
        self.assertEqual(q['gross'],Decimal('.523456789'))
        self.assertIsNone(q['net']);self.assertIsNone(q['overlap'])
        data['activities']['61']['dimensions']['stable-BC']['thickness_mm']=''
        q=ENGINE['evaluate_footprint'](data)['quantities']['activity_61']
        self.assertIsNone(q['gross']);self.assertEqual(q['rows'][1]['missing'],['thickness_mm'])
        self.assertEqual(data['segments'][-1]['x_mm'],'-1000')
        data['segments'][0]['y_mm']='NaN'
        with self.assertRaises(ValueError):ENGINE['evaluate_footprint'](data)

    def test_label_validation_and_unit_driven_foundation_profiles_only(self):
        for labels in ('AB','AABCD','ABCDEA','A1 B1 A1','<ABC>'):
            with self.subTest(labels=labels),self.assertRaises(ValueError):ENGINE['footprint_references'](labels)
        self.assertEqual(ENGINE['footprint_references']('A1, B1, C1')[1],['A1B1','B1C1','C1A1'])
        component=dict(name='Foundation / Footings',component_category='foundation')
        self.assertEqual(ENGINE['segment_activity_profile'](component,dict(activity_name='Concrete Strip Foundations',unit='m³')),'strip_concrete')
        self.assertEqual(ENGINE['segment_activity_profile'](component,dict(activity_name='Trench excavation',unit='m³')),'volume_depth')
        self.assertEqual(ENGINE['segment_activity_profile'](component,dict(activity_name='Damp proofing',unit='m²')),'area')
        self.assertIsNone(ENGINE['segment_activity_profile'](dict(name='Beams'),dict(activity_name='Concrete',unit='m³')))
        self.assertIsNone(ENGINE['segment_activity_profile'](component,dict(activity_name='TLB hire',unit='Hours')))

    def test_shared_length_recalculates_each_activity_independently_without_area_assumptions(self):
        data=footprint();data['activities']['62']=dict(name='Trench excavation',component_id=41,profile='volume_depth',dimensions={s['id']:dict(width_mm='800',depth_mm='1000') for s in data['segments']})
        data['segments'][0]['length_mm']='2000'
        q=ENGINE['evaluate_footprint'](data)['quantities']
        self.assertEqual(q['activity_61']['gross'],Decimal('.6'));self.assertEqual(q['activity_62']['gross'],Decimal('4.8'))
        geometry=dict(id=1,node_id=32,structural_id='permanent',inherits_id=None,data=dict(sections=[],footprint=data))
        evaluated=ENGINE['evaluate_geometry']([geometry])[1]
        self.assertEqual(evaluated['gross']['linear'],6)
        self.assertIsNone(evaluated['gross']['area'])
        self.assertEqual([s['reference'] for s in evaluated['sections']],['AB','BC','CD','DE','EA'])


class FootprintPersistenceTests(unittest.TestCase):
    def test_local_postgres_capture_reuse_archives_isolation_staleness_and_cost_binding(self):
        url=make_url(os.environ.get('PM_LEASE_TEST_DATABASE_URL') or dotenv_values(ROOT/'.env')['DATABASE_URL'])
        self.assertIn(url.host,('localhost','127.0.0.1'));self.assertEqual(url.database,'ait_local_db')
        engine=create_engine(url,poolclass=NullPool)
        try:
            with engine.connect() as conn:
                self.assertEqual(conn.exec_driver_sql('SELECT current_database()').scalar(),'ait_local_db')
                conn.exec_driver_sql('CREATE TEMP TABLE footprint_seed(id integer)')
                schema=conn.exec_driver_sql('SELECT pg_my_temp_schema()::regnamespace::text').scalar();conn.exec_driver_sql('SET LOCAL search_path TO '+schema)
                conn.exec_driver_sql('CREATE TABLE "user"(id integer PRIMARY KEY)')
                conn.exec_driver_sql('CREATE TABLE protrade_project_boq(id integer PRIMARY KEY,user_id integer,shop_id integer,updated_at timestamp)')
                conn.exec_driver_sql('CREATE TABLE protrade_project_node(id integer PRIMARY KEY,project_id integer,user_id integer,parent_id integer,node_type text,name text,component_category text)')
                conn.exec_driver_sql('CREATE TABLE protrade_project_activity(id integer PRIMARY KEY,project_id integer,user_id integer,component_id integer,activity_name text,unit text,activity_code text)')
                conn.exec_driver_sql('CREATE TABLE protrade_project_cost_item(id integer PRIMARY KEY,project_id integer,user_id integer,component_id integer,activity_id integer,unit text)')
                conn.exec_driver_sql('INSERT INTO "user" VALUES(1),(2); INSERT INTO protrade_project_boq VALUES(21,1,11,NULL),(22,1,12,NULL),(23,2,13,NULL)')
                conn.exec_driver_sql("INSERT INTO protrade_project_node VALUES(31,21,1,NULL,'block','Block A',NULL),(32,21,1,31,'level','LGF',NULL),(33,21,1,31,'level','GF',NULL),(41,21,1,32,'component','Foundation / Footings','foundation'),(42,21,1,33,'component','Other level','foundation'),(52,22,1,NULL,'level','Other shop',NULL),(53,22,1,52,'component','Foreign','foundation')")
                conn.exec_driver_sql("INSERT INTO protrade_project_activity VALUES(61,21,1,41,'Concrete Strip Foundations','m³','F-01'),(62,21,1,41,'Trench excavation','m³','F-02'),(63,21,1,41,'Damp proofing','m²','F-03'),(64,21,1,41,'TLB hire','Hours','F-04'),(65,21,1,42,'Concrete Strip Foundations','m³','F-05'),(71,22,1,53,'Other shop','m³','F-01')")
                conn.exec_driver_sql("INSERT INTO protrade_project_cost_item VALUES(201,21,1,41,61,'m³'),(202,21,1,41,62,'m³')")
                def ddl(sql):
                    for name in ('protrade_boq_geometry_guard','protrade_boq_geometry_link_guard'):sql=sql.replace(name+'()',schema+'.'+name+'()')
                    return conn.exec_driver_sql(sql)
                migration=runpy.run_path(str(ROOT/'migrations/versions/protrade_geometry_027.py'))
                migration['upgrade'].__globals__['op']=SimpleNamespace(get_bind=lambda:SimpleNamespace(execution_options=lambda **k:SimpleNamespace(exec_driver_sql=ddl)));migration['upgrade']()
                conn.execute(text("INSERT INTO protrade_boq_geometry(project_id,user_id,node_id,structural_id,label,data) VALUES(21,1,32,CAST(:id AS uuid),'Earlier measurements',CAST(:data AS jsonb))"),dict(id=str(uuid.uuid4()),data=json.dumps(dict(sections=[],keep='original'))))
                ns=dict(Decimal=Decimal,text=text,json=json,uuid=uuid,deepcopy=deepcopy,abort=abort,request=request,redirect=redirect,url_for=url_for,flash=flash,
                    current_user=SimpleNamespace(id=1),login_required=lambda f:f,db=SimpleNamespace(session=SimpleNamespace(execute=conn.execute,commit=lambda:None,rollback=lambda:None)),
                    evaluate_geometry=ENGINE['evaluate_geometry'],validate_data=ENGINE['validate_data'],UNIT_METRIC=ENGINE['UNIT_METRIC'],COMPONENT_SCOPE=ENGINE['COMPONENT_SCOPE'],
                    footprint_references=ENGINE['footprint_references'],segment_activity_profile=ENGINE['segment_activity_profile'],SEGMENT_PROFILES=ENGINE['SEGMENT_PROFILES'])
                for path in ('app/program_mechanic/boq_geometry.py','app/program_mechanic/boq_footprints.py'):
                    for fn in ast.parse((ROOT/path).read_text(encoding='utf-8')).body:
                        if isinstance(fn,ast.FunctionDef):exec(compile(ast.Module(body=[fn],type_ignores=[]),'actual_footprint_service','exec'),ns)
                app=Flask(__name__);app.secret_key='isolated';bp=Blueprint('mechanic_bp',__name__)
                ns['register_routes'](bp);ns['register_footprint_routes'](bp);bp.add_url_rule('/hub','project_boq_hub',lambda:'hub');app.register_blueprint(bp)
                client=app.test_client();path='/mechanic/project-boq/21/footprint/save'
                segments=[dict(reference=ref,length_mm='1000',x_mm='-1000',y_mm='0') for ref in ENGINE['footprint_references']('ABCDE')[1]]
                values=dict(node_id=32,footprint_labels='ABCDE',segments=json.dumps(segments),activities=json.dumps({'61':{s['reference']:dict(width_mm='500',thickness_mm='200') for s in segments}}))
                response=client.post(path,data=values);self.assertEqual(response.status_code,302)
                records=ns['load_geometry'](conn,21,1);saved=next(r for r in records.values() if 'footprint' in r['data']);gid=saved['id']
                self.assertEqual(len(records),2);self.assertEqual(saved['segment_activities']['quantities']['activity_61']['gross'],Decimal('.5'))
                ids=[s['id'] for s in saved['data']['footprint']['segments']]
                self.assertEqual(saved['data']['footprint']['segments'][0]['x_mm'],'-1000')
                self.assertEqual(client.post(path,data=values).status_code,409)  # No duplicate footprint from a stale new tab.
                values.update(geometry_id=gid,revision=saved['revision'],activities=json.dumps({'62':{s['reference']:dict(width_mm='800',depth_mm='1000') for s in segments}}))
                self.assertEqual(client.post(path,data=values).status_code,302)
                saved=ns['load_geometry'](conn,21,1)[gid]
                self.assertEqual(saved['segment_activities']['quantities']['activity_62']['gross'],4)
                self.assertEqual([s['id'] for s in saved['data']['footprint']['segments']],ids)
                self.assertEqual(client.post(path,data=values).status_code,409)
                segments[0]['length_mm']='2000';values.update(revision=saved['revision'],segments=json.dumps(segments),activities='{}')
                self.assertEqual(client.post(path,data=values).status_code,302)
                saved=ns['load_geometry'](conn,21,1)[gid]
                self.assertEqual(saved['segment_activities']['quantities']['activity_61']['gross'],Decimal('.6'))
                self.assertEqual(saved['segment_activities']['quantities']['activity_62']['gross'],Decimal('4.8'))
                with app.app_context():
                    ns['bind_cost'](conn,21,1,41,201,dict(geometry_id=str(gid),geometry_quantity='activity_61'))
                    costs=[dict(id=201,activity_id=61,unit='m³')];ns['apply_links'](conn,21,1,costs)
                    self.assertEqual(costs[0]['geometry_quantity'],Decimal('.6'))
                    with self.assertRaises(Exception) as wrong:ns['bind_cost'](conn,21,1,41,202,dict(geometry_id=str(gid),geometry_quantity='activity_61'))
                    self.assertEqual(wrong.exception.code,400)
                revision=ns['load_geometry'](conn,21,1)[gid]['revision']
                values.update(revision=revision,footprint_labels='ABCD',segments=json.dumps([segments[0],segments[1],segments[2],dict(reference='DA',length_mm='1000')]))
                self.assertEqual(client.post(path,data=values).status_code,302)
                saved=ns['load_geometry'](conn,21,1)[gid];self.assertIsNone(saved['segment_activities']['quantities']['activity_61']['gross'])
                values.update(revision=saved['revision'],footprint_labels='ABCDE',segments=json.dumps(segments))
                self.assertEqual(client.post(path,data=values).status_code,302)
                saved=ns['load_geometry'](conn,21,1)[gid];self.assertEqual([s['id'] for s in saved['data']['footprint']['segments']],ids)
                self.assertEqual(saved['segment_activities']['quantities']['activity_61']['gross'],Decimal('.6'))
                self.assertEqual(saved['data']['cost_quantities']['201'],'activity_61')
                locked=dict(values,revision=saved['revision'],activity_register='1',selected_component='41',selected_activity='61',
                    activities=json.dumps({'61':{s['reference']:dict(width_mm='600',thickness_mm='200') for s in segments}}))
                forged=deepcopy(segments);forged[0]['length_mm']='99999';locked['segments']=json.dumps(forged)
                response=client.post(path,data=locked);self.assertEqual(response.status_code,302);self.assertIn('tab=activity_measure',response.headers['Location'])
                saved=ns['load_geometry'](conn,21,1)[gid]
                self.assertEqual(saved['data']['footprint']['segments'][0]['length_mm'],'2000')
                self.assertEqual(saved['segment_activities']['quantities']['activity_61']['gross'],Decimal('.72'))
                self.assertEqual(saved['segment_activities']['quantities']['activity_62']['gross'],Decimal('4.8'))
                self.assertEqual(client.post(path,data=dict(locked,revision=saved['revision'],activities=json.dumps({'62':{}}))).status_code,400)
                for patch in (dict(node_id=52),dict(activities=json.dumps({'65':{}})),dict(activities=json.dumps({'71':{}}))):
                    self.assertEqual(client.post(path,data=dict(values,revision=saved['revision'],**patch)).status_code,404)
                self.assertEqual(client.post('/mechanic/project-boq/23/footprint/save',data=values).status_code,404)
                self.assertEqual(client.post('/mechanic/project-boq/21/geometry/save',data=dict(node_id=32,geometry_id=gid,label='Bad',geometry_data=json.dumps(dict(sections=[])))).status_code,409)
                self.assertEqual(conn.exec_driver_sql("SELECT data->>'keep' FROM protrade_boq_geometry WHERE label='Earlier measurements'").scalar(),'original')
                self.assertEqual(conn.exec_driver_sql('SELECT count(*) FROM protrade_project_cost_item').scalar(),2)
                conn.rollback()
        finally:engine.dispose()


class FootprintBrowserTests(DirectShopBoqTests):
    def setUp(self):
        super().setUp();self.ns['PROJECT_HUB_TABS'].add('footprint')
        self.inline_edit_fixture();state=self.compute.side_effect()
        component=state['nodes_by_id'][41];component['component_category']='foundation'
        state['activities_by_component']={41:[dict(id=61,activity_code='F-01',activity_name='Concrete Strip Foundations',unit='m³',category='foundation'),dict(id=62,activity_code='F-02',activity_name='Trench excavation',unit='m³',category='foundation')]}
        self.choice=dict(id=41,name='Foundation / Footings',activities=[dict(id=a['id'],name=a['activity_name'],profile=ENGINE['segment_activity_profile'](component,a)) for a in state['activities_by_component'][41]])
        self.record=None
        self.ns['footprint_context']=lambda *a,**k:dict(footprint_ready=True,footprint_heading='Block A / LGF',footprint_level=state['nodes_by_id'][32],footprint_record=self.record,
            footprint_records=[self.record] if self.record else [],footprint_components=[self.choice],footprint_profiles=ENGINE['SEGMENT_PROFILES'])

    def test_level_click_segment_table_switching_precision_save_and_mobile(self):
        from playwright.sync_api import sync_playwright
        with sync_playwright() as pw:
            browser=pw.chromium.launch()
            try:
                page=browser.new_page(viewport=dict(width=375,height=850));page.set_default_timeout(5000);errors=[];page.on('pageerror',lambda e:errors.append(str(e)))
                hub=self.client.get('/mechanic/project-boq?shop_id=11').get_data(as_text=True);page.set_content(hub)
                link=page.get_by_role('link',name='LGF',exact=True);self.assertIn('tab=footprint',link.get_attribute('href'))
                response=self.client.get(link.get_attribute('href'));self.assertEqual(response.status_code,200)
                page.set_content(response.get_data(as_text=True));page.add_script_tag(path=str(ROOT/'app/static/js/boq_footprint.js'))
                self.assertEqual(page.locator('#boq-register-table').count(),0);form=page.locator('#boq-footprint-form')
                form.locator('[name=footprint_labels]').fill('ABCDE')
                self.assertEqual(page.locator('#boq-footprint-segments tbody td:first-child').all_text_contents(),['AB','BC','CD','DE','EA'])
                page.locator('#boq-footprint-component').select_option('41');page.locator('#boq-footprint-activity').select_option('61')
                self.assertEqual(page.locator('#boq-footprint-segments thead th').all_text_contents(),['Segment','Length (mm)','Width (mm)','Thickness (mm)','Volume (m³)'])
                self.assertEqual(page.locator('#boq-footprint-segments input[aria-invalid=true]').count(),15)
                for field,value in [('length_mm','1000'),('width_mm','500'),('thickness_mm','200')]:
                    for input in page.locator('#boq-footprint-segments input[data-field="'+field+'"]').all():input.fill(value)
                self.assertEqual(page.locator('#boq-footprint-segments tfoot output').inner_text(),'0.50')
                length=page.locator('#boq-footprint-segments input[data-field=length_mm]').first;length.fill('1234.56789');length.blur();self.assertEqual(length.input_value(),'1234.57')
                page.get_by_text('Directional X/Y dimensions (mm)',exact=True).click();page.locator('#boq-footprint-directions input[data-field=x_mm]').first.fill('-1234.56789')
                page.locator('#boq-footprint-activity').select_option('62')
                self.assertIn('Depth (mm)',page.locator('#boq-footprint-segments thead').inner_text());self.assertNotIn('Thickness',page.locator('#boq-footprint-segments thead').inner_text())
                self.assertEqual(page.locator('#boq-footprint-segments input[data-field=length_mm]').first.input_value(),'1234.57')
                page.locator('#boq-footprint-segments input[data-field=width_mm]').first.fill('800')
                page.locator('#boq-footprint-activity').select_option('61')
                self.assertEqual(page.locator('#boq-footprint-segments input[data-field=width_mm]').first.input_value(),'500.00')
                self.assertEqual(page.locator('#boq-footprint-segments tfoot output').inner_text(),'0.52')
                payload=page.evaluate("""()=>{const f=document.getElementById('boq-footprint-form');f.addEventListener('submit',e=>e.preventDefault());f.dispatchEvent(new Event('submit',{cancelable:true}));return Object.fromEntries(new FormData(f))}""")
                self.assertEqual(json.loads(payload['segments'])[0]['length_mm'],'1234.56789');self.assertEqual(json.loads(payload['segments'])[0]['x_mm'],'-1234.56789')
                entries=json.loads(payload['activities']);self.assertEqual(entries['61']['AB']['thickness_mm'],'200');self.assertEqual(entries['62']['AB']['width_mm'],'800')
                self.assertTrue(page.locator('#workspace-footprint').evaluate('(e)=>e.scrollWidth<=e.clientWidth'));self.assertEqual(errors,[])
            finally:browser.close()

    def test_invalid_level_context_and_existing_item_costing_uses_activity_quantity(self):
        self.assertEqual(self.client.get('/mechanic/project-boq?shop_id=11&tab=footprint&measurement_node_id=41').status_code,404)
        self.assertEqual(self.client.get('/mechanic/project-boq?shop_id=11&tab=footprint&measurement_node_id=999').status_code,404)
        from playwright.sync_api import sync_playwright
        self.inline_edit_fixture()
        record=dict(id=7,node_id=32,structural_id='hidden',inherits_id=None,label='ABCDE',data=dict(sections=[],footprint=footprint()))
        record=json.loads(json.dumps(ENGINE['evaluate_geometry']([record])[7],default=str))
        self.ns['geometry_context']=lambda *a,**k:dict(geometry_ready=True,geometry_options=[record],geometry_records=[],geometry_inheritance_options=[])
        response=self.client.get('/mechanic/project-boq?shop_id=11&tab=activity_cost&component_id=41&activity_id=61')
        with sync_playwright() as pw:
            browser=pw.chromium.launch()
            try:
                page=browser.new_page();page.set_content(response.get_data(as_text=True));page.add_style_tag(path=str(ROOT/'app/static/css/boq_unit_costing.css'));page.add_script_tag(path=str(ROOT/'app/static/js/boq_unit_costing.js'))
                form=page.locator('#boq-add-item-form');form.locator('[name=unit]').select_option('m³');form.locator('[name=rate]').fill('100')
                self.assertEqual(form.locator('[name=geometry_quantity]').input_value(),'activity_61');self.assertEqual(form.locator('[name=quantity]').input_value(),'0.50');self.assertEqual(form.locator('output').inner_text(),'50.00')
            finally:browser.close()


if __name__=='__main__':unittest.main()
