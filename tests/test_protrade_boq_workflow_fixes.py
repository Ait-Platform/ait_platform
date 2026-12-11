"""Focused checks for the five dashboard/register/measurement/code fixes."""
import ast
import json
import os
from pathlib import Path
import re
import runpy
from types import SimpleNamespace
from decimal import Decimal
from dotenv import dotenv_values
from flask import render_template_string
from lxml import html
from sqlalchemy import create_engine,text
from sqlalchemy.engine import make_url
from sqlalchemy.pool import NullPool
from tests.test_protrade_boq_direct_hub import DirectShopBoqTests
from tests.test_protrade_footprints import FootprintBrowserTests,ENGINE,footprint

ROOT=Path(__file__).resolve().parents[1]


class WorkflowFixTests(FootprintBrowserTests):
    def test_fnd_002_exact_segment_example_opens_without_generic_forms(self):
        capture=footprint()
        for segment in capture['segments']:segment['length_mm']=''
        capture['segments'][0]['length_mm']='10234'
        capture['activities']['61']['dimensions']['stable-AB']=dict(width_mm='600',thickness_mm='250')
        self.record=json.loads(json.dumps(ENGINE['evaluate_geometry']([dict(id=7,node_id=32,structural_id='unchanged',inherits_id=None,label='ABCDE',revision=1,data=dict(sections=[],footprint=capture))])[7],default=str))
        state=self.compute.side_effect();state['activities_by_component'][41][0]['activity_code']='FND-002'
        response=self.client.get('/mechanic/project-boq?shop_id=11&tab=activity_measure&component_id=41&activity_id=61')
        self.assertEqual(response.status_code,200)
        from playwright.sync_api import sync_playwright
        with sync_playwright() as pw:
            browser=pw.chromium.launch()
            try:
                page=browser.new_page();page.set_content(response.get_data(as_text=True));page.add_script_tag(path=str(ROOT/'app/static/js/boq_footprint.js'))
                self.assertIn('FND-002',page.locator('#workspace-footprint h2').inner_text())
                self.assertEqual(page.locator('#boq-footprint-segments tbody tr').first.locator('output').inner_text(),'1.54')
                self.assertEqual(page.locator('#boq-footprint-segments tbody td:first-child').all_text_contents(),['AB','BC','CD','DE','EA'])
                self.assertEqual(page.locator('#boq-geometry-form').count(),0)
                self.assertEqual(page.get_by_role('button',name='Save',exact=True).count(),1)
                self.assertEqual(page.get_by_role('link',name='Close',exact=True).count(),1)
                self.assertEqual(page.locator('#boq-footprint-segments tfoot output').inner_text(),'Incomplete')
            finally:browser.close()

    def test_dashboard_boq_action_replaces_price_list_without_changing_other_shops(self):
        source=(ROOT/'templates/program_mechanic/dashboard.html').read_text(encoding='utf-8')
        start=source.index('<table id="client-register-table"');table=source[start:source.index('</table>',start)+len('</table>')]
        clients=[SimpleNamespace(shop=SimpleNamespace(id=11,business_name='BOQ business',trade='boq'),contact='One',service='BOQ'),
                 SimpleNamespace(shop=SimpleNamespace(id=12,business_name='Plumber',trade='plumbing'),contact='Two',service='Plumbing')]
        with self.app.test_request_context():tree=html.fromstring(render_template_string(table,clients=clients))
        rows=tree.xpath('//tbody/tr');self.assertEqual(rows[0].xpath('./td[3]//a'),[])
        self.assertEqual(rows[0].xpath('./td[4]/a/text()'),['Open BOQ','Debtor Register'])
        self.assertEqual(rows[1].xpath('./td[4]/a/text()'),['Price List','Debtor Register'])
        self.assertIn('shop_id=11',rows[0].xpath('./td[4]/a/@href')[0])

    def test_register_code_opens_scoped_saved_measurements_with_paired_actions(self):
        self.record=json.loads(json.dumps(ENGINE['evaluate_geometry']([dict(id=7,node_id=32,structural_id='unchanged',inherits_id=None,label='ABCDE',revision=2,data=dict(sections=[],footprint=footprint()))])[7],default=str))
        from playwright.sync_api import sync_playwright
        response=self.client.get('/mechanic/project-boq?shop_id=11')
        with sync_playwright() as pw:
            browser=pw.chromium.launch()
            try:
                page=browser.new_page(viewport=dict(width=375,height=850));page.set_default_timeout(5000)
                page.set_content(response.get_data(as_text=True));row=page.locator('tr[data-component-id="41"]')
                self.assertEqual(page.get_by_role('link',name='Measurements',exact=True).count(),0)
                self.assertIn('tab=geometry',row.locator('td:nth-child(3) a').get_attribute('href'))
                code=row.get_by_role('link',name='F-01',exact=True);url=code.get_attribute('href')
                self.assertIn('tab=activity_measure',url);self.assertIn('activity_id=61',url)
                self.assertEqual(row.locator('[data-action-activity="61"] a').all_text_contents(),['Activity','Cost'])
                self.assertEqual(page.locator('tr[data-activity-id]').count(),0)
                response=self.client.get(url);self.assertEqual(response.status_code,200)
                page.set_content(response.get_data(as_text=True));page.add_script_tag(path=str(ROOT/'app/static/js/boq_footprint.js'))
                self.assertEqual(page.locator('#boq-register-table').count(),0)
                self.assertIn('F-01',page.locator('#workspace-footprint h2').inner_text())
                self.assertIn('Foundation',page.locator('#workspace-footprint h2').inner_text())
                self.assertFalse(page.locator('.footprint-selectors').is_visible())
                self.assertEqual(page.locator('#boq-footprint-segments thead th').all_text_contents(),['Segment','Length (mm)','Width (mm)','Thickness (mm)','Volume (m³)'])
                self.assertEqual(page.locator('#boq-footprint-segments input[data-field=length_mm][readonly]').count(),5)
                self.assertEqual(page.locator('#boq-footprint-segments tfoot output').inner_text(),'0.50')
                page.locator('#boq-footprint-segments input[data-field=width_mm]').first.fill('600')
                self.assertEqual(page.locator('#boq-footprint-segments tfoot output').inner_text(),'0.52')
                payload=page.evaluate("""()=>{const f=document.getElementById('boq-footprint-form');f.addEventListener('submit',e=>e.preventDefault());f.dispatchEvent(new Event('submit',{cancelable:true}));return Object.fromEntries(new FormData(f))}""")
                self.assertEqual(payload['activity_register'],'1');self.assertEqual(set(json.loads(payload['activities'])),{'61'})
                close=page.locator('#workspace-footprint').get_by_role('link',name='Close',exact=True).get_attribute('href')
                self.assertIn('boq-register-table',self.client.get(close).get_data(as_text=True))
                self.assertTrue(page.locator('#workspace-footprint').evaluate('(e)=>e.scrollWidth<=e.clientWidth'))
            finally:browser.close()


class ActivityCodeAllocationTests(DirectShopBoqTests):
    def test_real_activity_add_allocates_permanent_codes_reuses_sources_and_isolates_shops(self):
        url=make_url(os.environ.get('PM_LEASE_TEST_DATABASE_URL') or dotenv_values(ROOT/'.env')['DATABASE_URL'])
        self.assertIn(url.host,('localhost','127.0.0.1'));self.assertEqual(url.database,'ait_local_db')
        tree=ast.parse((ROOT/'app/program_mechanic/boq_activity_codes.py').read_text(encoding='utf-8'))
        ns=dict(text=text,re=re,UNIT_IDS=self.ns['UNIT_IDS'])
        for node in tree.body:
            if isinstance(node,(ast.Assign,ast.FunctionDef)):exec(compile(ast.Module(body=[node],type_ignores=[]),'actual_code_allocator','exec'),ns)
        self.install_mutation('project_boq_activities_add');self.ns['materialise_component_activity']=ns['materialise_component_activity']
        self.ns['DIRECT_COMPONENT_LUMPSUM_CODE']='DIRECT-COMPONENT-LUMPSUM'
        engine=create_engine(url,poolclass=NullPool)
        try:
            with engine.connect() as conn:
                self.assertEqual(conn.exec_driver_sql('SELECT current_database()').scalar(),'ait_local_db')
                conn.exec_driver_sql('CREATE TEMP TABLE mech_shops(id integer,user_id integer)')
                conn.exec_driver_sql('CREATE TEMP TABLE protrade_project_boq(id integer,user_id integer,shop_id integer,business_id integer,name text)')
                conn.exec_driver_sql('CREATE TEMP TABLE protrade_project_node(id integer,project_id integer,user_id integer,node_type text,component_category text,name text)')
                conn.exec_driver_sql('CREATE TEMP TABLE protrade_project_activity(id serial PRIMARY KEY,project_id integer,component_id integer,user_id integer,activity_code text,activity_name text,category text,unit text,is_custom boolean,sort_order integer)')
                conn.exec_driver_sql('CREATE TEMP TABLE protrade_boq_items(id serial PRIMARY KEY,user_id integer,shop_id integer,trade text,code text,description text,unit text,unit_id text,activity_code text,quantity numeric,combined_rate numeric,material_rate numeric,labour_rate numeric,created_at timestamp,UNIQUE(shop_id,trade,code,unit))')
                conn.exec_driver_sql('CREATE TEMP TABLE protrade_project_cost_item(id serial,project_id integer,component_id integer,activity_id integer,user_id integer,unit text,quantity_mode text,manual_quantity numeric,rate_mode text,combined_rate numeric,material_rate numeric,labour_rate numeric,price_list_source text)')
                conn.exec_driver_sql("INSERT INTO mech_shops VALUES(11,1),(12,1),(13,2); INSERT INTO protrade_project_boq VALUES(21,1,11,1,'One'),(22,1,12,1,'Two'),(23,2,13,2,'Foreign'); INSERT INTO protrade_project_node VALUES(41,21,1,'component','foundation','Footings'),(42,21,1,'component','earthworks','Earthworks'),(43,22,1,'component','foundation','Other shop'),(44,23,2,'component','foundation','Foreign')")
                conn.exec_driver_sql("INSERT INTO protrade_boq_items(user_id,shop_id,trade,code,description,unit,combined_rate) VALUES(1,11,'boq','KEEP-001','Established','m³',12.34)")
                self.ns['db']=SimpleNamespace(session=SimpleNamespace(execute=conn.execute,commit=lambda:None))
                def item(code,name,source=None):return dict(code=code,name=name,unit='m³',source_key=source or 'template:'+code,rate_mode='combined',combined_rate='25',material_rate=None,labour_rate=None)
                items=[item('BOQ-STD-001','Concrete Strip Foundations'),item('BOQ-STD-002','Trench excavation'),item('BOQ-STD-003','More concrete'),item('KEEP-001','Established','boq:1'),item('OLD-STD','Earlier activity')]
                self.ns['load_shop_activity_catalogue']=lambda *a,**k:[dict(category='boq',units=['m³'],items=items)]
                def add(pid,cid,code):return self.client.post('/test/project_boq_activities_add/'+str(pid),data={'component_id':cid,'price_category':'boq','activity_code[]':code,'activity_unit':'m³'})
                self.assertEqual(add(21,41,'BOQ-STD-001').status_code,302)
                row=conn.exec_driver_sql('SELECT id,activity_code FROM protrade_project_activity').one();self.assertEqual(row.activity_code,'FND-002')
                root=conn.exec_driver_sql("SELECT id FROM protrade_boq_items WHERE code='FND-002'").scalar()
                self.assertEqual(conn.exec_driver_sql('SELECT price_list_source FROM protrade_project_cost_item').scalar(),'boq:'+str(root))
                self.assertEqual(add(21,41,'BOQ-STD-001').status_code,302);self.assertEqual(conn.exec_driver_sql('SELECT count(*) FROM protrade_project_activity').scalar(),1)
                self.assertEqual(add(21,41,'BOQ-STD-002').status_code,302)
                conn.exec_driver_sql("DELETE FROM protrade_project_cost_item WHERE activity_id IN (SELECT id FROM protrade_project_activity WHERE activity_code='FND-002'); DELETE FROM protrade_project_activity WHERE activity_code='FND-002'")
                self.assertEqual(add(21,41,'BOQ-STD-003').status_code,302)
                self.assertIn('FND-007',conn.exec_driver_sql('SELECT activity_code FROM protrade_project_activity').scalars().all())
                self.assertEqual(add(21,42,'BOQ-STD-001').status_code,302)
                self.assertEqual(conn.exec_driver_sql('SELECT activity_code FROM protrade_project_activity WHERE component_id=42').scalar(),'EWK-001')
                items.append(item('FND-002','Concrete Strip Foundations','boq:'+str(root)))
                self.assertEqual(add(21,42,'FND-002').status_code,302)
                self.assertEqual(conn.exec_driver_sql('SELECT count(*) FROM protrade_project_activity WHERE component_id=42').scalar(),1)
                self.assertEqual(conn.execute(text('SELECT code FROM protrade_boq_items WHERE id=:id'),dict(id=root)).scalar(),'FND-002')
                self.assertEqual(add(22,43,'BOQ-STD-001').status_code,302)
                self.assertEqual(conn.exec_driver_sql('SELECT activity_code FROM protrade_project_activity WHERE project_id=22').scalar(),'FND-002')
                self.assertEqual(add(21,41,'KEEP-001').status_code,302)
                self.assertEqual(conn.exec_driver_sql("SELECT code,combined_rate FROM protrade_boq_items WHERE id=1").one(),('KEEP-001',Decimal('12.34')))
                self.assertEqual(add(23,44,'BOQ-STD-001').status_code,404)
                self.assertEqual(add(21,43,'BOQ-STD-001').status_code,404)
                conn.exec_driver_sql("INSERT INTO protrade_project_activity(project_id,component_id,user_id,activity_code,activity_name,category,unit) VALUES(21,41,1,'OLD-STD','Earlier activity','boq','m³')")
                self.assertEqual(add(21,41,'OLD-STD').status_code,302)
                self.assertEqual(conn.exec_driver_sql("SELECT count(*) FROM protrade_project_activity WHERE activity_code='OLD-STD'").scalar(),1)
                conn.rollback()
        finally:engine.dispose()


if __name__=='__main__':unittest.main()
