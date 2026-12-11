"""Focused BOQ navigation tests: actual route/template bodies, no DB or migrations."""
import ast
from pathlib import Path
from decimal import Decimal
from types import SimpleNamespace
from typing import Optional
from unittest.mock import Mock
import unittest
from flask import Flask, request, session, abort, url_for, render_template, redirect, flash
from jinja2 import ChoiceLoader, DictLoader, FileSystemLoader
from lxml import html
from sqlalchemy import text

ROOT = Path(__file__).resolve().parents[1]

def function(path, name):
    tree = ast.parse((ROOT/path).read_text(encoding='utf-8'))
    return next(n for n in ast.walk(tree) if isinstance(n, ast.FunctionDef) and n.name == name)

class DirectShopBoqTests(unittest.TestCase):
    def setUp(self):
        self.app = Flask(__name__)
        self.app.secret_key = 'isolated-test'
        self.app.jinja_loader = ChoiceLoader([DictLoader({
            'layout.html': '{% block content %}{% endblock %}',
            'partials/flash_messages.html': '',
        }), FileSystemLoader(str(ROOT/'templates'))])
        self.app.jinja_env.globals['csrf_token'] = lambda: 'test'
        self.projects = [dict(id=21, shop_id=11, name='Existing A', is_archived=False),
                         dict(id=22, shop_id=11, name='Existing B', is_archived=False),
                         dict(id=23, shop_id=11, name='Archived', is_archived=True),
                         dict(id=24, shop_id=None, name='Unlinked', is_archived=False)]
        self.shops = [dict(id=11, trade='boq', business_name='First'),
                      dict(id=12, trade='boq', business_name='Second')]
        self.db = Mock()
        self.compute = Mock(side_effect=lambda pid, uid, **kw: self.state(pid))
        import runpy
        dynamic=runpy.run_path(str(ROOT/'app/program_mechanic/boq_dynamic_prices.py'))
        self.ns = dict(activity_price_options=dynamic['activity_price_options'],UNIT_IDS=dynamic['UNIT_IDS'],capture_price=lambda *a,**k:dict(source_key='boq:5',code='BUILD-STD-001-001'),Optional=Optional, request=request, session=session, abort=abort, url_for=url_for,
            render_template=render_template, current_user=SimpleNamespace(id=1),
            db=SimpleNamespace(session=self.db), text=text, redirect=redirect, flash=flash, _user_shops=lambda uid:self.shops,
            list_user_businesses=lambda *a,**k:[], _standard_boq_url=lambda *a:'/debtors',
            project_boq_schema_ready=lambda *a:True,
            list_user_projects=lambda *a,**k:[p for p in self.projects if k.get('shop_id') is None or p['shop_id'] in (None,k['shop_id'])],
            list_user_projects_with_totals=lambda *a,**k:[p for p in self.projects if k.get('shop_id') is None or p['shop_id'] in (None,k['shop_id'])],
            list_historical_standard_boq_quotes=lambda *a,**k:[],
            compute_project_state=self.compute,
            resolve_presentation_mode=lambda *a:('detailed_client',None,None),
            load_shop_price_list_options=lambda *a,**k:[], load_shop_boq_specifications=lambda *a,**k:[], load_shop_activity_catalogue=lambda *a,**k:[],
            build_selective_report=lambda *a,**k:dict(presentation='detailed_client',report_type='detailed_boq',scope_type='project',totals=dict(cost='0.00',incomplete_count=0)),
            _pboq_signer=lambda:SimpleNamespace(dumps=lambda value:'signed'),
            secrets=SimpleNamespace(token_hex=lambda n:'nonce'),
            Decimal=Decimal, fmt_money=lambda value:format(value,',.2f'),
            PROJECT_HUB_TABS={'activity_cost','boq_register','row_components','row_activity','project_setup','project_info','structure','measurements','activities','costing','summary','output'},
            STRUCTURE_SUBTABS={'project_info','add_block','add_level','add_component','register'},
            COMPONENT_CATEGORIES=ast.literal_eval(next(n.value for n in ast.parse((ROOT/'app/program_mechanic/project_boq_catalog.py').read_text(encoding='utf-8')).body if isinstance(n, ast.AnnAssign) and n.target.id=='COMPONENT_CATEGORIES')), PROJECT_BOQ_UNITS=[], QUANTITY_MODE_CHOICES=[],
            REPORT_TYPES=[], SCOPE_TYPES=[], PRESENTATION_MODES=[])
        for name in ('_int_arg','_boq_register_rows','_activity_scope','project_boq_hub'):
            node=function('app/program_mechanic/project_boq_routes.py',name)
            node.decorator_list=[]
            exec(compile(ast.Module(body=[node],type_ignores=[]),'actual_boq_route','exec'),self.ns)
        self.app.add_url_rule('/mechanic/project-boq','mechanic_bp.project_boq_hub',self.ns['project_boq_hub'])
        self.app.add_url_rule('/mechanic/dashboard','mechanic_bp.mechanic_dashboard',lambda:'dashboard')
        import re
        for path in (ROOT/'templates/program_mechanic/project_boq').glob('*.html'):
            for endpoint in re.findall(r"url_for\('([^']+)'",path.read_text(encoding='utf-8')):
                if endpoint not in self.app.view_functions:
                    self.app.add_url_rule('/stub/'+endpoint,endpoint,lambda **kw:'stub')
        self.client=self.app.test_client()

    def state(self,pid):
        p=next((p for p in self.projects if p['id']==pid),None)
        if not p:return None
        return dict(project=dict(p,currency_code='ZAR',currency_symbol='R'),
                    components=[],blocks=[],levels=[],measurements=[],nodes_by_id={},activities_by_component={},cost_items_by_component={},
                    issued_snapshots=[], summaries=dict(project_total_cost_display='0.00',project_incomplete_count=0))

    def test_direct_entry_preserves_distinct_records_and_lands_on_shop_register_with_two_actions(self):
        before=[dict(p) for p in self.projects]
        response=self.client.get('/mechanic/project-boq?shop_id=11')
        self.assertEqual(response.status_code,200)
        tree=html.fromstring(response.data)
        self.assertEqual([t.strip() for t in tree.xpath('//*[@id="project-boq-nav"]/a/text()')],['Project Setup','Output'])
        self.assertTrue(tree.xpath('//*[@id="boq-register-table"]'))
        self.assertFalse(tree.xpath('//*[@id="boq-main-nav"]'))
        self.assertTrue(tree.xpath('//h1[contains(.,"First") and contains(.,"Register")]'))
        self.assertEqual(tree.get_element_by_id('boq-project-back-btn').get('href'),'/mechanic/dashboard?shop_id=11')
        self.assertEqual(self.projects,before)
        self.db.execute.assert_not_called()
        for pid in (21,22,23):
            self.assertEqual(self.client.get(f'/mechanic/project-boq?shop_id=11&project_id={pid}').status_code,200)
        info=self.client.get('/mechanic/project-boq?shop_id=11&show_saved=1').get_data(as_text=True)
        self.assertNotIn('Saved projects and historical documents',info)
        self.assertNotIn('boq-saved-records',info)
        for pid in (21,22,23,24):
            self.assertEqual(self.client.get(f'/mechanic/project-boq?project_id={pid}').status_code,200)
        self.assertEqual(self.projects,before)

    def test_shop_isolation_and_stale_session(self):
        with self.client.session_transaction() as sess:sess['active_shop_id']=12
        self.assertEqual(self.client.get('/mechanic/project-boq?shop_id=11').status_code,200)
        with self.client.session_transaction() as sess:self.assertEqual(sess['active_shop_id'],11)
        self.assertEqual(self.client.get('/mechanic/project-boq?shop_id=999').status_code,404)
        self.assertEqual(self.client.get('/mechanic/project-boq?shop_id=12&project_id=21').status_code,404)
        self.assertEqual(self.client.get('/mechanic/project-boq?project_id=999').status_code,404)
        self.assertIn('boq-setup-notice',self.client.get('/mechanic/project-boq?shop_id=12').get_data(as_text=True))
        self.db.execute.assert_not_called()

    def test_each_menu_has_one_workspace_and_close_to_clean_hub(self):
        clean=html.fromstring(self.client.get('/mechanic/project-boq?shop_id=11').data)
        for link in clean.xpath('//*[@id="project-boq-nav"]/a'):
            response=self.client.get(link.get('href'))
            self.assertEqual(response.status_code,200,link.text)
            tree=html.fromstring(response.data)
            workspaces=tree.xpath('//*[starts-with(@id,"workspace-")]')
            self.assertEqual(len(workspaces),1,link.text)
            close=workspaces[0].xpath('./div[1]//a[normalize-space()="Close"]')[0]
            self.assertTrue(tree.xpath('//*[@id="project-boq-nav"]/following-sibling::*[starts-with(@id,"workspace-")]'))
            closed=html.fromstring(self.client.get(close.get('href')).data)
            self.assertTrue(closed.xpath('//*[@id="boq-register-table"]'))

    def install_mutation(self, name):
        for fname in ('_owned_project', name):
            node=function('app/program_mechanic/project_boq_routes.py',fname)
            node.decorator_list=[]
            node.returns=None
            for arg in node.args.args:arg.annotation=None
            exec(compile(ast.Module(body=[node],type_ignores=[]),'actual_mutation','exec'),self.ns)
        if name != 'project_boq_node_update':
            self.app.add_url_rule('/test/'+name+'/<int:project_id>',name,self.ns[name],methods=['POST'])

    def test_project_setup_only_information_with_permanent_register(self):
        response=self.client.get('/mechanic/project-boq?shop_id=11&tab=project_setup')
        self.assertEqual(response.status_code,200)
        tree=html.fromstring(response.data)
        self.assertTrue(tree.xpath('//*[@id="boq-register-table"]'))
        workspace=tree.get_element_by_id('workspace-project-setup')
        self.assertFalse(workspace.xpath('.//nav'))
        self.assertEqual(set(workspace.xpath('.//input[@name and not(@type="hidden")]/@name')),{'name','location'})
        self.assertEqual(workspace.xpath('.//input[@readonly]/@value'),['BOQ-000021'])
        self.assertEqual(len(workspace.xpath('.//a[normalize-space()="Close"]')),1)
        self.assertFalse(workspace.xpath('.//input[@name="shop_id" or @name="description"]'))

    def test_small_modals_catalogue_custom_and_fixed_parent_in_browser(self):
        state=self.hierarchy_state(21)
        self.compute.side_effect=lambda *a,**kw:state
        content=self.client.get('/mechanic/project-boq?shop_id=11').get_data(as_text=True)
        from playwright.sync_api import sync_playwright
        with sync_playwright() as playwright:
            browser=playwright.chromium.launch()
            try:
                page=browser.new_page();page.set_content(content)
                page.add_style_tag(content='.block { display:block; }')
                page.get_by_role('button',name='Block A',exact=True).click()
                self.assertEqual(page.locator('#boq-modal-name').input_value(),'Block A')
                self.assertEqual(page.locator('#boq-node-modal-title').inner_text(),'Edit Block')
                self.assertEqual(page.locator('#boq-node-modal input:not([type=hidden]):visible, #boq-node-modal select:visible').count(),1)
                self.assertEqual(page.locator('#boq-modal-name').get_attribute('list'),None)
                self.assertEqual(page.locator('#boq-node-modal [name=shape_reference]').count(),0)
                self.assertTrue(page.locator('#boq-modal-category').is_disabled())
                page.get_by_role('button',name='Cancel',exact=True).click()
                page.get_by_role('button',name='+ Add Level',exact=True).click()
                self.assertEqual(page.locator('#boq-modal-parent').input_value(),'31')
                self.assertFalse(page.locator('#boq-modal-choice').is_visible())
                self.assertEqual(page.locator('#boq-node-modal input:not([type=hidden]):visible, #boq-node-modal select:visible').count(),1)
                self.assertEqual(page.locator('#boq-modal-name').get_attribute('list'),'boq-level-names')
                self.assertEqual(page.locator('#boq-level-names option').evaluate_all('(options)=>options.map(o=>o.value)'),['LGF','GF'])
                fields=page.locator('#boq-node-form').evaluate('(f)=>Array.from(new FormData(f).keys())')
                self.assertFalse(any(key in fields for key in ('component_choice','custom_name','component_category','shape_reference')))
                page.locator('#boq-modal-name').fill('New Mezzanine')
                page.get_by_role('button',name='Cancel',exact=True).click()
                page.locator('tr[data-add-parent="32"] button[data-kind="component"]').click()
                self.assertEqual(page.locator('#boq-modal-parent').input_value(),'32')
                self.assertFalse(page.locator('select[name="parent_id"]').count())
                choice=page.locator('#boq-modal-choice');choice.select_option('custom')
                custom=page.locator('#boq-modal-custom')
                self.assertTrue(custom.is_visible());self.assertTrue(custom.is_enabled())
                self.assertTrue(custom.evaluate('(el)=>el.required'));custom.fill('Custom Pool')
                choice.select_option('foundation')
                self.assertFalse(custom.is_visible());self.assertFalse(custom.is_enabled())
                page.get_by_role('button',name='Cancel',exact=True).click()
                self.assertFalse(page.locator('#boq-node-modal').is_visible())
                self.assertTrue(page.locator('#boq-register-table').is_visible())
            finally:browser.close()

    def test_modal_saves_close_and_refresh_grouped_register_in_browser(self):
        from playwright.sync_api import sync_playwright
        from urllib.parse import urlsplit
        from werkzeug.datastructures import MultiDict
        from urllib.parse import parse_qsl
        self.install_mutation('project_boq_node_add')
        self.install_mutation('project_boq_node_update')
        self.app.add_url_rule('/stub/mechanic_bp.project_boq_node_add','modal_node_add_post',lambda:self.ns['project_boq_node_add'](request.args.get('project_id',type=int)),methods=['POST'])
        self.app.add_url_rule('/stub/mechanic_bp.project_boq_node_update','modal_node_update_post',lambda:self.ns['project_boq_node_update'](request.args.get('project_id',type=int),request.args.get('node_id',type=int)),methods=['POST'])
        state=self.state(21)
        state['direct_project_components']=[]
        self.compute.side_effect=lambda *a,**kw:state
        next_id=[50]
        def execute(query,values=None):
            sql=str(query);values=values or {};result=Mock();result.rowcount=1
            if 'FROM protrade_project_boq' in sql:
                result.mappings.return_value.first.return_value=state['project'] if values['pid']==21 else None
            elif 'INSERT INTO protrade_project_node' in sql:
                ident=next_id[0];next_id[0]+=1
                node=dict(id=ident,node_type=values['nt'],parent_id=values['par'],name=values['name'],shape_reference=values['shape'],component_category=values['cat'])
                state['nodes_by_id'][ident]=node
                if node['node_type']=='block':
                    node.update(levels=[],direct_components=[]);state['blocks'].append(node)
                elif node['node_type']=='level':
                    node['components']=[];state['levels'].append(node);state['nodes_by_id'][node['parent_id']]['levels'].append(node)
                else:
                    node['summary']=dict(total_cost=Decimal('0'),total_cost_display='0.00');state['components'].append(node)
                result.scalar_one.return_value=ident
            elif 'UPDATE protrade_project_node' in sql:
                node=state['nodes_by_id'][values['nid']];node['name']=values['name']
                if values['update_shape']:node['shape_reference']=values['shape']
                if values['cat']:node['component_category']=values['cat']
            elif 'MAX(sort_order)' in sql:result.scalar.return_value=0
            elif 'SELECT node_type' in sql:result.scalar.return_value=state['nodes_by_id'][values['nid']]['node_type']
            else:result.mappings.return_value.first.return_value=state['nodes_by_id'].get(values.get('nid'))
            return result
        self.db.execute.side_effect=execute
        with sync_playwright() as playwright:
            browser=playwright.chromium.launch()
            try:
                page=browser.new_page()
                def serve(route):
                    parts=urlsplit(route.request.url)
                    response=self.client.open(parts.path+('?' + parts.query if parts.query else ''),method=route.request.method,data=MultiDict(parse_qsl(route.request.post_data or '',keep_blank_values=True)),follow_redirects=True)
                    headers={'Content-Type':'text/html'}
                    if response.status_code in (301,302,303,307,308):headers['Location']=response.headers['Location']
                    route.fulfill(status=response.status_code,headers=headers,body=response.get_data())
                page.route('**/*',serve);page.goto('http://boq.test/mechanic/project-boq?shop_id=11')
                page.get_by_role('button',name='+ Add Block',exact=True).click();page.locator('#boq-modal-name').fill('Block Alpha')
                page.get_by_role('button',name='Save',exact=True).click();page.wait_for_load_state()
                self.assertFalse(page.locator('#boq-node-modal').is_visible())
                page.get_by_role('button',name='+ Add Level',exact=True).click();page.locator('#boq-modal-name').fill('LGF')
                page.get_by_role('button',name='Save',exact=True).click();page.wait_for_load_state()
                page.locator('tr[data-add-parent="51"] button[data-kind="component"]').click();page.locator('#boq-modal-choice').select_option('foundation')
                page.get_by_role('button',name='Save',exact=True).click();page.wait_for_load_state()
                component=page.get_by_role('button',name='Foundation / Footings',exact=True)
                self.assertTrue(component.is_visible());component.click()
                page.locator('#boq-modal-choice').select_option('custom');page.locator('#boq-modal-custom').fill('Custom Earthworks')
                page.get_by_role('button',name='Save',exact=True).click();page.wait_for_load_state()
                self.assertTrue(page.get_by_role('button',name='Custom Earthworks',exact=True).is_visible())
                self.assertFalse(page.locator('#boq-node-modal').is_visible())
                self.assertEqual(page.get_by_role('button',name='Block Alpha',exact=True).count(),1)
                self.assertEqual(page.get_by_role('button',name='LGF',exact=True).count(),1)
                self.assertIn('parent_id=51',page.get_by_role('link',name='Activity',exact=True).get_attribute('href'))
                self.assertEqual(state['nodes_by_id'][52]['component_category'],'foundation')
            finally:browser.close()

    def test_component_selection_associates_category_and_validates_parent(self):
        self.install_mutation('project_boq_node_add')
        self.ns['_owned_project']=lambda pid,uid: dict(id=21) if pid==21 else None
        self.db.execute.return_value.scalar.return_value=0
        self.db.execute.return_value.scalar_one.return_value=51
        import runpy
        catalogue=runpy.run_path(str(ROOT/'app/program_mechanic/project_boq_catalog.py'))
        for key,label in self.ns['COMPONENT_CATEGORIES']:
            self.db.reset_mock()
            response=self.client.post('/test/project_boq_node_add/21',data=dict(node_type='component',component_choice=key,next_tab='project_setup',shape_reference='ABCDE'))
            self.assertEqual(response.status_code,302)
            values=self.db.execute.call_args.args[1]
            self.assertEqual((values['name'],values['cat'],values['par'],values['shape']),(label,key,None,'ABCDE'))
            suggestions=catalogue['suggested_activities_for_component'](values['name'],values['cat'])
            if key == "earthworks":
                continue  # New component uses the Unified Price List, not another legacy catalogue.
            self.assertTrue(suggestions)
            self.assertTrue(all(a['category']==key for a in suggestions))
        self.client.post('/test/project_boq_node_add/21',data=dict(node_type='component',component_choice='custom',custom_name='Custom Pool'))
        self.assertEqual(self.db.execute.call_args.args[1]['name'],'Custom Pool')
        self.assertIsNone(self.db.execute.call_args.args[1]['cat'])
        self.assertEqual(self.client.post('/test/project_boq_node_add/21',data=dict(node_type='component',component_choice='foreign')).status_code,400)
        self.assertEqual(self.client.post('/test/project_boq_node_add/21',data=dict(node_type='level',name='Level 1')).status_code,400)
        self.db.execute.return_value.mappings.return_value.first.return_value=None
        self.assertEqual(self.client.post('/test/project_boq_node_add/21',data=dict(node_type='component',component_choice='foundation',parent_id=999)).status_code,404)
        self.assertEqual(self.client.post('/test/project_boq_node_add/999',data=dict(node_type='block',name='Foreign')).status_code,404)

    def test_project_save_preserves_hidden_values_and_generates_code_in_temp_tables(self):
        from dotenv import dotenv_values
        from sqlalchemy import create_engine
        from sqlalchemy.engine import make_url
        from sqlalchemy.pool import NullPool
        import os
        url=make_url(os.environ.get('PM_LEASE_TEST_DATABASE_URL') or dotenv_values(ROOT/'.env').get('DATABASE_URL'))
        self.assertIn(url.host,('localhost','127.0.0.1'))
        self.assertEqual(url.database,'ait_local_db')
        self.install_mutation('project_boq_update')
        self.install_mutation('project_boq_node_update')
        engine=create_engine(url,poolclass=NullPool)
        try:
            with engine.connect() as conn:
                conn.execute(text('CREATE TEMP TABLE protrade_project_boq (id integer PRIMARY KEY, user_id integer, business_id integer, shop_id integer, name text, project_code text, location text, description text, updated_at timestamp)'))
                conn.execute(text("INSERT INTO protrade_project_boq VALUES (21,1,5,11,'Old',NULL,'Old Location','Keep notes',NULL),(22,1,5,11,'Other','LEGACY-001',NULL,'Other notes',NULL),(99,2,6,12,'Foreign',NULL,NULL,NULL,NULL)"))
                conn.execute(text('CREATE TEMP TABLE protrade_project_node (id integer PRIMARY KEY, user_id integer, project_id integer, name text, shape_reference text, component_category text, updated_at timestamp, node_type text DEFAULT $$component$$)'))
                conn.execute(text("INSERT INTO protrade_project_node VALUES (31,1,21,'Old Block','ABCDE','foundation',NULL)"))
                conn.commit()
                self.ns['db']=SimpleNamespace(session=conn)
                for pid,code in ((21,'BOQ-000021'),(22,'LEGACY-001')):
                    response=self.client.post(f'/test/project_boq_update/{pid}',data=dict(name='Updated',location='New Location',project_code='TAMPER',shop_id='12',description='discard'))
                    self.assertEqual(response.status_code,302)
                    row=conn.execute(text('SELECT * FROM protrade_project_boq WHERE id=:id'),dict(id=pid)).mappings().one()
                    self.assertEqual(row['project_code'],code)
                    self.assertEqual(row['shop_id'],11)
                    self.assertEqual(row['business_id'],5)
                    self.assertEqual(row['description'],'Keep notes' if pid==21 else 'Other notes')
                    self.assertEqual(row['location'],'New Location')
                with self.app.test_request_context('/', method='POST', data=dict(name='Renamed')):
                    self.ns['project_boq_node_update'](21,31)
                node=conn.execute(text('SELECT * FROM protrade_project_node WHERE id=31')).mappings().one()
                self.assertEqual((node['name'],node['shape_reference'],node['component_category']),('Renamed','ABCDE','foundation'))
                with self.app.test_request_context('/',method='POST',data=dict(component_choice='foundation')):
                    self.ns['project_boq_node_update'](21,31)
                node=conn.execute(text('SELECT * FROM protrade_project_node WHERE id=31')).mappings().one()
                self.assertEqual((node['name'],node['shape_reference'],node['component_category']),('Foundation / Footings','ABCDE','foundation'))
                self.assertEqual(self.client.post('/test/project_boq_update/99',data=dict(name='Stolen')).status_code,404)
                conn.rollback()
        finally:engine.dispose()

    def hierarchy_state(self,pid):
        state=self.state(pid)
        levels=[dict(id=32,node_type='level',parent_id=31,name='LGF',components=[]),
                dict(id=33,node_type='level',parent_id=31,name='GF',components=[])]
        block=dict(id=31,node_type='block',parent_id=None,name='Block A',levels=levels,direct_components=[])
        state.update(blocks=[block],levels=levels,components=[],direct_project_components=[],
                     nodes_by_id={31:block,32:levels[0],33:levels[1]},
                     activities_by_component={}, measurements_by_component={},cost_items_by_component={})
        return state

    def test_grouped_component_rows_and_grand_total_with_exact_activity_context(self):
        state=self.hierarchy_state(21)
        for ident,parent,name,amount in ((41,32,'Earthworks','100'),(42,32,'Foundations','200'),(43,33,'Masonry','50')):
            component=dict(id=ident,node_type='component',parent_id=parent,name=name,summary=dict(total_cost=Decimal(amount),total_cost_display=amount+'.00'))
            state['components'].append(component);state['nodes_by_id'][ident]=component
        state['summaries']['project_total_cost_display']='350.00'
        self.compute.side_effect=lambda *a,**kw:state
        tree=html.fromstring(self.client.get('/mechanic/project-boq?shop_id=11').data)
        self.assertEqual(tree.xpath('//*[@id="boq-register-table"]/thead/tr/th/text()'),['Block','Level','Component','Activities','Action','Total'])
        self.assertEqual(len(tree.xpath('//button[normalize-space()="Block A"]')),1)
        self.assertEqual(len(tree.xpath('//button[normalize-space()="LGF"]')),1)
        self.assertEqual(len(tree.xpath('//button[normalize-space()="GF"]')),1)
        rows=tree.xpath('//tr[@data-component-id]')
        self.assertEqual([r.xpath('./td[3]/button/text()')[0] for r in rows],['Earthworks','Foundations','Masonry'])
        self.assertEqual([r.xpath('./td[6]/text()')[0] for r in rows],['R100.00','R200.00','R50.00'])
        self.assertEqual(tree.get_element_by_id('boq-grand-total').text,'R350.00')
        for row,ident,parent in zip(rows,(41,42,43),(32,32,33)):
            href=row.xpath('./td[4]/a/@href')[0]
            self.assertIn(f'component_id={ident}',href);self.assertIn(f'parent_id={parent}',href);self.assertIn('shop_id=11',href)
        self.assertTrue(tree.xpath('//tr[@data-add-parent="0"]'))
        self.assertEqual(self.client.get('/mechanic/project-boq?shop_id=11&tab=row_activity&parent_id=33&component_id=41').status_code,404)
        self.assertEqual(self.client.get('/mechanic/project-boq?shop_id=11&tab=row_components&parent_id=999').status_code,404)
        self.db.execute.assert_not_called()

    def test_combined_row_workspace_uses_one_component_and_close_returns_to_register(self):
        import runpy
        catalogue=runpy.run_path(str(ROOT/'app/program_mechanic/project_boq_catalog.py'))
        self.ns.update(suggested_activities_for_component=catalogue['suggested_activities_for_component'],
                       full_activity_catalogue_grouped=catalogue['full_activity_catalogue_grouped'])
        state=self.hierarchy_state(21)
        component=dict(id=41,node_type='component',parent_id=32,name='Foundation',component_category='foundation',
                       breadcrumb='Block A / LGF / Foundation',category_label='Foundation',
                       summary=dict(total_cost=Decimal('0'),total_cost_display='0.00',measurement_count=0,total_linear_display='0',total_area_display='0',total_volume_display='0'))
        state['components']=[component]
        state['nodes_by_id'][41]=component
        self.compute.side_effect=lambda *a,**kw:state
        response=self.client.get('/mechanic/project-boq?shop_id=11&tab=row_activity&parent_id=32')
        self.assertEqual(response.status_code,200)
        tree=html.fromstring(response.data)
        self.assertEqual(len(tree.xpath('//*[starts-with(@id,"workspace-")]')),1)
        self.assertTrue(tree.xpath('//*[@id="boq-activities"]'))
        self.assertFalse(tree.xpath('//*[@id="boq-costing"]'))
        self.assertFalse(tree.xpath('//select[@name="component_id" or @name="parent_id" or @name="shop_id"]'))
        self.assertEqual(set(tree.xpath('//input[@name="component_id"]/@value')),{'41'})
        close=tree.xpath('//a[normalize-space()="Close"]')
        self.assertEqual(len(close),1)
        self.assertIn('boq-register-table',self.client.get(close[0].get('href')).get_data(as_text=True))
        from playwright.sync_api import sync_playwright
        with sync_playwright() as playwright:
            browser=playwright.chromium.launch()
            try:
                page=browser.new_page()
                errors=[]
                page.on('pageerror',lambda error:errors.append(str(error)))
                costing=self.client.get('/mechanic/project-boq?shop_id=11&tab=costing&component_id=41')
                page.set_content(costing.get_data(as_text=True))
                before=page.locator('#pboq-meas-tbody tr').count()
                page.locator('#pboq-add-meas-row').click()
                self.assertEqual(page.locator('#pboq-meas-tbody tr').count(),before+1)
                self.assertEqual(page.locator('#pboq-direct-cost-form input[name="component_id"]').input_value(),'41')
                self.assertEqual(page.get_by_role('link',name='Close',exact=True).count(),1)
                self.assertEqual(errors,[])
            finally:browser.close()
        # Earlier save redirects infer the saved parent from component_id, never a stale selection.
        for tab in ('activities','measurements','costing'):
            legacy=self.client.get(f'/mechanic/project-boq?project_id=21&tab={tab}&component_id=41')
            self.assertEqual(legacy.status_code,200)
            self.assertIn('Block A / LGF / Foundation',legacy.get_data(as_text=True))
        self.assertEqual(self.client.get('/mechanic/project-boq?project_id=21&tab=row_activity&component_id=999').status_code,404)

    def price_groups(self):
        return [dict(category='building',label='Building',units=['Each','m','m2'],items=[dict(code='BUILD-STD-001',name='Shop Earthworks',unit='m',source_key='boq:5',rate_mode='split',material_rate='10',labour_rate='5',combined_rate=None),dict(code='BUILD-C-UNIQUE',name='Custom Shop Work',unit='Each',source_key='boq:6',rate_mode='combined',material_rate=None,labour_rate=None,combined_rate='99')]),dict(category='electrical',label='Electrical',units=['Each','m'],items=[dict(code='ELEC-STD-001',name='Shop Cable',unit='m',source_key='template:electrical:ELEC-STD-001',rate_mode='combined',combined_rate=None,material_rate=None,labour_rate=None)])]

    def test_unified_activity_dropdowns_editable_unit_and_register_rows(self):
        from playwright.sync_api import sync_playwright
        state=self.hierarchy_state(21)
        component=dict(id=41,node_type='component',parent_id=32,name='Foundation',component_category='building',breadcrumb='Block A / LGF / Foundation',summary=dict(total_cost=Decimal('0'),total_cost_display='0.00'))
        state['components']=[component];state['nodes_by_id'][41]=component
        state['activities_by_component']={41:[dict(id=61,activity_code='OLD-CODE',activity_name='Saved Work',category='building',unit='Days')]}
        self.compute.side_effect=lambda *a,**k:state
        self.ns['load_shop_activity_catalogue']=lambda *a,**k:self.price_groups()
        response=self.client.get('/mechanic/project-boq?shop_id=11&tab=row_activity&parent_id=32&component_id=41')
        self.assertEqual(response.status_code,200)
        self.assertNotIn('boq-register-table',response.get_data(as_text=True))
        with sync_playwright() as playwright:
            browser=playwright.chromium.launch()
            try:
                page=browser.new_page();page.set_content(response.get_data(as_text=True))
                self.assertEqual(page.locator('#boq-activity-category').input_value(),'building')
                self.assertEqual(page.locator('#boq-activity-choice option').all_text_contents(),['Custom Shop Work','Shop Earthworks'])
                self.assertEqual(page.locator('#boq-activity-unit option').all_text_contents(),['Each','m','m2'])
                self.assertEqual(page.locator('#boq-activity-unit').input_value(),'Each')
                page.locator('#boq-activity-choice').select_option('BUILD-STD-001')
                self.assertEqual(page.locator('#boq-activity-unit').input_value(),'m')
                page.locator('#boq-activity-unit').select_option('Each')
                self.assertEqual(page.locator('#boq-activity-unit').input_value(),'Each')
                page.locator('#boq-activity-category').select_option('electrical')
                self.assertEqual(page.locator('#boq-activity-choice').input_value(),'ELEC-STD-001')
                self.assertEqual(page.locator('#boq-activity-unit').input_value(),'m')
                register=self.client.get('/mechanic/project-boq?shop_id=11')
                page.set_content(register.get_data(as_text=True))
                component_names=page.locator('#boq-modal-choice option').all_text_contents()[1:-1]
                self.assertEqual(component_names,sorted(component_names,key=str.casefold))
                page.get_by_role('button',name='OLD-CODE',exact=True).click()
                self.assertTrue(page.locator('#boq-activity-reference').is_visible())
                self.assertEqual(page.locator('#boq-reference-rows tr[aria-selected=true] td').first.inner_text(),'OLD-CODE')
                self.assertIn('BUILD-STD-001',page.locator('#boq-reference-rows').inner_text())
                reference_names=page.locator('#boq-reference-rows tr td:nth-child(2)').all_text_contents()
                self.assertEqual(reference_names,sorted(reference_names,key=str.casefold))
                self.assertTrue(page.get_by_role('link',name='Cost',exact=True).is_visible())
            finally:browser.close()

    def test_activity_add_uses_shop_rates_editable_units_stable_codes_and_ownership(self):
        self.install_mutation('project_boq_activities_add')
        self.ns['load_shop_activity_catalogue']=lambda *a,**k:self.price_groups()
        self.ns['DIRECT_COMPONENT_LUMPSUM_CODE']='DIRECT-COMPONENT-LUMPSUM'
        self.ns['_owned_project']=lambda pid,uid:dict(id=21,shop_id=11) if pid==21 else None
        existing=[];inserted=[]
        def execute(query,values=None):
            sql=str(query);result=Mock()
            if 'SELECT id FROM protrade_project_node' in sql:result.scalar.return_value=41 if values['cid']==41 else None
            elif 'SELECT activity_code' in sql:result.all.return_value=[(code,'building') for code in existing]
            elif 'MAX(sort_order)' in sql:result.scalar.return_value=0
            elif 'INSERT INTO protrade_project_activity' in sql:
                inserted.append(('activity',values));result.scalar_one.return_value=61
            elif 'INSERT INTO protrade_project_cost_item' in sql:inserted.append(('cost',values))
            return result
        self.db.execute.side_effect=execute
        values={'component_id':'41','price_category':'building','activity_code[]':'BUILD-STD-001','activity_unit':'Each','combined_rate':'TAMPER'}
        response=self.client.post('/test/project_boq_activities_add/21',data=values)
        self.assertEqual(response.status_code,302);self.assertIn('tab=boq_register',response.headers['Location'])
        self.assertEqual(inserted[0][1]['code'],'BUILD-STD-001')
        self.assertEqual(inserted[0][1]['unit'],'Each')
        self.assertEqual((inserted[1][1]['mr'],inserted[1][1]['lr'],inserted[1][1]['cr'],inserted[1][1]['source']),('10','5',None,'boq:5'))
        existing.append('BUILD-STD-001');inserted.clear()
        self.client.post('/test/project_boq_activities_add/21',data=values);self.assertEqual(inserted,[])
        values['activity_code[]']='BUILD-C-UNIQUE'
        self.client.post('/test/project_boq_activities_add/21',data=values)
        self.assertEqual(inserted[0][1]['code'],'BUILD-C-UNIQUE');self.assertEqual(inserted[1][1]['cr'],'99')
        self.assertEqual(self.client.post('/test/project_boq_activities_add/21',data=dict(component_id=999)).status_code,404)
        self.assertEqual(self.client.post('/test/project_boq_activities_add/999',data=dict(component_id=41)).status_code,404)
        self.assertEqual(self.client.post('/test/project_boq_activities_add/21',data=dict(component_id=41,price_category='private',**{'activity_code[]':'OTHER'})).status_code,400)

    def test_canonical_price_list_adapter_reuses_definitions_and_shop_owned_rates(self):
        import runpy
        canonical=runpy.run_path(str(ROOT/'app/protrade_boq_catalog.py'))
        class Query:
            def __init__(self,rows):self.rows=rows
            def filter_by(self,**values):return Query([r for r in self.rows if all(getattr(r,k)==v for k,v in values.items())])
            def first(self):return self.rows[0] if self.rows else None
            def order_by(self,*args):return self
            def all(self):return list(self.rows)
        shops=[SimpleNamespace(id=11,user_id=1,trade='boq'),SimpleNamespace(id=12,user_id=1,trade='boq'),SimpleNamespace(id=13,user_id=2,trade='boq')]
        prices=[SimpleNamespace(id=5,user_id=1,shop_id=11,trade='building',code='BUILD-STD-001',description='Own Price',unit='m',material_rate=Decimal('12'),labour_rate=Decimal('3'),combined_rate=None,legacy_part_id=None),SimpleNamespace(id=6,user_id=1,shop_id=12,trade='building',code='BUILD-STD-001',description='Other Price',unit='Each',material_rate=None,labour_rate=None,combined_rate=Decimal('999'),legacy_part_id=None)]
        node=function('app/program_mechanic/project_boq.py','load_shop_activity_catalogue')
        node.body=[n for n in node.body if not isinstance(n,ast.ImportFrom)]
        for arg in node.args.args:arg.annotation=None
        ns=dict(MechShop=SimpleNamespace(query=Query(shops)),ProTradeBoqItem=SimpleNamespace(query=Query(prices),id='id'),MechCatalogPart=None,selected_price_list=lambda shop:[],quotation_catalogue=canonical['quotation_catalogue'],UNITS=canonical['UNITS'])
        exec(compile(ast.Module(body=[node],type_ignores=[]),'actual_unified_adapter','exec'),ns)
        groups=ns['load_shop_activity_catalogue'](1,11)
        item=next(i for g in groups for i in g['items'] if i['code']=='BUILD-STD-001')
        self.assertEqual((item['name'],item['unit'],item['material_rate'],item['labour_rate'],item['combined_rate']),('Own Price','m','12','3',None))
        self.assertEqual(item['source_key'],'boq:5')
        second=next(i for g in ns['load_shop_activity_catalogue'](1,12) for i in g['items'] if i['code']=='BUILD-STD-001')
        self.assertEqual(second['combined_rate'],'999')
        self.assertFalse(any(i['code'].startswith('FND-') for g in groups for i in g['items']))
        with self.assertRaises(LookupError):ns['load_shop_activity_catalogue'](1,13)
        self.assertEqual(prices[0].description,'Own Price')

    def test_scoped_cost_view_hides_other_activity_and_preserves_register_totals(self):
        state=self.hierarchy_state(21)
        component=dict(id=41,node_type='component',parent_id=32,name='Foundation',summary=dict(total_cost=Decimal('30'),total_cost_display='30.00',incomplete_count=0,total_linear_display='0',total_area_display='0',total_volume_display='0'))
        state['components']=[component];state['nodes_by_id'][41]=component
        acts=[dict(id=61,activity_code='BUILD-STD-001',activity_name='First Work',unit='Each',category='building'),dict(id=62,activity_code='OLD-CODE',activity_name='Second Work',unit='Each',category='legacy')]
        state['activities_by_component']={41:acts}
        state['cost_items_by_component']={41:[dict(id=101,activity_id=61,amount_exact=Decimal('10'),activity_name='First Work',unit='Each',is_incomplete=False,rate_mode='combined'),dict(id=102,activity_id=62,amount_exact=Decimal('20'),activity_name='Second Work',unit='Each',is_incomplete=False,rate_mode='combined')]}
        self.compute.side_effect=lambda *a,**k:state
        self.ns['load_shop_activity_catalogue']=lambda *a,**k:self.price_groups()
        response=self.client.get('/mechanic/project-boq?shop_id=11&tab=activity_cost&parent_id=32&component_id=41&activity_id=61')
        self.assertEqual(response.status_code,200)
        tree=html.fromstring(response.data)
        self.assertFalse(tree.xpath('//*[@id="boq-register-table"]'))
        self.assertEqual(tree.xpath('//input[@name="cost_item_id[]"]/@value'),['101'])
        self.assertFalse(tree.xpath('//*[@id="pboq-direct-cost-form"]'))
        self.assertIn('activity_id=61',tree.get_element_by_id('pboq-costing-form').get('action'))
        self.assertEqual(len(state['cost_items_by_component'][41]),2)
        register=html.fromstring(self.client.get(tree.xpath('//a[normalize-space()="Close"]')[0].get('href')).data)
        self.assertEqual(register.xpath('//tr[@data-activity-id]/td[6]/text()'),['R10.00','R20.00'])
        self.assertEqual(self.client.get('/mechanic/project-boq?shop_id=11&tab=activity_cost&component_id=41&activity_id=999').status_code,404)
        self.assertEqual(self.client.get('/mechanic/project-boq?shop_id=12&project_id=21&tab=activity_cost&component_id=41&activity_id=61').status_code,404)

    def test_scoped_cost_save_only_updates_chosen_activity_in_temp_tables(self):
        from dotenv import dotenv_values
        from sqlalchemy import create_engine
        from sqlalchemy.engine import make_url
        from sqlalchemy.pool import NullPool
        import os
        url=make_url(os.environ.get('PM_LEASE_TEST_DATABASE_URL') or dotenv_values(ROOT/'.env').get('DATABASE_URL'))
        self.assertIn(url.host,('localhost','127.0.0.1'));self.assertEqual(url.database,'ait_local_db')
        self.install_mutation('project_boq_costing_save')
        self.ns['parse_decimal']=lambda value,**kwargs:Decimal(value) if value else None
        engine=create_engine(url,poolclass=NullPool)
        try:
            with engine.connect() as conn:
                conn.execute(text('CREATE TEMP TABLE protrade_project_boq (id integer PRIMARY KEY,user_id integer,business_id integer,shop_id integer,name text,updated_at timestamp)'))
                conn.execute(text("INSERT INTO protrade_project_boq VALUES (21,1,5,11,'Existing',NULL)"))
                conn.execute(text('CREATE TEMP TABLE protrade_project_activity (id integer, project_id integer, component_id integer,user_id integer)'))
                conn.execute(text('INSERT INTO protrade_project_activity VALUES (61,21,41,1),(62,21,41,1),(63,21,42,2)'))
                conn.execute(text('CREATE TEMP TABLE mech_shops (id integer,user_id integer)'))
                conn.execute(text('INSERT INTO mech_shops VALUES (11,1)'))
                conn.execute(text('CREATE TEMP TABLE protrade_project_measurement (id integer,project_id integer,component_id integer,user_id integer)'))
                conn.execute(text('CREATE TEMP TABLE protrade_project_cost_item (id integer,project_id integer,component_id integer,activity_id integer,user_id integer,measurement_id integer,description text,unit text,quantity_mode text,allowance_factor numeric,sides_count numeric,extra_length_m numeric,extra_width_m numeric,extra_height_m numeric,manual_quantity numeric,rate_mode text,combined_rate numeric,material_rate numeric,labour_rate numeric,price_list_source text,material_spec text,updated_at timestamp)'))
                conn.execute(text('INSERT INTO protrade_project_cost_item (id,project_id,component_id,activity_id,user_id,combined_rate) VALUES (101,21,41,61,1,5),(102,21,41,62,1,9)'))
                conn.commit();self.ns['db']=SimpleNamespace(session=conn)
                values={'component_id':'41','activity_id':'61','cost_item_id[]':['101','102'],'item_101_combined_rate':'77','item_101_manual_quantity':'3','item_101_quantity_mode':'manual','item_101_unit':'Hours','item_101_description':'My shop custom specification','item_102_combined_rate':'88'}
                response=self.client.post('/test/project_boq_costing_save/21',data=values)
                self.assertEqual(response.status_code,302);self.assertIn('tab=boq_register',response.headers['Location'])
                rates=conn.execute(text('SELECT combined_rate FROM protrade_project_cost_item ORDER BY id')).scalars().all()
                self.assertEqual(rates,[Decimal('77'),Decimal('9')])
                amended=dict(values,item_101_unit='Days')
                self.assertEqual(self.client.post('/test/project_boq_costing_save/21',data=amended).status_code,302)
                self.assertEqual(conn.execute(text('SELECT unit FROM protrade_project_cost_item WHERE id=101')).scalar(),'Days')
                self.assertEqual(self.client.post('/test/project_boq_costing_save/21',data=values).status_code,302)
                self.assertEqual(conn.execute(text('SELECT manual_quantity,unit,description FROM protrade_project_cost_item WHERE id=101')).one(),(Decimal('3'),'Hours','My shop custom specification'))
                for invalid in ('63','bad'):
                    values['activity_id']=invalid
                    self.assertEqual(self.client.post('/test/project_boq_costing_save/21',data=values).status_code,404)
                conn.rollback()
        finally:engine.dispose()

    def test_measurement_save_refreshes_row_total_using_existing_calculations(self):
        from dotenv import dotenv_values
        from sqlalchemy import create_engine
        from sqlalchemy.engine import make_url
        from sqlalchemy.pool import NullPool
        from decimal import ROUND_HALF_UP, InvalidOperation
        import os
        url=make_url(os.environ.get('PM_LEASE_TEST_DATABASE_URL') or dotenv_values(ROOT/'.env').get('DATABASE_URL'))
        self.assertIn(url.host,('localhost','127.0.0.1'))
        self.assertEqual(url.database,'ait_local_db')
        calc=dict(Decimal=Decimal,ROUND_HALF_UP=ROUND_HALF_UP,InvalidOperation=InvalidOperation,
                  TWO_DP=Decimal('.01'),ZERO=Decimal('0'),ONE=Decimal('1'),QUANTITY_MODE_LABELS={})
        for name in ('parse_decimal','round_2dp','fmt_money','fmt_qty','fmt_dim','evaluate_measurement_row','_measurement_quantity_contribution','evaluate_cost_item'):
            node=function('app/program_mechanic/project_boq.py',name)
            node.returns=None
            for arg in node.args.args+node.args.kwonlyargs:arg.annotation=None
            exec(compile(ast.Module(body=[node],type_ignores=[]),'existing_calculation','exec'),calc)
        self.ns.update(parse_decimal=calc['parse_decimal'],ONE=Decimal('1'),
                       suggested_activities_for_component=lambda *a:[],full_activity_catalogue_grouped=lambda:[])
        self.install_mutation('project_boq_measurements_save')
        engine=create_engine(url,poolclass=NullPool)
        try:
            with engine.connect() as conn:
                conn.execute(text('CREATE TEMP TABLE protrade_project_boq (id integer PRIMARY KEY,user_id integer,business_id integer,shop_id integer,name text,updated_at timestamp)'))
                conn.execute(text("INSERT INTO protrade_project_boq VALUES (21,1,5,11,'Saved Project',NULL)"))
                conn.execute(text('CREATE TEMP TABLE protrade_project_node (id integer PRIMARY KEY, project_id integer, user_id integer, node_type text)'))
                conn.execute(text("INSERT INTO protrade_project_node VALUES (41,21,1,'component')"))
                conn.execute(text('CREATE TEMP TABLE protrade_project_measurement (id serial PRIMARY KEY, project_id integer, component_id integer,user_id integer,reference text,description text,quantity numeric,length_m numeric,width_m numeric,height_depth_m numeric,direct_linear_m numeric,direct_area_m2 numeric,direct_volume_m3 numeric,sort_order integer,updated_at timestamp)'))
                conn.commit()
                self.ns['db']=SimpleNamespace(session=conn)
                def load_state(*args,**kwargs):
                    state=self.hierarchy_state(21)
                    measurements=[calc['evaluate_measurement_row'](dict(r,dependent_cost_count=1)) for r in conn.execute(text('SELECT * FROM protrade_project_measurement')).mappings()]
                    item=calc['evaluate_cost_item'](dict(quantity_mode='volume',combined_rate='100'),measurements,{m['id']:m for m in measurements},dict(activity_name='Concrete',activity_code='TEST',category='foundation'))
                    component=dict(id=41,node_type='component',name='Foundation',parent_id=32,component_category='foundation',
                        breadcrumb='Block A / LGF / Foundation',category_label='Foundation',summary=dict(total_cost=item['amount_exact'] or Decimal('0'),total_cost_display=item['amount_display'],measurement_count=len(measurements),total_linear_display='0',total_area_display='0',total_volume_display='0'))
                    state['summaries']['project_total_cost_display']=item['amount_display']
                    state['components']=[component]
                    state['nodes_by_id'][41]=component
                    state['measurements']=measurements
                    state['measurements_by_component']={41:measurements}
                    return state
                self.compute.side_effect=load_state
                for length,total in (('3','R300.00'),('4','R400.00')):
                    conn.execute(text('DELETE FROM protrade_project_measurement'))
                    conn.commit()
                    response=self.client.post('/test/project_boq_measurements_save/21',data={'component_id':'41','reference[]':'AB','quantity[]':'2','length_m[]':length,'width_m[]':'1','height_depth_m[]':'0.5'})
                    self.assertEqual(response.status_code,302)
                    saved=html.fromstring(self.client.get(response.headers['Location']).data)
                    close=saved.xpath('//a[normalize-space()="Close"]')[0]
                    register=html.fromstring(self.client.get(close.get('href')).data)
                    self.assertEqual(register.xpath('//tr[@data-component-id]/td[6]/text()'),[total])
                conn.rollback()
        finally:engine.dispose()

    def test_initialisation_is_locked_idempotent_and_never_commits(self):
        node=function('app/program_mechanic/project_boq.py','initialise_shop_boq')
        # Remove annotations to load the actual body without importing the application.
        node.returns=None
        for arg in node.args.args:arg.annotation=None
        ns=dict(text=text,db=None,project_boq_schema_ready=lambda sess:True,resolve_pt_local_currency=Mock(return_value={'currency_code':'BWP'}))
        exec(compile(ast.Module(body=[node],type_ignores=[]),'actual_initialiser','exec'),ns)
        shop=dict(id=11,trade='boq',business_id=5,business_name='First')
        for existing in (None,21):
            ns['resolve_pt_local_currency'].reset_mock()
            sess=Mock()
            sess.execute.return_value.mappings.return_value.first.return_value=shop
            sess.execute.return_value.scalar.side_effect=[existing]
            sess.execute.return_value.scalar_one.return_value=25
            self.assertEqual(ns['initialise_shop_boq'](1,11,session=sess),existing or 25)
            calls=sess.execute.call_args_list
            self.assertIn('FOR UPDATE',str(calls[0].args[0]))
            self.assertNotIn('currency',str(calls[0].args[0]))
            if existing is None:
                ns['resolve_pt_local_currency'].assert_called_once_with(user_id=1,prefer_enrollment=True,session=sess)
                self.assertEqual(calls[-1].args[1]['currency'],'BWP')
            else:
                ns['resolve_pt_local_currency'].assert_not_called()
            self.assertEqual(len(calls),3 if existing is None else 2)
            self.assertTrue(all('UPDATE protrade_project' not in str(c.args[0]) for c in calls))
            sess.commit.assert_not_called()
        ns['project_boq_schema_ready']=lambda sess:False
        sess=Mock()
        self.assertIsNone(ns['initialise_shop_boq'](1,11,session=sess))
        sess.execute.assert_not_called()

    def test_initialisation_in_local_temporary_tables_preserves_records(self):
        from dotenv import dotenv_values
        from sqlalchemy import create_engine
        from sqlalchemy.engine import make_url
        from sqlalchemy.pool import NullPool
        import os
        value=os.environ.get('PM_LEASE_TEST_DATABASE_URL') or dotenv_values(ROOT/'.env').get('DATABASE_URL')
        url=make_url(value)
        self.assertIn(url.host,('localhost','127.0.0.1'))
        self.assertEqual(url.database,'ait_local_db')
        node=function('app/program_mechanic/project_boq.py','initialise_shop_boq')
        node.returns=None
        for arg in node.args.args:arg.annotation=None
        ns=dict(text=text,db=None,project_boq_schema_ready=lambda sess:True,resolve_pt_local_currency=Mock(return_value={'currency_code':'BWP'}))
        exec(compile(ast.Module(body=[node],type_ignores=[]),'actual_initialiser','exec'),ns)
        engine=create_engine(url,poolclass=NullPool)
        try:
            with engine.connect() as conn:
                conn.execute(text('CREATE TEMP TABLE mech_shops (id integer PRIMARY KEY, user_id integer, business_id integer, business_name text, trade text)'))
                conn.execute(text('CREATE TEMP TABLE protrade_project_boq (id serial PRIMARY KEY, user_id integer, business_id integer, shop_id integer, name text, currency_code text, is_archived boolean DEFAULT false)'))
                conn.execute(text("INSERT INTO mech_shops VALUES (11,1,5,'First','boq'),(12,2,6,'Foreign','boq')"))
                conn.commit()
                pid=ns['initialise_shop_boq'](1,11,session=conn)
                conn.commit()
                self.assertEqual(conn.execute(text('SELECT currency_code FROM protrade_project_boq WHERE id=:id'),dict(id=pid)).scalar(),'BWP')
                self.assertEqual(ns['initialise_shop_boq'](1,11,session=conn),pid)
                conn.execute(text('UPDATE protrade_project_boq SET is_archived=true WHERE id=:id'),dict(id=pid))
                self.assertEqual(ns['initialise_shop_boq'](1,11,session=conn),pid)
                self.assertEqual(conn.execute(text('SELECT count(*) FROM protrade_project_boq')).scalar(),1)
                self.assertEqual(conn.execute(text('SELECT name FROM protrade_project_boq')).scalar(),'First')
                with self.assertRaises(LookupError):ns['initialise_shop_boq'](1,12,session=conn)
                conn.rollback()
        finally:
            engine.dispose()


    def test_unit_driven_costing_browser_quantity_sum_dimensions_rates_and_mobile(self):
        import runpy
        from playwright.sync_api import sync_playwright
        catalogue=runpy.run_path(str(ROOT/'app/program_mechanic/project_boq_catalog.py'))
        self.ns['PROJECT_BOQ_UNITS']=catalogue['PROJECT_BOQ_UNITS']
        self.ns['QUANTITY_MODE_CHOICES']=catalogue['QUANTITY_MODE_CHOICES']
        state=self.hierarchy_state(21)
        component=dict(id=41,node_type='component',parent_id=32,name='Foundation',summary=dict(total_cost=Decimal('20'),total_cost_display='20.00',incomplete_count=0))
        state['components']=[component];state['nodes_by_id'][41]=component
        state['activities_by_component']={41:[dict(id=61,activity_code='BUILD-STD-001',activity_name='Saved work',unit='Hours',category='building')]}
        state['cost_items_by_component']={41:[dict(id=101,activity_id=61,activity_name='Saved work',unit='Hours',quantity_mode='manual',manual_quantity=Decimal('2'),combined_rate=Decimal('10'),rate_mode='combined',is_incomplete=False,amount_exact=Decimal('20'),computed_qty=Decimal('2'),computed_qty_display='2.00')]}
        self.compute.side_effect=lambda *a,**k:state
        response=self.client.get('/mechanic/project-boq?shop_id=11&tab=activity_cost&component_id=41&activity_id=61')
        self.assertEqual(response.status_code,200)
        register=html.fromstring(self.client.get('/mechanic/project-boq?shop_id=11').data)
        self.assertEqual(register.xpath('normalize-space(//tr[@data-activity-id]/td[4])'),'BUILD-STD-001')
        self.assertEqual(register.xpath('normalize-space(//tr[@data-activity-id]/td[5])'),'Cost')
        with sync_playwright() as pw:
            browser=pw.chromium.launch()
            try:
                page=browser.new_page(viewport=dict(width=375,height=850))
                errors=[];page.on('pageerror',lambda error:errors.append(str(error)))
                page.set_content(response.get_data(as_text=True))
                page.add_style_tag(path=str(ROOT/'app/static/css/boq_unit_costing.css'))
                page.add_script_tag(path=str(ROOT/'app/static/js/boq_unit_costing.js'))
                page.locator('[data-edit-item="101"]').click()
                unit=page.locator('[name="item_101_unit"]')
                quantity=page.locator('[name="item_101_manual_quantity"]')
                rate=page.locator('[name="item_101_combined_rate"]')
                amount=page.locator('[data-amount-output]')
                self.assertEqual(amount.inner_text(),'20.00')
                self.assertEqual(quantity.input_value(),'2.00')
                self.assertEqual(rate.input_value(),'10.00')
                for u in ('Hours','Days','Each','Loads','kg','t'):
                    unit.select_option(u);quantity.fill('3');rate.fill('12.50')
                    self.assertEqual(amount.inner_text(),'37.50')
                    self.assertFalse(page.locator('[name="item_101_allowance_factor"]').is_visible())
                    self.assertFalse(page.locator('details:not([data-item-editor]):has([data-dimension])').is_visible())
                unit.select_option('Sum');rate.fill('425')
                self.assertFalse(quantity.is_visible());self.assertEqual(amount.inner_text(),'425.00')
                for u,expected in (('m','20.00'),('m\u00b2','60.00'),('m\u00b3','240.00')):
                    unit.select_option(u);rate.fill('10')
                    calc=page.locator('details:not([data-item-editor]):has([data-dimension])');calc.locator('summary').click()
                    calc.locator('[data-dimension="0"]').fill('2')
                    if u != 'm':calc.locator('[data-dimension="1"]').fill('3')
                    if u == 'm\u00b3':calc.locator('[data-dimension="2"]').fill('4')
                    calc.get_by_role('button').click()
                    self.assertEqual(amount.inner_text(),expected)
                    calc.locator('summary').click()
                page.locator('[name="item_101_rate_mode"][value="split"]').check()
                page.locator('[name="item_101_material_rate"]').fill('2')
                page.locator('[name="item_101_labour_rate"]').fill('3')
                self.assertEqual(amount.inner_text(),'120.00')
                self.assertFalse(rate.is_visible())
                # Existing linked modes remain available and retain their parameters.
                page.locator('details').filter(has=page.locator('summary',has_text='Calculation options')).last.locator('summary').click()
                page.locator('[name="item_101_quantity_mode"]').select_option('activity_dimensions')
                page.locator('[name="item_101_extra_length_m"]').fill('2')
                page.locator('[name="item_101_extra_width_m"]').fill('4')
                page.locator('[name="item_101_extra_height_m"]').fill('5')
                self.assertEqual(amount.inner_text(),'200.00')
                page.locator('[name="item_101_quantity_mode"]').select_option('volume_allowance')
                self.assertTrue(page.locator('[name="item_101_allowance_factor"]').is_visible())
                self.assertFalse(page.locator('[name="item_101_sides_count"]').is_visible())
                self.assertTrue(page.locator('#workspace-activity-cost').evaluate('(el) => el.scrollWidth <= el.clientWidth'))
                self.assertEqual(errors,[])
            finally:browser.close()

    def test_specification_search_layout_and_two_decimal_precision_browser(self):
        import runpy
        from playwright.sync_api import sync_playwright
        catalogue=runpy.run_path(str(ROOT/'app/program_mechanic/project_boq_catalog.py'))
        self.ns['PROJECT_BOQ_UNITS']=catalogue['PROJECT_BOQ_UNITS']
        self.ns['QUANTITY_MODE_CHOICES']=catalogue['QUANTITY_MODE_CHOICES']
        state=self.hierarchy_state(21)
        component=dict(id=41,node_type='component',parent_id=32,name='Foundation',summary=dict(total_cost=Decimal('0'),total_cost_display='0.00',incomplete_count=0))
        state['components']=[component];state['nodes_by_id'][41]=component
        state['activities_by_component']={41:[dict(id=61,activity_code='BUILD-STD-001',activity_name='Saved work',unit='Hours',category='building')]}
        state['cost_items_by_component']={41:[dict(id=101,activity_id=61,activity_name='Saved work',description='Earlier saved text',price_list_source='boq:97',material_spec='Preserved earlier material grouping',unit='Hours',quantity_mode='manual',manual_quantity=Decimal('2.34567'),combined_rate=Decimal('9.87654'),rate_mode='combined',is_incomplete=False,amount_exact=Decimal('0'))]}
        self.compute.side_effect=lambda *a,**k:state
        self.ns['load_shop_price_list_options']=lambda *a,**k:[dict(source_key='boq:5',code='BUILD-STD-001-001',parent_activity_code='BUILD-STD-001',description=desc,trade=cat,unit=unit,label=desc,rate_mode='combined',combined_rate='12.34567',material_rate=None,labour_rate=None) for desc,cat,unit in [('Price List hourly description','building','Hours'),('Wrong unit','building','Each'),('Wrong category','plumbing','Hours')]] + [dict(source_key='boq:97',code='OTHER',parent_activity_code=None,description='Unrelated legacy item',trade='building',unit='Hours'),dict(source_key='boq:98',code='OTHER-001',parent_activity_code='OTHER',description='Other activity item',trade='building',unit='Hours')]
        self.ns['load_shop_boq_specifications']=lambda *a,**k:[dict(activity_code=code,category='building',unit='Hours',description=desc) for code,desc in [('BUILD-STD-001','Saved in another project'),('OTHER','Wrong activity')]]
        response=self.client.get('/mechanic/project-boq?shop_id=11&tab=activity_cost&component_id=41&activity_id=61')
        self.assertEqual(response.status_code,200)
        tree=html.fromstring(response.data)
        self.assertEqual(tree.xpath('normalize-space(//*[@id="workspace-activity-cost"]//h2)'),'Measurements & Costing')
        self.assertEqual(tree.xpath('normalize-space(//*[@id="boq-cost-activity"])'),'BUILD-STD-001 / Saved work')
        self.assertIn('Item Costing',tree.xpath('normalize-space(//h1)'))
        self.assertNotIn('Unrelated legacy item',response.get_data(as_text=True))
        self.assertIn('OTHER',tree.xpath('normalize-space(//*[@id="boq-captured-items"]//tbody)'))
        self.assertNotIn('Other activity item',response.get_data(as_text=True))
        self.assertNotIn('Wrong activity',response.get_data(as_text=True))
        self.assertTrue(tree.xpath('//*[@id="workspace-activity-cost"]/div[1]/a[normalize-space()="Close"]'))
        self.assertTrue(tree.xpath('//*[@id="boq-project-back-btn"][normalize-space()="Back"]'))
        with sync_playwright() as pw:
            browser=pw.chromium.launch()
            try:
                page=browser.new_page(viewport=dict(width=800,height=900))
                errors=[];page.on('pageerror',lambda error:errors.append(str(error)))
                page.set_content(response.get_data(as_text=True))
                page.add_style_tag(path=str(ROOT/'app/static/css/boq_unit_costing.css'))
                page.add_script_tag(path=str(ROOT/'app/static/js/boq_unit_costing.js'))
                page.locator('[data-edit-item="101"]').click()
                capture_form=page.locator('#boq-add-item-form')
                self.assertEqual(capture_form.locator('select[name="price_list_source"]').count(),0)
                arrow=capture_form.get_by_role('button',name='Show descriptions')
                self.assertTrue(arrow.is_visible())
                arrow.click()
                options=capture_form.locator('[role="listbox"] [role="option"]')
                self.assertEqual(options.all_text_contents(),['Price List hourly description','Wrong unit'])
                capture_form.locator('[name="description"]').fill('hourly')
                self.assertEqual(options.all_text_contents(),['Price List hourly description'])
                capture_form.locator('[name="description"]').press('ArrowDown')
                capture_form.locator('[name="description"]').press('Enter')
                self.assertEqual(capture_form.locator('[name="description"]').input_value(),'Price List hourly description')
                self.assertFalse(capture_form.locator('[role="listbox"]').is_visible())
                arrow.click()
                capture_form.get_by_role('option',name='Wrong unit',exact=True).click()
                self.assertEqual(capture_form.locator('[name="description"]').input_value(),'Wrong unit')
                arrow.click();capture_form.locator('[name="description"]').press('Escape')
                self.assertEqual(capture_form.locator('[role="combobox"]').get_attribute('aria-expanded'),'false')
                self.assertEqual(page.locator('[name$="rate_confirmed"]').count(),0)
                unit_names=capture_form.locator('[name="unit"] option').all_text_contents()
                self.assertEqual(unit_names,sorted(unit_names,key=str.casefold))
                capture_form.locator('[name="unit"]').select_option('Hours')
                capture_form.locator('[name="description"]').fill('Price List hourly description')
                self.assertEqual(capture_form.locator('[name="unit"]').input_value(),'Hours')
                self.assertEqual(capture_form.locator('[name="item_code"]').input_value(),'BUILD-STD-001-001')
                self.assertEqual(capture_form.locator('[name="unit_id"]').input_value(),'UNIT-006')
                self.assertEqual(capture_form.locator('[name="rate"]').input_value(),'12.35')
                capture_form.locator('[name="unit"]').select_option('Days')
                self.assertEqual(capture_form.locator('[name="rate"]').input_value(),'')
                capture_form.locator('[name="rate"]').fill('10')
                self.assertTrue(capture_form.evaluate('(f)=>f.checkValidity()'))
                capture_form.locator('[name="unit"]').select_option('m\u00b3')
                capture_form.locator('#boq-add-dimensions summary').click()
                for i,value in enumerate(('1.2','2','3')):capture_form.locator(f'[data-add-dimension="{i}"]').fill(value)
                capture_form.locator('#boq-use-add-dimensions').click()
                self.assertEqual(capture_form.locator('[name="quantity"]').input_value(),'7.20')
                capture_form.locator('[name="description"]').fill('Unavailable custom work')
                self.assertEqual(capture_form.locator('[name="item_code"]').input_value(),'')
                capture_form.locator('[name="rate"]').fill('2.34567')
                capture_form.locator('[name="rate"]').blur()
                self.assertEqual(capture_form.locator('[name="rate"]').input_value(),'2.35')
                self.assertTrue(capture_form.evaluate('(f)=>f.checkValidity()'))
                self.assertEqual(page.locator('#boq-captured-items th').all_text_contents(),['Description','Unit','Qty','Rate','Total','Remove'])
                self.assertNotIn('Advanced linked calculation',page.content())
                self.assertEqual(page.locator('#boq-add-item-form').evaluate('(el)=>getComputedStyle(el).backgroundColor'),'rgb(234, 245, 255)')
                picker=page.locator('[data-spec-picker]')
                self.assertEqual(picker.locator('option').all_text_contents(),['Select description / specification','Earlier saved text','Price List hourly description','Saved in another project','Wrong unit','+ Custom'])
                page.locator('[data-spec-search]').fill('hourly')
                self.assertEqual(picker.locator('option').all_text_contents(),['Select description / specification','Price List hourly description','+ Custom'])
                picker.select_option('Price List hourly description')
                self.assertEqual(page.locator('[name="item_101_description"]').input_value(),'Price List hourly description')
                picker.select_option('__custom__');page.locator('[data-custom-input]').fill('My shop specification')
                page.locator('[name="item_101_combined_rate"]').fill('9.87654');page.locator('[name="item_101_combined_rate"]').blur()
                self.assertEqual(page.locator('[name="item_101_description"]').input_value(),'My shop specification')
                self.assertFalse(page.locator('[data-material-group]').is_visible())
                self.assertEqual(page.locator('[name="item_101_material_spec"]').input_value(),'Preserved earlier material grouping')
                self.assertFalse(page.locator('[name="item_101_quantity_mode"]').is_visible())
                self.assertFalse(page.locator('[data-quantity-output]').is_visible())
                quantity=page.locator('[name="item_101_manual_quantity"]');rate=page.locator('[name="item_101_combined_rate"]')
                self.assertEqual(quantity.input_value(),'2.35');self.assertEqual(rate.input_value(),'9.88')
                self.assertEqual(page.locator('[data-amount-output]').inner_text(),format(Decimal('2.34567')*Decimal('9.87654'),'.2f'))
                self.assertEqual(page.locator('[data-cost-card]').evaluate('(el)=>getComputedStyle(el).gridTemplateColumns.split(" ").length'),2)
                # The actual form submission keeps untouched saved precision.
                capture="""() => {const f=document.getElementById('pboq-costing-form'); let values; f.addEventListener('submit',e=>{e.preventDefault();values=Object.fromEntries(new FormData(f));},{once:true}); f.dispatchEvent(new Event('submit',{bubbles:true,cancelable:true}));return values;}"""
                posted=page.evaluate(capture)
                self.assertEqual(posted['item_101_manual_quantity'],'2.34567')
                self.assertEqual(posted['item_101_combined_rate'],'9.87654')
                self.assertEqual(posted['item_101_description'],'My shop specification')
                quantity.fill('1.239');quantity.blur();self.assertEqual(quantity.input_value(),'1.24')
                self.assertEqual(page.evaluate(capture)['item_101_manual_quantity'],'1.239')
                quantity.fill('1.005');quantity.blur();self.assertEqual(quantity.input_value(),'1.01')
                self.assertEqual(page.evaluate(capture)['item_101_manual_quantity'],'1.005')
                page.locator('.pboq-pl-picker').select_option('boq:5',force=True)
                self.assertEqual(rate.input_value(),'12.35')
                self.assertEqual(page.evaluate(capture)['item_101_combined_rate'],'12.34567')
                for width in (800,375,320):
                    page.set_viewport_size(dict(width=width,height=900))
                    self.assertTrue(page.locator('#workspace-activity-cost').evaluate('(el)=>el.scrollWidth<=el.clientWidth'))
                self.assertEqual(errors,[])
            finally:browser.close()

    def test_saved_specifications_are_reused_only_within_the_owned_shop(self):
        from dotenv import dotenv_values
        from sqlalchemy import create_engine
        from sqlalchemy.engine import make_url
        from sqlalchemy.pool import NullPool
        import os
        url=make_url(os.environ.get('PM_LEASE_TEST_DATABASE_URL') or dotenv_values(ROOT/'.env').get('DATABASE_URL'))
        self.assertIn(url.host,('localhost','127.0.0.1'));self.assertEqual(url.database,'ait_local_db')
        node=function('app/program_mechanic/project_boq.py','load_shop_boq_specifications')
        ns=dict(Optional=Optional,text=text)
        exec(compile(ast.Module(body=[node],type_ignores=[]),'actual_specifications','exec'),ns)
        engine=create_engine(url,poolclass=NullPool)
        try:
            with engine.connect() as conn:
                conn.execute(text('CREATE TEMP TABLE mech_shops (id integer,user_id integer)'))
                conn.execute(text('CREATE TEMP TABLE protrade_project_boq (id integer,user_id integer,shop_id integer)'))
                conn.execute(text('CREATE TEMP TABLE protrade_project_activity (id integer,project_id integer,component_id integer,user_id integer,activity_code text,category text)'))
                conn.execute(text('CREATE TEMP TABLE protrade_project_cost_item (id integer,project_id integer,component_id integer,activity_id integer,user_id integer,unit text,description text)'))
                conn.execute(text('INSERT INTO mech_shops VALUES (11,1),(12,1),(13,2)'))
                conn.execute(text('INSERT INTO protrade_project_boq VALUES (21,1,11),(22,1,11),(23,1,12),(24,2,13)'))
                conn.execute(text("INSERT INTO protrade_project_activity VALUES (61,21,41,1,'BUILD-STD-001','building'),(62,22,42,1,'BUILD-STD-001','building'),(63,23,43,1,'BUILD-STD-001','building'),(64,24,44,2,'BUILD-STD-001','building')"))
                conn.execute(text("INSERT INTO protrade_project_cost_item VALUES (101,21,41,61,1,'Hours','Saved custom'),(102,22,42,62,1,'Hours','Other project'),(103,23,43,63,1,'Hours','Other shop'),(104,24,44,64,2,'Hours','Foreign user')"))
                rows=ns['load_shop_boq_specifications'](1,11,session=conn)
                self.assertEqual({r['description'] for r in rows},{'Saved custom','Other project'})
                self.assertEqual(ns['load_shop_boq_specifications'](1,13,session=conn),[])
                self.assertEqual(ns['load_shop_boq_specifications'](2,11,session=conn),[])
                conn.rollback()
        finally:engine.dispose()


    def test_price_list_multiple_items_snapshot_amendment_custom_and_isolation(self):
        from dotenv import dotenv_values
        from sqlalchemy import create_engine
        from sqlalchemy.engine import make_url
        from sqlalchemy.pool import NullPool
        import os
        url=make_url(os.environ.get('PM_LEASE_TEST_DATABASE_URL') or dotenv_values(ROOT/'.env').get('DATABASE_URL'))
        self.assertIn(url.host,('localhost','127.0.0.1'));self.assertEqual(url.database,'ait_local_db')
        self.install_mutation('project_boq_cost_item_add')
        self.install_mutation('project_boq_costing_delete')
        self.ns['DIRECT_COMPONENT_LUMPSUM_CODE']='DIRECT-COMPONENT-LUMPSUM'
        self.ns['PROJECT_BOQ_UNITS']=['Hours','Days','Each','Sum']
        self.ns['parse_decimal']=lambda v:Decimal(v) if v and Decimal(v).is_finite() and Decimal(v)>=0 else None
        prices=[dict(source_key='boq:5',code='BUILD-STD-001',trade='building',description='Owned hours',unit='Hours',rate_mode='combined',combined_rate='10',material_rate=None,labour_rate=None),dict(source_key='boq:6',code='BUILD-STD-001',trade='building',description='Owned split',unit='Each',rate_mode='split',combined_rate=None,material_rate='3',labour_rate='2')]
        self.ns['load_shop_price_list_options']=lambda uid,sid,**kw:prices if (uid,sid)==(1,11) else []
        engine=create_engine(url,poolclass=NullPool)
        try:
            with engine.connect() as conn:
                conn.execute(text('CREATE TEMP TABLE protrade_project_boq (id integer PRIMARY KEY,user_id integer,business_id integer,shop_id integer,name text,updated_at timestamp)'))
                conn.execute(text("INSERT INTO protrade_project_boq VALUES (21,1,5,11,'Own',NULL),(22,2,6,12,'Foreign',NULL)"))
                conn.execute(text('CREATE TEMP TABLE mech_shops (id integer,user_id integer)'))
                conn.execute(text('INSERT INTO mech_shops VALUES (11,1),(12,2)'))
                conn.execute(text('CREATE TEMP TABLE protrade_project_node (id integer,project_id integer,user_id integer,node_type text)'))
                conn.execute(text("INSERT INTO protrade_project_node VALUES (41,21,1,'component'),(42,22,2,'component')"))
                conn.execute(text('CREATE TEMP TABLE protrade_project_activity (id integer,project_id integer,component_id integer,user_id integer,activity_code text,category text)'))
                conn.execute(text("INSERT INTO protrade_project_activity VALUES (61,21,41,1,'BUILD-STD-001','building'),(62,22,42,2,'BUILD-STD-001','building')"))
                conn.execute(text('CREATE TEMP TABLE protrade_project_cost_item (id serial,project_id integer,component_id integer,activity_id integer,user_id integer,measurement_id integer,description text,unit text,quantity_mode text,manual_quantity numeric,rate_mode text,combined_rate numeric,material_rate numeric,labour_rate numeric,price_list_source text,allowance_factor numeric,sides_count numeric,extra_length_m numeric,extra_width_m numeric,extra_height_m numeric,material_spec text,notes text,updated_at timestamp)'))
                conn.execute(text("INSERT INTO protrade_project_cost_item (project_id,component_id,activity_id,user_id,unit,quantity_mode,combined_rate) VALUES (21,41,61,1,'Hours','manual',10)"))
                conn.commit();self.ns['db']=SimpleNamespace(session=conn)
                values=dict(component_id='41',activity_id='61',price_list_source='boq:5',description='Owned hours',unit='Hours',quantity='2',rate='10')
                before=[dict(p) for p in prices]
                result=self.client.post('/test/project_boq_cost_item_add/21',data=values)
                self.assertEqual(result.status_code,302);self.assertIn('tab=activity_cost',result.headers['Location'])
                self.assertEqual(conn.execute(text('SELECT id FROM protrade_project_cost_item')).scalars().all(),[1])
                values.update(price_list_source='boq:6',description='Owned split',unit='Each',quantity='3',rate='5')
                self.assertEqual(self.client.post('/test/project_boq_cost_item_add/21',data=values).status_code,302)
                self.assertEqual(conn.execute(text('SELECT rate_mode,material_rate,labour_rate,combined_rate FROM protrade_project_cost_item WHERE id=2')).one(),('split',Decimal('3'),Decimal('2'),None))
                amended=dict(values,unit='Days',rate='7')
                self.assertEqual(self.client.post('/test/project_boq_cost_item_add/21',data=amended).status_code,302)
                custom=dict(values,price_list_source='__custom__',description='Custom sum',unit='Sum',quantity='99',rate='4')
                self.assertEqual(self.client.post('/test/project_boq_cost_item_add/21',data=custom).status_code,302)
                rows=conn.execute(text("SELECT id,activity_id,unit,manual_quantity,COALESCE(combined_rate,COALESCE(material_rate,0)+COALESCE(labour_rate,0)) AS rate FROM protrade_project_cost_item ORDER BY id")).mappings().all()
                self.assertEqual([r['activity_id'] for r in rows],[61]*4)
                self.assertEqual(sum(r['manual_quantity']*r['rate'] for r in rows),Decimal('60'))
                self.assertEqual(rows[-1]['manual_quantity'],Decimal('1'))
                state=self.hierarchy_state(21)
                component=dict(id=41,node_type='component',parent_id=32,name='Foundation',summary=dict(total_cost=Decimal('60'),total_cost_display='60.00',incomplete_count=0))
                state['components']=[component];state['nodes_by_id'][41]=component
                state['activities_by_component']={41:[dict(id=61,activity_code='BUILD-STD-001',activity_name='Activity',unit='Hours',category='building')]}
                state['cost_items_by_component']={41:[dict(r,amount_exact=r['manual_quantity']*r['rate']) for r in rows]}
                state['summaries']['project_total_cost_display']='60.00'
                self.compute.side_effect=lambda *a,**k:state
                register=html.fromstring(self.client.get('/mechanic/project-boq?shop_id=11').data)
                self.assertEqual(register.xpath('//tr[@data-activity-id]/td[6]/text()'),['R60.00'])
                self.assertEqual(register.get_element_by_id('boq-grand-total').text,'R60.00')

                self.assertEqual(prices,before)
                for invalid in (dict(values,price_list_source='boq:999'),dict(values,quantity='-1'),dict(values,rate='NaN')):
                    self.assertEqual(self.client.post('/test/project_boq_cost_item_add/21',data=invalid).status_code,400)
                for invalid in (dict(values,activity_id='62'),dict(values,component_id='42')):
                    self.assertEqual(self.client.post('/test/project_boq_cost_item_add/21',data=invalid).status_code,404)
                self.assertEqual(self.client.post('/test/project_boq_cost_item_add/22',data=dict(values,component_id='42',activity_id='62')).status_code,404)
                conn.execute(text("INSERT INTO protrade_project_activity VALUES (63,21,41,1,'DIRECT-COMPONENT-LUMPSUM','building')"))
                self.assertEqual(self.client.post('/test/project_boq_cost_item_add/21',data=values).status_code,409)
                self.assertEqual(conn.execute(text('SELECT count(*) FROM protrade_project_cost_item')).scalar(),4)
                # Removing one direct-activity item must not cascade away its siblings.
                conn.execute(text("UPDATE protrade_project_activity SET activity_code='DIRECT-ITEM-1' WHERE id=61"))
                self.app.view_functions['mechanic_bp.project_boq_costing_delete']=self.ns['project_boq_costing_delete']
                with self.app.test_request_context('/?activity_id=61',method='POST'):
                    result=self.ns['project_boq_costing_delete'](21,1)
                self.assertEqual(result.status_code,302)
                self.assertEqual(conn.execute(text('SELECT count(*) FROM protrade_project_cost_item')).scalar(),3)
                self.assertEqual(conn.execute(text('SELECT count(*) FROM protrade_project_activity WHERE id=61')).scalar(),1)

                conn.rollback()
        finally:engine.dispose()

if __name__=='__main__':unittest.main(verbosity=2)
