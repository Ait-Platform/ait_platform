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
        self.ns = dict(Optional=Optional, request=request, session=session, abort=abort, url_for=url_for,
            render_template=render_template, current_user=SimpleNamespace(id=1),
            db=SimpleNamespace(session=self.db), text=text, redirect=redirect, flash=flash, _user_shops=lambda uid:self.shops,
            list_user_businesses=lambda *a,**k:[], _standard_boq_url=lambda *a:'/debtors',
            project_boq_schema_ready=lambda *a:True,
            list_user_projects=lambda *a,**k:[p for p in self.projects if k.get('shop_id') is None or p['shop_id'] in (None,k['shop_id'])],
            list_user_projects_with_totals=lambda *a,**k:[p for p in self.projects if k.get('shop_id') is None or p['shop_id'] in (None,k['shop_id'])],
            list_historical_standard_boq_quotes=lambda *a,**k:[],
            compute_project_state=self.compute,
            resolve_presentation_mode=lambda *a:('detailed_client',None,None),
            load_shop_price_list_options=lambda *a,**k:[],
            build_selective_report=lambda *a,**k:dict(presentation='detailed_client',report_type='detailed_boq',scope_type='project',totals=dict(cost='0.00',incomplete_count=0)),
            _pboq_signer=lambda:SimpleNamespace(dumps=lambda value:'signed'),
            secrets=SimpleNamespace(token_hex=lambda n:'nonce'),
            Decimal=Decimal, fmt_money=lambda value:format(value,',.2f'),
            PROJECT_HUB_TABS={'boq_register','row_components','row_activity','project_setup','project_info','structure','measurements','activities','costing','summary','output'},
            STRUCTURE_SUBTABS={'project_info','add_block','add_level','add_component','register'},
            COMPONENT_CATEGORIES=ast.literal_eval(next(n.value for n in ast.parse((ROOT/'app/program_mechanic/project_boq_catalog.py').read_text(encoding='utf-8')).body if isinstance(n, ast.AnnAssign) and n.target.id=='COMPONENT_CATEGORIES')), PROJECT_BOQ_UNITS=[], QUANTITY_MODE_CHOICES=[],
            REPORT_TYPES=[], SCOPE_TYPES=[], PRESENTATION_MODES=[])
        for name in ('_int_arg','_boq_register_rows','project_boq_hub'):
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
                    components=[],blocks=[],levels=[],measurements=[],nodes_by_id={},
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
        self.assertEqual(tree.xpath('//*[@id="boq-register-table"]/thead/tr/th/text()'),['Block','Level','Component','Activities','Total'])
        self.assertEqual(len(tree.xpath('//button[normalize-space()="Block A"]')),1)
        self.assertEqual(len(tree.xpath('//button[normalize-space()="LGF"]')),1)
        self.assertEqual(len(tree.xpath('//button[normalize-space()="GF"]')),1)
        rows=tree.xpath('//tr[@data-component-id]')
        self.assertEqual([r.xpath('./td[3]/button/text()')[0] for r in rows],['Earthworks','Foundations','Masonry'])
        self.assertEqual([r.xpath('./td[5]/text()')[0] for r in rows],['R100.00','R200.00','R50.00'])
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
        for name in ('activities','measurements','costing'):
            self.assertTrue(tree.xpath('//*[@id=$id]',id='boq-'+name))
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
                page.set_content(response.get_data(as_text=True))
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

    def test_activity_dropdowns_units_custom_modal_and_preserved_selected_register(self):
        import runpy
        from playwright.sync_api import sync_playwright
        catalogue=runpy.run_path(str(ROOT/'app/program_mechanic/project_boq_catalog.py'))
        self.ns.update(suggested_activities_for_component=catalogue['suggested_activities_for_component'],full_activity_catalogue_grouped=catalogue['full_activity_catalogue_grouped'],PROJECT_BOQ_UNITS=catalogue['PROJECT_BOQ_UNITS'],QUANTITY_MODE_CHOICES=catalogue['QUANTITY_MODE_CHOICES'])
        state=self.hierarchy_state(21)
        component=dict(id=41,node_type='component',parent_id=32,name='Foundations',component_category='foundation',inferred_category='foundation',breadcrumb='Block A / LGF / Foundations',category_label='Foundation',summary=dict(total_cost=Decimal('0'),measurement_count=0,total_linear_display='0',total_area_display='0',total_volume_display='0'))
        state['components']=[component];state['nodes_by_id'][41]=component
        state['activities_by_component']={41:[dict(id=61,activity_code='FND-001',activity_name='Saved Site Clearing',unit='m2'),dict(id=62,activity_code='CUSTOM-OLD',activity_name='Legacy Custom Work',unit='Days')]}
        self.compute.side_effect=lambda *a,**kw:state
        response=self.client.get('/mechanic/project-boq?shop_id=11&tab=row_activity&parent_id=32&component_id=41')
        self.assertEqual(response.status_code,200)
        tree=html.fromstring(response.data)
        self.assertFalse(tree.xpath('//*[@id="boq-register-table"]'))
        self.assertEqual(tree.xpath('//*[@id="boq-selected-activities"]/thead/tr/th/text()'),['Activity','Unit','Remove'])
        self.assertIn('Legacy Custom Work',tree.text_content())
        self.assertEqual(len(tree.xpath('//*[@id="boq-selected-activities"]//button[text()="Remove"]')),2)
        close=tree.xpath('//a[normalize-space()="Close"]')[0]
        self.assertIn('boq-register-table',self.client.get(close.get('href')).get_data(as_text=True))
        with sync_playwright() as playwright:
            browser=playwright.chromium.launch()
            try:
                page=browser.new_page();page.set_content(response.get_data(as_text=True))
                self.assertEqual(page.locator('#boq-activity-category').input_value(),'foundation')
                codes=page.locator('#boq-activity-choice option').evaluate_all('(options)=>options.map(o=>o.value)')
                self.assertNotIn('FND-001',codes)
                self.assertTrue(all(catalogue['CATALOGUE_BY_CODE'][code]['category']=='foundation' for code in codes))
                code=page.locator('#boq-activity-choice').input_value()
                self.assertEqual(page.locator('#boq-activity-unit').inner_text(),catalogue['CATALOGUE_BY_CODE'][code]['unit'])
                page.locator('#boq-activity-category').select_option('electrical')
                codes=page.locator('#boq-activity-choice option').evaluate_all('(options)=>options.map(o=>o.value)')
                self.assertTrue(codes);self.assertTrue(all(catalogue['CATALOGUE_BY_CODE'][code]['category']=='electrical' for code in codes))
                self.assertEqual(page.locator('#boq-activity-unit').inner_text(),catalogue['CATALOGUE_BY_CODE'][codes[0]]['unit'])
                page.get_by_role('button',name='Add Custom Activity',exact=True).click()
                self.assertTrue(page.locator('#boq-custom-activity-modal').is_visible())
                page.locator('#boq-custom-activity-name').fill('Custom Survey')
                self.assertEqual(page.locator('#boq-custom-activity-form input[name="component_id"]').input_value(),'41')
                self.assertEqual(page.locator('#boq-custom-activity-form select[name="custom_quantity_mode"]').input_value(),'manual')
                page.get_by_role('button',name='Cancel',exact=True).click()
                self.assertFalse(page.locator('#boq-custom-activity-modal').is_visible())
                self.assertIn('Block A / LGF / Foundations',page.locator('#workspace-row-activity').inner_text())
            finally:browser.close()

    def test_activity_saves_use_catalogue_units_keep_custom_and_enforce_ownership(self):
        import runpy
        catalogue=runpy.run_path(str(ROOT/'app/program_mechanic/project_boq_catalog.py'))
        self.install_mutation('project_boq_activities_add')
        self.ns.update(CATALOGUE_BY_CODE=catalogue['CATALOGUE_BY_CODE'],DIRECT_COMPONENT_LUMPSUM_CODE='DIRECT-COMPONENT-LUMPSUM',QUANTITY_MODE_CHOICES=catalogue['QUANTITY_MODE_CHOICES'])
        self.ns['_owned_project']=lambda pid,uid:dict(id=21) if pid==21 else None
        existing=[];inserted=[]
        def execute(query,values=None):
            sql=str(query);result=Mock()
            if 'SELECT id FROM protrade_project_node' in sql:result.scalar.return_value=41 if values['cid']==41 else None
            elif 'SELECT activity_code' in sql:result.all.return_value=[(code,) for code in existing]
            elif 'MAX(sort_order)' in sql:result.scalar.return_value=0
            elif 'INSERT INTO protrade_project_activity' in sql:
                inserted.append(('activity',values));result.scalar_one.return_value=61
            elif 'INSERT INTO protrade_project_cost_item' in sql:inserted.append(('cost',values))
            return result
        self.db.execute.side_effect=execute
        response=self.client.post('/test/project_boq_activities_add/21',data={'component_id':'41','activity_code[]':'FND-001','unit':'TAMPER'})
        self.assertEqual(response.status_code,302)
        self.assertTrue(all(v['unit']==catalogue['CATALOGUE_BY_CODE']['FND-001']['unit'] for kind,v in inserted))
        self.assertEqual(inserted[1][1]['qmode'],catalogue['CATALOGUE_BY_CODE']['FND-001']['quantity_mode'])
        existing.append('FND-001');inserted.clear()
        self.client.post('/test/project_boq_activities_add/21',data={'component_id':'41','activity_code[]':'FND-001'})
        self.assertEqual(inserted,[])
        self.client.post('/test/project_boq_activities_add/21',data=dict(component_id=41,custom_activity_name='Custom Survey',custom_activity_unit='Hours',custom_quantity_mode='manual'))
        self.assertEqual(inserted[0][1]['name'],'Custom Survey')
        self.assertEqual(inserted[1][1]['unit'],'Hours')
        inserted.clear()
        self.assertEqual(self.client.post('/test/project_boq_activities_add/21',data=dict(component_id=999)).status_code,404)
        self.assertEqual(self.client.post('/test/project_boq_activities_add/999',data=dict(component_id=41)).status_code,404)
        self.assertEqual(inserted,[])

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
                    self.assertEqual(register.xpath('//tr[@data-component-id]/td[5]/text()'),[total])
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

if __name__=='__main__':unittest.main(verbosity=2)
