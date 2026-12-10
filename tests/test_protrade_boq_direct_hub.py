"""Focused BOQ navigation tests: actual route/template bodies, no DB or migrations."""
import ast
from pathlib import Path
from types import SimpleNamespace
from typing import Optional
from unittest.mock import Mock
import unittest
from flask import Flask, request, session, abort, url_for, render_template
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
            db=SimpleNamespace(session=self.db), _user_shops=lambda uid:self.shops,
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
            PROJECT_HUB_TABS={'project_info','structure','measurements','activities','costing','summary','output'},
            STRUCTURE_SUBTABS={'add_block','add_level','add_component','register'},
            COMPONENT_CATEGORIES=[], PROJECT_BOQ_UNITS=[], QUANTITY_MODE_CHOICES=[],
            REPORT_TYPES=[], SCOPE_TYPES=[], PRESENTATION_MODES=[])
        for name in ('_int_arg','project_boq_hub'):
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

    def test_direct_entry_preserves_distinct_records_and_has_six_buttons_five_indicators(self):
        before=[dict(p) for p in self.projects]
        response=self.client.get('/mechanic/project-boq?shop_id=11')
        self.assertEqual(response.status_code,200)
        tree=html.fromstring(response.data)
        self.assertEqual(len(tree.xpath('//*[@id="project-boq-nav"]/a')),6)
        self.assertEqual(len(tree.xpath('//*[@id="pboq-clean-hub"]/div/div')),5)
        self.assertFalse(tree.xpath('//*[@id="boq-main-nav"]'))
        self.assertTrue(tree.xpath('//h1[contains(.,"Existing A")]'))
        self.assertEqual(tree.get_element_by_id('boq-project-back-btn').get('href'),'/mechanic/dashboard?shop_id=11')
        self.assertEqual(self.projects,before)
        self.db.execute.assert_not_called()
        for pid in (21,22,23):
            self.assertEqual(self.client.get(f'/mechanic/project-boq?shop_id=11&project_id={pid}').status_code,200)
        info=self.client.get('/mechanic/project-boq?shop_id=11&tab=project_info').get_data(as_text=True)
        for label in ('Existing A','Existing B','Archived','Unlinked'):
            self.assertIn(label,info)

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
            self.assertTrue(closed.xpath('//*[@id="pboq-clean-hub"]'))
            self.assertFalse(closed.xpath('//*[starts-with(@id,"workspace-")]'))

    def test_initialisation_is_locked_idempotent_and_never_commits(self):
        node=function('app/program_mechanic/project_boq.py','initialise_shop_boq')
        # Remove annotations to load the actual body without importing the application.
        node.returns=None
        for arg in node.args.args:arg.annotation=None
        ns=dict(text=text,db=None,project_boq_schema_ready=lambda sess:True)
        exec(compile(ast.Module(body=[node],type_ignores=[]),'actual_initialiser','exec'),ns)
        shop=dict(id=11,trade='boq',business_id=5,business_name='First',currency='ZAR')
        for existing in (None,21):
            sess=Mock()
            sess.execute.return_value.mappings.return_value.first.return_value=shop
            sess.execute.return_value.scalar.side_effect=[existing]
            sess.execute.return_value.scalar_one.return_value=25
            self.assertEqual(ns['initialise_shop_boq'](1,11,session=sess),existing or 25)
            calls=sess.execute.call_args_list
            self.assertIn('FOR UPDATE',str(calls[0].args[0]))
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
        ns=dict(text=text,db=None,project_boq_schema_ready=lambda sess:True)
        exec(compile(ast.Module(body=[node],type_ignores=[]),'actual_initialiser','exec'),ns)
        engine=create_engine(url,poolclass=NullPool)
        try:
            with engine.connect() as conn:
                conn.execute(text('CREATE TEMP TABLE mech_shops (id integer PRIMARY KEY, user_id integer, business_id integer, business_name text, currency text, trade text)'))
                conn.execute(text('CREATE TEMP TABLE protrade_project_boq (id serial PRIMARY KEY, user_id integer, business_id integer, shop_id integer, name text, currency_code text, is_archived boolean DEFAULT false)'))
                conn.execute(text("INSERT INTO mech_shops VALUES (11,1,5,'First','ZAR','boq'),(12,2,6,'Foreign','ZAR','boq')"))
                conn.commit()
                pid=ns['initialise_shop_boq'](1,11,session=conn)
                conn.commit()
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
