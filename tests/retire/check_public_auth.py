"""Actual shared auth functions/helper on loopback PostgreSQL temporary tables.
No factory, migration, production record, payment or real email is used.
"""
import ast
from pathlib import Path
import sys, types, unittest
from unittest.mock import patch,Mock
from urllib.parse import urlencode
from datetime import datetime,timezone
import sqlalchemy as sa
from sqlalchemy.orm import declarative_base,scoped_session,sessionmaker
from flask import Flask,Blueprint,current_app,request,session,flash,redirect,render_template,url_for,abort
from flask_login import LoginManager,UserMixin,current_user,login_user,logout_user,login_required
from flask_wtf import FlaskForm,CSRFProtect
from wtforms import StringField,PasswordField,BooleanField,SubmitField
from wtforms.validators import DataRequired,Length
from werkzeug.security import generate_password_hash,check_password_hash
from jinja2 import ChoiceLoader,DictLoader,FileSystemLoader
from lxml import html

ROOT=Path(__file__).resolve().parents[2]
sys.path.insert(0,str(ROOT/'scripts'))
import retirement_stage2_local as local

class PublicAuthTests(unittest.TestCase):
    def setUp(self):
        for name in ('app.program_retire.home_access','app.program_retire.join_requests','app.program_retire.payment_storage','app.program_retire.commercial_access'):
            sys.modules.pop(name,None)
        self.engine=local.local_engine();self.addCleanup(self.engine.dispose)
        self.conn=self.engine.connect();self.addCleanup(self.conn.close)
        local.identity(self.conn)
        self.conn.exec_driver_sql('CREATE TEMP TABLE "user"(id serial PRIMARY KEY,email text UNIQUE,name text,password_hash text,is_active integer)')
        self.conn.exec_driver_sql('CREATE TEMP TABLE ait_token_wallet(id serial PRIMARY KEY,user_id integer,balance integer,created_at timestamp)')
        self.conn.exec_driver_sql('CREATE TEMP TABLE ait_token_transaction(id serial PRIMARY KEY,wallet_id integer,amount integer,description text,created_at timestamp)')
        self.conn.exec_driver_sql('CREATE TEMP TABLE system_settings(key varchar(255) PRIMARY KEY,value varchar(255) NOT NULL,updated_at timestamp DEFAULT CURRENT_TIMESTAMP)')
        self.conn.exec_driver_sql('SET search_path TO pg_temp')
        self.conn.commit();self.tx=self.conn.begin();self.addCleanup(self.tx.rollback)
        sessions=scoped_session(sessionmaker(bind=self.conn,join_transaction_mode='create_savepoint'));self.addCleanup(sessions.remove)
        base=declarative_base()
        class User(base,UserMixin):
            __tablename__='user'
            id=sa.Column(sa.Integer,primary_key=True)
            email=sa.Column(sa.Text)
            name=sa.Column(sa.Text)
            password_hash=sa.Column(sa.Text)
            is_active=sa.Column(sa.Integer)
            def check_password(self,value):return check_password_hash(self.password_hash,value)
        User.query=sessions.query_property();self.User=User;self.sessions=sessions
        db=types.SimpleNamespace(session=sessions,engine=self.engine,func=sa.func);self.db=db
        modules={}
        for name,path in [('app','app'),('app.auth','app/auth'),('app.models','app/models'),('app.program_retire','app/program_retire')]:
            m=types.ModuleType(name);m.__path__=[str(ROOT/path)];modules[name]=m
        for name in ('app.models.auth','app.program_sace','app.program_sace.access','app.sace_activity'):
            modules[name]=types.ModuleType(name)
        modules['app.extensions']=types.ModuleType('app.extensions');modules['app.extensions'].db=db
        modules['app.models.auth'].User=User
        modules['app.program_sace.access'].prepare_provisioning_auth=lambda *a:None
        modules['app.sace_activity'].explicit_activity=lambda *a:None
        modules['app.sace_activity'].resolve_response=lambda *a:None
        self.modules=patch.dict(sys.modules,modules);self.modules.start();self.addCleanup(self.modules.stop)
        sys.modules.pop('app.auth.rcm_context',None)
        app=Flask('rcm-public-auth',template_folder=str(ROOT/'templates'));app.secret_key='synthetic-only-key'
        app.config.update(TESTING=True,WTF_CSRF_ENABLED=True,DEFAULT_LOGIN_EMAIL='configured@example.org')
        CSRFProtect(app);manager=LoginManager(app);manager.login_view='auth_bp.login';manager.user_loader(lambda uid:sessions.get(User,int(uid)))
        app.jinja_loader=ChoiceLoader([DictLoader({'layout.html':'<html><head>{% block title %}{% endblock %}</head><body>{% block content %}{% endblock %}</body></html>'}),FileSystemLoader(ROOT/'templates')])
        app.jinja_env.globals.update(has_endpoint=lambda name:name in app.view_functions,now=lambda:datetime.now(timezone.utc))
        auth=Blueprint('auth_bp',__name__)
        ns=dict(auth_bp=auth,db=db,User=User,current_app=current_app,current_user=current_user,request=request,session=session,flash=flash,redirect=redirect,render_template=render_template,url_for=url_for,abort=abort,login_user=login_user,logout_user=logout_user,check_password_hash=check_password_hash,generate_password_hash=generate_password_hash,FlaskForm=FlaskForm,StringField=StringField,PasswordField=PasswordField,BooleanField=BooleanField,SubmitField=SubmitField,DataRequired=DataRequired,Length=Length,sa_text=sa.text)
        form=ast.parse((ROOT/'app/auth/forms.py').read_text(encoding='utf-8-sig'))
        exec(compile(ast.Module(body=[n for n in form.body if isinstance(n,ast.ClassDef) and n.name=='LoginForm'],type_ignores=[]),'actual-login-form','exec'),ns)
        helper=ast.parse((ROOT/'app/services/users.py').read_text(encoding='utf-8'))
        exec(compile(ast.Module(body=[n for n in helper.body if isinstance(n,ast.FunctionDef) and n.name=='_ensure_or_create_user_from_session'],type_ignores=[]),'actual-shared-account-helper','exec'),ns)
        self.create_account=ns['_ensure_or_create_user_from_session']
        tree=ast.parse((ROOT/'app/auth/routes.py').read_text(encoding='utf-8-sig'))
        exec(compile(ast.Module(body=[n for n in tree.body if isinstance(n,ast.FunctionDef) and n.name in ('register','login','_save_reg_ctx','protect_login_response')],type_ignores=[]),'actual-shared-auth','exec'),ns)
        app.register_blueprint(auth)
        app.add_url_rule('/',endpoint='public_bp.welcome',view_func=lambda:render_template('public/welcome.html',subjects=[types.SimpleNamespace(slug='retire',name='AIT Retirement Centre Management',program_type='free',about_url='/old-welcome')]))
        app.add_url_rule('/dashboard',endpoint='auth_bp.bridge_dashboard',view_func=lambda:'AIT Bridge')
        app.add_url_rule('/info',endpoint='auth_bp.dashboard_info',view_func=lambda:'Existing programme')
        retire=Blueprint('retire_bp',__name__,url_prefix='/retire')
        rcm=ast.parse((ROOT/'app/program_retire/routes.py').read_text(encoding='utf-8'))
        scope=dict(__name__='app.program_retire.routes',__package__='app.program_retire',retire_bp=retire,current_user=current_user,redirect=redirect,url_for=url_for,render_template=render_template,MODULES=('Resident Management','Accounts'),request=request,db=db,abort=abort)
        exec(compile(ast.Module(body=[n for n in rcm.body if isinstance(n,ast.FunctionDef) and n.name in ('welcome','about','onboarding','onboarding_authentication','pricing')],type_ignores=[]),'actual-rcm-public-routes','exec'),scope)
        retire.add_url_rule('/entry',endpoint='entry',view_func=login_required(lambda:'Existing RCM entry'))
        retire.add_url_rule('/register',endpoint='register',view_func=login_required(lambda:'Selected Register path'))
        retire.add_url_rule('/other',endpoint='other',view_func=login_required(lambda:'Selected Join path'))
        app.register_blueprint(retire)
        if not getattr(self,'real_gateway',False):
            app.add_url_rule('/paystack/checkout/review','paystack_bp.checkout_review',lambda:'Existing AIT country selection')
        self.inspect=patch('sqlalchemy.inspect',return_value=types.SimpleNamespace(get_table_names=lambda:[]));self.inspect.start();self.addCleanup(self.inspect.stop)
        @app.teardown_request
        def end(error):sessions.rollback()
        self.app=app;self.client=app.test_client()

    def token(self,response):
        return html.fromstring(response.text).xpath('//input[@name="csrf_token"]/@value')[0]

    def signup(self,path,email='new@example.org',password='synthetic-password'):
        page=self.client.get('/register',query_string={'next':path})
        return self.client.post('/register',data=dict(next=path,full_name='Synthetic new user',email=email,password=password,csrf_token=self.token(page)))

    def signin(self,path,email='new@example.org',password='synthetic-password'):
        page=self.client.get('/login',query_string={'next':path})
        return self.client.post('/login?'+urlencode({'next':path}),data=dict(email=email,password=password,csrf_token=self.token(page)))

    def test_new_account_and_existing_signin_return_to_both_selected_paths(self):
        for i,path in enumerate(('/retire/register','/retire/other')):
            self.client=self.app.test_client();email=f'new{i}@example.org'
            page=self.client.get(path);self.assertEqual(page.status_code,302);self.assertIn('/register?next=',page.location)
            response=self.signup(path,email);self.assertEqual(response.status_code,302,response.text);self.assertEqual(response.location,path)
            with self.client.session_transaction() as s:self.assertTrue(s.get('_fresh'));self.assertTrue(s.get('_user_id'))
            user=self.User.query.filter_by(email=email).one();self.assertTrue(user.check_password('synthetic-password'))
            response=self.signin(path,email);self.assertEqual(response.location,path)
            self.assertIn('Selected',self.client.get(response.location).text)
            self.assertEqual(self.client.get('/register',query_string={'next':path}).location,path)
        self.client=self.app.test_client()
        self.assertEqual(self.signup('/retire/entry','home-list@example.org').status_code,302)
        self.assertEqual(self.signin('/retire/entry','home-list@example.org').location,'/retire/entry')
        for name in ('ait_token_wallet','ait_token_transaction'):
            self.assertEqual(self.conn.scalar(sa.text('SELECT count(*) FROM '+name)),0)

    def test_existing_signup_cannot_change_password_and_requires_correct_credentials(self):
        self.signup('/retire/register');before=self.User.query.one().password_hash
        self.client=self.app.test_client()
        self.signup('/retire/other',password='different-password')
        self.assertEqual(self.User.query.count(),1);self.assertEqual(self.User.query.one().password_hash,before)
        with self.client.session_transaction() as s:self.assertNotIn('_user_id',s)
        self.assertEqual(self.signin('/retire/other',password='different-password').status_code,200)
        self.assertEqual(self.signin('/retire/other').location,'/retire/other')
        self.client=self.app.test_client()
        user=self.User.query.one();user.email='New@Example.org';self.sessions.commit()
        self.signup('/retire/register')
        self.assertEqual(self.User.query.count(),1);self.assertEqual(self.User.query.one().email,'New@Example.org')
        with self.client.session_transaction() as state:self.assertEqual(state.get('_user_id'),str(user.id))

    def test_existing_registration_credentials_resume_rcm_without_second_signin(self):
        register=self.app.view_functions['auth_bp.register']
        shared=self.app.view_functions['auth_bp.login']
        delegate=Mock(wraps=shared)
        with patch.dict(register.__globals__,{'login':delegate}):
            self.assertEqual(self.signup('/retire/register','existing-flow@example.org').location,'/retire/register')
        delegate.assert_called_once()
        before=self.User.query.one().password_hash
        self.client=self.app.test_client();delegate.reset_mock()
        with patch.dict(register.__globals__,{'login':delegate}):
            response=self.signup('/retire/register','existing-flow@example.org')
        delegate.assert_called_once()
        self.assertEqual(response.status_code,302)
        self.assertEqual(response.location,'/retire/register')
        self.assertIn('no-store',response.headers.get('Cache-Control',''))
        with self.client.session_transaction() as state:self.assertTrue(state.get('_fresh'));self.assertTrue(state.get('_user_id'))
        self.assertEqual(self.User.query.count(),1)
        self.assertEqual(self.User.query.one().password_hash,before)

    def test_auto_signin_checks_persisted_password_and_active_account(self):
        user=self.User(email='racing@example.org',name='Existing',password_hash=generate_password_hash('original-password'),is_active=1)
        self.sessions.add(user);self.sessions.commit();uid=user.id
        registration=self.app.view_functions['auth_bp.register']
        # Simulate concurrent get-or-create: registration initially sees no row;
        # shared Sign In must still load and verify the persisted real identity.
        def query_for_race():
            results=iter((None,user))
            return types.SimpleNamespace(filter=lambda *args:types.SimpleNamespace(first=lambda:next(results)))
        for password,active in [('different-password',1),('original-password',0)]:
            self.client=self.app.test_client();user.is_active=active;self.sessions.commit()
            with patch.object(self.User,'query',query_for_race()):
                with patch.dict(registration.__globals__,{'_ensure_or_create_user_from_session':lambda *a,**kw:uid}):
                    response=self.signup('/retire/register',email='racing@example.org',password=password)
            self.assertEqual(response.status_code,200)
            self.assertIn('no-store',response.headers.get('Cache-Control',''))
            tree=html.fromstring(response.text)
            self.assertIn('next=/retire/register',tree.xpath('//form/@action')[0])
            with self.client.session_transaction() as state:self.assertNotIn('_user_id',state)
        self.assertEqual(self.User.query.count(),1)

    def test_signup_preserves_stored_20_minimum_and_back_button_style(self):
        import json
        policy=dict(version=7,values=dict(initial_tokens='100',year_one='1.0000',year_two='1.5000',annual_increase='0.05',minimum_monthly='20'),history=[])
        raw=json.dumps(policy,separators=(',',':'))
        self.sessions.execute(sa.text("INSERT INTO system_settings(key,value) VALUES ('rcm_token_pricing_v1',:value)"),{'value':raw});self.sessions.commit()
        self.signup('/retire/register')
        self.assertEqual(self.conn.scalar(sa.text("SELECT value FROM system_settings WHERE key='rcm_token_pricing_v1'")),raw)
        for path in ('/retire/about','/retire/pricing'):
            tree=html.fromstring(self.client.get(path).text)
            back=tree.xpath('//a[text()="Back"]')[0]
            self.assertTrue({'rounded-lg','bg-slate-100','text-slate-700','hover:bg-slate-200'}.issubset(set(back.get('class').split())))
        public=html.fromstring(self.client.get('/retire/pricing').text)
        self.assertEqual(public.xpath('//tbody/tr/td[2]/text()')[-1],'20')
        self.assertEqual(self.conn.scalar(sa.text('SELECT count(*) FROM ait_token_wallet')),0)

    def test_rcm_forms_have_no_application_prefilled_credentials(self):
        for path in ('/retire/register','/retire/other','http://localhost/retire/register'):
            page=self.client.get('/login',query_string={'next':path});tree=html.fromstring(page.text)
            self.assertEqual(tree.xpath('//input[@name="email"]/@value'),[''])
            self.assertFalse(any(tree.xpath('//input[@name="password"]/@value')))
            create=tree.xpath('//a[contains(@href,"/register")]/@href')[0]
            signup=html.fromstring(self.client.get(create).text)
            self.assertEqual(signup.xpath('//input[@name="subject"]/@value'),['retire'])
            self.assertEqual(signup.xpath('//input[@name="next"]/@value'),[__import__('urllib.parse',fromlist=['urlsplit']).urlsplit(path).path])
        ordinary=html.fromstring(self.client.get('/login').text)
        self.assertEqual(ordinary.xpath('//input[@name="email"]/@value'),['configured@example.org'])

    def test_canonical_continuations_reject_external_and_ambiguous_targets(self):
        from app.auth.rcm_context import rcm_auth_destination
        with self.app.test_request_context('/'):
            for value in ('https://evil.example/retire/register','//evil.example/retire/other','/retire/register/','/retire/../admin','/retire/register\\evil','/retire/other\r\nX','/billing/dashboard'):
                self.assertIsNone(rcm_auth_destination(value),value)
            self.assertEqual(rcm_auth_destination('http://localhost/retire/other?unused=1'),'/retire/other')

    def test_csrf_and_password_validation_prevent_account_creation(self):
        response=self.client.post('/register',data=dict(next='/retire/register',email='new@example.org',password='synthetic-password'))
        self.assertEqual(response.status_code,400);self.assertEqual(self.User.query.count(),0)
        response=self.signup('/retire/register',password='short')
        self.assertIn('at least 8 characters',response.text);self.assertEqual(self.User.query.count(),0)

    def test_existing_account_helper_default_bonus_behaviour_is_unchanged(self):
        with self.app.test_request_context('/'):
            self.create_account(dict(email='ordinary@example.org',full_name='Ordinary account',password_hash=generate_password_hash('synthetic-password'),subject='reading'))
        self.assertEqual(self.conn.scalar(sa.text('SELECT balance FROM ait_token_wallet')),100)
        self.assertEqual(self.conn.scalar(sa.text('SELECT amount FROM ait_token_transaction')),100)

    def test_public_pages_direct_navigation_wording_and_preserved_styles(self):
        page=html.fromstring(self.client.get('/').text)
        self.assertTrue(page.xpath('//a[@href="/retire/about"]'))
        self.assertFalse(page.xpath('//span[contains(@class,"rounded-full")]'))
        self.assertTrue(page.xpath('//p[contains(@class,"text-slate-800")]'))
        self.assertNotIn('/old-welcome',self.client.get('/').text)
        self.assertEqual(self.client.get('/retire/').location,'/retire/about')
        about=html.fromstring(self.client.get('/retire/about').text)
        self.assertTrue(about.xpath('//a[@href="/retire/pricing"][contains(.,"Tokens")]'))
        self.assertIn('Resident Management',about.text_content());self.assertIn('Accounts',about.text_content())
        self.assertTrue(about.xpath('//*[contains(@class,"text-slate-900")]'))
        hub=html.fromstring(self.client.get('/retire/onboarding').text)
        self.assertEqual(hub.xpath('//h1/text()'),['RCM Hub'])
        self.assertTrue(hub.xpath('//a[contains(@class,"bg-green-600")][contains(.,"Register a Retirement Home")]'))
        self.assertFalse(hub.xpath('//a[contains(@class,"bg-blue-600")]'))
        self.assertIn("Register: establish",hub.text_content());self.assertIn('There are currently no registered retirement homes available to join.',hub.text_content())
        self.signup('/retire/register');self.signin('/retire/register')
        self.assertEqual(self.client.get('/retire/').location,'/retire/entry')

    def test_public_hub_hides_personal_navigation_and_unverified_join(self):
        tree=html.fromstring(self.client.get('/retire/onboarding').text)
        self.assertEqual(tree.xpath('//a[@href="/retire/register"]/text()'),['Register a Retirement Home'])
        self.assertFalse(tree.xpath('//a[@href="/retire/other" or @href="/retire/entry"]'))
        self.assertNotIn('My Retirement Homes',tree.text_content())
        # Future entitlement provider controls the same UI, without a new flow.
        with patch('app.program_retire.commercial_access.joining_available',return_value=True):
            tree=html.fromstring(self.client.get('/retire/onboarding').text)
        self.assertEqual(tree.xpath('//a[@href="/retire/other"]/text()'),['Join a Registered Home'])
        self.assertNotIn('There are currently no registered',tree.text_content())
        self.assertFalse(tree.xpath('//a[@href="/retire/entry"]'))

    def test_browser_new_accounts_return_to_selected_register_and_join_paths(self):
        import threading
        from playwright.sync_api import sync_playwright
        from werkzeug.serving import make_server,WSGIRequestHandler
        class Quiet(WSGIRequestHandler):
            def log_request(self,*a,**kw):pass
        server=make_server('127.0.0.1',0,self.app,request_handler=Quiet)
        origin=f'http://127.0.0.1:{server.server_port}'
        thread=threading.Thread(target=server.serve_forever,daemon=True);thread.start()
        try:
            with sync_playwright() as runtime:
                browser=runtime.chromium.launch(headless=True)
                try:
                    for i,(label,target) in enumerate((('Register a Retirement Home','/retire/register'),('Join a Registered Home','/retire/other'))):
                        context=browser.new_context();page=context.new_page()
                        page.route('**/*',lambda route:route.continue_() if route.request.url.startswith(origin+'/') else route.abort())
                        eligibility=patch('app.program_retire.commercial_access.joining_available',return_value=True)
                        eligibility.start();self.addCleanup(eligibility.stop)
                        page.goto(origin+'/')
                        page.get_by_role('link',name='Explore',exact=True).click()
                        page.get_by_role('link',name='Tokens',exact=True).click()
                        self.assertIn('subject to a minimum monthly token charge',page.locator('body').inner_text())
                        page.goto(origin+'/retire/onboarding')
                        page.get_by_role('link',name=label,exact=True).click()
                        page.wait_for_url('**/register?**')
                        self.assertEqual(page.locator('[name=email]').input_value(),'')
                        self.assertEqual(page.locator('[name=password]').input_value(),'')
                        self.assertTrue(page.get_by_role('link',name='Sign In',exact=True).is_visible())
                        self.assertTrue(page.locator('[name=next]').input_value().endswith(target))
                        email=f'browser{i}@example.org'
                        page.locator('[name=full_name]').fill('Synthetic browser user')
                        page.locator('[name=email]').fill(email)
                        page.locator('[name=password]').fill('synthetic-password')
                        page.get_by_role('button',name='Register',exact=True).click()
                        page.wait_for_url(origin+target)
                        self.assertIn('Selected',page.locator('body').inner_text())
                        context.close()
                finally:browser.close()
        finally:server.shutdown();thread.join(timeout=5);server.server_close()
        self.assertEqual(self.User.query.count(),2)
        self.assertEqual(self.conn.scalar(sa.text('SELECT count(*) FROM ait_token_wallet')),0)

if __name__=='__main__':unittest.main()
