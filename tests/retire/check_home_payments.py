"""Actual RCM adapter/global quote/Paystack verification on LOCAL temporary tables.
No app factory, production connection, real checkout, webhook delivery or email.
"""
import ast
import importlib.util
import json
import sys
import types
import unittest
from copy import deepcopy
from datetime import datetime, timezone
from decimal import Decimal
from unittest.mock import Mock, patch
from uuid import uuid4
import hashlib, hmac, os, requests
import sqlalchemy as sa
from sqlalchemy import select,and_,or_
from sqlalchemy.exc import SQLAlchemyError
from flask import Blueprint,abort,current_app,flash,redirect,render_template,request,session,url_for
from flask_login import current_user,login_required
from flask_wtf import FlaskForm
from wtforms import StringField,SubmitField
from wtforms.validators import DataRequired,Length
from lxml import html
from check_public_auth import PublicAuthTests,ROOT

class HomePaymentTests(PublicAuthTests):
    real_gateway=True
    def setUp(self):
        super().setUp()
        for name in ('app.program_retire.payment_storage','app.program_retire.payments','app.program_retire.commercial_access'):
            sys.modules.pop(name,None)
        # Everything is TEMP and scoped to the already verified loopback session.
        for ddl in [
            'CREATE TEMP TABLE auth_subject(id integer PRIMARY KEY,slug text UNIQUE)',
            'CREATE TEMP TABLE auth_pricing(id integer PRIMARY KEY,subject_id integer,role text,plan text,currency text,amount_cents integer,is_active integer,active_from timestamp,active_to timestamp)',
            'CREATE TEMP TABLE ref_country_currency(alpha2 text PRIMARY KEY,currency text,is_active boolean,fx_to_zar numeric DEFAULT 1)',
            'CREATE TEMP TABLE subject_country_price(id serial PRIMARY KEY,subject_id integer,country_code text,local_amount_cents integer,zar_amount_cents integer,is_active boolean,price_version integer,local_currency text)',
            'CREATE TEMP TABLE retirement_organisation(id serial PRIMARY KEY,name varchar(200),owner_user_id integer REFERENCES pg_temp."user"(id))',
            'CREATE TEMP TABLE retirement_role(id integer PRIMARY KEY,code text)',
            'CREATE TEMP TABLE retirement_membership(id serial PRIMARY KEY,organisation_id integer REFERENCES pg_temp.retirement_organisation(id),user_id integer REFERENCES pg_temp."user"(id),UNIQUE(organisation_id,user_id))',
            'CREATE TEMP TABLE "Paystack_payment"(id serial PRIMARY KEY,user_id integer,email text,subject_slug text,amount_cents integer,currency text,status text,checkout_id text UNIQUE,gateway_reference text,paid_at timestamp,created_at timestamp)']:
            self.conn.exec_driver_sql(ddl)
        spec=importlib.util.spec_from_file_location('rcm_migration',ROOT/'migrations/versions/rcm_commercial_payment_003.py')
        migration=importlib.util.module_from_spec(spec);spec.loader.exec_module(migration);self.migration=migration
        for ddl in migration.DDL:
            self.conn.exec_driver_sql(ddl.replace('CREATE TABLE public.','CREATE TEMP TABLE pg_temp.').replace('public.','pg_temp.'))
        self.conn.exec_driver_sql('ALTER TABLE pg_temp.system_settings ALTER COLUMN value TYPE text')
        self.conn.exec_driver_sql("INSERT INTO auth_subject VALUES (46,'retire')")
        self.conn.exec_driver_sql("INSERT INTO auth_pricing VALUES (1,46,'user','enrollment','ZAR',9000,1,TIMESTAMP '2020-01-01',NULL)")
        self.conn.exec_driver_sql("INSERT INTO ref_country_currency(alpha2,currency,is_active) VALUES ('GB','GBP',true),('ZA','ZAR',true),('XX','XXX',true)")
        self.conn.exec_driver_sql("INSERT INTO subject_country_price VALUES (1,46,'GB',4500,11500,true,3,'GBP'),(2,46,'ZA',9000,9000,true,2,'ZAR')")
        policy=dict(version=8,values=dict(initial_tokens='100',year_one='1.0000',year_two='1.5000',annual_increase='0.05',minimum_monthly='20'),history=[])
        self.conn.execute(sa.text('INSERT INTO system_settings(key,value) VALUES (:key,:value)'),{'key':'rcm_token_pricing_v1','value':json.dumps(policy)})
        self.original_policy=json.dumps(policy)
        base=self.User.__bases__[0]
        class Subject(base):
            __tablename__='auth_subject'
            id=sa.Column(sa.Integer,primary_key=True);slug=sa.Column(sa.Text)
        class Pricing(base):
            __tablename__='auth_pricing'
            id=sa.Column(sa.Integer,primary_key=True);subject_id=sa.Column(sa.Integer)
            role=sa.Column(sa.Text);plan=sa.Column(sa.Text);currency=sa.Column(sa.Text)
            amount_cents=sa.Column(sa.Integer);is_active=sa.Column(sa.Integer)
            active_from=sa.Column(sa.DateTime);active_to=sa.Column(sa.DateTime)
        pricing=types.ModuleType('app.payments.pricing')
        pricing.__dict__.update(db=types.SimpleNamespace(session=self.sessions,text=sa.text),text=sa.text,select=select,and_=and_,or_=or_,datetime=datetime,
            AuthSubject=Subject,AuthPricing=Pricing,VAT_RATE=0.15)
        source=ast.parse((ROOT/'app/payments/pricing.py').read_text(encoding='utf-8'))
        nodes=[n for n in source.body if isinstance(n,ast.FunctionDef) and n.name in ('price_for_country','get_subject_price','countries_from_ref_with_names','price_cents_for','subject_id_for')]
        exec(compile(ast.Module(body=nodes,type_ignores=[]),'actual-global-pricing','exec'),pricing.__dict__)
        package=types.ModuleType('app.payments');package.__path__=[str(ROOT/'app/payments')]
        sys.modules['app.payments']=package;sys.modules['app.payments.pricing']=pricing
        retire=sys.modules['app.program_retire'];retire.retire_bp=Blueprint('unused_retire',__name__)
        from app.program_retire import payment_storage
        payment_storage.SCHEMA='pg_temp'
        import app.program_retire.payments as payments
        self.payments=payments
        for endpoint,path,methods in [
            ('payment_review','/payments/<uuid:order_id>/review',['GET','POST']),
            ('payment_checkout','/payments/<uuid:order_id>/checkout',['POST']),
            ('payment_check','/payments/<uuid:order_id>/check',['POST']),
            ('payment_return','/payments/return',['GET']),
            ('payment_cancel','/payments/<uuid:order_id>/cancel',['POST']),
            ('commercial_accounts','/commercial',['GET']),
            ('commercial_account','/commercial/<int:organisation_id>',['GET'])]:
            self.app.add_url_rule('/retire'+path,'retire_bp.'+endpoint,getattr(payments,endpoint),methods=methods)
        self.app.add_url_rule('/retire/organisations/<int:organisation_id>/dashboard','retire_bp.dashboard',lambda organisation_id:'Home dashboard')
        # Execute the actual registration form/controller, preserving CSRF/login.
        tree=ast.parse((ROOT/'app/program_retire/routes.py').read_text(encoding='utf-8'))
        nodes=[n for n in tree.body if isinstance(n,ast.ClassDef) and n.name=='OrganisationRegistrationForm']
        node=next(n for n in tree.body if isinstance(n,ast.FunctionDef) and n.name=='register');node.decorator_list=[];nodes.append(node)
        ns=dict(__name__='app.program_retire.routes',__package__='app.program_retire',FlaskForm=FlaskForm,StringField=StringField,SubmitField=SubmitField,DataRequired=DataRequired,Length=Length,
            db=self.db,redirect=redirect,url_for=url_for,render_template=render_template,SQLAlchemyError=SQLAlchemyError,flash=flash)
        exec(compile(ast.Module(body=nodes,type_ignores=[]),'actual-registration','exec'),ns)
        self.app.view_functions['retire_bp.register']=login_required(ns['register'])
        self.app.add_url_rule('/retire/register','retire_bp.register',methods=['POST'])
        gateway=types.ModuleType('app.payments.paystack');gateway.paystack_bp=Blueprint('paystack_bp',__name__)
        gateway.__dict__.update(request=request,session=session,abort=abort,db=self.db,csrf=self.app.extensions['csrf'],current_app=current_app,
            jsonify=__import__('flask').jsonify,requests=requests,os=os,hmac=hmac,hashlib=hashlib,json=json,uuid4=uuid4,url_for=url_for,
            get_paystack_secret=lambda *a:'sk_test_fixture',flash=flash,render_template=render_template,redirect=redirect)
        tree=ast.parse((ROOT/'app/payments/paystack.py').read_text(encoding='utf-8'))
        nodes=[n for n in tree.body if isinstance(n,ast.FunctionDef) and n.name in ('create_paystack_transaction','process_verified_payment','fulfill_order','webhook','_rcm_country_request','checkout_review','pricing_lock','checkout_cancel') or isinstance(n,ast.Assign) and any(isinstance(t,ast.Name) and t.id=='COUNTRY_PRICE_SETTLEMENT_CURRENCY' for t in n.targets)]
        exec(compile(ast.Module(body=nodes,type_ignores=[]),'actual-paystack','exec'),gateway.__dict__)
        sys.modules['app.payments.paystack']=gateway;self.gateway=gateway
        self.app.register_blueprint(gateway.paystack_bp)
        from app.payments import paystack_security
        self.security=paystack_security
        self.app.add_url_rule('/gateway-return','paystack_bp.paystack_success',lambda:'callback')
        self.post_gateway=patch.object(requests,'post',side_effect=self.initialize);self.post_gateway.start();self.addCleanup(self.post_gateway.stop)
        self.get_gateway=patch.object(requests,'get',side_effect=AssertionError('Unexpected external verification'));self.verify_get=self.get_gateway.start();self.addCleanup(self.get_gateway.stop)
        for endpoint,path in [('paystack_bp.pricing_lock','/global/lock'),('paystack_bp.checkout_cancel','/global/cancel'),('paystack_bp.checkout_review','/global/review'),('auth_bp.start_registration','/global/register')]:
            if endpoint not in self.app.view_functions:self.app.add_url_rule(path,endpoint,lambda:'legacy action')
        package.payment_bp=Blueprint('payment_bp',__name__)
        sys.modules.pop('app.payments.pricing_review',None)
        importlib.import_module('app.payments.pricing_review')
        self.app.register_blueprint(package.payment_bp)
        self.app.add_url_rule('/admin/pricing','admin_bp.manage_pricing',lambda:'prices')
        self.signup('/retire/register','owner@example.org')
        self.order_payloads=[]

    def initialize(self,url,**kwargs):
        self.order_payloads.append(deepcopy(kwargs['json']))
        return Mock(json=lambda:dict(status=True,data=dict(authorization_url='https://checkout.paystack.com/fixture',reference=kwargs['json']['reference'])))

    def create_order(self,name='A Home'):
        page=self.client.get('/retire/register')
        self.assertNotIn('disabled>Confirm and Continue to Paystack',page.text)
        response=self.client.post('/retire/register',data=dict(name=name,csrf_token=self.token(page)))
        self.assertEqual(response.status_code,302,response.text)
        row=self.conn.execute(sa.text('SELECT * FROM retirement_registration_order WHERE home_name=:name'),{'name':name}).mappings().one()
        return dict(row)

    def select_country(self,order,country='GB'):
        path='/retire/payments/'+order['id']+'/review'
        page=self.client.get(path);self.assertEqual(page.status_code,200,page.text)
        response=self.client.post(path,data=dict(country=country,csrf_token=self.token(page)))
        return response

    def checkout(self,order):
        page=self.client.get('/retire/payments/'+order['id']+'/review')
        return self.client.post('/retire/payments/'+order['id']+'/checkout',data=dict(csrf_token=self.token(page)))

    def transaction(self,order):
        payload=self.order_payloads[-1]
        return dict(reference=order['reference'],status='success',amount=payload['amount'],currency=payload['currency'],domain='test',metadata=deepcopy(payload['metadata']))

    def verify(self,transaction):
        self.verify_get.side_effect=None
        self.verify_get.return_value=Mock(json=lambda:dict(status=True,data=deepcopy(transaction)))

    def count(self,table):return self.conn.scalar(sa.text('SELECT count(*) FROM '+table))

    def test_complete_journey_country_prices_credit_activation_and_join(self):
        self.assertNotIn('Join a Registered Home',self.client.get('/retire/onboarding').text)
        order=self.create_order();self.assertEqual(self.count('retirement_organisation'),0)
        self.assertEqual(self.select_country(order).status_code,302)
        page=self.client.get('/retire/payments/'+order['id']+'/review')
        self.assertIn('45.00',page.text);self.assertIn('115.00',page.text);self.assertIn('GBP',page.text)
        self.assertNotIn('PayFast',page.text)
        response=self.checkout(order);self.assertEqual(response.location,'https://checkout.paystack.com/fixture')
        payload=self.order_payloads[-1];self.assertEqual((payload['amount'],payload['currency'],payload['metadata']['tokens_purchased']),(11500,'ZAR',45))
        self.assertEqual(self.count('retirement_home_wallet'),0)
        self.verify(self.transaction(order))
        confirmation=self.client.get('/retire/payments/return?reference='+order['reference'])
        self.assertEqual(confirmation.status_code,200,confirmation.text);self.assertIn('Payment verified',confirmation.text)
        self.assertEqual(self.count('retirement_organisation'),1);self.assertEqual(self.count('retirement_membership'),0)
        self.assertEqual(self.conn.scalar(sa.text('SELECT balance FROM retirement_home_wallet')),45)
        self.assertEqual(self.count('retirement_home_credit'),1);self.assertEqual(self.count('"Paystack_payment"'),1)
        self.assertEqual(self.count('ait_token_wallet'),0)
        self.assertIn('Join a Registered Home',self.client.get('/retire/onboarding').text)
        self.assertEqual(self.conn.scalar(sa.text("SELECT value FROM system_settings WHERE key='rcm_token_pricing_v1'")),self.original_policy)

    def test_migration_approval_foundation_guard_and_transactional_ddl(self):
        migration=self.migration
        inspector=sa.engine.reflection.Inspector(self.conn)
        adapter=types.SimpleNamespace(
            has_table=lambda table,schema=None:inspector.has_table(table,schema=self.conn.scalar(sa.text('SELECT current_schema()'))),
            get_columns=lambda table,schema=None:inspector.get_columns(table,schema=self.conn.scalar(sa.text('SELECT current_schema()'))),
            get_unique_constraints=lambda table,schema=None:inspector.get_unique_constraints(table,schema=self.conn.scalar(sa.text('SELECT current_schema()'))),
            get_indexes=lambda table,schema=None:inspector.get_indexes(table,schema=self.conn.scalar(sa.text('SELECT current_schema()'))))
        context=types.SimpleNamespace(opts={},config=None,as_sql=False)
        execute=lambda ddl:self.conn.exec_driver_sql(ddl.replace('CREATE TABLE public.','CREATE TEMP TABLE pg_temp.').replace('public.','pg_temp.'))
        op=types.SimpleNamespace(get_context=lambda:context,get_bind=lambda:self.conn,execute=execute)
        with patch.object(migration,'op',op):
            with self.assertRaisesRegex(RuntimeError,'authorisation'):migration.upgrade()
            legacy_spec=importlib.util.spec_from_file_location('legacy_payment_002',ROOT/'migrations/versions/rcm_home_payment_002.py')
            legacy=importlib.util.module_from_spec(legacy_spec);legacy_spec.loader.exec_module(legacy)
            context.opts['rcm_home_payment_approved']=True
            with patch.object(legacy,'op',op),patch.object(legacy.sa,'inspect',return_value=adapter):
                with self.assertRaisesRegex(RuntimeError,'retirement_membership'):legacy.upgrade()
            context.opts['rcm_commercial_payment_approved']=True
            # Roll the entire DDL exercise back; original temporary schema remains.
            with self.conn.begin_nested() as tx:
                self.conn.exec_driver_sql('DROP TABLE retirement_home_credit,retirement_home_wallet,retirement_registration_order')
                with patch.object(migration.sa,'inspect',return_value=adapter):migration.upgrade()
                self.assertTrue(self.conn.scalar(sa.text("SELECT to_regclass('pg_temp.retirement_home_wallet') IS NOT NULL")))
                self.assertEqual(self.count('retirement_home_wallet'),0)
                tx.rollback()
            self.assertTrue(self.conn.scalar(sa.text("SELECT to_regclass('pg_temp.retirement_home_wallet') IS NOT NULL")))
        with self.assertRaisesRegex(RuntimeError,'Forward-only'):migration.downgrade()

    def test_missing_schema_or_saved_policy_keeps_registration_blocked(self):
        self.sessions.execute(sa.text("DELETE FROM system_settings WHERE key='rcm_token_pricing_v1'"));self.sessions.commit()
        page=self.client.get('/retire/register')
        response=self.client.post('/retire/register',data=dict(name='Blocked Home',csrf_token=self.token(page)))
        self.assertEqual(response.status_code,503)
        self.assertEqual(self.count('retirement_registration_order'),0)
        with self.conn.begin_nested() as tx:
            self.conn.exec_driver_sql('DROP TABLE retirement_home_credit,retirement_home_wallet,retirement_registration_order')
            page=self.client.get('/retire/register')
            self.assertIn('disabled>Confirm and Continue to Paystack',page.text)
            tx.rollback()

    def test_browser_registration_country_checkout_and_confirmation(self):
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
                    page=browser.new_page()
                    page.route('**/*',lambda route: route.continue_() if route.request.url.startswith(origin+'/') else route.fulfill(status=200,content_type='text/html',body='Mock Paystack checkout'))
                    page.goto(origin+'/retire/about')
                    page.get_by_role('link',name='Tokens',exact=True).click()
                    self.assertEqual(page.get_by_role('heading').inner_text(),'Retirement Centre Management Tokens')
                    page.get_by_role('link',name='Select Country',exact=True).click()
                    page.wait_for_url('**/checkout/review?**')
                    self.assertFalse(page.locator('[name=name]').count())
                    self.assertIn('text-2xl',page.get_by_role('heading',name='Select Country',exact=True).get_attribute('class'))
                    page.locator('select[name=country]').select_option('GB')
                    page.wait_for_function("document.body.innerText.includes('Continue to Registration')")
                    self.assertEqual(page.locator('input:not([type=hidden])').count(),0)
                    self.assertIn('45.00 GBP',page.locator('table').inner_text())
                    self.assertIn('115.00 ZAR',page.locator('table').inner_text())
                    self.assertTrue(all('text-right' in value for value in page.locator('table td').evaluate_all('(items)=>items.map(e=>e.className)')))
                    page.get_by_role('link',name='Continue to Registration',exact=True).click()
                    page.locator('[name=full_name]').fill('Browser founder')
                    page.locator('[name=email]').fill('browser@example.org')
                    page.locator('[name=password]').fill('synthetic-password')
                    page.get_by_role('button',name='Register',exact=True).click()
                    page.wait_for_url(origin+'/retire/register')
                    self.assertIn('United Kingdom',page.locator('table').inner_text())
                    self.assertIn('45.00 GBP',page.locator('table').inner_text())
                    self.assertIn('115.00 ZAR',page.locator('table').inner_text())
                    self.assertEqual(page.locator('input:not([type=hidden]):not([name=name])').count(),0)
                    self.assertEqual(page.locator('select[name=country]').count(),0)
                    self.assertEqual(self.count('retirement_home_wallet'),0)
                    page.locator('[name=name]').fill('Browser Home')
                    page.get_by_role('button',name='Confirm and Continue to Paystack',exact=True).click()
                    page.wait_for_url('https://checkout.paystack.com/fixture')
                    order=dict(self.conn.execute(sa.text("SELECT * FROM retirement_registration_order WHERE home_name='Browser Home'")).mappings().one())
                    self.verify(self.transaction(order))
                    page.goto(origin+'/retire/payments/return?reference='+order['reference'])
                    self.assertIn('Payment verified',page.locator('body').inner_text())
                    page.get_by_role('link',name='View Commercial Account').click()
                    self.assertIn('RCM Commercial Account',page.locator('body').inner_text())
                    self.assertIn('45 tokens',page.locator('body').inner_text())
                    self.assertEqual(self.count('retirement_membership'),0)
                finally:browser.close()
        finally:server.shutdown();thread.join(timeout=5);server.server_close()
        self.assertEqual(self.count('retirement_home_credit'),1)

    def test_existing_account_browser_signs_in_once_and_resumes_payment(self):
        self.existing_account_browser(via_registration=False)

    def test_existing_account_registration_browser_continues_without_login(self):
        self.existing_account_browser(via_registration=True)

    def existing_account_browser(self,via_registration):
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
                    page=browser.new_page()
                    page.route('**/*',lambda route:route.continue_() if route.request.url.startswith(origin+'/') else route.fulfill(status=200,content_type='text/html',body='Mock gateway'))
                    page.goto(origin+'/checkout/review?subject_id=46&subject=retire')
                    names=page.locator('select[name=country] option').all_text_contents()[1:]
                    self.assertEqual([n.strip().casefold() for n in names],sorted(n.strip().casefold() for n in names))
                    page.locator('select[name=country]').select_option('GB')
                    page.get_by_role('link',name='Continue to Registration',exact=True).click()
                    if via_registration:
                        page.locator('[name=full_name]').fill('Existing founder')
                    else:page.get_by_role('link',name='Sign In',exact=True).click()
                    page.locator('[name=email]').fill('owner@example.org')
                    page.locator('[name=password]').fill('synthetic-password')
                    page.get_by_role('button',name='Register' if via_registration else 'Sign in',exact=True).click()
                    page.wait_for_url(origin+'/retire/register')
                    self.assertIn('45.00 GBP',page.locator('table').inner_text())
                    self.assertIn('115.00 ZAR',page.locator('table').inner_text())
                    self.assertEqual(self.count('retirement_home_wallet'),0)
                    page.locator('[name=name]').fill('Existing account home')
                    page.get_by_role('button',name='Confirm and Continue to Paystack',exact=True).click()
                    page.wait_for_url('https://checkout.paystack.com/fixture')
                    order=dict(self.conn.execute(sa.text("SELECT * FROM retirement_registration_order WHERE home_name='Existing account home'")).mappings().one())
                    self.assertEqual(order['owner_user_id'],self.User.query.filter_by(email='owner@example.org').one().id)
                    self.assertEqual((order['country_code'],order['amount_cents'],order['tokens']),('GB',11500,45))
                    self.verify(self.transaction(order))
                    page.goto(origin+'/retire/payments/return?reference='+order['reference'])
                    self.assertIn('Payment verified',page.locator('body').inner_text())
                    self.assertEqual(self.count('retirement_home_credit'),1)
                    self.assertEqual(self.User.query.count(),1)
                finally:browser.close()
        finally:server.shutdown();thread.join(timeout=5);server.server_close()

    def test_registration_retains_quote_and_rejects_price_change_without_payment(self):
        self.client=self.app.test_client()
        page=self.client.get('/checkout/review?subject_id=46&subject=retire')
        self.client.post('/pricing/lock',data=dict(subject_id='46',country='GB',csrf_token=self.token(page),amount_cents='1',tokens='99999'))
        page=self.client.get('/checkout/review?subject_id=46&subject=retire')
        target=html.fromstring(page.text).xpath('//a[text()="Continue to Registration"]/@href')[0]
        self.assertIn('/register?',target);self.assertIn('subject=retire',target)
        with self.client.session_transaction() as state:
            original=dict(state['rcm_purchase_quote']);state['is_admin']=True;state['user_id']=999
        self.assertEqual((original['subject_id'],original['local_cents'],original['amount_cents'],original['tokens']),(46,4500,11500,'45'))
        form=self.client.get(target)
        self.sessions.execute(sa.text('UPDATE subject_country_price SET zar_amount_cents=12000,price_version=4 WHERE id=1'));self.sessions.commit()
        created=self.client.post('/register',data=dict(next='/retire/register',subject='retire',full_name='New founder',email='continuation@example.org',password='synthetic-password',csrf_token=self.token(form),amount_cents='1',tokens='99999'))
        self.assertEqual(created.location,'/retire/register')
        with self.client.session_transaction() as state:
            self.assertTrue(state['_fresh']);self.assertEqual(state['rcm_country'],'GB')
            self.assertEqual(state['rcm_purchase_quote'],original)
            self.assertFalse(state['is_admin']);self.assertNotEqual(state['user_id'],999)
        form=self.client.get(created.location)
        response=self.client.post('/retire/register',data=dict(name='Price changed home',csrf_token=self.token(form),payment_confirmation=html.fromstring(form.text).xpath('//input[@name="payment_confirmation"]/@value')[0]))
        self.assertEqual(response.status_code,409)
        self.assertIn('pricing changed',response.text)
        self.assertEqual(len(self.order_payloads),0);self.assertEqual(self.count('retirement_home_wallet'),0)
        self.client.get('/checkout/review?subject_id=46&subject=retire')
        form=self.client.get('/retire/register')
        self.assertEqual(self.client.post('/retire/register',data=dict(name='Price changed home',csrf_token=self.token(form),payment_confirmation=html.fromstring(form.text).xpath('//input[@name="payment_confirmation"]/@value')[0])).status_code,302)
        row=self.conn.execute(sa.text("SELECT country_code,amount_cents,tokens FROM retirement_registration_order WHERE home_name='Price changed home'")).one()
        self.assertEqual(tuple(row),('GB',12000,45))
        self.assertEqual(self.count('retirement_registration_order'),1)
        from app.auth.rcm_context import rcm_payment_snapshot
        self.assertIsNone(rcm_payment_snapshot(dict(original,owner_user_id=1),'GB'))
        self.assertIsNone(rcm_payment_snapshot(dict(original,tokens='99999'),'GB'))

    def test_home_confirmation_rejects_tampering_and_stale_country_tab(self):
        page=self.client.get('/checkout/review?subject_id=46&subject=retire')
        self.client.post('/pricing/lock',data=dict(subject_id=46,country='GB',csrf_token=self.token(page)))
        form=self.client.get('/retire/register')
        confirmation=html.fromstring(form.text).xpath('//input[@name="payment_confirmation"]/@value')[0]
        for value in ('',confirmation+'tampered'):
            response=self.client.post('/retire/register',data=dict(name='No Home',csrf_token=self.token(form),payment_confirmation=value))
            self.assertEqual(response.status_code,409)
        page=self.client.get('/checkout/review?subject_id=46&subject=retire')
        self.client.post('/pricing/lock',data=dict(subject_id=46,country='ZA',csrf_token=self.token(page)))
        response=self.client.post('/retire/register',data=dict(name='No Home',csrf_token=self.token(form),payment_confirmation=confirmation))
        self.assertEqual(response.status_code,409)
        self.assertEqual(self.count('retirement_registration_order'),0)
        self.assertEqual(self.count('retirement_home_wallet'),0)
        self.assertEqual(len(self.order_payloads),0)

    def test_public_country_selection_without_login_home_or_payment_schema(self):
        self.client=self.app.test_client()
        before=self.conn.execute(sa.text('SELECT * FROM subject_country_price ORDER BY id')).all()
        with self.conn.begin_nested() as tx:
            self.conn.exec_driver_sql('DROP TABLE retirement_home_credit,retirement_home_wallet,retirement_registration_order,retirement_membership,retirement_role,retirement_organisation')
            pricing=html.fromstring(self.client.get('/retire/pricing').text)
            target=pricing.xpath('//a[text()="Select Country"]/@href')[0]
            self.assertIn('/checkout/review?',target);self.assertIn('subject_id=46',target)
            page=self.client.get(target);self.assertEqual(page.status_code,200,page.text)
            self.assertIn('Select your country',page.text)
            self.assertNotIn('organisation-registration',page.text)
            tree=html.fromstring(page.text)
            action=tree.xpath('//form[@id="country-form"]/@action')[0]
            response=self.client.post(action,data={'country':'GB','subject_id':'46','csrf_token':self.token(page)})
            self.assertEqual(response.status_code,302)
            selected=self.client.get(response.location)
            self.assertIn('45.00',selected.text);self.assertIn('115.00',selected.text)
            with self.client.session_transaction() as state:self.assertNotIn('_user_id',state)
            self.assertEqual(len(self.order_payloads),0)
            self.assertEqual(self.conn.execute(sa.text('SELECT * FROM subject_country_price ORDER BY id')).all(),before)
            tx.rollback()

    def test_public_country_selection_retains_csrf_and_subject_identity_guards(self):
        self.client=self.app.test_client()
        self.assertEqual(self.client.get('/checkout/review?subject_id=46').status_code,200)
        self.assertEqual(self.client.get('/checkout/review?subject_id=46&subject=reading').status_code,400)
        self.assertEqual(self.client.post('/pricing/lock',data={'subject_id':'46','country':'GB'}).status_code,400)
        self.assertEqual(self.count('retirement_registration_order'),0)
        self.assertEqual(len(self.order_payloads),0)

    def test_commercial_ownership_isolated_without_operational_membership(self):
        order=self.create_order();self.select_country(order);self.checkout(order)
        self.verify(self.transaction(order));self.client.get('/retire/payments/return?reference='+order['reference'])
        home=self.conn.scalar(sa.text('SELECT organisation_id FROM retirement_registration_order WHERE id=:id'),{'id':order['id']})
        path='/retire/commercial/'+str(home)
        self.assertEqual(self.client.get(path).status_code,200)
        self.assertEqual(self.count('retirement_membership'),0)
        self.assertEqual(self.count('retirement_role'),0)
        self.client=self.app.test_client();self.signup('/retire/register','other@example.org')
        other=self.User.query.filter_by(email='other@example.org').one()
        # Even an operational owner ID does not transfer the purchasing account.
        self.sessions.execute(sa.text('UPDATE retirement_organisation SET owner_user_id=:uid WHERE id=:home'),{'uid':other.id,'home':home});self.sessions.commit()
        self.assertEqual(self.client.get(path).status_code,404)
        self.assertNotIn(order['home_name'],self.client.get('/retire/commercial').text)
        self.client=self.app.test_client();self.signin('/retire/commercial','owner@example.org')
        self.assertEqual(self.client.get(path).status_code,200)
        self.assertEqual(self.count('retirement_membership'),0)

    def test_duplicate_order_checkout_callback_and_webhook_are_idempotent(self):
        order=self.create_order();again=self.create_order();self.assertEqual(order['id'],again['id'])
        self.assertEqual(self.count('retirement_registration_order'),1)
        self.select_country(order);self.checkout(order);self.checkout(order)
        self.assertEqual(len(self.order_payloads),1)
        transaction=self.transaction(order);self.verify(transaction)
        for _ in range(2):self.client.get('/retire/payments/return?reference='+order['reference'])
        body=json.dumps(dict(event='charge.success',data=transaction)).encode()
        signature=hmac.new(b'sk_test_fixture',body,hashlib.sha512).hexdigest()
        self.assertEqual(self.client.post('/webhook',data=body,content_type='application/json',headers={'x-paystack-signature':signature}).status_code,200)
        self.assertEqual(self.count('retirement_organisation'),1);self.assertEqual(self.count('retirement_home_credit'),1)
        self.assertEqual(self.conn.scalar(sa.text('SELECT balance FROM retirement_home_wallet')),45)

    def test_signed_webhook_and_signin_do_not_require_operational_membership(self):
        order=self.create_order();self.select_country(order);self.checkout(order)
        transaction=self.transaction(order);self.verify(transaction)
        self.client=self.app.test_client()
        body=json.dumps(dict(event='charge.success',data=transaction)).encode()
        signature=hmac.new(b'sk_test_fixture',body,hashlib.sha512).hexdigest()
        response=self.client.post('/webhook',data=body,content_type='application/json',headers={'x-paystack-signature':signature})
        self.assertEqual(response.status_code,200,response.text)
        self.assertEqual(self.count('retirement_home_credit'),1)
        self.assertEqual(self.count('retirement_membership'),0)
        self.assertEqual(self.count('retirement_role'),0)
        callback=self.client.get('/retire/payments/return?reference='+order['reference'])
        self.assertEqual(callback.status_code,302)
        self.assertIn('/login?next=/retire/commercial',callback.location)
        self.assertEqual(self.signin('/retire/commercial','owner@example.org').location,'/retire/commercial')
        self.assertIn(order['home_name'],self.client.get('/retire/commercial').text)

    def test_dynamic_prices_initial_quantity_and_separate_home_wallets(self):
        for name,quantity,amount in [('Home A',100,11500),('Home B',175,13000)]:
            if quantity==175:
                policy=json.loads(self.original_policy);policy['values']['initial_tokens']='175'
                self.sessions.execute(sa.text("UPDATE system_settings SET value=:value WHERE key='rcm_token_pricing_v1'"),{'value':json.dumps(policy)})
                self.sessions.execute(sa.text('UPDATE subject_country_price SET zar_amount_cents=:amount,price_version=4 WHERE id=1'),{'amount':amount});self.sessions.commit()
            order=self.create_order(name);self.select_country(order);self.checkout(order)
            self.assertEqual(self.order_payloads[-1]['amount'],amount)
            self.verify(self.transaction(order));self.client.get('/retire/payments/return?reference='+order['reference'])
        self.assertEqual(sorted(self.conn.scalars(sa.text('SELECT balance FROM retirement_home_wallet'))),[45,45])
        self.assertEqual(self.count('retirement_organisation'),2);self.assertEqual(self.count('ait_token_transaction'),0)

    def test_cancel_failure_timeout_and_recovery_keep_the_same_reference(self):
        order=self.create_order();self.select_country(order)
        with patch.object(requests,'post',side_effect=requests.Timeout):
            self.assertEqual(self.checkout(order).status_code,302)
        self.assertEqual(self.checkout(order).status_code,409)
        self.assertEqual(self.count('retirement_home_wallet'),0)
        page=self.client.get('/retire/payments/'+order['id']+'/review')
        cancel=self.client.post('/retire/payments/'+order['id']+'/cancel',data={'csrf_token':self.token(page)})
        self.assertEqual(cancel.status_code,200)
        self.verify_get.side_effect=requests.Timeout
        self.client.get('/retire/payments/return?reference='+order['reference'])
        self.assertEqual(self.count('retirement_organisation'),0)
        # Provider eventually confirms the original initialized reference.
        with self.app.test_request_context('/'):
            token=self.security.signed_order(order['reference'],order['email'],'retire',11500,'ZAR',45)
        transaction=dict(reference=order['reference'],status='success',amount=11500,currency='ZAR',domain='test',metadata=dict(subject='retire',email=order['email'],tokens_purchased=45,order_token=token,rcm_order_id=order['id']))
        self.verify(transaction);self.client.get('/retire/payments/return?reference='+order['reference'])
        self.assertEqual(self.count('retirement_home_credit'),1)

    def test_shared_country_template_preserves_non_rcm_actions(self):
        with self.app.test_request_context('/'):
            page=render_template('payments/pricing.html',subject_id=1,subject_slug='reading',countries=[],loss_free=False,
                price=dict(has_quote=True,is_discount=False,country_code='GB',local_amount=45,local_currency='GBP',estimated_zar=115,fx_rate=2.5))
        tree=html.fromstring(page)
        self.assertTrue(tree.xpath('//form[@id="country-form"][@action="/pricing/lock"]'))
        self.assertTrue(tree.xpath('//form[@action="/checkout/cancel"]'))
        self.assertTrue(tree.xpath('//a[contains(@href,"/global/register?")]'))
        self.assertNotIn('Confirm and Continue to Paystack',page)
        self.assertNotIn('Resident tokens per month',page)

    def test_country_quote_does_not_depend_on_personal_enrollment_or_anchor_price(self):
        self.sessions.execute(sa.text('DELETE FROM auth_pricing'));self.sessions.commit()
        order=self.create_order()
        self.assertEqual(self.select_country(order).status_code,302)
        self.assertEqual(self.checkout(order).status_code,302)
        self.assertEqual(self.order_payloads[-1]['amount'],11500)
        self.assertEqual(self.order_payloads[-1]['currency'],self.gateway.COUNTRY_PRICE_SETTLEMENT_CURRENCY)

    def test_verified_110_policy_and_new_minimum_without_price_rewriting(self):
        policy=json.loads(self.original_policy)
        policy['version']=4;policy['values']['initial_tokens']='110'
        policy['history']=[dict(version=3,values=dict(initial_tokens='100'))]
        raw=json.dumps(policy)
        self.sessions.execute(sa.text("UPDATE system_settings SET value=:v WHERE key='rcm_token_pricing_v1'"),{'v':raw});self.sessions.commit()
        order=self.create_order();self.select_country(order)
        self.assertEqual(self.checkout(order).status_code,302)
        self.verify(self.transaction(order))
        self.assertEqual(self.client.get('/retire/payments/return?reference='+order['reference']).status_code,200)
        self.assertEqual(self.conn.scalar(sa.text('SELECT balance FROM retirement_home_wallet')),45)
        self.assertEqual(self.conn.scalar(sa.text("SELECT value FROM system_settings WHERE key='rcm_token_pricing_v1'")),raw)
        self.assertEqual(self.count('retirement_membership'),0)
        with self.app.app_context():
            from app.payments.country_prices import validate_transaction,PricingError
            validate_transaction(2000,'ZAR')
            with self.assertRaises(PricingError):validate_transaction(1999,'ZAR')
        # Existing low-value financial evidence is never rewritten by validation.
        other=self.create_order('Second Home')
        self.sessions.execute(sa.text('UPDATE subject_country_price SET zar_amount_cents=1999 WHERE id=1'));self.sessions.commit()
        self.assertEqual(self.select_country(other).status_code,409)
        self.assertEqual(len(self.order_payloads),1)

    def test_central_writer_decimals_versions_minimum_and_noop(self):
        from app.payments.country_prices import save_country_prices,PricingError,get_country_price
        self.conn.exec_driver_sql('ALTER TABLE auth_subject ADD COLUMN is_active integer DEFAULT 1')
        self.conn.exec_driver_sql('ALTER TABLE ref_country_currency ADD COLUMN IF NOT EXISTS fx_to_zar numeric DEFAULT 1')
        self.conn.exec_driver_sql("SELECT setval(pg_get_serial_sequence('pg_temp.subject_country_price','id'),2)")
        self.assertEqual(save_country_prices(self.sessions,46,{'GB':'45.00'}),0)
        self.assertEqual(get_country_price(46,'GB',session=self.sessions)['zar_amount_cents'],11500)
        self.sessions.execute(sa.text("UPDATE ref_country_currency SET fx_to_zar=21.81 WHERE alpha2='GB'"))
        self.assertEqual(save_country_prices(self.sessions,46,{'GB':'1.50'}),1)
        price=get_country_price(46,'GB',session=self.sessions)
        self.assertEqual((price['local_amount_cents'],price['zar_amount_cents'],price['price_version']),(150,3272,4))
        self.assertEqual(self.conn.scalar(sa.text("SELECT count(*) FROM subject_country_price WHERE country_code='GB'")),1)
        self.assertEqual(price['id'],1)
        self.assertEqual(save_country_prices(self.sessions,46,{'GB':'1.50'}),0)
        self.assertEqual(save_country_prices(self.sessions,46,{'GB':'0.50'}),1)
        self.assertEqual(get_country_price(46,'GB',session=self.sessions)['zar_amount_cents'],2000)
        with self.assertRaises(PricingError):save_country_prices(self.sessions,46,{'GB':'1.501'})
        with self.assertRaises(PricingError):get_country_price(46,'XX',session=self.sessions)
        self.sessions.execute(sa.text("INSERT INTO subject_country_price(subject_id,country_code,local_amount_cents,zar_amount_cents,is_active,price_version,local_currency) VALUES (46,'GB',100,2000,true,1,'GBP')"))
        with self.assertRaises(PricingError):get_country_price(46,'GB',session=self.sessions)

    def test_existing_unique_country_rows_repeat_updates_insert_and_rollback(self):
        from app.payments.country_prices import save_country_prices,get_country_price,PricingError
        from sqlalchemy.exc import IntegrityError
        self.conn.exec_driver_sql('ALTER TABLE subject_country_price ADD CONSTRAINT subject_country_price_subject_id_country_code_key UNIQUE(subject_id,country_code)')
        self.conn.exec_driver_sql('ALTER TABLE auth_subject ADD COLUMN is_active integer DEFAULT 1')
        self.conn.exec_driver_sql('ALTER TABLE ref_country_currency ADD COLUMN IF NOT EXISTS fx_to_zar numeric DEFAULT 1')
        self.conn.exec_driver_sql("UPDATE ref_country_currency SET fx_to_zar=21.81 WHERE alpha2='GB'")
        self.conn.exec_driver_sql("INSERT INTO ref_country_currency VALUES ('IN','INR',true,0.1),('AA','USD',true,18)")
        self.conn.exec_driver_sql("SELECT setval(pg_get_serial_sequence('pg_temp.subject_country_price','id'),2)")
        order=self.create_order('Existing paid home');self.select_country(order);self.checkout(order)
        self.verify(self.transaction(order));self.client.get('/retire/payments/return?reference='+order['reference'])
        tables=('retirement_registration_order','retirement_home_wallet','retirement_home_credit','"Paystack_payment"')
        history={t:self.conn.execute(sa.text('SELECT * FROM '+t)).all() for t in tables}
        constraint_sql="SELECT pg_get_constraintdef(oid) FROM pg_constraint WHERE conrelid='pg_temp.subject_country_price'::regclass AND conname='subject_country_price_subject_id_country_code_key'"
        constraint=self.conn.scalar(sa.text(constraint_sql))
        self.sessions.execute(sa.text("UPDATE subject_country_price SET is_active=false WHERE country_code='ZA'"));self.sessions.commit()
        for base,changed in (('110',3),('125',2),('110',2),('110',0)):
            self.assertEqual(save_country_prices(self.sessions,46,dict(GB=base,ZA=base,IN=base),recalculate=True),changed)
            self.sessions.commit()
            self.assertEqual(get_country_price(46,'GB',session=self.sessions)['id'],1)
            self.assertEqual(get_country_price(46,'ZA',session=self.sessions)['id'],2)
            self.assertEqual(self.count('subject_country_price'),3)
            self.assertEqual(self.conn.scalar(sa.text(constraint_sql)),constraint)
            for t,rows in history.items():self.assertEqual(self.conn.execute(sa.text('SELECT * FROM '+t)).all(),rows)
        self.assertEqual(get_country_price(46,'GB',session=self.sessions)['price_version'],6)
        india=get_country_price(46,'IN',session=self.sessions)
        self.assertEqual((india['local_amount_cents'],india['zar_amount_cents']),(20000,2000))
        before=self.conn.execute(sa.text('SELECT * FROM subject_country_price ORDER BY id')).all()
        # Both a new row and an earlier existing-row change must roll back even
        # when the caller catches the error without rolling back its transaction.
        with self.assertRaises(PricingError):
            save_country_prices(self.sessions,46,dict(AA='110',GB='130',ZZ='110'),recalculate=True)
        self.assertEqual(self.conn.execute(sa.text('SELECT * FROM subject_country_price ORDER BY id')).all(),before)
        self.conn.exec_driver_sql("ALTER TABLE subject_country_price ADD CHECK(country_code<>'ZA' OR local_amount_cents<20000)")
        with self.assertRaises(IntegrityError):
            save_country_prices(self.sessions,46,dict(GB='300',ZA='300'),recalculate=True)
        self.assertEqual(self.conn.execute(sa.text('SELECT * FROM subject_country_price ORDER BY id')).all(),before)
        self.assertEqual(self.conn.scalar(sa.text(constraint_sql)),constraint)
        for t,rows in history.items():self.assertEqual(self.conn.execute(sa.text('SELECT * FROM '+t)).all(),rows)

    def test_complete_194_country_register_supported_save_exclusions_and_payment_guards(self):
        from app.payments.country_prices import country_settlement_register,save_supported_country_prices,get_country_price,PricingError
        from sqlalchemy.exc import IntegrityError
        fixture=json.loads((ROOT/'tests/retire/fixtures/country_settlement_register_20261130.json').read_text(encoding='utf-8'))['countries']
        self.assertEqual(len(fixture),194)
        old=self.create_order('Historical before exclusions');self.select_country(old);self.checkout(old)
        transaction=self.transaction(old);self.verify(transaction)
        self.client.get('/retire/payments/return?reference='+old['reference'])
        tables=('retirement_registration_order','retirement_home_wallet','retirement_home_credit','"Paystack_payment"')
        history={t:self.conn.execute(sa.text('SELECT * FROM '+t)).all() for t in tables}
        self.conn.exec_driver_sql('ALTER TABLE ref_country_currency ADD COLUMN name text')
        self.conn.exec_driver_sql('ALTER TABLE auth_subject ADD COLUMN is_active integer DEFAULT 1')
        self.conn.exec_driver_sql('ALTER TABLE subject_country_price ADD CONSTRAINT subject_country_price_subject_id_country_code_key UNIQUE(subject_id,country_code)')
        self.conn.exec_driver_sql('DELETE FROM ref_country_currency')
        self.conn.execute(sa.text('INSERT INTO ref_country_currency(alpha2,name,currency,is_active,fx_to_zar) VALUES (:alpha2,:name,:currency,:is_active,:fx_to_zar)'),fixture)
        self.conn.exec_driver_sql("SELECT setval(pg_get_serial_sequence('pg_temp.subject_country_price','id'),2)")
        self.conn.execute(sa.text("INSERT INTO subject_country_price(subject_id,country_code,local_amount_cents,zar_amount_cents,is_active,price_version,local_currency) VALUES (46,:alpha2,15000,15000,true,1,:currency) ON CONFLICT(subject_id,country_code) DO NOTHING"),fixture)
        self.sessions.commit()
        self.assertEqual(self.count('subject_country_price'),194)
        original_ids=dict(self.conn.execute(sa.text('SELECT country_code,id FROM subject_country_price')).all())
        kp=self.conn.execute(sa.text("SELECT * FROM subject_country_price WHERE country_code='KP'")).one()
        validation_scans=[]
        def observe(conn,cursor,statement,parameters,context,executemany):
            if 'FROM ref_country_currency c ORDER BY alpha2' in statement:validation_scans.append(statement)
        sa.event.listen(self.conn,'before_cursor_execute',observe)
        try:report=save_supported_country_prices(self.sessions,46,'110')
        finally:sa.event.remove(self.conn,'before_cursor_execute',observe)
        self.assertEqual(len(validation_scans),1)
        self.sessions.commit()
        self.assertEqual(report['updated'],193)
        self.assertEqual([r['country'] for r in report['excluded']],['KP'])
        self.assertEqual(len(country_settlement_register(self.sessions)),194)
        self.assertEqual(self.conn.execute(sa.text("SELECT * FROM subject_country_price WHERE country_code='KP'")).one(),kp)
        selector=sys.modules['app.payments.pricing'].countries_from_ref_with_names
        displayed=[r['name'].casefold() for r in selector()]
        self.assertEqual(displayed,sorted(displayed))
        self.assertNotIn('KP',{r['code'] for r in selector()})
        with self.assertRaises(PricingError):get_country_price(46,'KP',session=self.sessions)
        # Stale browser selections must recover to a working selector, not a500.
        with self.client.session_transaction() as state:state['rcm_country']='KP'
        page=self.client.get('/checkout/review?subject_id=46&subject=retire')
        self.assertEqual(page.status_code,200,page.text)
        self.assertNotIn('KP',html.fromstring(page.text).xpath('//select[@name="country"]/option/@value'))
        for cc,rate in [('AD',None),('AE','0'),('AF','-1'),('AG','NaN')]:
            self.sessions.execute(sa.text('UPDATE ref_country_currency SET fx_to_zar=:fx WHERE alpha2=:cc'),{'cc':cc,'fx':rate})
        self.sessions.execute(sa.text("UPDATE ref_country_currency SET is_active=false WHERE alpha2='AL'"))
        self.sessions.execute(sa.text("UPDATE ref_country_currency SET currency='XXX' WHERE alpha2='AM'"))
        self.sessions.commit()
        excluded={'KP','AD','AE','AF','AG','AL','AM'}
        excluded_before={cc:self.conn.execute(sa.text('SELECT * FROM subject_country_price WHERE country_code=:cc'),{'cc':cc}).one() for cc in excluded}
        for base in ('125','110','110'):
            report=save_supported_country_prices(self.sessions,46,base);self.sessions.commit()
            self.assertEqual({r['country'] for r in report['excluded']},excluded)
            self.assertEqual(len(report['supported']),187)
            self.assertEqual(report['updated']+report['unchanged'],187)
            for cc,row in excluded_before.items():
                self.assertEqual(self.conn.execute(sa.text('SELECT * FROM subject_country_price WHERE country_code=:cc'),{'cc':cc}).one(),row)
            self.assertEqual(dict(self.conn.execute(sa.text('SELECT country_code,id FROM subject_country_price')).all()),original_ids)
        self.assertEqual(report['updated'],0)
        self.assertTrue(excluded.isdisjoint({r['code'] for r in selector()}))
        with self.app.test_request_context('/'):
            self.assertTrue(excluded.isdisjoint({r['code'] for r in self.payments.available_countries()}))
        for cc in excluded:
            with self.assertRaises(PricingError):get_country_price(46,cc,session=self.sessions)
        before=self.conn.execute(sa.text('SELECT * FROM subject_country_price ORDER BY id')).all()
        self.conn.exec_driver_sql("ALTER TABLE subject_country_price ADD CHECK(country_code<>'ZA' OR local_amount_cents<20000)")
        with self.assertRaises(IntegrityError):save_supported_country_prices(self.sessions,46,'300')
        self.assertEqual(self.conn.execute(sa.text('SELECT * FROM subject_country_price ORDER BY id')).all(),before)
        for table,rows in history.items():self.assertEqual(self.conn.execute(sa.text('SELECT * FROM '+table)).all(),rows)
        self.verify(transaction);self.client.get('/retire/payments/return?reference='+old['reference'])
        self.assertEqual(self.count('retirement_home_credit'),1)

    def test_shared_quote_reader_uses_country_record_and_retains_discount(self):
        source=ast.parse((ROOT/'app/payments/quote.py').read_text(encoding='utf-8'))
        node=next(n for n in source.body if isinstance(n,ast.FunctionDef) and n.name=='build_amount_quote')
        from decimal import Decimal,ROUND_HALF_UP
        namespace=dict(Decimal=Decimal,ROUND_HALF_UP=ROUND_HALF_UP)
        exec(compile(ast.Module(body=[node],type_ignores=[]),'actual-shared-quote','exec'),namespace)
        with self.app.test_request_context('/?country=GB'):
            quote=namespace['build_amount_quote']('retire','GB',False)
            self.assertEqual((quote['local_cents'],quote['final_zar_cents'],quote['price_version']),(4500,11500,3))
            discounted=namespace['build_amount_quote']('retire','GB',True)
            self.assertEqual((discounted['local_cents'],discounted['final_zar_cents']),(4050,10350))
            self.assertEqual(sys.modules['app.payments.pricing'].get_subject_price('retire')['amount_cents'],4500)
            from werkzeug.exceptions import Conflict
            with self.assertRaises(Conflict):namespace['build_amount_quote']('retire','XX',False)
            with self.assertRaises(Conflict):sys.modules['app.payments.pricing'].price_for_country(46,'XX')

    def global_review_fixture(self):
        self.conn.exec_driver_sql('ALTER TABLE auth_subject ADD COLUMN is_active integer DEFAULT 1')
        self.conn.exec_driver_sql('UPDATE ref_country_currency SET fx_to_zar=20')
        self.conn.exec_driver_sql("ALTER TABLE subject_country_price ADD COLUMN product_code text NOT NULL DEFAULT 'programme'")
        self.conn.exec_driver_sql("SELECT setval(pg_get_serial_sequence('pg_temp.subject_country_price','id'),2)")
        self.conn.exec_driver_sql('CREATE TEMP TABLE global_pricing_policy(version integer PRIMARY KEY,policy json NOT NULL,approved_by integer NOT NULL,approved_at timestamptz DEFAULT now())')
        self.conn.exec_driver_sql("CREATE TEMP TABLE global_pricing_review(id text PRIMARY KEY,period text,policy_version integer,baseline_hash text,policy json,proposal json,status text DEFAULT 'draft',approved_by integer,approved_at timestamptz,created_at timestamptz DEFAULT now(),UNIQUE(period,policy_version,baseline_hash))")
        policy=dict(source='Admin-approved fixture only',as_of='2026-11-29',
            products=[dict(subject_id=46,product='programme',base_local_cents=750)],
            countries=dict(GB=dict(currency='GBP',fx_to_zar='20',source='Synthetic fixture',as_of='2026-11-29')))
        self.sessions.execute(sa.text('INSERT INTO global_pricing_policy(version,policy,approved_by) VALUES (1,CAST(:p AS json),1)'),{'p':json.dumps(policy)})
        self.sessions.commit()
        return policy

    def test_quarterly_drafts_never_publish_and_explicit_publication_keeps_history(self):
        self.global_review_fixture()
        from app.payments.quarterly_prices import create_due_review,publish_review
        before=self.conn.execute(sa.text('SELECT * FROM subject_country_price ORDER BY id')).all()
        first=create_due_review(self.sessions)
        self.assertEqual(create_due_review(self.sessions),first)
        self.assertEqual(self.conn.execute(sa.text('SELECT * FROM subject_country_price ORDER BY id')).all(),before)
        publish_review(self.sessions,first,1)
        self.sessions.commit()
        self.assertEqual(self.conn.scalar(sa.text("SELECT status FROM global_pricing_review WHERE id=:id"),{'id':first}),'published')
        from app.payments.country_prices import get_country_price,PricingError
        quote=get_country_price(46,'GB',session=self.sessions)
        self.assertEqual((quote['local_amount_cents'],quote['zar_amount_cents'],quote['price_version']),(750,15000,4))
        self.assertEqual(self.conn.scalar(sa.text('SELECT zar_amount_cents FROM subject_country_price WHERE id=1')),15000)
        self.assertEqual(self.count('subject_country_price'),len(before))
        with self.assertRaises(PricingError):publish_review(self.sessions,first,1)
        self.assertEqual(self.count('retirement_home_credit'),0)
        self.assertEqual(self.conn.scalar(sa.text("SELECT value FROM system_settings WHERE key='rcm_token_pricing_v1'")),self.original_policy)

    def test_quarterly_stale_draft_rejected_and_recalculation_preserves_old_draft(self):
        self.global_review_fixture()
        from app.payments.quarterly_prices import create_due_review,publish_review,calculate
        from app.payments.country_prices import PricingError
        first=create_due_review(self.sessions)
        self.sessions.execute(sa.text('UPDATE subject_country_price SET zar_amount_cents=12000 WHERE id=1'))
        with self.assertRaises(PricingError):publish_review(self.sessions,first,1)
        second=create_due_review(self.sessions)
        self.assertNotEqual(first,second)
        self.assertEqual(self.conn.scalar(sa.text('SELECT count(*) FROM global_pricing_review')),2)
        with self.assertRaises(PricingError):calculate({},[])

    def test_product_adoption_is_explicit_and_countries_do_not_fallback(self):
        self.global_review_fixture()
        from app.payments.country_prices import enabled_product_quote,save_country_prices,get_country_price
        from werkzeug.exceptions import Conflict
        with self.app.test_request_context('/?country=GB'):
            self.assertIsNone(enabled_product_quote('retire','wallet_topup','GB'))
            save_country_prices(self.sessions,46,{'GB':'5.50'},product='wallet_topup')
            self.assertEqual(enabled_product_quote('retire','wallet_topup','GB')['local_amount_cents'],550)
            self.assertEqual(get_country_price(46,'GB',session=self.sessions)['local_amount_cents'],4500)
            with self.assertRaises(Conflict):enabled_product_quote('retire','wallet_topup','ZA')
        self.assertEqual(self.count('retirement_home_credit'),0)

    def test_global_review_requires_admin_csrf_and_explicit_publication(self):
        self.global_review_fixture()
        path='/pricing/review'
        self.assertEqual(self.client.get(path).status_code,403)
        with self.client.session_transaction() as state:state['is_admin']=True
        page=self.client.get(path);self.assertEqual(page.status_code,200,page.text)
        self.assertEqual(self.client.post(path,data=dict(action='draft')).status_code,400)
        result=self.client.post(path,data=dict(action='draft',csrf_token=self.token(page)))
        self.assertEqual(result.status_code,302)
        identity=self.conn.scalar(sa.text('SELECT id FROM global_pricing_review'))
        before=self.conn.execute(sa.text('SELECT * FROM subject_country_price ORDER BY id')).all()
        page=self.client.get(path)
        self.client.post(path,data=dict(action='publish',id=identity,csrf_token=self.token(page)))
        self.assertEqual(self.conn.execute(sa.text('SELECT * FROM subject_country_price ORDER BY id')).all(),before)
        page=self.client.get(path)
        self.client.post(path,data=dict(action='publish',id=identity,confirmation='PUBLISH',csrf_token=self.token(page)))
        self.assertEqual(self.conn.scalar(sa.text('SELECT status FROM global_pricing_review')),'published')
        self.assertEqual(self.count('retirement_home_credit'),0)

    def owner_cardinality_migration(self):
        self.conn.exec_driver_sql('ALTER TABLE retirement_organisation ALTER COLUMN owner_user_id SET NOT NULL')
        spec=importlib.util.spec_from_file_location('owner_cardinality_004',ROOT/'migrations/versions/rcm_owner_cardinality_004.py')
        module=importlib.util.module_from_spec(spec);spec.loader.exec_module(module)
        context=types.SimpleNamespace(opts={'rcm_owner_cardinality_approved':True},config=None,as_sql=False)
        module.op=types.SimpleNamespace(get_context=lambda:context,get_bind=lambda:self.conn)
        module.SCHEMA=self.conn.scalar(sa.text('SELECT current_schema()'))
        module.sa=types.SimpleNamespace(text=sa.text,inspect=lambda connection:sa.engine.reflection.Inspector(connection))
        return module,context

    def test_owner_constraint_removal_preserves_history_fk_and_separate_110_wallets(self):
        uid=self.conn.scalar(sa.text('SELECT id FROM "user" LIMIT 1'))
        self.conn.execute(sa.text('INSERT INTO retirement_organisation(name,owner_user_id) VALUES (:name,:uid)'),{'name':'Existing legacy home','uid':uid})
        self.conn.exec_driver_sql('ALTER TABLE retirement_organisation ADD UNIQUE(owner_user_id)')
        migration,context=self.owner_cardinality_migration()
        candidate=migration.reviewed_candidate(self.conn,migration.SCHEMA)
        self.assertEqual(candidate['constraint_name'],'retirement_organisation_owner_user_id_key')
        original=self.conn.execute(sa.text('SELECT * FROM retirement_organisation')).all()
        before=migration.preservation_snapshot(self.conn,migration.SCHEMA)
        migration.upgrade()
        self.assertEqual(migration.preservation_snapshot(self.conn,migration.SCHEMA)['rows'],before['rows'])
        self.assertFalse(migration.owner_uniques(self.conn,migration.SCHEMA))
        with self.conn.begin_nested() as tx:
            with self.assertRaises(sa.exc.IntegrityError):
                self.conn.exec_driver_sql("INSERT INTO retirement_organisation(name,owner_user_id) VALUES ('Invalid owner',-123)")
            tx.rollback()
        policy=json.loads(self.original_policy);policy['version']=4;policy['values']['initial_tokens']='110'
        raw=json.dumps(policy)
        self.sessions.execute(sa.text("UPDATE system_settings SET value=:v WHERE key='rcm_token_pricing_v1'"),{'v':raw});self.sessions.commit()
        for name in ['New Home One','New Home Two']:
            order=self.create_order(name);self.select_country(order);self.checkout(order)
            self.verify(self.transaction(order))
            self.assertEqual(self.client.get('/retire/payments/return?reference='+order['reference']).status_code,200)
        self.assertEqual(self.count('retirement_home_wallet'),2)
        self.assertEqual(sorted(self.conn.scalars(sa.text('SELECT balance FROM retirement_home_wallet'))),[45,45])
        self.assertEqual(self.count('retirement_home_credit'),2)
        self.assertEqual(self.count('retirement_membership'),0)
        self.assertEqual(self.conn.execute(sa.text("SELECT * FROM retirement_organisation WHERE name='Existing legacy home'")).all(),original)
        self.assertEqual(self.conn.scalar(sa.text("SELECT value FROM system_settings WHERE key='rcm_token_pricing_v1'")),raw)

    def test_owner_standalone_unique_index_is_identified_and_removed_only(self):
        self.conn.exec_driver_sql('CREATE UNIQUE INDEX "legacy_owner_index" ON retirement_organisation(owner_user_id)')
        self.conn.exec_driver_sql('CREATE INDEX "retained_owner_lookup" ON retirement_organisation(owner_user_id)')
        migration,context=self.owner_cardinality_migration()
        candidate=migration.reviewed_candidate(self.conn,migration.SCHEMA)
        self.assertIsNone(candidate['constraint_name']);self.assertEqual(candidate['index_name'],'legacy_owner_index')
        migration.upgrade()
        self.assertFalse(migration.owner_uniques(self.conn,migration.SCHEMA))
        self.assertIsNotNone(self.conn.scalar(sa.text("SELECT to_regclass('pg_temp.retained_owner_lookup')")))

    def test_owner_removal_rejects_unapproved_partial_or_referenced_keys(self):
        migration,context=self.owner_cardinality_migration()
        context.opts.clear()
        with self.assertRaisesRegex(RuntimeError,'authorisation'):migration.upgrade()
        context.opts['rcm_owner_cardinality_approved']=True
        self.conn.exec_driver_sql('CREATE UNIQUE INDEX partial_owner ON retirement_organisation(owner_user_id) WHERE owner_user_id>0')
        with self.assertRaisesRegex(RuntimeError,'Unsupported'):migration.upgrade()
        self.conn.exec_driver_sql('DROP INDEX partial_owner')
        self.conn.exec_driver_sql('ALTER TABLE retirement_organisation ADD CONSTRAINT referenced_owner UNIQUE(owner_user_id)')
        self.conn.exec_driver_sql('CREATE TEMP TABLE incoming_owner_reference(owner integer REFERENCES pg_temp.retirement_organisation(owner_user_id))')
        with self.assertRaisesRegex(RuntimeError,'foreign key depends'):migration.upgrade()
        self.assertEqual(len(migration.owner_uniques(self.conn,migration.SCHEMA)),1)

    def test_owner_then_commercial_ddl_rolls_back_as_one_transaction(self):
        self.conn.exec_driver_sql('ALTER TABLE retirement_organisation ADD CONSTRAINT legacy_owner UNIQUE(owner_user_id)')
        migration,context=self.owner_cardinality_migration()
        before=migration.preservation_snapshot(self.conn,migration.SCHEMA)
        with self.conn.begin_nested() as tx:
            migration.upgrade()
            self.conn.exec_driver_sql('DROP TABLE retirement_home_credit,retirement_home_wallet,retirement_registration_order')
            inspector=sa.engine.reflection.Inspector(self.conn)
            adapter=types.SimpleNamespace(**{method:(lambda *args,_method=method,**kw:getattr(inspector,_method)(*args,schema=self.conn.scalar(sa.text('SELECT current_schema()')))) for method in ['has_table','get_columns','get_unique_constraints','get_indexes']})
            context.opts['rcm_commercial_payment_approved']=True
            commercial_op=types.SimpleNamespace(get_context=lambda:context,get_bind=lambda:self.conn,
                execute=lambda sql:self.conn.exec_driver_sql(sql.replace('CREATE TABLE public.','CREATE TEMP TABLE pg_temp.').replace('public.','pg_temp.')))
            with patch.object(self.migration,'op',commercial_op),patch.object(self.migration.sa,'inspect',return_value=adapter):
                self.migration.upgrade()
            self.assertIsNotNone(self.conn.scalar(sa.text("SELECT to_regclass('pg_temp.retirement_home_wallet')")))
            # A failed final verification must undo BOTH revisions, not just 003.
            tx.rollback()
        self.assertEqual(migration.preservation_snapshot(self.conn,migration.SCHEMA),before)
        self.assertEqual(self.count('retirement_home_wallet'),0)

    def test_paystack_diagnostic_matches_app_case_rules_without_changing_settings(self):
        spec=importlib.util.spec_from_file_location('readonly_rcm_preflight',ROOT/'scripts/rcm_commercial_preflight.py')
        module=importlib.util.module_from_spec(spec);spec.loader.exec_module(module)
        schema=self.conn.scalar(sa.text('SELECT current_schema()'))
        import contextlib,io
        def report():
            output=io.StringIO()
            with contextlib.redirect_stdout(output):result=module.report_paystack_mode(self.conn,schema)
            return result,output.getvalue()
        self.assertEqual(report()[0],'missing')
        self.sessions.execute(sa.text("INSERT INTO system_settings(key,value) VALUES ('PAYSTACK_MODE_RETIRE','LIVE')"));self.sessions.commit()
        before=self.conn.execute(sa.text('SELECT key,value FROM system_settings ORDER BY key')).all()
        self.assertIsNone(self.conn.scalar(sa.text("SELECT value FROM system_settings WHERE key='paystack_mode_retire'")))
        self.assertEqual(report()[0],'live');self.assertIn('PAYSTACK_MODE_RETIRE',report()[1])
        self.assertEqual(self.conn.execute(sa.text('SELECT key,value FROM system_settings ORDER BY key')).all(),before)
        self.sessions.execute(sa.text("UPDATE system_settings SET value=' live ' WHERE key='PAYSTACK_MODE_RETIRE'"));self.sessions.commit()
        self.assertEqual(report()[0],'invalid')  # App lowercases but does not strip.
        self.sessions.execute(sa.text("UPDATE system_settings SET value='sandbox' WHERE key='PAYSTACK_MODE_RETIRE'"));self.sessions.commit()
        self.assertEqual(report()[0],'sandbox')
        self.sessions.execute(sa.text("INSERT INTO system_settings(key,value) VALUES ('paystack_mode_retire','live')"));self.sessions.commit()
        self.assertEqual(report()[0],'ambiguous')
        self.assertIn('duplicate',report()[1])

    def test_superseded_ppp_policy_is_rejected_without_writes(self):
        from app.payments.quarterly_prices import calculate
        from app.payments.country_prices import PricingError
        before=self.conn.execute(sa.text('SELECT * FROM subject_country_price ORDER BY id')).all()
        policy=dict(source='obsolete',as_of='2026-11-30',products=[dict(subject_id=46,product='programme',base_zar_cents=11000)],countries={})
        with self.assertRaises(PricingError):calculate(policy,[])
        self.assertEqual(self.conn.execute(sa.text('SELECT * FROM subject_country_price ORDER BY id')).all(),before)

    def test_shared_country_page_keeps_monetary_prices_dynamic(self):
        source=(ROOT/'templates/payments/pricing.html').read_text(encoding='utf-8')
        self.assertNotIn('110',source)
        self.sessions.execute(sa.text("UPDATE subject_country_price SET local_amount_cents=12345,zar_amount_cents=12345 WHERE country_code='ZA'"));self.sessions.commit()
        self.client=self.app.test_client()
        page=self.client.get('/checkout/review?subject_id=46&subject=retire')
        response=self.client.post('/pricing/lock',data=dict(subject_id=46,country='ZA',csrf_token=self.token(page)))
        self.assertEqual(response.status_code,302)
        self.assertIn('123.45',self.client.get(response.location).text)
        self.assertEqual(self.conn.scalar(sa.text("SELECT value FROM system_settings WHERE key='rcm_token_pricing_v1'")),self.original_policy)

    def test_local_base_110_fx_floor_precision_and_no_ppp(self):
        from app.payments.country_prices import local_base_quote,PricingError
        from app.payments.quarterly_prices import calculate
        for fx,local,zar,floor in [('1',11000,11000,False),('21.81',11000,239910,False),('0.1864',11000,2050,False),('0.19',11000,2090,False),('0.108',18519,2000,True)]:
            q=local_base_quote('110',fx)
            self.assertEqual((q['local_cents'],q['zar_cents'],q['minimum_applied']),(local,zar,floor))
            self.assertEqual(Decimal(q['tokens']),Decimal(local)/100)
        self.assertEqual(local_base_quote('1','0.19')['local_cents'],10526)
        self.assertEqual(local_base_quote('1','0.19')['zar_cents'],2000)
        for fx in ('0','-1','NaN','Infinity',None):
            with self.assertRaises(PricingError):local_base_quote('110',fx)
        policy=dict(source='Approved fixture',as_of='2026-11-30',products=[dict(subject_id=46,product='programme',base_local_cents=11000)],countries=dict(JP=dict(currency='JPY',fx_to_zar='0.108',source='Fixture',as_of='2026-11-27')))
        self.assertEqual(calculate(policy,[])['entries'][0]['zar_cents'],2000)
        policy['countries']['JP']['ppp_multiplier']='1'
        with self.assertRaises(PricingError):calculate(policy,[])

    def test_rcm_registration_admin_save_without_product_migration(self):
        # Execute the real Admin controller and writer, with only its ORM lists
        # replaced by isolated catalogue fixtures. No factory/startup SQL.
        self.conn.exec_driver_sql('ALTER TABLE subject_country_price ADD CONSTRAINT subject_country_price_subject_id_country_code_key UNIQUE(subject_id,country_code)')
        self.conn.exec_driver_sql('ALTER TABLE auth_subject ADD COLUMN is_active integer DEFAULT 1')
        self.conn.exec_driver_sql('ALTER TABLE ref_country_currency ADD COLUMN IF NOT EXISTS fx_to_zar numeric DEFAULT 1')
        self.conn.exec_driver_sql("UPDATE ref_country_currency SET fx_to_zar=21.81 WHERE alpha2='GB'")
        self.conn.exec_driver_sql("SELECT setval(pg_get_serial_sequence('pg_temp.subject_country_price','id'),2)")
        class Query:
            def filter_by(self,**kw):return self
            def order_by(self,*args):return self
            def all(self):return [types.SimpleNamespace(alpha2='GB'),types.SimpleNamespace(alpha2='ZA')]
        import app.models.auth as auth
        payment=types.ModuleType('app.models.payment')
        payment.SubjectCountryPrice=object
        payment.RefCountryCurrency=types.SimpleNamespace(query=Query())
        tree=ast.parse((ROOT/'app/admin/security/routes.py').read_text(encoding='utf-8'))
        node=next(n for n in tree.body if isinstance(n,ast.FunctionDef) and n.name=='manage_pricing');node.decorator_list=[]
        ns=dict(db=self.db,request=request,session=session,redirect=redirect,url_for=url_for,flash=flash,current_app=current_app,render_template=render_template,text=sa.text)
        exec(compile(ast.Module(body=[node],type_ignores=[]),'actual-admin-pricing','exec'),ns)
        with self.client.session_transaction() as state:state['is_admin']=True
        csrf=self.token(self.client.get('/retire/register'))
        before=self.conn.execute(sa.text('SELECT id,local_amount_cents,zar_amount_cents FROM subject_country_price ORDER BY id')).all()
        with patch.object(auth,'AuthSubject',object,create=True), patch.dict(sys.modules,{'app.models.payment':payment}), self.app.test_request_context('/admin/security/pricing',method='POST',data=dict(subject_id='46',product='registration',action='bulk_set',bulk_amount='110',csrf_token=csrf)):
            from flask_login import login_user
            session['is_admin']=True
            login_user(self.sessions.query(self.User).first())
            response=ns['manage_pricing']()
            self.assertTrue(any('2 updated, 0 unchanged, 1 excluded' in message for category,message in session.get('_flashes',[])))
        self.assertEqual(response.status_code,302)
        self.assertEqual([row.id for row in self.conn.execute(sa.text('SELECT id FROM subject_country_price ORDER BY id'))],[row.id for row in before])
        self.assertEqual(self.conn.execute(sa.text('SELECT local_amount_cents,zar_amount_cents FROM subject_country_price WHERE country_code=\'GB\' AND is_active')).one(),(11000,239910))
        key='global_price_base:46:programme'
        self.assertEqual(json.loads(self.conn.scalar(sa.text('SELECT value FROM system_settings WHERE key=:key'),{'key':key}))['base_local_cents'],11000)
        snapshot=self.conn.execute(sa.text('SELECT * FROM subject_country_price ORDER BY id')).all()
        base_before=self.conn.scalar(sa.text('SELECT value FROM system_settings WHERE key=:key'),{'key':key})
        for bad_fx in (False,True):
            if bad_fx:
                self.sessions.execute(sa.text("UPDATE ref_country_currency SET fx_to_zar=0 WHERE alpha2='ZA'"));self.sessions.commit()
            with patch.object(auth,'AuthSubject',object,create=True), patch.dict(sys.modules,{'app.models.payment':payment}), self.app.test_request_context('/admin/security/pricing',method='POST',data=dict(subject_id='46',product='registration',action='bulk_set',bulk_amount='111' if bad_fx else '110')):
                session['is_admin']=True;login_user(self.sessions.query(self.User).first())
                self.assertEqual(ns['manage_pricing']().status_code,302)
                if bad_fx:self.assertTrue(any('1 updated, 0 unchanged, 2 excluded' in message for category,message in session.get('_flashes',[])))
            if not bad_fx:
                self.assertEqual(self.conn.execute(sa.text('SELECT * FROM subject_country_price ORDER BY id')).all(),snapshot)
            else:
                self.assertEqual(self.conn.scalar(sa.text("SELECT local_amount_cents FROM subject_country_price WHERE country_code='GB'")),11100)
                self.assertEqual(self.conn.scalar(sa.text("SELECT local_amount_cents FROM subject_country_price WHERE country_code='ZA'")),11000)
            if not bad_fx:self.assertEqual(self.conn.scalar(sa.text('SELECT value FROM system_settings WHERE key=:key'),{'key':key}),base_before)
            else:
                self.assertEqual(json.loads(self.conn.scalar(sa.text('SELECT value FROM system_settings WHERE key=:key'),{'key':key}))['base_local_cents'],11100)
        self.assertEqual(self.count('retirement_home_credit'),0)

    def test_existing_initialized_110_token_order_keeps_original_terms(self):
        order=self.create_order('Legacy initialized order');self.select_country(order)
        # Represents an already issued checkout under historical token policy.
        self.sessions.execute(sa.text("UPDATE retirement_registration_order SET tokens=110,status='initialized' WHERE id=:id"),{'id':order['id']});self.sessions.commit()
        with self.app.test_request_context('/'):
            signature=self.security.signed_order(order['reference'],order['email'],'retire',11500,'ZAR',110)
        transaction=dict(reference=order['reference'],status='success',amount=11500,currency='ZAR',domain='test',metadata=dict(subject='retire',email=order['email'],tokens_purchased=110,order_token=signature,rcm_order_id=order['id']))
        self.verify(transaction)
        self.assertEqual(self.client.get('/retire/payments/return?reference='+order['reference']).status_code,200)
        self.assertEqual(self.conn.scalar(sa.text('SELECT balance FROM retirement_home_wallet')),110)
        self.assertEqual(self.conn.scalar(sa.text("SELECT local_amount_cents FROM subject_country_price WHERE country_code='GB'")),4500)
        self.client.get('/retire/payments/return?reference='+order['reference'])
        self.assertEqual(self.count('retirement_home_credit'),1)

    def test_fractional_entitlement_migration_preservation_rollback_and_credit(self):
        from alembic.migration import MigrationContext
        from alembic.operations import Operations
        spec=importlib.util.spec_from_file_location('precision005',ROOT/'migrations/versions/rcm_token_precision_005.py')
        migration=importlib.util.module_from_spec(spec);spec.loader.exec_module(migration)
        migration.SCHEMA=self.conn.scalar(sa.text('SELECT current_schema()'))
        migration.op=Operations(MigrationContext.configure(self.conn))
        with self.assertRaisesRegex(RuntimeError,'authorisation'):migration.upgrade()
        migration.op=Operations(MigrationContext.configure(self.conn,opts={'rcm_token_precision_approved':True}))
        # First preserve an existing paid integer credit and its signed terms.
        old=self.create_order('Historical Home');self.select_country(old);self.checkout(old)
        self.verify(self.transaction(old));self.client.get('/retire/payments/return?reference='+old['reference'])
        before=self.conn.execute(sa.text('SELECT * FROM retirement_home_credit')).all()
        with self.conn.begin_nested() as savepoint:
            migration.upgrade()
            self.assertEqual(self.conn.execute(sa.text('SELECT * FROM retirement_home_credit')).all(),before)
            savepoint.rollback()
        self.assertEqual(self.conn.scalar(sa.text("SELECT format_type(atttypid,atttypmod) FROM pg_attribute WHERE attrelid='pg_temp.retirement_home_credit'::regclass AND attname='tokens'")),'integer')
        self.sessions.execute(sa.text("UPDATE subject_country_price SET local_amount_cents=18519,zar_amount_cents=2000,price_version=4 WHERE country_code='GB'"));self.sessions.commit()
        new=self.create_order('Fractional Home')
        self.assertEqual(self.select_country(new).status_code,503)
        migration.upgrade()
        self.assertEqual(self.conn.execute(sa.text('SELECT * FROM retirement_home_credit')).all(),before)
        self.assertEqual(self.select_country(new).status_code,302)
        self.assertEqual(self.checkout(new).status_code,302)
        self.assertEqual(self.order_payloads[-1]['metadata']['tokens_purchased'],'185.19')
        transaction=self.transaction(new);self.verify(transaction)
        self.assertEqual(self.client.get('/retire/payments/return?reference='+new['reference']).status_code,200)
        self.assertEqual(self.conn.scalar(sa.text('SELECT tokens FROM retirement_home_credit WHERE reference=:ref'),{'ref':new['reference']}),Decimal('185.19'))
        self.client.get('/retire/payments/return?reference='+new['reference'])
        self.assertEqual(self.count('retirement_home_credit'),2)
        self.assertEqual(self.count('retirement_membership'),0)

    def test_shared_admin_styles_are_scoped_visible_and_size_preserving(self):
        from playwright.sync_api import sync_playwright
        css=(ROOT/'app/static/css/ait_admin.css').read_text(encoding='utf-8')
        with sync_playwright() as browser:
            instance=browser.chromium.launch(headless=True)
            try:
                page=instance.new_page(viewport=dict(width=390,height=800))
                page.set_content('<style>body{font-size:14px} .text-white{color:white} .bg-teal-700{background:#0f766e}</style><style>'+css+'</style><main id="app-main" data-ait-admin="true"><div class="grid"><a href="#">Security</a><a href="#">Global Pricing</a><a href="#">Programme Administration</a></div><label>Base price<input type="number" value="110"></label><select><option>Programme</option></select><p class="text-slate-500">Helper</p><button class="text-white bg-teal-700">Save</button></main>')
                result=page.evaluate("""() => {
                    const style=s=>getComputedStyle(document.querySelector(s));
                    return {border:style('input').borderTopWidth,colour:style('.text-slate-500').color,
                        size:style('label').fontSize,button:style('button').color,
                        tiles:[...document.querySelectorAll('.grid>a')].map(x=>getComputedStyle(x).backgroundColor)};
                }""")
                self.assertEqual(result['border'],'1px');self.assertEqual(result['colour'],'rgb(71, 85, 105)')
                self.assertEqual(result['size'],'14px');self.assertEqual(result['button'],'rgb(255, 255, 255)')
                self.assertEqual(len(set(result['tiles'])),3)
                page.locator('input').focus()
                self.assertEqual(page.locator('input').evaluate('(x)=>getComputedStyle(x).outlineWidth'),'2px')
                for width in (390,1280):
                    page.set_viewport_size(dict(width=width,height=800))
                    self.assertLessEqual(page.evaluate('document.documentElement.scrollWidth'),width)
                page.locator('main').evaluate('(x)=>x.dataset.aitAdmin="false"')
                self.assertNotEqual(page.locator('.grid>a').first.evaluate('(x)=>getComputedStyle(x).backgroundColor'),result['tiles'][0])
            finally:instance.close()

    def test_render_checkout_requires_existing_live_paystack_mode(self):
        order=self.create_order();self.select_country(order)
        with patch.dict(os.environ,{'RENDER':'true'}):
            self.assertEqual(self.checkout(order).status_code,503)
            self.assertEqual(len(self.order_payloads),0)
            self.sessions.execute(sa.text("INSERT INTO system_settings(key,value) VALUES ('paystack_mode_retire','live')"));self.sessions.commit()
            self.assertEqual(self.checkout(order).status_code,302)
        self.assertEqual(len(self.order_payloads),1)
        self.assertEqual(self.count('retirement_home_credit'),0)

    def test_isolation_csrf_missing_prices_and_changed_price(self):
        order=self.create_order();self.assertEqual(self.select_country(order,'XX').status_code,409)
        self.select_country(order)
        self.sessions.execute(sa.text('UPDATE subject_country_price SET zar_amount_cents=12000 WHERE id=1'));self.sessions.commit()
        self.assertEqual(self.checkout(order).status_code,409);self.assertEqual(len(self.order_payloads),0)
        self.assertEqual(self.client.post('/retire/payments/'+order['id']+'/checkout').status_code,400)
        self.client=self.app.test_client();self.signup('/retire/register','other@example.org')
        self.assertEqual(self.client.get('/retire/payments/'+order['id']+'/review').status_code,404)
        self.assertEqual(self.count('retirement_organisation'),0)

    def test_unsigned_tampered_orders_and_invalid_webhook_are_rejected(self):
        order=self.create_order();self.select_country(order);self.checkout(order)
        original=self.transaction(order)
        for changes in ({'order_token':None},{'rcm_order_id':str(uuid4())},{'tokens_purchased':999},{'email':'other@example.org'}):
            transaction=deepcopy(original);transaction['metadata'].update(changes);self.verify(transaction)
            self.client.get('/retire/payments/return?reference='+order['reference'])
            self.assertEqual(self.count('retirement_home_credit'),0)
        body=json.dumps(dict(event='charge.success',data=original)).encode()
        self.assertEqual(self.client.post('/webhook',data=body,content_type='application/json',headers={'x-paystack-signature':'invalid'}).status_code,401)
        self.assertEqual(self.count('retirement_organisation'),0)

    def test_verified_payment_mismatches_and_write_failure_roll_back(self):
        order=self.create_order();self.select_country(order);self.checkout(order)
        original=self.transaction(order)
        for field,value in [('amount',999),('currency','USD'),('status','failed')]:
            transaction=deepcopy(original);transaction[field]=value;self.verify(transaction)
            self.client.get('/retire/payments/return?reference='+order['reference'])
            self.assertEqual(self.count('retirement_organisation'),0)
        self.verify(original)
        # Force a late receipt failure, after home/wallet/credit inserts.
        self.sessions.execute(sa.text('INSERT INTO "Paystack_payment"(checkout_id) VALUES (:id)'),{'id':'paystack:'+order['reference']});self.sessions.commit()
        self.client.get('/retire/payments/return?reference='+order['reference'])
        for table in ('retirement_organisation','retirement_membership','retirement_home_wallet','retirement_home_credit'):
            self.assertEqual(self.count(table),0)
        self.assertNotIn('Join a Registered Home',self.client.get('/retire/onboarding').text)


def load_tests(loader,tests,pattern):
    return unittest.TestSuite(HomePaymentTests(name) for name in HomePaymentTests.__dict__ if name.startswith('test_'))

if __name__=='__main__':unittest.main()
