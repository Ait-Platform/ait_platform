"""RCM paid-owner navigation and free joining on isolated TEMP PostgreSQL only."""
import importlib,importlib.util,sys,types,unittest
from pathlib import Path
from unittest.mock import Mock,patch
import sqlalchemy as sa
from sqlalchemy.orm import relationship
from flask import Blueprint,redirect,url_for,render_template,session,flash
from flask_sqlalchemy.query import Query
from alembic.operations import Operations
from alembic.migration import MigrationContext
from lxml import html
from check_home_payments import HomePaymentTests,ROOT


class BridgeMembershipTests(HomePaymentTests):
    token=HomePaymentTests.token
    signup=HomePaymentTests.signup
    signin=HomePaymentTests.signin
    create_order=HomePaymentTests.create_order
    select_country=HomePaymentTests.select_country
    checkout=HomePaymentTests.checkout
    transaction=HomePaymentTests.transaction
    verify=HomePaymentTests.verify
    count=HomePaymentTests.count
    initialize=HomePaymentTests.initialize

    def setUp(self):
        HomePaymentTests.setUp(self)
        base=self.User.__bases__[0]
        self.db.Model=base;self.db.relationship=relationship
        for name in ('Column','Integer','String','Text','DateTime','Boolean','ForeignKey','UniqueConstraint','CheckConstraint','Index','text'):
            setattr(self.db,name,getattr(sa,name))
        modules=('app.models.retire','app.program_retire.routes','app.program_retire.waiting','app.program_retire.authority','app.program_retire.home_access','app.program_retire.join_requests')
        for name in modules:sys.modules.pop(name,None)
        for name in modules:self.addCleanup(lambda n=name:sys.modules.pop(n,None))
        models=importlib.import_module('app.models.retire');self.models=models
        models.RetirementOrganisation.query=self.sessions.query_property(query_cls=Query)
        self.conn.exec_driver_sql('DROP TABLE retirement_membership');self.conn.exec_driver_sql('DROP TABLE retirement_role')
        for name in ('RetirementRole','RetirementMembership','RetirementWaitingUser','RetirementAssociationReview','RetirementRelationship','RetirementStaffRoleAssignment','RetirementAuthorityEvent'):
            model=getattr(models,name);model.__table__.create(self.conn);model.query=self.sessions.query_property(query_cls=Query)
        self.conn.execute(sa.text("INSERT INTO retirement_role(code,name) VALUES('organisation_owner','Organisation Admin / Owner'),('care_staff','Care Staff')"));self.sessions.commit()
        spec=importlib.util.spec_from_file_location('join_migration',ROOT/'migrations/versions/rcm_join_requests_005.py')
        migration=importlib.util.module_from_spec(spec);spec.loader.exec_module(migration)
        with patch.object(migration,'op',Operations(MigrationContext.configure(self.conn))),patch.object(sa,'inspect',side_effect=lambda connection:sa.engine.reflection.Inspector(connection)):
            migration.upgrade()
        self.sessions.commit()
        package=sys.modules['app.program_retire'];package.retire_bp=Blueprint('unused_real_retire',__name__,url_prefix='/retire')
        routes=importlib.import_module('app.program_retire.routes');self.routes=routes
        waiting=importlib.import_module('app.program_retire.waiting');self.waiting=waiting
        authority=importlib.import_module('app.program_retire.authority');self.authority=authority
        self.app._got_first_request=False
        self.app.after_request(lambda response:routes.protect_rcm_response(response) if __import__('flask').request.blueprint=='retire_bp' else response)
        mapping=[('entry','/retire/entry',routes.entry,['GET']),('register','/retire/register',routes.register,['GET','POST']),
            ('other','/retire/other',routes.other,['GET','POST']),('join','/retire/join',routes.join,['GET','POST']),
            ('dashboard','/retire/organisations/<int:organisation_id>/dashboard',routes.dashboard,['GET']),
            ('status','/retire/organisations/<int:organisation_id>/status',routes.status,['GET']),
            ('waiting_room','/retire/waiting-room',waiting.waiting_room,['GET','POST']),
            ('discovery','/retire/organisations/<int:organisation_id>/discovery',waiting.discovery,['GET']),
            ('association_review','/retire/organisations/<int:organisation_id>/discovery/<int:waiting_id>',waiting.association_review,['GET','POST']),
            ('relationships','/retire/organisations/<int:organisation_id>/relationships',authority.relationships,['GET']),
            ('manage_relationships','/retire/organisations/<int:organisation_id>/members/<int:membership_id>/relationships',authority.manage_relationships,['GET','POST'])]
        for name,path,view,methods in mapping:
            endpoint='retire_bp.'+name
            if endpoint in self.app.view_functions:self.app.view_functions[endpoint]=view
            self.app.add_url_rule(path,endpoint,view,methods=methods)
        import ast
        source=ast.parse((ROOT/'app/bridge/routes.py').read_text(encoding='utf-8'))
        node=next(n for n in source.body if isinstance(n,ast.FunctionDef) and n.name=='bridge_dashboard');node.decorator_list=[]
        subject=types.SimpleNamespace(id=46,slug='retire',name='Retirement Centre Management',program_type='paid',commercial_mode='paid',is_active=True,is_hidden_on_bridge=False)
        crm=types.ModuleType('app.models.practice_crm');crm.CrmPracticeUser=types.SimpleNamespace(query=types.SimpleNamespace(filter_by=lambda **kw:types.SimpleNamespace(first=lambda:None)))
        stub=patch.dict(sys.modules,{'app.models.practice_crm':crm});stub.start();self.addCleanup(stub.stop)
        namespace=dict(current_user=__import__('flask_login').current_user,check_admin=lambda email:False,get_all_subjects=lambda:[subject],get_user_enrollment=lambda uid:[],
            session=session,url_for=url_for,render_template=render_template,flash=flash,ensure_free_enrollment=Mock(side_effect=AssertionError('RCM must not create personal enrolment')))
        exec(compile(ast.Module(body=[node],type_ignores=[]),'actual-bridge','exec'),namespace)
        self.bridge_namespace=namespace
        self.app.add_url_rule('/bridge','bridge_bp.bridge',__import__('flask_login').login_required(namespace['bridge_dashboard']))
        self.app.view_functions['auth_bp.bridge_dashboard']=lambda:redirect(url_for('bridge_bp.bridge'))
        self.app.add_url_rule('/franchise-placeholder','franchisee_bp.registration_start',lambda:'Unchanged shared tile')
        self.app.jinja_env.globals['current_user']=__import__('flask_login').current_user

    def activated(self,name='Activated Reference Home'):
        self.sessions.execute(sa.text("UPDATE subject_country_price SET local_amount_cents=10000,zar_amount_cents=10000 WHERE country_code='ZA'"));self.sessions.commit()
        order=self.create_order(name);self.select_country(order,'ZA');self.checkout(order);self.verify(self.transaction(order))
        response=self.client.get('/retire/payments/return?reference='+order['reference'])
        self.assertEqual(response.status_code,200,response.text)
        return dict(self.conn.execute(sa.text('SELECT * FROM retirement_registration_order WHERE id=:id'),{'id':order['id']}).mappings().one())
    def snapshot(self):
        return {table:self.conn.execute(sa.text('SELECT * FROM '+table+' ORDER BY 1')).all() for table in ('retirement_registration_order','retirement_home_credit','retirement_home_wallet','"Paystack_payment"','subject_country_price','system_settings')}
    def new_joiner(self,email,kind,home_id):
        self.client=self.app.test_client()
        form=self.client.get('/register?subject=retire')
        self.assertIn('no-store',form.headers.get('Cache-Control',''))
        response=self.client.post('/register',data=dict(subject='retire',full_name='Free member',email=email,password='synthetic-password',csrf_token=self.token(form)))
        self.assertEqual(response.location,'/retire/other',response.text)
        page=self.client.get(response.location);self.assertIn('Joining is free',page.text)
        response=self.client.post('/retire/other',data=dict(home_id=home_id,relationship_kind=kind,csrf_token=self.token(page)))
        self.assertEqual(response.location,'/retire/waiting-room')
        page=self.client.get(response.location)
        response=self.client.post('/retire/waiting-room',data=dict(preferred_name='Free '+kind,home_name_clue='Optional clue',discovery_consent='y',csrf_token=self.token(page)))
        self.assertEqual(response.location,'/retire/waiting-room',response.text)
        return self.models.RetirementWaitingUser.query.filter_by(user_id=self.User.query.filter_by(email=email).one().id).one()

    def test_paid_confirmation_bridge_single_home_wallet_and_refresh_are_read_only(self):
        order=self.activated();before=self.snapshot()
        for _ in range(3):
            page=self.client.get('/retire/payments/return?reference='+order['reference'])
            self.assertIn('Continue to AIT Bridge',page.text)
        bridge=self.client.get('/bridge');self.assertEqual(bridge.status_code,200,bridge.text)
        self.assertIn('/retire/entry',bridge.text);self.assertNotIn('checkout/review',bridge.text)
        entry=self.client.get('/retire/entry');self.assertTrue(entry.location.endswith('/dashboard'))
        page=self.client.get(entry.location);self.assertEqual(page.status_code,200,page.text)
        self.assertIn('Home wallet balance: 100',page.text);self.assertIn('Commercial Account / Tokens',page.text)
        self.assertNotIn('current Staff relationship',page.text)
        self.assertEqual(self.count('retirement_membership'),0);self.assertEqual(self.count('retirement_relationship'),0)
        self.assertEqual(self.snapshot(),before);self.assertEqual(self.count('retirement_home_credit'),1)

    def test_multiple_homes_select_and_other_user_isolation(self):
        first=self.activated('Zulu Home');second=self.activated('Alpha Home')
        before=self.snapshot();page=self.client.get('/retire/entry')
        self.assertEqual(page.status_code,200,page.text);self.assertLess(page.text.index('Alpha Home'),page.text.index('Zulu Home'))
        self.client=self.app.test_client();self.signup('/retire/other','outsider@example.org')
        for order in (first,second):
            self.assertEqual(self.client.get('/retire/organisations/'+str(order['organisation_id'])+'/dashboard').status_code,403)
            self.assertEqual(self.client.get('/retire/commercial/'+str(order['organisation_id'])).status_code,404)
        self.assertEqual(self.snapshot(),before)

    def test_staff_resident_guardian_join_free_without_payment_or_authority(self):
        order=self.activated();before=self.snapshot();calls=len(self.order_payloads)
        for kind in ('staff','resident','family_representative'):
            person=self.new_joiner(kind+'@example.org',kind,order['organisation_id'])
            self.assertEqual(self.count('retirement_membership'),0)
            self.assertEqual(self.client.get('/retire/entry').location,'/retire/waiting-room')
            self.assertEqual(self.client.get('/retire/organisations/'+str(order['organisation_id'])+'/dashboard').status_code,403)
        self.assertEqual(self.count('retirement_join_request'),3)
        self.assertEqual(len(self.order_payloads),calls);self.assertEqual(self.snapshot(),before)

    def test_administrator_approval_is_association_only_and_home_private(self):
        first=self.activated('First Home');second=self.activated('Second Home');owner=self.client
        person=self.new_joiner('guardian@example.org','family_representative',first['organisation_id']);guardian=self.client
        self.client=owner
        wrong='/retire/organisations/'+str(second['organisation_id'])+'/discovery/'+str(person.id)
        self.assertEqual(owner.get(wrong).status_code,404)
        page=owner.get('/retire/organisations/'+str(second['organisation_id'])+'/discovery');self.assertNotIn('Free family_representative',page.text)
        path='/retire/organisations/'+str(first['organisation_id'])+'/discovery/'+str(person.id)
        page=owner.get(path);self.assertEqual(page.status_code,200,page.text)
        response=owner.post(path,data=dict(version=0,decision='approve',recognise='y',csrf_token=self.token(page)))
        self.assertEqual(response.status_code,302,response.text)
        member=self.models.RetirementMembership.query.filter_by(user_id=person.user_id).one()
        self.assertIsNotNone(member.association_approved_at);self.assertIsNone(member.status);self.assertIsNone(member.approved_role_id)
        self.assertEqual(self.count('retirement_relationship'),0);self.assertEqual(self.count('retirement_staff_role_assignment'),0)
        self.assertEqual(guardian.get('/retire/organisations/'+str(first['organisation_id'])+'/dashboard').status_code,302)
        self.assertTrue(guardian.get('/retire/entry').location.endswith('/status'))
        manage='/retire/organisations/'+str(first['organisation_id'])+'/members/'+str(member.id)+'/relationships'
        page=owner.get(manage);self.assertEqual(page.status_code,200,page.text)
        self.assertIn('Guardian / Family Representative',page.text)
        response=owner.post(manage,data=dict(version=0,action='grant_relationship',kind='family_representative',role_id=0,reason='Explicit guardian relationship approval',csrf_token=self.token(page)))
        self.assertEqual(response.status_code,302,response.text)
        self.assertEqual(self.count('retirement_relationship'),1);self.assertEqual(self.count('retirement_staff_role_assignment'),0)
        self.assertEqual(guardian.get('/retire/organisations/'+str(first['organisation_id'])+'/dashboard').status_code,302)


    def test_commercial_dashboard_works_without_operational_foundation(self):
        order=self.activated();before=self.snapshot()
        self.conn.exec_driver_sql('ALTER TABLE retirement_membership DROP COLUMN association_approved_at CASCADE');self.sessions.commit()
        page=self.client.get('/retire/entry');page=self.client.get(page.location)
        self.assertEqual(page.status_code,200,page.text);self.assertIn('Home wallet balance: 100',page.text)
        self.assertNotIn('href="/retire/organisations/'+str(order['organisation_id'])+'/discovery"',page.text)
        self.assertEqual(self.client.get('/retire/waiting-room').status_code,503)
        self.assertEqual(self.snapshot(),before)

    def test_explicit_disabled_owner_is_not_reauthorised_by_payment(self):
        order=self.activated()
        self.sessions.add(self.models.RetirementMembership(organisation_id=order['organisation_id'],user_id=self.User.query.filter_by(email='owner@example.org').one().id,status='disabled'))
        self.sessions.commit()
        page=self.client.get('/retire/organisations/'+str(order['organisation_id'])+'/dashboard')
        self.assertEqual(page.status_code,302);self.assertTrue(page.location.endswith('/status'))

    def test_request_schema_missing_never_redirects_to_payment_or_saves_partial_identity(self):
        order=self.activated();self.conn.exec_driver_sql('DROP TABLE retirement_join_request');self.sessions.commit()
        self.client=self.app.test_client();self.signup('/retire/other','no-schema@example.org')
        page=self.client.get('/retire/other');self.client.post('/retire/other',data=dict(home_id=order['organisation_id'],relationship_kind='resident',csrf_token=self.token(page)))
        page=self.client.get('/retire/waiting-room');self.assertIn('No payment is required',page.text)
        response=self.client.post('/retire/waiting-room',data=dict(preferred_name='No schema person',discovery_consent='y',csrf_token=self.token(page)))
        self.assertEqual(response.status_code,503);self.assertEqual(self.count('retirement_waiting_user'),0)


    def test_browser_confirmation_spacing_bridge_dashboard_and_commercial_navigation(self):
        order=self.activated();before=self.snapshot()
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
                    page=browser.new_page(viewport=dict(width=375,height=900))
                    page.route('**/*',lambda route:route.continue_() if route.request.url.startswith(origin+'/') else route.abort())
                    page.goto(origin+'/login?next=/retire/entry')
                    page.locator('[name=email]').fill('owner@example.org');page.locator('[name=password]').fill('synthetic-password')
                    page.get_by_role('button',name='Sign in',exact=True).click()
                    page.wait_for_url('**/dashboard')
                    page.goto(origin+'/retire/payments/return?reference='+order['reference'])
                    status=page.locator('[role=status]').bounding_box()
                    link=page.get_by_role('link',name='Continue to AIT Bridge',exact=True)
                    button=link.bounding_box();self.assertGreaterEqual(button['y'],status['y']+status['height'])
                    link.click();page.wait_for_url(origin+'/bridge')
                    page.get_by_role('link',name='Open Program',exact=True).click();page.wait_for_url('**/dashboard')
                    page.get_by_role('link',name='Commercial Account / Tokens',exact=True).click()
                    self.assertIn('Home wallet balance: 100',page.locator('body').inner_text())
                    page.get_by_role('link',name='Open Retirement Home',exact=True).click();page.wait_for_url('**/dashboard')
                finally:browser.close()
        finally:server.shutdown();thread.join(timeout=5);server.server_close()
        self.assertEqual(self.snapshot(),before)

    def test_browser_free_guardian_registration_selection_and_waiting_without_paystack(self):
        self.activated();calls=len(self.order_payloads);before=self.snapshot()
        home=self.conn.scalar(sa.text('SELECT id FROM retirement_organisation'))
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
                    page=browser.new_page();visited=[]
                    page.on('request',lambda request:visited.append(request.url))
                    page.route('**/*',lambda route:route.continue_() if route.request.url.startswith(origin+'/') else route.abort())
                    page.goto(origin+'/retire/about')
                    page.get_by_role('link',name='Get Started',exact=True).click()
                    page.get_by_role('link',name='Join a Registered Home',exact=True).click()
                    page.wait_for_url('**/register?**')
                    page.locator('[name=full_name]').fill('Guardian Example')
                    page.locator('[name=email]').fill('browser-guardian@example.org');page.locator('[name=password]').fill('synthetic-password')
                    page.get_by_role('button',name='Register',exact=True).click();page.wait_for_url(origin+'/retire/other')
                    page.locator('[name=home_id]').select_option(str(home));page.locator('[name=relationship_kind]').select_option('family_representative')
                    page.get_by_role('button',name='Continue to Waiting Room',exact=True).click();page.wait_for_url(origin+'/retire/waiting-room')
                    self.assertIn('Guardian / Family Representative',page.locator('body').inner_text())
                    page.locator('[name=preferred_name]').fill('Guardian Example');page.locator('[name=discovery_consent]').check()
                    page.get_by_role('button',name='Save discovery preferences',exact=True).click();page.wait_for_load_state('load')
                    self.assertIn('Your association requests',page.locator('body').inner_text())
                    self.assertFalse(any('paystack' in url or '/checkout/' in url for url in visited))
                finally:browser.close()
        finally:server.shutdown();thread.join(timeout=5);server.server_close()
        self.assertEqual(len(self.order_payloads),calls);self.assertEqual(self.snapshot(),before)
        self.assertEqual(self.count('retirement_join_request'),1);self.assertEqual(self.count('retirement_membership'),0)

    def test_existing_account_free_join_and_generic_programme_entries_never_create_enrolments(self):
        self.activated();before=self.snapshot();self.client=self.app.test_client()
        response=self.signin('/retire/other','owner@example.org')
        self.assertEqual(response.location,'/retire/other')
        import ast
        ns=dict(request=__import__('flask').request,session=session,current_user=__import__('flask_login').current_user,
            redirect=redirect,url_for=url_for,AuthSubject=types.SimpleNamespace(query=types.SimpleNamespace(filter_by=lambda **kw:types.SimpleNamespace(first=lambda:types.SimpleNamespace(id=46,slug='retire')))))
        tree=ast.parse((ROOT/'app/auth/routes.py').read_text(encoding='utf-8-sig'))
        for name in ('dashboard_info','learner_subject_dashboard','start_registration'):
            node=next(n for n in tree.body if isinstance(n,ast.FunctionDef) and n.name==name);node.decorator_list=[]
            exec(compile(ast.Module(body=[node],type_ignores=[]),'actual-generic-rcm-entry','exec'),ns)
        with self.app.test_request_context('/start_registration?subject=retire'):
            from flask_login import login_user
            login_user(self.User.query.filter_by(email='owner@example.org').one())
            self.assertEqual(ns['dashboard_info']('retire').location,'/retire/entry')
            self.assertEqual(ns['learner_subject_dashboard']('retire').location,'/retire/entry')
            self.assertEqual(ns['start_registration']().location,'/retire/other')
        self.assertEqual(self.snapshot(),before)

    def test_platform_admin_bridge_keeps_governance_and_rcm_context_separate(self):
        self.activated();before=self.snapshot()
        self.app._got_first_request=False
        for endpoint,path in [('admin_bp.subject_dashboard','/admin/subject/<subject>'),('admin_bp.global_settings','/admin/settings'),('admin_bp.programs_index','/admin/programs'),('admin_bp.security_dashboard','/admin/security')]:
            self.app.add_url_rule(path,endpoint,lambda **kwargs:'Admin tools unchanged')
        with patch.dict(self.bridge_namespace,check_admin=lambda email:True):
            page=self.client.get('/bridge')
        self.assertEqual(page.status_code,200,page.text);self.assertIn('Open Retirement Centre Management',page.text)
        self.assertNotIn('Open Franchise',page.text);self.assertEqual(self.snapshot(),before)

    def test_duplicate_requests_and_forged_identity_do_not_grant_or_charge(self):
        order=self.activated();before=self.snapshot()
        person=self.new_joiner('duplicate@example.org','staff',order['organisation_id'])
        page=self.client.get('/retire/other')
        self.client.post('/retire/other',data=dict(home_id=order['organisation_id'],relationship_kind='staff',csrf_token=self.token(page)))
        page=self.client.get('/retire/waiting-room')
        self.assertEqual(self.client.post('/retire/waiting-room',data=dict(preferred_name='Forged',discovery_consent='y',user_id=1,approved_role_id=1,csrf_token=self.token(page))).status_code,400)
        self.assertEqual(self.client.post('/retire/waiting-room',data=dict(preferred_name='Duplicate',discovery_consent='y',csrf_token=self.token(page))).status_code,302)
        self.assertEqual(self.count('retirement_join_request'),1);self.assertEqual(self.count('retirement_membership'),0)
        self.assertEqual(self.snapshot(),before)

    def test_nullability_dependency_and_closed_home_fail_without_payment(self):
        order=self.activated();before=len(self.order_payloads)
        self.conn.execute(sa.text('UPDATE retirement_home_wallet SET accepts_members=false'));self.sessions.commit()
        self.client=self.app.test_client();self.signup('/retire/other','closed@example.org')
        page=self.client.get('/retire/other');self.assertIn('no registered retirement homes',page.text)
        response=self.client.post('/retire/other',data=dict(home_id=order['organisation_id'],relationship_kind='resident',csrf_token=self.token(self.client.get('/login?next=/retire/other'))))
        self.assertEqual(response.status_code,200);self.assertEqual(self.count('retirement_join_request'),0)
        self.assertEqual(len(self.order_payloads),before)
        self.conn.exec_driver_sql('ALTER TABLE retirement_membership ALTER COLUMN status SET NOT NULL');self.sessions.commit()
        self.assertEqual(self.client.get('/retire/waiting-room').status_code,503)

    def test_join_request_forward_migration_rolls_back_without_touching_existing_data(self):
        order=self.activated();before=self.snapshot()
        self.conn.exec_driver_sql('DROP TABLE retirement_join_request');self.sessions.commit()
        spec=importlib.util.spec_from_file_location('join_rollback',ROOT/'migrations/versions/rcm_join_requests_005.py')
        migration=importlib.util.module_from_spec(spec);spec.loader.exec_module(migration)
        with self.conn.begin_nested() as transaction:
            with patch.object(migration,'op',Operations(MigrationContext.configure(self.conn))),patch.object(sa,'inspect',side_effect=lambda connection:sa.engine.reflection.Inspector(connection)):
                migration.upgrade()
            self.assertIsNotNone(self.conn.scalar(sa.text("SELECT to_regclass('pg_temp.retirement_join_request')")))
            transaction.rollback()
        self.assertIsNone(self.conn.scalar(sa.text("SELECT to_regclass('pg_temp.retirement_join_request')")))
        self.assertEqual(self.snapshot(),before)

    def test_legacy_guardian_destination_and_stale_paid_baton_remain_free(self):
        self.activated();before=self.snapshot();calls=len(self.order_payloads)
        self.client=self.app.test_client()
        with self.client.session_transaction() as state:
            state['user_id']=1;state['is_admin']=True;state['zar_amount_cents']=10000
            state['reg_ctx']=dict(subject='retire',next_url='/dashboard/info/retire',role='guardian')
        page=self.client.get('/register?subject=retire&role=guardian&next=/dashboard/info/retire')
        response=self.client.post('/register',data=dict(subject='retire',role='guardian',next='/dashboard/info/retire',full_name='Legacy Guardian',email='legacy-guardian@example.org',password='synthetic-password',csrf_token=self.token(page)))
        self.assertEqual(response.location,'/retire/other',response.text)
        with self.client.session_transaction() as state:
            self.assertFalse(state['is_admin']);self.assertNotEqual(state['user_id'],1)
        self.assertEqual(self.snapshot(),before);self.assertEqual(len(self.order_payloads),calls)
        self.assertEqual(self.count('retirement_membership'),0)

    def test_existing_legacy_owner_navigation_does_not_require_nullable_write_cutover(self):
        self.activated()
        with self.app.test_request_context('/retire/register'):
            from flask_login import login_user
            login_user(self.User.query.filter_by(email='owner@example.org').one())
            home=self.routes._create_home_for_founder('Existing Legacy Home')
        self.conn.exec_driver_sql('ALTER TABLE retirement_membership ALTER COLUMN status SET NOT NULL');self.sessions.commit()
        before=self.snapshot()
        selection=self.client.get('/retire/entry');self.assertEqual(selection.status_code,200,selection.text)
        self.assertIn('Existing Legacy Home',selection.text)
        page=self.client.get('/retire/organisations/'+str(home.id)+'/dashboard')
        self.assertEqual(page.status_code,200,page.text)
        self.assertEqual(self.snapshot(),before)

def load_tests(loader,tests,pattern):return unittest.TestSuite(BridgeMembershipTests(name) for name in BridgeMembershipTests.__dict__ if name.startswith('test_'))
if __name__=='__main__':unittest.main()
