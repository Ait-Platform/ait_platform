"""Exact token examples and guarded shared-settings administration; no billing jobs."""
from pathlib import Path
import importlib.util,json,sys,types,unittest
from datetime import date
from decimal import Decimal,localcontext
from fractions import Fraction
from flask import Blueprint
import sqlalchemy as sa
from check_public_auth import PublicAuthTests,ROOT
spec=importlib.util.spec_from_file_location('rcm_token_math',ROOT/'app/program_retire/token_pricing.py')
p=importlib.util.module_from_spec(spec);spec.loader.exec_module(p)

class TokenMathTests(unittest.TestCase):
    def test_requested_examples_and_per_home_minimum(self):
        start=date(2026,11,29)
        for count,one,two in ((18,50,50),(23,50,50),(50,50,75),(100,100,150)):
            self.assertEqual(p.monthly_tokens(count,start,start,p.DEFAULTS),one)
            self.assertEqual(p.monthly_tokens(count,start,date(2027,11,29),p.DEFAULTS),two)
        for when in (start,date(2027,11,29)):
            self.assertEqual(sum(p.monthly_tokens(n,start,when,p.DEFAULTS) for n in (18,23)),100)
        self.assertEqual(sum(p.monthly_tokens(50,start,start,p.DEFAULTS) for _ in range(4)),200)
        self.assertEqual(sum(p.monthly_tokens(50,start,date(2027,11,29),p.DEFAULTS) for _ in range(4)),300)

    def test_exact_compounding_and_no_cumulative_rounding(self):
        start=date(2026,1,1)
        for year,rate in ((1,'1.0000'),(2,'1.5000'),(3,'1.5750'),(4,'1.65375'),(5,'1.7364375')):
            self.assertEqual(p.resident_rate(start,date(2025+year,1,1),p.DEFAULTS),Fraction(Decimal(rate)))
        self.assertEqual(p.monthly_tokens(100,start,date(2030,1,1),p.DEFAULTS),Decimal('173.6437500'))
        with localcontext() as ctx:
            ctx.prec=6
            self.assertEqual(Fraction(p.monthly_tokens(100,start,date(2100,1,1),p.DEFAULTS)),100*Fraction(3,2)*Fraction(21,20)**73)

    def test_activation_anniversaries_and_leap_dates(self):
        self.assertEqual(p.anniversary_year(date(2026,11,29),date(2027,11,28)),1)
        self.assertEqual(p.anniversary_year(date(2026,11,29),date(2027,11,29)),2)
        self.assertEqual(p.anniversary_year(date(2024,2,29),date(2025,2,28)),2)
        self.assertEqual(p.anniversary_year(date(2024,2,29),date(2028,2,28)),4)

    def test_unknown_residents_and_bad_policies_are_rejected(self):
        for count in (None,True,-1,'18',1.2):
            with self.assertRaises(ValueError):p.monthly_tokens(count,date(2026,1,1),date(2026,1,1))
        for value in ('NaN','Infinity','-1','1.123456789'):
            with self.assertRaises(ValueError):p.validate(dict(p.DEFAULTS,year_one=value))
        with self.assertRaises(ValueError):p.resident_rate(date(2026,1,2),date(2026,1,1))

class PolicyAdminTests(PublicAuthTests):
    def setUp(self):
        super().setUp()
        # Start with the published varchar(255) schema and exercise the real
        # forward migration against this connection's temporary table only.
        from alembic.migration import MigrationContext
        from alembic.operations import Operations
        spec=importlib.util.spec_from_file_location('rcm_storage_test',ROOT/'migrations/versions/rcm_policy_storage_001.py')
        migration=importlib.util.module_from_spec(spec);spec.loader.exec_module(migration)
        migration.TABLE_SCHEMA='pg_temp'
        migration.op=Operations(MigrationContext.configure(self.conn,opts={'rcm_policy_storage_approved':True}))
        self.migration=migration
        migration.upgrade()
        from app.program_retire import token_pricing
        self.policy=token_pricing
        admin=types.ModuleType('app.admin');admin.admin_bp=Blueprint('admin_bp',__name__,url_prefix='/admin')
        sys.modules['app.admin']=admin
        roles=types.ModuleType('app.utils.roles');roles.is_admin=lambda user:user.id==1
        sys.modules['app.utils.roles']=roles
        spec=importlib.util.spec_from_file_location('rcm_admin_price_test',ROOT/'app/admin/retirement_pricing.py')
        module=importlib.util.module_from_spec(spec);spec.loader.exec_module(module)
        self.app.register_blueprint(admin.admin_bp)
        self.app.add_url_rule('/admin',endpoint='admin_bp.index',view_func=lambda:'Admin Hub')
        self.signup('/retire/register','admin@example.org');self.signin('/retire/register','admin@example.org')

    def test_legacy_capacity_failure_is_truthful_and_rolls_back(self):
        self.conn.exec_driver_sql('ALTER TABLE pg_temp.system_settings ALTER COLUMN value TYPE varchar(255)')
        page=self.client.get('/admin/retire/pricing')
        fields=dict(p.ACTIVE_DEFAULTS,minimum_monthly='25',version='1',reason='Approved minimum adjustment',csrf_token=self.token(page))
        with self.assertLogs(self.app.logger,level='ERROR') as logs:
            response=self.client.post('/admin/retire/pricing',data=fields)
        self.assertEqual(response.status_code,503)
        self.assertIn('complete version history',response.text)
        self.assertIn('sqlstate=22001',' '.join(logs.output))
        self.assertNotIn(fields['reason'],' '.join(logs.output))
        self.assertEqual(self.conn.scalar(sa.text('SELECT count(*) FROM system_settings')),0)
        self.migration.upgrade()
        self.assertEqual(self.client.post('/admin/retire/pricing',data=fields).status_code,302)
        self.assertIn('25',self.client.get('/retire/pricing').text)

    def test_migration_preserves_settings_and_requires_authorisation(self):
        from alembic.migration import MigrationContext
        from alembic.operations import Operations
        self.conn.exec_driver_sql('ALTER TABLE pg_temp.system_settings ALTER COLUMN value TYPE varchar(255)')
        self.conn.execute(sa.text("INSERT INTO system_settings(key,value) VALUES ('another_program',:value)"),{'value':'preserve'*30})
        before=self.conn.execute(sa.text('SELECT key,value,updated_at FROM system_settings')).all()
        constraints="SELECT conname,contype,pg_get_constraintdef(oid) FROM pg_constraint WHERE conrelid='pg_temp.system_settings'::regclass ORDER BY conname"
        original_constraints=self.conn.execute(sa.text(constraints)).all()
        self.migration.op=Operations(MigrationContext.configure(self.conn))
        with self.assertRaisesRegex(RuntimeError,'authorisation'):self.migration.upgrade()
        self.migration.op=Operations(MigrationContext.configure(self.conn,opts={'rcm_policy_storage_approved':True}))
        with self.conn.begin_nested() as transaction:
            self.migration.upgrade()
            self.assertEqual(self.conn.scalar(sa.text("SELECT format_type(atttypid,atttypmod) FROM pg_attribute WHERE attrelid='pg_temp.system_settings'::regclass AND attname='value'")),'text')
            self.assertEqual(self.conn.execute(sa.text('SELECT key,value,updated_at FROM system_settings')).all(),before)
            transaction.rollback()
        self.assertEqual(self.conn.scalar(sa.text("SELECT format_type(atttypid,atttypmod) FROM pg_attribute WHERE attrelid='pg_temp.system_settings'::regclass AND attname='value'")),'character varying(255)')
        self.migration.upgrade()
        self.migration.upgrade() # compatible pre-existing TEXT is harmless
        self.assertEqual(self.conn.execute(sa.text('SELECT key,value,updated_at FROM system_settings')).all(),before)
        self.assertEqual(self.conn.execute(sa.text(constraints)).all(),original_constraints)
        with self.assertRaisesRegex(RuntimeError,'Forward-only'):self.migration.downgrade()

    def test_admin_edit_versions_history_and_stale_update(self):
        self.sessions.execute(sa.text("INSERT INTO system_settings(key,value) VALUES ('unrelated_program_price','preserve')"));self.sessions.commit()
        before=self.conn.scalar(sa.text('SELECT count(*) FROM system_settings'))
        self.client.get('/retire/pricing');self.assertEqual(self.conn.scalar(sa.text('SELECT count(*) FROM system_settings')),before)
        page=self.client.get('/admin/retire/pricing');self.assertEqual(page.status_code,200)
        values=dict(p.ACTIVE_DEFAULTS,resident_monthly='1.25',version='1',reason='Approved prospective schedule',csrf_token=self.token(page))
        self.assertEqual(self.client.post('/admin/retire/pricing',data=values).status_code,302)
        policy=json.loads(self.conn.scalar(sa.text('SELECT value FROM system_settings WHERE key=:key'),{'key':p.KEY}))
        self.assertEqual(policy['version'],2);self.assertEqual(policy['history'][0]['values'],p.ACTIVE_DEFAULTS)
        self.assertEqual(policy['values']['resident_monthly'],'1.25')
        self.assertEqual(self.conn.scalar(sa.text("SELECT value FROM system_settings WHERE key='unrelated_program_price'")),'preserve')
        start=date(2026,11,29)
        self.assertEqual(p.monthly_tokens(100,start,start,policy['history'][0]['values']),100)
        self.assertEqual(p.monthly_tokens(100,start,start,policy['values']),125)
        self.assertEqual(self.client.post('/admin/retire/pricing',data=values).status_code,409)
        self.assertEqual(self.conn.scalar(sa.text('SELECT count(*) FROM ait_token_transaction')),0)

    def test_policy_mutations_require_admin_csrf_and_valid_decimals(self):
        page=self.client.get('/admin/retire/pricing')
        values=dict(p.ACTIVE_DEFAULTS,resident_monthly='NaN',version='1',reason='Testing validation',csrf_token=self.token(page))
        self.assertEqual(self.client.post('/admin/retire/pricing',data=values).status_code,400)
        values.pop('csrf_token');self.assertEqual(self.client.post('/admin/retire/pricing',data=values).status_code,400)
        self.client=self.app.test_client();self.signup('/retire/other','other@example.org');self.signin('/retire/other','other@example.org')
        self.assertEqual(self.client.get('/admin/retire/pricing').status_code,403)
        self.sessions.execute(sa.text('INSERT INTO system_settings(key,value) VALUES (:key,:value)'),{'key':p.KEY,'value':'invalid-policy'});self.sessions.commit()
        self.assertEqual(self.client.get('/retire/pricing').status_code,503)
        self.assertEqual(self.conn.scalar(sa.text('SELECT value FROM system_settings WHERE key=:key'),{'key':p.KEY}),'invalid-policy')

    def test_public_schedule_is_readonly_and_shows_only_requested_content(self):
        from lxml import html
        response=self.client.get('/retire/pricing');self.assertEqual(response.status_code,200,response.text)
        tree=html.fromstring(response.text)
        rows=[[c.text_content().strip() for c in r.xpath('td')] for r in tree.xpath('//tbody/tr')]
        self.assertEqual(rows,[[label,'Free'] for label in ('Individual AIT registration','Joining a registered home','Staff access','Resident access','Family and representative access')]+[
            ['Once-off retirement home registration','Shown after country selection'],['Initial token credit','Shown after country selection'],['Minimum monthly charge per home','20']])
        self.assertEqual(tree.xpath('//section/div/p/text()'),[
            'Retirement homes are charged according to the number of registered active residents, subject to a minimum monthly token charge.',
            "Token purchase prices follow the selected country's configured local currency price and ZAR minimum. Additional tokens can be purchased as required."])
        for phrase in ('First 12 months','Second year','annual increase','Monthly tokens','schedule version','integration','database'):
            self.assertNotIn(phrase,response.text)
        self.assertTrue(tree.xpath('//a[@href="/retire/about"][text()="Back"]'))
        self.assertTrue(tree.xpath('//a[contains(@href,"/paystack/checkout/review?") and contains(@href,"subject_id=46")][text()="Continue"]'))
        self.assertEqual(len(tree.xpath('//tbody/tr/td[contains(@class,"text-right")]')),8)
        self.assertNotIn('paystack',tree.text_content().lower());self.assertIn('ZAR minimum',tree.text_content())
        self.assertEqual(self.conn.scalar(sa.text('SELECT count(*) FROM system_settings')),0)
        self.assertEqual(self.conn.scalar(sa.text('SELECT count(*) FROM ait_token_transaction')),0)

    def test_minimum_only_admin_revision_25_preserves_other_parameters_and_history(self):
        from copy import deepcopy
        from lxml import html
        previous=dict(version=4,values=dict(p.ACTIVE_DEFAULTS,minimum_monthly='60'))
        initial=dict(version=5,values=dict(p.DEFAULTS),history=[previous],actor=1,reason='Earlier approved policy')
        self.sessions.execute(sa.text('INSERT INTO system_settings(key,value) VALUES (:key,:value)'),{'key':p.KEY,'value':json.dumps(initial)});self.sessions.commit()
        page=self.client.get('/admin/retire/pricing')
        fields=dict(p.active_values(initial),minimum_monthly='25',version='5',reason='Approved minimum of 25 tokens per home',csrf_token=self.token(page))
        self.assertEqual(self.client.post('/admin/retire/pricing',data=fields).status_code,302)
        saved=json.loads(self.conn.scalar(sa.text('SELECT value FROM system_settings WHERE key=:key'),{'key':p.KEY}))
        self.assertEqual(saved['version'],6)
        self.assertEqual(saved['history'],[previous,{key:value for key,value in initial.items() if key!='history'}])
        for key in p.ACTIVE_DEFAULTS:
            self.assertEqual(saved['values'][key],'25' if key=='minimum_monthly' else p.active_values(initial)[key])
        public=html.fromstring(self.client.get('/retire/pricing').text)
        self.assertEqual(public.xpath('//tbody/tr/td[2]/text()')[-3:],['Shown after country selection','Shown after country selection','25'])
        self.assertEqual(len(public.xpath('//tbody/tr')),8)
        start=date(2026,11,29)
        self.assertEqual(p.monthly_tokens(18,start,start,saved['values']),25)
        self.assertEqual(p.monthly_tokens(18,start,start,initial['values']),50)
        self.assertEqual(self.conn.scalar(sa.text('SELECT count(*) FROM ait_token_transaction')),0)

    def test_all_admin_parameters_apply_without_redeployment_and_credit_stays_full(self):
        from lxml import html
        page=self.client.get('/admin/retire/pricing')
        updated=dict(resident_monthly='2.25',minimum_monthly='65')
        fields=dict(updated,version='1',reason='Verify prospective configurable parameters',csrf_token=self.token(page))
        self.assertEqual(self.client.post('/admin/retire/pricing',data=fields).status_code,302)
        # Same app/process: the very next GET reads the saved central policy.
        public=self.client.get('/retire/pricing');tree=html.fromstring(public.text)
        self.assertEqual(tree.xpath('//tbody/tr/td[2]/text()')[-3:],['Shown after country selection','Shown after country selection','65'])
        for hidden in ('2.25','3.75','0.08','version 2'):
            self.assertNotIn(hidden,public.text)
        with self.app.test_request_context('/'):
            policy=self.policy.load_policy()
        self.assertEqual(policy['values'],updated)
        self.assertEqual(policy['history'][0]['values'],p.ACTIVE_DEFAULTS)
        start=date(2026,11,29)
        self.assertEqual(p.monthly_tokens(100,start,start,policy['values']),225)
        self.assertEqual(p.monthly_tokens(100,start,date(2027,11,29),policy['values']),225)
        self.assertEqual(p.monthly_tokens(100,start,date(2028,11,29),policy['values']),225)
        self.assertEqual(self.conn.scalar(sa.text('SELECT count(*) FROM ait_token_transaction')),0)


def load_tests(loader,tests,pattern):
    suite=unittest.TestSuite()
    for cls in (TokenMathTests,PolicyAdminTests):
        for name in cls.__dict__:
            if name.startswith('test_'):suite.addTest(cls(name))
    return suite

if __name__=='__main__':unittest.main()
