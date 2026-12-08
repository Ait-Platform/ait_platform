"""Selections are written only by the existing tenant page; Part A displays snapshots."""
import copy,importlib.util,io,json,unittest,uuid
from pathlib import Path
from urllib.parse import parse_qs,urlparse
from zipfile import ZipFile
from alembic.migration import MigrationContext
from alembic.operations import Operations
from lxml import etree,html
import test_pm_lease_snapshot as snapshot_fixture
import test_pm_lease_premises_offline as premises_fixture
import test_pm_lease_period_offline as period_fixture
import test_pm_lease_amounts_offline as amounts_fixture

class TenantPageSelectionTests(unittest.TestCase):
    load_lease_workspace=True
    setUp=snapshot_fixture.LeaseSnapshotTests.setUp
    sign_in=snapshot_fixture.LeaseSnapshotTests.sign_in
    sql=snapshot_fixture.LeaseSnapshotTests.sql
    payload=snapshot_fixture.LeaseSnapshotTests.payload
    assign=snapshot_fixture.LeaseSnapshotTests.assign
    create=snapshot_fixture.LeaseSnapshotTests.create

    def stored(self):
        return self.sql('SELECT items FROM bil_lease_draft').scalar()

    def route(self,section):
        return f'/billing/leases/property/26/{section}?draft_id={self.draft}'

    def post(self,section,data):
        data=dict(data,draft_id=str(self.draft),version=str(self.sql("SELECT version FROM bil_lease_draft WHERE id='"+str(self.draft)+"'").scalar()))
        return self.client.post('/billing/leases/property/26/particulars/'+section,data=data)

    def generate(self,**extra):
        version=self.sql("SELECT version FROM bil_lease_draft WHERE id='"+str(self.draft)+"'").scalar()
        data=dict(draft_id=str(self.draft),version=str(version),review_draft_confirmation='on');data.update(extra)
        return self.client.post('/billing/leases/property/26/generate',data=data)

    def owners(self,missing_address=False,mixed=False):
        output=[]
        for i,name in enumerate(('Alexandra Jane Example','Benjamin Mark Example','Charlotte Ruth Example'),1):
            result=self.assign(name=name,identity_number=f'SYNTHETIC-OWNER-{i}',type=('company' if i==2 else 'trust' if i==3 else 'individual') if mixed else 'individual',
                residential_address='' if missing_address and i==1 else f'{i} Synthetic Residential Road',postal_address=f'PO BOX {i}',email=f'owner{i}@example.com')
            self.assertEqual(result.status_code,200)
            output.append(next(o for o in result.get_json()['owners'] if o['name']==name))
        return output

    def schema(self,local=False):
        spec=importlib.util.spec_from_file_location('tenant_migration',Path('docs/proposed_migrations/pm_tenant_001.py'))
        migration=importlib.util.module_from_spec(spec);spec.loader.exec_module(migration)
        migration.op=Operations(MigrationContext.configure(self.session.connection()));migration.upgrade();self.session.commit()
        self.sql("INSERT INTO alembic_version VALUES ('pm_tenant_001')")
        linkage="property_id integer REFERENCES bil_property(id)" if local else "sectional_unit_id integer NOT NULL REFERENCES bil_sectional_unit(id)"
        self.sql('CREATE TEMP TABLE bil_sectional_unit(id integer PRIMARY KEY,name varchar(120),property_id integer REFERENCES bil_property(id))')
        self.sql('CREATE TEMP TABLE bil_tenant (id serial PRIMARY KEY,name varchar(200) NOT NULL,'+linkage+",email varchar(255),phone varchar(50),address varchar(500),metro_account_no varchar(64),rent_includes_metro integer NOT NULL,email_statements boolean NOT NULL,is_active boolean,notes text)")
        self.session.commit()
        spec=importlib.util.spec_from_file_location('tenant_compatibility',Path('docs/proposed_migrations/pm_tenant_002.py'))
        compatibility=importlib.util.module_from_spec(spec);spec.loader.exec_module(compatibility)
        compatibility.op=Operations(MigrationContext.configure(self.session.connection()));compatibility.upgrade()
        sql=Path('docs/sql/pm_tenant_002.pgadmin.sql').read_text(encoding='utf-8')
        history=sql.split('-- END MIGRATION DDL',1)[1].rsplit('COMMIT;',1)[0]
        self.session.connection().exec_driver_sql(history);self.session.commit()
        return compatibility

    def form(self,**changes):
        values=dict(party_type='natural_person',legal_name='Synthetic Test Tenant',identity_number='TEST-TENANT-1',
            address='1 Synthetic Street',email='test@example.com',phone='0100000000')
        values.update(changes);return values

    def register(self,**changes):
        return self.client.post(self.route('tenants'),data=self.form(**changes))

    def prepare(self):
        self.schema();owners=self.owners()
        for values in [dict(legal_name='First Natural Tenant',identity_number='FIRST-ID'),dict(legal_name='Second Natural Tenant',identity_number='SECOND-ID'),dict(party_type='juristic_person',legal_name='Contracting Company',identity_number='COMPANY-REG',representative_name='Company Representative',representative_identity_number='REP-ID',representative_phone='0100000099',representative_email='rep@example.com')]:
            self.assertEqual(self.register(**values).status_code,302)
        return owners,[r[0] for r in self.sql('SELECT id FROM bil_tenant ORDER BY id')]

    def complete_other_parts(self):
        banking={'workspace_section':'banking_utilities','part5_form_version':'1','draft_id':'synthetic-draft','version':'1',
            'part5_utility_allocation_method':'Synthetic allocation by verified leased-portion sub-meter readings against supplier invoices.',
            'part5_utility_reference_mode':'provided','part5_utility_references':'TEST-METER-001 / TEST-ACCOUNT-001 (synthetic)',
            'part5_utility_no_references_reason':'','part5_utilities_confirmed':'on','part5_bank_name':'Synthetic Test Bank - NOT FOR PAYMENT',
            'part5_branch_name':'Synthetic Test Branch','part5_branch_code':'000000','part5_account_holder':'SYNTHETIC TEST LANDLORD - DO NOT PAY',
            'part5_account_type':'current','part5_account_type_other':'','part5_account_number':'0000000000','part5_swift':'','part5_banking_confirmed':'on'}
        for group,data in [('premises',premises_fixture.PremisesOfflineTests.form(self)),('period',period_fixture.PeriodOfflineTests.form(self)),('amounts',amounts_fixture.AmountsOfflineTests.form(self)),('amounts',banking)]:
            self.assertEqual(self.post(group,data).status_code,302)

    def select_form(self,ids,draft=True):
        url=self.route('tenants/select') if draft else '/billing/leases/property/26/tenants/select'
        response=self.client.get(url);self.assertEqual(response.status_code,200)
        tree=html.fromstring(response.get_data(as_text=True))
        form=tree.xpath('//form[input[@name="action" and @value="select_tenants"]]')[0]
        data={n.get('name'):n.get('value','') for n in form.xpath('.//input[@type="hidden"]')}
        data['tenant_ids']=[str(i) for i in ids]
        return url,data

    def select(self,ids,draft=True):
        url,data=self.select_form(ids,draft)
        return self.client.post(url,data=data)

    def save_parties(self,owner,**extra):
        return self.post('parties',dict(parties_form_version='6',representative_owner_id=str(owner['owner_id']),**extra))

    def selected_rows(self):
        response=self.client.get(self.route('particulars/parties'));self.assertEqual(response.status_code,200)
        tree=html.fromstring(response.get_data(as_text=True))
        self.assertEqual(tree.xpath('//input[@name="tenant_ids"]'),[])
        self.assertNotIn('Available Tenants',response.get_data(as_text=True))
        self.assertEqual(tree.xpath('//button[@data-remove-tenant]'),[])
        return tree.xpath('//tbody[@id="selected-tenants-body"]/tr')

    def test_selection_page_return_part_a_save_reopen_and_word(self):
        owners,ids=self.prepare()
        self.assertEqual(self.select([ids[0],ids[2]]).status_code,302)
        saved=copy.deepcopy(self.stored())
        self.assertEqual([p['tenant_id'] for p in saved['_parties']['lessees']],[ids[0],ids[2]])
        rows=self.selected_rows();self.assertEqual(len(rows),2)
        for value in ('Company Representative','REP-ID','0100000099','rep@example.com'):self.assertIn(value,rows[1].text_content())
        self.assertNotIn('Second Natural Tenant',' '.join(row.text_content() for row in rows))
        self.assertEqual(self.save_parties(owners[0],tenant_ids=[str(ids[1])]).status_code,302)
        self.assertEqual(self.stored()['_parties']['lessees'],saved['_parties']['lessees'])
        self.complete_other_parts();before=copy.deepcopy(self.stored())
        self.sql("UPDATE bil_tenant_identity SET legal_name='Changed representative',email='changed@example.com'");self.session.commit()
        self.assertIn('Company Representative',self.selected_rows()[1].text_content())
        generated=self.generate();self.assertEqual(generated.status_code,200)
        with ZipFile(io.BytesIO(generated.data)) as archive:
            visible=''.join(etree.fromstring(archive.read('word/document.xml')).itertext())
            for value in ('First Natural Tenant','Contracting Company','Company Representative'):self.assertIn(value,visible)
            for value in ('Second Natural Tenant','Changed representative'):self.assertNotIn(value,visible)
        generations=copy.deepcopy(self.stored()['_generations'])
        self.assertEqual(self.select([ids[0]]).status_code,302)
        self.assertEqual(len(self.selected_rows()),1)
        self.assertEqual(self.stored()['_generations'],generations)
        for key in ('_premises','_period','_amounts','_banking_utilities'):
            if key in before:self.assertEqual(self.stored()[key],before[key])
        self.assertNotIn('Company Representative',str(self.workflow_module.party_placeholder_values(self.stored())))

    def test_selection_without_draft_creates_one_and_retains_id(self):
        owners,ids=self.prepare();self.sql('DELETE FROM bil_lease_draft');self.session.commit()
        url,data=self.select_form([ids[2]],draft=False)
        first=self.client.post(url,data=data);self.assertEqual(first.status_code,302)
        self.draft=uuid.UUID(parse_qs(urlparse(first.location).query)['draft_id'][0])
        repeat=self.client.post(url,data=data);self.assertEqual(repeat.status_code,302);self.assertEqual(first.location,repeat.location)
        self.assertEqual(self.sql('SELECT count(*) FROM bil_lease_draft').scalar(),1)
        self.assertEqual(len(self.selected_rows()),1)
        self.assertEqual(self.save_parties(owners[1]).status_code,302)
        self.assertEqual(self.stored()['_parties']['lessor']['owner_id'],owners[1]['owner_id'])
        self.assertEqual(self.sql('SELECT count(*) FROM bil_lease_draft').scalar(),1)
        # Adding a registry entry does not select it or overwrite saved draft JSON.
        before=copy.deepcopy(self.stored())
        created=self.register(legal_name='New unselected tenant',identity_number='NEW-ID')
        self.assertEqual(created.status_code,302);self.assertIn('/particulars/parties?',created.location)
        self.assertEqual(self.stored(),before)
        self.assertNotIn('New unselected tenant',self.selected_rows()[0].text_content())

    def test_selection_authorization_version_and_part_a_no_alternate_writer(self):
        owners,ids=self.prepare();self.assertEqual(self.select([ids[0]]).status_code,302)
        before=copy.deepcopy(self.stored())
        url,data=self.select_form([ids[2]])
        self.assertEqual(self.client.post(url,data=dict(data,version='0')).status_code,409)
        self.assertEqual(self.stored(),before)
        for choices in ([],[ids[0],ids[0]],[9999]):
            result=self.select(choices);self.assertIn(result.status_code,(400,404));self.assertEqual(self.stored(),before)
        self.assertEqual(self.post('parties',dict(parties_form_version='5',representative_owner_id=str(owners[0]['owner_id']),tenant_ids=[str(ids[2])])).status_code,400)
        self.assertEqual(self.stored(),before)
        self.sql("INSERT INTO bil_tenant(name,manager_id,party_type,identity_number,address,rent_includes_metro,email_statements) VALUES ('Private',8,'natural_person','PRIVATE','Private address',0,false)");self.session.commit()
        private=self.sql('SELECT id FROM bil_tenant WHERE manager_id=8').scalar()
        self.assertEqual(self.select([private]).status_code,404)
        self.sign_in(8);self.assertEqual(self.client.get(self.route('tenants')).status_code,404)

    def test_legacy_single_tenant_snapshot_remains_displayable(self):
        owners,ids=self.prepare();self.assertEqual(self.select([ids[0]]).status_code,302)
        items=copy.deepcopy(self.stored());items['_parties'].pop('lessees')
        self.session.execute(__import__('sqlalchemy').text('UPDATE bil_lease_draft SET items=CAST(:j AS jsonb)'),{'j':json.dumps(items)});self.session.commit()
        self.assertEqual(len(self.selected_rows()),1)
        self.assertEqual(self.save_parties(owners[0]).status_code,302)
        self.assertEqual(self.stored()['_parties']['lessees'][0]['tenant_id'],ids[0])

    def test_separate_registration_selection_and_empty_state(self):
        self.owners();self.schema()
        page=self.client.get(self.route('particulars/parties'))
        tree=html.fromstring(page.get_data(as_text=True))
        self.assertTrue(tree.xpath('//button[@disabled and text()="Select Tenant"]'))
        self.assertTrue(tree.xpath('//a[text()="Add Tenant"]'))
        registration=self.client.get(self.route('tenants'))
        self.assertNotIn('name="tenant_ids"',registration.get_data(as_text=True))
        created=self.register(legal_name='Registered Only',identity_number='ONLY-ID')
        self.assertEqual(created.status_code,302)
        self.assertIn('/particulars/parties?',created.location)
        self.assertNotIn('_parties',self.stored())
        page=self.client.get(created.location)
        tree=html.fromstring(page.get_data(as_text=True))
        self.assertTrue(tree.xpath('//a[text()="Select Tenant"]'))
        selection=self.client.get(self.route('tenants/select'))
        self.assertIn('Registered Only',selection.get_data(as_text=True))
        self.assertNotIn('Save Tenant</button>',selection.get_data(as_text=True))
        self.assertEqual(self.client.post(self.route('tenants'),data={'action':'select_tenants','tenant_ids':['1']}).status_code,400)
