"""Compact accounts, guarded cleanup, audited opening UI and immutable branding."""
import unittest
from io import BytesIO
from unittest.mock import patch
from decimal import Decimal
from PIL import Image
from sqlalchemy import text
from lxml import html
import test_pm_soa_debtors as debtors
import test_pm_soa_corrections as corrections
import test_pm_soa_branding as branding


class AccountLifecycleTests(unittest.TestCase):
    setUp=debtors.DebtorWorkspaceTests.setUp
    path=debtors.DebtorWorkspaceTests.path
    post=debtors.DebtorWorkspaceTests.post
    debtor_payload=debtors.DebtorWorkspaceTests.debtor_payload
    def test_permanent_name_code_and_original_reference_resolution(self):
        from app.program_billing.tenant_reference import customer_code,resolve,read
        codes=[customer_code(i,'Marelise') for i in range(1,10001)]+[customer_code(2147483647,'Marelise')]
        self.assertEqual(len(set(codes)),len(codes))
        for name,identifier,expected in [('Marelise',1,'MAR001'),('Marelise',11,'MAR011'),('Marelise',12,'MAR012'),('Warner Beach Hospital',25,'WAR025'),('Graham',123,'GRA123'),('Graham',1234,'GRA1234')]:
            self.assertEqual(customer_code(identifier,name),expected)
        self.assertEqual(self.post(self.debtor_payload()).status_code,302)
        row=self.session.execute(text("SELECT id,notes,customer_code FROM bil_tenant WHERE identity_number='NEW-100'")).one()
        code=row.customer_code
        self.assertEqual(resolve(self.session,7,code)['id'],row.id)
        self.assertEqual(resolve(self.session,7,read(row.notes))['id'],row.id)
        self.assertIsNone(resolve(self.session,8,code))
        self.assertEqual(self.post(self.debtor_payload(debtor_id=str(row.id),legal_name='Renamed Person')).status_code,302)
        self.assertEqual(self.session.scalar(text('SELECT customer_code FROM bil_tenant WHERE id=:t'),{'t':row.id}),code)
        self.assertIn(code,self.client.get(self.path()+'?debtors=1',headers=self.headers).text)
    def test_confirmed_unused_delete_financial_archive_and_dependency_protection(self):
        self.post(self.debtor_payload())
        identifier=self.session.execute(text("SELECT id FROM bil_tenant WHERE identity_number='NEW-100'")).scalar()
        action=dict(csrf_token=self.csrf,debtor_id=str(identifier),action='delete')
        self.assertEqual(self.post(action).status_code,400)
        self.assertEqual(self.post(dict(action,confirmation='DELETE')).status_code,302)
        self.assertIsNone(self.session.execute(text('SELECT id FROM bil_tenant WHERE id=:t'),{'t':identifier}).scalar())
        self.session.execute(text("INSERT INTO bil_tenant_ledger(tenant_id,kind,description,amount) VALUES(11,'charge','Historical',50)"));self.session.commit()
        history=self.session.execute(text('SELECT * FROM bil_tenant_ledger')).all()
        blocked=self.post(dict(action,debtor_id='11',confirmation='DELETE'))
        self.assertEqual(blocked.status_code,409);self.assertIn('Use Archive',blocked.text)
        self.assertEqual(self.post(dict(action,debtor_id='11',action='archive',confirmation='ARCHIVE')).status_code,302)
        self.assertNotIn('Natural Lessee',html.fromstring(self.client.get(self.path()+'?debtors=1',headers=self.headers).text).xpath('string(//*[@id="pm-debtor-register"])'))
        self.assertIn('Natural Lessee',self.client.get(self.path()+'?debtors=1&archived_debtors=1',headers=self.headers).text)
        self.assertEqual(self.session.execute(text('SELECT * FROM bil_tenant_ledger')).all(),history)
        self.assertEqual(self.post(dict(action,debtor_id='22',confirmation='DELETE')).status_code,404)
        self.assertEqual(self.post(dict(action,debtor_id='44',confirmation='DELETE')).status_code,302)
        # A lease/draft reference blocks deletion even without money recorded.
        self.assertEqual(self.post(dict(action,debtor_id='11',confirmation='DELETE')).status_code,409)
    def test_foreign_key_and_legacy_schedule_blocks_permanent_deletion(self):
        self.post(self.debtor_payload())
        identifier=self.session.execute(text("SELECT id FROM bil_tenant WHERE identity_number='NEW-100'")).scalar()
        self.session.execute(text('CREATE TEMP TABLE bil_test_schedule(id integer PRIMARY KEY,tenant_id integer)'))
        self.session.execute(text('INSERT INTO bil_test_schedule VALUES(1,:t)'),{'t':identifier});self.session.commit()
        action=dict(csrf_token=self.csrf,debtor_id=str(identifier),action='delete',confirmation='DELETE')
        self.assertEqual(self.post(action).status_code,409)
        self.session.execute(text('DROP TABLE bil_test_schedule'))
        self.session.execute(text('CREATE TEMP TABLE unrelated_dependency(id integer PRIMARY KEY,account integer REFERENCES bil_tenant(id))'))
        self.session.execute(text('INSERT INTO unrelated_dependency VALUES(1,:t)'),{'t':identifier});self.session.commit()
        self.assertEqual(self.post(action).status_code,409)

    def test_non_id_cascade_dependency_is_preserved(self):
        self.post(self.debtor_payload())
        identifier=self.session.execute(text("SELECT id FROM bil_tenant WHERE identity_number='NEW-100'")).scalar()
        self.session.execute(text('ALTER TABLE bil_tenant ADD UNIQUE(name)'))
        self.session.execute(text('CREATE TEMP TABLE external_account_use(name text REFERENCES bil_tenant(name) ON DELETE CASCADE)'))
        self.session.execute(text("INSERT INTO external_account_use VALUES('New Debtor')"));self.session.commit()
        self.assertEqual(self.post(dict(csrf_token=self.csrf,debtor_id=str(identifier),action='delete',confirmation='DELETE')).status_code,409)
        self.assertEqual(self.session.execute(text('SELECT count(*) FROM external_account_use')).scalar(),1)

    def test_representative_dependency_is_preserved_then_unused_entity_can_delete(self):
        self.post(self.debtor_payload(party_type='juristic_person',identity_number='TEST-ENTITY',representative_name='Test Rep',representative_identity_number='TEST-REP',representative_phone='000',representative_email='rep@example.org'))
        identifier=self.session.execute(text("SELECT id FROM bil_tenant WHERE identity_number='TEST-ENTITY'")).scalar()
        representative=self.session.execute(text('SELECT id FROM bil_tenant_identity WHERE tenant_id=:t'),{'t':identifier}).scalar()
        self.session.execute(text('ALTER TABLE bil_tenant_identity ADD UNIQUE(id)'))
        self.session.execute(text('CREATE TEMP TABLE external_rep_use(identity integer REFERENCES bil_tenant_identity(id) ON DELETE CASCADE)'))
        self.session.execute(text('INSERT INTO external_rep_use VALUES(:id)'),{'id':representative});self.session.commit()
        action=dict(csrf_token=self.csrf,debtor_id=str(identifier),action='delete',confirmation='DELETE')
        self.assertEqual(self.post(action).status_code,409)
        self.assertEqual(self.session.execute(text('SELECT count(*) FROM external_rep_use')).scalar(),1)
        self.session.execute(text('DELETE FROM external_rep_use'));self.session.commit()
        self.assertEqual(self.post(action).status_code,302)
        self.assertIsNone(self.session.execute(text('SELECT id FROM bil_tenant_identity WHERE tenant_id=:t'),{'t':identifier}).scalar())

    def test_historical_draft_snapshot_prevents_unused_deletion(self):
        self.post(self.debtor_payload())
        identifier=self.session.execute(text("SELECT id FROM bil_tenant WHERE identity_number='NEW-100'")).scalar()
        import json
        items=dict(self.session.execute(text('SELECT items FROM bil_lease_draft LIMIT 1')).scalar())
        items['_generations']=[{'historical_parties':{'tenant_id':identifier}}]
        self.session.execute(text('UPDATE bil_lease_draft SET items=CAST(:items AS jsonb)'),{'items':json.dumps(items)});self.session.commit()
        self.assertEqual(self.post(dict(csrf_token=self.csrf,debtor_id=str(identifier),action='delete',confirmation='DELETE')).status_code,409)

    def test_browser_delete_confirmation_and_financial_archive(self):
        import threading
        from playwright.sync_api import sync_playwright
        from werkzeug.serving import make_server,WSGIRequestHandler
        self.post(self.debtor_payload())
        self.session.execute(text("INSERT INTO bil_tenant_ledger(tenant_id,kind,description,amount) VALUES(11,'charge','Keep debt',50)"));self.session.commit()
        class Quiet(WSGIRequestHandler):
            def log_request(self,*a,**kw):pass
        server=make_server('127.0.0.1',0,self.app,request_handler=Quiet)
        origin=f'http://127.0.0.1:{server.server_port}'
        thread=threading.Thread(target=server.serve_forever,daemon=True);thread.start()
        try:
            with sync_playwright() as runtime:
                browser=runtime.chromium.launch(headless=True)
                try:
                    page=browser.new_page(extra_http_headers=self.headers)
                    page.goto(origin+self.path()+'?debtors=1')
                    row=page.locator('#pm-debtor-register tbody tr').filter(has_text='New Debtor')
                    page.once('dialog',lambda dialog:dialog.dismiss())
                    row.get_by_role('button',name='Delete',exact=True).click()
                    self.assertEqual(row.count(),1)
                    page.once('dialog',lambda dialog:dialog.accept())
                    row.get_by_role('button',name='Delete',exact=True).click()
                    self.assertEqual(page.locator('#pm-debtor-register tbody tr').filter(has_text='New Debtor').count(),0)
                    row=page.locator('#pm-debtor-register tbody tr').filter(has_text='Natural Lessee')
                    page.once('dialog',lambda dialog:dialog.accept())
                    row.get_by_role('button',name='Delete',exact=True).click()
                    self.assertIn('Use Archive',page.locator('body').inner_text())
                    page.once('dialog',lambda dialog:dialog.accept())
                    page.locator('#pm-debtor-register tbody tr').filter(has_text='Natural Lessee').get_by_role('button',name='Archive',exact=True).click()
                    self.assertNotIn('Natural Lessee',page.locator('#pm-debtor-register').inner_text())
                    page.get_by_role('link',name='Archived Debtors',exact=True).click()
                    self.assertIn('Natural Lessee',page.locator('#pm-debtor-register').inner_text())
                    page.once('dialog',lambda dialog:dialog.dismiss())
                    page.get_by_role('button',name='Restore',exact=True).click()
                    self.assertIn('Natural Lessee',page.locator('#pm-debtor-register').inner_text())
                    page.once('dialog',lambda dialog:dialog.accept())
                    page.get_by_role('button',name='Restore',exact=True).click()
                    self.assertEqual(page.get_by_role('heading',name='Debtor Register',exact=True).count(),1)
                    self.assertIn('Natural Lessee',page.locator('#pm-debtor-register').inner_text())

                finally:browser.close()
        finally:server.shutdown();thread.join(timeout=5);server.server_close()
        self.assertEqual(self.session.execute(text('SELECT sum(amount) FROM bil_tenant_ledger')).scalar(),50)


class OpeningWorkAreaTests(unittest.TestCase):
    setUp=corrections.PMCorrectionTests.setUp
    path=corrections.PMCorrectionTests.path
    posting_form=corrections.PMCorrectionTests.posting_form
    submit=corrections.PMCorrectionTests.submit
    seed=corrections.PMCorrectionTests.seed
    finalise_through=corrections.PMCorrectionTests.finalise_through
    def test_recorded_amount_date_edit_save_and_audit_chain(self):
        original=self.seed('opening_balance',amount='100.25',txn_date='2026-10-01')
        self.finalise_through('2026-10-01')
        before=dict(self.session.execute(text('SELECT * FROM bil_tenant_ledger WHERE id=:id'),{'id':original}).mappings().one())
        page=self.client.get(self.path()+'?opening=1',headers=self.headers)
        self.assertIn('100.25',page.text);self.assertIn('2026-10-01',page.text)
        edit=html.fromstring(page.data).xpath('//*[@id="opening-balance-workspace"]//a[text()="Edit"]/@href')[0]
        form=self.client.get(edit,headers=self.headers);tree=html.fromstring(form.data)
        self.assertEqual(tree.xpath('//input[@name="amount"]/@value'),['100.25'])
        values={e.get('name'):e.get('value','') for e in tree.xpath('//form//input')}
        values.update(amount='200.50',txn_date='2026-10-02',direction='debit',reason='Correct opening source')
        action=tree.xpath('//form/@action')[0]
        self.assertEqual(self.client.post(action,data=values,headers=self.headers).status_code,302)
        self.assertEqual(self.client.post(action,data=values,headers=self.headers).status_code,302)
        self.assertEqual(dict(self.session.execute(text('SELECT * FROM bil_tenant_ledger WHERE id=:id'),{'id':original}).mappings().one()),before)
        self.assertEqual(self.session.execute(text("SELECT count(*) FROM bil_tenant_ledger WHERE kind='opening_balance'")).scalar(),1)
        self.assertEqual(self.session.execute(text('SELECT sum(amount) FROM bil_tenant_ledger')).scalar(),Decimal('200.50'))
        current=self.client.get(self.path()+'?opening=1',headers=self.headers)
        self.assertIn('200.50',current.text);self.assertIn('2026-10-02',current.text)
        self.assertNotIn('edit='+str(original)+'&',html.fromstring(current.data).xpath('//*[@id="opening-balance-workspace"]//a[text()="Edit"]/@href')[0])

    def test_legacy_opening_validation_keeps_opening_work_area(self):
        identifier=self.session.execute(text("INSERT INTO bil_tenant_ledger(tenant_id,txn_date,description,kind,amount) VALUES(11,'2026-10-01','Opening Balance','charge',80) RETURNING id")).scalar();self.session.commit()
        page=self.client.get(self.path()+'?opening=1&edit='+str(identifier),headers=self.headers)
        tree=html.fromstring(page.data)
        values={e.get('name'):e.get('value','') for e in tree.xpath('//form//input')}
        values.update(amount='invalid',direction='debit',reason='Fix legacy source')
        response=self.client.post(tree.xpath('//form/@action')[0],data=values,headers=self.headers)
        self.assertEqual(response.status_code,400)
        result=html.fromstring(response.data)
        self.assertTrue(result.xpath('//h2[text()="Opening Balance"]'))
        self.assertTrue(result.xpath('//a[text()="Close"]'))
        self.assertEqual(self.session.execute(text('SELECT count(*) FROM bil_tenant_ledger')).scalar(),1)


class BrandingLifecycleTests(unittest.TestCase):
    setUp=branding.SOABrandingTests.setUp
    path=branding.SOABrandingTests.path
    hub=branding.SOABrandingTests.hub
    form_data=branding.SOABrandingTests.form_data
    post_brand=branding.SOABrandingTests.post_brand
    def test_image_version_edit_delete_clear_and_historical_bytes(self):
        stream=BytesIO();Image.new('RGB',(20,20),'blue').save(stream,format='PNG')
        data=self.form_data(action='upload',kind='letterhead');data['branding_file']=(BytesIO(stream.getvalue()),'head.png')
        self.assertEqual(self.post_brand(data).status_code,302)
        old=self.session.execute(text('SELECT * FROM bil_pm_soa_branding')).mappings().one()
        self.post_brand(dict(csrf_token=self.csrf,action='select',kind='letterhead',id=str(old['id'])))
        original=dict(self.objects)
        edit=self.form_data(action='edit',id=str(old['id']),title='Revised title')
        self.assertEqual(self.post_brand(edit).status_code,302)
        self.assertEqual(self.post_brand(edit).status_code,302)
        active=self.brand.rows(26);self.assertEqual(len(active),1)
        self.assertNotEqual(active[0]['id'],old['id']);self.assertTrue(active[0]['selected'])
        self.assertEqual(active[0]['details']['replaces'],str(old['id']))
        for key,value in original.items():self.assertEqual(self.objects[key],value)
        old_asset=self.client.get(self.hub()+'/'+str(old['id'])+'/preview',headers=self.headers)
        self.assertEqual(old_asset.status_code,200)
        action=dict(csrf_token=self.csrf,action='delete',id=str(active[0]['id']))
        self.assertEqual(self.post_brand(action).status_code,400)
        self.assertEqual(self.post_brand(dict(action,confirmation='DELETE')).status_code,302)
        self.assertEqual(self.brand.rows(26),[]);self.assertEqual(self.brand.selected(26),[])
        self.assertEqual(self.session.execute(text('SELECT count(*) FROM bil_pm_soa_branding')).scalar(),2)
        for key,value in original.items():self.assertEqual(self.objects[key],value)
        self.assertEqual(self.client.get(self.hub()+'/'+str(old['id'])+'/preview',headers=self.headers).data,old_asset.data)
    def test_text_edit_actions_and_ownership(self):
        self.post_brand(self.form_data())
        old=self.brand.rows(26)[0]
        edit=self.form_data(action='edit',id=str(old['id']),business_name='New business')
        self.assertEqual(self.post_brand(edit).status_code,302)
        old_saved=self.session.execute(text('SELECT details FROM bil_pm_soa_branding WHERE id=:id'),{'id':old['id']}).scalar()
        self.assertEqual(old_saved['business_name'],'Property Manager')
        page=self.client.get(self.hub(),headers=self.headers)
        for label in ('Select','Edit','Delete'):self.assertIn('>'+label+'<',page.text)
        self.assertEqual(self.post_brand(dict(csrf_token=self.csrf,action='delete',id=str(old['id']),confirmation='DELETE'),p=28).status_code,404)


if __name__=='__main__':unittest.main()
