"""Scoped debtor registration/editing on local temporary PostgreSQL tables."""
import importlib,unittest
from unittest.mock import patch
from sqlalchemy import text
from lxml import html
import test_pm_soa_ledger as ledger
import test_pm_lease_lessee_persistence as loader


class DebtorWorkspaceTests(unittest.TestCase):
    path=ledger.PMTenantLedgerTests.path
    def setUp(self):
        ledger.PMTenantLedgerTests.setUp(self)
        module=importlib.import_module('app.program_billing.lease_soa_debtors')
        for key,value in [('db',self.db),('current_user',self.user)]:
            mock=patch.object(module,key,value);mock.start();self.addCleanup(mock.stop)
        env=dict(self.app.view_functions['billing_bp.pm_soa_ledger'].__wrapped__.__globals__)
        loader.functions('app/program_billing/routes.py',{'pm_soa_save_debtor'},env)
        self.app._got_first_request=False
        self.app.add_url_rule('/manager/tenant_accounts/<int:property_id>/tenant/<int:tenant_id>/ledger/debtors',endpoint='billing_bp.pm_soa_save_debtor',view_func=env['pm_soa_save_debtor'],methods=['POST'])
        self.session.execute(text("UPDATE bil_tenant SET address='Existing address',email='old@example.org' WHERE id=11"));self.session.commit()
    def debtor_payload(self,**changes):
        data=dict(csrf_token=self.csrf,debtor_id='',party_type='natural_person',legal_name='New Debtor',identity_number='NEW-100',address='New address',email='new@example.org',phone='0100000000')
        data.update(changes);return data
    def post(self,form,property_id=26,tenant_id=11,headers=None):
        return self.client.post(self.path(property_id,tenant_id)+'/debtors',data=form,headers=self.headers if headers is None else headers)
    def test_register_balances_one_area_and_close(self):
        self.session.execute(text("INSERT INTO bil_tenant_ledger(tenant_id,description,kind,amount) VALUES (11,'Rent','charge',100.10),(11,'Paid','payment',-20.05),(44,'Other account','charge',15.25),(22,'Other property','charge',999)"));self.session.commit()
        page=self.client.get(self.path()+'?debtors=1&posting=charge',headers=self.headers)
        self.assertEqual(page.status_code,200,page.text)
        tree=html.fromstring(page.data)
        self.assertEqual(tree.xpath('//*[@id="ledger-actions"]/a/text()'),['Debtors','Charges','Payment','Fixed Charges','Opening Balance','Letterhead','SOA'])
        self.assertEqual(tree.xpath('//*[@id="pm-debtor-register"]/thead/tr/th/text()'),['Registered Debtor','Account Number','Outstanding Balance','Actions'])
        rows=tree.xpath('//*[@id="pm-debtor-register"]/tbody/tr')
        self.assertEqual([r[2].text_content() for r in rows],['R 80.05','R 15.25'])
        self.assertTrue(all('text-right' in r[2].get('class','') for r in rows))
        self.assertFalse(tree.xpath('//*[@id="ledger-transactions"]|//form[@id="pm-debtor-details"]'))
        self.assertNotIn('Entity Lessee',page.text);self.assertNotIn('Private Tenant',page.text)
        close=tree.xpath('//a[text()="Close"]/@href')[0]
        self.assertEqual(close,self.path())
        self.assertFalse(html.fromstring(self.client.get(close,headers=self.headers).data).xpath('//*[@id="pm-debtors-workspace"]'))
    def test_create_multiple_edit_preserves_reference_and_all_financial_rows(self):
        self.session.execute(text("INSERT INTO bil_tenant_ledger(tenant_id,description,kind,amount) VALUES (11,'Historical charge','charge',200.25),(44,'Separate debt','charge',99)"));self.session.commit()
        history=self.session.execute(text('SELECT * FROM bil_tenant_ledger ORDER BY id')).all()
        drafts=self.session.execute(text('SELECT * FROM bil_lease_draft ORDER BY id')).all()
        other=self.session.execute(text('SELECT * FROM bil_tenant WHERE id IN (22,33) ORDER BY id')).all()
        for identity in ('NEW-A','NEW-B'):
            response=self.post(self.debtor_payload(identity_number=identity,legal_name=identity))
            self.assertEqual(response.status_code,302,response.text)
        self.assertEqual(self.post(self.debtor_payload(identity_number='NEW-A')).status_code,302)
        created=self.session.execute(text("SELECT id,notes FROM bil_tenant WHERE identity_number='NEW-A'")).one()
        from app.program_billing.tenant_reference import read
        reference=read(created.notes);self.assertTrue(reference.startswith('TR-'))
        self.assertEqual(self.session.execute(text("SELECT count(*) FROM bil_tenant WHERE identity_number IN ('NEW-A','NEW-B')")).scalar(),2)
        form_page=self.client.get(self.path()+'?debtors=1&debtor_edit='+str(created.id),headers=self.headers)
        self.assertEqual(form_page.status_code,200,form_page.text)
        self.assertEqual(html.fromstring(form_page.data).xpath('//input[@name="legal_name"]/@value'),['NEW-A'])
        response=self.post(self.debtor_payload(debtor_id=str(created.id),identity_number='NEW-A',legal_name='Amended Name',email='amended@example.org',amount='999999'))
        self.assertEqual(response.status_code,302,response.text)
        saved=self.session.execute(text('SELECT name,email,notes,property_id FROM bil_tenant WHERE id=:id'),{'id':created.id}).one()
        self.assertEqual((saved.name,saved.email,saved.property_id),('Amended Name','amended@example.org',26))
        self.assertEqual(read(saved.notes),reference)
        self.assertEqual(self.session.execute(text('SELECT * FROM bil_tenant_ledger ORDER BY id')).all(),history)
        self.assertEqual(self.session.execute(text('SELECT * FROM bil_lease_draft ORDER BY id')).all(),drafts)
        self.assertEqual(self.session.execute(text('SELECT * FROM bil_tenant WHERE id IN (22,33) ORDER BY id')).all(),other)
        page=self.client.get(self.path(26,created.id),headers=self.headers)
        self.assertEqual(page.status_code,200);self.assertIn('No transactions recorded',page.text)
    def test_property_manager_csrf_and_duplicate_identity_guards(self):
        for prop,tenant in ((28,33),(26,22)):
            self.assertEqual(self.client.get(self.path(prop,tenant)+'?debtors=1',headers=self.headers).status_code,404)
        self.assertEqual(self.client.get(self.path()+'?debtors=1&debtor_edit=22',headers=self.headers).status_code,404)
        self.assertEqual(self.post(self.debtor_payload(debtor_id='22')).status_code,404)
        self.assertEqual(self.post(self.debtor_payload(),headers={}).status_code,403)
        missing=self.debtor_payload();missing.pop('csrf_token');self.assertEqual(self.post(missing).status_code,400)
        self.assertEqual(self.post(self.debtor_payload(property_id='27')).status_code,400)
        self.assertEqual(self.post(self.debtor_payload(identity_number='REG-22',party_type='juristic_person',representative_name='Rep',representative_identity_number='REP',representative_phone='000',representative_email='rep@example.org')).status_code,409)
        duplicate=self.session.execute(text('SELECT identity_number FROM bil_tenant WHERE id=44')).scalar()
        self.assertEqual(self.post(self.debtor_payload(debtor_id='11',identity_number=duplicate)).status_code,409)
        invalid=self.post(self.debtor_payload(identity_number=''))
        self.assertEqual(invalid.status_code,400);self.assertIn('Identity Number is required',invalid.text)
        self.assertEqual(self.session.execute(text("SELECT name FROM bil_tenant WHERE id=11")).scalar(),'Natural Lessee')

    def test_juristic_details_and_failed_save_rollback(self):
        form=self.debtor_payload(party_type='juristic_person',legal_name='Entity Debtor',identity_number='NEW-ENTITY',representative_name='Original Representative',representative_identity_number='REP-NEW',representative_phone='0100000001',representative_email='rep@example.org')
        self.assertEqual(self.post(form).status_code,302)
        identifier=self.session.execute(text("SELECT id FROM bil_tenant WHERE identity_number='NEW-ENTITY'")).scalar()
        page=self.client.get(self.path()+'?debtors=1&debtor_edit='+str(identifier),headers=self.headers)
        tree=html.fromstring(page.data)
        self.assertEqual(tree.xpath('//input[@name="representative_name"]/@value'),['Original Representative'])
        self.assertEqual(self.post(dict(form,debtor_id=str(identifier),representative_name='Amended Representative')).status_code,302)
        self.assertEqual(self.session.execute(text('SELECT legal_name FROM bil_tenant_identity WHERE tenant_id=:id'),{'id':identifier}).scalar(),'Amended Representative')
        self.session.execute(text('DELETE FROM bil_tenant_identity WHERE tenant_id=:id'),{'id':identifier});self.session.commit()
        from werkzeug.exceptions import Conflict
        with self.app.test_request_context('/'):
            with self.assertRaises(Conflict):self.tenant.selected(identifier)
        repair=self.client.get(self.path()+'?debtors=1&debtor_edit='+str(identifier),headers=self.headers)
        self.assertEqual(repair.status_code,200,repair.text)
        self.assertEqual(self.post(dict(form,debtor_id=str(identifier))).status_code,302)
        self.assertEqual(self.session.execute(text('SELECT count(*) FROM bil_tenant_identity WHERE tenant_id=:id'),{'id':identifier}).scalar(),1)
        before=self.session.execute(text('SELECT * FROM bil_tenant ORDER BY id')).all()
        from app.program_billing import lease_soa_debtors
        original=lease_soa_debtors.save
        def fail(property_id,values):
            original(property_id,values)
            from sqlalchemy.exc import SQLAlchemyError
            raise SQLAlchemyError('Synthetic save failure')
        with patch.object(lease_soa_debtors,'save',side_effect=fail):
            self.assertEqual(self.post(self.debtor_payload(identity_number='ROLLBACK')).status_code,503)
        self.assertEqual(self.session.execute(text('SELECT * FROM bil_tenant ORDER BY id')).all(),before)

    def test_browser_one_work_area_add_edit_close_and_existing_actions(self):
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
                    page=browser.new_page(extra_http_headers=self.headers)
                    page.route('**/*',lambda route:route.continue_() if route.request.url.startswith(origin+'/') else route.fulfill(status=200,body=''))
                    # Obtain the CSRF/session cookie from a normal request first.
                    page.goto(origin+'/csrf')
                    page.goto(origin+self.path())
                    page.get_by_role('link',name='Debtors',exact=True).click()
                    self.assertEqual(page.locator('#pm-debtors-workspace').count(),1)
                    self.assertEqual(page.locator('#ledger-transactions').count(),0)
                    page.get_by_role('link',name='Add Debtor',exact=True).click()
                    page.wait_for_load_state('load')
                    self.assertEqual(page.request.get(origin+'/static/js/pm_tenant_register.js').status,200)
                    page.locator('[name=party_type]').select_option('juristic_person')
                    page.locator('#tenant-representative').wait_for(state='visible')
                    self.assertTrue(page.locator('#tenant-representative').is_visible())
                    page.locator('[name=party_type]').select_option('natural_person')
                    self.assertFalse(page.locator('#tenant-representative').is_visible())
                    page.locator('[name=legal_name]').fill('Browser Debtor')
                    page.locator('[name=identity_number]').fill('BROWSER-ID')
                    page.locator('[name=address]').fill('Browser Address')
                    self.assertIn('border-slate-300',page.locator('[name=legal_name]').get_attribute('class'))
                    page.get_by_role('button',name='Save Debtor',exact=True).click()
                    row=page.locator('#pm-debtor-register tr').filter(has_text='Browser Debtor')
                    row.get_by_role('link',name='Edit',exact=True).click()
                    self.assertEqual(page.locator('[name=legal_name]').input_value(),'Browser Debtor')
                    page.locator('[name=legal_name]').fill('Browser Amended')
                    page.get_by_role('button',name='Save Debtor',exact=True).click()
                    self.assertIn('Browser Amended',page.locator('#pm-debtor-register').inner_text())
                    page.get_by_role('link',name='Charges',exact=True).click()
                    self.assertEqual(page.locator('#pm-debtors-workspace').count(),0)
                    self.assertEqual(page.locator('form').count(),1)
                    page.get_by_role('link',name='Debtors',exact=True).click()
                    page.get_by_role('link',name='Close',exact=True).click()
                    self.assertEqual(page.locator('#pm-debtors-workspace').count(),0)
                finally:browser.close()
        finally:server.shutdown();thread.join(timeout=5);server.server_close()


if __name__=='__main__':unittest.main()
