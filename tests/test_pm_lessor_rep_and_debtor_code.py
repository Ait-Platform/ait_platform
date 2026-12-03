"""Focused verification for:
1. Lease Hub -> Data Capture -> Parties -> Lessors: Edit Representative button & modal,
   populating lease particulars & signatures without altering registered owners or lessees.
2. Replacing displayed internal Tenant Reference (TR-...) with existing Debtor Code
   (e.g. MAR014 / MIN015) consistently across Lease Hub, Ledger Hub, and SOA while
   preserving internal references and existing debtor codes.
"""
import importlib
import json
import unittest
import uuid
from datetime import date
from decimal import Decimal
from pathlib import Path
from unittest.mock import patch

from flask import render_template
from lxml import html
from sqlalchemy import text

import test_pm_live_refinements_part5 as base_fixture

ROOT = Path(__file__).resolve().parents[1]


class LessorRepresentativeAndDebtorCodeTests(base_fixture.PMLiveRefinementsPart5Tests):
    def setUp(self):
        super().setUp()
        # Wire real View Lease (lease_kit.view) onto billing_bp.lease_live_view
        self.lease_kit = importlib.import_module('app.program_billing.lease_kit')
        self.lease_cert = importlib.import_module('app.program_billing.lease_certificate')
        self.lease_signing = importlib.import_module('app.program_billing.lease_signing')

        self.app._got_first_request = False
        self.app.view_functions['billing_bp.lease_live_view'] = self.lease_preview.view
        # Stub kit PDF/email/addendum URLs referenced by lease_kit_view.html
        for ep, rule in (
            ('billing_bp.lease_kit_pdf', '/billing/leases/property/<int:property_id>/kit.pdf'),
            ('billing_bp.lease_kit_email', '/billing/leases/property/<int:property_id>/kit/email'),
            ('billing_bp.lease_addendum', '/billing/leases/property/<int:property_id>/addendum'),
            ('billing_bp.lease_signed_copy', '/billing/leases/property/<int:property_id>/signed-copy'),
            ('billing_bp.pm_soa_statement', '/manager/tenant_accounts/<int:property_id>/tenant/<int:tenant_id>/statement'),
        ):
            if ep not in self.app.view_functions:
                self.app.add_url_rule(rule, endpoint=ep, view_func=lambda **kw: 'OK', methods=['GET', 'POST'])

    def _seed_tenant_with_debtor_code(self, tid, name, identity, code):
        self.conn.exec_driver_sql(
            'INSERT INTO bil_tenant (id, manager_id, property_id, party_type, name, identity_number, address, email, phone, notes, customer_code) '
            'VALUES (%s, 7, 26, %s, %s, %s, %s, %s, %s, %s, %s)',
            (tid, 'natural_person', name, identity, '10 Main Rd', f'{code.lower()}@example.com', '0821110000',
             f'[AIT Tenant Reference: TR-0000000000000{tid:03d}]', code),
        )
        self.conn.commit()

    def test_edit_lessor_representative_modal_populates_particulars_and_signatures_without_mutating_owners_or_lessees(self):
        self._seed_tenant_with_debtor_code(14, 'Mary Ndlovu', '9001015009081', 'MAR014')

        # 1. Open Parties and select tenant MAR014 first so draft has an active lessee
        page = self.client.get('/billing/leases/property/26/certificate/parties')
        self.assertEqual(page.status_code, 200, page.text)
        tree = html.fromstring(page.data)
        self.assertIsNotNone(tree.get_element_by_id('edit-lessor-representative'))
        self.assertIsNotNone(tree.get_element_by_id('lessor-representative-modal'))
        reg_token = tree.xpath('//input[@name="registration_token"]/@value')[0]

        sel = self.client.post(
            '/billing/leases/property/26/certificate/parties',
            data={
                'action': 'save_tenant_selection',
                'selected_tenant_id': '14',
                'registration_token': reg_token,
            },
            headers={'Accept': 'application/json'},
        )
        self.assertEqual(sel.status_code, 200, sel.text)
        sel_json = sel.get_json()
        draft_id = sel_json['draft_id']
        version = str(sel_json['version'])
        self.assertEqual(sel_json['tenant']['debtor_code'], 'MAR014')
        self.assertEqual(sel_json['tenant']['tenant_reference'], 'TR-0000000000000014')

        owners_before = json.dumps(self.test_owners[26], sort_keys=True)

        # 2. Appoint registered owner 1 via Edit Representative modal (JSON fetch path)
        rep1 = self.client.post(
            f'/billing/leases/property/26/certificate/parties?draft_id={draft_id}',
            data={
                'action': 'save_lessor_representative',
                'draft_id': draft_id,
                'version': version,
                'registration_token': reg_token,
                'lessor_owner_id': '1',
                'lessor_signatory_name': 'A. Nanhoo',
                'lessor_signatory_identity_number': '7001015009081',
                'lessor_signatory_capacity': 'Co-Owner',
            },
            headers={'Accept': 'application/json', 'X-Requested-With': 'fetch'},
        )
        self.assertEqual(rep1.status_code, 200, rep1.text)
        r1_json = rep1.get_json()
        self.assertTrue(r1_json['saved'])
        self.assertEqual(r1_json['representative']['owner_id'], 1)
        self.assertEqual(r1_json['representative']['signatory_name'], 'A. Nanhoo')
        self.assertEqual(r1_json['representative']['signatory_capacity'], 'Co-Owner')
        version = str(r1_json['version'])

        # Verify registered owners & lessee details were NOT changed
        self.assertEqual(json.dumps(self.test_owners[26], sort_keys=True), owners_before)
        saved_items = self.conn.execute(
            text('SELECT items FROM bil_lease_draft WHERE id=:id'), {'id': uuid.UUID(draft_id)}
        ).scalar_one()
        self.assertEqual(saved_items['_parties']['lessees'][0]['legal_name'], 'Mary Ndlovu')
        self.assertEqual(saved_items['_parties']['lessees'][0]['tenant_id'], 14)

        # Verify Certificate particulars, Cover, and Signature sections reflect appointed representative
        vals = self.lease_cert.values(saved_items, {'name': 'Almond', 'address': 'Original address'}, self.test_owners[26], [])
        self.assertEqual(vals['[LESSOR_SIGNATORY_NAME]'], 'A. Nanhoo')
        self.assertEqual(vals['[LESSOR_SIGNATORY_IDENTITY_NUMBER]'], '7001015009081')
        self.assertEqual(vals['[LESSOR_SIGNATORY_CAPACITY]'], 'Co-Owner')

        sig_view = self.client.get(f'/billing/leases/property/26/view?draft_id={draft_id}&component=signature')
        self.assertEqual(sig_view.status_code, 200, sig_view.text)
        self.assertIn('A. Nanhoo', sig_view.text)
        self.assertIn('Co-Owner', sig_view.text)

        # 3. Edit to a manual (non-owner) representative; foreign owner_id rejected
        bad_owner = self.client.post(
            f'/billing/leases/property/26/certificate/parties?draft_id={draft_id}',
            data={
                'action': 'save_lessor_representative',
                'draft_id': draft_id,
                'version': version,
                'registration_token': reg_token,
                'lessor_owner_id': '3',  # belongs to Manager 8's property 28
                'lessor_signatory_name': 'Other Manager Owner',
                'lessor_signatory_identity_number': '8001015009082',
                'lessor_signatory_capacity': 'Owner',
            },
            headers={'Accept': 'application/json', 'X-Requested-With': 'fetch'},
        )
        self.assertEqual(bad_owner.status_code, 400)

        rep2 = self.client.post(
            f'/billing/leases/property/26/certificate/parties?draft_id={draft_id}',
            data={
                'action': 'save_lessor_representative',
                'draft_id': draft_id,
                'version': version,
                'registration_token': reg_token,
                'lessor_owner_id': '',
                'lessor_signatory_name': 'Suresh Patel',
                'lessor_signatory_identity_number': '7505055009088',
                'lessor_signatory_capacity': 'Authorised Representative',
            },
            headers={'Accept': 'application/json', 'X-Requested-With': 'fetch'},
        )
        self.assertEqual(rep2.status_code, 200, rep2.text)
        r2_json = rep2.get_json()
        self.assertIsNone(r2_json['representative']['owner_id'])
        self.assertEqual(r2_json['representative']['signatory_name'], 'Suresh Patel')

        # Re-open Parties and Signature view to confirm updated representative & intact lessee
        reopened = self.client.get(f'/billing/leases/property/26/certificate/parties?draft_id={draft_id}')
        self.assertEqual(reopened.status_code, 200)
        self.assertIn('Suresh Patel', reopened.text)
        self.assertIn('7505055009088', reopened.text)
        self.assertIn('Authorised Representative', reopened.text)
        sig_view2 = self.client.get(f'/billing/leases/property/26/view?draft_id={draft_id}&component=signature')
        self.assertIn('Suresh Patel', sig_view2.text)
        self.assertIn('Authorised Representative', sig_view2.text)

        # 4. Saving Lessee edits afterwards preserves the saved Lessor Representative
        lessee_save = self.client.post(
            f'/billing/leases/property/26/certificate/parties?draft_id={draft_id}',
            data={
                'action': 'save',
                'draft_id': draft_id,
                'version': str(r2_json['version']),
                'registration_token': reg_token,
                'lessor_count': '1',
                'lessee_count': '1',
                'LESSEE_1_PARTY_TYPE': 'natural_person',
                'LESSEE_1_LEGAL_NAME': 'Mary Ndlovu',
                'LESSEE_1_IDENTITY_NUMBER': '9001015009081',
                'LESSEE_1_ADDRESS': '10 Main Rd',
                'LESSEE_1_EMAIL': 'mary@example.com',
                'LESSEE_1_PHONE': '0821110000',
            },
        )
        self.assertEqual(lessee_save.status_code, 302, lessee_save.text)
        after_items = self.conn.execute(
            text('SELECT items FROM bil_lease_draft WHERE id=:id'), {'id': uuid.UUID(draft_id)}
        ).scalar_one()
        self.assertEqual(after_items['_parties']['lessor']['signatory_name'], 'Suresh Patel')
        self.assertEqual(after_items['_parties']['lessor']['signatory_capacity'], 'Authorised Representative')

    def test_debtor_code_displayed_consistently_across_lease_hub_ledger_hub_and_soa_preserving_internal_ref(self):
        self._seed_tenant_with_debtor_code(14, 'Mary Ndlovu', '9001015009081', 'MAR014')
        self._seed_tenant_with_debtor_code(15, 'Mina Naidoo', '8802025009082', 'MIN015')

        # Link MAR014 on Draft 1 via Data Capture -> Parties
        reg_token = str(uuid.uuid4())
        sel = self.client.post(
            '/billing/leases/property/26/certificate/parties',
            data={
                'action': 'save_tenant_selection',
                'selected_tenant_id': '14',
                'registration_token': reg_token,
            },
            headers={'Accept': 'application/json'},
        )
        self.assertEqual(sel.status_code, 200)
        draft_id = sel.get_json()['draft_id']

        # 1. Lease Hub -> Data Capture -> Parties displays Debtor Code MAR014, NOT TR-...
        parties = self.client.get(f'/billing/leases/property/26/certificate/parties?draft_id={draft_id}')
        self.assertEqual(parties.status_code, 200, parties.text)
        ptree = html.fromstring(parties.data)
        ref_box = ptree.get_element_by_id('tenant-payment-reference').text_content().strip()
        self.assertEqual(ref_box, 'Debtor Code: MAR014')
        visible_text = ptree.xpath('string(//div[@class="capture-content"]/*[not(self::script)])')
        self.assertNotIn('TR-0000000000000014', visible_text)
        self.assertNotIn('Tenant Reference:', parties.text)

        # 2. Lease Hub -> View Lease (Cover, Certificate, Signatures) displays Debtor Code MAR014, NOT TR-...
        for comp in ('cover', 'certificate', 'signature'):
            v = self.client.get(f'/billing/leases/property/26/view?draft_id={draft_id}&component={comp}')
            self.assertEqual(v.status_code, 200, v.text)
            self.assertIn('MAR014', v.text)
            self.assertIn('Debtor Code', v.text)
            self.assertNotIn('TR-0000000000000014', v.text)

        # 3. Ledger Hub lists both MAR014 and MIN015 under Debtor Code
        lh = self.client.get('/manager/tenant_accounts?property_id=26&workflow=ledger')
        self.assertEqual(lh.status_code, 200, lh.text)
        self.assertIn('MAR014', lh.text)
        self.assertIn('MIN015', lh.text)
        self.assertNotIn('TR-0000000000000014', lh.text)

        # 4. SOA statement renders Debtor Code MAR014 in Details Section and Direct Payment Reference
        tenants = self.lease_soa.tenants_for(26, manager_id=7)
        mar = next(t for t in tenants if t['id'] == 14)
        self.assertEqual(mar['account_number'], 'MAR014')
        self.assertEqual(mar['customer_code'], 'MAR014')
        self.assertEqual(mar['tenant_reference'], 'TR-0000000000000014')  # internal ref preserved!
        with self.app.test_request_context('/manager/tenant_accounts/26/tenant/14/statement'):
            soa_html = render_template(
                'program_billing/pm_soa_statement.html',
                property={'id': 26, 'name': 'Almond', 'address': 'Original address'},
                tenant=mar,
                statement={
                    'month': '2026-12', 'start': date(2026, 12, 1), 'end': date(2026, 12, 31),
                    'opening': Decimal('0.00'), 'debits': Decimal('0.00'), 'credits': Decimal('0.00'),
                    'closing': Decimal('0.00'), 'entries': [],
                },
                branding_rows=[],
                banking={'account_holder': 'Almond Owners', 'bank_name': 'FNB', 'branch_name': 'Main',
                         'branch_code': '250655', 'account_number': '62001234567', 'account_type': 'cheque'},
                issuer={'name': 'Almond Owners'},
                finalised_record=None, finalised_history=[], finalisation_ready=False,
            )
        self.assertIn('Debtor Code', soa_html)
        self.assertIn('MAR014', soa_html)
        self.assertNotIn('TR-0000000000000014', soa_html)

        # 5. Internal TR-... reference and permanent customer_code remain untouched in bil_tenant
        notes_val, code_val = self.conn.execute(
            text('SELECT notes, customer_code FROM bil_tenant WHERE id=14')
        ).one()
        self.assertIn('TR-0000000000000014', notes_val)
        self.assertEqual(code_val, 'MAR014')

    def test_parties_workspace_two_button_hub_separation_and_unsaved_protection(self):
        self._seed_tenant_with_debtor_code(14, 'Mary Ndlovu', '9001015009081', 'MAR014')

        # Create a draft with tenant MAR014 linked
        sel = self.client.post(
            '/billing/leases/property/26/certificate/parties',
            data={
                'action': 'save_tenant_selection',
                'selected_tenant_id': '14',
                'registration_token': str(uuid.uuid4()),
            },
            headers={'Accept': 'application/json'},
        )
        self.assertEqual(sel.status_code, 200, sel.text)
        draft_id = sel.get_json()['draft_id']
        version = str(sel.get_json()['version'])

        # 1. Opening Parties presents ONLY two top-level buttons: Lessor(s) | Lessee(s); neither opens automatically
        page = self.client.get(f'/billing/leases/property/26/certificate/parties?draft_id={draft_id}')
        self.assertEqual(page.status_code, 200, page.text)
        tree = html.fromstring(page.data)
        selectors = tree.xpath('//div[@aria-label="Parties sections"]/button')
        self.assertEqual([b.text_content().strip() for b in selectors], ['Lessor(s)', 'Lessee(s)'])
        self.assertEqual([b.get('aria-pressed') for b in selectors], ['false', 'false'])
        lessors_panel = tree.get_element_by_id('party-lessors')
        lessees_panel = tree.get_element_by_id('party-lessees')
        self.assertIsNotNone(lessors_panel.get('hidden'))
        self.assertIsNotNone(lessees_panel.get('hidden'))

        # Save and Close retained in workspace header
        ws_header = tree.xpath('//*[@id="capture-workspace"]//div[contains(@class,"capture-workspace-header")]')[0]
        self.assertEqual(ws_header.xpath('./h2/text()'), ['Parties'])
        self.assertEqual([b.text_content().strip() for b in ws_header.xpath('.//button')], ['Save', 'Close'])

        # 2. Lessor(s) panel contains ONLY registered Lessor(s), ID particulars, appointed rep, Edit Representative, warnings; NO Lessee info
        self.assertTrue(lessors_panel.xpath('.//*[@id="display_LESSOR_1_NAME"]'))
        self.assertTrue(lessors_panel.xpath('.//*[@id="display_LESSOR_1_IDENTITY_NUMBER"]'))
        self.assertTrue(lessors_panel.xpath('.//*[@id="lessor-rep-display"]'))
        self.assertTrue(lessors_panel.xpath('.//*[@id="edit-lessor-representative"]'))
        self.assertTrue(lessors_panel.xpath('.//*[@id="lessor-rep-confirm-notice"]'))
        for forbidden_in_lessors in ('tenant-payment-reference', 'party-current-lessees', 'select-tenant', 'add-lessee', 'capture-lessees'):
            self.assertFalse(lessors_panel.xpath(f'.//*[@id="{forbidden_in_lessors}"]'))
        self.assertNotIn('MAR014', lessors_panel.text_content())
        self.assertNotIn('Mary Ndlovu', lessors_panel.text_content())

        # 3. Lessee(s) panel contains ONLY Debtor Code, existing Lessee(s), Select Existing Tenant, Add Lessee; NO Lessor info
        self.assertTrue(lessees_panel.xpath('.//*[@id="tenant-payment-reference"]'))
        self.assertIn('MAR014', lessees_panel.xpath('string(.//*[@id="tenant-payment-reference"])'))
        self.assertTrue(lessees_panel.xpath('.//*[@id="party-current-lessees"]'))
        self.assertTrue(lessees_panel.xpath('.//*[@id="select-tenant"]'))
        self.assertTrue(lessees_panel.xpath('.//*[@id="add-lessee"]'))
        for forbidden_in_lessees in ('display_LESSOR_1_NAME', 'lessor-rep-display', 'edit-lessor-representative', 'lessor-rep-confirm-notice'):
            self.assertFalse(lessees_panel.xpath(f'.//*[@id="{forbidden_in_lessees}"]'))
        self.assertNotIn('A. Nanhoo', lessees_panel.text_content())

        # 4. Save and Continue switching from Lessee(s) -> Lessor(s) saves and redirects to ?party=lessors
        reg_token = tree.xpath('//input[@name="registration_token"]/@value')[0]
        save_switch = self.client.post(
            f'/billing/leases/property/26/certificate/parties?draft_id={draft_id}',
            data={
                'action': 'save',
                'capture_return': 'party',
                'capture_return_party': 'lessors',
                'draft_id': draft_id,
                'version': version,
                'registration_token': reg_token,
                'lessor_count': '1',
                'lessee_count': '1',
                'LESSEE_1_PARTY_TYPE': 'natural_person',
                'LESSEE_1_LEGAL_NAME': 'Mary Ndlovu',
                'LESSEE_1_IDENTITY_NUMBER': '9001015009081',
                'LESSEE_1_ADDRESS': '10 Main Rd',
                'LESSEE_1_EMAIL': 'mary@example.com',
                'LESSEE_1_PHONE': '0821110000',
            },
        )
        self.assertEqual(save_switch.status_code, 302, save_switch.text)
        self.assertIn('party=lessors', save_switch.location)
        after_switch = self.client.get(save_switch.location)
        self.assertEqual(after_switch.status_code, 200)
        sw_tree = html.fromstring(after_switch.data)
        self.assertIsNone(sw_tree.get_element_by_id('party-lessors').get('hidden'))
        self.assertIsNotNone(sw_tree.get_element_by_id('party-lessees').get('hidden'))

        # 5. Interactive headless browser check: switching sections, single-open rule, Edit/Remove, and unsaved protection
        from playwright.sync_api import sync_playwright
        js_src = (ROOT / 'app/static/js/lease_capture.js').read_text(encoding='utf-8')
        css_src = (ROOT / 'app/static/css/lease_capture.css').read_text(encoding='utf-8')
        inline_html = page.text.replace(
            '<script src="/static/js/lease_capture.js?v=20261203-parties-subworkspaces" defer></script>',
            f'<style>{css_src}</style><script>{js_src}</script>',
        )
        with sync_playwright() as pw:
            browser = pw.chromium.launch()
            try:
                bp = browser.new_page(viewport={'width': 1280, 'height': 900})
                bp.set_content(inline_html)
                # Initially neither section open; both buttons visible
                self.assertTrue(bp.locator('#show-lessors').is_visible())
                self.assertTrue(bp.locator('#show-lessees').is_visible())
                self.assertTrue(bp.locator('#party-lessors').is_hidden())
                self.assertTrue(bp.locator('#party-lessees').is_hidden())

                # Click Lessor(s) -> Lessor(s) visible, Lessee(s) hidden, both selector buttons stay visible
                bp.click('#show-lessors')
                self.assertTrue(bp.locator('#party-lessors').is_visible())
                self.assertTrue(bp.locator('#party-lessees').is_hidden())
                self.assertTrue(bp.locator('#show-lessors').is_visible())
                self.assertTrue(bp.locator('#show-lessees').is_visible())

                # Click Lessee(s) -> Lessee(s) visible with Debtor Code + existing Lessee Edit/Remove; Lessor(s) hidden
                bp.click('#show-lessees')
                self.assertTrue(bp.locator('#party-lessees').is_visible())
                self.assertTrue(bp.locator('#party-lessors').is_hidden())
                self.assertIn('MAR014', bp.locator('#tenant-payment-reference').text_content())
                self.assertIn('Mary Ndlovu', bp.locator('#party-current-lessees').text_content())
                self.assertTrue(bp.locator('#party-current-lessees button', has_text='Edit').is_visible())
                self.assertTrue(bp.locator('#party-current-lessees button', has_text='Remove').is_visible())

                # Edit existing Lessee -> make unsaved change -> click Lessor(s) -> unsaved dialog blocks switch
                bp.locator('#party-current-lessees button', has_text='Edit').click()
                bp.fill('#field_LESSEE_1_EMAIL', 'unsaved-change@example.com')
                bp.click('#show-lessors')
                self.assertTrue(bp.locator('#capture-unsaved-dialog').evaluate('el => el.open'))
                self.assertTrue(bp.locator('#party-lessees').is_visible())
                bp.locator('#capture-unsaved-dialog button', has_text='Continue editing').click()
                self.assertFalse(bp.locator('#capture-unsaved-dialog').evaluate('el => el.open'))

                # Clicking Close with unsaved changes ALSO triggers unsaved dialog
                bp.click('#capture-close')
                self.assertTrue(bp.locator('#capture-unsaved-dialog').evaluate('el => el.open'))
            finally:
                browser.close()


if __name__ == '__main__':
    unittest.main()
