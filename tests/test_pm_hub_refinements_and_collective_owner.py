"""Focused verification for PM Hub navigation refinements, Property & Owner workspaces,
Lease Hub simplification, and Collective Owner Name persistence + SOA display."""
import importlib.util
import sys
import types
import unittest
from pathlib import Path
from unittest.mock import patch

from flask import Blueprint, Flask, render_template
from flask_login import LoginManager, UserMixin, login_required
from jinja2 import ChoiceLoader, DictLoader, FileSystemLoader
from lxml import html
from sqlalchemy import text

import test_pm_property_management as prop_fixture
import test_pm_soa_banking as banking_fixture

ROOT = Path(__file__).resolve().parents[1]


class PropertyOwnerAndLeaseHubRefinementTests(unittest.TestCase):
    def setUp(self):
        prop_fixture.PropertyManagementTests.setUp(self)
        # Ensure bil_utilities_capture_audit and ownership tables exist in pg_temp
        self.conn.exec_driver_sql(
            'CREATE TEMP TABLE IF NOT EXISTS bil_utilities_capture_audit ('
            'id serial PRIMARY KEY, property_id integer NOT NULL, kind varchar(20) NOT NULL, '
            'record_id integer NOT NULL, actor_id integer NOT NULL, '
            'before_data json, after_data json, recorded_at timestamptz DEFAULT now())'
        )
        self.conn.exec_driver_sql(
            'CREATE TEMP TABLE IF NOT EXISTS "user" (id integer PRIMARY KEY, is_active integer DEFAULT 1)'
        )
        self.conn.exec_driver_sql('INSERT INTO "user"(id, is_active) VALUES (7, 1), (8, 1) ON CONFLICT DO NOTHING')
        self.conn.exec_driver_sql(
            'CREATE TEMP TABLE IF NOT EXISTS bil_lease ('
            'id serial PRIMARY KEY, property_id integer, start_date date, end_date date, rent_amount numeric)'
        )
        self.conn.exec_driver_sql(
            'INSERT INTO bil_property(id, name, address, manager_id, is_archived) '
            "VALUES (29, 'Cedar Park', '22 Cedar Rd', 7, false) ON CONFLICT DO NOTHING"
        )
        self.conn.commit()

        # Load real lease_management + owner_short_name into isolated test app
        from sqlalchemy.orm import registry
        import sqlalchemy as sa
        reg = registry()

        class User:
            pass

        class Lease:
            pass

        reg.map_imperatively(User, sa.Table('user', reg.metadata, sa.Column('id', sa.Integer, primary_key=True), sa.Column('is_active', sa.Integer)))
        reg.map_imperatively(Lease, sa.Table('bil_lease', reg.metadata, sa.Column('id', sa.Integer, primary_key=True), sa.Column('property_id', sa.Integer), sa.Column('start_date', sa.Date), sa.Column('end_date', sa.Date), sa.Column('rent_amount', sa.Numeric)))

        auth_mod = types.ModuleType('app.models.auth')
        auth_mod.User = User
        sys.modules['app.models.auth'] = auth_mod
        sys.modules['app.models.billing'].BilLease = Lease

        # Replace stubbed lease_management with real module + register its routes on a fresh blueprint
        bp = Blueprint('billing_bp_lease_test', __name__)
        real_routes_bp = sys.modules['app.program_billing.routes'].billing_bp

        self.test_owners = {
            26: [
                {'owner_id': 1, 'name': 'A. Nanhoo'},
                {'owner_id': 2, 'name': 'B. Nanhoo'},
                {'owner_id': 3, 'name': 'C. Nanhoo Trust'},
            ],
            29: [{'owner_id': 4, 'name': 'Solo Owner'}],
        }
        owner_mod = sys.modules['app.program_billing.owner_management']
        p_en = patch.object(owner_mod, 'owners_enabled', return_value=True)
        p_rows = patch.object(owner_mod, 'owner_rows', side_effect=lambda pid: self.test_owners.get(pid, []))
        p_en.start(); self.addCleanup(p_en.stop)
        p_rows.start(); self.addCleanup(p_rows.stop)

        snap_mod = types.ModuleType('app.program_billing.lease_snapshot')
        snap_mod.snapshot_context = lambda pid: {
            'lease_draft': {'id': '11111111-1111-1111-1111-111111111111', 'items': {}},
            'lease_drafts': [
                {'id': '11111111-1111-1111-1111-111111111111'},
                {'id': '22222222-2222-2222-2222-222222222222'},
            ],
            'draft_unavailable': None,
            'draft_token': 'tok-1',
        }
        p_snap = patch.dict(sys.modules, {'app.program_billing.lease_snapshot': snap_mod})
        p_snap.start(); self.addCleanup(p_snap.stop)

        lm_spec = importlib.util.spec_from_file_location('app.program_billing.lease_management', ROOT / 'app/program_billing/lease_management.py')
        lm_mod = importlib.util.module_from_spec(lm_spec)
        # Temporarily point billing_bp to a dummy decorator so we bind manually on self.app
        dummy_bp = types.SimpleNamespace(
            get=lambda *a, **kw: (lambda f: f),
            post=lambda *a, **kw: (lambda f: f),
            after_request=lambda f: f,
        )
        p_bp = patch.object(sys.modules['app.program_billing.routes'], 'billing_bp', dummy_bp)
        p_bp.start()
        try:
            sys.modules['app.program_billing.lease_management'] = lm_mod
            lm_spec.loader.exec_module(lm_mod)
        finally:
            p_bp.stop()
        lm_mod.render_pm_template = render_template

        self.app._got_first_request = False
        self.app.view_functions['billing_bp.pm_lease_management'] = lm_mod.lease_management
        self.app.add_url_rule('/billing/leases', endpoint='billing_bp.pm_lease_management', view_func=lm_mod.lease_management, methods=['GET'])
        self.app.add_url_rule(
            '/billing/leases/property/<int:property_id>/collective-owner-name',
            endpoint='billing_bp.pm_lease_collective_owner_name',
            view_func=lm_mod.save_lease_collective_owner_name,
            methods=['POST'],
        )
        for ep, path in [
            ('billing_bp.lease_certificate_edit', '/billing/leases/property/<int:property_id>/certificate'),
            ('billing_bp.lease_live_view', '/billing/leases/property/<int:property_id>/view'),
            ('billing_bp.lease_draft_create', '/billing/leases/property/<int:property_id>/drafts'),
            ('billing_bp.lease_property_banking', '/billing/leases/property/<int:property_id>/banking'),
            ('billing_bp.lease_addendum', '/billing/leases/property/<int:property_id>/addendum'),
            ('billing_bp.lease_history', '/billing/leases/property/<int:property_id>/history'),
            ('billing_bp.lease_signed_copy', '/billing/leases/property/<int:property_id>/signed-copy'),
            ('billing_bp.owner_edit', '/billing/owners/<int:owner_id>'),
        ]:
            if ep not in self.app.view_functions:
                self.app.add_url_rule(path, endpoint=ep, view_func=lambda **kw: 'ok')

    sign_in = prop_fixture.PropertyManagementTests.sign_in

    def test_property_owner_hub_navigation_and_closed_by_default_workspaces(self):
        # Select property on dashboard first, then open Property & Owner
        self.assertEqual(self.client.get('/billing/dashboard?property_id=26').status_code, 200)
        resp = self.client.get('/billing/property-owner?property_id=26')
        self.assertEqual(resp.status_code, 200, resp.text)
        tree = html.fromstring(resp.data)

        # No repeated horizontal PM nav and no Change Property
        self.assertFalse(tree.xpath('//nav[@aria-label="Property Management"]'))
        self.assertNotIn('Change Property', resp.text)

        # Selected property retained & Back returns directly to 6-tile dashboard with property_id=26
        self.assertIn('Almond', tree.xpath('string(//*[@id="pm-selected-property-banner"])'))
        back_href = tree.xpath('//a[normalize-space()="Back"]/@href')[0]
        self.assertEqual(back_href, '/billing/dashboard?property_id=26')

        # Left: Create Property | Property Register (natural-width); Right: Close (disabled when closed)
        left_btns = [b.text_content().strip() for b in tree.xpath('//*[@id="property-owner-actions"]/div/button')]
        self.assertEqual(left_btns, ['Create Property', 'Property Register'])
        close_btn = tree.get_element_by_id('po-btn-close')
        self.assertEqual(close_btn.text_content().strip(), 'Close')
        self.assertIn('ml-auto', close_btn.get('class', ''))
        self.assertIsNotNone(close_btn.get('disabled'))
        for btn in tree.xpath('//*[@id="property-owner-actions"]//button'):
            self.assertNotIn('flex-1', btn.get('class', ''))

        # Both workspaces closed (hidden) by default
        self.assertIsNotNone(tree.get_element_by_id('po-workspace-create').get('hidden'))
        self.assertIsNotNone(tree.get_element_by_id('po-workspace-register').get('hidden'))

        # Property Register heading, explanatory note, 3-column layout (no Actions / Ledger / Utilities)
        self.assertIn('Property Register', tree.xpath('string(//*[@id="po-workspace-register"])'))
        self.assertNotIn('My Properties', resp.text)
        self.assertIn(
            "Click on a property name, address or owner's name to view or edit the corresponding information.",
            resp.text,
        )
        headers = [th.text_content().strip() for th in tree.xpath('//*[@id="my-properties-table"]/thead/tr/th')]
        self.assertEqual(headers, ['Property', 'Address', 'Owners'])
        self.assertNotIn('Actions', headers)
        self.assertFalse(tree.xpath('//*[@id="my-properties-table"]//a[contains(text(),"Ledger") or contains(text(),"Utilities")]'))
        self.assertFalse(tree.xpath('//*[@id="my-properties-table"]//button[text()="Ledger" or text()="Utilities"]'))
        # Clickable edit links and + Add Owner preserved; Property Portfolio moved to Output
        self.assertTrue(tree.xpath('//*[@id="my-properties-table"]//a[contains(@href,"/billing/property-owner/26/edit")]'))
        self.assertTrue(tree.xpath('//*[@id="my-properties-table"]//button[@data-address-dialog="address-26"]'))
        self.assertNotIn('Property Portfolio', resp.text)
        self.assertIn('+ Add Owner', resp.text)

        # Validation error opens Create Property workspace, keeps Register closed, and enables Close
        bad = self.client.post('/billing/property-owner', data={'property_name': '   '})
        self.assertEqual(bad.status_code, 400)
        bad_tree = html.fromstring(bad.data)
        self.assertIsNone(bad_tree.get_element_by_id('po-workspace-create').get('hidden'))
        self.assertIsNotNone(bad_tree.get_element_by_id('po-workspace-register').get('hidden'))
        self.assertIsNone(bad_tree.get_element_by_id('po-btn-close').get('disabled'))

    def test_lease_hub_simplified_menu_property_details_collective_owner_and_isolation(self):
        # Select property 26 on PM Dashboard, then open Lease Hub without query param (session retention)
        self.assertEqual(self.client.get('/billing/dashboard?property_id=26').status_code, 200)
        resp = self.client.get('/billing/leases')
        self.assertEqual(resp.status_code, 200, resp.text)
        tree = html.fromstring(resp.data)

        # Renamed to Lease Hub; no repeated PM menu; no Change Property; Back retains property_id=26
        self.assertEqual(tree.xpath('//h1/text()'), ['Lease Hub'])
        self.assertFalse(tree.xpath('//nav[@aria-label="Property Management"]'))
        self.assertNotIn('Change Property', resp.text)
        self.assertEqual(tree.xpath('//a[normalize-space()="Back"]/@href'), ['/billing/dashboard?property_id=26'])

        # Right-aligned below Back: Data Capture | View Lease | Close (disabled on clean hub); Create Lease removed
        nav = tree.get_element_by_id('lease-hub-actions')
        self.assertIn('justify-end', nav.get('class', ''))
        nav_actions = [el.text_content().strip() for el in nav.xpath('./*')]
        self.assertEqual(nav_actions, ['Data Capture', 'View Lease', 'Close'])
        close_btn = tree.get_element_by_id('lease-hub-close')
        self.assertEqual(close_btn.text_content().strip(), 'Close')
        self.assertIsNotNone(close_btn.get('disabled'))
        self.assertNotIn('Create Lease', resp.text)
        for removed in ('Bank', 'Addendum', 'Output', 'Signed Copy'):
            self.assertNotIn(removed, nav_actions)

        # Existing drafts section removed from UI even with 2 drafts present
        self.assertNotIn('Existing drafts', resp.text)

        # Property Details: no dropdown, displays property name, address, and all 3 registered owners
        self.assertIn('Property Details', resp.text)
        self.assertNotIn('Select Property', resp.text)
        self.assertFalse(tree.xpath('//select[@id="lease-property"]'))
        details_text = tree.xpath('string(//*[@id="property-details"])')
        for expected in ('Almond', 'Original address', 'A. Nanhoo', 'B. Nanhoo', 'C. Nanhoo Trust'):
            self.assertIn(expected, details_text)

        # No permanently displayed input or Save button inside Property Details
        self.assertFalse(tree.xpath('//*[@id="property-details"]//input[@name="collective_owner_name"]'))
        self.assertFalse(tree.xpath('//*[@id="property-details"]//button[@type="submit"]'))

        # Unset state displays clickable "+ Add Collective Owner Name" trigger; modal holds input/Save/Cancel
        trigger = tree.get_element_by_id('open-collective-owner-modal')
        self.assertEqual(trigger.text_content().strip(), '+ Add Collective Owner Name')
        modal = tree.get_element_by_id('collective-owner-modal')
        self.assertIsNone(modal.get('open'))
        self.assertIn(
            'Enter one short-form name representing all registered owners for use on Statements of Account.',
            modal.text_content(),
        )
        self.assertEqual(tree.get_element_by_id('collective-owner-name').get('value'), '')
        self.assertEqual(tree.get_element_by_id('save-collective-owner-name').text_content().strip(), 'Save')
        self.assertEqual(tree.get_element_by_id('cancel-collective-owner-modal').text_content().strip(), 'Cancel')

        # Save Collective Owner Name -> returns to clean Lease Hub with clickable saved name & modal closed
        save1 = self.client.post(
            '/billing/leases/property/26/collective-owner-name',
            data={'collective_owner_name': 'NANHOO'},
        )
        self.assertEqual(save1.status_code, 302, save1.text)
        reopened = self.client.get('/billing/leases?property_id=26')
        reopened_tree = html.fromstring(reopened.data)
        self.assertEqual(reopened_tree.get_element_by_id('open-collective-owner-modal').text_content().strip(), 'NANHOO')
        self.assertEqual(reopened_tree.get_element_by_id('collective-owner-name').get('value'), 'NANHOO')
        self.assertIsNone(reopened_tree.get_element_by_id('collective-owner-modal').get('open'))
        self.assertFalse(reopened_tree.xpath('//*[@id="property-details"]//input[@name="collective_owner_name"]'))

        # Edit and save updated Collective Owner Name
        save2 = self.client.post(
            '/billing/leases/property/26/collective-owner-name',
            data={'collective_owner_name': 'Nanhoo Properties'},
        )
        self.assertEqual(save2.status_code, 302)
        reopened2 = self.client.get('/billing/leases?property_id=26')
        reopened2_tree = html.fromstring(reopened2.data)
        self.assertEqual(
            reopened2_tree.get_element_by_id('open-collective-owner-modal').text_content().strip(),
            'Nanhoo Properties',
        )
        self.assertEqual(reopened2_tree.get_element_by_id('collective-owner-name').get('value'), 'Nanhoo Properties')

        # Property isolation: Property 29 still shows "+ Add Collective Owner Name"
        p29 = self.client.get('/billing/leases?property_id=29')
        p29_tree = html.fromstring(p29.data)
        self.assertEqual(
            p29_tree.get_element_by_id('open-collective-owner-modal').text_content().strip(),
            '+ Add Collective Owner Name',
        )

        # Manager isolation: Manager 8 cannot save Collective Owner Name on Manager 7's property 26
        self.sign_in(8)
        blocked = self.client.post(
            '/billing/leases/property/26/collective-owner-name',
            data={'collective_owner_name': 'Hijacked Name'},
        )
        self.assertEqual(blocked.status_code, 404)
        self.sign_in(7)
        still_intact = self.client.get('/billing/leases?property_id=26')
        self.assertEqual(
            html.fromstring(still_intact.data).get_element_by_id('open-collective-owner-modal').text_content().strip(),
            'Nanhoo Properties',
        )

    def test_interactive_close_and_collective_owner_modal_browser_behaviour(self):
        from playwright.sync_api import sync_playwright
        self.assertEqual(self.client.get('/billing/dashboard?property_id=26').status_code, 200)
        po_html = self.client.get('/billing/property-owner?property_id=26').get_data(as_text=True)
        lh_html = self.client.get('/billing/leases?property_id=26').get_data(as_text=True)
        with sync_playwright() as runtime:
            browser = runtime.chromium.launch(headless=True)
            try:
                # 1) Property & Owner: Close disabled initially, opens/switches workspaces, Close closes & disables
                page = browser.new_page(viewport={'width': 1280, 'height': 800})
                page.set_content(po_html)
                self.assertTrue(page.locator('#po-btn-close').is_disabled())
                self.assertTrue(page.locator('#po-workspace-create').is_hidden())
                self.assertTrue(page.locator('#po-workspace-register').is_hidden())
                page.click('#po-btn-create')
                self.assertFalse(page.locator('#po-btn-close').is_disabled())
                self.assertTrue(page.locator('#po-workspace-create').is_visible())
                self.assertTrue(page.locator('#po-workspace-register').is_hidden())
                page.click('#po-btn-register')
                self.assertTrue(page.locator('#po-workspace-create').is_hidden())
                self.assertTrue(page.locator('#po-workspace-register').is_visible())
                page.click('#po-btn-close')
                self.assertTrue(page.locator('#po-workspace-create').is_hidden())
                self.assertTrue(page.locator('#po-workspace-register').is_hidden())
                self.assertTrue(page.locator('#po-btn-close').is_disabled())

                # 2) Lease Hub: Close disabled initially; clicking + Add opens modal; Cancel closes without saving
                page2 = browser.new_page(viewport={'width': 1280, 'height': 800})
                page2.set_content(lh_html)
                self.assertTrue(page2.locator('#lease-hub-close').is_disabled())
                self.assertFalse(page2.locator('#collective-owner-modal').evaluate('el => el.open'))
                page2.click('#open-collective-owner-modal')
                self.assertTrue(page2.locator('#collective-owner-modal').evaluate('el => el.open'))
                self.assertFalse(page2.locator('#lease-hub-close').is_disabled())
                page2.fill('#collective-owner-name', 'Unsaved Draft Name')
                page2.click('#cancel-collective-owner-modal')
                self.assertFalse(page2.locator('#collective-owner-modal').evaluate('el => el.open'))
                self.assertTrue(page2.locator('#lease-hub-close').is_disabled())
                self.assertEqual(page2.locator('#collective-owner-name').input_value(), '')
                self.assertTrue(page2.locator('#property-details').is_visible())
            finally:
                browser.close()

    def test_workflow_links_preserved_inside_data_capture_banking_and_view_lease(self):
        with self.app.test_request_context('/'):
            banking_html = render_template(
                'program_billing/lease_capture_banking.html',
                frozen=False,
                bank_reason=None,
                selected_bank='',
                linked_accounts=[],
                saved_bank_snapshot={},
                property={'id': 26, 'name': 'Almond'},
                lease_draft={'id': '11111111-1111-1111-1111-111111111111'},
            )
            self.assertIn('/billing/leases/property/26/banking', banking_html)
            self.assertIn('Manage Banking Register', banking_html)

            view_html = render_template(
                'program_billing/lease_kit_view.html',
                title='View Lease',
                property={'id': 26, 'name': 'Almond'},
                lease_draft={'id': '11111111-1111-1111-1111-111111111111'},
                viewer_only=True,
                kit_view=True,
                capture_url='/billing/leases/property/26/certificate',
                back_url='/billing/leases?property_id=26',
                selected_component='cover',
                selected_documents=[],
                components=[],
                states={'cover': {'available': True}, 'special_conditions': {}},
            )
            for expected_path in ('/addendum', '/history', '/signed-copy'):
                self.assertIn(expected_path, view_html)


class CollectiveOwnerNameOnSOATests(unittest.TestCase):
    select = banking_fixture.BankingSOATests.select

    def setUp(self):
        banking_fixture.BankingSOATests.setUp(self)
        self.session.execute(text(
            'CREATE TEMP TABLE bil_owner_identity('
            'id integer PRIMARY KEY, display_name text, email text, phone text, '
            'residential_address text, postal_address text)'
        ))
        self.session.execute(text(
            'CREATE TEMP TABLE bil_property_ownership('
            'id integer PRIMARY KEY, property_id integer, owner_id integer, '
            'supersedes_id integer, effective_from date, effective_to date)'
        ))
        self.session.execute(text(
            "INSERT INTO bil_owner_identity VALUES "
            "(501, 'A. Nanhoo', 'a@nanhoo.test', '031 555 0001', '12 Coastal Rd', 'PO Box 1'), "
            "(502, 'B. Nanhoo', 'b@nanhoo.test', '031 555 0002', '12 Coastal Rd', 'PO Box 1')"
        ))
        self.session.execute(text(
            "INSERT INTO bil_property_ownership VALUES "
            "(601, 26, 501, NULL, '2020-01-01', NULL), "
            "(602, 26, 502, NULL, '2020-01-01', NULL)"
        ))
        self.session.commit()

    def test_collective_owner_name_reused_on_soa_and_fallback_preserved_when_unset(self):
        from app.program_billing.owner_short_name import save_collective_owner_name

        # 1) Before any collective name is captured: existing SOA behaviour uses registered owner names
        page_before = self.client.get(self.statement_url(), headers=self.headers)
        self.assertEqual(page_before.status_code, 200, page_before.text)
        self.assertIn('A. Nanhoo / B. Nanhoo', page_before.text)

        # 2) Save manual Collective Owner Name -> SOA header and "In Account with" use it;
        # full registered legal owner records remain untouched
        save_collective_owner_name(26, 'Nanhoo Family', self.session, 7)
        self.session.commit()

        page_with = self.client.get(self.statement_url(), headers=self.headers)
        self.assertEqual(page_with.status_code, 200, page_with.text)
        self.assertIn('NANHOO FAMILY', page_with.text)
        self.assertIn('<td>Nanhoo Family</td>', page_with.text)
        legal_names = [r[0] for r in self.session.execute(text('SELECT display_name FROM bil_owner_identity ORDER BY id')).all()]
        self.assertEqual(legal_names, ['A. Nanhoo', 'B. Nanhoo'])

        # 3) Clearing Collective Owner Name reverts cleanly to existing SOA behaviour
        save_collective_owner_name(26, '', self.session, 7)
        self.session.commit()

        page_cleared = self.client.get(self.statement_url(), headers=self.headers)
        self.assertEqual(page_cleared.status_code, 200, page_cleared.text)
        self.assertIn('A. Nanhoo / B. Nanhoo', page_cleared.text)


if __name__ == '__main__':
    unittest.main()
