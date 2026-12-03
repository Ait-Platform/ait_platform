"""Focused verification for PM live-verification refinements:
1. PM Dashboard six-tile swap (Utilities Hub & Ledger Hub).
2. Lease Hub right-aligned Data Capture / View Lease below Back, Create Lease removed.
3. Property-specific Unit Register (add/edit/duplicate check/select/whole-property/isolation).
4. Data Capture Commencement Date picker (<input type="date">) + expiry & renewal calculations.
5. Ledger Hub heading, trimmed navigation, Back retention, and empty amber notification.
6. Tenant registration from Lease Data Capture -> Ledger Hub visibility before finalisation,
   incomplete particulars protection, multi-unit multi-tenant isolation, duplicate prevention.
7. Property Portfolio moved out of Property & Owner into Output (Preview, PDF, Email, isolation, free).
"""
import importlib
import json
import sys
import types
import unittest
import uuid
from datetime import datetime, timezone
from pathlib import Path
from unittest.mock import patch

from flask import Blueprint, Flask, render_template, request
from flask_login import LoginManager, UserMixin, login_required
from jinja2 import ChoiceLoader, DictLoader, FileSystemLoader
from lxml import html
from sqlalchemy import text

import test_pm_property_management as prop_fixture

ROOT = Path(__file__).resolve().parents[1]


class PMLiveRefinementsPart5Tests(unittest.TestCase):
    sign_in = prop_fixture.PropertyManagementTests.sign_in
    tearDown = prop_fixture.PropertyManagementTests.tearDown

    def setUp(self):
        prop_fixture.PropertyManagementTests.setUp(self)
        # Provision TEMP PostgreSQL tables needed across PM hubs, Unit Register, Lease Draft,
        # Tenant Register, Ledger Hub, and Output (all strictly inside pg_temp on ait_local_db).
        self.conn.exec_driver_sql(
            'CREATE TEMP TABLE IF NOT EXISTS "user" (id integer PRIMARY KEY, is_active integer DEFAULT 1, '
            "name varchar(120) DEFAULT 'Manager', email varchar(255) DEFAULT 'mgr@example.com')"
        )
        self.conn.exec_driver_sql(
            'INSERT INTO "user"(id, is_active, name, email) VALUES '
            "(7, 1, 'Manager Seven', 'mgr7@example.com'), "
            "(8, 1, 'Manager Eight', 'mgr8@example.com') ON CONFLICT DO NOTHING"
        )
        self.conn.exec_driver_sql(
            'CREATE TEMP TABLE IF NOT EXISTS bil_utilities_capture_audit ('
            'id serial PRIMARY KEY, property_id integer NOT NULL, kind varchar(20) NOT NULL, '
            'record_id integer NOT NULL, actor_id integer NOT NULL, '
            'before_data json, after_data json, recorded_at timestamptz DEFAULT now())'
        )
        self.conn.exec_driver_sql(
            'CREATE TEMP TABLE IF NOT EXISTS bil_sectional_unit ('
            'id serial PRIMARY KEY, name varchar(120) NOT NULL, property_id integer)'
        )
        self.conn.exec_driver_sql(
            'CREATE TEMP TABLE IF NOT EXISTS bil_tenant ('
            'id serial PRIMARY KEY, name varchar(200) NOT NULL, manager_id integer, '
            'party_type varchar(32), identity_number varchar(80), property_id integer, '
            'sectional_unit_id integer, email varchar(255), phone varchar(50), '
            'address varchar(500), notes text, rent_includes_metro integer DEFAULT 0, '
            'email_statements boolean DEFAULT false, is_active boolean DEFAULT true, '
            'customer_code varchar(32), pm_archived_at timestamptz, pm_test_origin json, '
            'pm_lifecycle_history json, bank_detail_id integer)'
        )
        self.conn.exec_driver_sql(
            "CREATE UNIQUE INDEX IF NOT EXISTS uq_pm_tenant_register_identity_tmp ON bil_tenant "
            "(manager_id, party_type, lower(replace(identity_number, ' ', '')))"
        )
        self.conn.exec_driver_sql(
            'CREATE TEMP TABLE IF NOT EXISTS bil_tenant_identity ('
            'id serial PRIMARY KEY, tenant_id integer NOT NULL UNIQUE, manager_id integer NOT NULL, '
            'legal_name varchar(200) NOT NULL, identity_number varchar(80) NOT NULL, '
            'email varchar(255) NOT NULL, phone varchar(50) NOT NULL)'
        )
        self.conn.exec_driver_sql(
            'CREATE TEMP TABLE IF NOT EXISTS bil_lease ('
            'id serial PRIMARY KEY, tenant_id integer, property_id integer, '
            'start_date text, end_date text, rent_amount numeric)'
        )
        self.conn.exec_driver_sql(
            'CREATE TEMP TABLE IF NOT EXISTS bil_tenant_ledger ('
            'id serial PRIMARY KEY, tenant_id integer NOT NULL, txn_date timestamptz, '
            'month varchar(7), description varchar(255), kind varchar(50), '
            'amount numeric(10,2), ref varchar(255))'
        )
        self.conn.exec_driver_sql(
            'CREATE TEMP TABLE IF NOT EXISTS bil_lease_draft ('
            'id uuid PRIMARY KEY, property_id integer NOT NULL, manager_id integer NOT NULL, '
            'registration_token uuid NOT NULL, source_version varchar(80) NOT NULL, '
            "items jsonb NOT NULL DEFAULT '{}'::jsonb, version integer NOT NULL DEFAULT 1, "
            "status varchar(32) NOT NULL DEFAULT 'draft', "
            'created_at timestamptz DEFAULT now(), updated_at timestamptz DEFAULT now(), '
            'UNIQUE (manager_id, registration_token))'
        )
        self.conn.exec_driver_sql(
            'CREATE TEMP TABLE IF NOT EXISTS bil_lease_document ('
            'id uuid PRIMARY KEY, draft_id uuid NOT NULL, property_id integer NOT NULL, '
            'manager_id integer NOT NULL, item_key varchar(80), state varchar(32), '
            'storage_key text, sha256 varchar(64), size_bytes integer, filename varchar(255), '
            'mime_type varchar(120), created_at timestamptz DEFAULT now(), verified_at timestamptz)'
        )
        self.conn.exec_driver_sql(
            'CREATE TEMP TABLE IF NOT EXISTS alembic_version (version_num varchar(64) PRIMARY KEY)'
        )
        self.conn.exec_driver_sql(
            "INSERT INTO alembic_version(version_num) VALUES ('pm_lease_001') ON CONFLICT DO NOTHING"
        )
        self.conn.exec_driver_sql(
            'CREATE TEMP TABLE IF NOT EXISTS bil_muni_account ('
            'id serial PRIMARY KEY, property_id integer NOT NULL, account_number varchar(100) NOT NULL)'
        )
        self.conn.exec_driver_sql(
            'CREATE TEMP TABLE IF NOT EXISTS bil_meter ('
            'id serial PRIMARY KEY, property_id integer NOT NULL, meter_number varchar(50) NOT NULL, '
            "utility_type varchar(50) NOT NULL DEFAULT 'water', parent_meter_id integer)"
        )
        self.conn.exec_driver_sql(
            'CREATE TEMP TABLE IF NOT EXISTS bil_meter_reading ('
            'id serial PRIMARY KEY, meter_id integer NOT NULL, reading_date date NOT NULL, '
            'reading_value numeric NOT NULL)'
        )
        self.conn.exec_driver_sql(
            'CREATE TEMP TABLE IF NOT EXISTS bil_municipal_statement ('
            'id serial PRIMARY KEY, account_id integer NOT NULL, period varchar(7) NOT NULL, '
            'statement_date date NOT NULL, arrears numeric, balance numeric, due numeric, '
            'due_date date, version integer DEFAULT 1)'
        )
        # Second active property for Manager 7 (plus Manager 8's existing property 28 from fixture)
        self.conn.exec_driver_sql(
            "INSERT INTO bil_property(id, name, address, manager_id, is_archived) "
            "VALUES (29, 'Cedar Park', '22 Cedar Rd', 7, false) ON CONFLICT DO NOTHING"
        )
        self.conn.commit()

        # Map User & BilLease cleanly on the test session
        from sqlalchemy.orm import registry
        import sqlalchemy as sa
        reg = registry()

        class User:
            pass

        class Lease:
            pass

        reg.map_imperatively(
            User,
            sa.Table('user', reg.metadata, sa.Column('id', sa.Integer, primary_key=True), sa.Column('is_active', sa.Integer)),
        )
        reg.map_imperatively(
            Lease,
            sa.Table(
                'bil_lease', reg.metadata,
                sa.Column('id', sa.Integer, primary_key=True),
                sa.Column('tenant_id', sa.Integer),
                sa.Column('property_id', sa.Integer),
                sa.Column('start_date', sa.Text),
                sa.Column('end_date', sa.Text),
                sa.Column('rent_amount', sa.Numeric),
            ),
        )
        auth_mod = types.ModuleType('app.models.auth')
        auth_mod.User = User
        sys.modules['app.models.auth'] = auth_mod
        sys.modules['app.models.billing'].BilLease = Lease

        # Set up stub owners so Property Details and Portfolio render cleanly
        owner_mod = sys.modules['app.program_billing.owner_management']
        self.test_owners = {
            26: [{'owner_id': 1, 'name': 'A. Nanhoo', 'type': 'Individual', 'active': True, 'current_assignment': True,
                  'identity_number': '7001015009081', 'email': 'a@example.com', 'phone': '0821112222',
                  'residential_address': '10 Oak Ave', 'postal_address': 'PO Box 1', 'ownership_percentage': 100,
                  'effective_from': '2025-01-01', 'effective_to': None, 'created_at': '2025-01-01',
                  'assignment_id': 10, 'supersedes_id': None, 'owner_identity_snapshot': {}}],
            29: [{'owner_id': 2, 'name': 'Cedar Holdings', 'type': 'Company', 'active': True, 'current_assignment': True,
                  'identity_number': '2020/123456/07', 'email': 'cedar@example.com', 'phone': '0823334444',
                  'residential_address': '22 Cedar Rd', 'postal_address': None, 'ownership_percentage': 100,
                  'effective_from': '2025-01-01', 'effective_to': None, 'created_at': '2025-01-01',
                  'assignment_id': 11, 'supersedes_id': None, 'owner_identity_snapshot': {}}],
            28: [{'owner_id': 3, 'name': 'Other Manager Owner', 'type': 'Individual', 'active': True, 'current_assignment': True,
                  'identity_number': '8001015009082', 'email': 'other@example.com', 'phone': '0829999999',
                  'residential_address': '99 Secret St', 'postal_address': None, 'ownership_percentage': 100,
                  'effective_from': '2025-01-01', 'effective_to': None, 'created_at': '2025-01-01',
                  'assignment_id': 12, 'supersedes_id': None, 'owner_identity_snapshot': {}}],
        }
        p_en = patch.object(owner_mod, 'owners_enabled', return_value=True)
        p_rows = patch.object(owner_mod, 'owner_rows', side_effect=lambda pid, **kw: self.test_owners.get(pid, []))
        p_en.start(); self.addCleanup(p_en.stop)
        p_rows.start(); self.addCleanup(p_rows.stop)

        # Reload real PM modules against the isolated test app/db
        for mod_name in (
            'app.program_billing.lease_management',
            'app.program_billing.property_units',
            'app.program_billing.tenant_register',
            'app.program_billing.lease_soa',
            'app.program_billing.lease_snapshot',
            'app.program_billing.lease_workflow',
            'app.program_billing.lease_certificate_view',
            'app.program_billing.lease_preview',
            'app.program_billing.utilities_output_reports',
            'app.program_billing.utilities_output',
        ):
            sys.modules.pop(mod_name, None)

        # Ensure routes.billing_bp is a fresh Blueprint we can register on self.app
        self.real_bp = Blueprint('billing_bp_live_part5', __name__)
        sys.modules['app.program_billing.routes'].billing_bp = self.real_bp

        self.lease_mgmt = importlib.import_module('app.program_billing.lease_management')
        self.property_units = importlib.import_module('app.program_billing.property_units')
        self.tenant_register = importlib.import_module('app.program_billing.tenant_register')
        self.lease_soa = importlib.import_module('app.program_billing.lease_soa')
        self.lease_snapshot = importlib.import_module('app.program_billing.lease_snapshot')
        self.lease_workflow = importlib.import_module('app.program_billing.lease_workflow')
        self.lease_cert_view = importlib.import_module('app.program_billing.lease_certificate_view')
        self.lease_preview = importlib.import_module('app.program_billing.lease_preview')
        self.output_reports = importlib.import_module('app.program_billing.utilities_output_reports')
        self.output_mod = importlib.import_module('app.program_billing.utilities_output')

        # Patch owners_for in lease_workflow and pin_new in lease_core_master (isolated fixture has no R2)
        p_wf_owners = patch.object(self.lease_workflow, 'owners_for', side_effect=lambda pid: self.test_owners.get(pid, []))
        p_wf_owners.start(); self.addCleanup(p_wf_owners.stop)
        core_master = importlib.import_module('app.program_billing.lease_core_master')
        p_pin = patch.object(core_master, 'pin_new', side_effect=lambda items: items)
        p_pin.start(); self.addCleanup(p_pin.stop)

        # Provide app.utils.mailer stub in isolated fixture for Output email test
        utils_pkg = types.ModuleType('app.utils')
        mailer_mod = types.ModuleType('app.utils.mailer')
        mailer_mod.send_pdf_email = lambda *a, **kw: True
        mailer_mod.send_standard_report_email = lambda *a, **kw: True
        p_utils = patch.dict(sys.modules, {'app.utils': utils_pkg, 'app.utils.mailer': mailer_mod})
        p_utils.start(); self.addCleanup(p_utils.stop)

        # Register the real endpoints onto self.app under billing_bp.* names
        self.app._got_first_request = False
        self.app.config['MAIL_SUPPRESS_SEND'] = False

        def bind(rule, endpoint, view_func, methods=('GET',)):
            if endpoint in self.app.view_functions:
                self.app.view_functions.pop(endpoint, None)
                self.app.url_map._rules[:] = [r for r in self.app.url_map._rules if r.endpoint != endpoint]
                self.app.url_map._rules_by_endpoint.pop(endpoint, None)
                self.app.url_map._remap = True
            self.app.add_url_rule(rule, endpoint=endpoint, view_func=view_func, methods=list(methods))

        # Lease Hub + Collective Owner + Data Capture + Units + View Lease
        bind('/billing/leases', 'billing_bp.pm_lease_management', self.lease_mgmt.lease_management, ('GET',))
        bind('/billing/leases/property/<int:property_id>/collective-owner-name', 'billing_bp.pm_lease_collective_owner_name', self.lease_mgmt.save_lease_collective_owner_name, ('POST',))
        bind('/billing/leases/property/<int:property_id>/drafts', 'billing_bp.lease_draft_create', self.lease_snapshot.create_draft, ('POST',))
        bind('/billing/leases/property/<int:property_id>/certificate', 'billing_bp.lease_certificate_edit', self.lease_preview.certificate_edit, ('GET',))
        bind('/billing/leases/property/<int:property_id>/certificate/<section_key>', 'billing_bp.lease_capture_section', self.lease_preview.capture_section, ('GET', 'POST'))
        bind('/billing/leases/property/<int:property_id>/units', 'billing_bp.lease_property_units', self.lease_preview.property_units_endpoint, ('GET', 'POST'))
        bind('/billing/leases/property/<int:property_id>/view', 'billing_bp.lease_live_view', lambda property_id: 'View Lease', ('GET',))
        bind('/billing/leases/property/<int:property_id>/history', 'billing_bp.lease_history', lambda property_id: 'Lease History', ('GET', 'POST'))

        # Real tenant_accounts (Ledger Hub) using real lease_soa.tenants_for + tenant_accounts.html
        BilProperty = sys.modules['app.models.billing'].BilProperty
        db_proxy = sys.modules['app.extensions'].db

        def real_tenant_accounts():
            from flask import abort, redirect, url_for
            from flask_login import current_user
            properties = (
                db_proxy.session.query(BilProperty.id, BilProperty.name)
                .filter(BilProperty.manager_id == current_user.id, BilProperty.is_archived == False)
                .order_by(BilProperty.name, BilProperty.id)
                .all()
            )
            selected_id = request.args.get('property_id', type=int)
            if request.args.get('property_id') and selected_id is None:
                abort(400)
            selected_property = next((prop for prop in properties if prop.id == selected_id), None)
            if selected_id is not None and selected_property is None:
                abort(404)
            if selected_property is not None:
                from app.program_billing.pm_property_context import remember_selected_property
                remember_selected_property(selected_property.id, user_id=current_user.id)
            ledger_workflow = request.args.get('workflow') == 'ledger'
            if ledger_workflow and len(request.args.getlist('property_id')) > 1:
                abort(400)
            if ledger_workflow and selected_property is None:
                return redirect(url_for('billing_bp.learner_dashboard', workflow='ledger'))
            tenants = self.lease_soa.tenants_for(selected_id) if selected_property else []
            active_tenants = [t for t in tenants if not t['archived']]
            if ledger_workflow:
                if len(active_tenants) == 1:
                    return redirect(url_for('billing_bp.pm_soa_ledger', property_id=selected_id, tenant_id=active_tenants[0]['id']))
                if not active_tenants and tenants:
                    return redirect(url_for('billing_bp.pm_soa_ledger', property_id=selected_id, tenant_id=tenants[0]['id'], debtors='1'))
                tenants = active_tenants
            return render_template(
                'program_billing/tenant_accounts.html',
                tenants=tenants,
                properties=properties,
                selected_property=selected_property,
                ledger_workflow=ledger_workflow,
            )

        bind('/manager/tenant_accounts', 'billing_bp.tenant_accounts', login_required(real_tenant_accounts), ('GET',))
        bind('/manager/tenant_accounts/<int:property_id>/tenant/<int:tenant_id>/ledger', 'billing_bp.pm_soa_ledger', login_required(lambda property_id, tenant_id: f'LEDGER:{property_id}:{tenant_id}'), ('GET',))
        bind('/manager/tenant_accounts/<int:property_id>/branding', 'billing_bp.pm_soa_branding', login_required(lambda property_id: f'BRANDING:{property_id}'), ('GET',))

        # Real Utilities Output route
        def real_utilities_output(property_id):
            return self.output_mod.page(property_id)

        bind('/billing/utilities/<int:property_id>/output', 'billing_bp.utilities_output', login_required(real_utilities_output), ('GET', 'POST'))
        bind('/billing/directories/<int:property_id>', 'billing_bp.directory_register', login_required(lambda property_id: 'DIRS'), ('GET',))

        # Ensure Jinja loader resolves repo templates + minimal layout stub with UTF-8 charset
        self.app.jinja_loader = ChoiceLoader([
            DictLoader({
                'layout.html': '<!doctype html><html><head><meta charset="utf-8"></head><body>{% block content %}{% endblock %}</body></html>',
                'partials/flash_messages.html': '',
                'program_billing/pm_soa_rent_reminders.html': '',
                'program_billing/owner_assignment_preview.html': '',
            }),
            FileSystemLoader(str(ROOT / 'templates')),
        ])
        self.sign_in(7)

    # 1. PM Dashboard tile swap & 2. Lease Hub placement & Create Lease removal
    def test_dashboard_tile_order_and_lease_hub_layout(self):
        dash = self.client.get('/billing/dashboard?property_id=26')
        self.assertEqual(dash.status_code, 200, dash.text)
        tree = html.fromstring(dash.data)
        tiles = [t.text_content().strip() for t in tree.xpath('//*[@id="pm-hub-tiles"]/a/div/div[1]')]
        self.assertEqual(
            tiles,
            ['Property & Owner', 'Lease Hub', 'Utilities Hub', 'Ledger Hub', 'Output', 'Wallet & Tokens'],
        )

        # Lease Hub with no draft: Create Lease & Close removed; Data Capture & View Lease right-aligned below Back
        hub = self.client.get('/billing/leases?property_id=26')
        self.assertEqual(hub.status_code, 200, hub.text)
        hub_tree = html.fromstring(hub.data)
        self.assertNotIn('Create Lease', hub.text)
        nav = hub_tree.get_element_by_id('lease-hub-actions')
        self.assertIn('justify-end', nav.get('class', ''))
        self.assertEqual([el.text_content().strip() for el in nav.xpath('./*')], ['Data Capture', 'View Lease'])
        self.assertFalse(hub_tree.xpath('//*[@id="lease-hub-close"]'))
        self.assertEqual(hub_tree.xpath('//a[normalize-space()="Back"]/@href'), ['/billing/dashboard?property_id=26'])
        self.assertIsNotNone(hub_tree.get_element_by_id('open-collective-owner-modal'))

        # Lease Data Capture layout: bold Property heading, View Lease + Back, 7 permanent coloured buttons,
        # distinct workspace below menu with heading left and Save + Close right, collapse & save-and-close flow
        cap = self.client.get('/billing/leases/property/26/certificate/financial')
        self.assertEqual(cap.status_code, 200, cap.text)
        cap_tree = html.fromstring(cap.data)
        prop_heading = cap_tree.get_element_by_id('capture-property-heading')
        self.assertEqual(prop_heading.text_content().strip(), 'Property: Almond')
        self.assertIn('capture-property-heading', prop_heading.get('class', ''))
        tabs = cap_tree.xpath('//nav[@aria-label="Data Capture sections"]/a/@data-capture-section')
        self.assertEqual(tabs, ['parties', 'premises', 'period', 'financial', 'banking', 'additional', 'signing'])
        self.assertEqual(cap_tree.xpath('//nav[@aria-label="Data Capture sections"]/a[@aria-current="page"]/@data-capture-section'), ['financial'])
        ws = cap_tree.get_element_by_id('capture-workspace')
        self.assertIsNone(ws.get('hidden'))
        ws_header = ws.xpath('.//div[contains(@class,"capture-workspace-header")]')[0]
        self.assertEqual(ws_header.xpath('./h2/text()'), ['Financial'])
        self.assertEqual([b.text_content().strip() for b in ws_header.xpath('.//button')], ['Save', 'Close'])
        self.assertEqual(cap_tree.xpath('//a[normalize-space()="View Lease"]/@data-capture-return'), ['view'])
        self.assertTrue(cap_tree.xpath('//a[normalize-space()="Back"]/@data-capture-back'))

        # Closing collapses workspace while keeping property heading and all 7 permanent buttons visible
        closed = self.client.get('/billing/leases/property/26/certificate/financial?closed=1')
        self.assertEqual(closed.status_code, 200, closed.text)
        closed_tree = html.fromstring(closed.data)
        self.assertEqual(closed_tree.get_element_by_id('capture-property-heading').text_content().strip(), 'Property: Almond')
        self.assertEqual(len(closed_tree.xpath('//nav[@aria-label="Data Capture sections"]/a')), 7)
        self.assertEqual(closed_tree.xpath('//nav[@aria-label="Data Capture sections"]/a[@aria-current="page"]'), [])
        self.assertIsNotNone(closed_tree.get_element_by_id('capture-workspace').get('hidden'))

        # Saving with capture_return=close saves particulars and redirects to collapsed workspace (?closed=1)
        reg_token = cap_tree.xpath('//input[@name="registration_token"]/@value')[0]
        saved_close = self.client.post(
            '/billing/leases/property/26/certificate/financial',
            data={
                'action': 'save',
                'capture_return': 'close',
                'registration_token': reg_token,
                'lessor_count': '1',
                'lessee_count': '1',
                'MONTHLY_RENT': '9500.00',
            },
        )
        self.assertEqual(saved_close.status_code, 302, saved_close.text)
        self.assertIn('closed=1', saved_close.location)

    # 3. Unit Register (add, duplicate prevention, edit, select, whole property, legacy preservation, isolation)
    def test_unit_register_crud_selection_whole_property_and_isolation(self):
        # Add two units to property 26 via JSON fetch endpoint
        r1 = self.client.post(
            '/billing/leases/property/26/units',
            data={'unit_identifier': 'D1', 'unit_description': 'North Room'},
            headers={'Accept': 'application/json', 'X-Requested-With': 'fetch'},
        )
        self.assertEqual(r1.status_code, 200, r1.text)
        u1 = r1.get_json()['unit']
        self.assertEqual(u1['identifier'], 'D1')
        self.assertEqual(u1['description'], 'North Room')

        r2 = self.client.post(
            '/billing/leases/property/26/units',
            data={'unit_identifier': 'D2', 'unit_description': ''},
            headers={'Accept': 'application/json', 'X-Requested-With': 'fetch'},
        )
        self.assertEqual(r2.status_code, 200)
        u2 = r2.get_json()['unit']

        # Duplicate identifier within same property (case-insensitive) rejected
        dup = self.client.post(
            '/billing/leases/property/26/units',
            data={'unit_identifier': 'd1', 'unit_description': 'Duplicate'},
            headers={'Accept': 'application/json', 'X-Requested-With': 'fetch'},
        )
        self.assertEqual(dup.status_code, 400)
        self.assertIn('already registered', dup.get_json()['error'])

        # Same identifier in a DIFFERENT property (29) is allowed and isolated
        other_prop = self.client.post(
            '/billing/leases/property/29/units',
            data={'unit_identifier': 'D1', 'unit_description': 'Cedar Suite 1'},
            headers={'Accept': 'application/json', 'X-Requested-With': 'fetch'},
        )
        self.assertEqual(other_prop.status_code, 200)
        u_other = other_prop.get_json()['unit']

        # Edit existing unit on property 26
        edit_r = self.client.post(
            '/billing/leases/property/26/units',
            data={'unit_id': str(u1['unit_id']), 'unit_identifier': 'D1', 'unit_description': 'North Room Renovated'},
            headers={'Accept': 'application/json', 'X-Requested-With': 'fetch'},
        )
        self.assertEqual(edit_r.status_code, 200)
        self.assertEqual(edit_r.get_json()['unit']['description'], 'North Room Renovated')

        # Cross-manager isolation: Manager 8 cannot read or add units on property 26
        self.sign_in(8)
        self.assertEqual(
            self.client.get('/billing/leases/property/26/units', headers={'Accept': 'application/json'}).status_code,
            404,
        )
        self.assertEqual(
            self.client.post(
                '/billing/leases/property/26/units',
                data={'unit_identifier': 'HACK'},
                headers={'Accept': 'application/json'},
            ).status_code,
            404,
        )
        self.sign_in(7)

        # Open Premises capture section for property 26: shows registered units + Unit Register trigger
        prem_get = self.client.get('/billing/leases/property/26/certificate/premises')
        self.assertEqual(prem_get.status_code, 200, prem_get.text)
        prem_tree = html.fromstring(prem_get.data)
        self.assertIsNotNone(prem_tree.get_element_by_id('open-unit-register-modal'))
        opts = [o.text_content().strip() for o in prem_tree.xpath('//select[@id="premises-unit-select"]/option')]
        self.assertEqual(opts, ['Whole property (no specific unit)', 'D1 — North Room Renovated', 'D2'])

        # Save Premises selecting unit D1
        reg_token = prem_tree.xpath('//input[@name="registration_token"]/@value')[0]
        save_u1 = self.client.post(
            '/billing/leases/property/26/certificate/premises',
            data={
                'action': 'save',
                'registration_token': reg_token,
                'lessor_count': '1',
                'lessee_count': '1',
                'premises_unit_submitted': '1',
                'registered_unit_id': str(u1['unit_id']),
                'PROPERTY_NAME': 'Almond',
                'PROPERTY_ADDRESS': 'Original address',
                'LEASED_PORTION_DESCRIPTION': 'D1 — North Room Renovated',
            },
        )
        self.assertEqual(save_u1.status_code, 302, save_u1.text)
        draft_id = save_u1.location.split('draft_id=')[1].split('&')[0]
        saved_items = self.conn.execute(
            text('SELECT items FROM bil_lease_draft WHERE id=:id'), {'id': uuid.UUID(draft_id)}
        ).scalar_one()
        self.assertEqual(saved_items['_premises']['unit_id'], u1['unit_id'])
        self.assertEqual(saved_items['_premises']['unit_identifier'], 'D1')
        self.assertEqual(saved_items['_premises']['leased_portion_description'], 'D1 — North Room Renovated')

        # Whole-property lease on property 29 works without registering/selecting any unit
        prem_29 = self.client.get('/billing/leases/property/29/certificate/premises')
        reg_token_29 = html.fromstring(prem_29.data).xpath('//input[@name="registration_token"]/@value')[0]
        save_whole = self.client.post(
            '/billing/leases/property/29/certificate/premises',
            data={
                'action': 'save',
                'registration_token': reg_token_29,
                'lessor_count': '1',
                'lessee_count': '1',
                'premises_unit_submitted': '1',
                'registered_unit_id': '',
                'PROPERTY_NAME': 'Cedar Park',
                'PROPERTY_ADDRESS': '22 Cedar Rd',
                'LEASED_PORTION_DESCRIPTION': '',
            },
        )
        self.assertEqual(save_whole.status_code, 302)
        d29_id = save_whole.location.split('draft_id=')[1].split('&')[0]
        d29_items = self.conn.execute(
            text('SELECT items FROM bil_lease_draft WHERE id=:id'), {'id': uuid.UUID(d29_id)}
        ).scalar_one()
        self.assertNotIn('unit_id', d29_items['_premises'])
        self.assertEqual(d29_items['_premises'].get('lease_scope'), 'whole_property')

        # Selecting a non-existent unit ID on property 26 is rejected
        bad_unit = self.client.post(
            f'/billing/leases/property/26/certificate/premises?draft_id={draft_id}',
            data={
                'action': 'save',
                'draft_id': draft_id,
                'version': '1',
                'registration_token': reg_token,
                'lessor_count': '1',
                'lessee_count': '1',
                'premises_unit_submitted': '1',
                'registered_unit_id': '9999',
                'PROPERTY_NAME': 'Almond',
                'PROPERTY_ADDRESS': 'Original address',
                'LEASED_PORTION_DESCRIPTION': '',
            },
        )
        self.assertEqual(bad_unit.status_code, 400)
        self.assertIn('registered unit belonging to this property', bad_unit.text)

    # 4. Commencement Date picker (<input type="date">) & existing expiry/renewal calculations
    def test_commencement_date_picker_preserves_saved_date_and_calculations(self):
        period_get = self.client.get('/billing/leases/property/26/certificate/period')
        self.assertEqual(period_get.status_code, 200, period_get.text)
        tree = html.fromstring(period_get.data)
        comm_inputs = tree.xpath('//input[@id="field_COMMENCEMENT_DATE" and @type="date" and @name="COMMENCEMENT_DATE"]')
        self.assertEqual(len(comm_inputs), 1)
        self.assertFalse(tree.xpath('//textarea[@id="field_COMMENCEMENT_DATE"]'))

        # Calculate endpoint retains existing expiry & 3-month renewal notice rules
        calc = self.client.get('/billing/leases/property/26/certificate/period?calculate=1&COMMENCEMENT_DATE=2026-03-01&DURATION_MONTHS=12')
        self.assertEqual(calc.status_code, 200)
        dates = calc.get_json()['dates']
        self.assertEqual(dates['expiry_date'], '2027-02-28')
        self.assertEqual(dates['renewal_notice_date'], '2026-11-30')

        # Save period and verify preserved date renders back in <input type="date">
        reg_token = tree.xpath('//input[@name="registration_token"]/@value')[0]
        saved = self.client.post(
            '/billing/leases/property/26/certificate/period',
            data={
                'action': 'save',
                'registration_token': reg_token,
                'lessor_count': '1',
                'lessee_count': '1',
                'COMMENCEMENT_DATE': '2026-03-01',
                'DURATION_MONTHS': '12',
            },
        )
        self.assertEqual(saved.status_code, 302, saved.text)
        reopened = self.client.get(saved.location)
        self.assertEqual(reopened.status_code, 200)
        rtree = html.fromstring(reopened.data)
        self.assertEqual(rtree.get_element_by_id('field_COMMENCEMENT_DATE').get('value'), '2026-03-01')
        self.assertEqual(rtree.get_element_by_id('display_EXPIRY_DATE').text_content().strip(), '2027-02-28')
        self.assertEqual(rtree.get_element_by_id('display_RENEWAL_NOTICE_DATE').text_content().strip(), '2026-11-30')

    # 5 & 6. Empty Ledger Hub amber notification, heading/nav, tenant registration before finalisation,
    # incomplete protection, multi-unit multi-tenant visibility, and duplicate prevention.
    def test_ledger_hub_empty_notice_and_tenant_registration_multi_unit_no_duplicates(self):
        # Empty Ledger Hub shows renamed heading, trimmed nav, Back retaining property, and amber notice
        empty = self.client.get('/manager/tenant_accounts?property_id=26&workflow=ledger')
        self.assertEqual(empty.status_code, 200, empty.text)
        etree = html.fromstring(empty.data)
        self.assertEqual(etree.xpath('//h1/text()'), ['Ledger Hub — Tenant — Almond'])
        self.assertEqual(etree.xpath('//a[contains(normalize-space(),"Back")]/@href'), ['/billing/dashboard?property_id=26'])
        nav_labels = [a.text_content().strip() for a in etree.xpath('//*[@id="ledger-hub-actions"]/a')]
        self.assertEqual(nav_labels, ['Ledger Hub', 'Output', 'SOA Branding'])
        for removed in ('Property & Owner', 'Lease Hub', 'Utilities Hub'):
            self.assertNotIn(removed, nav_labels)
        notice = etree.get_element_by_id('empty-ledger-hub-notice')
        self.assertIn('bg-amber-50', notice.get('class', ''))
        self.assertIn('No tenant registered for Almond.', notice.text_content())
        self.assertIn('Please proceed to the Lease Hub to create a lease and register a tenant for this property.', notice.text_content())

        # Incomplete tenant particulars (missing address & identity) must NOT create a bil_tenant / ledger account
        parties_get = self.client.get('/billing/leases/property/26/certificate/parties')
        reg_token = html.fromstring(parties_get.data).xpath('//input[@name="registration_token"]/@value')[0]
        inc = self.client.post(
            '/billing/leases/property/26/certificate/parties',
            data={
                'action': 'save',
                'registration_token': reg_token,
                'lessor_count': '1',
                'lessee_count': '1',
                'LESSEE_1_PARTY_TYPE': 'natural_person',
                'LESSEE_1_LEGAL_NAME': 'Partial Person',
                'LESSEE_1_IDENTITY_NUMBER': '',
                'LESSEE_1_ADDRESS': '',
            },
        )
        self.assertEqual(inc.status_code, 302)
        self.assertEqual(self.conn.execute(text('SELECT count(*) FROM bil_tenant')).scalar_one(), 0)
        still_empty = self.client.get('/manager/tenant_accounts?property_id=26&workflow=ledger')
        self.assertEqual(still_empty.status_code, 200)
        self.assertIn('No tenant registered for Almond.', still_empty.text)

        # Register units D1 and D2 on property 26
        u1 = self.client.post('/billing/leases/property/26/units', data={'unit_identifier': 'D1', 'unit_description': 'Room 1'}, headers={'Accept': 'application/json'}).get_json()['unit']
        u2 = self.client.post('/billing/leases/property/26/units', data={'unit_identifier': 'D2', 'unit_description': 'Room 2'}, headers={'Accept': 'application/json'}).get_json()['unit']

        # Complete tenant 1 captured in Lease Data Capture (DRAFT only — NOT finalised, zero tokens charged)
        draft1_id = inc.location.split('draft_id=')[1].split('&')[0]
        save_t1 = self.client.post(
            f'/billing/leases/property/26/certificate/parties?draft_id={draft1_id}',
            data={
                'action': 'save',
                'draft_id': draft1_id,
                'version': '1',
                'registration_token': reg_token,
                'lessor_count': '1',
                'lessee_count': '1',
                'LESSEE_1_PARTY_TYPE': 'natural_person',
                'LESSEE_1_LEGAL_NAME': 'Alice Mokoena',
                'LESSEE_1_IDENTITY_NUMBER': '9001015009081',
                'LESSEE_1_ADDRESS': '12 Main St, Durban',
                'LESSEE_1_EMAIL': 'alice@example.com',
                'LESSEE_1_PHONE': '0821110001',
            },
        )
        self.assertEqual(save_t1.status_code, 302, save_t1.text)
        # Assign unit D1 to draft1
        self.assertEqual(
            self.client.post(
                f'/billing/leases/property/26/certificate/premises?draft_id={draft1_id}',
                data={
                    'action': 'save', 'draft_id': draft1_id, 'version': '2', 'registration_token': reg_token,
                    'lessor_count': '1', 'lessee_count': '1', 'premises_unit_submitted': '1',
                    'registered_unit_id': str(u1['unit_id']),
                    'PROPERTY_NAME': 'Almond', 'PROPERTY_ADDRESS': 'Original address',
                    'LEASED_PORTION_DESCRIPTION': u1['label'],
                },
            ).status_code,
            302,
        )

        # Immediately available in Ledger Hub without finalisation (1 active tenant redirects to her ledger)
        tenants_after_1 = self.lease_soa.tenants_for(26, manager_id=7)
        self.assertEqual(len(tenants_after_1), 1)
        self.assertEqual(tenants_after_1[0]['name'], 'Alice Mokoena')
        self.assertEqual(tenants_after_1[0]['unit_identifier'], 'D1')
        t1_id = tenants_after_1[0]['id']
        lh1 = self.client.get('/manager/tenant_accounts?property_id=26&workflow=ledger')
        self.assertEqual(lh1.status_code, 302)
        self.assertEqual(lh1.location, f'/manager/tenant_accounts/26/tenant/{t1_id}/ledger')

        # Editing Alice's particulars reuses the SAME bil_tenant (no duplicate!)
        edit_t1 = self.client.post(
            f'/billing/leases/property/26/certificate/parties?draft_id={draft1_id}',
            data={
                'action': 'save', 'draft_id': draft1_id, 'version': '3', 'registration_token': reg_token,
                'lessor_count': '1', 'lessee_count': '1',
                'LESSEE_1_PARTY_TYPE': 'natural_person',
                'LESSEE_1_LEGAL_NAME': 'Alice N. Mokoena',
                'LESSEE_1_IDENTITY_NUMBER': '900101 5009 081',  # spaces normalized
                'LESSEE_1_ADDRESS': '12 Main St, Durban',
                'LESSEE_1_EMAIL': 'alice.updated@example.com',
                'LESSEE_1_PHONE': '0821110001',
            },
        )
        self.assertEqual(edit_t1.status_code, 302)
        self.assertEqual(self.conn.execute(text('SELECT count(*) FROM bil_tenant')).scalar_one(), 1)
        self.assertEqual(self.lease_soa.tenants_for(26, manager_id=7)[0]['id'], t1_id)

        # Renewal draft for Alice also reuses the SAME bil_tenant (no duplicate!)
        ren_token = str(uuid.uuid4())
        ren_save = self.client.post(
            '/billing/leases/property/26/certificate/parties',
            data={
                'action': 'save', 'registration_token': ren_token,
                'lessor_count': '1', 'lessee_count': '1',
                'LESSEE_1_PARTY_TYPE': 'natural_person',
                'LESSEE_1_LEGAL_NAME': 'Alice N. Mokoena',
                'LESSEE_1_IDENTITY_NUMBER': '9001015009081',
                'LESSEE_1_ADDRESS': '12 Main St, Durban',
                'LESSEE_1_EMAIL': 'alice.updated@example.com',
                'LESSEE_1_PHONE': '0821110001',
            },
        )
        self.assertEqual(ren_save.status_code, 302)
        self.assertEqual(self.conn.execute(text('SELECT count(*) FROM bil_tenant')).scalar_one(), 1)

        # Second tenant Bob captured in a separate draft for unit D2 on the SAME property
        t2_token = str(uuid.uuid4())
        save_t2 = self.client.post(
            '/billing/leases/property/26/certificate/parties',
            data={
                'action': 'save', 'registration_token': t2_token,
                'lessor_count': '1', 'lessee_count': '1',
                'LESSEE_1_PARTY_TYPE': 'natural_person',
                'LESSEE_1_LEGAL_NAME': 'Bob Naidoo',
                'LESSEE_1_IDENTITY_NUMBER': '8805055009082',
                'LESSEE_1_ADDRESS': '88 Beach Rd, Durban',
                'LESSEE_1_EMAIL': 'bob@example.com',
                'LESSEE_1_PHONE': '0822220002',
            },
        )
        self.assertEqual(save_t2.status_code, 302)
        draft2_id = save_t2.location.split('draft_id=')[1].split('&')[0]
        self.assertEqual(
            self.client.post(
                f'/billing/leases/property/26/certificate/premises?draft_id={draft2_id}',
                data={
                    'action': 'save', 'draft_id': draft2_id, 'version': '1', 'registration_token': t2_token,
                    'lessor_count': '1', 'lessee_count': '1', 'premises_unit_submitted': '1',
                    'registered_unit_id': str(u2['unit_id']),
                    'PROPERTY_NAME': 'Almond', 'PROPERTY_ADDRESS': 'Original address',
                    'LEASED_PORTION_DESCRIPTION': u2['label'],
                },
            ).status_code,
            302,
        )

        # Ledger Hub now lists BOTH tenants independently with their distinct units and removes amber notice
        lh_multi = self.client.get('/manager/tenant_accounts?property_id=26&workflow=ledger')
        self.assertEqual(lh_multi.status_code, 200, lh_multi.text)
        self.assertNotIn('No tenant registered for Almond.', lh_multi.text)
        self.assertIn('Alice N. Mokoena', lh_multi.text)
        self.assertIn('Bob Naidoo', lh_multi.text)
        self.assertIn('D1 — Room 1', lh_multi.text)
        self.assertIn('D2 — Room 2', lh_multi.text)
        self.assertEqual(self.conn.execute(text('SELECT count(*) FROM bil_tenant')).scalar_one(), 2)

    # 7. Property Portfolio moved to Output: Preview (all managed properties), PDF, Email, isolation, free
    def test_property_portfolio_in_output_preview_pdf_email_and_isolation(self):
        # Removed from Property & Owner
        po = self.client.get('/billing/property-owner?property_id=26')
        self.assertEqual(po.status_code, 200)
        self.assertNotIn('Property Portfolio', po.text)

        # Output lists Property Portfolio and preserves origin=hub Back link
        out_get = self.client.get('/billing/utilities/26/output?origin=hub')
        self.assertEqual(out_get.status_code, 200, out_get.text)
        otree = html.fromstring(out_get.data)
        self.assertEqual(otree.get_element_by_id('output-back').get('href'), '/billing/dashboard?property_id=26')
        sources = [o.get('value') for o in otree.xpath('//select[@id="output-source"]/option')]
        self.assertIn('portfolio', sources)

        # Preview Property Portfolio from property 26 -> includes ALL active properties of Manager 7 (Almond & Cedar Park),
        # excludes Manager 8's property 28, and preserves Back -> PM Dashboard with property_id=26
        prev = self.client.get('/billing/utilities/26/output?origin=hub&source=portfolio&report=property_portfolio&preview=1')
        self.assertEqual(prev.status_code, 200, prev.text)
        ptree = html.fromstring(prev.data)
        self.assertEqual(ptree.get_element_by_id('output-back').get('href'), '/billing/dashboard?property_id=26')
        self.assertIn('AIT Platform | Property Portfolio', prev.text)
        self.assertIn('Almond', prev.text)
        self.assertIn('Cedar Park', prev.text)
        self.assertIn('A. Nanhoo', prev.text)
        self.assertIn('Cedar Holdings', prev.text)
        self.assertNotIn('Other Manager Owner', prev.text)
        self.assertNotIn('Other property', prev.text)

        # Download PDF reuses build_portfolio_pdf (no duplicate PDF builder, zero token charges)
        token = ptree.xpath('//form[@id="output-email-form"]//input[@name="preview_token"]/@value')[0]
        with patch('app.program_billing.portfolio_pdf.build_portfolio_pdf', return_value=b'%PDF-1.4\nPORTFOLIO\n%%EOF') as mock_pdf:
            pdf_resp = self.client.get(
                f'/billing/utilities/26/output?source=portfolio&report=property_portfolio&format=pdf&download=1&preview_token={token}'
            )
            self.assertEqual(pdf_resp.status_code, 200, pdf_resp.text)
            self.assertEqual(pdf_resp.mimetype, 'application/pdf')
            self.assertTrue(pdf_resp.data.startswith(b'%PDF-'))
            self.assertIn('Property_Portfolio.pdf', pdf_resp.headers.get('Content-Disposition', ''))
            mock_pdf.assert_called_once()
            # Payload passed to build_portfolio_pdf contains both active properties of Manager 7
            called_names = [p['name'] for p in mock_pdf.call_args[0][0]['properties']]
            self.assertEqual(called_names, ['Almond', 'Cedar Park'])

        # Email Property Portfolio via standard Output email flow
        with patch('app.program_billing.portfolio_pdf.build_portfolio_pdf', return_value=b'%PDF-1.4\nPORTFOLIO\n%%EOF'), \
             patch('app.utils.mailer.send_pdf_email', return_value=True) as mock_mail:
            email_resp = self.client.post(
                '/billing/utilities/26/output',
                data={
                    'origin': 'hub',
                    'source': 'portfolio',
                    'report': 'property_portfolio',
                    'preview': '1',
                    'preview_token': token,
                    'action': 'email',
                    'email_to': 'owner@example.com',
                },
            )
            self.assertEqual(email_resp.status_code, 302, email_resp.text)
            self.assertIn('origin=hub', email_resp.location)
            mock_mail.assert_called_once()
            self.assertEqual(mock_mail.call_args[0][0], 'owner@example.com')
            self.assertEqual(mock_mail.call_args[0][4], 'Property_Portfolio.pdf')

        # Manager isolation: Manager 8 cannot preview Manager 7's Output
        self.sign_in(8)
        blocked = self.client.get('/billing/utilities/26/output?source=portfolio&report=property_portfolio&preview=1')
        self.assertIn(blocked.status_code, (403, 404))


if __name__ == '__main__':
    unittest.main()
