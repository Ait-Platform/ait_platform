"""Focused verification for Part 3: Admin styling corrections + PM property-first navigation."""
import ast
import importlib.util
import os
import sys
import types
import unittest
from pathlib import Path
from unittest.mock import patch

import sqlalchemy as sa
from dotenv import dotenv_values
from flask import Blueprint, Flask, render_template
from flask_login import LoginManager, UserMixin, login_required
from jinja2 import ChoiceLoader, DictLoader, FileSystemLoader
from lxml import html
from sqlalchemy.orm import Session, registry

ROOT = Path(__file__).resolve().parents[1]


class Identity(UserMixin):
    def __init__(self, identifier):
        self.id = identifier
        self.email = f'manager{identifier}@example.com'
        self.name = f'Manager {identifier}'
        self.role = 'admin' if identifier == 1 else 'user'

    def has_role(self, _):
        return False


class Part3AdminAndPMNavTests(unittest.TestCase):
    def setUp(self):
        source_root = ROOT if (ROOT / '.env').exists() else ROOT.parent.parent
        url = os.environ.get('PM_LEASE_TEST_DATABASE_URL') or dotenv_values(source_root / '.env').get('DATABASE_URL')
        parsed = sa.engine.make_url(url.replace('postgres://', 'postgresql://', 1))
        self.assertEqual(parsed.database, 'ait_local_db')
        self.assertIn(parsed.host, ('localhost', '127.0.0.1', '::1'))
        self.engine = sa.create_engine(parsed)
        self.addCleanup(self.engine.dispose)
        self.conn = self.engine.connect()
        self.addCleanup(self.conn.close)
        self.conn.exec_driver_sql(
            'CREATE TEMP TABLE bil_property ('
            'id serial PRIMARY KEY, name varchar(100) NOT NULL, address varchar(200), '
            'manager_id integer, is_archived boolean, onboarding_status varchar(50))'
        )
        self.conn.exec_driver_sql('SET search_path TO pg_temp')
        self.conn.exec_driver_sql(
            "INSERT INTO bil_property(id,name,address,manager_id,is_archived) VALUES "
            "(26,'Almond','10 Main Rd',7,false),"
            "(27,'Oakwood','20 Park Ave',7,false),"
            "(28,'Archived House','Old Rd',7,true),"
            "(29,'Foreign Property','Private Rd',8,false)"
        )
        self.conn.exec_driver_sql("SELECT setval(pg_get_serial_sequence('bil_property','id'),29)")
        self.conn.commit()

        mapper = registry()
        table = sa.Table('bil_property', mapper.metadata, autoload_with=self.conn)

        class Property:
            pass

        mapper.map_imperatively(Property, table)
        self.conn.commit()
        self.session = Session(self.conn)
        self.addCleanup(self.session.close)

        self.app = Flask('part3-nav-test')
        self.app.config.update(TESTING=True, SECRET_KEY='isolated-part3-test')
        self.app.jinja_loader = ChoiceLoader([
            DictLoader({
                'partials/navbar.html': '',
                'partials/flash_messages.html': '',
                'program_billing/owner_assignment_preview.html': '',
            }),
            FileSystemLoader(ROOT / 'templates'),
        ])
        self.app.jinja_env.globals['csrf_token'] = lambda: 'synthetic'
        self.app.jinja_env.globals['now'] = lambda: types.SimpleNamespace(year=2026)

        login = LoginManager(self.app)
        login.user_loader(lambda identifier: Identity(int(identifier)))

        blueprint = Blueprint('billing_bp', __name__)
        modules = {}
        for name in (
            'app', 'app.models', 'app.program_billing', 'app.extensions',
            'app.models.billing', 'app.program_billing.routes',
            'app.program_billing.lease_management', 'app.program_billing.directory_register',
        ):
            modules[name] = types.ModuleType(name)
            modules[name].__path__ = []
        modules['app.program_billing'].__path__ = [str(ROOT / 'app/program_billing')]
        modules['app.extensions'].db = types.SimpleNamespace(session=self.session)
        modules['app.models.billing'].BilProperty = Property
        modules['app.program_billing.routes'].billing_bp = blueprint
        modules['app.program_billing.lease_management'].render_pm_template = render_template

        owners_mod = types.ModuleType('app.program_billing.owner_management')
        owners_mod.owners_enabled = lambda: False
        owners_mod.owner_rows = lambda pid, **kw: []
        modules['app.program_billing.owner_management'] = owners_mod

        patcher = patch.dict(sys.modules, modules)
        patcher.start()
        self.addCleanup(patcher.stop)

        spec = importlib.util.spec_from_file_location(
            'app.program_billing.property_management',
            ROOT / 'app/program_billing/property_management.py',
        )
        pm_mod = importlib.util.module_from_spec(spec)
        sys.modules[spec.name] = pm_mod
        spec.loader.exec_module(pm_mod)

        tree = ast.parse((ROOT / 'app/program_billing/routes.py').read_text(encoding='utf-8'))
        for fn in ('property_owner', 'learner_dashboard', 'property_portfolio'):
            node = next(n for n in tree.body if isinstance(n, ast.FunctionDef) and n.name == fn)
            exec(
                compile(ast.Module(body=[node], type_ignores=[]), 'pm-routes', 'exec'),
                dict(billing_bp=blueprint, login_required=login_required),
            )

        for ep, rule in [
            ('pm_lease_management', '/billing/lease'),
            ('utilities_hub', '/billing/utilities'),
            ('tenant_accounts', '/manager/tenant_accounts'),
            ('utilities_output', '/billing/utilities/<int:property_id>/output'),
            ('directory_register', '/billing/folders'),
        ]:
            blueprint.add_url_rule(rule, endpoint=ep, view_func=lambda **kw: ep)

        bridge = Blueprint('bridge_bp', __name__)
        bridge.add_url_rule('/bridge', endpoint='bridge', view_func=login_required(lambda: 'Bridge'))

        admin_bp = Blueprint('admin_bp', __name__, url_prefix='/admin')
        for ep, rule in [
            ('security_dashboard', '/security'),
            ('bridge_modules_control', '/bridge_modules_control'),
            ('modules_control', '/modules_control'),
            ('global_settings', '/general'),
            ('programs_index', '/programs'),
            ('index', '/'),
        ]:
            admin_bp.add_url_rule(rule, endpoint=ep, view_func=lambda **kw: ep, methods=['GET', 'POST'])

        payment_bp = Blueprint('payment_bp', __name__, url_prefix='/payments')
        payment_bp.add_url_rule('/wallet/topup/<subject_slug>', endpoint='wallet_topup', view_func=lambda **kw: 'wallet')

        self.app.register_blueprint(bridge)
        self.app.register_blueprint(blueprint)
        self.app.register_blueprint(admin_bp)
        self.app.register_blueprint(payment_bp)
        self.client = self.app.test_client()
        self.sign_in(7)

    def sign_in(self, uid):
        with self.client.session_transaction() as sess:
            sess['_user_id'] = str(uid)
            sess['_fresh'] = True

    def test_admin_platform_modules_control_save_button_top_right_and_admin_hub_styling(self):
        subjects = [
            types.SimpleNamespace(slug='mechanic', name='ProTrade', is_hidden_on_bridge=False, show_on_welcome=True),
            types.SimpleNamespace(slug='billing', name='Billing', is_hidden_on_bridge=False, show_on_welcome=True),
        ]
        # 1) Both Platform Modules Control templates place Save Changes top-right above the table (below Back)
        for tpl, form_id in [
            ('admin/bridge_modules_control.html', 'bridge-modules-control-form'),
            ('admin/modules_control.html', 'modules-control-form'),
        ]:
            with self.app.test_request_context('/admin/bridge_modules_control'):
                rendered = render_template(
                    tpl,
                    subjects=subjects,
                    franchise_enabled={'mechanic': True, 'billing': False},
                    show_global_franchise=True,
                    settings={},
                )
            tree = html.fromstring(rendered)
            save_btns = tree.xpath(f'//button[@type="submit"][@form="{form_id}"]')
            self.assertEqual(len(save_btns), 1, tpl)
            self.assertEqual(save_btns[0].text_content().strip(), 'Save Changes')
            # Verify Save Changes appears BEFORE the table in document order (top right, below Back)
            self.assertLess(rendered.index('Save Changes'), rendered.index('<table'))
            self.assertGreater(rendered.index('Save Changes'), rendered.index('Back'))
            # No duplicate submit button at the bottom
            self.assertEqual(len(tree.xpath('//button[@type="submit"]')), 1, tpl)

        # 2) Admin Dashboard on /bridge loads ait_admin.css, sets data-ait-admin="true",
        #    and provides a single entry into the consolidated Admin Hub without duplicate Security nav
        with self.app.test_request_context('/bridge'):
            rendered = render_template(
                'auth/bridge_dashboard.html',
                user=Identity(1),
                subjects=[],
                platform_admin_bridge=True,
                rcm_entry_available=False,
            )
        self.assertIn('css/ait_admin.css', rendered)
        tree = html.fromstring(rendered)
        self.assertEqual(tree.xpath('//main[@id="app-main"]/@data-ait-admin'), ['true'])
        self.assertTrue(tree.xpath('//div[contains(@class,"bg-teal-600")]'))
        self.assertEqual([h.text_content().strip() for h in tree.xpath('//h1')], ['Admin Dashboard'])
        nav_links = tree.xpath('//nav[@aria-label="AIT administration"]/a')
        self.assertEqual(len(nav_links), 1)
        self.assertEqual(nav_links[0].get('href'), '/admin/')
        self.assertIn('Admin Hub', nav_links[0].text_content())
        self.assertNotIn('/admin/security', rendered)

    def test_pm_property_first_navigation_flow_retention_change_and_isolation(self):
        # Step 1: Bridge -> Property Management lands on Select Property before showing management hubs
        resp = self.client.get('/billing/dashboard')
        self.assertEqual(resp.status_code, 200)
        tree = html.fromstring(resp.data)
        self.assertTrue(tree.xpath('//select[@id="pm-select-property"]'))
        self.assertEqual(
            tree.xpath('//select[@id="pm-select-property"]/option[@value!=""]/text()'),
            ['Almond', 'Oakwood'],
        )
        self.assertNotIn('Foreign Property', resp.text)
        self.assertNotIn('Archived House', resp.text)
        self.assertFalse(tree.xpath('//nav[@aria-label="Property Management"]'))
        self.assertIn('href="/bridge"', resp.text)

        # Step 2: Select property (Almond = 26) -> prominent display + 6 equal tiles (no duplicate menu bar, NO Folders)
        sel = self.client.get('/billing/dashboard?property_id=26')
        self.assertEqual(sel.status_code, 200)
        sel_tree = html.fromstring(sel.data)
        self.assertEqual(sel_tree.xpath('//*[@id="pm-selected-property-name"]/text()'), ['Almond'])
        self.assertTrue(sel_tree.xpath('//a[@id="pm-change-property"][contains(@href,"change_property=1")]'))
        self.assertFalse(sel_tree.xpath('//nav[@aria-label="Property Management"]'))
        tile_links = sel_tree.xpath('//nav[@id="pm-hub-tiles"]/a')
        self.assertEqual(len(tile_links), 6)
        tile_labels = [a.xpath('.//div[contains(@class,"text-lg")]/text()')[0].strip() for a in tile_links]
        self.assertEqual(tile_labels, ['Property & Owner', 'Lease Hub', 'Ledger Hub', 'Utilities Hub', 'Output', 'Wallet & Tokens'])
        self.assertNotIn('Folders', tile_labels)
        tile_hrefs = [a.get('href') for a in tile_links]
        self.assertEqual(tile_hrefs, [
            '/billing/property-owner?property_id=26',
            '/billing/lease?property_id=26',
            '/manager/tenant_accounts?property_id=26&workflow=ledger',
            '/billing/utilities?property_id=26',
            '/billing/utilities/26/output?origin=hub',
            '/payments/wallet/topup/billing?property_id=26',
        ])

        # Step 3: Selected property is retained across navigation and Back returns to selected property
        po = self.client.get('/billing/property-owner?property_id=26')
        self.assertEqual(po.status_code, 200)
        po_tree = html.fromstring(po.data)
        self.assertIn('Almond', po_tree.xpath('//*[@id="pm-selected-property-banner"]')[0].text_content())
        self.assertEqual(
            [a.text_content().strip() for a in po_tree.xpath('//nav[@aria-label="Property Management"]/a')],
            ['Property & Owner', 'Lease Hub', 'Ledger Hub', 'Utilities Hub', 'Output'],
        )
        self.assertNotIn('Folders', po.text)
        # Re-opening /billing/dashboard without query param retains Almond from session
        retained = self.client.get('/billing/dashboard')
        self.assertEqual(html.fromstring(retained.data).xpath('//*[@id="pm-selected-property-name"]/text()'), ['Almond'])

        # Step 4: Change Property clears selection and returns to Select Property
        changed = self.client.get('/billing/dashboard?change_property=1')
        self.assertEqual(changed.status_code, 200)
        self.assertTrue(html.fromstring(changed.data).xpath('//select[@id="pm-select-property"]'))
        self.assertFalse(html.fromstring(changed.data).xpath('//*[@id="pm-selected-property-name"]'))

        # Step 5: Cross-manager isolation & validation
        self.assertEqual(self.client.get('/billing/dashboard?property_id=29').status_code, 404)
        self.assertEqual(self.client.get('/billing/dashboard?property_id=bad').status_code, 400)
        self.assertEqual(self.client.get('/billing/dashboard?property_id=26&property_id=27').status_code, 400)
        # Switch to manager 8: manager 7's session property is never leaked
        self.client.get('/billing/dashboard?property_id=26')
        self.sign_in(8)
        m8 = self.client.get('/billing/dashboard')
        self.assertEqual(m8.status_code, 200)
        self.assertNotIn('Almond', m8.text)
        self.assertIn('Foreign Property', m8.text)


if __name__ == '__main__':
    unittest.main()
