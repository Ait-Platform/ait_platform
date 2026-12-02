"""Focused tests for Admin -> Security -> Bridge Franchise controls, naming, and global tile."""
import sys
import types
import unittest
from pathlib import Path
from unittest.mock import patch

import sqlalchemy as sa
from flask import Blueprint, render_template
from lxml import html

import test_franchisee_registration as franchise_fixture

ROOT = Path(__file__).resolve().parents[1]


class BridgeFranchiseControlTests(franchise_fixture.FranchiseeTests):
    def setUp(self):
        super().setUp()
        self.conn.exec_driver_sql('ALTER TABLE auth_subject ADD COLUMN sort_order integer')
        self.conn.exec_driver_sql(
            'CREATE TEMP TABLE system_settings ('
            'key varchar(255) PRIMARY KEY, '
            'value varchar(255) NOT NULL, '
            'updated_at timestamp DEFAULT now())'
        )
        self.conn.commit()
        self.Subject.sort_order = sa.Column(sa.Integer)

        # Seed representative active programmes including legacy 'Billing' name on slug 'billing'
        self.conn.exec_driver_sql(
            "INSERT INTO auth_subject(id, slug, name, is_active, is_hidden_on_bridge, sort_order) VALUES "
            "(10, 'mechanic', 'ProTrade', 1, false, 1), "
            "(11, 'billing', 'Billing', 1, false, 2), "
            "(12, 'retire', 'AIT Retirement Centre Management', 1, false, 3), "
            "(13, 'reading', 'Reading', 1, true, 4), "
            "(14, 'spv', 'Special Purpose Vehicles', 1, true, 5)"
        )
        self.conn.commit()

        admin_bp = Blueprint('admin_bp', __name__, url_prefix='/admin')
        admin_bp.add_url_rule('/security', endpoint='security_dashboard', view_func=lambda: 'Security Hub')
        fake_admin_pkg = types.ModuleType('app.admin')
        fake_admin_pkg.admin_bp = admin_bp
        fake_payment = types.ModuleType('app.models.payment')
        fake_payment.VoucherToken = type('VoucherToken', (), {})

        with patch.dict(sys.modules, {'app.admin': fake_admin_pkg, 'app.models.payment': fake_payment}):
            self.mc = franchise_fixture.module('modules_control_test', 'app/admin/security/modules_control.py')
        from flask_login import current_user as login_user
        self.mc.is_admin = lambda user=None: getattr(user or login_user, 'role', None) == 'admin'

        self.app._got_first_request = False
        self.app.add_url_rule(
            '/admin/security',
            endpoint='admin_bp.security_dashboard',
            view_func=lambda: 'Security Hub',
        )
        self.app.add_url_rule(
            '/admin/bridge_modules_control',
            endpoint='admin_bp.bridge_modules_control',
            view_func=self.mc.bridge_modules_control,
            methods=['GET', 'POST'],
        )
        for ep, path in [
            ('billing_bp.learner_dashboard', '/billing/'),
            ('budget_bp.dashboard', '/budget/'),
            ('auth_bp.dashboard_info', '/info/<subject>'),
            ('auth_bp.learner_subject_dashboard', '/subject/<subject>'),
            ('retire_bp.entry', '/retire/'),
            ('admin_bp.subject_dashboard', '/admin/subject/<subject>'),
            ('admin_bp.global_settings', '/admin/general'),
            ('admin_bp.programs_index', '/admin/programs'),
        ]:
            self.app.add_url_rule(path, endpoint=ep, view_func=lambda **kw: ep)

        mapping = self.app.jinja_loader.loaders[0].mapping
        mapping['macros/programme_name.html'] = (ROOT / 'templates/macros/programme_name.html').read_text(encoding='utf-8')
        mapping['partials/flash_messages.html'] = ''
        self.csrf_token = lambda page_html: html.fromstring(page_html).xpath('//input[@name="csrf_token"]/@value')[0]

    def _render_user_bridge(self, subjects=None, single_budget=False):
        with self.app.test_request_context('/bridge'):
            user = types.SimpleNamespace(name='Test User', has_role=lambda r: False, wallet=types.SimpleNamespace(balance=5))
            if subjects is None:
                subjects = (
                    [dict(slug='budget', name='BudgetCash', access_level='enrolled')]
                    if single_budget else
                    [
                        dict(slug='billing', name='Billing', access_level='enrolled'),
                        dict(slug='mechanic', name='ProTrade', access_level='enrolled'),
                        dict(slug='retire', name='AIT Retirement Centre Management', access_level='available'),
                    ]
                )
            return render_template(
                'auth/bridge_dashboard.html',
                user=user,
                subjects=subjects,
                platform_admin_bridge=False,
                show_global_franchise_tile=self.flow.should_show_franchise_bridge_tile(subjects),
                is_single_budget=single_budget,
                budget_wallet_balance=5,
            )

    def test_display_names_defaults_global_tile_and_non_admin_guard(self):
        # Non-admin blocked
        self.login(2)
        self.assertEqual(self.client.get('/admin/bridge_modules_control').status_code, 403)
        self.assertEqual(self.client.post('/admin/bridge_modules_control', data={}).status_code, 403)

        # Admin Bridge shows Property Management (not legacy Billing), RCM, ProTrade ON, Global Franchise row ON
        self.login(1)
        resp = self.client.get('/admin/bridge_modules_control')
        self.assertEqual(resp.status_code, 200, resp.text)
        tree = html.fromstring(resp.text)
        names = [td.text_content().strip() for td in tree.xpath('//tbody[1]/tr/td[2]')]
        self.assertEqual(names, ['ProTrade', 'Property Management', 'Retirement Centre Management', 'Reading'])
        self.assertNotIn('Billing', names)
        self.assertTrue(tree.xpath('//input[@name="franchise_enabled_mechanic"][@checked]'))
        self.assertFalse(tree.xpath('//input[@name="franchise_enabled_billing"][@checked]'))
        self.assertTrue(tree.xpath('//tr[@id="global-franchise-bridge-row"]//input[@name="show_global_franchise_on_bridge"][@checked]'))
        self.assertIn('N/A (Global Module)', tree.xpath('//tr[@id="global-franchise-bridge-row"]')[0].text_content())

        # User Bridge renders canonical names and includes global Franchise tile by default
        bridge_html = self._render_user_bridge(single_budget=False)
        self.assertIn('Property Management', bridge_html)
        self.assertIn('Retirement Centre Management', bridge_html)
        self.assertIn('Open Franchise', bridge_html)

    def test_protrade_slug_variants_default_on_while_explicit_off_is_preserved(self):
        # ProTrade stored under slug 'protrade' (not 'mechanic') defaults ON when no explicit setting exists
        self.conn.exec_driver_sql("UPDATE auth_subject SET slug = 'protrade' WHERE id = 10")
        self.conn.commit()
        self.login(1)
        tree = html.fromstring(self.client.get('/admin/bridge_modules_control').text)
        self.assertTrue(tree.xpath('//input[@name="franchise_enabled_protrade"][@checked]'))

        # Explicit administrative OFF ('0') is strictly preserved and NOT blindly reset
        self.conn.exec_driver_sql("INSERT INTO system_settings(key, value) VALUES('franchise_enabled_protrade', '0')")
        self.conn.commit()
        tree2 = html.fromstring(self.client.get('/admin/bridge_modules_control').text)
        self.assertFalse(tree2.xpath('//input[@name="franchise_enabled_protrade"][@checked]'))
        self.register_self(uid=2)
        opps = html.fromstring(self.client.get('/franchisees/opportunities?area=programmes').text)
        self.assertIn('No Franchise programmes are currently available.', opps.text_content())

    def test_global_tile_visibility_is_separate_from_programme_franchise_participation(self):
        self.register_self(uid=2)
        self.session.add_all([
            self.Shop(id=21, user_id=2, business_name='Existing Trade Shop', trade='mechanic'),
            self.Document(
                id=21, user_id=2, shop_id=21, kind='invoice', tokens=15,
                document_key='inv-21', snapshot={}, created_at=self.flow.now(),
            ),
            self.Enrollment(id=21, user_id=2, subject_id=13, status='active'),
            self.License(id=21, user_id=2, subject_id=13, total_seats=5, used_seats=2),
        ])
        self.session.commit()
        before_tables = {
            t: self.session.execute(sa.text(f'SELECT to_jsonb(r)::text FROM {t} r ORDER BY id')).all()
            for t in ('franchise_registration', 'mech_shops', 'protrade_document', 'user_enrollment', 'franchise_license')
        }

        # Admin hides global Franchise tile on user Bridge while enabling Franchise for ProTrade + Property Management
        self.login(1)
        token = self.csrf_token(self.client.get('/admin/bridge_modules_control').text)
        post = self.client.post(
            '/admin/bridge_modules_control',
            data={
                'csrf_token': token,
                'show_on_bridge_mechanic': 'on',
                'show_on_bridge_billing': 'on',
                'show_on_bridge_retire': 'on',
                'franchise_enabled_mechanic': '1',
                'franchise_enabled_billing': '1',
                # show_global_franchise_on_bridge omitted => OFF
            },
        )
        self.assertEqual(post.status_code, 302)

        # Global Franchise tile hidden on BOTH standard and single-budget user Bridge
        self.assertFalse(self.flow.is_global_franchise_bridge_visible())
        self.assertNotIn('Open Franchise', self._render_user_bridge(single_budget=False))
        self.assertNotIn('Open Franchise', self._render_user_bridge(single_budget=True))

        # Yet individual programme Franchise participation stays active with consistent display names
        self.login(2)
        opps = html.fromstring(self.client.get('/franchisees/opportunities?area=programmes').text)
        self.assertEqual(
            opps.xpath('//section[@id="working-area"]//tbody/tr/td[1]/text()'),
            ['ProTrade', 'Property Management'],
        )

        # Re-enabling global Franchise tile restores it for users with an enabled enrolled programme
        self.login(1)
        token = self.csrf_token(self.client.get('/admin/bridge_modules_control').text)
        self.client.post(
            '/admin/bridge_modules_control',
            data={
                'csrf_token': token,
                'show_on_bridge_mechanic': 'on',
                'show_on_bridge_billing': 'on',
                'franchise_enabled_mechanic': '1',
                'franchise_enabled_billing': '1',
                'show_global_franchise_on_bridge': '1',
            },
        )
        self.assertTrue(self.flow.is_global_franchise_bridge_visible())
        self.assertIn('Open Franchise', self._render_user_bridge(single_budget=False))
        # Single-budget user has only BudgetCash (Franchise OFF) -> tile stays hidden
        self.assertNotIn('Open Franchise', self._render_user_bridge(single_budget=True))

        # Existing registrations, shops, financial records, enrolments, and licenses untouched
        for table, snapshot in before_tables.items():
            self.assertEqual(
                snapshot,
                self.session.execute(sa.text(f'SELECT to_jsonb(r)::text FROM {table} r ORDER BY id')).all(),
            )

    def test_bill_and_happiness_bridge_franchise_tile_conditions(self):
        # Seed existing Franchise registration & financial activity to prove historical access/records stay intact
        self.register_self(uid=2)
        self.session.add_all([
            self.Shop(id=31, user_id=2, business_name='Happiness Shop', trade='mechanic'),
            self.Document(
                id=31, user_id=2, shop_id=31, kind='invoice', tokens=25,
                document_key='inv-31', snapshot={}, created_at=self.flow.now(),
            ),
        ])
        self.session.commit()
        before_docs = self.session.execute(
            sa.text('SELECT to_jsonb(r)::text FROM protrade_document r ORDER BY id')
        ).all()

        bill_subjects = [dict(slug='billing', name='Billing', access_level='enrolled')]
        happiness_subjects = [dict(slug='mechanic', name='ProTrade', access_level='enrolled')]

        # Admin sets: Global Franchise ON, ProTrade ON, Property Management OFF
        self.login(1)
        token = self.csrf_token(self.client.get('/admin/bridge_modules_control').text)
        self.assertEqual(
            self.client.post(
                '/admin/bridge_modules_control',
                data={
                    'csrf_token': token,
                    'show_on_bridge_mechanic': 'on',
                    'show_on_bridge_billing': 'on',
                    'franchise_enabled_mechanic': '1',
                    'show_global_franchise_on_bridge': '1',
                },
            ).status_code,
            302,
        )

        # 1) Bill: Property Management only, Franchise OFF -> tile hidden
        self.assertFalse(self.flow.should_show_franchise_bridge_tile(bill_subjects))
        bill_html = self._render_user_bridge(subjects=bill_subjects)
        self.assertIn('Property Management', bill_html)
        self.assertNotIn('Open Franchise', bill_html)

        # 2) Happiness: ProTrade, Franchise ON -> tile visible
        self.assertTrue(self.flow.should_show_franchise_bridge_tile(happiness_subjects))
        happiness_html = self._render_user_bridge(subjects=happiness_subjects)
        self.assertIn('ProTrade', happiness_html)
        self.assertIn('Open Franchise', happiness_html)

        # 3) Global Franchise OFF -> tile hidden for BOTH Bill and Happiness
        token = self.csrf_token(self.client.get('/admin/bridge_modules_control').text)
        self.assertEqual(
            self.client.post(
                '/admin/bridge_modules_control',
                data={
                    'csrf_token': token,
                    'show_on_bridge_mechanic': 'on',
                    'show_on_bridge_billing': 'on',
                    'franchise_enabled_mechanic': '1',
                },
            ).status_code,
            302,
        )
        self.assertFalse(self.flow.should_show_franchise_bridge_tile(bill_subjects))
        self.assertFalse(self.flow.should_show_franchise_bridge_tile(happiness_subjects))
        self.assertNotIn('Open Franchise', self._render_user_bridge(subjects=bill_subjects))
        self.assertNotIn('Open Franchise', self._render_user_bridge(subjects=happiness_subjects))

        # Historical Franchise registration & client activity remain accessible and untouched
        self.login(2)
        hist = self.client.get('/franchisees/opportunities?area=clients')
        self.assertEqual(hist.status_code, 200)
        self.assertIn('Happiness Shop', hist.text)
        self.assertEqual(
            before_docs,
            self.session.execute(sa.text('SELECT to_jsonb(r)::text FROM protrade_document r ORDER BY id')).all(),
        )


def load_tests(loader, tests, pattern):
    return unittest.TestSuite(
        BridgeFranchiseControlTests(name)
        for name in BridgeFranchiseControlTests.__dict__
        if name.startswith('test_')
    )


if __name__ == '__main__':
    unittest.main()
