"""Focused tests for Admin -> Security -> Bridge Franchise ON/OFF control per programme."""
import sys
import types
import unittest
from pathlib import Path
from unittest.mock import patch

import sqlalchemy as sa
from flask import Blueprint, Flask
from flask_wtf import CSRFProtect
from lxml import html

import test_franchisee_registration as franchise_fixture

ROOT = Path(__file__).resolve().parents[1]


class BridgeFranchiseControlTests(franchise_fixture.FranchiseeTests):
    def setUp(self):
        super().setUp()
        # Add sort_order to auth_subject and create TEMP system_settings table (matching production schema)
        self.conn.exec_driver_sql('ALTER TABLE auth_subject ADD COLUMN sort_order integer')
        self.conn.exec_driver_sql(
            'CREATE TEMP TABLE system_settings ('
            'key varchar(255) PRIMARY KEY, '
            'value varchar(255) NOT NULL, '
            'updated_at timestamp DEFAULT now())'
        )
        self.conn.commit()
        # Map sort_order on the test Subject model so bridge_modules_control's ORDER BY works
        self.Subject.sort_order = sa.Column(sa.Integer)

        # Seed representative active programmes (including ProTrade 'mechanic' and hidden slug 'spv')
        self.conn.exec_driver_sql(
            "INSERT INTO auth_subject(id, slug, name, is_active, is_hidden_on_bridge, sort_order) VALUES "
            "(10, 'mechanic', 'ProTrade', 1, false, 1), "
            "(11, 'billing', 'Property Management', 1, false, 2), "
            "(12, 'retire', 'AIT Retirement Centre Management', 1, false, 3), "
            "(13, 'reading', 'Reading', 1, true, 4), "
            "(14, 'spv', 'Special Purpose Vehicles', 1, true, 5)"
        )
        self.conn.commit()

        # Register the real bridge_modules_control view on our isolated test Flask app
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

        # Register only the bridge_modules_control endpoint onto our existing test app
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
        # Ensure macros/programme_name.html is available in test Jinja loader
        self.app.jinja_loader.loaders[0].mapping['macros/programme_name.html'] = (
            ROOT / 'templates/macros/programme_name.html'
        ).read_text(encoding='utf-8')
        # Re-enable CSRF verification on the test client via a helper form fetch
        self.csrf_token = lambda page_html: html.fromstring(page_html).xpath('//input[@name="csrf_token"]/@value')[0]

    def test_admin_bridge_defaults_preserve_protrade_and_non_admin_blocked(self):
        # Non-admin user is forbidden
        self.login(2)
        self.assertEqual(self.client.get('/admin/bridge_modules_control').status_code, 403)
        self.assertEqual(self.client.post('/admin/bridge_modules_control', data={}).status_code, 403)

        # Admin sees ProTrade ON by default and other programmes OFF by default
        self.login(1)
        resp = self.client.get('/admin/bridge_modules_control')
        self.assertEqual(resp.status_code, 200, resp.text)
        tree = html.fromstring(resp.text)
        self.assertTrue(tree.xpath('//input[@name="franchise_enabled_mechanic"][@checked]'))
        self.assertFalse(tree.xpath('//input[@name="franchise_enabled_billing"][@checked]'))
        self.assertFalse(tree.xpath('//input[@name="franchise_enabled_retire"][@checked]'))
        self.assertFalse(tree.xpath('//input[@name="franchise_enabled_reading"][@checked]'))
        self.assertFalse(tree.xpath('//input[@name="franchise_enabled_spv"]'))

        # Before any Admin save, Global Franchise still offers ProTrade only
        self.register_self(uid=2)
        opps = html.fromstring(self.client.get('/franchisees/opportunities?area=programmes').text)
        self.assertEqual(
            opps.xpath('//section[@id="working-area"]//tbody/tr/td[1]/text()'),
            ['ProTrade'],
        )

    def test_admin_toggle_enables_disables_programmes_and_preserves_records(self):
        # Set up existing franchise registration, shop, document, enrolment and license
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

        # Admin enables Property Management (billing) and RCM (retire), keeps ProTrade ON, leaves Reading OFF
        self.login(1)
        form_page = self.client.get('/admin/bridge_modules_control')
        token = self.csrf_token(form_page.text)
        post = self.client.post(
            '/admin/bridge_modules_control',
            data={
                'csrf_token': token,
                'show_on_bridge_mechanic': 'on',
                'show_on_bridge_billing': 'on',
                'show_on_bridge_retire': 'on',
                'franchise_enabled_mechanic': '1',
                'franchise_enabled_billing': '1',
                'franchise_enabled_retire': '1',
            },
        )
        self.assertEqual(post.status_code, 302)

        # Verify bridge visibility preserved (reading stays hidden, mechanic/billing/retire visible)
        vis = dict(self.session.execute(sa.text('SELECT slug, is_hidden_on_bridge FROM auth_subject')).all())
        self.assertFalse(vis['mechanic'])
        self.assertFalse(vis['billing'])
        self.assertFalse(vis['retire'])
        self.assertTrue(vis['reading'])

        # Verify Global Franchise module reflects enabled programmes immediately
        self.login(2)
        opps = html.fromstring(self.client.get('/franchisees/opportunities?area=programmes').text)
        self.assertEqual(
            opps.xpath('//section[@id="working-area"]//tbody/tr/td[1]/text()'),
            ['ProTrade', 'Property Management', 'Retirement Centre Management'],
        )

        # Admin disables ALL programmes including ProTrade
        self.login(1)
        token = self.csrf_token(self.client.get('/admin/bridge_modules_control').text)
        post2 = self.client.post(
            '/admin/bridge_modules_control',
            data={
                'csrf_token': token,
                'show_on_bridge_mechanic': 'on',
                'show_on_bridge_billing': 'on',
                'show_on_bridge_retire': 'on',
            },
        )
        self.assertEqual(post2.status_code, 302)

        self.login(2)
        opps_empty = html.fromstring(self.client.get('/franchisees/opportunities?area=programmes').text)
        self.assertIn('No Franchise programmes are currently available.', opps_empty.text_content())

        # Existing registrations, shops, financial documents, enrolments and licenses are untouched
        for table, snapshot in before_tables.items():
            self.assertEqual(
                snapshot,
                self.session.execute(sa.text(f'SELECT to_jsonb(r)::text FROM {table} r ORDER BY id')).all(),
            )


def load_tests(loader, tests, pattern):
    return unittest.TestSuite(
        BridgeFranchiseControlTests(name)
        for name in BridgeFranchiseControlTests.__dict__
        if name.startswith('test_')
    )


if __name__ == '__main__':
    unittest.main()
