"""Focused verification for Part 4A: PM 6-tile dashboard, rent reminder placement, global Wallet & Utilities token charges."""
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
from flask_login import LoginManager, UserMixin
from jinja2 import ChoiceLoader, DictLoader, FileSystemLoader
from lxml import html
from sqlalchemy import text
from sqlalchemy.orm import Session

import test_pm_utilities_capture as capture_fixture

ROOT = Path(__file__).resolve().parents[1]


class Part4AUtilitiesTokenTests(capture_fixture.UtilitiesCaptureTests):
    def setUp(self):
        super().setUp()
        # Create isolated TEMP global wallet, transaction, and central tariff tables (never touching public tables)
        self.session.execute(text(
            'CREATE TEMP TABLE ait_token_wallet ('
            'id serial PRIMARY KEY, user_id integer NOT NULL UNIQUE, balance integer NOT NULL DEFAULT 0, '
            'created_at timestamp DEFAULT now())'
        ))
        self.session.execute(text(
            'CREATE TEMP TABLE ait_token_transaction ('
            'id serial PRIMARY KEY, wallet_id integer NOT NULL REFERENCES ait_token_wallet(id), '
            'amount integer NOT NULL, description varchar(255), created_at timestamp DEFAULT now())'
        ))
        self.session.execute(text(
            'CREATE TEMP TABLE universal_token_tariff ('
            'id serial PRIMARY KEY, program_slug varchar(50) NOT NULL, action_name varchar(100) NOT NULL, '
            'base_token_cost integer NOT NULL DEFAULT 10, created_at timestamp DEFAULT now(), '
            'CONSTRAINT uq_program_action UNIQUE (program_slug, action_name))'
        ))
        # Manager 7 starts with 200 tokens; Manager 8 starts with 50 tokens
        self.session.execute(text('INSERT INTO ait_token_wallet(id, user_id, balance) VALUES (1, 7, 200), (2, 8, 50)'))
        self.session.execute(text("SELECT setval(pg_get_serial_sequence('ait_token_wallet','id'), 2)"))
        self.session.commit()
        self.conn.commit()

        from app.program_billing import utilities_tokens
        for name, val in [('db', self.db), ('current_user', self.user)]:
            m = patch.object(utilities_tokens, name, val)
            m.start()
            self.addCleanup(m.stop)
        self.tokens = utilities_tokens

    def wallet_balance(self, user_id=7):
        return self.session.execute(
            text('SELECT balance FROM ait_token_wallet WHERE user_id = :u'),
            {'u': user_id},
        ).scalar()

    def wallet_txns(self, user_id=7):
        return self.session.execute(
            text(
                'SELECT t.amount, t.description FROM ait_token_transaction t '
                'JOIN ait_token_wallet w ON w.id = t.wallet_id '
                'WHERE w.user_id = :u ORDER BY t.id'
            ),
            {'u': user_id},
        ).all()

    def test_meter_registration_minimum_additional_edit_and_historical_preservation(self):
        # Register owner for both Property 27 (brand-new, 0 existing meters) and Property 26 (existing pre-4A meter)
        self.session.execute(text("INSERT INTO bil_owner_identity(id, display_name) VALUES (100, 'Owner A')"))
        self.session.execute(text('INSERT INTO bil_property_ownership(property_id, owner_id) VALUES (26, 100), (27, 100)'))
        self.session.commit(); self.conn.commit()

        # 1) Brand-new Property 27: register 1st meter -> 20 tokens (minimum once-off)
        r1 = self.post(
            dict(account_number='P27-ACC-1', owner_name='Owner A', water_number='P27-W1'),
            url='/billing/utilities/27/accounts',
        )
        self.assertEqual(r1.status_code, 302, r1.text)
        self.assertEqual(self.wallet_balance(7), 180)
        txns = self.wallet_txns(7)
        self.assertEqual(len(txns), 1)
        self.assertEqual(txns[0][0], -20)
        self.assertIn('Property Management', txns[0][1])
        self.assertIn('(#27)', txns[0][1])
        self.assertIn('Meter Registration', txns[0][1])
        self.assertIn('Once-off', txns[0][1])

        # 2) Same Property 27: add 2nd meter -> 0 tokens (covered by 20-token once-off minimum)
        r2 = self.post(
            dict(account_number='P27-ACC-2', owner_name='Owner A', electricity_number='P27-E1'),
            url='/billing/utilities/27/accounts',
        )
        self.assertEqual(r2.status_code, 302, r2.text)
        self.assertEqual(self.wallet_balance(7), 180)
        self.assertEqual(len(self.wallet_txns(7)), 1)

        # 3) Same Property 27: add 3rd meter -> 10 tokens
        r3 = self.post(
            dict(account_number='P27-ACC-3', owner_name='Owner A', water_number='P27-W2'),
            url='/billing/utilities/27/accounts',
        )
        self.assertEqual(r3.status_code, 302, r3.text)
        self.assertEqual(self.wallet_balance(7), 170)

        # 4) Editing an existing meter attracts 0 tokens
        acc_id = self.session.execute(
            text("SELECT id FROM bil_muni_account WHERE property_id = 27 AND account_number = 'P27-ACC-1'")
        ).scalar()
        edit_form = self.account_form(account_id=acc_id) if False else None
        # Fetch edit form for property 27
        edit_resp = self.client.get(f'/billing/utilities/27/accounts?edit={acc_id}', headers=self.headers)
        tree = html.fromstring(edit_resp.data)
        fields = {e.get('name'): e.get('value', '') for e in tree.xpath('//form[@id="municipal-account-form"]//input[@name]')}
        fields['owner_name'] = 'Owner A'
        fields['water_number'] = 'P27-W1-EDITED'
        r_edit = self.client.post('/billing/utilities/27/accounts', data=fields, headers=self.headers)
        self.assertEqual(r_edit.status_code, 302, r_edit.text)
        self.assertEqual(self.wallet_balance(7), 170)

        # 5) Existing pre-4A Property 26 (already has meter id=1): adding 1 additional meter -> 10 tokens (no retrospective minimum)
        r_hist = self.post(
            dict(account_number='P26-ACC-NEW', owner_name='Owner A', electricity_number='P26-E-NEW'),
            url='/billing/utilities/26/accounts',
        )
        self.assertEqual(r_hist.status_code, 302, r_hist.text)
        self.assertEqual(self.wallet_balance(7), 160)

        # 6) Duplicate-charge guard: calling charge_meter_registration again for already-charged meter IDs charges 0
        with self.app.test_request_context():
            dup = self.tokens.charge_meter_registration(27, [self.session.execute(text("SELECT id FROM bil_meter WHERE meter_number='P27-W1-EDITED'")).scalar()], 3)
            self.assertEqual(dup['tokens_charged'], 0)
        self.assertEqual(self.wallet_balance(7), 160)

    def test_municipal_reconciliation_1_2_3_8_bills_edits_replays_and_central_tariff(self):
        # Create 8 municipal accounts on property 26 (account id=1 already exists -> add 2..8)
        for i in range(2, 9):
            self.session.execute(
                text("INSERT INTO bil_muni_account(id, property_id, account_number, is_bulk_account) VALUES (:i, 26, :num, false)"),
                {'i': i, 'num': f'ACCT-{i}'},
            )
        self.session.commit(); self.conn.commit()

        # Bill 1 in 2026-09 -> 20 tokens (balance 200 -> 180)
        self.assertEqual(self.bill(account_id=1, statement_date='2026-09-28', due_date='2026-10-07').status_code, 302)
        self.assertEqual(self.wallet_balance(7), 180)

        # Repeating identical Bill 1 -> 0 tokens
        self.assertEqual(self.bill(account_id=1, statement_date='2026-09-28', due_date='2026-10-07').status_code, 302)
        self.assertEqual(self.wallet_balance(7), 180)

        # Editing Bill 1 -> 0 tokens
        stmt1 = self.session.execute(text("SELECT id FROM bil_municipal_statement WHERE account_id=1 AND period='2026-09'")).scalar()
        edit_data = self.capture_form(f'{self.statements_url}?edit={stmt1}')
        edit_data.pop('csrf_token', None)
        edit_data['balance'] = '7250.00'
        self.assertEqual(self.capture_post(self.statements_url, **edit_data).status_code, 302)
        self.assertEqual(self.wallet_balance(7), 180)

        # Bill 2 in 2026-09 -> 0 tokens (total for 2 bills = 20 tokens)
        self.assertEqual(self.bill(account_id=2, statement_date='2026-09-28', due_date='2026-10-07').status_code, 302)
        self.assertEqual(self.wallet_balance(7), 180)

        # Bill 3 in 2026-09 -> 10 tokens (total for 3 bills = 30 tokens, balance = 170)
        self.assertEqual(self.bill(account_id=3, statement_date='2026-09-28', due_date='2026-10-07').status_code, 302)
        self.assertEqual(self.wallet_balance(7), 170)

        # Bills 4..8 in 2026-09 -> 10 tokens each (total for 8 bills = 80 tokens, balance = 120)
        for acct in range(4, 9):
            self.assertEqual(self.bill(account_id=acct, statement_date='2026-09-28', due_date='2026-10-07').status_code, 302)
        self.assertEqual(self.wallet_balance(7), 120)

        # Verify transaction descriptions contain programme, property, activity, and billing period
        txns = self.wallet_txns(7)
        self.assertEqual(sum(a for a, _ in txns), -80)
        for _, desc in txns:
            self.assertIn('Property Management', desc)
            self.assertIn('(#26)', desc)
            self.assertIn('Municipal Bill Reconciliation', desc)
            self.assertIn('2026-09', desc)

        # Central tariff change applies prospectively only (update per_bill=15, minimum=25)
        self.session.execute(text(
            "UPDATE universal_token_tariff SET base_token_cost = 15 "
            "WHERE program_slug = 'billing' AND action_name = 'municipal_reconciliation_per_bill'"
        ))
        self.session.execute(text(
            "UPDATE universal_token_tariff SET base_token_cost = 25 "
            "WHERE program_slug = 'billing' AND action_name = 'municipal_reconciliation_minimum'"
        ))
        self.session.commit(); self.conn.commit()

        # New month 2026-10 bill 1 uses updated central minimum (25 tokens -> balance 95)
        self.assertEqual(self.bill(account_id=1, statement_date='2026-10-28', due_date='2026-11-07').status_code, 302)
        self.assertEqual(self.wallet_balance(7), 95)

    def test_insufficient_balance_rolls_back_atomically_and_readings_stay_free(self):
        # Reduce manager 7 balance to 10 tokens (less than 20 minimum)
        self.session.execute(text('UPDATE ait_token_wallet SET balance = 10 WHERE user_id = 7'))
        self.session.commit(); self.conn.commit()
        before_stmts = self.session.execute(text('SELECT count(*) FROM bil_municipal_statement')).scalar()

        # Reconciling a new bill requires 20 tokens -> rejected with 402 and rolled back completely
        resp = self.bill(account_id=1, statement_date='2026-09-28', due_date='2026-10-07')
        self.assertEqual(resp.status_code, 402)
        self.assertIn('Insufficient tokens', resp.text)
        self.assertEqual(self.wallet_balance(7), 10)
        self.assertEqual(self.session.execute(text('SELECT count(*) FROM bil_municipal_statement')).scalar(), before_stmts)
        self.assertEqual(len(self.wallet_txns(7)), 0)

        # Even with 0 tokens, capturing meter readings remains completely FREE
        self.session.execute(text('UPDATE ait_token_wallet SET balance = 0 WHERE user_id = 7'))
        self.session.commit(); self.conn.commit()
        r_read = self.capture_post(self.readings_url, meter_id=1, reading_date='2026-09-30', reading_value='200')
        self.assertEqual(r_read.status_code, 302, r_read.text)
        self.assertEqual(self.wallet_balance(7), 0)
        self.assertEqual(len(self.wallet_txns(7)), 0)

        # Cross-manager isolation: manager 7 cannot charge manager 8's property 28
        with self.app.test_request_context():
            with self.assertRaises(Exception) as ctx:
                self.tokens.charge_meter_registration(28, [999], 0)
            self.assertEqual(getattr(ctx.exception, 'code', None), 403)
        self.assertEqual(self.wallet_balance(8), 50)

    def test_rent_reminder_removed_from_dashboard_and_property_owner_preserved_in_ledger(self):
        pm_hub_src = (ROOT / 'templates/program_billing/pm_hub.html').read_text(encoding='utf-8')
        po_src = (ROOT / 'templates/program_billing/property_owner.html').read_text(encoding='utf-8')
        ledger_src = (ROOT / 'templates/program_billing/pm_soa_ledger.html').read_text(encoding='utf-8')
        wallet_src = (ROOT / 'templates/wallet_topup.html').read_text(encoding='utf-8')

        self.assertNotIn('pm_soa_rent_reminders.html', pm_hub_src)
        self.assertNotIn('program_billing/menu.html', pm_hub_src)
        self.assertNotIn('pm_soa_rent_reminders.html', po_src)
        self.assertIn('pm_soa_rent_reminders.html', ledger_src)
        self.assertIn("subject_slug == 'billing'", wallet_src)
        self.assertIn('pm_property_id', wallet_src)


def load_tests(loader, tests, pattern):
    return unittest.TestSuite(
        Part4AUtilitiesTokenTests(name)
        for name in Part4AUtilitiesTokenTests.__dict__
        if name.startswith('test_')
    )


if __name__ == '__main__':
    unittest.main()
