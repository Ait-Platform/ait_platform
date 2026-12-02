"""Focused verification for Part 4B: Lease Hub & Ledger Hub SOA global Token Wallet charges."""
import copy
import io
import json
import unittest
import uuid
from unittest.mock import patch

from lxml import html
from sqlalchemy import text

import test_pm_lease_addendum_pdf as addendum_fixture
import test_pm_soa_banking as banking_fixture
from pm_token_test_fixture import install_pm_token_wallet_fixture


class Part4BLeaseHubTokenTests(unittest.TestCase):
    stored = addendum_fixture.AddendumPDFTests.stored
    payload = addendum_fixture.AddendumPDFTests.payload
    pdf = addendum_fixture.AddendumPDFTests.pdf
    sender = addendum_fixture.AddendumPDFTests.sender
    history_doc_url = addendum_fixture.AddendumPDFTests.history_doc_url
    sql = addendum_fixture.AddendumPDFTests.sql
    ledger = addendum_fixture.AddendumPDFTests.ledger
    signed = addendum_fixture.AddendumPDFTests.signed

    def setUp(self):
        addendum_fixture.AddendumPDFTests.setUp(self)
        self.tokens = install_pm_token_wallet_fixture(self, balances={7: 100, 8: 100}, create_audit_table=True)

        # Rebind lease_history endpoint to our history_env (which has locked/update_locked/now)
        from test_pm_lease_lessee_persistence import functions
        functions('app/program_billing/lease_history.py', {'history'}, self.history_env)
        self.app._got_first_request = False
        self.app.view_functions['history'] = self.history_env['history']
        self.app.view_functions['billing_bp.lease_history'] = self.history_env['history']
        # Stub links referenced by lease_history.html / lease_submenu.html if missing
        for endpoint, path in [
            ('lease_sc_word', '/stub/sc-word/<int:property_id>'),
            ('lease_sc_filed_pdf', '/stub/sc-filed/<int:property_id>/<uuid:document_id>'),
            ('lease_kit_pdf', '/stub/kit-pdf/<int:property_id>'),
            ('lease_kit_email', '/stub/kit-email/<int:property_id>'),
            ('lease_signed_copy', '/stub/signed-copy/<int:property_id>'),
        ]:
            if 'billing_bp.' + endpoint not in self.app.view_functions:
                self.app.add_url_rule(path, endpoint='billing_bp.' + endpoint, view_func=lambda **kw: '')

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

    def new_draft(self, lease_kind=None):
        new_id = uuid.uuid4()
        items = copy.deepcopy(self.stored()['items'])
        items.pop('_lease_finalisation', None)
        items.pop('_lease_history', None)
        if lease_kind:
            items['_lease_kind'] = lease_kind
        else:
            items.pop('_lease_kind', None)
        self.session.execute(
            text(
                'INSERT INTO bil_lease_draft(id, property_id, manager_id, source_version, items, version, status, registration_token) '
                'SELECT :new_id, property_id, manager_id, source_version, CAST(:items AS jsonb), 1, status, :tok '
                'FROM bil_lease_draft WHERE id = :old_id'
            ),
            {'new_id': new_id, 'items': json.dumps(items), 'tok': uuid.uuid4(), 'old_id': self.draft},
        )
        self.session.commit()
        return new_id

    def test_new_lease_renewal_finalisation_regeneration_free_and_insufficient_balance(self):
        # 1) Viewing Output while in draft is free (0 tokens)
        page = self.client.get(f'/billing/leases/property/26/history?draft_id={self.draft}')
        self.assertEqual(page.status_code, 200, page.text)
        self.assertIn('id="finalise-lease-button"', page.text)
        self.assertEqual(self.wallet_balance(7), 100)

        # 2) Finalising a New Lease Agreement deducts 20 tokens atomically
        fin = self.client.post(
            f'/billing/leases/property/26/history?draft_id={self.draft}',
            data={'csrf_token': self.csrf, 'action': 'finalise_lease', 'lease_kind': 'new_lease'},
        )
        self.assertEqual(fin.status_code, 302, fin.text)
        self.assertEqual(self.wallet_balance(7), 80)
        txns = self.wallet_txns(7)
        self.assertEqual(len(txns), 1)
        self.assertEqual(txns[0][0], -20)
        self.assertIn('Property Management', txns[0][1])
        self.assertIn('(#26)', txns[0][1])
        self.assertIn('New Lease Agreement', txns[0][1])

        # Badge shown and re-finalisation / viewing finalised Output costs 0 tokens
        after = self.client.get(f'/billing/leases/property/26/history?draft_id={self.draft}')
        self.assertIn('Finalised Lease Agreement', after.text)
        self.assertNotIn('id="finalise-lease-button"', after.text)
        replay = self.client.post(
            f'/billing/leases/property/26/history?draft_id={self.draft}',
            data={'csrf_token': self.csrf, 'action': 'finalise_lease', 'lease_kind': 'new_lease'},
        )
        self.assertEqual(replay.status_code, 302)
        self.assertEqual(self.wallet_balance(7), 80)
        self.assertEqual(len(self.wallet_txns(7)), 1)

        # 3) Lease Renewal draft is free until finalised, then deducts 20 tokens once
        renewal_id = self.new_draft(lease_kind='renewal')
        self.assertEqual(self.wallet_balance(7), 80)
        ren_fin = self.client.post(
            f'/billing/leases/property/26/history?draft_id={renewal_id}',
            data={'csrf_token': self.csrf, 'action': 'finalise_lease', 'lease_kind': 'renewal'},
        )
        self.assertEqual(ren_fin.status_code, 302, ren_fin.text)
        self.assertEqual(self.wallet_balance(7), 60)
        self.assertIn('Lease Renewal', self.wallet_txns(7)[-1][1])
        self.assertEqual(self.wallet_txns(7)[-1][0], -20)

        # 4) Historical pre-4B signed_original lease is never retrospectively charged
        hist_id = self.new_draft()
        self.draft = hist_id
        self.signed()
        self.assertEqual(self.wallet_balance(7), 60)
        hist_page = self.client.get(f'/billing/leases/property/26/history?draft_id={hist_id}')
        self.assertIn('Historical signed copy on file', hist_page.text)
        hist_post = self.client.post(
            f'/billing/leases/property/26/history?draft_id={hist_id}',
            data={'csrf_token': self.csrf, 'action': 'finalise_lease', 'lease_kind': 'new_lease'},
        )
        self.assertEqual(hist_post.status_code, 302)
        self.assertEqual(self.wallet_balance(7), 60)

        # 5) Insufficient balance (< 20 tokens) blocks finalisation with 402 & rolls back cleanly
        low_id = self.new_draft()
        self.session.execute(text('UPDATE ait_token_wallet SET balance = 15 WHERE user_id = 7'))
        self.session.commit()
        blocked = self.client.post(
            f'/billing/leases/property/26/history?draft_id={low_id}',
            data={'csrf_token': self.csrf, 'action': 'finalise_lease', 'lease_kind': 'new_lease'},
        )
        self.assertEqual(blocked.status_code, 402, blocked.text)
        self.assertIn('Insufficient tokens', blocked.text)
        self.assertEqual(self.wallet_balance(7), 15)
        stored_items = self.session.execute(
            text('SELECT items FROM bil_lease_draft WHERE id = :id'),
            {'id': low_id},
        ).scalar()
        self.assertNotIn('_lease_finalisation', stored_items)

        # 6) Central Admin tariff update applies prospectively
        self.session.execute(text(
            "UPDATE universal_token_tariff SET base_token_cost = 25 "
            "WHERE program_slug = 'billing' AND action_name = 'lease_new_agreement'"
        ))
        self.session.execute(text('UPDATE ait_token_wallet SET balance = 40 WHERE user_id = 7'))
        self.session.commit()
        updated = self.client.post(
            f'/billing/leases/property/26/history?draft_id={low_id}',
            data={'csrf_token': self.csrf, 'action': 'finalise_lease', 'lease_kind': 'new_lease'},
        )
        self.assertEqual(updated.status_code, 302, updated.text)
        self.assertEqual(self.wallet_balance(7), 15)
        self.assertEqual(self.wallet_txns(7)[-1][0], -25)

    def test_addendum_finalisation_preview_free_insufficient_balance_and_storage_rollback(self):
        self.assertEqual(self.signed().status_code, 302)
        original = self.ledger()['documents'][0]
        self.assertEqual(self.wallet_balance(7), 100)

        # 1) Previewing an addendum is free (0 tokens)
        prev = self.client.post(
            f'/billing/leases/property/26/addendum?draft_id={self.draft}',
            data={'csrf_token': self.csrf, 'action': 'addendum_preview', 'wording': 'Draft preview wording.'},
        )
        self.assertEqual(prev.status_code, 200)
        self.assertEqual(self.wallet_balance(7), 100)

        # 2) Saving a new Addendum PDF (create_pdf) deducts 10 tokens atomically
        resp = self.client.post(
            f'/billing/leases/property/26/addendum?draft_id={self.draft}',
            data={
                'csrf_token': self.csrf,
                'action': 'create_pdf',
                'original_id': original['id'],
                'wording': 'Rent increases to ZAR 2500 effective next month.',
            },
        )
        self.assertEqual(resp.status_code, 302, resp.text)
        self.assertEqual(self.wallet_balance(7), 90)
        self.assertEqual(self.wallet_txns(7)[-1][0], -10)
        self.assertIn('Lease Addendum #1', self.wallet_txns(7)[-1][1])

        # Opening & downloading an existing saved addendum is free (0 tokens)
        saved_entry = self.ledger()['documents'][-1]
        self.assertEqual(self.client.get(self.history_doc_url(saved_entry['id'])).status_code, 200)
        self.assertEqual(self.client.get(self.history_doc_url(saved_entry['id'], '/download')).status_code, 200)
        self.assertEqual(self.wallet_balance(7), 90)

        # 3) Insufficient balance (< 10 tokens) blocks addendum with 402 and creates no document
        self.session.execute(text('UPDATE ait_token_wallet SET balance = 5 WHERE user_id = 7'))
        self.session.commit()
        docs_before = len(self.ledger()['documents'])
        blocked = self.client.post(
            f'/billing/leases/property/26/addendum?draft_id={self.draft}',
            data={
                'csrf_token': self.csrf,
                'action': 'create_pdf',
                'original_id': original['id'],
                'wording': 'Blocked addendum due to low balance.',
            },
        )
        self.assertEqual(blocked.status_code, 402, blocked.text)
        self.assertIn('Insufficient tokens', blocked.text)
        self.assertEqual(self.wallet_balance(7), 5)
        self.assertEqual(len(self.ledger()['documents']), docs_before)

        # 4) Failed storage upload deducts 0 tokens
        self.session.execute(text('UPDATE ait_token_wallet SET balance = 50 WHERE user_id = 7'))
        self.session.commit()
        from app.program_billing import lease_storage
        with patch.object(lease_storage, 'upload', side_effect=RuntimeError('R2 down')):
            failed = self.client.post(
                f'/billing/leases/property/26/addendum?draft_id={self.draft}',
                data={
                    'csrf_token': self.csrf,
                    'action': 'create_pdf',
                    'original_id': original['id'],
                    'wording': 'Upload fails before publish.',
                },
            )
        self.assertEqual(failed.status_code, 503)
        self.assertEqual(self.wallet_balance(7), 50)


class Part4BSOATokenTests(unittest.TestCase):
    select = banking_fixture.BankingSOATests.select

    def setUp(self):
        banking_fixture.BankingSOATests.setUp(self)
        self.tokens = install_pm_token_wallet_fixture(self, balances={7: 100, 8: 100}, create_audit_table=False)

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

    def finalise_soa(self, tenant_id=11, month='2026-10', date_from=None, date_to=None):
        query = f'?month={month}'
        if date_from:
            query += f'&from={date_from}'
        if date_to:
            query += f'&to={date_to}'
        url = f'/manager/tenant_accounts/26/tenant/{tenant_id}/statement'
        page = self.client.get(url + query, headers=self.headers)
        self.assertEqual(page.status_code, 200, page.text)
        tree = html.fromstring(page.data)
        forms = tree.xpath('//*[@id="statement-finalise-form"]')
        self.assertTrue(forms, 'Expected finalise SOA form on statement page')
        data = {e.get('name'): e.get('value', '') for e in forms[0].xpath('.//input')}
        return self.client.post(url, data=data, headers=self.headers)

    def test_soa_finalisation_per_debtor_per_month_idempotent_historical_and_insufficient_balance(self):
        self.assertEqual(self.select().status_code, 204)
        self.assertEqual(self.wallet_balance(7), 100)

        # 1) Routine ledger viewing / SOA preview is completely free
        preview = self.client.get(self.statement_url() + '?month=2026-10', headers=self.headers)
        self.assertEqual(preview.status_code, 200)
        self.assertEqual(self.wallet_balance(7), 100)

        # 2) Finalising October SOA for Debtor 11 deducts 10 tokens atomically
        res1 = self.finalise_soa(tenant_id=11, month='2026-10')
        self.assertEqual(res1.status_code, 302, res1.text)
        self.assertEqual(self.wallet_balance(7), 90)
        txns = self.wallet_txns(7)
        self.assertEqual(len(txns), 1)
        self.assertEqual(txns[0][0], -10)
        self.assertIn('Property Management', txns[0][1])
        self.assertIn('(#26)', txns[0][1])
        self.assertIn('Statement of Account', txns[0][1])
        self.assertIn('2026-10', txns[0][1])

        # 3) Regenerating / viewing or re-finalising another slice in the SAME already-charged month costs 0 tokens
        after = self.client.get(self.statement_url() + '?month=2026-10', headers=self.headers)
        self.assertIn('Finalised SOA', after.text)
        res_same_month_slice = self.finalise_soa(
            tenant_id=11, month='2026-10', date_from='2026-10-01', date_to='2026-10-15'
        )
        self.assertEqual(res_same_month_slice.status_code, 302, res_same_month_slice.text)
        self.assertEqual(self.wallet_balance(7), 90)
        self.assertEqual(len(self.wallet_txns(7)), 1)

        # 4) Second debtor (44) on the same property in 2026-10 incurs its own 10 tokens
        self.session.execute(text('UPDATE bil_tenant SET property_id = 26 WHERE id = 44'))
        self.session.execute(text(
            "INSERT INTO bil_tenant_ledger(tenant_id, txn_date, description, kind, amount, ref) "
            "VALUES (44, '2026-10-01', 'Monthly Rent', 'charge', 1000, 'D0001')"
        ))
        self.session.commit()
        res_debtor2 = self.finalise_soa(tenant_id=44, month='2026-10')
        self.assertEqual(res_debtor2.status_code, 302, res_debtor2.text)
        self.assertEqual(self.wallet_balance(7), 80)

        # 5) Historical pre-Part 4B finalised SOA (soa_finalised with no pm_token_soa receipt) is free
        self.session.execute(text(
            "INSERT INTO bil_utilities_capture_audit(property_id, kind, record_id, actor_id, after_data) "
            "VALUES (26, 'soa_finalised', 11, 7, CAST(:d AS json))"
        ), {'d': json.dumps({
            'month': '2026-09',
            'start': '2026-09-01',
            'end': '2026-09-15',
            'locked_through_date': '2026-09-15',
            'locked_entry_ids': [],
            'statement_snapshot': {
                'month': '2026-09', 'start': '2026-09-01', 'end': '2026-09-15',
                'opening': '0.00', 'debits': '0.00', 'credits': '0.00', 'closing': '0.00',
                'entries': [],
            },
            'finalised_at': '2026-09-16T00:00:00+00:00',
            'finalised_by_name': 'Historical Admin',
        })})
        self.session.commit()
        res_hist = self.finalise_soa(tenant_id=11, month='2026-09')
        self.assertEqual(res_hist.status_code, 302, res_hist.text)
        self.assertEqual(self.wallet_balance(7), 80)

        # 6) Insufficient balance (< 10 tokens) on new month (2026-11) blocks with 402 & rolls back cleanly
        self.session.execute(text('UPDATE ait_token_wallet SET balance = 9 WHERE user_id = 7'))
        self.session.commit()
        blocked = self.finalise_soa(tenant_id=11, month='2026-11')
        self.assertEqual(blocked.status_code, 402, blocked.text)
        self.assertIn('Insufficient tokens', blocked.text)
        self.assertEqual(self.wallet_balance(7), 9)
        nov_rows = self.session.execute(text(
            "SELECT count(*) FROM bil_utilities_capture_audit "
            "WHERE property_id = 26 AND record_id = 11 AND kind = 'soa_finalised' AND after_data->>'month' = '2026-11'"
        )).scalar()
        self.assertEqual(nov_rows, 0)

        # 7) Central tariff update applies prospectively for 2026-11
        self.session.execute(text(
            "UPDATE universal_token_tariff SET base_token_cost = 15 "
            "WHERE program_slug = 'billing' AND action_name = 'soa_finalisation'"
        ))
        self.session.execute(text('UPDATE ait_token_wallet SET balance = 25 WHERE user_id = 7'))
        self.session.commit()
        res_nov = self.finalise_soa(tenant_id=11, month='2026-11')
        self.assertEqual(res_nov.status_code, 302, res_nov.text)
        self.assertEqual(self.wallet_balance(7), 10)
        self.assertEqual(self.wallet_txns(7)[-1][0], -15)

        # 8) Cross-manager isolation: Manager 8 cannot charge Manager 7's property
        self.user.id = 8
        with self.app.test_request_context():
            with self.assertRaises(Exception) as ctx:
                self.tokens.charge_soa_finalisation(26, 11, '2026-12', session=self.session)
            self.assertEqual(getattr(ctx.exception, 'code', None), 403)
        self.user.id = 7
        self.assertEqual(self.wallet_balance(7), 10)
        self.assertEqual(self.wallet_balance(8), 100)


if __name__ == '__main__':
    unittest.main()
