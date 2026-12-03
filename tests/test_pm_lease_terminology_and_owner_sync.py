"""Focused verification for:
1. Lease terminology: LESSORS -> LESSOR(S) and LESSEES -> LESSEE(S) consistently
   across lease previews (Cover, Certificate, Full Lease) and generated documents
   (Word .docx and PDF) without altering substantive lease clauses.
2. Owner synchronisation (verified with Dale scenario in guarded TEMP PostgreSQL):
   - Changes saved in Property & Owner automatically reflect in existing
     unfinalised leases across Data Capture, Cover, Certificate, Signatures,
     Full Lease, Word, and PDF output.
   - Uses full registered owner name, never Collective Owner Name or short name.
   - Ownership changes require explicit confirmation of an appointed representative
     rather than silently retaining or replacing them.
   - Preserves debtor codes, tenant details, financial details, period, premises,
     and all other captured lease data.
   - Never retrospectively alters finalised or signed leases.
"""
import importlib
import json
import sys
import unittest
import uuid
from datetime import date, datetime, timezone
from io import BytesIO
from pathlib import Path
from unittest.mock import patch
from zipfile import ZipFile

from lxml import etree, html
from sqlalchemy import text

import test_pm_lessor_rep_and_debtor_code as rep_fixture

ROOT = Path(__file__).resolve().parents[1]


def _docx_visible_text(payload):
    with ZipFile(BytesIO(payload)) as zf:
        root = etree.fromstring(zf.read('word/document.xml'))
    w = '{http://schemas.openxmlformats.org/wordprocessingml/2006/main}'
    return ' '.join(el.text or '' for el in root.findall('.//' + w + 't'))


class LeaseTerminologyAndOwnerSyncTests(rep_fixture.LessorRepresentativeAndDebtorCodeTests):
    def setUp(self):
        super().setUp()

        # Provision REAL ownership TEMP tables on guarded local PostgreSQL (ait_local_db)
        # so Property & Owner routes (owner_edit, owner_assign, owner_assignment_edit) run end-to-end.
        self.conn.exec_driver_sql(
            'CREATE TEMP TABLE IF NOT EXISTS bil_owner_identity ('
            'id serial PRIMARY KEY, identity_type varchar(16) NOT NULL, '
            'display_name varchar(200) NOT NULL, identity_number varchar(80), '
            'email varchar(255), phone varchar(50), residential_address text, '
            'postal_address text, created_by integer NOT NULL, '
            'created_at timestamptz DEFAULT now())'
        )
        self.conn.exec_driver_sql(
            'CREATE TEMP TABLE IF NOT EXISTS bil_property_ownership ('
            'id serial PRIMARY KEY, property_id integer NOT NULL, '
            'owner_id integer NOT NULL, created_by integer NOT NULL, '
            'ownership_percentage numeric(5,2) NOT NULL DEFAULT 100.00, '
            'supersedes_id integer, effective_from date DEFAULT CURRENT_DATE, '
            'effective_to date, owner_identity_snapshot jsonb, '
            'created_at timestamptz DEFAULT now())'
        )
        self.conn.exec_driver_sql(
            "INSERT INTO alembic_version(version_num) VALUES ('pm_owner_002') ON CONFLICT DO NOTHING"
        )
        # Seed Dale property (id=31) for Manager 7
        self.conn.exec_driver_sql(
            "INSERT INTO bil_property(id, name, address, manager_id, is_archived) "
            "VALUES (31, 'Dale', '14 Dale Road, Westville', 7, false) ON CONFLICT DO NOTHING"
        )
        # Seed Dale initial registered owner (id=101, assignment=201)
        self.conn.exec_driver_sql(
            "INSERT INTO bil_owner_identity(id, identity_type, display_name, identity_number, "
            "email, phone, residential_address, postal_address, created_by) "
            "VALUES (101, 'individual', 'Priya Govender Original', '7203045009081', "
            "'priya@example.com', '0825550101', '14 Dale Road', 'PO Box 14', 7)"
        )
        self.conn.exec_driver_sql(
            "INSERT INTO bil_property_ownership(id, property_id, owner_id, created_by, "
            "ownership_percentage, effective_from, effective_to) "
            "VALUES (201, 31, 101, 7, 100.00, CURRENT_DATE, NULL)"
        )
        # Seed a Collective Owner Name AND Owner Short Name for Dale to prove leases NEVER use them
        self.conn.exec_driver_sql(
            "INSERT INTO bil_utilities_capture_audit(property_id, kind, record_id, actor_id, after_data) "
            "VALUES (31, 'collective_owner', 31, 7, "
            "'{\"collective_owner_name\": \"Dale Family Collective Alias\"}'::json)"
        )
        self.conn.exec_driver_sql(
            "INSERT INTO bil_utilities_capture_audit(property_id, kind, record_id, actor_id, after_data) "
            "VALUES (31, 'owner_short_name', 101, 7, "
            "'{\"short_name\": \"P. Gov Short\"}'::json)"
        )
        # Seed Dale tenant MAR014
        self.conn.exec_driver_sql(
            "INSERT INTO bil_tenant (id, manager_id, property_id, party_type, name, identity_number, "
            "address, email, phone, notes, customer_code) "
            "VALUES (41, 7, 31, 'natural_person', 'Mary Ndlovu', '9001015009081', "
            "'10 Main Rd', 'mary@example.com', '0821110000', "
            "'[AIT Tenant Reference: TR-0000000000000041]', 'MAR014')"
        )
        self.conn.commit()

        # Reload real owner_management module and wire its routes + live DB owner_rows
        sys.modules.pop('app.program_billing.owner_management', None)
        self.owner_mgmt = importlib.import_module('app.program_billing.owner_management')
        self.lease_kit_pdf = importlib.import_module('app.program_billing.lease_kit_pdf')

        p_en = patch.object(self.owner_mgmt, 'owners_enabled', return_value=True)
        p_reads = patch.object(self.owner_mgmt, 'owner_reads_available', return_value=True)
        p_wf = patch.object(self.lease_workflow, 'owners_for', side_effect=lambda pid: self.owner_mgmt.owner_rows(pid))
        p_en.start(); self.addCleanup(p_en.stop)
        p_reads.start(); self.addCleanup(p_reads.stop)
        p_wf.start(); self.addCleanup(p_wf.stop)

        self.app._got_first_request = False
        self.app.root_path = str(ROOT / 'app')
        for rule, ep, fn, methods in (
            ('/billing/property-owner/<int:property_id>/owners', 'billing_bp.owner_assign', self.owner_mgmt.owner_assign, ['POST']),
            ('/billing/property-owner/owners/<int:owner_id>', 'billing_bp.owner_edit', self.owner_mgmt.owner_edit, ['PATCH']),
            ('/billing/property-owner/<int:property_id>/assignments/<int:assignment_id>', 'billing_bp.owner_assignment_edit', self.owner_mgmt.owner_assignment_edit, ['PATCH', 'DELETE']),
        ):
            if ep in self.app.view_functions:
                self.app.view_functions[ep] = fn
            else:
                self.app.add_url_rule(rule, endpoint=ep, view_func=fn, methods=methods)

    def _insert_dale_draft(self, *, owners_snapshot=None, representative=None, finalised=False, signed=False):
        draft_id = uuid.uuid4()
        items = {
            's1-01': {'value': f'LEASE-{draft_id}'},
            '_contracting_lessors': {
                'identities': owners_snapshot if owners_snapshot is not None else [
                    {
                        'owner_id': 101,
                        'type': 'individual',
                        'name': 'Priya Govender Original',
                        'identity_number': '7203045009081',
                        'identity_source': 'bil_owner',
                    }
                ]
            },
            '_parties': {
                'lessees': [
                    {
                        'tenant_id': 41,
                        'party_type': 'natural_person',
                        'legal_name': 'Mary Ndlovu',
                        'identity_number': '9001015009081',
                        'address': '10 Main Rd',
                        'email': 'mary@example.com',
                        'phone': '0821110000',
                        'tenant_reference': 'TR-0000000000000041',
                        'debtor_code': 'MAR014',
                        'identity_source': 'bil_tenant',
                    }
                ],
                'lessee': {
                    'tenant_id': 41,
                    'party_type': 'natural_person',
                    'legal_name': 'Mary Ndlovu',
                    'identity_number': '9001015009081',
                    'tenant_reference': 'TR-0000000000000041',
                    'debtor_code': 'MAR014',
                },
            },
            '_premises': {
                'leased_portion_description': 'Room D1',
                'lease_scope': 'Portion of property',
            },
            '_period': {
                'commencement_date': '2026-05-01',
                'duration_months': '12',
                'expiry_date': '2027-04-30',
            },
            '_amounts': {
                'monthly_rent': 'R 8,500.00',
                'deposit_amount': 'R 17,000.00',
            },
        }
        if representative is not None:
            items['_parties']['lessor'] = dict(representative)
        if finalised:
            items['_lease_finalisation'] = {
                'finalised_at': '2026-04-15T09:00:00+00:00',
                'finalised_by': 7,
            }
        if signed:
            items['_lease_history'] = {
                'documents': [
                    {
                        'kind': 'signed_original',
                        'state': 'available',
                        'filename': 'dale-signed.pdf',
                    }
                ]
            }
        self.conn.execute(
            text(
                'INSERT INTO bil_lease_draft (id, property_id, manager_id, registration_token, source_version, items, version, status) '
                'VALUES (:id, 31, 7, :tok, :src, CAST(:items AS jsonb), 1, :status)'
            ),
            {
                'id': draft_id,
                'tok': uuid.uuid4(),
                'src': self.lease_snapshot.CATALOG['version'],
                'items': json.dumps(items),
                'status': 'draft',
            },
        )
        self.conn.commit()
        return str(draft_id)

    def _render_pdf_html(self, draft_id, component):
        """Capture the exact HTML fed to the PDF renderer for a Dale component."""
        captured = {}

        def _fake_html_to_pdf(rendered_html):
            captured['html'] = rendered_html
            return b'%PDF-1.4\n'

        with self.app.test_request_context(f'/billing/leases/property/31/view?draft_id={draft_id}&component={component}'):
            # Sign in manager 7 on test request context
            from flask_login import login_user
            login_user(self.app.login_manager._user_callback('7'))
            ctx = self.lease_kit.preview_context(31)
            with patch('app.utils.pdf_render.html_to_pdf_bytes', side_effect=_fake_html_to_pdf), \
                 patch.object(self.lease_kit_pdf, 'stable_review_pdf', side_effect=lambda b: b):
                self.lease_kit_pdf.html_pdf(component, ctx)
        return captured['html'], ctx

    def test_lease_terminology_uses_lessor_s_and_lessee_s_across_previews_docx_and_pdf(self):
        # Add a second registered owner to Dale so the multi-lessor global representative note also renders
        self.conn.exec_driver_sql(
            "INSERT INTO bil_owner_identity(id, identity_type, display_name, identity_number, "
            "email, phone, residential_address, postal_address, created_by) "
            "VALUES (102, 'individual', 'Kiran Govender', '7506065009083', "
            "'kiran@example.com', '0825550102', '14 Dale Road', 'PO Box 14', 7)"
        )
        self.conn.exec_driver_sql(
            "INSERT INTO bil_property_ownership(id, property_id, owner_id, created_by, "
            "ownership_percentage, effective_from, effective_to) "
            "VALUES (202, 31, 102, 7, 50.00, CURRENT_DATE, NULL)"
        )
        self.conn.commit()
        draft_id = self._insert_dale_draft(
            owners_snapshot=[
                {'owner_id': 101, 'type': 'individual', 'name': 'Priya Govender Original', 'identity_number': '7203045009081', 'identity_source': 'bil_owner'},
                {'owner_id': 102, 'type': 'individual', 'name': 'Kiran Govender', 'identity_number': '7506065009083', 'identity_source': 'bil_owner'},
            ],
            representative={
                'signatory_name': 'Suresh Patel',
                'signatory_identity_number': '7505055009088',
                'signatory_capacity': 'Authorised Representative',
            }
        )

        # 1. Cover, Certificate, and Full Lease HTML previews
        for comp in ('cover', 'certificate', 'lease'):
            resp = self.client.get(f'/billing/leases/property/31/view?draft_id={draft_id}&component={comp}')
            self.assertEqual(resp.status_code, 200, resp.text)
            self.assertIn('LESSOR(S)', resp.text)
            self.assertIn('LESSEE(S)', resp.text)
            self.assertNotIn('>LESSORS<', resp.text)
            self.assertNotIn('>LESSEES<', resp.text)
            if comp in ('certificate', 'lease'):
                self.assertIn('Recorded representative for Lessor(s)', resp.text)
                self.assertNotIn('Recorded representative for Lessors', resp.text)

        # 2. PDF HTML output for Cover and Certificate
        for comp in ('cover', 'certificate'):
            pdf_html, _ = self._render_pdf_html(draft_id, comp)
            self.assertIn('LESSOR(S)', pdf_html)
            self.assertIn('LESSEE(S)', pdf_html)
            self.assertNotIn('>LESSORS<', pdf_html)
            self.assertNotIn('>LESSEES<', pdf_html)

        # 3. Generated Word .docx output (without modifying the SHA-256-locked template on disk)
        with self.app.test_request_context(f'/billing/leases/property/31/certificate/word?draft_id={draft_id}'):
            from flask_login import login_user
            login_user(self.app.login_manager._user_callback('7'))
            _, _, docx_bytes, _ = self.lease_cert_view.payload(31)
        docx_text = _docx_visible_text(docx_bytes)
        self.assertIn('LESSOR(S)', docx_text)
        self.assertNotRegex(docx_text, r'\bLESSORS\b')
        self.assertNotRegex(docx_text, r'\bLESSEES\b')
        self.assertIn('Priya Govender Original', docx_text)

    def test_dale_owner_changes_sync_unfinalised_leases_require_rep_confirmation_and_preserve_finalised_leases(self):
        # Create three Dale leases:
        # 1. Unfinalised draft with an appointed representative (Priya Govender Original)
        unfinalised_id = self._insert_dale_draft(
            representative={
                'owner_id': 101,
                'signatory_name': 'Priya Govender Original',
                'signatory_identity_number': '7203045009081',
                'signatory_capacity': 'Owner',
                'capacity_confirmed': True,
            }
        )
        # 2. Finalised lease (must NEVER be altered retrospectively)
        finalised_id = self._insert_dale_draft(
            representative={
                'owner_id': 101,
                'signatory_name': 'Priya Govender Original',
                'signatory_identity_number': '7203045009081',
                'signatory_capacity': 'Owner',
                'capacity_confirmed': True,
            },
            finalised=True,
        )
        # 3. Signed lease (must NEVER be altered retrospectively)
        signed_id = self._insert_dale_draft(
            representative={
                'owner_id': 101,
                'signatory_name': 'Priya Govender Original',
                'signatory_identity_number': '7203045009081',
                'signatory_capacity': 'Owner',
                'capacity_confirmed': True,
            },
            signed=True,
        )

        # --- Step A: Edit owner 101's full registered name in Property & Owner ---
        edit_resp = self.client.patch(
            '/billing/property-owner/owners/101',
            json={
                'property_id': 31,
                'type': 'individual',
                'name': 'Priya Govender-Naidoo Full Legal Name',
                'identity_number': '7203045009081',
                'email': 'priya@example.com',
                'phone': '0825550101',
                'residential_address': '14 Dale Road',
                'postal_address': 'PO Box 14',
            },
        )
        self.assertEqual(edit_resp.status_code, 200, edit_resp.text)

        # --- Step B: Add a second registered co-owner to Dale in Property & Owner ---
        assign_resp = self.client.post(
            '/billing/property-owner/31/owners',
            json={
                'type': 'individual',
                'name': 'Rohan Naidoo Full Legal Name',
                'identity_number': '7408125009082',
                'email': 'rohan@example.com',
                'phone': '0825550202',
                'residential_address': '14 Dale Road',
                'postal_address': 'PO Box 14',
                'percentage': '50',
            },
        )
        self.assertEqual(assign_resp.status_code, 200, assign_resp.text)

        # Verify DB state: unfinalised draft synced AND flagged representative_confirmation_required
        unfin_items = self.conn.execute(
            text('SELECT items FROM bil_lease_draft WHERE id=:id'), {'id': uuid.UUID(unfinalised_id)}
        ).scalar_one()
        lessor_names = [row['name'] for row in unfin_items['_contracting_lessors']['identities']]
        self.assertEqual(
            set(lessor_names),
            {'Priya Govender-Naidoo Full Legal Name', 'Rohan Naidoo Full Legal Name'},
        )
        self.assertEqual(len(lessor_names), 2)
        self.assertTrue(unfin_items['_parties']['lessor']['representative_confirmation_required'])
        self.assertFalse(unfin_items['_parties']['lessor']['capacity_confirmed'])
        # Previously recorded rep is NOT silently overwritten with Rohan or new name
        self.assertEqual(unfin_items['_parties']['lessor']['signatory_name'], 'Priya Govender Original')

        # Verify debtor code, tenant details, financial amounts, premises, and period are 100% preserved
        self.assertEqual(unfin_items['_parties']['lessees'][0]['debtor_code'], 'MAR014')
        self.assertEqual(unfin_items['_parties']['lessees'][0]['tenant_reference'], 'TR-0000000000000041')
        self.assertEqual(unfin_items['_parties']['lessees'][0]['legal_name'], 'Mary Ndlovu')
        self.assertEqual(unfin_items['_amounts']['monthly_rent'], 'R 8,500.00')
        self.assertEqual(unfin_items['_amounts']['deposit_amount'], 'R 17,000.00')
        self.assertEqual(unfin_items['_premises']['leased_portion_description'], 'Room D1')
        self.assertEqual(unfin_items['_period']['commencement_date'], '2026-05-01')

        # Verify Data Capture -> Parties shows synced full legal names, NOT Collective Owner Name / Short Name,
        # AND displays the amber representative confirmation notice
        parties_resp = self.client.get(f'/billing/leases/property/31/certificate/parties?draft_id={unfinalised_id}')
        self.assertEqual(parties_resp.status_code, 200, parties_resp.text)
        ptree = html.fromstring(parties_resp.data)
        self.assertIn('Priya Govender-Naidoo Full Legal Name', parties_resp.text)
        self.assertIn('Rohan Naidoo Full Legal Name', parties_resp.text)
        self.assertNotIn('Dale Family Collective Alias', parties_resp.text)
        self.assertNotIn('P. Gov Short', parties_resp.text)
        self.assertIn('MAR014', parties_resp.text)
        notice_el = ptree.get_element_by_id('lessor-rep-confirm-notice')
        self.assertIsNone(notice_el.get('hidden'))
        self.assertIn('Property ownership has changed', notice_el.text_content())

        # Verify Data Capture -> Signing Particulars also reflects both updated owners
        signing_cap = self.client.get(f'/billing/leases/property/31/certificate/signing?draft_id={unfinalised_id}')
        self.assertEqual(signing_cap.status_code, 200, signing_cap.text)
        self.assertIn('Priya Govender-Naidoo Full Legal Name', signing_cap.text)
        self.assertIn('Rohan Naidoo Full Legal Name', signing_cap.text)

        # Verify Cover, Certificate, Signatures, Full Lease previews all show updated full legal names,
        # NEVER Collective Owner Name, show confirmation notice, and DO NOT silently render stale rep
        for comp in ('cover', 'certificate', 'signature', 'lease'):
            view_resp = self.client.get(f'/billing/leases/property/31/view?draft_id={unfinalised_id}&component={comp}')
            self.assertEqual(view_resp.status_code, 200, view_resp.text)
            vtree = html.fromstring(view_resp.data)
            self.assertIsNotNone(vtree.get_element_by_id('lease-rep-confirm-notice'))
            self.assertNotIn('Dale Family Collective Alias', view_resp.text)
            self.assertNotIn('P. Gov Short', view_resp.text)
            self.assertNotIn('Priya Govender Original', view_resp.text)
            self.assertIn('MAR014', view_resp.text)
            if comp in ('cover', 'certificate', 'lease'):
                self.assertIn('Priya Govender-Naidoo Full Legal Name', view_resp.text)
                self.assertIn('Rohan Naidoo Full Legal Name', view_resp.text)

        # Verify PDF HTML for Cover, Certificate, and Signatures matches synced owners & suppresses unconfirmed rep
        for comp in ('cover', 'certificate', 'signature'):
            pdf_html, _ = self._render_pdf_html(unfinalised_id, comp)
            self.assertNotIn('Dale Family Collective Alias', pdf_html)
            self.assertNotIn('Priya Govender Original', pdf_html)
            if comp in ('cover', 'certificate'):
                self.assertIn('Priya Govender-Naidoo Full Legal Name', pdf_html)
                self.assertIn('Rohan Naidoo Full Legal Name', pdf_html)

        # --- Step C: Manager explicitly confirms/updates the representative via Edit Representative ---
        draft_version = self.conn.execute(
            text('SELECT version FROM bil_lease_draft WHERE id=:id'), {'id': uuid.UUID(unfinalised_id)}
        ).scalar_one()
        confirm_resp = self.client.post(
            f'/billing/leases/property/31/certificate/parties?draft_id={unfinalised_id}',
            data={
                'action': 'save_lessor_representative',
                'draft_id': unfinalised_id,
                'version': str(draft_version),
                'registration_token': str(uuid.uuid4()),
                'lessor_owner_id': '101',
                'lessor_signatory_name': 'Priya Govender-Naidoo Full Legal Name',
                'lessor_signatory_identity_number': '7203045009081',
                'lessor_signatory_capacity': 'Co-Owner',
            },
            headers={'Accept': 'application/json', 'X-Requested-With': 'fetch'},
        )
        self.assertEqual(confirm_resp.status_code, 200, confirm_resp.text)
        self.assertTrue(confirm_resp.get_json()['saved'])

        # Confirmation banner disappears and confirmed representative now renders on Signatures & PDF
        sig_after = self.client.get(f'/billing/leases/property/31/view?draft_id={unfinalised_id}&component=signature')
        self.assertEqual(sig_after.status_code, 200, sig_after.text)
        self.assertNotIn('lease-rep-confirm-notice', sig_after.text)
        self.assertIn('Priya Govender-Naidoo Full Legal Name', sig_after.text)
        self.assertIn('Co-Owner', sig_after.text)

        sig_pdf_html, _ = self._render_pdf_html(unfinalised_id, 'signature')
        self.assertIn('Priya Govender-Naidoo Full Legal Name', sig_pdf_html)
        self.assertIn('Co-Owner', sig_pdf_html)

        # --- Step D: Finalised and Signed leases on Dale are COMPLETELY untouched ---
        for frozen_id in (finalised_id, signed_id):
            frozen_items = self.conn.execute(
                text('SELECT items FROM bil_lease_draft WHERE id=:id'), {'id': uuid.UUID(frozen_id)}
            ).scalar_one()
            self.assertEqual(
                [r['name'] for r in frozen_items['_contracting_lessors']['identities']],
                ['Priya Govender Original'],
            )
            self.assertNotIn('representative_confirmation_required', frozen_items['_parties']['lessor'])
            self.assertEqual(frozen_items['_parties']['lessor']['signatory_name'], 'Priya Govender Original')

            for comp in ('cover', 'certificate', 'signature', 'lease'):
                fview = self.client.get(f'/billing/leases/property/31/view?draft_id={frozen_id}&component={comp}')
                self.assertEqual(fview.status_code, 200, fview.text)
                self.assertIn('Priya Govender Original', fview.text)
                self.assertNotIn('Priya Govender-Naidoo Full Legal Name', fview.text)
                self.assertNotIn('Rohan Naidoo Full Legal Name', fview.text)
                self.assertNotIn('lease-rep-confirm-notice', fview.text)

            fpdf_html, _ = self._render_pdf_html(frozen_id, 'cover')
            self.assertIn('Priya Govender Original', fpdf_html)
            self.assertNotIn('Priya Govender-Naidoo Full Legal Name', fpdf_html)

    def test_owner_replacement_and_pull_sync_for_preexisting_stale_unfinalised_draft(self):
        # Simulate a pre-existing Dale draft that already had an older owner snapshot in DB
        stale_draft_id = self._insert_dale_draft(
            owners_snapshot=[
                {
                    'owner_id': 999,
                    'type': 'individual',
                    'name': 'Stale Previous Dale Owner',
                    'identity_number': '6001015009080',
                    'identity_source': 'bil_owner',
                }
            ],
            representative={
                'owner_id': 999,
                'signatory_name': 'Stale Previous Dale Owner',
                'signatory_identity_number': '6001015009080',
                'signatory_capacity': 'Owner',
                'capacity_confirmed': True,
            },
        )

        # Even without re-saving in Property & Owner, opening Data Capture, View Lease, Word, or PDF
        # pulls Dale's current registered owner and flags representative confirmation required.
        cover = self.client.get(f'/billing/leases/property/31/view?draft_id={stale_draft_id}&component=cover')
        self.assertEqual(cover.status_code, 200, cover.text)
        self.assertIn('Priya Govender Original', cover.text)
        self.assertNotIn('Stale Previous Dale Owner', cover.text)
        self.assertIn('lease-rep-confirm-notice', cover.text)

        parties = self.client.get(f'/billing/leases/property/31/certificate/parties?draft_id={stale_draft_id}')
        self.assertEqual(parties.status_code, 200, parties.text)
        self.assertIn('Priya Govender Original', parties.text)
        self.assertNotIn('Dale Family Collective Alias', parties.text)
        ptree = html.fromstring(parties.data)
        self.assertIsNone(ptree.get_element_by_id('lessor-rep-confirm-notice').get('hidden'))

        # Deactivating owner assignment 201 via Property & Owner assignment route syncs cleanly too
        # (first assign replacement owner so Dale has a new active owner, then deactivate 201)
        add_new = self.client.post(
            '/billing/property-owner/31/owners',
            json={
                'type': 'company',
                'name': 'Dale Estates Proprietary Limited',
                'identity_number': '2021/654321/07',
                'email': 'info@daleestates.co.za',
                'phone': '0315550900',
                'residential_address': '14 Dale Road',
                'postal_address': 'PO Box 14',
                'percentage': '100',
            },
        )
        self.assertEqual(add_new.status_code, 200, add_new.text)
        deact = self.client.delete('/billing/property-owner/31/assignments/201')
        self.assertEqual(deact.status_code, 200, deact.text)

        updated_items = self.conn.execute(
            text('SELECT items FROM bil_lease_draft WHERE id=:id'), {'id': uuid.UUID(stale_draft_id)}
        ).scalar_one()
        self.assertEqual(
            [row['name'] for row in updated_items['_contracting_lessors']['identities']],
            ['Dale Estates Proprietary Limited'],
        )
        self.assertTrue(updated_items['_parties']['lessor']['representative_confirmation_required'])

        cert_pdf_html, _ = self._render_pdf_html(stale_draft_id, 'certificate')
        self.assertIn('Dale Estates Proprietary Limited', cert_pdf_html)
        self.assertNotIn('Priya Govender Original', cert_pdf_html)
        self.assertNotIn('Stale Previous Dale Owner', cert_pdf_html)


if __name__ == '__main__':
    unittest.main()
