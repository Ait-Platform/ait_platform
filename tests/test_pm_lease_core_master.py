"""Lease Master Documents administration, immutable R2 versions, auto-conversion,
preview, explicit approval, restore, automatic unfinalised rollout, and strict
historical preservation for finalised, issuance-approved and signed leases.
"""
import copy
import io
import json
import sys
import types
import unittest
import uuid
from pathlib import Path
from unittest.mock import patch

from flask import abort, current_app, flash, redirect, render_template, request, send_file, url_for
from lxml import html
from sqlalchemy import String, cast, column, func, text

import test_pm_lease_addendum_pdf_search as fixture
from test_pm_lease_lessee_persistence import functions

ROOT = Path(__file__).resolve().parents[1]


class CoreMasterTests(unittest.TestCase):
    setUp_base = fixture.FullLeaseSelectionTests.setUp
    stored = fixture.FullLeaseSelectionTests.stored
    payload = fixture.FullLeaseSelectionTests.payload
    sql = fixture.FullLeaseSelectionTests.sql
    signed = fixture.FullLeaseSelectionTests.signed
    pdf = fixture.FullLeaseSelectionTests.pdf
    register_url = fixture.FullLeaseSelectionTests.register_url

    def setUp(self):
        self.setUp_base()
        self.core_registry.stop()
        self.session.execute(
            text("ALTER TABLE bil_lease_draft ALTER COLUMN status SET DEFAULT 'draft', ALTER COLUMN version SET DEFAULT 1")
        )
        self.session.commit()
        from app.program_billing import lease_core_master as core, lease_storage as storage
        self.master = core
        self.storage = storage
        self.allowed = True
        self.user.is_authenticated = True
        self.user.is_active = True
        self.user.email = 'synthetic-admin@example.test'
        self.user.has_role = lambda role: True

        class Query:
            def __init__(q, value):
                q.value = value
            def filter_by(q, **kw):
                return q
            def filter(q, *args):
                return q
            def populate_existing(q):
                return q
            def with_for_update(q):
                return q
            def first(q):
                return q.value()
            def all(q):
                return [q.value()] if q.value() is not None else []

        auth = types.ModuleType('app.models.auth')
        auth.User = type('User', (), {'id': column('id')})
        auth.ApprovedAdmin = types.SimpleNamespace(
            email=column('email'),
            active=column('active'),
            query=Query(lambda: object() if self.allowed else None),
        )
        authpatch = patch.dict(sys.modules, {'app.models.auth': auth})
        authpatch.start()
        self.addCleanup(authpatch.stop)

        proxy = types.SimpleNamespace(
            execute=self.session.execute,
            commit=self.session.commit,
            rollback=self.session.rollback,
            query=lambda model: Query(lambda: self.user),
        )
        db = types.SimpleNamespace(session=proxy, func=func, cast=cast, String=String)
        guard = patch.object(core, 'db', db)
        guard.start()
        self.addCleanup(guard.stop)

        listing = patch.object(core, 'list_keys', side_effect=lambda prefix: [key for key in self.objects if key.startswith(prefix)])
        listing.start()
        self.addCleanup(listing.stop)

        def immutable(key, data, **kw):
            if key in self.objects and self.objects[key] != data:
                raise ValueError('Immutable key collision')
            self.objects[key] = data
            return key

        self.r2.upload_bytes_to_r2.side_effect = immutable

        # Fast deterministic Word->PDF mock in unit tests so tests verify auto-conversion without spawning Word/LibreOffice
        from app.program_billing import lease_certificate_render
        self.auto_pdf_bytes = self._make_pdf_with_headings(['1.1 Revised Parties', '2.1 Revised Premises'])
        self.render_patch = patch.object(lease_certificate_render, 'render_pdf', side_effect=lambda docx_bytes: self.auto_pdf_bytes)
        self.render_mock = self.render_patch.start()
        self.addCleanup(self.render_patch.stop)

        env = dict(
            __name__='app.program_billing.lease_core_admin',
            __package__='app.program_billing',
            billing_bp=types.SimpleNamespace(
                route=lambda *a, **kw: lambda f: f,
                get=lambda *a, **kw: lambda f: f,
                after_request=lambda f: f,
            ),
            require_admin=core.require_admin,
            publications=core.publications,
            working_copies=core.working_copies,
            prepare=core.prepare,
            publish=core.publish,
            update_draft=core.update_draft,
            read_object=core.read_object,
            DOCX=core.DOCX,
            headings=core.headings,
            save_headings=core.save_headings,
            parse_headings=core.parse_headings,
            storage=storage,
            db=db,
            BytesIO=io.BytesIO,
            abort=abort,
            request=request,
            current_app=current_app,
            send_file=send_file,
            redirect=redirect,
            url_for=url_for,
            flash=flash,
            render_pm_template=render_template,
        )
        functions('app/program_billing/lease_core_admin.py', {'admin', 'file', 'working_file', 'private'}, env)
        self.app._got_first_request = False
        self.app.add_url_rule('/billing/admin/core-lease-master', endpoint='billing_bp.lease_core_master', view_func=env['admin'], methods=['GET', 'POST'])
        self.app.add_url_rule('/billing/admin/core-lease-master/<int:version>/<kind>', endpoint='billing_bp.lease_core_master_file', view_func=env['file'])
        self.app.add_url_rule('/billing/admin/core-lease-master/working/<working_id>/<kind>', endpoint='billing_bp.lease_core_master_working_file', view_func=env['working_file'])
        self.app.add_url_rule('/admin/', endpoint='admin_bp.index', view_func=lambda: 'Admin Hub')
        self.app.add_url_rule('/billing/dashboard/admin', endpoint='billing_bp.admin_dashboard', view_func=lambda: 'Admin')
        self.app.after_request(env['private'])
        self.url = '/billing/admin/core-lease-master'

    def _make_pdf_with_headings(self, lines):
        import fitz
        doc = fitz.open()
        page = doc.new_page()
        y = 72
        for line in lines:
            page.insert_text((72, y), line, fontsize=11)
            y += 20
        out = doc.tobytes()
        doc.close()
        return out

    def word(self):
        from app.program_billing.lease_sc_pdf import converted_word
        return converted_word(self.pdf())

    def publish(self, pdf_bytes=None, headings_list=None):
        with self.app.test_request_context('/'):
            from werkzeug.datastructures import FileStorage
            work = self.master.prepare(FileStorage(stream=io.BytesIO(self.word()), filename='Working.docx'))
            override = FileStorage(stream=io.BytesIO(pdf_bytes), filename='Published.pdf') if pdf_bytes is not None else None
            return self.master.publish(
                work['id'],
                override,
                headings_list if headings_list is not None else [dict(reference='1.1', title='Revised Parties')],
                approval_confirmed=True,
            )

    def test_admin_hub_tile_and_platform_admin_only_access(self):
        # Main Admin Hub links to Lease Master Documents
        admin_index_src = (ROOT / 'templates/admin/index.html').read_text(encoding='utf-8')
        self.assertIn("url_for('billing_bp.lease_core_master')", admin_index_src)
        self.assertIn('Lease Master Documents', admin_index_src)

        before = copy.deepcopy(dict(self.stored()))
        page = self.client.get(self.url)
        self.assertEqual(page.status_code, 200, page.text)
        tree = html.fromstring(page.data)
        self.assertIn('Lease Master Documents', page.text)
        # Back button returns to Admin Hub (/admin/)
        back_hrefs = tree.xpath('//a[contains(normalize-space(.), "Back")]/@href')
        self.assertIn('/admin/', back_hrefs)
        nav_labels = [t.strip() for t in tree.xpath('//nav[@aria-label="Lease Master Documents"]/a/text()')]
        self.assertEqual(nav_labels, ['View Core Lease', 'Download Word', 'Replace Core Lease'])
        self.assertTrue(tree.xpath('//*[@data-viewer-prefix="core-master"]'))
        # No visible Version History, Restore, manual headings maintenance, SHA-256, or technical version terms
        for removed_text in ('Version History', 'Restore Previous', 'Restore v1', 'SHA-256', 'Maintain Versioned', 'Version 1'):
            self.assertNotIn(removed_text, page.text)

        # Property manager Core Lease viewer has no version banner
        viewer_tpl = (ROOT / 'templates/program_billing/lease_core_viewer.html').read_text(encoding='utf-8')
        self.assertNotIn('core-master-version-banner', viewer_tpl)
        self.assertNotIn('Version {{', viewer_tpl)

        # Download Current Master (editable Word) & Open PDF
        pdf = self.client.get(self.url + '/1/pdf')
        self.assertEqual(pdf.status_code, 200)
        self.assertIn('inline', pdf.headers['Content-Disposition'])
        self.assertIn('no-store', pdf.headers['Cache-Control'])
        word_dl = self.client.get(self.url + '/1/word')
        self.assertEqual(word_dl.status_code, 200)
        self.assertIn('attachment', word_dl.headers['Content-Disposition'])
        self.assertIn('AIT-Core-Lease-Agreement.docx', word_dl.headers['Content-Disposition'])
        self.assertIn('no-store', word_dl.headers['Cache-Control'])

        # Upload Word-only revised master -> auto-converts to PDF, redirects to Replace Core Lease with preview, does NOT publish
        uploaded = self.client.post(
            self.url,
            data={'csrf_token': self.csrf, 'action': 'prepare', 'working_docx': (io.BytesIO(self.word()), 'RevisedCore.docx')},
            content_type='multipart/form-data',
        )
        self.assertEqual(uploaded.status_code, 302, uploaded.text)
        self.assertIn('workspace=replace', uploaded.location)
        self.assertEqual(self.master.current()['version'], 1)
        working = self.master.working_copies()
        self.assertEqual(len(working), 1)
        self.assertEqual(working[0]['preview_pdf']['source'], 'auto_converted')
        self.assertTrue(working[0]['headings_extracted'])
        self.assertEqual(dict(self.stored()), before)

        # Preview staged PDF and download staged Word
        wid = working[0]['id']
        prev_pdf = self.client.get(f'{self.url}/working/{wid}/pdf')
        self.assertEqual(prev_pdf.status_code, 200)
        self.assertEqual(prev_pdf.data, self.auto_pdf_bytes)
        self.assertIn('no-store', prev_pdf.headers['Cache-Control'])
        prev_word = self.client.get(f'{self.url}/working/{wid}/word')
        self.assertEqual(prev_word.status_code, 200)

        # Non-admin & unauthenticated denied (403) across ALL routes including working preview & restore
        self.allowed = False
        for method, path, data in [
            ('get', self.url, None),
            ('get', self.url + '/1/pdf', None),
            ('get', self.url + '/1/word', None),
            ('get', f'{self.url}/working/{wid}/pdf', None),
            ('post', self.url, {'csrf_token': self.csrf, 'action': 'publish', 'approve_publication': '1'}),
            ('post', self.url, {'csrf_token': self.csrf, 'action': 'restore', 'target_version': '1', 'approve_restore': '1'}),
        ]:
            self.assertEqual(getattr(self.client, method)(path, data=data).status_code, 403)
        self.user.is_authenticated = False
        self.assertEqual(self.client.get(self.url).status_code, 403)

    def test_word_only_upload_optional_pdf_override_explicit_approval_and_heading_index(self):
        # 1. Word-only upload with auto PDF conversion + extracted clause headings
        up = self.client.post(
            self.url,
            data={'csrf_token': self.csrf, 'action': 'prepare', 'working_docx': (io.BytesIO(self.word()), 'AutoCore.docx')},
            content_type='multipart/form-data',
        )
        self.assertEqual(up.status_code, 302, up.text)
        work = self.master.working_copies()[0]
        self.assertEqual(self.render_mock.call_count, 1)

        # Replace Core Lease preserves the existing staged revised document for preview & activation without re-uploading
        replace_page = self.client.get(f'{self.url}?workspace=replace')
        self.assertEqual(replace_page.status_code, 200, replace_page.text)
        self.assertIn('AutoCore.docx', replace_page.text)
        self.assertIn('core-master-preview', replace_page.text)
        self.assertIn('Confirm Replacement', replace_page.text)
        self.assertIn('approve_publication', replace_page.text)
        # No manual clause-heading textarea or SHA-256 shown on Replace Core Lease
        self.assertNotIn('name="headings"', replace_page.text)
        self.assertNotIn('SHA-256', replace_page.text)

        # 2. Explicit administrator confirmation required before replacement (rejected when unchecked)
        unapproved = self.client.post(
            self.url,
            data={
                'csrf_token': self.csrf,
                'action': 'publish',
                'working_id': work['id'],
            },
            content_type='multipart/form-data',
        )
        self.assertEqual(unapproved.status_code, 400)
        self.assertIn('Please confirm replacement', unapproved.text)
        self.assertEqual(self.master.current()['version'], 1)

        # 3. Confirming replacement WITHOUT manual headings automatically extracts & validates the clause index!
        approved = self.client.post(
            self.url,
            data={
                'csrf_token': self.csrf,
                'action': 'publish',
                'working_id': work['id'],
                'approve_publication': '1',
            },
            content_type='multipart/form-data',
        )
        self.assertEqual(approved.status_code, 302, approved.text)
        v2 = self.master.current()
        self.assertEqual(v2['version'], 2)
        self.assertTrue(v2['approval_confirmed'])
        self.assertEqual(v2['approved_by'], 7)
        self.assertEqual(v2['pdf_source'], 'auto_converted')
        with self.app.test_request_context('/'):
            h2 = self.master.headings(v2)
            self.assertEqual(h2['entries'], [
                {'reference': '1.1', 'title': 'Revised Parties'},
                {'reference': '2.1', 'title': 'Revised Premises'},
            ])

        # 4. Pre-existing staged Word copy without pre-generated preview_pdf can still preview & activate without re-uploading
        with self.app.test_request_context('/'):
            from werkzeug.datastructures import FileStorage
            raw_docx = self.word()
            legacy_work_obj = self.master.upload_object(raw_docx, self.master.DOCX, 'docx')
            legacy_work_id = str(uuid.uuid4())
            legacy_work = dict(
                legacy_work_obj,
                id=legacy_work_id,
                filename='ExistingStaged.docx',
                base_version=2,
                prepared_at='2026-12-03T09:00:00+00:00',
                prepared_by=7,
            )
            self.storage.upload(
                self.master.PREFIX + 'working/' + legacy_work_id + '.json',
                json.dumps(legacy_work, sort_keys=True).encode(),
                'application/json',
            )
        prev_existing = self.client.get(f'{self.url}/working/{legacy_work_id}/pdf')
        self.assertEqual(prev_existing.status_code, 200)
        self.assertEqual(prev_existing.data, self.auto_pdf_bytes)
        pub_v3 = self.client.post(
            self.url,
            data={
                'csrf_token': self.csrf,
                'action': 'publish',
                'working_id': legacy_work_id,
                'approve_publication': '1',
            },
            content_type='multipart/form-data',
        )
        self.assertEqual(pub_v3.status_code, 302, pub_v3.text)
        v3 = self.master.current()
        self.assertEqual(v3['version'], 3)
        with self.app.test_request_context('/'):
            self.assertEqual(self.master.read_object(v3, 'pdf'), self.auto_pdf_bytes)
            self.assertEqual(len(self.master.headings(v3)['entries']), 2)

    def test_unfinalised_leases_auto_apply_new_master_while_finalised_approved_and_signed_keep_historical_snapshot(self):
        # Helper to insert additional drafts with preserved particulars
        def insert_draft(items_extra=None):
            did = uuid.uuid4()
            base_items = {
                '_contracting_lessors': {'identities': [{'owner_id': 1, 'name': 'Dale Legal Owner', 'identity_number': '7001015009081'}]},
                '_parties': {'lessees': [{'tenant_id': 14, 'legal_name': 'Mary Ndlovu', 'debtor_code': 'MAR014'}]},
                '_amounts': {'monthly_rent': 'R 8,500.00', 'deposit_amount': 'R 17,000.00'},
                '_premises': {'leased_portion_description': 'Room D1'},
            }
            if items_extra:
                base_items.update(items_extra)
            self.session.execute(
                text(
                    "INSERT INTO bil_lease_draft (id, property_id, manager_id, registration_token, source_version, items, version, status) "
                    "VALUES (:id, 26, 7, :tok, 'r01', CAST(:items AS jsonb), 1, 'draft')"
                ),
                {'id': did, 'tok': uuid.uuid4(), 'items': json.dumps(base_items)},
            )
            self.session.commit()
            return self.session.execute(text('SELECT * FROM bil_lease_draft WHERE id=:id'), {'id': did}).mappings().first()

        # Draft A: Unfinalised draft created under v1
        unfinalised_before = insert_draft({'_core_master': self.master.legacy()})
        # Draft B: Finalised draft locked under v1
        finalised_v1 = insert_draft({
            '_core_master': self.master.legacy(),
            '_lease_finalisation': {'finalised_at': '2026-04-01T10:00:00+00:00', 'finalised_by': 7},
        })
        # Draft C: Issuance-approved draft locked under v1
        approved_v1 = insert_draft({
            '_core_master': self.master.legacy(),
            '_generations': [{'signature_or_issuance_approved': True}],
        })
        # Draft D: Signed draft (self.stored()) locked under v1
        self.signed()
        signed_v1_before = copy.deepcopy(dict(self.stored()))

        # Publish v2
        v2_pdf = self._make_pdf_with_headings(['1.1 V2 Clause'])
        v2 = self.publish(pdf_bytes=v2_pdf)
        self.assertEqual(v2['version'], 2)

        with self.app.test_request_context('/'):
            # Unfinalised draft automatically gets v2 WITHOUT modifying captured lease particulars!
            self.assertEqual(self.master.pinned(unfinalised_before)['version'], 2)
            self.assertEqual(self.master.core_for(unfinalised_before), v2_pdf)
            refreshed = self.session.execute(
                text('SELECT items FROM bil_lease_draft WHERE id=:id'), {'id': unfinalised_before['id']}
            ).scalar_one()
            self.assertEqual(refreshed['_parties']['lessees'][0]['debtor_code'], 'MAR014')
            self.assertEqual(refreshed['_amounts']['monthly_rent'], 'R 8,500.00')
            self.assertEqual(refreshed['_premises']['leased_portion_description'], 'Room D1')

            # Finalised, issuance-approved, and signed leases ALL keep exact v1 historical master!
            self.assertEqual(self.master.pinned(finalised_v1)['version'], 1)
            self.assertEqual(self.master.pinned(approved_v1)['version'], 1)
            self.assertEqual(self.master.pinned(self.stored())['version'], 1)
            self.assertNotEqual(self.master.core_for(finalised_v1), v2_pdf)
            self.assertNotEqual(self.master.core_for(approved_v1), v2_pdf)
            self.assertNotEqual(self.master.core_for(self.stored()), v2_pdf)
            self.assertEqual(dict(self.stored()), signed_v1_before)

            # freeze_snapshot on unfinalised draft captures v2 at finalisation, and NEVER overwrites finalised v1!
            frozen_v2_items = self.master.freeze_snapshot(unfinalised_before['items'], draft=unfinalised_before)
            self.assertEqual(frozen_v2_items['_core_master']['version'], 2)
            still_v1_items = self.master.freeze_snapshot(finalised_v1['items'], draft=finalised_v1)
            self.assertEqual(still_v1_items['_core_master']['version'], 1)

        # Now finalise Draft A on v2, then publish v3: Draft A must stay permanently on v2!
        self.session.execute(
            text('UPDATE bil_lease_draft SET items=CAST(:items AS jsonb) WHERE id=:id'),
            {
                'id': unfinalised_before['id'],
                'items': json.dumps(dict(frozen_v2_items, _lease_finalisation={'finalised_at': '2026-05-01T10:00:00+00:00', 'finalised_by': 7})),
            },
        )
        self.session.commit()
        finalised_v2 = self.session.execute(text('SELECT * FROM bil_lease_draft WHERE id=:id'), {'id': unfinalised_before['id']}).mappings().first()

        v3_pdf = self._make_pdf_with_headings(['1.1 V3 Clause'])
        v3 = self.publish(pdf_bytes=v3_pdf)
        self.assertEqual(v3['version'], 3)
        with self.app.test_request_context('/'):
            self.assertEqual(self.master.pinned(finalised_v2)['version'], 2)
            self.assertEqual(self.master.core_for(finalised_v2), v2_pdf)
            self.assertEqual(self.master.pinned(finalised_v1)['version'], 1)

    def test_version_history_and_restore_previous_version_immutable_with_approval(self):
        v2_pdf = self._make_pdf_with_headings(['1.1 V2 Clause'])
        self.publish(pdf_bytes=v2_pdf)
        self.assertEqual(self.master.current()['version'], 2)
        objects_before_restore = copy.deepcopy(self.objects)

        # Visible UI does NOT expose Version History or Restore buttons, while internal R2 immutability & restore remain intact
        view_page = self.client.get(self.url)
        self.assertEqual(view_page.status_code, 200, view_page.text)
        self.assertNotIn('Restore v1', view_page.text)
        self.assertNotIn('Version History', view_page.text)

        # Internal restore without explicit approval checkbox is rejected (400)
        denied = self.client.post(
            self.url,
            data={'csrf_token': self.csrf, 'action': 'restore', 'target_version': '1'},
        )
        self.assertEqual(denied.status_code, 400)
        self.assertIn('Explicit administrator confirmation is required', denied.text)
        self.assertEqual(self.master.current()['version'], 2)

        # Approved restore of v1 publishes immutable v3 referencing v1 (retaining v1 & v2 untouched!)
        restored = self.client.post(
            self.url,
            data={'csrf_token': self.csrf, 'action': 'restore', 'target_version': '1', 'approve_restore': '1'},
        )
        self.assertEqual(restored.status_code, 302, restored.text)
        v3 = self.master.current()
        self.assertEqual(v3['version'], 3)
        self.assertEqual(v3['restored_from_version'], 1)
        self.assertTrue(v3['legacy_source'])
        self.assertTrue(v3['approval_confirmed'])
        self.assertEqual(len(self.master.publications()), 3)
        # All earlier immutable R2 objects & manifests remain byte-for-byte intact
        self.assertEqual({k: self.objects[k] for k in objects_before_restore}, objects_before_restore)

        # Serving v3 PDF & Word succeeds cleanly (via verified v1 legacy source)
        v3_pdf_resp = self.client.get(self.url + '/3/pdf')
        self.assertEqual(v3_pdf_resp.status_code, 200)
        self.assertTrue(v3_pdf_resp.data.startswith(b'%PDF-'))
        with self.app.test_request_context('/'):
            h3 = self.master.headings(v3)
            self.assertEqual(len(h3['entries']), 114)  # exact v1 heading index restored!

    def test_publish_route_version_race_and_explicit_eligible_draft_update(self):
        with self.app.test_request_context('/'):
            from werkzeug.datastructures import FileStorage
            work = self.master.prepare(FileStorage(stream=io.BytesIO(self.word()), filename='Working.docx'))
        response = self.client.post(
            self.url,
            data={
                'csrf_token': self.csrf,
                'action': 'publish',
                'approve_publication': '1',
                'headings': '1 | Synthetic heading',
                'working_id': work['id'],
                'published_pdf': (io.BytesIO(self.pdf()), 'Core.pdf'),
            },
            content_type='multipart/form-data',
        )
        self.assertEqual(response.status_code, 302, response.text)
        race = self.client.post(
            self.url,
            data={
                'csrf_token': self.csrf,
                'action': 'publish',
                'approve_publication': '1',
                'headings': '1 | Synthetic heading',
                'working_id': work['id'],
                'published_pdf': (io.BytesIO(self.pdf()), 'Core.pdf'),
            },
            content_type='multipart/form-data',
        )
        self.assertEqual(race.status_code, 400)
        self.assertEqual(self.master.current()['version'], 2)
        with self.app.test_request_context('/'):
            from werkzeug.datastructures import FileStorage
            with patch.object(self.master, 'current', side_effect=self.master.legacy):
                with self.assertRaises(ValueError):
                    self.master.publish(work['id'], FileStorage(stream=io.BytesIO(self.pdf()), filename='Concurrent.pdf'))
        self.assertEqual(self.master.current()['version'], 2)
        before = copy.deepcopy(self.stored()['items'])
        version = self.stored()['version']
        updated = self.client.post(
            self.url,
            data={'csrf_token': self.csrf, 'action': 'update_draft', 'property_id': 26, 'draft_id': str(self.draft), 'version': version},
        )
        self.assertEqual(updated.status_code, 302, updated.text)
        self.assertEqual(self.stored()['items']['_core_master']['version'], 2)
        stale = self.client.post(
            self.url,
            data={'csrf_token': self.csrf, 'action': 'update_draft', 'property_id': 26, 'draft_id': str(self.draft), 'version': version},
        )
        self.assertEqual(stale.status_code, 409)
        after = self.stored()['items']
        self.assertEqual(
            {k: v for k, v in after.items() if k not in ('_core_master', '_lease_history')},
            {k: v for k, v in before.items() if k not in ('_core_master', '_lease_history')},
        )
        self.assertEqual(after['_lease_history']['core_master_updates'][-1]['updated_by'], 7)
        self.signed()
        signed = copy.deepcopy(dict(self.stored()))
        denied = self.client.post(
            self.url,
            data={'csrf_token': self.csrf, 'action': 'update_draft', 'property_id': 26, 'draft_id': str(self.draft), 'version': self.stored()['version']},
        )
        self.assertEqual(denied.status_code, 409)
        self.assertEqual(dict(self.stored()), signed)

    def test_snapshot_creation_pins_current_and_registry_failure_fails_admin_with_503(self):
        self.publish()
        from app.program_billing import lease_snapshot as snapshot
        env = dict(
            __package__='app.program_billing',
            billing_bp=types.SimpleNamespace(post=lambda *a, **kw: lambda f: f),
            endpoint=snapshot.endpoint,
            authorised_property=snapshot.authorised_property,
            require_particulars_schema=lambda: None,
            request=request,
            uuid=uuid,
            db=self.db,
            text=text,
            current_user=self.user,
            json=json,
            abort=abort,
            CATALOG=snapshot.CATALOG,
            flash=flash,
            redirect=redirect,
            url_for=url_for,
        )
        functions('app/program_billing/lease_snapshot.py', {'create_draft'}, env)
        with self.app.test_request_context('/', method='POST', headers=self.headers, data={'registration_token': str(uuid.uuid4())}):
            response = env['create_draft'](26)
        self.assertEqual(response.status_code, 302)
        from urllib.parse import parse_qs, urlparse
        identifier = parse_qs(urlparse(response.location).query)['draft_id'][0]
        row = self.session.execute(text('SELECT items FROM bil_lease_draft WHERE id=:id'), {'id': identifier}).scalar_one()
        self.assertEqual(row['_core_master']['version'], 2)
        with patch.object(self.master, 'list_keys', side_effect=PermissionError('Synthetic R2 listing denied')):
            denied = self.client.get(self.url)
            self.assertEqual(denied.status_code, 503)
            self.assertIn('read, write and list permissions', denied.text)
            # Even when R2 listing fails, the unfinalised draft already synced to v2 on publish!
            self.assertEqual(self.master.pinned(self.stored())['version'], 2)
        # When registry is healthy, unfinalised draft also resolves v2
        self.assertEqual(self.master.pinned(self.stored())['version'], 2)

    def test_versioned_heading_maintenance_is_admin_only_and_never_changes_core_pdf(self):
        source = self.master.legacy()
        before = copy.deepcopy(dict(self.stored()))
        with self.app.test_request_context('/'):
            initial = self.master.headings(source)
            self.assertEqual(len(initial['entries']), 114)
            self.assertTrue(any(entry['reference'] == '5.4' and entry['title'] == 'Rental payment tax and interest' for entry in initial['entries']))
        response = self.client.post(
            self.url,
            data={'csrf_token': self.csrf, 'action': 'headings', 'core_version': '1', 'heading_revision': '0', 'headings': '5.4 | Rental payment tax and interest'},
        )
        self.assertEqual(response.status_code, 302, response.text)
        record = self.master.headings(source)
        self.assertEqual(record['revision'], 1)
        self.assertEqual(record['core_sha256'], source['sha256'])
        self.assertEqual(self.stored(), before)
        stale = self.client.post(
            self.url,
            data={'csrf_token': self.csrf, 'action': 'headings', 'core_version': '1', 'heading_revision': '0', 'headings': '6.1 | Deposit'},
        )
        self.assertEqual(stale.status_code, 409)
        self.assertEqual(self.master.headings(source), record)
        duplicate = self.client.post(
            self.url,
            data={'csrf_token': self.csrf, 'action': 'headings', 'core_version': '1', 'heading_revision': '1', 'headings': '6.1 | Deposit\n6.1 | Duplicate'},
        )
        self.assertEqual(duplicate.status_code, 400)
        self.assertEqual(self.master.headings(source), record)
        self.allowed = False
        denied = self.client.post(
            self.url,
            data={'csrf_token': self.csrf, 'action': 'headings', 'core_version': '1', 'heading_revision': '1', 'headings': '6.1 | Deposit'},
        )
        self.assertEqual(denied.status_code, 403)
        self.assertEqual(self.master.headings(source), record)

    def test_stale_pin_sync_pending_signed_upload_and_viewer_pdf_cache_busting(self):
        from app.program_billing import lease_kit, lease_kit_pdf, lease_property_payments
        pay_env = {'db': self.db, 'text': text}
        functions('app/program_billing/lease_property_payments.py', {'signed'}, pay_env)
        real_signed = pay_env['signed']

        def insert_draft(items_extra=None):
            did = uuid.uuid4()
            base_items = {
                '_core_master': self.master.legacy(),
                '_contracting_lessors': {'identities': [{'owner_id': 1, 'name': 'Dale Legal Owner', 'identity_number': '7001015009081'}]},
                '_parties': {'lessees': [{'tenant_id': 14, 'legal_name': 'Mary Ndlovu', 'debtor_code': 'MAR014'}]},
                '_amounts': {'monthly_rent': 'R 8,500.00'},
            }
            if items_extra:
                base_items.update(items_extra)
            self.session.execute(
                text(
                    "INSERT INTO bil_lease_draft (id, property_id, manager_id, registration_token, source_version, items, version, status) "
                    "VALUES (:id, 26, 7, :tok, 'r01', CAST(:items AS jsonb), 3, 'draft')"
                ),
                {'id': did, 'tok': uuid.uuid4(), 'items': json.dumps(base_items)},
            )
            self.session.commit()
            return self.session.execute(text('SELECT * FROM bil_lease_draft WHERE id=:id'), {'id': did}).mappings().first()

        # 1. Draft with a failed/pending signed upload must NOT be misclassified as historical!
        pending_draft = insert_draft({
            '_lease_history': {
                'documents': [
                    {'id': str(uuid.uuid4()), 'kind': 'signed_original', 'state': 'pending', 'filename': 'aborted.pdf'},
                ]
            }
        })
        self.session.execute(
            text(
                "INSERT INTO bil_lease_document (id, draft_id, property_id, manager_id, item_key, storage_key, filename, mime_type, size_bytes, sha256, state) "
                "VALUES (:id, :d, 26, 7, 'history-signed_original', 'k', 'aborted.pdf', 'application/pdf', 10, 'abc', 'pending')"
            ),
            {'id': uuid.uuid4(), 'd': pending_draft['id']},
        )
        # 2. Genuinely finalised draft on v1 MUST remain historical!
        finalised_draft = insert_draft({
            '_lease_finalisation': {'finalised_at': '2026-04-01T10:00:00+00:00', 'finalised_by': 7},
        })
        self.session.commit()

        with patch.object(lease_property_payments, 'signed', side_effect=real_signed, create=True):
            # Publish v2 -> syncs unfinalised drafts (including pending-upload draft!) without bumping optimistic-lock version
            v2_pdf = self._make_pdf_with_headings(['1.1 V2 Active Clause'])
            v2 = self.publish(pdf_bytes=v2_pdf)
            self.assertEqual(v2['version'], 2)

            refreshed_pending = self.session.execute(
                text('SELECT * FROM bil_lease_draft WHERE id=:id'), {'id': pending_draft['id']}
            ).mappings().first()
            refreshed_finalised = self.session.execute(
                text('SELECT * FROM bil_lease_draft WHERE id=:id'), {'id': finalised_draft['id']}
            ).mappings().first()

            self.assertFalse(self.master.is_historical(refreshed_pending))
            self.assertFalse(lease_kit.is_lease_finalised_or_signed(refreshed_pending['items']))
            self.assertFalse(real_signed(refreshed_pending))
            # Stale DB pin was synced to v2, optimistic-lock version stayed 3, captured particulars intact!
            self.assertEqual(refreshed_pending['items']['_core_master']['version'], 2)
            self.assertEqual(refreshed_pending['version'], 3)
            self.assertEqual(refreshed_pending['items']['_amounts']['monthly_rent'], 'R 8,500.00')
            self.assertEqual(self.master.pinned(refreshed_pending)['version'], 2)
            self.assertEqual(self.master.core_for(refreshed_pending), v2_pdf)

            # Once the signed document becomes 'available', real_signed & is_historical immediately freeze it
            self.session.execute(
                text("UPDATE bil_lease_document SET state='available' WHERE draft_id=:d"),
                {'d': pending_draft['id']},
            )
            self.session.commit()
            self.assertTrue(real_signed(refreshed_pending))
            self.assertTrue(self.master.is_historical(refreshed_pending))
            # Revert to pending for URL assertions below
            self.session.execute(
                text("UPDATE bil_lease_document SET state='pending' WHERE draft_id=:d"),
                {'d': pending_draft['id']},
            )
            self.session.commit()

            # Finalised draft stays strictly on historical v1!
            self.assertTrue(self.master.is_historical(refreshed_finalised))
            self.assertEqual(refreshed_finalised['items']['_core_master']['version'], 1)
            self.assertEqual(self.master.pinned(refreshed_finalised)['version'], 1)
            self.assertNotEqual(self.master.core_for(refreshed_finalised), v2_pdf)

            # Register kit_pdf / kit_email routes on test app to verify cache-busted URLs & anti-cache headers
            self.app._got_first_request = False
            if 'billing_bp.lease_kit_pdf' not in self.app.view_functions:
                self.app.add_url_rule('/billing/leases/property/<int:property_id>/kit.pdf', endpoint='billing_bp.lease_kit_pdf', view_func=lambda **kw: 'ok')
            if 'billing_bp.lease_kit_email' not in self.app.view_functions:
                self.app.add_url_rule('/billing/leases/property/<int:property_id>/kit/email', endpoint='billing_bp.lease_kit_email', view_func=lambda **kw: 'ok')

            with self.app.test_request_context('/'):
                docs_unfin = lease_kit.action_documents(26, refreshed_pending['id'], draft=refreshed_pending)
                core_doc = next(d for d in docs_unfin if d['key'] == 'core')
                full_doc = next(d for d in docs_unfin if d['key'] == 'lease')
                self.assertIn('core_v=2', core_doc['pdf_url'])
                self.assertIn(f"core_h={v2['sha256'][:12]}", core_doc['pdf_url'])
                self.assertIn('core_v=2', full_doc['pdf_url'])

                docs_fin = lease_kit.action_documents(26, refreshed_finalised['id'], draft=refreshed_finalised)
                core_doc_fin = next(d for d in docs_fin if d['key'] == 'core')
                self.assertIn('core_v=1', core_doc_fin['pdf_url'])

                # build_pdf('core', context) uses resolved v2 for unfinalised and historical v1 for finalised
                self.assertEqual(
                    lease_kit_pdf.build_pdf('core', {'lease_draft': refreshed_pending, 'core_master': self.master.pinned(refreshed_pending)}),
                    v2_pdf,
                )
                self.assertNotEqual(
                    lease_kit_pdf.build_pdf('core', {'lease_draft': refreshed_finalised, 'core_master': self.master.pinned(refreshed_finalised)}),
                    v2_pdf,
                )


if __name__ == '__main__':
    unittest.main()
