"""One published Core PDF source, immutable R2 versions and per-draft pins.

The legacy approved object is version 1. Publication manifests are immutable,
sequential keys: conditional PUT is the cross-worker publication lock. No
current-pointer overwrite, application migration or competing wording source.

Unfinalised, unsigned leases resolve the current published master automatically
without modifying captured lease particulars. Finalised, issuance-approved and
signed leases always preserve their exact historical master snapshot.
"""
from collections.abc import Mapping
from copy import deepcopy
from datetime import datetime, timezone
from hashlib import sha256
from io import BytesIO
import json
import re
import uuid
from flask import abort
from flask_login import current_user
from sqlalchemy import text
from app.extensions import db

PREFIX = 'private/leases/core-master/'
DOCX = 'application/vnd.openxmlformats-officedocument.wordprocessingml.document'


def require_admin():
    # Same active-user + ApprovedAdmin grant policy as Platform administration.
    from app.models.auth import User, ApprovedAdmin
    user = (
        db.session.query(User).filter_by(id=current_user.id).populate_existing().with_for_update().first()
        if current_user.is_authenticated else None
    )
    if user is None or not user.is_active:
        abort(403)
    grant = (
        ApprovedAdmin.query
        .filter(db.func.lower(ApprovedAdmin.email) == user.email.lower(),
                db.cast(ApprovedAdmin.active, db.String).in_(['true', '1']))
        .populate_existing()
        .first()
    )
    if grant is None:
        abort(403)
    return user


def legacy():
    from .lease_kit_pdf import CORE_SHA256, CORE_KEY
    return dict(
        version=1,
        sha256=CORE_SHA256,
        storage_key=CORE_KEY,
        pages=9,
        size_bytes=100272,
        published_at=None,
        published_by=None,
        status='published',
        legacy=True,
    )


def manifest_key(version):
    return PREFIX + 'published/' + str(int(version)).zfill(10) + '.json'


def list_keys(prefix):
    from . import lease_r2 as r2
    client, bucket = r2.r2_client()
    return [
        entry['Key']
        for page in client.get_paginator('list_objects_v2').paginate(Bucket=bucket, Prefix=prefix)
        for entry in page.get('Contents', [])
    ]


def read_json(key):
    from . import lease_r2 as r2
    return json.loads(r2.read_file_from_r2(key))


def publications():
    keys = sorted(
        key for key in list_keys(PREFIX + 'published/')
        if re.fullmatch(re.escape(PREFIX) + r'published/\d{10}\.json', key)
    )
    rows = [legacy()]
    for key in keys:
        row = read_json(key)
        if (
            row.get('status') != 'published'
            or type(row.get('version')) is not int
            or row['version'] <= 1
            or manifest_key(row['version']) != key
        ):
            raise ValueError('Core publication manifest is invalid.')
        rows.append(row)
    return rows


def current():
    keys = sorted(
        key for key in list_keys(PREFIX + 'published/')
        if re.fullmatch(re.escape(PREFIX) + r'published/\d{10}\.json', key)
    )
    if not keys:
        return legacy()
    row = read_json(keys[-1])
    if (
        row.get('status') != 'published'
        or type(row.get('version')) is not int
        or row['version'] <= 1
        or manifest_key(row['version']) != keys[-1]
    ):
        raise ValueError('Invalid current Core publication.')
    return row


def is_historical(draft):
    """Return True if a draft is finalised, issuance-approved, signed, or non-draft.

    Only genuinely available signed originals (not pending/failed upload attempts)
    classify a lease as signed/historical.
    """
    if not draft or not isinstance(draft, Mapping):
        return False
    status = draft.get('status')
    if status is not None and str(status).strip().lower() not in ('', 'draft'):
        return True
    items = draft.get('items') if isinstance(draft.get('items'), Mapping) else {}
    from .lease_kit import is_lease_finalised_or_signed
    if is_lease_finalised_or_signed(items):
        return True
    docs = items.get('_lease_history', {}).get('documents', [])
    if any(
        entry.get('kind') == 'signed_original' and entry.get('state', 'available') == 'available'
        for entry in docs
    ):
        return True
    if draft.get('id') is not None and draft.get('property_id') is not None:
        try:
            from . import lease_property_payments as payments
            if payments.signed(draft):
                return True
        except Exception:
            pass
    return False


def pin_new(items):
    result = deepcopy(items)
    if '_core_master' not in result:
        result['_core_master'] = current()
    return result


def freeze_snapshot(items, *, draft=None):
    """Lock the active Core Master snapshot onto a lease entering finalised/signed state.

    Never replaces an existing historical snapshot on a lease that is already
    finalised, issuance-approved, or signed.
    """
    result = deepcopy(items) if isinstance(items, dict) else {}
    check_draft = draft if draft is not None else {'items': result, 'status': 'draft'}
    if is_historical(check_draft):
        if '_core_master' not in result:
            result['_core_master'] = legacy()
        return result
    try:
        result['_core_master'] = current()
    except Exception:
        if '_core_master' not in result:
            result['_core_master'] = legacy()
    return result


def pinned(draft):
    """Resolve the Core Master version for a lease draft.

    - Finalised, issuance-approved, or signed leases ALWAYS return their exact
      historical snapshot (or v1 legacy baseline if none was recorded).
    - New and unfinalised leases automatically resolve the currently published
      Core Master without altering captured lease particulars.
    """
    raw_items = draft.get('items') if isinstance(draft, Mapping) else None
    items = raw_items if isinstance(raw_items, Mapping) else {}
    saved = items.get('_core_master')
    if is_historical(draft):
        return saved or legacy()
    try:
        return current()
    except Exception as error:
        from flask import current_app
        current_app.logger.warning('Current Core publication unavailable error=%s',type(error).__name__)
        abort(503,description='The current authorised Core Lease could not be retrieved. No older Core was substituted. Retry after private storage is available.')


def working_core_is_historical(draft):
    """Finalisation/payment alone is not a signed or issued historical agreement."""
    if not draft or not isinstance(draft,Mapping):return False
    if str(draft.get('status') or 'draft').strip().lower()!='draft':return True
    items=draft.get('items') or {}
    docs=items.get('_lease_history',{}).get('documents',[])
    if any(row.get('kind')=='signed_original' and row.get('state','available')=='available' for row in docs):return True
    generations=items.get('_generations',[])+items.get('_ait_standard',{}).get('generations',[])
    if any(row.get('signature_or_issuance_approved') is True for row in generations):return True
    if draft.get('id') is not None:
        from .lease_property_payments import signed
        return signed(draft)
    return False


def working_core(draft):
    """Latest published Core for the current unsigned review copy; never change saved pins."""
    if working_core_is_historical(draft):
        return (draft.get('items') or {}).get('_core_master') or legacy()
    try:return current()
    except Exception as error:
        from flask import current_app
        current_app.logger.warning('Working Core publication unavailable error=%s',type(error).__name__)
        abort(503,description='The latest authorised Core Lease is unavailable. No saved older version was substituted.')


def sync_unfinalised_drafts_core_master(master, *, session=None):
    """Push newly published or restored Core Master onto all unfinalised, non-historical drafts.

    Preserves every captured lease particular untouched, keeps draft optimistic-lock
    version stable so active Data Capture sessions do not hit spurious 409 conflicts,
    and never alters finalised, issuance-approved, or signed leases.
    """
    if not isinstance(master, Mapping) or master.get('version') is None:
        return 0
    sess = db.session if session is None else session
    try:
        from sqlalchemy import inspect as sa_inspect
        conn = sess.connection() if hasattr(sess, 'connection') else None
        if conn is not None:
            catalog = sa_inspect(conn)
            if not catalog.has_table('bil_lease_draft'):
                return 0
            cols = {c['name'] for c in catalog.get_columns('bil_lease_draft')}
            if not {'id', 'property_id', 'items', 'status'} <= cols:
                return 0
            has_docs = catalog.has_table('bil_lease_document')
        else:
            has_docs = False
        drafts = sess.execute(text('''SELECT id, property_id, items, status FROM bil_lease_draft
            WHERE COALESCE(LOWER(BTRIM(status)), 'draft') = 'draft'
            FOR UPDATE''')).mappings().all()
        signed_doc_ids = set()
        if has_docs:
            signed_doc_ids = {
                row[0] for row in sess.execute(text('''SELECT DISTINCT draft_id FROM bil_lease_document
                    WHERE item_key='history-signed_original' AND COALESCE(state, 'available') = 'available' '''))
            }
        updated_count = 0
        for row in drafts:
            current_items = row['items'] if isinstance(row['items'], Mapping) else {}
            if row['id'] in signed_doc_ids or is_historical(row):
                continue
            if current_items.get('_core_master') == dict(master):
                continue
            synced = deepcopy(dict(current_items))
            synced['_core_master'] = deepcopy(dict(master))
            sess.execute(
                text('UPDATE bil_lease_draft SET items=CAST(:items AS jsonb), updated_at=now() WHERE id=:id'),
                {'items': json.dumps(synced), 'id': row['id']},
            )
            updated_count += 1
        if updated_count:
            sess.commit()
        return updated_count
    except Exception as error:
        try:
            sess.rollback()
        except Exception:
            pass
        try:
            from flask import current_app
            current_app.logger.warning('Core master sync to unfinalised drafts skipped error=%s', type(error).__name__)
        except Exception:
            pass
        return 0


def read_object(record, extension):
    from . import lease_r2 as r2
    if extension == 'pdf' and (record.get('legacy') or record.get('legacy_source')):
        from .lease_kit_pdf import core_bytes
        return core_bytes()
    key = record['storage_key']
    if not re.fullmatch(re.escape(PREFIX) + r'objects/[0-9a-f-]{36}\.' + extension, key):
        raise ValueError('Invalid Core storage scope.')
    payload = r2.read_file_from_r2(key)
    if len(payload) != record['size_bytes'] or sha256(payload).hexdigest() != record['sha256']:
        raise ValueError('Core master integrity verification failed.')
    return payload


def core_for(draft):
    return read_object(pinned(draft), 'pdf')


def upload_object(payload, mime, extension):
    from . import lease_storage as storage, lease_r2 as r2
    key = PREFIX + 'objects/' + str(uuid.uuid4()) + '.' + extension
    storage.upload(key, payload, mime)
    if r2.read_file_from_r2(key) != payload:
        raise ValueError('Core master storage read-back failed.')
    return dict(storage_key=key, sha256=sha256(payload).hexdigest(), size_bytes=len(payload))


def working_copies():
    rows = [
        read_json(key)
        for key in sorted(list_keys(PREFIX + 'working/'))
        if re.fullmatch(re.escape(PREFIX) + r'working/[0-9a-f-]{36}\.json', key)
    ]
    rows.sort(key=lambda r: (r.get('prepared_at') or '', r.get('id') or ''), reverse=True)
    return rows


def working_record(identifier):
    try:
        identifier = str(uuid.UUID(str(identifier)))
    except (ValueError, TypeError):
        raise ValueError('Select a saved working DOCX.') from None
    return read_json(PREFIX + 'working/' + identifier + '.json')


def extract_headings_from_pdf(payload):
    """Extract candidate clause numbers and headings from a Core Lease PDF."""
    entries = []
    seen = set()
    try:
        import fitz
        parsed = fitz.open(stream=payload, filetype='pdf')
        try:
            for page in parsed:
                for block in page.get_text('dict').get('blocks', []):
                    for line in block.get('lines', []):
                        spans = line.get('spans', [])
                        value = ' '.join(''.join(span.get('text', '') for span in spans).split())
                        if not value:
                            continue
                        if value == 'AIT Residential Core | FINAL REVIEW' or re.fullmatch(r'Final review \| Page \d+', value):
                            continue
                        sub_match = re.match(r'^(\d+\.\d+(?:\.\d+)*)\s+(.+)', value)
                        top_match = (
                            re.match(r'^(\d+)\s+(.+)', value)
                            if any('bold' in (span.get('font') or '').lower() for span in spans)
                            else None
                        )
                        found = sub_match or top_match
                        if not found:
                            continue
                        reference = found.group(1).strip()
                        title = found.group(2).strip()
                        # Ignore pure numeric/date/table values or overly long sentence lines
                        if not title or len(title) > 180 or '\x00' in title:
                            continue
                        if reference in seen:
                            continue
                        seen.add(reference)
                        entries.append(dict(reference=reference, title=title))
        finally:
            parsed.close()
    except Exception:
        return []
    return entries


def format_headings(entries):
    return '\n'.join(f"{e['reference']} | {e['title']}" for e in (entries or []) if e.get('reference') and e.get('title'))


def _validate_pdf_bytes(payload):
    from pypdf import PdfReader
    if not isinstance(payload, bytes) or not payload.startswith(b'%PDF-'):
        raise ValueError('The uploaded file is not a valid PDF document.')
    try:
        reader = PdfReader(BytesIO(payload), strict=True)
        if reader.is_encrypted or len(reader.pages) < 1:
            raise ValueError()
        for page in reader.pages:
            page.get_contents()
        return len(reader.pages)
    except Exception:
        raise ValueError('The uploaded file must be a valid, unencrypted PDF document.') from None


def _has_uploaded_file(upload):
    return upload is not None and bool((getattr(upload, 'filename', None) or '').strip())


def prepare(upload, override_pdf=None):
    """Upload a revised Word master, automatically render a preview PDF (or accept an optional PDF override)."""
    from . import lease_storage as storage
    actor = require_admin()
    base = current()
    if not _has_uploaded_file(upload):
        raise ValueError('Select a revised Word (.docx) document.')
    name, mime, payload, _ = storage.validate_master(upload)
    docx_obj = upload_object(payload, mime, 'docx')

    preview_pdf = None
    pdf_bytes = None
    if _has_uploaded_file(override_pdf):
        pdf_name, ext, pdf_mime, pdf_bytes, _ = storage.validate_upload(override_pdf)
        if ext != '.pdf':
            raise ValueError('The optional PDF override must be a valid .pdf file.')
        pages = _validate_pdf_bytes(pdf_bytes)
        pdf_obj = upload_object(pdf_bytes, pdf_mime, 'pdf')
        preview_pdf = dict(pdf_obj, pages=pages, source='manual_override', filename=pdf_name)
    else:
        try:
            from .lease_certificate_render import render_pdf, RenderUnavailable
            pdf_bytes = render_pdf(payload)
            pages = _validate_pdf_bytes(pdf_bytes)
            pdf_obj = upload_object(pdf_bytes, 'application/pdf', 'pdf')
            preview_pdf = dict(pdf_obj, pages=pages, source='auto_converted', filename=re.sub(r'\.docx$', '.pdf', name, flags=re.I))
        except Exception as err:
            # Allow graceful upload with clear guidance if headless LibreOffice is unavailable locally,
            # while still supporting explicit PDF override on upload or publish.
            if err.__class__.__name__ == 'RenderUnavailable' or isinstance(err, ValueError):
                preview_pdf = None
                pdf_bytes = None
            else:
                raise

    extracted = extract_headings_from_pdf(pdf_bytes) if pdf_bytes else []
    fallback_headings = []
    if not extracted:
        try:
            fallback_headings = headings(base).get('entries', [])
        except Exception:
            fallback_headings = []

    record = dict(
        docx_obj,
        id=str(uuid.uuid4()),
        filename=name,
        base_version=base['version'],
        prepared_at=datetime.now(timezone.utc).isoformat(),
        prepared_by=int(actor.id),
        preview_pdf=preview_pdf,
        extracted_headings=extracted or fallback_headings,
        headings_extracted=bool(extracted),
    )
    storage.upload(PREFIX + 'working/' + record['id'] + '.json', json.dumps(record, sort_keys=True).encode(), 'application/json')
    return record


def validate_headings(entries):
    """Validate an automatically extracted or supplied clause-heading list."""
    result = []
    seen = set()
    for entry in entries or []:
        if not isinstance(entry, Mapping):
            continue
        reference = str(entry.get('reference') or '').strip()
        title = str(entry.get('title') or '').strip()
        if not re.fullmatch(r'\d+(?:\.\d+)*', reference) or not title or len(title) > 500 or '\x00' in title:
            raise ValueError('Each clause heading must have a valid clause number and title.')
        if reference in seen:
            raise ValueError('Duplicate Core heading reference: ' + reference)
        seen.add(reference)
        result.append(dict(reference=reference, title=title))
    if not result:
        raise ValueError('Could not generate a valid clause index for the revised Core Lease.')
    return result


def ensure_working_preview(record):
    """Return PDF bytes for a staged working copy, generating via Word->PDF if needed."""
    staged_pdf = record.get('preview_pdf')
    if isinstance(staged_pdf, Mapping) and staged_pdf.get('storage_key'):
        return read_object(staged_pdf, 'pdf'), staged_pdf
    docx_bytes = read_object(record, 'docx')
    from .lease_certificate_render import render_pdf
    pdf_bytes = render_pdf(docx_bytes)
    pages = _validate_pdf_bytes(pdf_bytes)
    return pdf_bytes, dict(
        pages=pages,
        source='auto_converted',
        filename=re.sub(r'\.docx$', '.pdf', record.get('filename') or 'Core-Lease.docx', flags=re.I),
    )


def replace(upload):
    """Validate an uploaded PDF Core Lease, generate the clause index, store in private R2, and activate immediately.

    If PDF validation, clause-index generation, or immutable R2 storage fails,
    no publication manifest is written and the existing active Core Lease remains unchanged.
    """
    from . import lease_storage as storage
    actor = require_admin()
    base = current()
    if not _has_uploaded_file(upload):
        raise ValueError('Choose a PDF (.pdf) file to replace the Core Lease Agreement.')
    name, extension, mime, pdf_bytes, _ = storage.validate_upload(upload)
    if extension != '.pdf':
        raise ValueError('Choose a valid PDF (.pdf) file. The current Core Lease Agreement remains unchanged.')
    pages = _validate_pdf_bytes(pdf_bytes)

    extracted = extract_headings_from_pdf(pdf_bytes)
    if extracted:
        resolved_headings = validate_headings(extracted)
    else:
        try:
            base_entries = headings(base).get('entries', [])
        except Exception:
            base_entries = []
        resolved_headings = validate_headings(base_entries)

    pdf_obj = upload_object(pdf_bytes, mime, 'pdf')
    now_iso = datetime.now(timezone.utc).isoformat()
    record = dict(
        pdf_obj,
        version=base['version'] + 1,
        pages=pages,
        filename=name,
        published_at=now_iso,
        published_by=int(actor.id),
        approved_at=now_iso,
        approved_by=int(actor.id),
        approval_confirmed=True,
        status='published',
        legacy=False,
        legacy_source=False,
        source_docx=None,
        pdf_source='direct_pdf_upload',
        previous_version=base['version'],
        headings=resolved_headings,
    )
    # Unique immutable key makes concurrent replacements conflict rather than overwrite.
    storage.upload(manifest_key(record['version']), json.dumps(record, sort_keys=True).encode(), 'application/json')
    sync_unfinalised_drafts_core_master(record)
    return record


def publish(identifier, upload=None, heading_entries=None, *, approval_confirmed=True):
    """Publish an approved immutable Core Master version from a staged working copy."""
    from . import lease_storage as storage
    actor = require_admin()
    if approval_confirmed is not True:
        raise ValueError('Explicit administrator confirmation is required before replacing the Core Lease Agreement.')
    work = working_record(identifier)
    base = current()
    if work['base_version'] != base['version']:
        raise ValueError('The active Core Lease changed. Please upload the revised Word document again before confirming.')
    read_object(work, 'docx')

    if _has_uploaded_file(upload):
        _, extension, mime, payload, _ = storage.validate_upload(upload)
        if extension != '.pdf':
            raise ValueError('Upload a valid PDF file.')
        pages = _validate_pdf_bytes(payload)
        pdf_obj = upload_object(payload, mime, 'pdf')
        pdf_source = 'manual_override'
    elif isinstance(work.get('preview_pdf'), dict) and work['preview_pdf'].get('storage_key'):
        staged_pdf = work['preview_pdf']
        payload = read_object(staged_pdf, 'pdf')
        pages = _validate_pdf_bytes(payload)
        pdf_obj = dict(
            storage_key=staged_pdf['storage_key'],
            sha256=staged_pdf['sha256'],
            size_bytes=staged_pdf['size_bytes'],
        )
        pdf_source = staged_pdf.get('source', 'auto_converted')
    else:
        try:
            payload, _ = ensure_working_preview(work)
            pages = _validate_pdf_bytes(payload)
            pdf_obj = upload_object(payload, 'application/pdf', 'pdf')
            pdf_source = 'auto_converted'
        except Exception:
            raise ValueError('Automatic PDF conversion is unavailable in this environment. Attach a PDF copy or re-upload the revised Word document.') from None

    if heading_entries is not None:
        resolved_headings = validate_headings(heading_entries) if heading_entries else []
    else:
        extracted = extract_headings_from_pdf(payload)
        if extracted:
            resolved_headings = validate_headings(extracted)
        elif work.get('extracted_headings'):
            resolved_headings = validate_headings(work['extracted_headings'])
        else:
            try:
                base_entries = headings(base).get('entries', [])
            except Exception:
                base_entries = []
            resolved_headings = validate_headings(base_entries) if base_entries else []

    now_iso = datetime.now(timezone.utc).isoformat()
    record = dict(
        pdf_obj,
        version=base['version'] + 1,
        pages=pages,
        published_at=now_iso,
        published_by=int(actor.id),
        approved_at=now_iso,
        approved_by=int(actor.id),
        approval_confirmed=True,
        status='published',
        legacy=False,
        legacy_source=False,
        source_docx=work,
        pdf_source=pdf_source,
        previous_version=base['version'],
        headings=resolved_headings,
    )
    # Unique immutable key makes concurrent publications conflict rather than overwrite.
    storage.upload(manifest_key(record['version']), json.dumps(record, sort_keys=True).encode(), 'application/json')
    sync_unfinalised_drafts_core_master(record)
    return record


def restore(target_version, *, approval_confirmed=False):
    """Restore a previous immutable version by publishing a new sequential manifest referencing its verified objects."""
    from . import lease_storage as storage
    actor = require_admin()
    if approval_confirmed is not True:
        raise ValueError('Explicit administrator approval is required before restoring a previous Core Lease Master.')
    try:
        target_num = int(target_version)
    except (ValueError, TypeError):
        raise ValueError('Select a valid historical Core Lease Master version to restore.') from None
    all_versions = publications()
    base = all_versions[-1]
    target = next((row for row in all_versions if row['version'] == target_num), None)
    if target is None:
        raise ValueError(f'Core Lease Master version {target_num} was not found.')
    if target['version'] == base['version']:
        raise ValueError(f'Version {target_num} is already the current active master.')

    # Verify the target historical PDF integrity before activating a restored manifest.
    read_object(target, 'pdf')
    if target.get('source_docx'):
        read_object(target['source_docx'], 'docx')
    restored_headings = headings(target).get('entries', [])

    now_iso = datetime.now(timezone.utc).isoformat()
    record = dict(
        storage_key=target['storage_key'],
        sha256=target['sha256'],
        size_bytes=target['size_bytes'],
        pages=target['pages'],
        version=base['version'] + 1,
        published_at=now_iso,
        published_by=int(actor.id),
        approved_at=now_iso,
        approved_by=int(actor.id),
        approval_confirmed=True,
        status='published',
        legacy=False,
        legacy_source=bool(target.get('legacy') or target.get('legacy_source')),
        source_docx=target.get('source_docx'),
        pdf_source='restored',
        previous_version=base['version'],
        restored_from_version=target['version'],
        headings=restored_headings,
    )
    storage.upload(manifest_key(record['version']), json.dumps(record, sort_keys=True).encode(), 'application/json')
    sync_unfinalised_drafts_core_master(record)
    return record


def update_draft(property_id, identifier, expected_version):
    actor = require_admin()
    master = current()
    try:
        identifier = uuid.UUID(str(identifier))
        expected_version = int(expected_version)
    except (ValueError, TypeError):
        abort(400)
    draft = db.session.execute(
        text('SELECT * FROM bil_lease_draft WHERE id=:d AND property_id=:p FOR UPDATE'),
        {'d': identifier, 'p': property_id},
    ).mappings().first()
    if not draft:
        abort(404)
    if is_historical(draft):
        abort(409, description='Finalised, signed or issued lease particulars cannot change Core version.')
    if draft['version'] != expected_version:
        abort(409, description='The draft changed. Reopen it before updating its Core version.')
    items = deepcopy(draft['items'])
    previous = items.get('_core_master') or legacy()
    items['_core_master'] = master
    items.setdefault('_lease_history', {'documents': [], 'emails': []}).setdefault('core_master_updates', []).append(
        dict(previous=previous, new_version=master['version'], updated_by=int(actor.id), updated_at=datetime.now(timezone.utc).isoformat())
    )
    db.session.execute(
        text('UPDATE bil_lease_draft SET items=CAST(:items AS jsonb),version=version+1,updated_at=now() WHERE id=:d AND version=:v'),
        {'items': json.dumps(items), 'd': identifier, 'v': expected_version},
    )
    db.session.commit()


def headings(master):
    """Immutable heading revisions belong to one precise published Core."""
    prefix = PREFIX + 'headings/' + str(master['version']).zfill(10) + '/'
    keys = sorted(
        key for key in list_keys(prefix)
        if re.fullmatch(re.escape(prefix) + r'\d{10}\.json', key)
    )
    if keys:
        record = read_json(keys[-1])
    elif master.get('legacy'):
        from pathlib import Path
        record = json.loads(Path(__file__).with_name('private_templates').joinpath('core_headings_v1.json').read_text(encoding='utf8'))
        record['revision'] = 0
    else:
        record = dict(
            core_version=master['version'],
            core_sha256=master['sha256'],
            revision=0,
            entries=master.get('headings', []),
        )
    if record.get('core_version') != master['version'] or record.get('core_sha256') != master['sha256']:
        raise ValueError('No heading list is available for this Core Master version.')
    return record


def parse_headings(value):
    result = []
    seen = set()
    for line in str(value or '').splitlines():
        if not line.strip():
            continue
        parts = line.split('|', 1)
        if len(parts) != 2:
            raise ValueError('Use one clause number | heading per line.')
        reference, title = (part.strip() for part in parts)
        if not re.fullmatch(r'\d+(?:\.\d+)*', reference) or not title or len(title) > 500 or '\x00' in title:
            raise ValueError('Each heading needs a real clause number and a heading up to 500 characters.')
        if reference in seen:
            raise ValueError('Duplicate Core heading reference: ' + reference)
        seen.add(reference)
        result.append(dict(reference=reference, title=title))
    if not result:
        raise ValueError('Supply the Core clause heading list.')
    return result


def save_headings(version, value, revision):
    from . import lease_storage as storage
    actor = require_admin()
    master = next((row for row in publications() if str(row['version']) == str(version)), None)
    if master is None:
        abort(404)
    previous = headings(master)
    if str(previous['revision']) != str(revision):
        abort(409, description='The heading list changed. Reopen Lease Master Documents.')
    record = dict(
        core_version=master['version'],
        core_sha256=master['sha256'],
        revision=previous['revision'] + 1,
        entries=parse_headings(value),
        updated_by=int(actor.id),
        updated_at=datetime.now(timezone.utc).isoformat(),
    )
    key = PREFIX + 'headings/' + str(master['version']).zfill(10) + '/' + str(record['revision']).zfill(10) + '.json'
    storage.upload(key, json.dumps(record, sort_keys=True).encode(), 'application/json')
    return record
