"""Platform-administrator-only interface over AIT's standard Residential Core Lease."""
from io import BytesIO
from flask import abort, current_app, flash, redirect, request, send_file, url_for
from app.extensions import db
from .routes import billing_bp
from .lease_management import render_pm_template
from .lease_core_master import (
    DOCX,
    headings,
    parse_headings,
    prepare,
    publications,
    publish,
    read_object,
    require_admin,
    save_headings,
    update_draft,
    working_copies,
)
from . import lease_storage as storage


@billing_bp.route('/billing/admin/core-lease-master', methods=['GET', 'POST'], endpoint='lease_core_master')
def admin():
    import sys
    from werkzeug.exceptions import HTTPException
    from .lease_core_master import restore
    require_admin()
    errors = []
    if request.method == 'POST':
        request.max_content_length = storage.MAX_BYTES + 1024 * 1024
        try:
            action = request.form.get('action')
            if action == 'headings':
                save_headings(
                    request.form.get('core_version'),
                    request.form.get('headings'),
                    request.form.get('heading_revision'),
                )
                flash('Core clause index updated.', 'success')
                return redirect(url_for('billing_bp.lease_core_master', workspace='view'))
            elif action == 'prepare':
                record = prepare(request.files.get('working_docx'), request.files.get('override_pdf'))
                if record.get('preview_pdf'):
                    flash('Revised Word document uploaded and converted for preview. Review the preview below and confirm replacement when ready.', 'success')
                else:
                    flash('Revised Word document uploaded. Automatic PDF conversion was unavailable in this environment; attach a PDF copy below to confirm replacement.', 'warning')
                return redirect(url_for('billing_bp.lease_core_master', workspace='replace', working_id=record['id']))
            elif action == 'publish':
                approved = request.form.get('approve_publication') == '1'
                if not approved:
                    raise ValueError('Please confirm replacement before activating the revised Core Lease Agreement.')
                raw_headings = (request.form.get('headings') or '').strip()
                parsed_headings = parse_headings(raw_headings) if raw_headings else None
                publish(
                    request.form.get('working_id'),
                    request.files.get('published_pdf'),
                    parsed_headings,
                    approval_confirmed=True,
                )
                flash(
                    'Core Lease Agreement replaced. All new and unfinalised leases now use the updated Core Lease Agreement; finalised and signed leases remain unchanged.',
                    'success',
                )
                return redirect(url_for('billing_bp.lease_core_master', workspace='view'))
            elif action == 'restore':
                approved = request.form.get('approve_restore') == '1'
                if not approved:
                    raise ValueError('Explicit administrator confirmation is required before restoring a previous Core Lease.')
                restore(request.form.get('target_version'), approval_confirmed=True)
                flash('Core Lease Agreement restored.', 'success')
                return redirect(url_for('billing_bp.lease_core_master', workspace='view'))
            elif action == 'update_draft':
                update_draft(
                    int(request.form.get('property_id', '')),
                    request.form.get('draft_id'),
                    request.form.get('version'),
                )
                flash('Eligible draft updated.', 'success')
                return redirect(url_for('billing_bp.lease_core_master', workspace='view'))
            else:
                abort(400)
        except ValueError as error:
            errors.append(str(error))
        except Exception:
            if isinstance(sys.exc_info()[1], HTTPException):
                raise
            db.session.rollback()
            current_app.logger.exception('Lease Master Documents action failed')
            errors.append('Core Lease storage action failed. The current Core Lease Agreement remains unchanged.')

    try:
        versions = publications()
        working = working_copies()
    except Exception:
        current_app.logger.exception('Core Lease registry unavailable')
        return render_pm_template(
            'program_billing/lease_core_master.html',
            title='Lease Master Documents',
            workspace='view',
            current_master=None,
            eligible_working=[],
            selected_working=None,
            selected_has_preview=False,
            errors=errors + ['The private Core registry is unavailable. Verify existing R2 object read, write and list permissions.'],
        ), 503

    current_master = versions[-1]
    eligible_working = [w for w in working if w.get('base_version') == current_master['version']]
    requested_working_id = (request.values.get('working_id') or '').strip()
    selected_working = next((w for w in eligible_working if w.get('id') == requested_working_id), None)
    if selected_working is None and eligible_working:
        selected_working = eligible_working[0]
    selected_has_preview = bool(
        selected_working and isinstance(selected_working.get('preview_pdf'), dict) and selected_working['preview_pdf'].get('storage_key')
    )

    workspace = request.args.get('workspace', 'view')
    if workspace in ('edit', 'preview', 'publish', 'replace'):
        workspace = 'replace'
    else:
        workspace = 'view'
    if request.method == 'POST' and errors and request.form.get('action') in ('prepare', 'publish'):
        workspace = 'replace'

    return render_pm_template(
        'program_billing/lease_core_master.html',
        title='Lease Master Documents',
        workspace=workspace,
        current_master=current_master,
        eligible_working=eligible_working,
        selected_working=selected_working,
        selected_has_preview=selected_has_preview,
        errors=errors,
    ), 400 if errors else 200


@billing_bp.get('/billing/admin/core-lease-master/<int:version>/<kind>', endpoint='lease_core_master_file')
def file(version, kind):
    require_admin()
    record = next((row for row in publications() if row['version'] == version), None)
    if record is None or kind not in ('pdf', 'word'):
        abort(404)
    payload = read_object(record, 'pdf')
    mime = 'application/pdf'
    if kind == 'word':
        if record.get('source_docx'):
            payload = read_object(record['source_docx'], 'docx')
        else:
            from .lease_sc_pdf import converted_word
            payload = converted_word(payload)
        mime = DOCX
    return send_file(
        BytesIO(payload),
        mimetype=mime,
        as_attachment=(kind == 'word'),
        download_name='AIT-Core-Lease-Agreement' + ('.docx' if kind == 'word' else '.pdf'),
        max_age=0,
    )


@billing_bp.get('/billing/admin/core-lease-master/working/<working_id>/<kind>', endpoint='lease_core_master_working_file')
def working_file(working_id, kind):
    from .lease_core_master import ensure_working_preview, working_record
    require_admin()
    if kind not in ('pdf', 'word'):
        abort(404)
    try:
        record = working_record(working_id)
    except Exception:
        abort(404)
    if kind == 'word':
        payload = read_object(record, 'docx')
        return send_file(
            BytesIO(payload),
            mimetype=DOCX,
            as_attachment=True,
            download_name=record.get('filename') or 'Revised-Core-Lease.docx',
            max_age=0,
        )
    try:
        payload, meta = ensure_working_preview(record)
    except Exception:
        abort(404)
    return send_file(
        BytesIO(payload),
        mimetype='application/pdf',
        as_attachment=False,
        download_name=(meta or {}).get('filename') or 'Revised-Core-Lease-Preview.pdf',
        max_age=0,
    )


@billing_bp.after_request
def private(response):
    if request.endpoint in (
        'billing_bp.lease_core_master',
        'billing_bp.lease_core_master_file',
        'billing_bp.lease_core_master_working_file',
    ):
        response.headers['Cache-Control'] = 'private, no-store, no-cache, must-revalidate, max-age=0'
        response.headers['Pragma'] = 'no-cache'
        response.headers['Expires'] = '0'
        response.headers['X-Content-Type-Options'] = 'nosniff'
        response.headers['Referrer-Policy'] = 'same-origin'
    return response
