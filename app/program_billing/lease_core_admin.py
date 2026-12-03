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
    publications,
    read_object,
    replace,
    require_admin,
    save_headings,
    update_draft,
)
from . import lease_storage as storage


@billing_bp.route('/billing/admin/core-lease-master', methods=['GET', 'POST'], endpoint='lease_core_master')
def admin():
    import sys
    from werkzeug.exceptions import HTTPException
    from .lease_core_master import replace as replace_core_master, restore
    require_admin()
    errors = []
    if request.method == 'POST':
        request.max_content_length = storage.MAX_BYTES + 1024 * 1024
        try:
            action = request.form.get('action')
            if action == 'replace':
                replace_core_master(request.files.get('working_docx'))
                flash(
                    'Core Lease Agreement replaced. All new and unfinalised leases now use the updated Core Lease Agreement.',
                    'success',
                )
                return redirect(url_for('billing_bp.lease_core_master', workspace='view'))
            elif action == 'headings':
                save_headings(
                    request.form.get('core_version'),
                    request.form.get('headings'),
                    request.form.get('heading_revision'),
                )
                flash('Core clause index updated.', 'success')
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
            errors.append('Core Lease replacement failed. The current Core Lease Agreement remains unchanged.')

    try:
        versions = publications()
    except Exception:
        current_app.logger.exception('Core Lease registry unavailable')
        return render_pm_template(
            'program_billing/lease_core_master.html',
            title='Lease Master Documents',
            workspace='view',
            current_master=None,
            errors=errors + ['The private Core registry is unavailable. Verify existing R2 object read, write and list permissions.'],
        ), 503

    current_master = versions[-1]
    workspace = 'replace' if request.args.get('workspace') == 'replace' else 'view'
    if request.method == 'POST' and errors and request.form.get('action') == 'replace':
        workspace = 'replace'

    return render_pm_template(
        'program_billing/lease_core_master.html',
        title='Lease Master Documents',
        workspace=workspace,
        current_master=current_master,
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
