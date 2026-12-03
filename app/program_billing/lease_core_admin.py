"""Platform-administrator-only interface over the existing private Core source."""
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
    from .lease_core_master import format_headings, restore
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
                flash('Core clause headings updated. The published Core PDF is unchanged.', 'success')
                return redirect(url_for('billing_bp.lease_core_master', workspace='history'))
            elif action == 'prepare':
                record = prepare(request.files.get('working_docx'), request.files.get('override_pdf'))
                if record.get('preview_pdf'):
                    flash('Revised Word master uploaded and converted for preview. Review the preview and clause headings, then explicitly approve to publish.', 'success')
                else:
                    flash('Revised Word master uploaded. Automatic PDF conversion was unavailable in this environment; attach a PDF export before publishing.', 'warning')
                return redirect(url_for('billing_bp.lease_core_master', workspace='preview', working_id=record['id']))
            elif action == 'publish':
                approved = request.form.get('approve_publication') == '1'
                if not approved:
                    raise ValueError('Explicit administrator approval is required before publishing a revised Core Lease Master.')
                parsed_headings = parse_headings(request.form.get('headings'))
                published = publish(
                    request.form.get('working_id'),
                    request.files.get('published_pdf'),
                    parsed_headings,
                    approval_confirmed=True,
                )
                flash(
                    f"Core Lease Master v{published['version']} approved and published. New and unfinalised leases now use v{published['version']}; finalised, issuance-approved and signed leases retain their historical master.",
                    'success',
                )
                return redirect(url_for('billing_bp.lease_core_master', workspace='view'))
            elif action == 'restore':
                approved = request.form.get('approve_restore') == '1'
                if not approved:
                    raise ValueError('Explicit administrator approval is required before restoring a previous Core Lease Master.')
                restored = restore(request.form.get('target_version'), approval_confirmed=True)
                flash(
                    f"Restored Core Lease Master v{restored['restored_from_version']} as immutable v{restored['version']}. Previous versions remain preserved; finalised, issuance-approved and signed leases remain untouched.",
                    'success',
                )
                return redirect(url_for('billing_bp.lease_core_master', workspace='history'))
            elif action == 'update_draft':
                update_draft(
                    int(request.form.get('property_id', '')),
                    request.form.get('draft_id'),
                    request.form.get('version'),
                )
                flash('Eligible draft Core version updated. Finalised, signed and issued leases remain unchanged.', 'success')
                return redirect(url_for('billing_bp.lease_core_master', workspace='history'))
            else:
                abort(400)
        except ValueError as error:
            errors.append(str(error))
        except Exception:
            if isinstance(sys.exc_info()[1], HTTPException):
                raise
            db.session.rollback()
            current_app.logger.exception('Lease Master Documents action failed')
            errors.append('Private Core storage action failed. No new publication was confirmed. Check the service log; earlier versions remain available.')

    try:
        versions = publications()
        working = working_copies()
        heading_rows = [dict(master=row, headings=headings(row)) for row in versions]
    except Exception:
        current_app.logger.exception('Core Lease registry unavailable')
        return render_pm_template(
            'program_billing/lease_core_master.html',
            title='Lease Master Documents',
            versions=[],
            working=[],
            eligible_working=[],
            selected_working=None,
            preview_headings_text='',
            heading_rows=[],
            admin_names={},
            errors=errors + ['The private Core registry is unavailable. Verify existing R2 object read, write and list permissions.'],
        ), 503

    current = versions[-1]
    eligible_working = [w for w in working if w.get('base_version') == current['version']]
    requested_working_id = (request.values.get('working_id') or '').strip()
    selected_working = next((w for w in eligible_working if w.get('id') == requested_working_id), None)
    if selected_working is None and eligible_working:
        selected_working = eligible_working[0]

    if request.method == 'POST' and request.form.get('action') == 'publish' and 'headings' in request.form:
        preview_headings_text = request.form.get('headings', '')
    elif selected_working and selected_working.get('extracted_headings'):
        preview_headings_text = format_headings(selected_working['extracted_headings'])
    elif heading_rows:
        preview_headings_text = format_headings(heading_rows[-1]['headings'].get('entries', []))
    else:
        preview_headings_text = ''

    workspace = request.args.get('workspace', 'view')
    if request.method == 'POST' and errors:
        post_action = request.form.get('action')
        if post_action == 'prepare':
            workspace = 'edit'
        elif post_action == 'publish':
            workspace = 'preview'
        elif post_action in ('restore', 'headings', 'update_draft'):
            workspace = 'history'

    admin_names = {}
    try:
        ids = {
            int(row[field])
            for row in versions
            for field in ('published_by', 'approved_by')
            if row.get(field) is not None
        } | {int(row['prepared_by']) for row in working if row.get('prepared_by') is not None}
        if ids:
            from app.models.auth import User
            users = db.session.query(User).filter(User.id.in_(ids)).all()
            admin_names = {
                int(u.id): (getattr(u, 'name', None) or getattr(u, 'email', None) or f'Admin #{u.id}')
                for u in users
            }
    except Exception:
        admin_names = {}

    return render_pm_template(
        'program_billing/lease_core_master.html',
        title='Lease Master Documents',
        workspace=workspace,
        versions=versions,
        working=working,
        eligible_working=eligible_working,
        selected_working=selected_working,
        preview_headings_text=preview_headings_text,
        heading_rows=heading_rows,
        admin_names=admin_names,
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
        download_name='Core-Lease-v' + str(version) + ('.docx' if kind == 'word' else '.pdf'),
        max_age=0,
    )


@billing_bp.get('/billing/admin/core-lease-master/working/<working_id>/<kind>', endpoint='lease_core_master_working_file')
def working_file(working_id, kind):
    from .lease_core_master import working_record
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
            download_name=record.get('filename') or f'Core-Lease-Working-{working_id}.docx',
            max_age=0,
        )
    staged_pdf = record.get('preview_pdf')
    if not isinstance(staged_pdf, dict) or not staged_pdf.get('storage_key'):
        abort(404)
    payload = read_object(staged_pdf, 'pdf')
    return send_file(
        BytesIO(payload),
        mimetype='application/pdf',
        as_attachment=False,
        download_name=staged_pdf.get('filename') or f'Core-Lease-Preview-{working_id}.pdf',
        max_age=0,
    )


@billing_bp.after_request
def private(response):
    if request.endpoint in (
        'billing_bp.lease_core_master',
        'billing_bp.lease_core_master_file',
        'billing_bp.lease_core_master_working_file',
    ):
        response.headers['Cache-Control'] = 'private, no-store'
        response.headers['X-Content-Type-Options'] = 'nosniff'
        response.headers['Referrer-Policy'] = 'same-origin'
    return response
