"""Presentation-only receiving bank projection and existing Output integration."""
from datetime import datetime
from io import BytesIO
from zoneinfo import ZoneInfo
from flask import abort, request, current_app, render_template, send_file, flash, redirect, url_for
from flask_login import current_user
from sqlalchemy import inspect, text
from werkzeug.exceptions import HTTPException
from . import lease_soa_posting as posting


def receiving_account(property_id):
    catalog=inspect(posting.db.session.connection())
    if not catalog.has_table('bil_bank_detail') or 'bank_detail_id' not in {c['name'] for c in catalog.get_columns('bil_property')}:
        return None
    # The designated property is the authority; never choose a global/default bank.
    row=posting.db.session.execute(text('''SELECT b.bank_name,b.account_holder,
        b.account_number,b.branch_code,b.account_type FROM bil_property p
        JOIN bil_bank_detail b ON b.id=p.bank_detail_id
        WHERE p.id=:p AND p.manager_id=:u AND NOT p.is_archived'''),
        dict(p=property_id,u=current_user.id)).mappings().first()
    return dict(row) if row else None


def output_data(context):
    from .utilities_output import FILTERS
    data=dict.fromkeys(FILTERS,'')
    data.update(property=context['property'],source='tenant_accounts',report='tenant_statement',
        item_id=str(context['tenant']['id']),by_month=context['statement']['month'],
        date_from=context['statement']['start'].isoformat(),date_to=context['statement']['end'].isoformat(),
        rows=[],item_label=context['tenant']['account_number'],title='Tenant Statement of Account',
        generated_at=datetime.now(ZoneInfo('Africa/Johannesburg')),
        report_payload={key:context[key] for key in ('tenant','statement','banking','branding_rows')})
    return data


def render_pdf(context):
    from app.utils.pdf_render import html_to_pdf_bytes
    payload=html_to_pdf_bytes(render_template('program_billing/pm_soa_statement.html',**context,pdf_mode=True),base_url=request.host_url)
    if not payload.startswith(b'%PDF-') or len(payload)>20*1024*1024:
        raise ValueError('Invalid statement PDF')
    return payload


def output(context):
    # Reuse existing signed-preview and durable duplicate-send machinery, with a
    # distinct report/tenant scope. Historical local PDFs are never opened here.
    from .utilities_output import preview_token, verify_preview, send_email_once
    data=output_data(context)
    values=request.form if request.method=='POST' else request.args
    token=values.get('preview_token')
    if request.method=='POST' or values.get('format')=='pdf':
        verify_preview(data,token)
        address=None
        if request.method=='POST':
            if values.get('action')!='email':abort(400)
            from email_validator import validate_email,EmailNotValidError
            try:address=validate_email(values.get('to_email',''),check_deliverability=False).normalized
            except EmailNotValidError:abort(400,description='Enter a valid recipient email address.')
            subject=values.get('subject','').strip();message=values.get('body_text','').strip()
            if not subject or len(subject)>200 or any(ord(c)<32 for c in subject) or not message or len(message)>10000:
                abort(400,description='Enter a valid subject and message.')
            data.update(email_subject=subject,email_message=message)
        try:pdf=render_pdf(context)
        except HTTPException:raise
        except Exception:abort(503,description='The statement PDF could not be generated. No email was sent.')
        if request.method=='GET':
            response=send_file(BytesIO(pdf),mimetype='application/pdf',as_attachment=True,
                download_name='Tenant-SOA-'+context['tenant']['account_number']+'.pdf')
            response.headers['Cache-Control']='private, no-store'
            return response
        try:send_email_once(address,data,pdf,token)
        except HTTPException:raise
        except Exception:
            posting.db.session.rollback()
            abort(503,description='Email acceptance could not be confirmed. Check the outcome before retrying; this request will not be automatically resent.')
        flash('Mail transport accepted the statement. Inbox delivery is not confirmed.','success')
        return redirect(url_for('billing_bp.pm_soa_statement',property_id=context['property']['id'],tenant_id=context['tenant']['id'],
            month=data['by_month'],**{'from':data['date_from'],'to':data['date_to']}))
    context.update(preview_token=preview_token(data),default_email=context['tenant'].get('email') or '',
        default_subject='Statement of Account — '+context['property']['name'],
        default_body='Please find your Statement of Account attached.')
    response=current_app.make_response(render_template('program_billing/pm_soa_statement.html',**context))
    response.headers['Cache-Control']='private, no-store'
    response.headers['X-Content-Type-Options']='nosniff'
    return response
