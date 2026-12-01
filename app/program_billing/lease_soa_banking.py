"""Presentation-only receiving bank projection and existing Output integration."""
import sys
from datetime import datetime
from io import BytesIO
from zoneinfo import ZoneInfo
from flask import abort, request, current_app, render_template, send_file, flash, redirect, url_for
from flask_login import current_user
from sqlalchemy import inspect, text
from werkzeug.exceptions import HTTPException
from . import lease_soa_posting as posting


def manager_bank_accounts(property_id=None):
    """Authorized bank accounts in the current manager's PM Banking Register."""
    catalog=inspect(posting.db.session.connection())
    if not catalog.has_table('bil_bank_detail'):
        return []
    predicates=[]
    if catalog.has_table('bil_property_payment_account'):
        predicates.append('''EXISTS (SELECT 1 FROM bil_property_payment_account a
            JOIN bil_property p ON p.id=a.property_id
            WHERE a.bank_detail_id=b.id AND p.manager_id=:u)''')
    if catalog.has_table('bil_property') and 'bank_detail_id' in {c['name'] for c in catalog.get_columns('bil_property')}:
        predicates.append('EXISTS (SELECT 1 FROM bil_property p WHERE p.bank_detail_id=b.id AND p.manager_id=:u)')
    if catalog.has_table('bil_tenant'):
        tcols={c['name'] for c in catalog.get_columns('bil_tenant')}
        if {'bank_detail_id','manager_id'}<=tcols:
            predicates.append('EXISTS (SELECT 1 FROM bil_tenant t WHERE t.bank_detail_id=b.id AND t.manager_id=:u)')
    if not predicates:
        return []
    bcols={c['name'] for c in catalog.get_columns('bil_bank_detail')}
    branch='b.branch_name' if 'branch_name' in bcols else "'' AS branch_name"
    sql=(f'''SELECT b.id,b.bank_name,{branch},b.account_holder,b.account_number,
        b.branch_code,b.account_type FROM bil_bank_detail b
        WHERE ''' + ' OR '.join(predicates) + ' ORDER BY b.bank_name,b.account_holder,b.id')
    return [dict(r) for r in posting.db.session.execute(text(sql),dict(u=current_user.id)).mappings()]


def receiving_account(property_id, tenant_id=None):
    catalog=inspect(posting.db.session.connection())
    if not catalog.has_table('bil_bank_detail'):
        return None
    bcols={c['name'] for c in catalog.get_columns('bil_bank_detail')}
    branch='b.branch_name' if 'branch_name' in bcols else "'' AS branch_name"
    # Debtor-assigned receiving bank account takes precedence when set.
    if tenant_id is not None and catalog.has_table('bil_tenant'):
        tcols={c['name'] for c in catalog.get_columns('bil_tenant')}
        if {'bank_detail_id','manager_id'}<=tcols:
            row=posting.db.session.execute(text(f'''SELECT b.id,b.bank_name,{branch},b.account_holder,
                b.account_number,b.branch_code,b.account_type FROM bil_tenant t
                JOIN bil_bank_detail b ON b.id=t.bank_detail_id
                WHERE t.id=:t AND t.manager_id=:u'''),
                dict(t=tenant_id,u=current_user.id)).mappings().first()
            if row:
                return dict(row)
    # Fallback to the designated property's receiving bank account; never choose a global/default bank.
    if 'bank_detail_id' not in {c['name'] for c in catalog.get_columns('bil_property')}:
        return None
    row=posting.db.session.execute(text(f'''SELECT b.id,b.bank_name,{branch},b.account_holder,
        b.account_number,b.branch_code,b.account_type FROM bil_property p
        JOIN bil_bank_detail b ON b.id=p.bank_detail_id
        WHERE p.id=:p AND p.manager_id=:u AND NOT p.is_archived'''),
        dict(p=property_id,u=current_user.id)).mappings().first()
    return dict(row) if row else None


def issuer_details(property_id, branding_rows, banking=None):
    """Build issuer header details from selected branding and manager identity."""
    text_brand=next((b['details'] for b in (branding_rows or [])
        if isinstance(b.get('details'),dict) and b['details'].get('format')=='text'),None) or {}
    user_name=(getattr(current_user,'name',None) or '').strip()
    user_email=(getattr(current_user,'email',None) or '').strip()
    user_phone=(getattr(current_user,'phone',None) or getattr(current_user,'cellphone',None) or '').strip()
    name=(text_brand.get('business_name') or '').strip() or user_name or ((banking or {}).get('account_holder') or '').strip()
    address=(text_brand.get('address') or '').strip()
    contact=(text_brand.get('contact') or '').strip()
    email=user_email if user_email and user_email.lower() not in contact.lower() else ''
    phone=user_phone if user_phone and user_phone not in contact else ''
    return dict(name=name,address=address,contact=contact,phone=phone,email=email)


def output_data(context):
    from .utilities_output import FILTERS
    data=dict.fromkeys(FILTERS,'')
    payload={key:context[key] for key in ('tenant','statement','banking','branding_rows') if key in context}
    if 'issuer' in context:
        payload['issuer']=context['issuer']
    data.update(property=context['property'],source='tenant_accounts',report='tenant_statement',
        item_id=str(context['tenant']['id']),by_month=context['statement']['month'],
        date_from=context['statement']['start'].isoformat(),date_to=context['statement']['end'].isoformat(),
        rows=[],item_label=context['tenant']['account_number'],title='Tenant Statement of Account',
        generated_at=datetime.now(ZoneInfo('Africa/Johannesburg')),
        report_payload=payload)
    return data


def render_pdf(context):
    from app.utils.pdf_render import html_to_pdf_bytes
    weasyprint_mode=(sys.platform!='win32')
    payload=html_to_pdf_bytes(render_template('program_billing/pm_soa_statement.html',**context,
        pdf_mode=True,weasyprint_mode=weasyprint_mode),base_url=request.host_url)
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
