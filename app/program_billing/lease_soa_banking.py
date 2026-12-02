"""Presentation-only receiving bank projection, registered issuer details and Output/Finalisation integration."""
import base64
import re
import sys
from datetime import datetime
from io import BytesIO
from zoneinfo import ZoneInfo
from flask import abort, request, current_app, render_template, send_file, flash, redirect, url_for
from flask_login import current_user
from sqlalchemy import inspect, text
from werkzeug.exceptions import HTTPException
from . import lease_soa_posting as posting

BANK_NAME_MAP = {
    'fnb': 'FNB',
    'first national bank': 'First National Bank',
    'absa': 'ABSA',
    'absa bank': 'ABSA Bank',
    'nedbank': 'Nedbank',
    'standard bank': 'Standard Bank',
    'capitec': 'Capitec',
    'capitec bank': 'Capitec Bank',
    'investec': 'Investec',
    'investec bank': 'Investec Bank',
    'tyme': 'TymeBank',
    'tymebank': 'TymeBank',
    'tyme bank': 'TymeBank',
    'discovery': 'Discovery Bank',
    'discovery bank': 'Discovery Bank',
    'african bank': 'African Bank',
    'bidvest': 'Bidvest Bank',
    'bidvest bank': 'Bidvest Bank',
    'mercantile': 'Mercantile Bank',
    'mercantile bank': 'Mercantile Bank',
    'sasfin': 'Sasfin Bank',
    'sasfin bank': 'Sasfin Bank',
    'albaraka': 'Al Baraka Bank',
    'al baraka': 'Al Baraka Bank',
    'al baraka bank': 'Al Baraka Bank',
    'hbz': 'HBZ Bank',
    'hbz bank': 'HBZ Bank',
    'grindrod': 'Grindrod Bank',
    'grindrod bank': 'Grindrod Bank',
    'firstrand': 'FirstRand Bank',
    'firstrand bank': 'FirstRand Bank',
    'hsbc': 'HSBC',
    'ubs': 'UBS',
    'citibank': 'Citibank',
}


def format_bank_name(raw):
    """Format bank names cleanly for display (e.g. 'fnb' -> 'FNB') without altering DB values."""
    text_val = ' '.join(str(raw or '').split())
    if not text_val:
        return ''
    mapped = BANK_NAME_MAP.get(text_val.casefold())
    if mapped:
        return mapped
    if text_val == text_val.lower():
        if re.fullmatch(r'[a-z]{2,4}', text_val):
            return text_val.upper()
        return text_val.title()
    return text_val


def _format_bank_row(row):
    data = dict(row)
    data['bank_name'] = format_bank_name(data.get('bank_name'))
    return data


def manager_bank_accounts(property_id=None):
    """Authorized bank accounts in the current manager's PM Banking Register."""
    catalog = inspect(posting.db.session.connection())
    if not catalog.has_table('bil_bank_detail'):
        return []
    predicates = []
    if catalog.has_table('bil_property_payment_account'):
        predicates.append('''EXISTS (SELECT 1 FROM bil_property_payment_account a
            JOIN bil_property p ON p.id=a.property_id
            WHERE a.bank_detail_id=b.id AND p.manager_id=:u)''')
    if catalog.has_table('bil_property') and 'bank_detail_id' in {c['name'] for c in catalog.get_columns('bil_property')}:
        predicates.append('EXISTS (SELECT 1 FROM bil_property p WHERE p.bank_detail_id=b.id AND p.manager_id=:u)')
    if catalog.has_table('bil_tenant'):
        tcols = {c['name'] for c in catalog.get_columns('bil_tenant')}
        if {'bank_detail_id', 'manager_id'} <= tcols:
            predicates.append('EXISTS (SELECT 1 FROM bil_tenant t WHERE t.bank_detail_id=b.id AND t.manager_id=:u)')
    if not predicates:
        return []
    bcols = {c['name'] for c in catalog.get_columns('bil_bank_detail')}
    branch = 'b.branch_name' if 'branch_name' in bcols else "'' AS branch_name"
    sql = (f'''SELECT b.id,b.bank_name,{branch},b.account_holder,b.account_number,
        b.branch_code,b.account_type FROM bil_bank_detail b
        WHERE ''' + ' OR '.join(predicates) + ' ORDER BY b.bank_name,b.account_holder,b.id')
    return [_format_bank_row(r) for r in posting.db.session.execute(text(sql), dict(u=current_user.id)).mappings()]


def receiving_account(property_id, tenant_id=None):
    catalog = inspect(posting.db.session.connection())
    if not catalog.has_table('bil_bank_detail'):
        return None
    bcols = {c['name'] for c in catalog.get_columns('bil_bank_detail')}
    branch = 'b.branch_name' if 'branch_name' in bcols else "'' AS branch_name"
    # Debtor-assigned receiving bank account takes precedence when set.
    if tenant_id is not None and catalog.has_table('bil_tenant'):
        tcols = {c['name'] for c in catalog.get_columns('bil_tenant')}
        if {'bank_detail_id', 'manager_id'} <= tcols:
            row = posting.db.session.execute(text(f'''SELECT b.id,b.bank_name,{branch},b.account_holder,
                b.account_number,b.branch_code,b.account_type FROM bil_tenant t
                JOIN bil_bank_detail b ON b.id=t.bank_detail_id
                WHERE t.id=:t AND t.manager_id=:u'''),
                dict(t=tenant_id, u=current_user.id)).mappings().first()
            if row:
                return _format_bank_row(row)
    # Fallback to the designated property's receiving bank account; never choose a global/default bank.
    if 'bank_detail_id' not in {c['name'] for c in catalog.get_columns('bil_property')}:
        return None
    row = posting.db.session.execute(text(f'''SELECT b.id,b.bank_name,{branch},b.account_holder,
        b.account_number,b.branch_code,b.account_type FROM bil_property p
        JOIN bil_bank_detail b ON b.id=p.bank_detail_id
        WHERE p.id=:p AND p.manager_id=:u AND NOT p.is_archived'''),
        dict(p=property_id, u=current_user.id)).mappings().first()
    return _format_bank_row(row) if row else None


def _registered_property_owners(property_id):
    catalog = inspect(posting.db.session.connection())
    if not (catalog.has_table('bil_property_ownership') and catalog.has_table('bil_owner_identity')):
        return []
    ocols = {c['name'] for c in catalog.get_columns('bil_owner_identity')}
    acols = {c['name'] for c in catalog.get_columns('bil_property_ownership')}
    if not {'id', 'display_name'} <= ocols or not {'id', 'property_id', 'owner_id'} <= acols:
        return []
    select_parts = ['o.display_name AS name']
    for col in ('email', 'phone', 'postal_address', 'residential_address'):
        select_parts.append(f'o.{col}' if col in ocols else f"'' AS {col}")
    filters = ['a.property_id=:p', 'p.manager_id=:u']
    if 'supersedes_id' in acols:
        filters.append('NOT EXISTS(SELECT 1 FROM bil_property_ownership newer WHERE newer.supersedes_id=a.id)')
    if {'effective_from', 'effective_to'} <= acols:
        filters.append('((a.effective_to IS NULL OR a.effective_to>CURRENT_DATE) AND (a.effective_from IS NULL OR a.effective_from<=CURRENT_DATE))')
    sql = f'''SELECT {', '.join(select_parts)}
        FROM bil_property_ownership a
        JOIN bil_owner_identity o ON o.id=a.owner_id
        JOIN bil_property p ON p.id=a.property_id
        WHERE {' AND '.join(filters)}
        ORDER BY a.id ASC'''
    return [dict(r) for r in posting.db.session.execute(text(sql), dict(p=property_id, u=current_user.id)).mappings()]


def _draft_lessor_details(property_id):
    catalog = inspect(posting.db.session.connection())
    if not catalog.has_table('bil_lease_draft'):
        return {}
    row = posting.db.session.execute(text('''SELECT items FROM bil_lease_draft
        WHERE property_id=:p AND manager_id=:u AND COALESCE(status,'draft') NOT IN ('archived','cancelled','deleted')
        ORDER BY updated_at DESC, id DESC LIMIT 1'''), dict(p=property_id, u=current_user.id)).scalar()
    if not isinstance(row, dict):
        return {}
    lessors = (row.get('_contracting_lessors') or {}).get('identities') or []
    parties_lessor = (row.get('_parties') or {}).get('lessor') or {}
    candidates = [p for p in lessors if isinstance(p, dict)]
    if isinstance(parties_lessor, dict) and parties_lessor:
        candidates.append(parties_lessor)
    names = []
    address = ''
    phone = ''
    email = ''
    for item in candidates:
        n = (item.get('name') or item.get('legal_name') or '').strip()
        if n and n not in names:
            names.append(n)
        if not address:
            address = (item.get('postal_address') or item.get('residential_address') or item.get('address') or '').strip()
        if not phone:
            phone = (item.get('phone') or item.get('telephone') or '').strip()
        if not email:
            email = (item.get('email') or '').strip()
    return dict(name=' / '.join(names), address=address, phone=phone, email=email)


def issuer_details(property_id, branding_rows, banking=None):
    """Build issuer details strictly from selected letterhead and registered PM owner/lessor records.

    Never substitutes login credentials (current_user.name / current_user.email) for business contact details.
    """
    text_brand = next((b['details'] for b in (branding_rows or [])
        if isinstance(b.get('details'), dict) and b['details'].get('format') == 'text'), None) or {}
    owners = _registered_property_owners(property_id)
    lessor = _draft_lessor_details(property_id) if not owners else {}

    owner_name = ' / '.join(dict.fromkeys((o.get('name') or '').strip() for o in owners if (o.get('name') or '').strip()))
    owner_address = next(((o.get('postal_address') or o.get('residential_address') or '').strip()
                          for o in owners if (o.get('postal_address') or o.get('residential_address') or '').strip()), '')
    owner_phone = next(((o.get('phone') or '').strip() for o in owners if (o.get('phone') or '').strip()), '')
    owner_email = next(((o.get('email') or '').strip() for o in owners if (o.get('email') or '').strip()), '')

    name = (
        (text_brand.get('business_name') or '').strip()
        or owner_name
        or (lessor.get('name') or '').strip()
        or ((banking or {}).get('account_holder') or '').strip()
    )
    address = (
        (text_brand.get('address') or '').strip()
        or owner_address
        or (lessor.get('address') or '').strip()
    )
    contact = (text_brand.get('contact') or '').strip()
    raw_phone = (
        (text_brand.get('telephone') or text_brand.get('phone') or '').strip()
        or owner_phone
        or (lessor.get('phone') or '').strip()
    )
    raw_email = (
        (text_brand.get('email') or '').strip()
        or owner_email
        or (lessor.get('email') or '').strip()
    )
    phone = raw_phone if raw_phone and raw_phone not in contact else ''
    email = raw_email if raw_email and raw_email.lower() not in contact.lower() else ''
    from . import owner_short_name as short_names
    collective = short_names.collective_owner_name(property_id, posting.db.session)
    selected_short = short_names.selected_soa_short_name(property_id, posting.db.session, current_user.id) if not collective else None
    short_name = collective or ((selected_short.get('short_name') or '').strip() if selected_short else '')
    header_name = short_name.upper() if short_name else name
    account_with = short_name if short_name else name
    return dict(name=name, header_name=header_name, account_with=account_with, short_name=short_name,
                collective_owner_name=collective,
                address=address, contact=contact, phone=phone, email=email)


def output_data(context):
    from .utilities_output import FILTERS
    data = dict.fromkeys(FILTERS, '')
    payload = {key: context[key] for key in ('tenant', 'statement', 'banking', 'branding_rows') if key in context}
    if 'issuer' in context:
        payload['issuer'] = context['issuer']
    data.update(property=context['property'], source='tenant_accounts', report='tenant_statement',
        item_id=str(context['tenant']['id']), by_month=context['statement']['month'],
        date_from=context['statement']['start'].isoformat(), date_to=context['statement']['end'].isoformat(),
        rows=[], item_label=context['tenant']['account_number'], title='Tenant Statement of Account',
        generated_at=datetime.now(ZoneInfo('Africa/Johannesburg')),
        report_payload=payload)
    return data


def _brand_data_uris(property_id, branding_rows):
    """Embed selected logo/letterhead PNGs inline for server-side PDF rendering (no auth cookie loopback)."""
    uris = {}
    if not branding_rows:
        return uris
    from . import lease_soa_branding as branding
    for brand in branding_rows:
        details = brand.get('details') if isinstance(brand, dict) else None
        if not isinstance(details, dict) or details.get('format') != 'image':
            continue
        bid = str(brand.get('id') or '')
        if not bid:
            continue
        try:
            payload = branding.asset(property_id, bid)
            if payload:
                uris[bid] = 'data:image/png;base64,' + base64.b64encode(payload).decode('ascii')
        except Exception:
            continue
    return uris


def render_pdf(context):
    from app.utils.pdf_render import html_to_pdf_bytes
    prop_id = (context.get('property') or {}).get('id')
    brand_uris = _brand_data_uris(prop_id, context.get('branding_rows')) if prop_id else {}
    rendered_html = render_template(
        'program_billing/pm_soa_statement.html',
        **context,
        brand_data_uris=brand_uris,
        pdf_mode=True,
        weasyprint_mode=True,
    )
    payload = html_to_pdf_bytes(
        rendered_html,
        base_url=request.host_url,
        footer_left='E&OE',
        footer_right='Page [page] of [topage]',
    )
    if not payload.startswith(b'%PDF-') or len(payload) > 20 * 1024 * 1024:
        raise ValueError('Invalid statement PDF')
    return payload


def output(context):
    # Reuse existing signed-preview and durable duplicate-send machinery, with a
    # distinct report/tenant scope. Historical local PDFs are never opened here.
    from .utilities_output import preview_token, verify_preview, send_email_once
    data = output_data(context)
    values = request.form if request.method == 'POST' else request.args
    token = values.get('preview_token')
    if request.method == 'POST' or values.get('format') == 'pdf':
        if request.method == 'POST' and values.get('action') not in ('email', 'finalise'):
            abort(400)
        verify_preview(data, token)
        if request.method == 'POST' and values.get('action') == 'finalise':
            from . import lease_soa_finalisation as finalisation
            from .utilities_tokens import InsufficientUtilitiesTokens
            try:
                created, _ = finalisation.finalise(context['property']['id'], context['tenant']['id'], context)
            except InsufficientUtilitiesTokens as exc:
                posting.db.session.rollback()
                return render_template(
                    'program_billing/pm_soa_statement.html',
                    **context,
                    preview_token=preview_token(data),
                    error=exc.description,
                ), exc.code
            flash(
                'Statement of Account finalised. Contributing transactions are now locked.'
                if created else 'This Statement of Account period is already finalised.',
                'success',
            )
            return redirect(url_for(
                'billing_bp.pm_soa_statement',
                property_id=context['property']['id'],
                tenant_id=context['tenant']['id'],
                month=data['by_month'],
                **{'from': data['date_from'], 'to': data['date_to']},
            ))
        address = None
        if request.method == 'POST':
            from email_validator import validate_email, EmailNotValidError
            try:
                address = validate_email(values.get('to_email', ''), check_deliverability=False).normalized
            except EmailNotValidError:
                abort(400, description='Enter a valid recipient email address.')
            subject = values.get('subject', '').strip()
            message = values.get('body_text', '').strip()
            if not subject or len(subject) > 200 or any(ord(c) < 32 for c in subject) or not message or len(message) > 10000:
                abort(400, description='Enter a valid subject and message.')
            data.update(email_subject=subject, email_message=message)
        try:
            pdf = render_pdf(context)
        except HTTPException:
            raise
        except Exception:
            abort(503, description='The statement PDF could not be generated. No email was sent.')
        if request.method == 'GET':
            inline = values.get('disposition') == 'inline'
            response = send_file(
                BytesIO(pdf),
                mimetype='application/pdf',
                as_attachment=not inline,
                download_name='Tenant-SOA-' + context['tenant']['account_number'] + '.pdf',
            )
            response.headers['Cache-Control'] = 'private, no-store'
            if inline:
                response.headers['X-Frame-Options'] = 'SAMEORIGIN'
            return response
        try:
            send_email_once(address, data, pdf, token)
        except HTTPException:
            raise
        except Exception:
            posting.db.session.rollback()
            abort(503, description='Email acceptance could not be confirmed. Check the outcome before retrying; this request will not be automatically resent.')
        flash('Mail transport accepted the statement. Inbox delivery is not confirmed.', 'success')
        return redirect(url_for('billing_bp.pm_soa_statement', property_id=context['property']['id'], tenant_id=context['tenant']['id'],
            month=data['by_month'], **{'from': data['date_from'], 'to': data['date_to']}))
    context.update(preview_token=preview_token(data), default_email=context['tenant'].get('email') or '',
        default_subject='Statement of Account — ' + context['property']['name'],
        default_body='Please find your Statement of Account attached.')
    response = current_app.make_response(render_template('program_billing/pm_soa_statement.html', **context))
    response.headers['Cache-Control'] = 'private, no-store'
    response.headers['X-Content-Type-Options'] = 'nosniff'
    return response
