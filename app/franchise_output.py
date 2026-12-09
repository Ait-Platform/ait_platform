"""Franchise adapter for the AIT current-report Output controls and mail service."""
from datetime import datetime
from io import BytesIO
from zoneinfo import ZoneInfo
from flask import abort, flash, redirect, render_template, request, send_file, url_for
from flask_login import current_user
from werkzeug.exceptions import HTTPException
from sqlalchemy.exc import SQLAlchemyError
from app.extensions import db
from app import franchisees as flow
from app.utils.report_output import preview_token, verify_preview, send_report_once
from app.utils.pdf_render import html_to_pdf_bytes


def report_data(registration):
    rows,totals=flow.client_activity()
    return dict(registration_id=registration.id,name=registration.full_name,
        number=registration.franchisee_number,rows=[dict(row._mapping) for row in rows],totals=totals)


def reserve_email(nonce):
    # Reuse the existing account registration audit, with an atomic row lock.
    # Only append Output attempt/status events; never rewrite existing history.
    try:
        row=flow.current_registration(lock=True)
        if not row or not row.is_active:abort(403)
        if any(e.get('output_nonce')==nonce for e in row.history or []):
            abort(409,description='This preview was already submitted for email. Check the previous outcome before creating a new preview.')
        flow.audit(row,'output_email_attempted',current_user.id,output_nonce=nonce)
        db.session.commit()
    except SQLAlchemyError:
        db.session.rollback();abort(503,description='The email request could not be recorded. No email was attempted.')



def finish_email(nonce,status):
    try:
        row=flow.current_registration(lock=True)
        if not row:raise RuntimeError('Missing registration')
        flow.audit(row,'output_email_'+status,current_user.id,output_nonce=nonce)
        db.session.commit()
    except Exception:
        db.session.rollback()
        abort(503,description='The email outcome could not be recorded. Retry is blocked; check delivery before using a new preview.')


def output_page():
    registration=flow.current_registration()
    if not registration or not registration.is_active:abort(403,description='An active Franchise registration is required for Output.')
    args=request.form if request.method=='POST' else request.args
    data=None;token='';claim=None;error=None;status=200;html=None;filename=''
    # This is an all-time report: never silently honour an unimplemented filter.
    if any(args.get(key) for key in ('by_month','date_from','date_to')):
        abort(400,description='Date filters do not apply to this cumulative activity report.')
    if args.get('entity',str(registration.id))!=str(registration.id) or args.get('category','activity')!='activity' or args.get('selection','client_activity')!='client_activity':abort(404)
    wanted=args.get('preview')=='1' or args.get('format')=='pdf' or request.method=='POST'
    if wanted:
        try:
            data=report_data(registration)
            if request.method=='POST' or args.get('format')=='pdf':
                token=args.get('preview_token','');claim=verify_preview('franchise',current_user.id,data,token)
            else:
                generated=datetime.now(ZoneInfo('Africa/Johannesburg')).isoformat()
                token=preview_token('franchise',current_user.id,data,generated)
                claim=verify_preview('franchise',current_user.id,data,token)
            filename=claim['generated'][:10]+'_'+data['number']+'_Client-Activity-Report.pdf'
            html=render_template('franchisees/activity_document.html',report=data,generated=claim['generated'])
            if request.method=='POST' or args.get('format')=='pdf':
                if request.method=='POST' and args.get('action')!='email':abort(400,description='Use Send Email to submit the report.')
                try:
                    pdf=html_to_pdf_bytes(render_template('franchisees/activity_pdf.html',document_html=html))
                    if not pdf.startswith(b'%PDF-'):raise RuntimeError('Invalid PDF')
                except Exception:
                    abort(503,description='The report PDF could not be generated. No email was attempted. Please try Preview again or contact AIT Admin.')
                if request.method=='POST':
                    send_report_once(fields=args,pdf=pdf,filename=filename,label='Client Activity Report',
                        reserve=lambda:reserve_email(claim['nonce']),finish=lambda state:finish_email(claim['nonce'],state))
                    flash('Mail transport accepted the report. Inbox delivery is not confirmed.','success')
                    return redirect(url_for('franchisee_bp.output'))
                return send_file(BytesIO(pdf),mimetype='application/pdf',as_attachment=True,download_name=filename)
        except HTTPException as exc:
            error,status=exc.description,exc.code
            if args.get('format')=='pdf':return error,status
            if claim is None:data=None;token='';html=None
    return render_template('franchisees/output.html',registration=registration,report=data,document_html=html,
        preview_token=token,filename=filename,error=error,
        pdf_url=url_for('franchisee_bp.output',format='pdf',preview_token=token) if data else ''),status


def _parse_iso_date(raw):
    from datetime import date as _date
    clean = str(raw or '').strip()
    if not clean:
        return None
    try:
        return _date.fromisoformat(clean)
    except ValueError:
        return None


def _json_safe_digest_payload(doc_type, data, program_slug='billing'):
    """Build deterministic JSON-serialisable digest payload for signed preview token verification."""
    slug = (program_slug or 'billing').strip().lower()
    if doc_type == 'soa':
        return {
            'doc_type': 'soa',
            'program_slug': slug,
            'account_code': data['account_code'],
            'client_name': data['client_name'],
            'period_label': data['period_label'],
            'opening': f"{data['opening_balance']:.2f}",
            'debits': f"{data['total_debits']:.2f}",
            'credits': f"{data['total_credits']:.2f}",
            'closing': f"{data['closing_balance']:.2f}",
            'rows': [
                [r['id'], r['date_label'], r['reference'], r['debit_display'], r['credit_display'], r['balance_display']]
                for r in data['rows']
            ],
        }
    if doc_type == 'financial_summary':
        return {
            'doc_type': 'financial_summary',
            'program_slug': slug,
            'month': data['reporting_month'],
            'clients': data['active_independent_clients'],
            'charges': f"{data['total_client_charges']:.2f}",
            'payments': f"{data['payments_received']:.2f}",
            'outstanding': f"{data['outstanding_client_balances']:.2f}",
            'ait': f"{data['ait_subscription_deductions']:.2f}",
            'margin': f"{data['potential_franchisee_margin']:.2f}",
            'net_cash': f"{data['actual_net_cash_position']:.2f}",
        }
    if doc_type == 'client_register':
        return {
            'doc_type': 'client_register',
            'program_slug': slug,
            'rows': [
                [
                    a['account_code'],
                    a['display_name'],
                    a['classification'],
                    a['monthly_client_tariff_2dp'],
                    a['balance_2dp'],
                    a['status'],
                ]
                for a in data['accounts']
            ],
        }
    if slug == 'mechanic':
        return {
            'doc_type': 'activity_register',
            'program_slug': slug,
            'month': data.get('reporting_month', ''),
            'totals': {k: str(v) for k, v in (data.get('totals') or {}).items()},
            'rows': [
                [
                    r.get('client_key') or '',
                    r.get('classification') or '',
                    int(r.get('quotations') or 0),
                    int(r.get('invoices') or 0),
                    int(r.get('soas') or 0),
                    int(r.get('boqs') or 0),
                    r.get('standard_client_tariff_2dp') or '0.00',
                    r.get('ait_charge_2dp') or '0.00',
                ]
                for r in (data.get('rows') or [])
            ],
        }
    return {
        'doc_type': 'activity_register',
        'program_slug': slug,
        'month': data['reporting_month'],
        'totals': {k: str(v) for k, v in data['totals'].items()},
        'rows': [
            [r['client_key'], r['classification'], r['registered_properties'], r['active_tenancies'],
             r['registered_meters'], r['municipal_accounts'], r['monthly_municipal_bills'],
             r['standard_client_tariff_2dp'], r['ait_charge_2dp'], r['potential_margin_2dp']]
            for r in data['rows']
        ],
    }


def client_output_page():
    """Global Franchisee Output hub for Client SOA, Financial Summary, Client Register, and Activity Register.

    Supports Preview, Print, Download PDF (ReportLab), and duplicate-protected Email with editable recipient.
    Suspended Franchisees retain read-only Preview/Print/PDF access to historical records, while Email sending
    requires an active non-suspended registration.
    """
    from app.franchise_client_billing import (
        authorised_franchise_programmes_for_user,
        build_client_soa,
        build_franchise_activity_register,
        build_franchise_financial_summary,
        franchise_client_schema_ready,
        get_authorised_client_account,
        get_franchise_programme_adapter,
        parse_reporting_month,
        render_client_soa_pdf,
        render_franchise_activity_register_pdf,
        render_franchise_client_register_pdf,
        render_franchise_financial_summary_pdf,
        render_pt_legacy_activity_pdf,
        require_franchise_programme_access,
        sync_franchise_client_accounts,
    )

    registration = flow.current_registration()
    if not registration or registration.status != 'Approved':
        abort(403, description='An approved Franchise registration is required for Franchisee Output.')

    args = request.form if request.method == 'POST' else request.args
    authorised_programmes = authorised_franchise_programmes_for_user(current_user.id, session=db.session)
    auth_slugs = [p['slug'] for p in authorised_programmes]

    raw_prog = (args.get('programme') or '').strip().lower()
    raw_aid = args.get('account_id', type=int) if hasattr(args, 'get') else None
    if raw_prog:
        program_slug = raw_prog
    elif raw_aid:
        try:
            acc = get_authorised_client_account(current_user.id, raw_aid, session=db.session)
            program_slug = str(acc['program_slug'])
        except PermissionError as exc:
            abort(403, description=str(exc))
    else:
        program_slug = 'billing' if 'billing' in auth_slugs else (auth_slugs[0] if auth_slugs else 'billing')

    adapter = get_franchise_programme_adapter(program_slug)
    if adapter is None:
        abort(403, description='Unsupported Franchise programme.')

    try:
        require_franchise_programme_access(
            current_user.id,
            program_slug,
            require_active_for_write=(request.method == 'POST'),
            allow_suspended_readonly=True,
            session=db.session,
        )
    except PermissionError as exc:
        abort(403, description=str(exc))

    doc_type = (args.get('doc_type') or 'soa').strip().lower()
    if doc_type not in {'soa', 'financial_summary', 'client_register', 'activity_register'}:
        abort(400, description='Unsupported output document type.')

    schema_ready = franchise_client_schema_ready(db.session)
    accounts = sync_franchise_client_accounts(current_user.id, program_slug, session=db.session) if schema_ready else []
    account_id = raw_aid
    if account_id is None and accounts:
        account_id = accounts[0]['id']

    reporting_month, _, _ = parse_reporting_month(args.get('month'))
    date_from = _parse_iso_date(args.get('date_from'))
    date_to = _parse_iso_date(args.get('date_to'))

    wanted = args.get('preview') == '1' or args.get('format') == 'pdf' or request.method == 'POST'
    report_obj = None
    doc_html = None
    token = ''
    filename = ''
    error = None
    status = 200
    default_email = current_user.email or ''
    default_subject = ''
    default_body = ''
    doc_label = ''

    if wanted:
        try:
            generated_now = datetime.now(ZoneInfo('Africa/Johannesburg')).isoformat()
            if doc_type == 'soa':
                if not account_id:
                    abort(400, description='Select a Franchisee client account to generate a Statement of Account.')
                report_obj = build_client_soa(
                    current_user.id,
                    account_id,
                    date_from=date_from,
                    date_to=date_to,
                    expected_program_slug=program_slug,
                    session=db.session,
                )
                doc_html = render_template('franchisees/_client_soa_document.html', soa=report_obj)
                doc_label = f"Statement of Account ({report_obj['account_code']})"
                default_email = report_obj['client_email'] or (current_user.email or '')
                default_subject = f"Statement of Account — {report_obj['client_name']} ({report_obj['account_code']})"
                default_body = (
                    f"Please find attached your Statement of Account for {report_obj['program_label']} "
                    f"({report_obj['period_label']})."
                )
            elif doc_type == 'financial_summary':
                report_obj = build_franchise_financial_summary(
                    current_user.id,
                    program_slug,
                    reporting_month=reporting_month,
                    session=db.session,
                )
                doc_html = render_template(
                    'franchisees/_financial_summary_document.html',
                    summary=report_obj,
                    registration=registration,
                )
                doc_label = f"Franchisee Financial Summary ({reporting_month})"
                default_subject = f"Franchisee Financial Summary — {registration.franchisee_number} ({reporting_month})"
                default_body = (
                    f"Please find attached the monthly Franchisee Financial Summary for "
                    f"{report_obj['program_label']} ({reporting_month})."
                )
            elif doc_type == 'client_register':
                report_obj = {
                    'program_slug': program_slug,
                    'program_label': adapter.program_label,
                    'accounts': accounts,
                }
                doc_html = render_template(
                    'franchisees/_client_register_document.html',
                    program_slug=program_slug,
                    program_label=adapter.program_label,
                    accounts=accounts,
                    registration=registration,
                    generated=generated_now,
                )
                doc_label = f"Franchisee Client Register ({adapter.program_label})"
                default_subject = f"Franchisee Client Register — {adapter.program_label} ({registration.franchisee_number})"
                default_body = (
                    f"Please find attached the Franchisee Client Register for "
                    f"{adapter.program_label} ({registration.franchisee_number})."
                )
            elif program_slug == 'mechanic':
                report_obj = build_franchise_activity_register(
                    current_user.id,
                    program_slug,
                    reporting_month=reporting_month,
                    session=db.session,
                )
                doc_html = render_template(
                    'franchisees/_pt_activity_document.html',
                    activity=report_obj,
                    registration=registration,
                )
                doc_label = f"ProTrade Activity Register ({reporting_month})"
                default_subject = f"ProTrade Activity Register — {registration.franchisee_number} ({reporting_month})"
                default_body = (
                    f"Please find attached the monthly ProTrade Franchisee Activity Register for "
                    f"{registration.full_name} ({registration.franchisee_number}, {reporting_month})."
                )
            else:
                report_obj = build_franchise_activity_register(
                    current_user.id,
                    program_slug,
                    reporting_month=reporting_month,
                    session=db.session,
                )
                doc_html = render_template(
                    'franchisees/_pm_activity_document.html',
                    activity=report_obj,
                    registration=registration,
                )
                doc_label = f"Franchisee Activity Register ({reporting_month})"
                default_subject = f"Franchisee Activity Register — {registration.franchisee_number} ({reporting_month})"
                default_body = (
                    f"Please find attached the Franchisee Activity Register for "
                    f"{report_obj['program_label']} ({reporting_month})."
                )

            digest_payload = _json_safe_digest_payload(doc_type, report_obj, program_slug=program_slug)
            if request.method == 'POST' or args.get('format') == 'pdf':
                token = args.get('preview_token', '')
                claim = verify_preview('franchise-client', current_user.id, digest_payload, token)
            else:
                token = preview_token('franchise-client', current_user.id, digest_payload, generated_now)
                claim = verify_preview('franchise-client', current_user.id, digest_payload, token)

            if doc_type == 'soa':
                filename = f"{claim['generated'][:10]}_{report_obj['account_code']}_Statement-of-Account.pdf"
            elif doc_type == 'financial_summary':
                filename = f"{reporting_month}_{registration.franchisee_number}_{adapter.code_prefix}_Financial-Summary.pdf"
            elif doc_type == 'client_register':
                filename = f"{claim['generated'][:10]}_{registration.franchisee_number}_{adapter.code_prefix}_Client-Register.pdf"
            elif program_slug == 'mechanic':
                filename = f"{reporting_month}_{registration.franchisee_number}_PT_Activity-Register.pdf"
            else:
                filename = f"{reporting_month}_{registration.franchisee_number}_Activity-Register.pdf"

            if request.method == 'POST' or args.get('format') == 'pdf':
                if request.method == 'POST' and args.get('action') != 'email':
                    abort(400, description='Use Send Email to submit the report.')
                if doc_type == 'soa':
                    pdf_bytes = render_client_soa_pdf(report_obj)
                elif doc_type == 'financial_summary':
                    pdf_bytes = render_franchise_financial_summary_pdf(
                        report_obj,
                        franchisee_name=registration.full_name or registration.email,
                        franchisee_number=registration.franchisee_number or '',
                    )
                elif doc_type == 'client_register':
                    pdf_bytes = render_franchise_client_register_pdf(
                        accounts,
                        program_slug=program_slug,
                        program_label=adapter.program_label,
                        franchisee_name=registration.full_name or registration.email,
                        franchisee_number=registration.franchisee_number or '',
                    )
                elif program_slug == 'mechanic':
                    from app.program_mechanic.pt_activity import render_pt_franchise_activity_register_pdf
                    pdf_bytes = render_pt_franchise_activity_register_pdf(
                        report_obj,
                        franchisee_name=registration.full_name or registration.email,
                        franchisee_number=registration.franchisee_number or '',
                    )
                else:
                    pdf_bytes = render_franchise_activity_register_pdf(
                        report_obj,
                        franchisee_name=registration.full_name or registration.email,
                        franchisee_number=registration.franchisee_number or '',
                    )
                if not pdf_bytes.startswith(b'%PDF-'):
                    abort(503, description='The PDF could not be generated. No email was attempted.')

                if request.method == 'POST':
                    send_report_once(
                        fields=args,
                        pdf=pdf_bytes,
                        filename=filename,
                        label=doc_label,
                        reserve=lambda: reserve_email(claim['nonce']),
                        finish=lambda state: finish_email(claim['nonce'], state),
                    )
                    flash(f'{doc_label} accepted by mail transport. Inbox delivery is not confirmed.', 'success')
                    return redirect(url_for(
                        'franchisee_bp.client_output',
                        programme=program_slug,
                        doc_type=doc_type,
                        account_id=account_id if doc_type == 'soa' else None,
                        month=reporting_month if doc_type in {'financial_summary', 'activity_register'} else None,
                    ))
                return send_file(BytesIO(pdf_bytes), mimetype='application/pdf', as_attachment=True, download_name=filename)
        except PermissionError as exc:
            abort(403, description=str(exc))
        except HTTPException as exc:
            error, status = exc.description, exc.code
            if args.get('format') == 'pdf':
                return error, status
            report_obj = None
            doc_html = None
            token = ''

    pdf_url = ''
    if report_obj and token:
        pdf_url = url_for(
            'franchisee_bp.client_output',
            programme=program_slug,
            doc_type=doc_type,
            account_id=account_id if doc_type == 'soa' else None,
            month=reporting_month if doc_type in {'financial_summary', 'activity_register'} else None,
            date_from=date_from.isoformat() if date_from else None,
            date_to=date_to.isoformat() if date_to else None,
            format='pdf',
            preview_token=token,
        )

    return render_template(
        'franchisees/client_output.html',
        registration=registration,
        program_slug=program_slug,
        program_label=adapter.program_label,
        authorised_programmes=authorised_programmes,
        doc_type=doc_type,
        accounts=accounts,
        account_id=account_id,
        reporting_month=reporting_month,
        date_from=date_from.isoformat() if date_from else '',
        date_to=date_to.isoformat() if date_to else '',
        report=report_obj,
        document_html=doc_html,
        preview_token=token,
        filename=filename,
        pdf_url=pdf_url,
        default_email=request.form.get('to_email', default_email),
        default_subject=request.form.get('subject', default_subject),
        default_body=request.form.get('body_text', default_body),
        doc_label=doc_label,
        error=error,
    ), status
