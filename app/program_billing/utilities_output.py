"""Read-only property Utilities reports, with explicit previewed PDF email."""
import hashlib,json
from datetime import datetime
from zoneinfo import ZoneInfo
from io import BytesIO
from flask import request,render_template,abort,current_app,flash,redirect,url_for,send_file,jsonify
from flask_login import current_user
from sqlalchemy import text
from itsdangerous import URLSafeTimedSerializer,BadSignature,SignatureExpired
from werkzeug.exceptions import HTTPException
from app.extensions import db
from .metsoa_setup_safety import property_scope

from .utilities_output_reports import CATALOG,SOURCES,PERIOD_REPORTS,report_destinations

FILTERS=('source','report','item_id','by_month','date_from','date_to','billing_month','recipient_id','test_report')

def meter_histories(choices,rows,history):
    """Use canonical saved-reading monthly consumption; never derived estimates."""
    from .reading_consumption import derived
    from decimal import Decimal
    grouped=[]
    for meter in choices:
        selected=sorted((r for r in rows if r['meter_id']==meter['id']),key=lambda r:(r['reading_date'],r['id']))
        if not selected:continue
        saved=[r for r in history if r['meter_id']==meter['id']]
        periods={}
        for row in selected:
            period=row['reading_date'].strftime('%Y-%m')
            if period not in periods:periods[period]=derived(meter,period,saved)
        closing={}
        for period,values in periods.items():
            if values:
                matches=[r for r in saved if r['reading_date']==values['new_date'] and Decimal(str(r['reading_value']))==values['new_read']]
                closing[period]=max(matches,key=lambda r:r['id'])['id']
        display=[];consumptions=[]
        for row in selected:
            period=row['reading_date'].strftime('%Y-%m');values=periods[period]
            canonical=bool(values and closing.get(period)==row['id'])
            prior=max((r for r in saved if (r['reading_date'],r['id'])<(row['reading_date'],row['id'])),key=lambda r:(r['reading_date'],r['id']),default=None)
            display.append(dict(row,past_reading=values['last_read'] if canonical else prior['reading_value'] if prior else None,consumption=values['consumption'] if canonical else None))
            if canonical:consumptions.append(values['consumption'])
        total=sum(consumptions,Decimal(0));count=len(consumptions)
        grouped.append(dict(meter=meter,unit='kL' if meter['utility_type'].lower()=='water' else 'kWh',rows=display,valid_months=count,total_consumption=total,average=total/count if count else None))
    return grouped


def report(p,args):
    property_scope(p)
    from .utilities_capture import meters,readings,statements,day
    source=args.get('source','readings')
    if source not in CATALOG:abort(400,description='Select a supported report source.')
    key=args.get('report') or CATALOG[source][0][0]
    if key not in dict(CATALOG[source]):abort(400,description='Select a report belonging to the selected source.')
    account_choices=[dict(r) for r in db.session.execute(text('SELECT id,account_number FROM bil_muni_account WHERE property_id=:p ORDER BY account_number,id'),dict(p=p)).mappings()]
    all_choices={name:([] if name in ('portfolio','full_lease') else meters(p) if name in ('readings','linked_meters') else account_choices) for name in SOURCES}
    choices=all_choices[source];item=args.get('item_id','')
    selected=next((m for m in choices if str(m['id'])==item),None) if item else None
    if item and not selected:abort(403)
    date_from=args.get('date_from','');date_to=args.get('date_to','')
    if key=='arrangement_register':date_from=date_to=''
    by_month=str(args.get('by_month') or '')
    if by_month:
        from .municipal_metsoa import month_context
        _,month_start,month_end=month_context(by_month)
        date_from=month_start.isoformat();date_to=month_end.isoformat()
    first=day(date_from) if date_from else None;last=day(date_to) if date_to else None
    if first and last and first>last:abort(400,description='Date From must not be later than Date To.')
    history=readings(p) if key=='history' else statements(p) if key=='metro_reconciliation' else []
    if key=='metro_reconciliation' and by_month:
        from .utilities_capture import select_statements
        history=select_statements(history,item,by_month)
    rows=[]
    for row in history:
        if item and str(row['meter_id'] if source=='readings' else row['account_id'])!=item:continue
        recorded=row['reading_date'] if source=='readings' else row['statement_date']
        if not (key=='metro_reconciliation' and by_month) and ((first and recorded<first) or (last and recorded>last)):continue
        rows.append(row)
    prop=db.session.execute(text('SELECT id,name,address,manager_id FROM bil_property WHERE id=:p'),dict(p=p)).mappings().one()
    groups=meter_histories(choices,rows,history) if key=='history' else []
    if key=='history':rows.sort(key=lambda r:(r['reading_date'],r['id']))
    default_item_label='All Managed Properties' if source=='portfolio' else ('All Meters' if source in ('readings','linked_meters') else 'All Accounts')
    data=dict(by_month=by_month,report=key,catalog=CATALOG,source_labels=SOURCES,meter_reports=groups,property=prop,source=source,title=dict(CATALOG[source])[key],choices=choices,all_choices=all_choices,item_id=item,item_label=selected['meter_number' if source in ('readings','linked_meters') else 'account_number'] if selected else default_item_label,rows=rows,date_from=date_from,date_to=date_to,generated_at=datetime.now(ZoneInfo('Africa/Johannesburg')),billing_month=args.get('billing_month',''))
    from .utilities_output_reports import populate
    populate(data,args,db.session)
    data['directory_reports']=report_destinations()
    data['save_period_end']=report_end_date(data)
    return data


def report_end_date(data):
    """Filename date only; existing report periods and calculations are unchanged."""
    if data['date_to']:return data['date_to']
    if data['report']=='arrangement_register':
        from .municipal_metsoa import month_context
        return month_context(data['billing_month'])[2].isoformat()
    dates=[row.get('reading_date') or row.get('statement_date') for row in data['rows']]
    dates=[value for value in dates if value is not None]
    return max(dates).isoformat() if dates else data['generated_at'].date().isoformat()


def digest(data):
    values=dict(property=dict(data['property']),rows=data['rows'],item_label=data['item_label'])
    if data['report']=='history':values['meter_reports']=data['meter_reports']
    if data['report_payload'] is not None:values['report_payload']=data['report_payload']
    return hashlib.sha256(json.dumps(values,sort_keys=True,default=str).encode()).hexdigest()

def serializer():return URLSafeTimedSerializer(current_app.secret_key,salt='pm-utilities-output')

def preview_token(data):
    return serializer().dumps(dict(user=current_user.id,property=data['property']['id'],filters={k:data[k] for k in FILTERS},digest=digest(data),generated_at=data['generated_at'].isoformat()))

def verify_preview(data,token):
    try:saved=serializer().loads(token or '',max_age=1800)
    except SignatureExpired:abort(400,description='This preview expired after 30 minutes. Click Preview again before saving, printing or emailing the report.')
    except BadSignature:abort(400,description='The preview could not be validated. Click Preview again before saving, printing or emailing the report.')
    if saved.get('user')!=current_user.id or saved.get('property')!=data['property']['id'] or saved.get('filters')!={k:data[k] for k in FILTERS}:abort(400,description='Report selection changed. Click Preview again before saving, printing or emailing.')
    if saved.get('digest')!=digest(data):abort(409,description='Report records changed after preview. Click Preview again before saving, printing or emailing.')
    data['generated_at']=datetime.fromisoformat(saved['generated_at'])

def render_pdf(data):
    if data['report']=='property_portfolio':
        from .portfolio_pdf import build_portfolio_pdf
        return build_portfolio_pdf(data['report_payload'])
    if data['report']=='municipal_submission':
        from .municipal_readings_pdf import render_pdf as municipal_pdf
        return municipal_pdf(data['report_payload'])
    if data['report']=='metsoa_statement':
        from .municipal_metsoa import pdf_bytes
        return pdf_bytes(data['report_markup'],test_mode=data['test_report']=='1')
    from app.utils.pdf_render import html_to_pdf_bytes
    options={'orientation':'Landscape'} if data['report']=='arrangement_register' else {}
    return html_to_pdf_bytes(render_template('program_billing/utilities_report_pdf.html',**data),**options)

def email_pdf(address,data,pdf):
    from app.utils.mailer import send_pdf_email
    transport = current_app.extensions.get('mail')
    if current_app.config.get('MAIL_SUPPRESS_SEND') or getattr(transport, 'suppress', False):
        raise RuntimeError('Mail transport is suppressed; no SMTP acceptance occurred')
    if data['report']=='property_portfolio':
        return send_pdf_email(address,'Property Portfolio','Please find the requested Property Portfolio report attached.',pdf,'Property_Portfolio.pdf')
    if data['report']=='tenant_statement':
        from app.utils.mailer import send_standard_report_email
        return send_standard_report_email(address,data['email_subject'],'',pdf,
            'Tenant-SOA-'+data['item_label']+'.pdf',message=data['email_message'],document_label='Statement of Account')
    return send_pdf_email(address,data['property']['name']+' — '+data['title'],'Please find the requested Utilities report attached.',pdf,'Utilities-'+data['report']+'.pdf')


def send_email_once(address, data, pdf, token):
    """Durably claim one preview/recipient request before SMTP, across workers.

    SMTP and PostgreSQL cannot commit atomically. Keep attempted receipts even
    on failure/timeout so an uncertain outcome never causes an automatic resend.
    A fresh explicit Preview creates a new request for an intentional retry.
    """
    key = hashlib.sha256(json.dumps([current_user.id, data['property']['id'],
                                    token, address], separators=(',', ':')).encode()).hexdigest()
    params = dict(p=data['property']['id'], u=current_user.id, key=key)
    try:
        db.session.execute(text('SELECT pg_advisory_xact_lock(hashtextextended(:key,0))'),
                           dict(key='pm-utilities-email:' + key))
        exists = db.session.execute(text("""SELECT id FROM bil_utilities_capture_audit
            WHERE property_id=:p AND actor_id=:u AND kind='output_email'
            AND after_data->>'request_key'=:key LIMIT 1"""), params).scalar()
        if exists:
            abort(409, description='This email request has already been submitted. It will not be sent again. Check the previous outcome before using Preview for an intentional new request.')
        details = dict(request_key=key, status='attempted', report=data['report'])
        db.session.execute(text("""INSERT INTO bil_utilities_capture_audit
            (property_id,kind,record_id,actor_id,after_data)
            VALUES(:p,'output_email',:p,:u,CAST(:details AS json))"""),
            dict(params, details=json.dumps(details)))
        db.session.commit()
    except Exception:
        db.session.rollback()
        raise
    if not email_pdf(address, data, pdf):
        raise RuntimeError('Email delivery not confirmed')
    # Append acceptance evidence only after the mail transport returns success.
    details['status'] = 'accepted'
    try:
        db.session.execute(text("""INSERT INTO bil_utilities_capture_audit
            (property_id,kind,record_id,actor_id,after_data)
            VALUES(:p,'output_email',:p,:u,CAST(:details AS json))"""),
            dict(params, details=json.dumps(details)))
        db.session.commit()
    except Exception:
        db.session.rollback()
        raise


def page(p):
    if request.values.get('source')=='full_lease':
        from .utilities_full_lease import page as lease_page
        return lease_page(p)
    property_scope(p);args=request.form if request.method=='POST' else request.args
    error=None;status=200;verified_token=None
    try:data=report(p,args)
    except HTTPException as exc:
        if exc.code!=400:raise
        fallback=args.to_dict();fallback.pop('date_from',None);fallback.pop('date_to',None);fallback.pop('by_month',None)
        if fallback.get('source') not in CATALOG:fallback['source']='readings'
        if fallback.get('report') not in dict(CATALOG[fallback['source']]):fallback['report']=CATALOG[fallback['source']][0][0]
        fallback.pop('preview',None);fallback.pop('format',None);fallback.pop('action',None)
        if fallback.get('report')=='arrangement_register':fallback.pop('billing_month',None)
        data=report(p,fallback);data.update(date_from=args.get('date_from',''),date_to=args.get('date_to',''),rows=[],meter_reports=[])
        error=exc.description;status=400
    previewed=not error and args.get('preview')=='1'
    address=args.get('email_to',getattr(current_user,'email','') or '')
    if request.method=='POST' or args.get('format')=='pdf':
        if not error:
            try:
                verify_preview(data,args.get('preview_token'))
                verified_token=args.get('preview_token')
                if request.method=='POST':
                    if args.get('action')!='email':abort(400,description='Select Email to send this report.')
                    from email_validator import validate_email,EmailNotValidError
                    try:address=validate_email(address,check_deliverability=False).normalized
                    except EmailNotValidError:abort(400,description='Enter a valid recipient email address.')
                try:pdf=render_pdf(data)
                except HTTPException:
                    raise
                except Exception as exc:
                    current_app.logger.exception('Utilities report PDF failed')
                    message='The PDF could not be generated. The preview is HTML; the PDF renderer failed. Please contact the administrator.'
                    if data['report']=='metsoa_statement' and "Executable doesn't exist" in str(exc):
                        message='The METSOA PDF browser is unavailable on the server. An administrator must restore the configured Chromium installation. Previewing again will not repair it.'
                    abort(503,description=message)
                download_filename='Property_Portfolio.pdf' if data['report']=='property_portfolio' else 'Utilities-'+data['report']+'.pdf'
                if request.method=='GET':return send_file(BytesIO(pdf),mimetype='application/pdf',as_attachment=args.get('download')=='1',download_name=download_filename)
                try:
                    send_email_once(address,data,pdf,args.get('preview_token'))
                except HTTPException:
                    raise
                except Exception:
                    current_app.logger.exception('Utilities report email failed');abort(503,description='The report could not be emailed. Delivery was not confirmed; please try again or contact the administrator.')
                flash('Mail transport accepted the Property Portfolio report. Inbox delivery is not confirmed.' if data['report']=='property_portfolio' else 'Mail transport accepted the Utilities report. Inbox delivery is not confirmed.','success')
                redirect_kwargs={k:data[k] for k in FILTERS}
                if args.get('origin'):redirect_kwargs['origin']=args.get('origin')
                return redirect(url_for('billing_bp.utilities_output',property_id=p,preview='1',**redirect_kwargs))
            except HTTPException as exc:error=exc.description;status=exc.code
    if error and request.method=='GET' and args.get('format')=='pdf' and request.accept_mimetypes.best=='application/json':
        return jsonify(error=error),status
    return render_template('program_billing/utilities_output.html',**data,previewed=previewed,preview_token=(verified_token or preview_token(data)) if previewed else '',email_to=address,error=error),status
