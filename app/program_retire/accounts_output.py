"""Accounts adapter for existing AIT preview, PDF, print and duplicate-safe email."""
from datetime import datetime,timezone
from io import BytesIO
from flask import abort,flash,g,redirect,render_template,request,send_file,url_for
from flask_login import current_user
from sqlalchemy.exc import IntegrityError,SQLAlchemyError
from werkzeug.exceptions import HTTPException
from app.extensions import db
from app.utils.report_output import digest,preview_token,verify_preview,send_report_once
from app.utils.pdf_render import html_to_pdf_bytes
from . import retire_bp
from .accounts import financial_home
from .home_access import home_administrator_required
from .payment_storage import sql
from . import accounts_data as data


def reserve(home_id,nonce,report):
    try:
        financial_home(home_id,consistent=True)
        db.session.execute(sql('INSERT INTO {schema}.retirement_account_output_email(request_key,organisation_id,user_id,report_digest,status) VALUES(:key,:home,:uid,:digest,\'attempted\')'),dict(key=nonce,home=home_id,uid=current_user.id,digest=digest(report)))
        db.session.commit()
    except IntegrityError:db.session.rollback();abort(409,description='This email preview was already submitted. Check its recorded outcome before sending again.')
    except SQLAlchemyError:db.session.rollback();abort(503,description='The email reservation failed. No email was attempted.')


def finish(home_id,nonce,status):
    try:
        financial_home(home_id,consistent=True)
        result=db.session.execute(sql('UPDATE {schema}.retirement_account_output_email SET status=:status,finished_at=now() WHERE request_key=:key AND organisation_id=:home AND user_id=:uid'),dict(status=status,key=nonce,home=home_id,uid=current_user.id))
        if result.rowcount!=1:raise ValueError('Missing reservation')
        db.session.commit()
    except Exception:db.session.rollback();abort(503,description='Email outcome could not be recorded. Retry remains blocked; check delivery.')


@retire_bp.route('/organisations/<int:organisation_id>/accounts/output',methods=['GET','POST'])
@home_administrator_required
def accounts_output(organisation_id):
    home=financial_home(organisation_id,consistent=True);fields=request.form if request.method=='POST' else request.args
    period=data.period_value(fields.get('period',datetime.now().strftime('%Y-%m')))
    selection=fields.get('selection','monthly_financial')
    if fields.get('entity',str(home.id))!=str(home.id) or fields.get('category','accounts')!='accounts' or selection not in ('monthly_financial','resident_statement'):abort(404)
    if any(fields.get(key) for key in ('date_from','date_to','by_month')):abort(400,description='Use the Accounts month and year selection.')
    try:resident_id=int(fields.get('resident_id') or 0)
    except (ValueError,TypeError):abort(400)
    available=data.ready();report=None;html='';token='';filename='';error=None;status=200;pdf_url=''
    residents=[dict(r) for r in db.session.execute(sql("SELECT id,reference,trim(first_names||' '||COALESCE(surname,'')) AS name FROM {schema}.retirement_resident WHERE organisation_id=:home ORDER BY reference"),dict(home=home.id)).mappings()]
    if fields.get('preview')=='1' or fields.get('format')=='pdf' or request.method=='POST':
        try:
            data.require_ready()
            report=data.monthly_report(home,period) if selection=='monthly_financial' else data.resident_statement(home,period,resident_id)
            if request.method=='POST' or fields.get('format')=='pdf':
                token=fields.get('preview_token','');claim=verify_preview('rcm-accounts',current_user.id,report,token)
            else:
                generated=datetime.now(timezone.utc).isoformat();token=preview_token('rcm-accounts',current_user.id,report,generated);claim=verify_preview('rcm-accounts',current_user.id,report,token)
            filename=('Resident-Statement-'+report['resident_reference'] if selection=='resident_statement' else 'Monthly-Financial-Statement')+'-Home-'+str(home.id)+'-'+period.strftime('%Y-%m')+'.pdf'
            html=render_template('program_retire/account_document.html',report=report,generated=claim['generated'])
            if fields.get('format')=='pdf' or request.method=='POST':
                if request.method=='POST' and fields.get('action')!='email':abort(400)
                try:
                    pdf=html_to_pdf_bytes(render_template('program_retire/account_pdf.html',document_html=html,title=report['title']),orientation='Landscape')
                    if not pdf.startswith(b'%PDF-'):raise ValueError('Invalid PDF')
                except Exception:abort(503,description='The financial PDF could not be prepared. No email was attempted; preview again before retrying.')
                if request.method=='POST':
                    send_report_once(fields=fields,pdf=pdf,filename=filename,label=report['title'],reserve=lambda:reserve(home.id,claim['nonce'],report),finish=lambda outcome:finish(home.id,claim['nonce'],outcome))
                    flash('Mail transport accepted the statement. Inbox delivery is not confirmed.','success')
                    return redirect(url_for('retire_bp.accounts_output',organisation_id=home.id,selection=selection,resident_id=resident_id,period=period.strftime('%Y-%m')))
                return send_file(BytesIO(pdf),mimetype='application/pdf',as_attachment=True,download_name=filename)
            pdf_url=url_for('retire_bp.accounts_output',organisation_id=home.id,selection=selection,resident_id=resident_id,period=period.strftime('%Y-%m'),format='pdf',preview_token=token)
        except HTTPException as problem:
            error=problem.description;status=problem.code
            if fields.get('format')=='pdf':return error,status
            if problem.code in (400,403,409):report=None;html='';token=''
    return render_template('program_retire/accounts_output.html',workspace_title='Accounts Output',organisation=home,period=period.strftime('%Y-%m'),selection=selection,resident_id=resident_id,residents=residents,available=available,
        report=report,document_html=html,preview_token=token,filename=filename,pdf_url=pdf_url,error=error),status
