"""Existing AIT Output adapter, using a strict non-confidential service whitelist."""
from datetime import datetime,timezone
from io import BytesIO
from flask import abort,flash,redirect,render_template,request,send_file,url_for
from flask_login import current_user
from sqlalchemy.exc import IntegrityError,SQLAlchemyError
from werkzeug.exceptions import HTTPException
from app.extensions import db
from app.utils.report_output import digest,preview_token,verify_preview,send_report_once
from app.utils.pdf_render import html_to_pdf_bytes
from . import retire_bp,care_access as access,care_data as data
from .home_access import home_administrator_required
from .payment_storage import sql

def reserve(home_id,nonce,report):
    try:
        access.operator_home(home_id)
        db.session.execute(sql('INSERT INTO {schema}.retirement_care_output_email(request_key,organisation_id,user_id,report_digest,status) VALUES(:key,:home,:uid,:digest,\'attempted\')'),dict(key=nonce,home=home_id,uid=current_user.id,digest=digest(report)))
        db.session.commit()
    except IntegrityError:db.session.rollback();abort(409,description='This email preview was already submitted. Check its recorded outcome before sending again.')
    except SQLAlchemyError:db.session.rollback();abort(503,description='The email reservation failed. No email was attempted.')


def finish(home_id,nonce,status):
    try:
        access.operator_home(home_id)
        result=db.session.execute(sql('UPDATE {schema}.retirement_care_output_email SET status=:status,finished_at=now() WHERE request_key=:key AND organisation_id=:home AND user_id=:uid'),dict(status=status,key=nonce,home=home_id,uid=current_user.id))
        if result.rowcount!=1:raise ValueError('Missing reservation')
        db.session.commit()
    except Exception:db.session.rollback();abort(503,description='Email outcome could not be recorded. Retry remains blocked; check delivery.')



@retire_bp.route('/organisations/<int:organisation_id>/care/output',methods=['GET','POST'])
@home_administrator_required
def care_output(organisation_id):
    home=access.operator_home(organisation_id);fields=request.form if request.method=='POST' else request.args
    today=datetime.now(timezone.utc).date()
    start,end=data.dates(fields.get('from',today.replace(day=1).isoformat()),fields.get('to',today.isoformat()))
    profession=fields.get('profession','all')
    if fields.get('entity',str(home.id))!=str(home.id) or profession not in ('all','nurse','social_worker'):abort(404)
    available=access.ready();report=None;html='';token='';filename='';error=None;status=200;pdf_url=''
    if fields.get('preview')=='1' or fields.get('format')=='pdf' or request.method=='POST':
        try:
            access.require_ready()
            report=data.inspection_report(home,start,end,profession)
            if request.method=='POST' or fields.get('format')=='pdf':
                token=fields.get('preview_token','');claim=verify_preview('rcm-care-delivery',current_user.id,report,token)
            else:
                token=preview_token('rcm-care-delivery',current_user.id,report,datetime.now(timezone.utc).isoformat())
                claim=verify_preview('rcm-care-delivery',current_user.id,report,token)
            filename='Service-Delivery-Home-'+str(home.id)+'-'+start.isoformat()+'-'+end.isoformat()+'.pdf'
            html=render_template('program_retire/care_document.html',report=report,generated=claim['generated'])
            if fields.get('format')=='pdf' or request.method=='POST':
                if request.method=='POST' and fields.get('action')!='email':abort(400)
                try:
                    pdf=html_to_pdf_bytes(render_template('program_retire/account_pdf.html',document_html=html,title=report['title']),orientation='Landscape')
                    if not pdf.startswith(b'%PDF-'):raise ValueError('Invalid PDF')
                except Exception:abort(503,description='The service delivery PDF could not be prepared. No email was attempted; preview again before retrying.')
                if request.method=='POST':
                    send_report_once(fields=fields,pdf=pdf,filename=filename,label=report['title'],reserve=lambda:reserve(home.id,claim['nonce'],report),finish=lambda outcome:finish(home.id,claim['nonce'],outcome))
                    flash('Mail transport accepted the report. Inbox delivery is not confirmed.','success')
                    return redirect(url_for('retire_bp.care_output',organisation_id=home.id,profession=profession,**{'from':start.isoformat(),'to':end.isoformat()}))
                return send_file(BytesIO(pdf),mimetype='application/pdf',as_attachment=True,download_name=filename)
            pdf_url=url_for('retire_bp.care_output',organisation_id=home.id,profession=profession,format='pdf',preview_token=token,**{'from':start.isoformat(),'to':end.isoformat()})
        except HTTPException as problem:
            error=problem.description;status=problem.code
            if fields.get('format')=='pdf':return error,status
            if problem.code in (400,403,409):report=None;html='';token=''
    return render_template('program_retire/care_output.html',workspace_title='Service Delivery Output',organisation=home,start=start,end=end,profession=profession,available=available,report=report,document_html=html,preview_token=token,filename=filename,pdf_url=pdf_url,error=error),status
