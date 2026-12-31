"""Resident adapter for shared AIT Output, PDF renderer and duplicate-safe email."""
from datetime import datetime,timezone
from io import BytesIO
from flask import abort,flash,g,redirect,render_template,request,send_file,url_for
from flask_login import current_user
from sqlalchemy.exc import IntegrityError,SQLAlchemyError
from werkzeug.exceptions import HTTPException
from app.extensions import db
from app.models.retire import utcnow
from app.models.retire_resident import RetirementResidentOutputEmail as Receipt
from app.utils.report_output import digest,preview_token,verify_preview,send_report_once
from app.utils.pdf_render import html_to_pdf_bytes
from . import retire_bp
from .resident_access import resident_access,authorised
from .residents import require_schema,register_data


def reserve_email(home_id,nonce,report):
    try:
        if not authorised(home_id,lock=True):abort(403)
        if Receipt.query.filter_by(request_key=nonce).first():abort(409,description='This preview was already submitted for email. Check its previous outcome before creating another preview.')
        db.session.add(Receipt(request_key=nonce,organisation_id=home_id,user_id=current_user.id,report_digest=digest(report),status='attempted',created_at=utcnow()))
        db.session.commit()
    except IntegrityError:
        db.session.rollback();abort(409,description='This preview is already reserved for email. Do not submit it again.')
    except SQLAlchemyError:
        db.session.rollback();abort(503,description='The email reservation could not be saved. No email was attempted.')


def finish_email(home_id,nonce,status):
    try:
        receipt=Receipt.query.filter_by(request_key=nonce,organisation_id=home_id,user_id=current_user.id).with_for_update().one()
        receipt.status=status;receipt.finished_at=utcnow();db.session.commit()
    except Exception:
        db.session.rollback();abort(503,description='The email outcome could not be recorded. Retry is blocked; check delivery before creating another preview.')


@retire_bp.route('/organisations/<int:organisation_id>/residents/output',methods=['GET','POST'])
@resident_access
def resident_output(organisation_id):
    require_schema();home=g.retirement_organisation
    args=request.form if request.method=='POST' else request.args
    if args.get('entity',str(home.id))!=str(home.id) or args.get('category','residents')!='residents' or args.get('selection','resident_register')!='resident_register':abort(404)
    if any(args.get(key) for key in ('by_month','date_from','date_to')):abort(400,description='This register lists all saved residents; date filters do not apply.')
    report=None;html='';token='';filename='';error=None;status=200
    if args.get('preview')=='1' or args.get('format')=='pdf' or request.method=='POST':
        try:
            report=register_data(home)
            if any(row['contribution'] is not None and not row['currency'] for row in report['rows']):abort(409,description='A supplied contribution has no saved currency. Review that resident; no currency or amount is assumed.')
            if request.method=='POST' or args.get('format')=='pdf':
                token=args.get('preview_token','');claim=verify_preview('rcm-residents',current_user.id,report,token)
            else:
                generated=datetime.now(timezone.utc).isoformat()
                token=preview_token('rcm-residents',current_user.id,report,generated)
                claim=verify_preview('rcm-residents',current_user.id,report,token)
            filename='Resident-Register-Home-'+str(home.id)+'-'+claim['generated'][:10]+'.pdf'
            html=render_template('program_retire/resident_document.html',report=report,generated=claim['generated'])
            if request.method=='POST' or args.get('format')=='pdf':
                if request.method=='POST' and args.get('action')!='email':abort(400,description='Use Send Email to submit the displayed report.')
                try:
                    pdf=html_to_pdf_bytes(render_template('program_retire/resident_pdf.html',document_html=html),orientation='Landscape')
                    if not pdf.startswith(b'%PDF-'):raise ValueError('PDF unavailable')
                except Exception:abort(503,description='The Resident Register PDF could not be prepared. No email was attempted. Preview again or contact AIT Admin.')
                if request.method=='POST':
                    send_report_once(fields=args,pdf=pdf,filename=filename,label='Resident Register',
                        reserve=lambda:reserve_email(home.id,claim['nonce'],report),finish=lambda outcome:finish_email(home.id,claim['nonce'],outcome))
                    flash('Mail transport accepted the Resident Register. Inbox delivery is not confirmed.','success')
                    return redirect(url_for('retire_bp.resident_output',organisation_id=home.id))
                return send_file(BytesIO(pdf),mimetype='application/pdf',as_attachment=True,download_name=filename)
        except HTTPException as problem:
            error=problem.description;status=problem.code
            if args.get('format')=='pdf':return error,status
            if problem.code in (400,403,409):report=None;html='';token=''
    return render_template('program_retire/resident_output.html',organisation=home,report=report,document_html=html,preview_token=token,
        filename=filename,error=error,pdf_url=url_for('retire_bp.resident_output',organisation_id=home.id,format='pdf',preview_token=token) if report else ''),status
