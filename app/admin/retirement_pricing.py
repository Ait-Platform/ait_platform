"""Admin Hub configuration for RCM token quantities; no wallet/payment actions."""
import json
from datetime import datetime,timezone
from flask import abort,current_app,flash,redirect,render_template,request,url_for
from flask_login import current_user,login_required
from sqlalchemy import text
from sqlalchemy.exc import SQLAlchemyError
from app.admin import admin_bp
from app.extensions import db
from app.utils.roles import is_admin
from app.program_retire.token_pricing import KEY,LABELS,load_policy,validate_active,active_values


@admin_bp.route('/retire/pricing',methods=['GET','POST'])
@login_required
def rcm_token_pricing():
    if not is_admin(current_user):abort(403)
    error=None;status=200
    try:
        if request.method=='POST':
            db.session.execute(text("SET LOCAL lock_timeout='5s'"))
            db.session.execute(text('SELECT pg_advisory_xact_lock(hashtextextended(:key,0))'),{'key':KEY})
        policy=load_policy()
        if request.method=='POST':
            if request.form.get('version')!=str(policy['version']):abort(409,description='RCM pricing changed. Reload before saving.')
            try:
                values=validate_active({key:request.form.get(key,'') for key in LABELS})
                reason=request.form.get('reason','').strip()
                if not 4<=len(reason)<=400:raise ValueError('Enter a pricing approval reason (4-400 characters).')
                if values==policy['values']:raise ValueError('No pricing parameters changed.')
            except ValueError as exc:
                db.session.rollback();error=str(exc);status=400
            else:
                history=list(policy.get('history',[]))+[{key:value for key,value in policy.items() if key!='history'}]
                value=dict(version=policy['version']+1,values=values,history=history,actor=current_user.id,reason=reason,at=datetime.now(timezone.utc).isoformat())
                db.session.execute(text('INSERT INTO system_settings (key,value) VALUES (:key,:value) ON CONFLICT(key) DO UPDATE SET value=excluded.value'),{'key':KEY,'value':json.dumps(value)})
                db.session.commit();flash('RCM token parameters saved. Historical calculations remain unchanged. Monetary purchase prices are managed by Global Pricing; saving does not initiate payments or deductions.','success')
                return redirect(url_for('admin_bp.rcm_token_pricing'))
    except (KeyError,TypeError,ValueError,SQLAlchemyError) as exc:
        db.session.rollback()
        original=getattr(exc,'orig',None)
        code=getattr(original,'sqlstate',None) or getattr(original,'pgcode',None)
        # Never log SQL parameters, policy contents, connection URLs or credentials.
        current_app.logger.error('RCM pricing save/load failed: class=%s sqlstate=%s',type(exc).__name__,code or 'none')
        if code=='22001':
            abort(503,description='RCM pricing storage cannot retain the complete version history. An approved database storage migration is required. No changes were saved.')
        abort(503,description='The RCM token configuration needs Admin review. No changes were confirmed.')
    return render_template('admin/rcm_token_pricing.html',policy=policy,consumption=active_values(policy),labels=LABELS,error=error),status
