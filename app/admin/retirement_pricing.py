"""Admin Hub configuration for RCM token quantities; no wallet/payment actions."""
from flask import abort,render_template,request
from flask_login import current_user,login_required
from sqlalchemy import text
from app.admin import admin_bp
from app.extensions import db
from app.utils.roles import is_admin
from app.program_retire.token_pricing import KEY,load_policy


@admin_bp.route('/retire/pricing',methods=['GET','POST'])
@login_required
def rcm_token_pricing():
    if not is_admin(current_user):abort(403)
    from app.program_retire.subscriptions import PLAN
    if request.method=='POST':abort(409,description='The approved RCM plan is fixed at 50 complimentary tokens, one free month and 50 tokens monthly. Historical pricing cannot replace it.')
    policy=None;error=None
    try:
        if db.session.scalar(text('SELECT value FROM system_settings WHERE key=:key'),dict(key=KEY)) is not None:
            policy=load_policy()
    except Exception:
        db.session.rollback();error='Historical pricing is unavailable. The approved 50-token plan is unchanged.'
    return render_template('admin/rcm_token_pricing.html',plan=PLAN,policy=policy,error=error)
