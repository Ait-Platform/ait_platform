"""Existing Admin authentication, one global country-price review interface."""
import json
import click
from sqlalchemy import text
from sqlalchemy.exc import SQLAlchemyError
from flask import abort, flash, redirect, render_template, request, session, url_for
from flask_login import current_user, login_required
from flask_wtf.csrf import validate_csrf
from app.extensions import db
from . import payment_bp
from .country_prices import PricingError
from .quarterly_prices import calculate, current_rows, create_due_review, publish_review

def require_schema():
    if not all(db.session.scalar(text('SELECT to_regclass(:name) IS NOT NULL'),{'name':name})
               for name in ('global_pricing_policy','global_pricing_review')):
        abort(503,description='Global pricing review schema requires separately approved migration.')

@payment_bp.route('/pricing/review',methods=['GET','POST'])
@login_required
def pricing_review():
    from app.admin.user_activity_notifications import is_authorised_platform_admin
    if not is_authorised_platform_admin():
        abort(403)
    require_schema()
    if request.method=='POST':
        validate_csrf(request.form.get('csrf_token'))
        try:
            action=request.form.get('action')
            if action=='policy':
                policy=json.loads(request.form.get('policy',''))
                calculate(policy,current_rows(db.session))
                db.session.execute(text("SELECT pg_advisory_xact_lock(hashtextextended('ait-quarterly-pricing',0))"))
                version=db.session.scalar(text('SELECT COALESCE(max(version),0)+1 FROM global_pricing_policy'))
                db.session.execute(text('INSERT INTO global_pricing_policy(version,policy,approved_by) VALUES (:v,CAST(:p AS json),:uid)'),{'v':version,'p':json.dumps(policy),'uid':current_user.id})
            elif action=='draft':
                create_due_review(db.session)
            elif action=='publish' and request.form.get('confirmation')=='PUBLISH':
                publish_review(db.session,request.form.get('id'),current_user.id)
            else:
                raise PricingError('Choose an action and explicitly confirm publication.')
            db.session.commit();flash('Pricing review action completed.','success')
        except (PricingError,ValueError,SQLAlchemyError):
            db.session.rollback();flash('Pricing review could not complete. Check policy, schema and current-price changes. No changes were saved.','error')
        return redirect(url_for('payment_bp.pricing_review'))
    policies=db.session.execute(text('SELECT * FROM global_pricing_policy ORDER BY version DESC')).mappings().all()
    reviews=db.session.execute(text('SELECT * FROM global_pricing_review ORDER BY created_at DESC')).mappings().all()
    return render_template('payments/pricing_review.html',policies=policies,reviews=reviews)

@payment_bp.cli.command('quarterly-drafts')
def quarterly_drafts():
    """Scheduled draft-only recalculation. NEVER publishes country prices."""
    require_schema()
    try:
        identity=create_due_review(db.session)
        db.session.commit()
        click.echo('Quarterly pricing draft: '+identity+'; Admin approval required.')
    except Exception:
        db.session.rollback()
        raise click.ClickException('Draft generation failed. No country prices were changed.')
