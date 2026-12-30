"""Free, home-scoped relationship INTENT; approved membership/authority stays separate."""
from flask import abort,render_template,request,session,url_for,redirect,current_app
from flask_login import current_user
from flask_wtf import FlaskForm
from wtforms import SelectField,SubmitField
from wtforms.validators import InputRequired,NumberRange
from app.extensions import db
from .payment_storage import sql
from .home_access import registered_homes as commercial_homes,member_schema_ready

from .authority import KINDS as RELATIONSHIP_KINDS
_LABELS=dict(staff='Staff',resident='Resident',family_representative='Guardian / Family Representative')
KINDS=tuple((kind,_LABELS[kind]) for kind in RELATIONSHIP_KINDS)


class SelectionForm(FlaskForm):
    home_id=SelectField('Retirement Home',coerce=int,validators=[InputRequired(message='Select a retirement home.'),NumberRange(min=1,message='Select a retirement home before continuing.')])
    relationship_kind=SelectField('Relationship',choices=[('','Select Relationship')]+list(KINDS),validators=[InputRequired(message='Select your relationship to the home.')])
    submit=SubmitField('Continue to Waiting Room')


def ready():
    from .payment_storage import SCHEMA
    return bool(db.session.scalar(sql('SELECT to_regclass(:name) IS NOT NULL'),{'name':SCHEMA+'.retirement_join_request'}))


def select_home(security_error=None):
    homes=commercial_homes(accepting=True)
    # A record appears once, and current owners/approved members do not reapply.
    approved=set()
    if member_schema_ready(association_writes=False):
        approved=set(db.session.scalars(sql("SELECT organisation_id FROM {schema}.retirement_membership WHERE user_id=:uid AND (status='active' OR association_approved_at IS NOT NULL)"),dict(uid=current_user.id)))
    homes=[h for h in homes if h['owner_user_id']!=current_user.id and h['id'] not in approved]
    from .home_setup import normalise
    counts={}
    for home in homes:counts[normalise(home['name'])]=counts.get(normalise(home['name']),0)+1
    form=SelectionForm();form.home_id.choices=[(0,'Select Retirement Home')]+[(h['id'],h['name']+(f" (Home ID {h['id']})" if counts[normalise(h['name'])]>1 else '')) for h in homes]
    status=400 if security_error else 200
    if security_error:
        # The rejected request is never processed or replayed. Only render a fresh form.
        if hasattr(form,'csrf_token'):form.csrf_token.data=None
    if not security_error and form.validate_on_submit():
        if not any(h['id']==form.home_id.data for h in homes):
            form.home_id.errors.append('This home is no longer eligible. Select an available home.')
            current_app.logger.warning('RCM join rejected user_id=%s reason=home_not_eligible eligible_count=%s',current_user.id,len(homes))
            return render_template('program_retire/select_home.html',form=form,homes=homes,security_error=None),422
        # Public intent only, scoped to this authenticated identity; no grant/payment.
        session['rcm_join_intent']=dict(user_id=current_user.id,home_id=form.home_id.data,kind=form.relationship_kind.data)
        return redirect(url_for('retire_bp.waiting_room'))
    if request.method=='POST' and not security_error:
        reason=('home_required' if form.home_id.data in (None,0) else 'home_invalid_or_unavailable' if form.home_id.errors else 'relationship_invalid' if form.relationship_kind.errors else 'form_validation')
        current_app.logger.warning('RCM join rejected user_id=%s reason=%s fields=%s eligible_count=%s',current_user.id,reason,','.join(sorted(form.errors)),len(homes))
        status=422
    return render_template('program_retire/select_home.html',form=form,homes=homes,security_error=security_error),status


def intent():
    value=session.get('rcm_join_intent')
    if value is None:return None
    if not isinstance(value,dict) or set(value)!={'user_id','home_id','kind'} or value['user_id']!=current_user.id or type(value['home_id']) is not int or value['kind'] not in dict(KINDS):
        session.pop('rcm_join_intent',None);return None
    homes=commercial_homes(home_id=value['home_id'],accepting=True)
    if not homes:abort(409,description='The selected home is no longer available to join. Return to Select Retirement Home. No payment is required.')
    if homes[0]['owner_user_id']==current_user.id:abort(409,description='You already administer this home. Open My Retirement Homes.')
    if member_schema_ready(association_writes=False) and db.session.scalar(sql("SELECT EXISTS(SELECT 1 FROM {schema}.retirement_membership WHERE organisation_id=:home AND user_id=:uid AND (status='active' OR association_approved_at IS NOT NULL))"),dict(home=value['home_id'],uid=current_user.id)):
        abort(409,description='This home association already exists. Open My Retirement Homes.')
    return dict(value,home_name=homes[0]['name'],relationship=dict(KINDS)[value['kind']])


def save(waiting_id,value):
    from .free_access import require
    require('waiting')
    # Revalidate eligibility/identity immediately before the durable request.
    checked=intent()
    if checked!=value:abort(409)
    # Waiting Room holds the user's row lock: serialize all requests for this home.
    if db.session.scalar(sql('SELECT EXISTS(SELECT 1 FROM {schema}.retirement_join_request WHERE waiting_user_id=:waiting AND organisation_id=:home)'),dict(waiting=waiting_id,home=checked['home_id'])):return
    db.session.execute(sql("""INSERT INTO {schema}.retirement_join_request(waiting_user_id,organisation_id,relationship_kind)
        VALUES(:waiting,:home,:kind) ON CONFLICT(waiting_user_id,organisation_id,relationship_kind) DO NOTHING"""),
        dict(waiting=waiting_id,home=checked['home_id'],kind=checked['kind']))


def for_user(waiting_id):
    if not ready() or waiting_id is None:return []
    return [dict(r) for r in db.session.execute(sql("""SELECT h.name,r.relationship_kind,r.requested_at
        FROM {schema}.retirement_join_request r JOIN {schema}.retirement_organisation h ON h.id=r.organisation_id
        JOIN {schema}.retirement_waiting_user w ON w.id=r.waiting_user_id
        WHERE w.user_id=:uid AND w.id=:waiting ORDER BY r.requested_at,h.name"""),dict(uid=current_user.id,waiting=waiting_id)).mappings()]


def directed_elsewhere(waiting_id,home_id):
    if not ready():return False
    rows=db.session.scalars(sql('SELECT organisation_id FROM {schema}.retirement_join_request WHERE waiting_user_id=:waiting'),{'waiting':waiting_id}).all()
    return bool(rows and home_id not in rows)


def requested_relationships(home_id,waiting_id):
    if waiting_id is None or not ready():return []
    return [dict(KINDS)[kind] for kind in db.session.scalars(sql('SELECT relationship_kind FROM {schema}.retirement_join_request WHERE organisation_id=:home AND waiting_user_id=:waiting ORDER BY relationship_kind'),dict(home=home_id,waiting=waiting_id))]
