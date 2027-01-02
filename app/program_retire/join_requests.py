"""Free, home-scoped relationship INTENT; approved membership/authority stays separate."""
from flask import abort,render_template,request,session,url_for,redirect,current_app,flash
from flask_login import current_user
from flask_wtf import FlaskForm
from wtforms import SelectField,SubmitField
from wtforms.validators import InputRequired,NumberRange
from app.extensions import db
from sqlalchemy.exc import OperationalError
from .payment_storage import sql
from .home_access import registered_homes as commercial_homes,member_schema_ready

from .authority import KINDS as RELATIONSHIP_KINDS
_LABELS=dict(staff='Staff',resident='Resident',family_representative='Family / Representative',prospective_resident='Prospective Resident',visitor='Visitor')
KINDS=tuple((kind,_LABELS[kind]) for kind in RELATIONSHIP_KINDS)


class SelectionForm(FlaskForm):
    home_id=SelectField('Retirement Home',coerce=int,validators=[InputRequired(message='Select a retirement home.'),NumberRange(min=1,message='Select a retirement home before continuing.')])
    relationship_kind=SelectField('Relationship',choices=[('','Select Relationship')]+list(KINDS),validators=[InputRequired(message='Select your relationship to the home.')])
    submit=SubmitField('Submit Request')


def ready():
    from .payment_storage import SCHEMA
    return bool(db.session.scalar(sql('SELECT to_regclass(:name) IS NOT NULL'),{'name':SCHEMA+'.retirement_join_request'}))


def select_home(security_error=None):
    from .joining_policy import require_joining
    require_joining()
    from .access_requests import extended_ready
    relationship_upgrade_ready=extended_ready()
    homes=commercial_homes(accepting=True)
    # A user may request another legitimate relationship at the same home.
    homes=[h for h in homes if h['owner_user_id']!=current_user.id]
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
            return render_template('program_retire/select_home.html',form=form,homes=homes,security_error=None,relationship_upgrade_ready=relationship_upgrade_ready),422
        persist_directed(form.home_id.data,form.relationship_kind.data)
        session.pop('rcm_join_intent',None)
        flash('Request saved. Pending administrator approval. Joining is free.','success')
        return redirect(url_for('retire_bp.waiting_room'))
    if request.method=='POST' and not security_error:
        reason=('home_required' if form.home_id.data in (None,0) else 'home_invalid_or_unavailable' if form.home_id.errors else 'relationship_invalid' if form.relationship_kind.errors else 'form_validation')
        current_app.logger.warning('RCM join rejected user_id=%s reason=%s fields=%s eligible_count=%s',current_user.id,reason,','.join(sorted(form.errors)),len(homes))
        status=422
    return render_template('program_retire/select_home.html',form=form,homes=homes,security_error=security_error,relationship_upgrade_ready=relationship_upgrade_ready),status


def intent():
    value=session.get('rcm_join_intent')
    if value is None:return None
    if not isinstance(value,dict) or set(value)!={'user_id','home_id','kind'} or value['user_id']!=current_user.id or type(value['home_id']) is not int or value['kind'] not in dict(KINDS):
        session.pop('rcm_join_intent',None);return None
    homes=commercial_homes(home_id=value['home_id'],accepting=True)
    if not homes:abort(409,description='The selected home is no longer available to join. Return to Select Retirement Home. No payment is required.')
    if homes[0]['owner_user_id']==current_user.id:abort(409,description='You already administer this home. Open My Retirement Homes.')
    return dict(value,home_name=homes[0]['name'],relationship=dict(KINDS)[value['kind']])


def save(waiting_id,value):
    from .joining_policy import require_joining
    require_joining()
    from .free_access import require
    require('waiting')
    # Revalidate eligibility/identity immediately before the durable request.
    checked=intent()
    if checked!=value:abort(409)
    # A repeat of the same relationship is idempotent; other kinds are independent.
    db.session.execute(sql("""INSERT INTO {schema}.retirement_join_request(waiting_user_id,organisation_id,relationship_kind)
        VALUES(:waiting,:home,:kind) ON CONFLICT(waiting_user_id,organisation_id,relationship_kind) DO NOTHING"""),
        dict(waiting=waiting_id,home=checked['home_id'],kind=checked['kind']))


def persist_directed(home_id,kind):
    """Persist on the first validated submission; authenticated identity is authoritative."""
    from .joining_policy import require_joining
    require_joining()
    from .free_access import require
    from app.models.retire import RetirementWaitingUser as Waiting,utcnow
    from sqlalchemy.dialects.postgresql import insert
    require('waiting')
    if kind not in dict(KINDS):abort(422)
    if kind in ('prospective_resident','visitor'):
        from .access_requests import extended_ready
        if not extended_ready():abort(503,description='New relationship requests await approved migration 014. General information remains freely available.')
    try:
        # Serialize eligibility changes with home administration, then recheck.
        db.session.execute(sql("SET LOCAL lock_timeout='5s'"))
        db.session.execute(sql('SELECT id FROM {schema}.retirement_organisation WHERE id=:home FOR UPDATE'),dict(home=home_id)).one()
        eligible=commercial_homes(home_id=home_id,accepting=True)
        if not eligible or eligible[0]['owner_user_id']==current_user.id:
            abort(409,description='This home is no longer available to join. No request was saved.')
        registered_name=((current_user.name or '').strip() or ('AIT User '+str(current_user.id)))[:200]
        now=utcnow()
        db.session.execute(insert(Waiting).values(user_id=current_user.id,preferred_name=registered_name,
            home_name_clue=None,discovery_consent=False,consent_updated_at=now,created_at=now,updated_at=now)
            .on_conflict_do_nothing(index_elements=['user_id']))
        person=Waiting.query.filter_by(user_id=current_user.id).with_for_update().populate_existing().one()
        # Keep any earlier discovery consent/preferences untouched. This request is
        # visible to its selected home regardless of global discovery preferences.
        db.session.execute(sql("""INSERT INTO {schema}.retirement_join_request(waiting_user_id,organisation_id,relationship_kind)
            VALUES(:waiting,:home,:kind) ON CONFLICT(waiting_user_id,organisation_id,relationship_kind) DO NOTHING"""),
            dict(waiting=person.id,home=home_id,kind=kind))
        db.session.commit()
    except OperationalError as error:
        db.session.rollback()
        if getattr(error.orig,'pgcode',None) in ('55P03','40P01','40001'):
            abort(409,description='Another request or home update is in progress. Reload and try again; repeated submissions do not duplicate requests.')
        raise
    except Exception:
        db.session.rollback()
        raise


def for_user(waiting_id):
    if not ready() or waiting_id is None:return []
    from .home_access import member_schema_ready
    authority=member_schema_ready(True,association_writes=False)
    relationship_query="EXISTS(SELECT 1 FROM {schema}.retirement_relationship rel WHERE rel.membership_id=m.id AND rel.kind=COALESCE(to_jsonb(r)->'review_history'->-1->>'approved_relationship',r.relationship_kind) AND rel.withdrawn_at IS NULL)" if authority else 'FALSE'
    staff_query="EXISTS(SELECT 1 FROM {schema}.retirement_relationship rel JOIN {schema}.retirement_staff_role_assignment a ON a.relationship_id=rel.id JOIN {schema}.retirement_role role ON role.id=a.role_id WHERE rel.membership_id=m.id AND rel.kind='staff' AND rel.withdrawn_at IS NULL AND a.withdrawn_at IS NULL AND role.code=ANY(:roles))" if authority else 'FALSE'
    from app.models.retire import STAFF_ROLE_CODES
    rows=db.session.execute(sql("""SELECT h.id AS home_id,h.name,r.relationship_kind AS requested_kind,COALESCE(to_jsonb(r)->'review_history'->-1->>'approved_relationship',r.relationship_kind) AS relationship_kind,r.requested_at,m.id AS membership_id,m.status AS membership_status,
        m.association_approved_at,"""+relationship_query+" AS relationship_approved,"+staff_query+" AS staff_authorised,"+"""
        COALESCE(to_jsonb(r)->>'decision',(SELECT a.decision FROM {schema}.retirement_association_review a WHERE a.organisation_id=h.id AND a.waiting_user_id=w.id ORDER BY a.version DESC LIMIT 1)) AS decision
        FROM {schema}.retirement_join_request r JOIN {schema}.retirement_organisation h ON h.id=r.organisation_id
        JOIN {schema}.retirement_waiting_user w ON w.id=r.waiting_user_id
        LEFT JOIN {schema}.retirement_membership m ON m.organisation_id=h.id AND m.user_id=w.user_id
        WHERE w.user_id=:uid AND w.id=:waiting ORDER BY r.requested_at,h.name,r.relationship_kind"""),
        dict(uid=current_user.id,waiting=waiting_id,roles=list(STAFF_ROLE_CODES))).mappings()
    result=[]
    for row in rows:
        item=dict(row)
        decision=row['decision']
        if decision=='decline' and not row['relationship_approved']:status='Request declined - contact the home administrator'
        elif row['membership_status'] in ('pending','denied','disabled'):
            status='Membership '+row['membership_status']+' - administrator review required'
        elif row['relationship_approved']:
            status='Relationship approved; staff permissions pending' if row['relationship_kind']=='staff' and not row['staff_authorised'] else 'Relationship approved'
        elif row['association_approved_at']:
            status='Association approved; relationship approval pending'
        elif row['decision']=='not_ours':status='Not approved - contact the home administrator'
        else:status='Pending administrator approval'
        item['approval_status']=status
        item['can_open']=bool(row['association_approved_at'] and row['membership_status'] in (None,'active') and row['relationship_approved'] and (row['relationship_kind']!='staff' or row['staff_authorised']))
        result.append(item)
    return result


def directed_elsewhere(waiting_id,home_id):
    if not ready():return False
    rows=db.session.scalars(sql('SELECT organisation_id FROM {schema}.retirement_join_request WHERE waiting_user_id=:waiting'),{'waiting':waiting_id}).all()
    return bool(rows and home_id not in rows)


def requested_relationships(home_id,waiting_id):
    if waiting_id is None or not ready():return []
    return [dict(KINDS)[kind] for kind in db.session.scalars(sql('SELECT relationship_kind FROM {schema}.retirement_join_request WHERE organisation_id=:home AND waiting_user_id=:waiting ORDER BY relationship_kind'),dict(home=home_id,waiting=waiting_id))]
