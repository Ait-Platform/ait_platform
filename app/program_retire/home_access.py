"""RCM commercial administrator navigation; never grants Staff/resident authority."""
from functools import wraps
from types import SimpleNamespace
from flask import abort,g,render_template,redirect,url_for
from flask_login import current_user,login_required
from app.extensions import db
from .payment_storage import sql,ready

PROOF=""" FROM {schema}.retirement_organisation h
 JOIN {schema}.retirement_home_wallet w ON w.organisation_id=h.id
 JOIN {schema}.retirement_registration_order o ON o.reference=w.activation_reference AND o.organisation_id=h.id
 JOIN {schema}.retirement_home_credit c ON c.reference=o.reference AND c.organisation_id=h.id
 WHERE o.status='paid' AND o.paid_at IS NOT NULL AND o.owner_user_id=h.owner_user_id
 AND c.tokens=o.tokens AND c.amount_cents=o.amount_cents AND c.currency=o.settlement_currency"""


def commercial_homes(owner_id=None,home_id=None,accepting=False,lock=False):
    if not ready():return []
    statement='SELECT h.id,h.name,h.owner_user_id,w.balance,w.accepts_members,o.reference'+PROOF
    params={}
    if owner_id is not None:statement+=' AND h.owner_user_id=:owner';params['owner']=owner_id
    if home_id is not None:statement+=' AND h.id=:home';params['home']=home_id
    if accepting:statement+=' AND w.accepts_members'
    statement+=' ORDER BY h.name,h.id'
    if lock:statement+=' FOR UPDATE OF h'
    return list({r['id']:dict(r) for r in db.session.execute(sql(statement),params).mappings()}.values())


def registered_homes(home_id=None,accepting=False,**unused):
    """Registered home eligibility is independent of purchasing tokens."""
    homes={home['id']:home for home in commercial_homes(home_id=home_id,accepting=accepting)}
    if not member_schema_ready(association_writes=False):return list(homes.values())
    statement="""SELECT h.id,h.name,h.owner_user_id,w.balance,w.accepts_members
        FROM {schema}.retirement_organisation h
        JOIN {schema}.retirement_membership m ON m.organisation_id=h.id AND m.user_id=h.owner_user_id
        JOIN {schema}.retirement_role r ON r.id=m.approved_role_id AND r.code='organisation_owner'
        JOIN {schema}.retirement_home_wallet w ON w.organisation_id=h.id
        WHERE m.status='active' AND m.association_approved_at IS NOT NULL"""
    params={}
    if home_id is not None:statement+=' AND h.id=:home';params['home']=home_id
    if accepting:statement+=' AND w.accepts_members'
    for row in db.session.execute(sql(statement),params).mappings():homes.setdefault(row['id'],dict(row))
    return sorted(homes.values(),key=lambda home:(home['name'].casefold(),home['id']))


def commercial_admin(home_id,lock=False):
    rows=commercial_homes(owner_id=current_user.id,home_id=home_id,lock=lock)
    if not rows:return None
    from .payment_storage import SCHEMA
    if db.session.scalar(sql('SELECT to_regclass(:name) IS NOT NULL'),{'name':SCHEMA+'.retirement_membership'}):
        statuses=db.session.scalars(sql("SELECT to_jsonb(m)->>'status' FROM {schema}.retirement_membership m WHERE to_jsonb(m)->>'organisation_id'=:home AND to_jsonb(m)->>'user_id'=:uid"+(' FOR UPDATE OF m' if lock else '')),dict(home=str(home_id),uid=str(current_user.id))).all()
        if len(statuses)>1 or any(s in ('pending','denied','disabled') for s in statuses):return None
    return rows[0]


def member_schema_ready(authority=False,association_writes=True):
    from .payment_storage import SCHEMA
    schema=db.session.scalar(sql('SELECT current_schema()')) if SCHEMA=='pg_temp' else SCHEMA
    required={
      'retirement_role':{'id','code','name'},
      'retirement_membership':{'id','organisation_id','user_id','status','requested_role_id','approved_role_id','requested_at','reviewed_at','reviewed_by_user_id','review_reason','association_approved_at','association_approved_by_user_id'},
      'retirement_waiting_user':{'id','user_id','preferred_name','home_name_clue','discovery_consent','consent_updated_at','created_at','updated_at'},
      'retirement_association_review':{'id','organisation_id','waiting_user_id','decision','reviewed_by_user_id','reviewed_at','version'}}
    if authority:required.update({
      'retirement_relationship':{'id','membership_id','kind','withdrawn_at','granted_at','granted_by_user_id','recorded_at','origin','legacy_source_membership_id','withdrawn_by_user_id','withdrawal_reason'},
      'retirement_staff_role_assignment':{'id','relationship_id','role_id','withdrawn_at','granted_at','granted_by_user_id','recorded_at','origin','legacy_source_membership_id','withdrawn_by_user_id','withdrawal_reason'},
      'retirement_authority_event':{'id','membership_id','relationship_id','assignment_id','action','actor_user_id','recorded_at','version','reason'}})
    found={name:set() for name in required}
    nullable_status=False
    for table,column,nullable in db.session.execute(sql('SELECT table_name,column_name,is_nullable FROM information_schema.columns WHERE table_schema=:schema AND table_name=ANY(:names)'),dict(schema=schema,names=list(required))):
        found[table].add(column)
        if table=='retirement_membership' and column=='status':nullable_status=nullable=='YES'
    return (nullable_status or not association_writes) and all(columns<=found[name] for name,columns in required.items())


def require_member_schema(authority=False,association_writes=True):
    if not member_schema_ready(authority,association_writes):
        abort(503,description='RCM association/relationship setup requires an approved schema update. No payment is required to join. Commercial accounts and wallets are unaffected.')


def home_administrator_required(view):
    @wraps(view)
    @login_required
    def wrapped(organisation_id,*args,**kwargs):
        home=commercial_admin(organisation_id)
        if home:
            g.retirement_commercial_admin=True
            g.retirement_organisation=SimpleNamespace(**home)
            g.retirement_membership=None
        else:
            require_member_schema(association_writes=False)
            from .routes import _membership
            from .authority import is_owner
            member=_membership(organisation_id)
            if not is_owner(member):
                from .authority import staff_eligible
                if member is not None and not staff_eligible(member):return redirect(url_for('retire_bp.status',organisation_id=organisation_id))
                abort(403)
            g.retirement_commercial_admin=False
            g.retirement_organisation=member.organisation
            g.retirement_membership=member
        return view(organisation_id,*args,**kwargs)
    return wrapped


def dashboard_access(view):
    @wraps(view)
    @login_required
    def wrapped(organisation_id,*args,**kwargs):
        if commercial_admin(organisation_id):return home_administrator_required(view)(organisation_id,*args,**kwargs)
        from .routes import active_membership_required
        require_member_schema(association_writes=False)
        from .routes import _membership
        member=_membership(organisation_id)
        # Approved associations may view the home dashboard shell only. Every
        # administrative/operational endpoint retains its separate authority gate.
        if member and member.association_approved_at is not None and member.status in (None,'active'):
            g.retirement_commercial_admin=False
            g.retirement_organisation=member.organisation
            g.retirement_membership=member
            return view(organisation_id,*args,**kwargs)
        return active_membership_required(view)(organisation_id,*args,**kwargs)
    return wrapped


def can_open_dashboard(home_id):
    """Revalidate a Bridge selection using exactly the current home authority."""
    if commercial_admin(home_id):return True
    if not member_schema_ready(association_writes=False):return False
    from .routes import _membership
    from .authority import is_owner,staff_eligible
    member=_membership(home_id)
    return bool(member and (is_owner(member) or staff_eligible(member) or
        (member.association_approved_at is not None and member.status in (None,'active'))))


def has_context(user_id):
    if commercial_homes(owner_id=user_id):return True
    if not member_schema_ready(association_writes=False):return False
    return bool(db.session.scalar(sql('SELECT EXISTS(SELECT 1 FROM {schema}.retirement_membership WHERE user_id=:uid) OR EXISTS(SELECT 1 FROM {schema}.retirement_waiting_user WHERE user_id=:uid)'),{'uid':user_id}))



def administrator_homes():
    """Return only currently authorised administrator homes for this AIT user."""
    from app.models.retire import RetirementMembership
    from .authority import is_owner
    homes={home['id']:home for home in commercial_homes(owner_id=current_user.id) if commercial_admin(home['id'])}
    if member_schema_ready(association_writes=False):
        for member in RetirementMembership.query.filter_by(user_id=current_user.id).all():
            if is_owner(member):homes.setdefault(member.organisation_id,dict(id=member.organisation_id,name=member.organisation.name,owner_user_id=current_user.id))
    return sorted(homes.values(),key=lambda home:(home['name'].casefold(),home['id']))


def accessible_home_ids():
    """Saved relationships are revalidated; session selection is never authority."""
    ids={home['id'] for home in administrator_homes()}
    if member_schema_ready(association_writes=False):
        from app.models.retire import RetirementMembership
        for member in RetirementMembership.query.filter_by(user_id=current_user.id).all():
            if can_open_dashboard(member.organisation_id):ids.add(member.organisation_id)
    return ids
