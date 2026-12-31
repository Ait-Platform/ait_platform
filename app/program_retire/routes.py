from functools import wraps

from flask import abort, flash, g, redirect, render_template, url_for, request, session
from flask_login import current_user, login_required
from flask_wtf import FlaskForm
from sqlalchemy.exc import IntegrityError, SQLAlchemyError
from wtforms import BooleanField, IntegerField, SelectField, StringField, SubmitField, TextAreaField
from wtforms.validators import DataRequired, InputRequired, Length, NumberRange, Optional

from app.extensions import db
from app.models.retire import (
    RetirementMembership, RetirementOrganisation, RetirementRole, RetirementWaitingUser, STAFF_ROLE_CODES, utcnow,
)
from . import retire_bp
from .home_access import dashboard_access,home_administrator_required

MODULES = (
    "Compliance & Registration", "Resident Management", "Accommodation",
    "Care & Wellbeing", "Meals & Kitchen", "Accounts", "Staff Management",
    "Operations", "Family / Representative Access", "Management Dashboard",
)


class OrganisationLookupForm(FlaskForm):
    organisation_id = IntegerField("Retirement organisation ID", validators=[InputRequired(), NumberRange(min=1)])
    submit = SubmitField("Find organisation")


class JoinForm(FlaskForm):
    role_id = SelectField("Requested role", coerce=int, validators=[InputRequired()])
    confirm = BooleanField("I confirm this is the organisation I want to join", validators=[DataRequired()])
    submit = SubmitField("Request membership")


class ReviewForm(FlaskForm):
    decision = SelectField("Decision", choices=[("approve", "Approve"), ("deny", "Deny")], validators=[DataRequired()])
    role_id = SelectField("Approved staff role (required for approval)", coerce=int, validators=[Optional()])
    reason = TextAreaField("Review reason", filters=[lambda value: value.strip() if value else value], validators=[DataRequired(), Length(max=2000)])
    submit = SubmitField("Save decision")


def _staff_roles():
    return RetirementRole.query.filter(RetirementRole.code.in_(STAFF_ROLE_CODES)).order_by(RetirementRole.id).all()


def _membership(organisation_id):
    return RetirementMembership.query.filter_by(organisation_id=organisation_id, user_id=current_user.id).first()


def _destination(membership):
    from .authority import is_owner, staff_eligible
    endpoint = "dashboard" if is_owner(membership) or staff_eligible(membership) else "status"
    return redirect(url_for("retire_bp." + endpoint, organisation_id=membership.organisation_id))


def active_membership_required(view):
    """Membership gate for every future operational endpoint; capabilities are separate."""
    @wraps(view)
    @login_required
    def wrapped(organisation_id, *args, **kwargs):
        membership = _membership(organisation_id)
        if membership is None:
            abort(403)
        from .authority import is_owner, staff_eligible
        if not (is_owner(membership) or staff_eligible(membership)):
            return redirect(url_for("retire_bp.status", organisation_id=organisation_id))
        g.retirement_membership = membership
        g.retirement_organisation = membership.organisation
        return view(organisation_id, *args, **kwargs)
    return wrapped


def _require_owner():
    # A role label alone never grants owner authority.
    from .authority import is_owner
    from .home_access import commercial_admin
    if getattr(g,'retirement_commercial_admin',False) and commercial_admin(g.retirement_organisation.id):return
    if g.retirement_organisation.owner_user_id != current_user.id or not is_owner(g.retirement_membership):
        abort(403)


@retire_bp.route("/")
def welcome():
    if current_user.is_authenticated:
        return redirect(url_for("retire_bp.entry"))
    return redirect(url_for("retire_bp.about"))


@retire_bp.route("/about")
def about():
    return render_template("program_retire/about.html", modules=MODULES)


@retire_bp.route("/entry")
@login_required
def entry():
    from .home_access import has_context
    if has_context(current_user.id):return redirect(url_for('retire_bp.dashboard_entry'))
    return render_template('program_retire/onboarding.html')


@retire_bp.route('/my-homes')
@login_required
def my_homes():
    from .home_access import administrator_homes
    if administrator_homes():
        return redirect(url_for('retire_bp.home_administration',view='register'))
    from .home_access import commercial_homes,member_schema_ready
    from .authority import is_owner,staff_eligible
    owned=commercial_homes(owner_id=current_user.id)
    homes={h['id']:dict(id=h['id'],name=h['name'],href=url_for('retire_bp.dashboard',organisation_id=h['id']),role='Home administrator',status='Administrator') for h in owned}
    if member_schema_ready(association_writes=False):
        for member in RetirementMembership.query.filter_by(user_id=current_user.id).all():
            approved=member.association_approved_at is not None
            operational=is_owner(member) or staff_eligible(member)
            role='Home administrator' if is_owner(member) else 'Authorised Staff' if operational else 'Home association' if approved else 'Applicant'
            if approved and not operational and member_schema_ready(True,association_writes=False):
                from app.models.retire import RetirementRelationship
                labels=dict(staff='Staff',resident='Resident',family_representative='Guardian / Family Representative')
                kinds=RetirementRelationship.query.filter_by(membership_id=member.id,withdrawn_at=None).all()
                if kinds:role=', '.join(labels[relationship.kind] for relationship in kinds)
            member_status=member.status.title() if member.status else 'Association approved' if approved else 'Awaiting approval'
            if is_owner(member) and member.organisation_id not in homes:
                from .home_setup import home_order
                if home_order(member.organisation):member_status='Setup complete — activation pending'
            homes.setdefault(member.organisation_id,dict(id=member.organisation_id,name=member.organisation.name,
                href=url_for('retire_bp.dashboard' if operational or (approved and member.status in (None,'active')) else 'retire_bp.status',organisation_id=member.organisation_id),
                role=role,status=member_status))
        from .join_requests import ready as requests_ready
        if requests_ready():
            from .payment_storage import sql
            for row in db.session.execute(sql("""SELECT DISTINCT h.id,h.name,(SELECT a.decision FROM {schema}.retirement_association_review a WHERE a.organisation_id=h.id AND a.waiting_user_id=w.id ORDER BY a.version DESC LIMIT 1) AS decision FROM {schema}.retirement_join_request r
                JOIN {schema}.retirement_waiting_user w ON w.id=r.waiting_user_id
                JOIN {schema}.retirement_organisation h ON h.id=r.organisation_id WHERE w.user_id=:uid"""),dict(uid=current_user.id)).mappings():
                homes.setdefault(row['id'],dict(id=row['id'],name=row['name'],href=url_for('retire_bp.waiting_room'),role='Applicant',status='Not approved' if row['decision']=='not_ours' else 'Pending administrator approval'))
    from .home_setup import normalise
    counts={}
    for home in homes.values():counts[normalise(home['name'])]=counts.get(normalise(home['name']),0)+1
    for home in homes.values():home['duplicate_name']=counts[normalise(home['name'])]>1
    from .home_access import administrator_homes
    return render_template('program_retire/entry.html',is_administrator=bool(administrator_homes()),homes=sorted(homes.values(),key=lambda h:(h['name'].casefold(),h['id'])))


@retire_bp.before_request
def onboarding_authentication():
    if request.method == 'GET' and request.endpoint in ('retire_bp.setter_country','retire_bp.setup_home','retire_bp.register','retire_bp.other') and not current_user.is_authenticated:
        target=url_for(request.endpoint,new=1) if request.endpoint in ('retire_bp.setter_country','retire_bp.setup_home') and request.args.get('new')=='1' else request.path
        return redirect(url_for('auth_bp.register',next=target))


def _create_home_for_founder(name, commit=True):
    """Create founder authority during explicit Setup Home; never grants Staff or tokens.
    The caller may include this in the same transaction as the saved country/order.
    """
    if not current_user.is_authenticated:abort(401)
    from .home_setup import lock_name,matching_homes
    name=' '.join(name.split())
    lock_name(name)
    if matching_homes(name):abort(409,description='This home name already exists. No duplicate home was created.')
    owner_role = RetirementRole.query.filter_by(code="organisation_owner").first()
    if owner_role is None:
        abort(503, description="Retirement roles have not been provisioned.")
    try:
        organisation = RetirementOrganisation(name=name, owner_user_id=current_user.id)
        db.session.add(organisation)
        db.session.flush()
        db.session.add(RetirementMembership(
            organisation_id=organisation.id, user_id=current_user.id, status="active",
            requested_role_id=None, approved_role_id=owner_role.id,
            reviewed_at=None, reviewed_by_user_id=None,
            association_approved_at=utcnow(), association_approved_by_user_id=current_user.id,
        ))
        if commit:db.session.commit()
    except Exception:
        # A flush is not a commit: discard all registration work on failure.
        db.session.rollback()
        raise
    return organisation


@retire_bp.route("/register", methods=["GET", "POST"])
@login_required
def register():
    # Commercial registration retrieves an existing home; identity is captured only in Setup Home.
    from .payments import ready,order_for
    if not ready():abort(503,description='RCM commercial registration is unavailable.')
    order_id=request.values.get('order_id')
    home_id=request.values.get('home_id',type=int)
    if home_id:
        home=RetirementOrganisation.query.filter_by(id=home_id,owner_user_id=current_user.id).first_or_404()
        from .home_setup import home_order
        order=home_order(home)
        if not order or order['status']=='paid':
            from .payments import start_registration,configured_quote,quoted_tokens,require_ready
            from .payment_storage import sql
            from .home_setup import home_country
            country=home_country(home)
            if not country:abort(409,description='This historical home requires country confirmation. No payment was started.')
            if request.method=='POST':
                require_ready()
                try:
                    order_id=start_registration(home.name,commit=False,home_id=home.id)
                    quote=configured_quote(country);quote['tokens']=quoted_tokens(quote)
                    db.session.execute(sql('UPDATE {schema}.retirement_registration_order SET '+','.join(k+'=:'+k for k in quote)+" WHERE id=:id AND status='draft'"),dict(quote,id=order_id))
                    db.session.commit()
                except Exception:
                    db.session.rollback();raise
                return redirect(url_for('retire_bp.payment_review',order_id=order_id))
            return render_template('program_retire/token_purchase.html',home=home,country=country)
    elif order_id:order=order_for(order_id)
    else:return redirect(url_for('retire_bp.my_homes'))
    return redirect(url_for('retire_bp.payment_review',order_id=order['id']))


@retire_bp.route("/join", methods=["GET", "POST"])
@login_required
def join():
    if request.method == 'POST':
        abort(409, description="Legacy join requests are closed. Use the RCM Waiting Room.")
    return redirect(url_for('retire_bp.other'))


@retire_bp.route("/organisations/<int:organisation_id>/join", methods=["GET", "POST"])
@login_required
def request_membership(organisation_id):
    if request.method == 'POST':
        abort(409, description="Legacy role requests are closed. Use the RCM Waiting Room.")
    existing = _membership(organisation_id)
    return _destination(existing) if existing else redirect(url_for('retire_bp.other'))


@retire_bp.route("/organisations/<int:organisation_id>/status")
@login_required
def status(organisation_id):
    from .home_access import require_member_schema
    require_member_schema(association_writes=False)
    membership = _membership(organisation_id)
    if membership is None:
        abort(404)
    from .authority import is_owner, staff_eligible
    from .home_access import can_open_dashboard
    if can_open_dashboard(organisation_id):
        return redirect(url_for('retire_bp.dashboard',organisation_id=organisation_id))
    return render_template("program_retire/status.html", membership=membership)


@retire_bp.route("/dashboard")
@login_required
def dashboard_entry():
    from .home_access import accessible_home_ids
    accessible=accessible_home_ids()
    if len(accessible)==1:
        return redirect(url_for('retire_bp.dashboard',organisation_id=next(iter(accessible))))
    return redirect(url_for('retire_bp.my_homes'))


@retire_bp.route("/organisations/<int:organisation_id>/dashboard")
@dashboard_access
def dashboard(organisation_id):
    session['rcm_selected_home']=dict(user_id=current_user.id,home_id=organisation_id)
    from .authority import is_owner, current_access
    from .home_access import member_schema_ready,accessible_home_ids
    administrator=bool(getattr(g,'retirement_commercial_admin',False)) or is_owner(g.retirement_membership)
    member=g.retirement_membership
    if member is None and member_schema_ready(association_writes=False):member=_membership(organisation_id)
    access=current_access(member)
    from .resident_access import authorised as resident_authorised
    can_manage_residents=resident_authorised(organisation_id)
    access_modules={'Staff Management':'staff','Resident Management':'resident','Family / Representative Access':'family_representative'}
    homes=RetirementOrganisation.query.filter(RetirementOrganisation.id.in_(accessible_home_ids())).order_by(RetirementOrganisation.name,RetirementOrganisation.id).all()
    return render_template('program_retire/dashboard.html',organisation=g.retirement_organisation,
        modules=MODULES,is_owner=administrator,access=access,access_modules=access_modules,can_manage_residents=can_manage_residents,homes=homes)


@retire_bp.get('/dashboard/select-home')
@login_required
def select_dashboard_home():
    from .home_access import accessible_home_ids
    home_id=request.args.get('home_id',type=int)
    if home_id not in accessible_home_ids():abort(403)
    return redirect(url_for('retire_bp.dashboard',organisation_id=home_id))


@retire_bp.route("/organisations/<int:organisation_id>/members/pending")
@active_membership_required
def pending_members(organisation_id):
    _require_owner()
    members = RetirementMembership.query.filter_by(organisation_id=organisation_id, status="pending").order_by(RetirementMembership.requested_at, RetirementMembership.id).all()
    return render_template("program_retire/pending.html", organisation=g.retirement_organisation, members=members)


@retire_bp.route("/organisations/<int:organisation_id>/members/<int:membership_id>/review", methods=["GET", "POST"])
@active_membership_required
def review_member(organisation_id, membership_id):
    _require_owner()
    membership = RetirementMembership.query.filter_by(id=membership_id, organisation_id=organisation_id).first_or_404()
    if request.method == 'POST':
        abort(409, description="Legacy role decisions are closed. Use relationship management after association approval.")
    return render_template('program_retire/legacy_review.html', organisation=g.retirement_organisation, membership=membership)



@retire_bp.route("/onboarding")
def onboarding():
    from .commercial_access import joining_available
    return redirect(url_for('retire_bp.entry')) if current_user.is_authenticated else render_template("program_retire/onboarding.html")


@retire_bp.route("/other",methods=["GET","POST"])
@login_required
def other():
    from .join_requests import select_home
    return select_home()


@retire_bp.route("/organisations/<int:organisation_id>/setup")
@active_membership_required
def owner_setup(organisation_id):
    _require_owner()
    return redirect(url_for('retire_bp.edit_home',organisation_id=organisation_id))


from . import waiting, authority, payments, home_setup, subscriptions, home_profile, home_administration, workspace, residents, resident_quick, resident_output  # noqa: E402, F401


@retire_bp.route('/pricing')
def pricing():
    from .subscriptions import PLAN
    return render_template('program_retire/pricing.html',prices=PLAN)


@retire_bp.after_request
def protect_rcm_response(response):
    if current_user.is_authenticated:
        response.headers['Cache-Control']='private, no-store'
        response.headers['X-Content-Type-Options']='nosniff'
        response.vary.add('Cookie')
    return response


# Local to RCM: keep global CSRF enforcement and all other programmes unchanged.
from flask_wtf.csrf import CSRFError


@retire_bp.errorhandler(CSRFError)
def rcm_csrf_error(error):
    from flask import current_app
    reasons={
        'The CSRF token is missing.':'missing_token',
        'The CSRF session token is missing.':'missing_session_token',
        'The CSRF token has expired.':'expired_token',
        'The CSRF token is invalid.':'invalid_token',
        'The CSRF tokens do not match.':'mismatched_token'}
    reason=reasons.get(error.description,'rejected')
    uid=current_user.id if current_user.is_authenticated else None
    # Never log the token, cookies, session contents, form values or personal details.
    current_app.logger.warning('RCM CSRF rejected user_id=%s endpoint=%s reason=%s',uid,request.endpoint,reason)
    message='Your form security check failed or expired. Reload the form and submit again. No request was saved.'
    if not current_user.is_authenticated:
        return render_template('program_retire/request_error.html',message='Your sign-in session expired. Sign in again before submitting. No request was saved.',retry_url=url_for('auth_bp.login',next=url_for('retire_bp.other'))),400
    if request.endpoint=='retire_bp.other':
        from .join_requests import select_home
        return select_home(security_error=message)
    retries={'retire_bp.waiting_room':'retire_bp.waiting_room','retire_bp.setup_home':'retire_bp.setup_home','retire_bp.setter_country':'retire_bp.setter_country'}
    return render_template('program_retire/request_error.html',message=message,retry_url=url_for(retries.get(request.endpoint,'retire_bp.entry'))),400
