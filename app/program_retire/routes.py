from functools import wraps

from flask import abort, flash, g, redirect, render_template, url_for, request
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


class OrganisationRegistrationForm(FlaskForm):
    name = StringField("Retirement Home Name", filters=[lambda value: value.strip() if value else value],
                       validators=[DataRequired(), Length(max=200)])
    submit = SubmitField("Register Home")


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
    from .home_access import commercial_homes,member_schema_ready
    owned=commercial_homes(owner_id=current_user.id)
    memberships=[]
    if member_schema_ready(association_writes=False):
        memberships=RetirementMembership.query.filter_by(user_id=current_user.id).order_by(RetirementMembership.organisation_id).all()
    associated=[m for m in memberships if m.status=='active' or (m.status is None and m.association_approved_at is not None)]
    homes={h['id']:dict(id=h['id'],name=h['name'],href=url_for('retire_bp.dashboard',organisation_id=h['id']),detail='Commercial administrator') for h in owned}
    from .authority import is_owner,staff_eligible
    for member in associated:
        operational=is_owner(member) or staff_eligible(member)
        homes.setdefault(member.organisation_id,dict(id=member.organisation_id,name=member.organisation.name,
            href=url_for('retire_bp.dashboard' if operational else 'retire_bp.status',organisation_id=member.organisation_id),
            detail='Home association approved' if not operational else 'Authorised home access'))
    if len(homes)==1:return redirect(next(iter(homes.values()))['href'])
    if homes:return render_template('program_retire/entry.html',homes=sorted(homes.values(),key=lambda h:(h['name'].casefold(),h['id'])))
    if member_schema_ready(association_writes=False) and (any(m.status=='pending' for m in memberships) or RetirementWaitingUser.query.filter_by(user_id=current_user.id).first() is not None):
        return redirect(url_for('retire_bp.waiting_room'))
    return redirect(url_for('retire_bp.onboarding'))


@retire_bp.before_request
def onboarding_authentication():
    if request.method == 'GET' and request.endpoint in ('retire_bp.register','retire_bp.other') and not current_user.is_authenticated:
        return redirect(url_for('auth_bp.register',next=request.path))


def _create_home_for_founder(name):
    """Preserved founder-record service; no public unpaid registration entry point.
    Future commercial integration must bind a verified purchase before invoking it.
    Existing-home test fixtures exercise ownership/isolation independently of checkout.
    """
    if not current_user.is_authenticated:abort(401)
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
        db.session.commit()
    except Exception:
        # A flush is not a commit: discard all registration work on failure.
        db.session.rollback()
        raise
    return organisation


@retire_bp.route("/register", methods=["GET", "POST"])
@login_required
def register():
    from .token_pricing import BLOCKER
    from .payments import ready, start_registration, apply_selected_country, registration_summary, selected_country_quote, payment_checkout, verify_registration_confirmation
    form=OrganisationRegistrationForm()
    try:
        available=ready()
    except Exception:
        db.session.rollback();available=False
    summary=registration_summary() if available else None
    if form.validate_on_submit() and available:
        try:
            if summary:
                verify_registration_confirmation()
                selected_country_quote(summary['country_code'])
            order_id=start_registration(form.name.data)
            apply_selected_country(order_id)
        except SQLAlchemyError:
            db.session.rollback()
            flash('The home registration request could not be saved. No payment was started. Please try again or contact support.', 'danger')
            return render_template('program_retire/register.html',form=form,commercial_blocker=BLOCKER),503
        if summary:return payment_checkout(order_id)
        return redirect(url_for('retire_bp.payment_review',order_id=order_id))
    status=503 if form.validate_on_submit() else 200
    return render_template('program_retire/register.html',form=form,
        commercial_blocker=None if available else BLOCKER,payment_summary=summary),status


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
    if is_owner(membership) or staff_eligible(membership):
        return _destination(membership)
    return render_template("program_retire/status.html", membership=membership)


@retire_bp.route("/dashboard")
@login_required
def dashboard_entry():
    return redirect(url_for("retire_bp.entry"))


@retire_bp.route("/organisations/<int:organisation_id>/dashboard")
@dashboard_access
def dashboard(organisation_id):
    from .authority import staff_eligible, is_owner
    from .home_access import commercial_admin,member_schema_ready
    commercial=commercial_admin(organisation_id)
    return render_template("program_retire/dashboard.html", organisation=g.retirement_organisation,
                           modules=MODULES, is_owner=bool(commercial) or is_owner(g.retirement_membership),
                           commercial_account=commercial,association_ready=member_schema_ready(),authority_ready=member_schema_ready(True,association_writes=False),
                           has_staff_authority=staff_eligible(g.retirement_membership))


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
    return render_template("program_retire/onboarding.html", joining_available=joining_available())


@retire_bp.route("/other",methods=["GET","POST"])
@login_required
def other():
    from .join_requests import select_home
    return select_home()


@retire_bp.route("/organisations/<int:organisation_id>/setup")
@active_membership_required
def owner_setup(organisation_id):
    _require_owner()
    return render_template("program_retire/setup.html", organisation=g.retirement_organisation)


from . import waiting, authority, payments  # noqa: E402, F401


@retire_bp.route('/pricing')
def pricing():
    from decimal import Decimal
    from .token_pricing import load_policy
    try:policy=load_policy()
    except Exception:
        db.session.rollback()
        abort(503,description='RCM pricing configuration is unavailable. No payment or registration was created.')
    from .token_pricing import active_values
    return render_template('program_retire/pricing.html',policy=policy,prices=active_values(policy))


@retire_bp.after_request
def protect_rcm_response(response):
    if current_user.is_authenticated:
        response.headers['Cache-Control']='private, no-store'
        response.headers['X-Content-Type-Options']='nosniff'
        response.vary.add('Cookie')
    return response
