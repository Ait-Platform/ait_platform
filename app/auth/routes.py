# app/auth/routes.py
from datetime import datetime, timezone
import datetime as dt
import email
from flask import g, session as flask_session
import re
import json
import uuid
from flask import (
    Blueprint, current_app, make_response, render_template,
    redirect, url_for, request, flash,
    session, jsonify, abort
    )
import stripe
from app.extensions import db, csrf
from werkzeug.security import check_password_hash
from flask_login import login_user, logout_user, login_required, current_user
from app.models import subject
from app.payments.pricing import price_cents_for, price_for_country, subject_id_for
from app.services import enrollment
from app.services.enrollment import _ensure_enrollment_row
from app.utils.country_list import COUNTRIES, resolve_country, search_countries  # adjust path if needed
from app.utils.mailer import send_email
from app.utils.nav import resolve_next
from app.utils.queries import BRIDGE_QUERY
from app.utils.role_utils import get_dashboard_route
from sqlalchemy import text as sa_text, bindparam
from app.auth.forms import LoginForm, RegisterForm
from sqlalchemy.exc import IntegrityError
from urllib.parse import urlparse, urljoin
from app.models.auth import ApprovedAdmin, AuthSubject, User, UserEnrollment  # <-- make sure you added this model
from sqlalchemy import text, inspect, update
from sqlalchemy.exc import OperationalError, ProgrammingError
from .session_utils import clear_auth_session_privileges, set_identity
from flask_wtf.csrf import generate_csrf
from app.auth.helpers import (
    _ensure_enrollment_status,
    _get_or_create_user_by_email,
    _insert_payment_log,
    _subject_id_from_slug_or_name,
    require_subject_and_enrollment_context,
    subject_id_from_slug,
)
from app.utils.enrollment import ensure_pending_enrollment
from sqlalchemy import func
from app.utils.pricing import get_subject_price, get_subject_plan, format_currency
from app.utils.enrollment import is_enrolled
from werkzeug.routing import BuildError
from app.utils.password_reset import make_reset_token, load_reset_token
from flask_wtf.csrf import generate_csrf
from email import message
from sqlalchemy import func as SA_FUNC, text as SA_TEXT
from sqlalchemy.exc import IntegrityError
from flask import render_template, render_template_string
from jinja2 import TemplateNotFound
from sqlalchemy.exc import IntegrityError
from sqlalchemy import select, func, update as sa_update
from app.services.users import _ensure_or_create_user_from_session
from sqlalchemy.exc import IntegrityError
from werkzeug.security import generate_password_hash
import os
from app.auth.pricing_helpers import (
    activate_pm_enrollment,
    activate_pt_enrollment,
    mark_loss_enrollment_free,
    get_sms_base_price_cents,
)


auth_bp = Blueprint('auth_bp', __name__, url_prefix='/', template_folder='templates')

def get_all_subjects():
    # Return all active subjects
    return AuthSubject.query.filter_by(is_active=1).all()

def check_admin(email):
    # Return True strictly if email is an active entry in auth_approved_admin
    norm = (email or "").strip().lower()
    if not norm:
        return False
    return (
        db.session.execute(
            text(
                "SELECT 1 FROM auth_approved_admin "
                "WHERE lower(trim(email)) = lower(trim(:e)) "
                "  AND lower(cast(active as text)) IN ('1', 'true', 't') "
                "LIMIT 1"
            ),
            {"e": norm},
        ).fetchone()
        is not None
    )

@auth_bp.app_context_processor
def inject_has_endpoint():
    from flask import current_app
    def has_endpoint(ep: str) -> bool:
        return ep in current_app.view_functions
    return {"has_endpoint": has_endpoint}



@auth_bp.get("/start_registration")
def start_registration():
    """
    Entry point from pricing/enrol button.

    Example:
      /start_registration?role=user&subject=loss&next=/payments/checkout/review?subject%3Dloss

    This must land on the registration form – not 400 – for normal flows.
    """

    # 1) Get subject slug from query (?subject=loss) or reg_ctx, fallback 'loss'
    reg_ctx = session.get("reg_ctx") or {}
    subject_slug = (
        (request.args.get("subject") or "").strip().lower()
        or (reg_ctx.get("subject") or "").strip().lower()
        or "loss"
    )

    # 2) Look up subject row in auth_subject
    subject = AuthSubject.query.filter_by(slug=subject_slug).first()
    if not subject:
        flash("Enrollment for this course is not available right now.", "warning")
        return redirect(url_for("public_bp.welcome"))

    subject_id = subject.id
    if subject_slug=='retire':
        from app.auth.rcm_context import rcm_auth_destination
        target=rcm_auth_destination(request.args.get('next')) or url_for('retire_bp.other')
        if current_user.is_authenticated:return redirect(target)
        return redirect(url_for('auth_bp.register',subject='retire',role='user',next=target))

    # 3) Store subject info in reg_ctx
    ctx = session.setdefault("reg_ctx", {})
    ctx["subject"] = subject_slug
    ctx["subject_id"] = subject_id
    session.modified = True

    # 4) Work out the 'next' URL, but keep it internal-only
    raw_next = request.args.get("next") or ""
    next_url = ""
    if raw_next:
        p = urlparse(raw_next)
        if not p.scheme and not p.netloc:  # only internal
            next_url = p.path
            if p.query:
                next_url = f"{next_url}?{p.query}"

    if not next_url:
        next_url = url_for("auth_bp.register_decision",
                           subject=subject_slug)

    # 5) Role (default "user")
    role = (request.args.get("role") or "user").strip().lower()

    # 6) Redirect to the real registration form or decision if already logged in
    if getattr(current_user, "is_authenticated", False):
        return redirect(url_for("auth_bp.dashboard_info", subject=subject_slug))
        
    country_code = (
        request.args.get("country_code")
        or request.args.get("country")
        or ""
    ).strip().upper() or None
    if country_code:
        ctx["country_code"] = country_code
        session["country_code"] = country_code
        session.modified = True

    reg_params = {
        "role": role,
        "subject": subject_slug,
        "next": next_url,
    }
    if country_code:
        reg_params["country_code"] = country_code

    return redirect(url_for("auth_bp.register", **reg_params))

@auth_bp.route("/register", methods=["GET", "POST"])
def register():
    from flask_login import current_user
    from app.auth.rcm_context import rcm_auth_destination
    rcm_next = rcm_auth_destination(request.values.get('next'))
    if not rcm_next and request.values.get('subject')=='retire':
        rcm_next='/retire/other'
    from app.program_sace.access import prepare_provisioning_auth
    prepare_provisioning_auth(request.values.get("next"))
    # HOME uses shared user identity, but its own pledge/authority/continuation.
    from app.sace_activity import explicit_activity, resolve_response
    origin = None if rcm_next else explicit_activity(request.values.get('next'), request.values.get('subject'))
    if current_user.is_authenticated:
        if rcm_next:
            return redirect(rcm_next)
        activity_response = resolve_response(request.values.get('next'), request.values.get('subject'))
        if activity_response is not None:
            return activity_response
        if origin:
            return redirect(url_for('auth_bp.bridge_dashboard'))
    if origin and origin.identifier == 'home':
        from app.program_sace_home.auth import registration
        return registration()

    # Helper to infer subject from next_url if it defaulted to loss
    def _infer_subject_from_next(subj: str, n_url: str) -> str:
        if rcm_auth_destination(n_url):
            return 'retire'
        if subj and subj != "loss":
            return subj
        if not n_url:
            return subj or "loss"
        n_url_lower = n_url.lower()
        if "/adv-math" in n_url_lower or "/adv_math" in n_url_lower:
            return "adv_math"
        if "/sms" in n_url_lower:
            return "sms"
        if "/spv" in n_url_lower or "/portfolio" in n_url_lower:
            return "spv"
        if "/sace" in n_url_lower:
            return "sace_endorsement"
            
        if "/uip" in n_url_lower:
            return "uip"
        if "/reading" in n_url_lower:
            return "reading"
        if "/cultural-fire" in n_url_lower or "/culturefire" in n_url_lower:
            return "cultural_fire"
        if "/budget" in n_url_lower:
            return "budget"
        if "/mechanic" in n_url_lower:
            return "mechanic"
        if "/tpx" in n_url_lower:
            return "tpx"
        return subj or "loss"

    # ---------- GET ----------
    if request.method == "GET":
        from flask_login import current_user
        
        subject  = request.args.get("subject")
        role     = (request.args.get("role") or "user").strip().lower()
        next_url = rcm_next or (request.args.get("next") or "/").strip()
        
        subject = _infer_subject_from_next(subject, next_url)
        subject = (subject or "loss").strip().lower()

        country_code = (
            request.args.get("country_code")
            or request.args.get("country")
            or session.get("country_code")
            or ""
        ).strip().upper() or None
        if subject in ("billing", "metro_billing") and not country_code:
            from app.program_billing.pm_municipality import PM_LAUNCH_COUNTRY_CODE
            country_code = PM_LAUNCH_COUNTRY_CODE
        elif subject == "mechanic" and not country_code:
            from app.geo_service import DEFAULT_COUNTRY_CODE
            country_code = DEFAULT_COUNTRY_CODE
        if country_code:
            session["country_code"] = country_code
            session.modified = True
        _save_reg_ctx(role, subject, "", "", next_url, country_code=country_code)
        
        # Pull quote baton from session if it matches this subject (PM and ProTrade pricing are independent of subject_country_price)
        if subject not in ("billing", "metro_billing", "mechanic") and session.get("subject_slug") == subject and session.get("zar_amount_cents"):
            ctx = session.get("reg_ctx", {})
            ctx["quote"] = {
                "country_code": session.get("country_code"),
                "currency": session.get("local_currency"),
                "amount_cents": session.get("local_amount_cents"),
                "zar_amount_cents": session.get("zar_amount_cents"),
                "est_zar_cents": session.get("zar_amount_cents"),
                "version": session.get("price_version"),
                "price_id": request.args.get("price_id") or session.get("price_id"),
            }
            session.modified = True

        # If already logged in, skip the form!
        if getattr(current_user, "is_authenticated", False):
            if subject == "sace_endorsement":
                from app.program_sace.access import authenticate_provisioning, provisioning_destination
                if authenticate_provisioning(next_url):
                    return redirect(provisioning_destination())
                return resolve_response(next_url, subject) or redirect(url_for("auth_bp.bridge_dashboard"))
            return redirect(url_for("auth_bp.dashboard_info", subject=subject))

        reg_countries = []
        if subject == "mechanic":
            from app.geo_service import list_active_countries
            reg_countries = list_active_countries(db_session=db.session)

        return render_template(
            "auth/register.html",
            role=role,
            subject=subject,
            next_url=next_url,
            price_id=request.args.get("price_id") or session.get("price_id"),
            country_code=country_code,
            countries=reg_countries,
            values={},
        )

    # ---------- POST ----------
    role       = (request.form.get("role") or "user").strip().lower()
    subject    = request.form.get("subject")
    next_url   = rcm_next or (
        request.form.get("next")
        or session.get("reg_ctx", {}).get("next_url")
        or "/"
    ).strip()
    
    subject = _infer_subject_from_next(subject, next_url)
    subject = (subject or "loss").strip().lower()
    
    email_in   = (request.form.get("email") or "").strip()
    full_name  = (request.form.get("full_name") or "").strip()
    password   = (request.form.get("password") or "").strip()
    posted_cc  = (
        request.form.get("country_code")
        or request.form.get("country")
        or (session.get("reg_ctx") or {}).get("country_code")
        or session.get("country_code")
        or request.args.get("country_code")
        or ""
    ).strip().upper() or None
    if subject in ("billing", "metro_billing") and not posted_cc:
        from app.program_billing.pm_municipality import PM_LAUNCH_COUNTRY_CODE
        posted_cc = PM_LAUNCH_COUNTRY_CODE
    elif subject == "mechanic" and not posted_cc:
        from app.geo_service import DEFAULT_COUNTRY_CODE
        posted_cc = DEFAULT_COUNTRY_CODE
    if posted_cc:
        session["country_code"] = posted_cc
        session.modified = True

    reg_countries = []
    if subject == "mechanic":
        from app.geo_service import list_active_countries
        reg_countries = list_active_countries(db_session=db.session)

    values = {"email": email_in, "full_name": full_name}

    # basic validation
    if subject == "sace_endorsement" and not full_name:
        flash("Please provide your full name.", "danger")
        return render_template("auth/register.html", role=role, subject=subject,
                               next_url=next_url, country_code=posted_cc, values=values), 400
    if not email_in or not password:
        flash("Please provide an email and password.", "danger")
        return render_template(
            "auth/register.html",
            role=role,
            subject=subject,
            next_url=next_url,
            country_code=posted_cc,
            countries=reg_countries,
            values=values,
        ), 400

    try:
        from email_validator import validate_email, EmailNotValidError
        email_norm = validate_email(email_in, check_deliverability=False).normalized.lower()
    except (EmailNotValidError, Exception):
        flash("Please provide a valid email address.", "danger")
        return render_template(
            "auth/register.html",
            role=role,
            subject=subject,
            next_url=next_url,
            country_code=posted_cc,
            countries=reg_countries,
            values=values,
        ), 400

    if len(password) < 8:
        flash("Password must be at least 8 characters long.", "danger")
        return render_template(
            "auth/register.html",
            role=role,
            subject=subject,
            next_url=next_url,
            country_code=posted_cc,
            countries=reg_countries,
            values=values,
        )

    # RCM creates shared AIT identity only. No individual programme purchase,
    # enrolment, wallet bonus, home membership or role is established here.
    rcm_next = rcm_auth_destination(next_url)
    if rcm_next:
        from sqlalchemy.exc import SQLAlchemyError
        from app.models.auth import User
        try:
            existing = User.query.filter(db.func.lower(User.email) == email_norm).first()
            if existing is None:
                _ensure_or_create_user_from_session(dict(email=email_norm,full_name=full_name,
                    password_hash=generate_password_hash(password),subject='retire'),award_signup_tokens=False)
                # Creation is identity persistence only. The same shared Sign In
                # handler used by AIT verifies credentials and establishes access.
            current_app.logger.info('RCM account handoff: identity=%s; using shared Sign In','existing' if existing is not None else 'created')
            return login()
        except SQLAlchemyError:
            db.session.rollback()
            flash('Account creation could not be confirmed. Try signing in if you already have an account; otherwise try again.', 'danger')
            return render_template('auth/register.html',role='user',subject='retire',next_url=rcm_next,values=values),503
    # confirm subject exists -> sid

    sid = db.session.execute(
        sa_text("SELECT id FROM auth_subject WHERE slug = :s OR name = :s LIMIT 1"),
        {"s": subject},
    ).scalar()
    if not sid:
        flash("Unknown subject.", "danger")
        return render_template(
            "auth/register.html",
            role=role,
            subject=subject,
            next_url=next_url,
            country_code=posted_cc,
            values=values,
        )

    # normalize email & check if user exists
    email_norm = email_in.lower()
    
    # ---------- resolve quote before existing user check ----------
    reg_ctx = session.get("reg_ctx", {})
    if subject in {"sace", "sace_hub", "sace_endorsement"}:
        # South African endorsement access has no commercial quote.
        cc, cur = "ZA", "ZAR"
        local_cents = est_zar_cents = 0
        price_id = None
    elif subject in ("billing", "metro_billing"):
        # Property Management pricing is independent of subject_country_price:
        # preserve selected country and resolve currency strictly from ref_country_currency,
        # without silently defaulting to ZA or ZAR.
        from app.program_billing.pm_pricing import resolve_pm_local_currency
        cc = posted_cc
        cur = resolve_pm_local_currency(country_code=cc, session=db.session)["currency_code"]
        local_cents = est_zar_cents = 0
        price_id = None
    elif subject == "mechanic":
        # ProTrade registration is free and independent of subject_country_price:
        # preserve selected country and resolve currency strictly from ref_country_currency.
        from app.program_mechanic.pt_pricing import resolve_pt_local_currency
        cc = posted_cc
        cur = resolve_pt_local_currency(country_code=cc, session=db.session)["currency_code"]
        local_cents = est_zar_cents = 0
        price_id = None
    else:
        cc = (request.form.get("country") or request.form.get("country_code") or reg_ctx.get("country_code") or session.get("country_code") or request.args.get("country_code") or "ZA").strip().upper()
        subj_id = subject_id_for(subject)
    
        local_cents    = session.get("local_amount_cents") or 0
        est_zar_cents  = session.get("zar_amount_cents") or 0
        cur            = session.get("local_currency") or "ZAR"
    
        price_id = request.form.get("price_id") or session.get("price_id")
        if price_id:
            from app.models.payment import SubjectCountryPrice
            new_quote_row = SubjectCountryPrice.query.get(price_id)
            if new_quote_row:
                cc = new_quote_row.country_code
                cur = new_quote_row.local_currency
                local_cents = new_quote_row.local_amount_cents
                est_zar_cents = new_quote_row.zar_amount_cents

        if not est_zar_cents or est_zar_cents <= 0:
            if subj_id:
                local_cents, est_zar_cents, cur = price_for_country(subj_id, cc)

        if not est_zar_cents or est_zar_cents <= 0:
            est_zar_cents = 5000  # 50.00 ZAR safety net

    _save_reg_ctx(
        role=role,
        subject=subject,
        email=email_norm,
        full_name=full_name,
        next_url=next_url,
        country_code=cc,
    )
    
    voucher = (request.form.get("voucher") or "").strip()
    session["reg_ctx"]["voucher"] = voucher
    
    reg_ctx = session.get("reg_ctx", {})
    reg_ctx["email_lower"] = email_norm
    reg_ctx["quote"] = {
        "country_code":  cc,
        "currency":      cur,
        "amount_cents":  int(local_cents or 0),
        "est_zar_cents": int(est_zar_cents or 0),
        "version":       "2025-11",
        "price_id":      price_id,
    }
    reg_ctx["bill_cents_zar"] = int(est_zar_cents)
    session["reg_ctx"] = reg_ctx
    session.modified = True

    from app.models.auth import User
    existing_user = User.query.filter(db.func.lower(User.email) == email_norm).first()
    
    if existing_user:
        # Check if the provided password matches
        is_ok = False
        pw_hash = getattr(existing_user, "password_hash", None)
        if pw_hash:
            is_ok = check_password_hash(pw_hash, password)
        elif getattr(existing_user, "password", None):
            # Legacy plaintext password fallback just in case
            if existing_user.password == password:
                is_ok = True

        if is_ok:
            # Password matches, log them in seamlessly after purging prior privilege keys
            clear_auth_session_privileges(session)
            login_user(existing_user, fresh=True)
            flash("Welcome back! We logged you in automatically.", "success")

            # Replicate login session scaffolding with verified admin status
            is_admin_global = check_admin(email_norm)
            session["is_authenticated"] = True
            session["email"] = email_norm
            session["user_id"] = int(existing_user.id)
            session["user_name"] = existing_user.name or email_norm.split("@")[0]
            session["is_admin"] = bool(is_admin_global)
            session["role"] = "admin" if is_admin_global else "user"
            session.pop("just_paid_subject_id", None)

            # Global AIT administrator activity notification (fail-safe)
            try:
                from app.admin.user_activity_notifications import record_user_login
                record_user_login(
                    int(existing_user.id),
                    user_name=existing_user.name,
                    country_code=posted_cc or None,
                    programme_slug=subject or None,
                    session=db.session,
                )
            except Exception:
                pass

            if subject == "sace_endorsement":
                from app.program_sace.access import ensure_endorsement_enrollment
                from app.program_sace.access import authenticate_provisioning, provisioning_destination
                if authenticate_provisioning(next_url):
                    return redirect(provisioning_destination())
                if next_url and next_url.split("?", 1)[0] == "/sace/provisioning":
                    abort(400, description="Provisioning journey expired. Start again.")
                ensure_endorsement_enrollment(existing_user.id)
                return resolve_response(next_url, subject) or redirect(url_for("auth_bp.bridge_dashboard"))

            if subject == "mechanic":
                eid = _ensure_enrollment_row(user_id=existing_user.id, subject_slug="mechanic")
                activate_pt_enrollment(eid, country_code=cc, local_currency=cur)
                if cc:
                    session["country_code"] = cc
                return redirect(url_for("auth_bp.bridge_dashboard"))

            # Respect next_url if it exists, otherwise fallback to dashboard_info
            if next_url and next_url != "/" and next_url.startswith("/") and not next_url.startswith("//"):
                return redirect(next_url)
            return redirect(url_for("auth_bp.dashboard_info", subject=subject))
        else:
            flash("That email is already registered, but the password provided is incorrect.", "danger")
            return render_template(
                "auth/register.html",
                role=role,
                subject=subject,
                next_url=next_url,
                country_code=posted_cc,
                countries=reg_countries,
                values=values,
            )

    # stage user in session (no user row yet)
    staged_password_hash = generate_password_hash(password)
    session["reg_ctx"]["password_hash"] = staged_password_hash
    session.modified = True

    session.pop("just_paid_subject_id", None)

    # go to decision screen
    decision_params = {"email": email_in, "subject": subject}
    if subject in ("billing", "metro_billing", "mechanic") and cc:
        decision_params["country_code"] = cc
    return redirect(url_for("auth_bp.register_decision", **decision_params))


@auth_bp.route("/register/decision", methods=["GET", "POST"])
@csrf.exempt
def register_decision():
    from flask_login import current_user, login_user
    from app.models import User

    # 0) Resolve subject (no hardcoding)
    ctx = session.setdefault("reg_ctx", {})
    subject = (
        (request.values.get("subject") or "").strip().lower()
        or (ctx.get("subject") or "").strip().lower()
        or "loss"
    )



    # 1) Ensure/create the user from staged session data or current user
    if getattr(current_user, "is_authenticated", False):
        user_id = current_user.id
        ctx["email"] = current_user.email
    else:
        try:
            user_id = _ensure_or_create_user_from_session(ctx)
        except ValueError:
            flash("Your session expired. Please re-enter your details.", "warning")
            return redirect(url_for("auth_bp.register", subject=subject))

        # 1b) Ensure the user is logged in
        user = db.session.get(User, user_id)
        if user:
            clear_auth_session_privileges(session)
            login_user(user)
            is_admin_global = check_admin(user.email)
            session["is_authenticated"] = True
            session["user_id"] = int(user.id)
            session["email"] = (user.email or "").lower()
            session["is_admin"] = bool(is_admin_global)
            session["role"] = "admin" if is_admin_global else "user"
            session["user_name"] = user.name or session["email"].split("@", 1)[0]
            session.modified = True

    next_url = ctx.get("next_url")
    user_email = ctx.get("email") or getattr(current_user, "email", "")

    if subject == "sace_endorsement":
        from app.sace_activity import resolve_response
        from app.program_sace.access import ensure_endorsement_enrollment
        from app.program_sace.access import authenticate_provisioning, provisioning_destination
        if authenticate_provisioning(next_url):
            session.pop("reg_ctx", None)
            return redirect(provisioning_destination())
        if next_url and next_url.split("?", 1)[0] == "/sace/provisioning":
            abort(400, description="Provisioning journey expired. Start again.")
        ensure_endorsement_enrollment(user_id)
        session.pop("reg_ctx", None)
        session.pop("just_paid_subject_id", None)
        return resolve_response(next_url, subject) or redirect(url_for("auth_bp.bridge_dashboard"))


    # ---------- SPECIAL CASE: SPV PORTFOLIO REGISTRATION FEE ----------
    if next_url and ("/portfolio/" in next_url or "/program/spv/" in next_url):
        session.pop("reg_ctx", None)
        return redirect(
            url_for(
                "paystack_bp.paystack_start",
                email=user_email,
                subject="spv_registration",
                debug=0
            )
        )
    # ---------- END SPV PORTFOLIO REGISTRATION FEE ----------

    # 2b) Organization Billing Scope Check
    from app.models.auth import AuthSubject
    subj_obj = AuthSubject.query.filter(db.func.lower(AuthSubject.slug) == subject).first()
    
    if (subj_obj and getattr(subj_obj, 'billing_scope', 'user') == 'organization') or subject == 'uip':
        # Organization billed: bypass individual quote/payment/token hooks entirely
        # 1. We still run _ensure_enrollment_row so they have the subject on their AIT Dashboard
        #    but it is purely a participation record.
        enrollment_id = _ensure_enrollment_row(user_id=user_id, subject_slug=subject)
        try:
            from app.admin.user_activity_notifications import record_programme_enrolment
            record_programme_enrolment(
                int(user_id),
                programme_slug=subject,
                enrollment_id=int(enrollment_id) if enrollment_id else None,
                country_code=(ctx.get("country_code") or "").strip().upper() or None,
                session=db.session,
            )
        except Exception:
            pass

        session.pop("reg_ctx", None)
        session.pop("just_paid_subject_id", None)
        
        if next_url and next_url != "/" and next_url.startswith("/") and not next_url.startswith("//"):
            return redirect(next_url)
        return redirect(url_for("auth_bp.bridge_dashboard"))

    # User-billed path continues below...
    # 2) Ensure an enrollment row
    enrollment_id = _ensure_enrollment_row(user_id=user_id, subject_slug=subject)

    # ---------- SPECIAL CASE: FREE SUBJECTS OR VOUCHER ----------
    voucher = request.values.get("voucher") or ctx.get("voucher") or session.pop("pending_voucher", None)
    if voucher:
        voucher = voucher.strip()
    if subject in ("billing", "metro_billing", "mechanic") or (subject in ("cultural_fire", "culturalfire", "tpx", "debtors") and voucher):
        # Check for voucher bypass
        if voucher:
            from app.models.payment import VoucherToken
            v_obj = VoucherToken.query.filter_by(code=voucher, is_used=False).first()
            if v_obj:
                v_obj.is_used = True
                v_obj.used_by_user_id = user_id
                v_obj.used_at = datetime.utcnow()
                db.session.commit()
                
                # If it's a Cultural Fire voucher, add tokens to wallet
                if subject in ("cultural_fire", "culturalfire"):
                    from app.models.auth import AitTokenWallet, AitTokenTransaction
                    wallet = AitTokenWallet.query.filter_by(user_id=user_id).first()
                    if not wallet:
                        wallet = AitTokenWallet(user_id=user_id, balance=0)
                        db.session.add(wallet)
                        db.session.flush()
                    wallet.balance += v_obj.value_amount
                    
                    txn = AitTokenTransaction(
                        wallet_id=wallet.id,
                        amount=v_obj.value_amount,
                        description=f"Redeemed voucher {voucher}"
                    )
                    db.session.add(txn)
                    db.session.commit()
                    
                    flash(f"Voucher applied successfully! {v_obj.value_amount} tokens added to your wallet.", "success")
                elif subject == "debtors":
                    from app.models.auth import AitTokenWallet, AitTokenTransaction
                    wallet = AitTokenWallet.query.filter_by(user_id=user_id).first()
                    if not wallet:
                        wallet = AitTokenWallet(user_id=user_id, balance=0)
                        db.session.add(wallet)
                        db.session.flush()
                    wallet.balance += v_obj.value_amount
                    
                    txn = AitTokenTransaction(
                        wallet_id=wallet.id,
                        amount=v_obj.value_amount,
                        description=f"Redeemed voucher {voucher}"
                    )
                    db.session.add(txn)
                    db.session.commit()
                    
                    flash(f"Voucher applied successfully! {v_obj.value_amount} tokens added to your Debtors wallet.", "success")
                else:
                    flash("Voucher applied successfully! Registration bypassed.", "success")
                
                # Activate enrollment and bypass payment
                if subject in ("billing", "metro_billing"):
                    from app.program_billing.pm_municipality import PM_LAUNCH_COUNTRY_CODE
                    pm_cc = (
                        (request.values.get("country_code") or "").strip().upper()
                        or (ctx.get("country_code") or "").strip().upper()
                        or ((ctx.get("quote") or {}).get("country_code") or "").strip().upper()
                        or (session.get("country_code") or "").strip().upper()
                        or PM_LAUNCH_COUNTRY_CODE
                    )
                    pm_cur = ((ctx.get("quote") or {}).get("currency") or "").strip().upper() or None
                    activate_pm_enrollment(
                        enrollment_id,
                        country_code=pm_cc,
                        local_currency=pm_cur,
                    )
                else:
                    mark_loss_enrollment_free(enrollment_id)
                session.pop("reg_ctx", None)
                session.pop("just_paid_subject_id", None)
                
                if subject in ("cultural_fire", "culturalfire"):
                    return redirect(url_for("cultural_bp.cultural_fire_router"))
                elif subject == "debtors":
                    return redirect(url_for("debtors_bp.debtors_router"))
                elif subject == "tpx":
                    return redirect(url_for("tpx_bp.dashboard"))
                
            else:
                flash("Invalid or expired voucher code.", "danger")
                # Don't bypass payment! Just let it fall through to the Paystack redirect below.

        if subject in ("billing", "metro_billing"):
            from app.program_billing.pm_municipality import PM_LAUNCH_COUNTRY_CODE
            pm_cc = (
                (request.values.get("country_code") or "").strip().upper()
                or (ctx.get("country_code") or "").strip().upper()
                or ((ctx.get("quote") or {}).get("country_code") or "").strip().upper()
                or (session.get("country_code") or "").strip().upper()
                or PM_LAUNCH_COUNTRY_CODE
            )
            pm_cur = ((ctx.get("quote") or {}).get("currency") or "").strip().upper() or None
            activate_pm_enrollment(
                enrollment_id,
                country_code=pm_cc,
                local_currency=pm_cur,
            )
            if pm_cc:
                session["country_code"] = pm_cc
            session.pop("reg_ctx", None)
            session.pop("just_paid_subject_id", None)
            return redirect(url_for("auth_bp.bridge_dashboard"))

        if subject == "mechanic":
            pt_cc = (
                (request.values.get("country_code") or "").strip().upper()
                or (ctx.get("country_code") or "").strip().upper()
                or ((ctx.get("quote") or {}).get("country_code") or "").strip().upper()
                or (session.get("country_code") or "").strip().upper()
                or None
            )
            pt_cur = ((ctx.get("quote") or {}).get("currency") or "").strip().upper() or None
            activate_pt_enrollment(
                enrollment_id,
                country_code=pt_cc,
                local_currency=pt_cur,
            )
            if pt_cc:
                session["country_code"] = pt_cc
            session.pop("reg_ctx", None)
            session.pop("just_paid_subject_id", None)
            return redirect(url_for("auth_bp.bridge_dashboard"))
    # ---------- END FREE SPECIAL CASE ----------

    # ---------- WALLET TOKEN SUBJECTS (NO REGISTRATION FEE, USES WALLET BALANCE) ----------
    if subject in ("cultural_fire", "culturalfire", "debtors", "cptd", "sace_endorsement", "sace_hub", "sace", "budget"):
        mark_loss_enrollment_free(enrollment_id)
        session.pop("reg_ctx", None)
        session.pop("just_paid_subject_id", None)
        
        # We assume the token welcome/trial bonus was added during user creation.
        if subject in ("cultural_fire", "culturalfire"):
            return redirect(url_for("cultural_bp.cultural_fire_router"))
        elif subject == "debtors":
            return redirect(url_for("debtors_bp.debtors_router"))
        elif subject == "budget":
            return redirect(url_for("budget_bp.dashboard"))
        elif subject == "cptd":
            return redirect(url_for("sace_bp.catalog"))
        elif subject in ("sace", "sace_hub", "sace_endorsement"):
            if next_url and ("/sace/provisioning" in next_url or "/sace/claim_code" in next_url):
                return redirect(next_url)
            return redirect(url_for("sace_bp.dashboard"))
        elif subject.startswith("sace_"):
            activity = subject.replace("sace_", "")
            return redirect(url_for("sace_bp.selection_hub", activity_slug=activity))

    # ---------- SPECIAL CASE: PRACTICE (HEALTHCARE) ----------
    if subject == "practice":
        # BYPASS Paystack ON INITIAL REGISTRATION (30-DAY TRIAL)
        ctx["quote"] = {
            "country_code": "ZA",
            "currency": "ZAR",
            "amount_cents": 0,
            "zar_amount_cents": 0,
            "est_zar_cents": 0,
            "version": "2026-practice-trial",
        }
        
    if subject == "practice_registration":
        # POST-TRIAL REGISTRATION FEE
        ctx["quote"] = {
            "country_code": "ZA",
            "currency": "ZAR",
            "amount_cents": 10000,
            "zar_amount_cents": 10000,
            "est_zar_cents": 10000,
            "version": "2026-practice-reg",
        }
    if subject == "practice_registration":
        from app.payments.country_prices import enabled_product_quote
        central = enabled_product_quote('practice_crm','registration',ctx.get('country_code') or session.get('country_code'))
        if central:
            ctx['quote'] = dict(subject=subject,country_code=central['country_code'],currency=central['local_currency'],
                amount_cents=central['local_amount_cents'],zar_amount_cents=central['zar_amount_cents'],
                est_zar_cents=central['zar_amount_cents'],version=central['price_version'],price_id=central['id'])
    # ---------- END PRACTICE SPECIAL CASE ----------

    # ---------- SPECIAL CASE: SMS FLAT ZAR PRICE ----------
    if subject == "sms":
        amount_cents = get_sms_base_price_cents()
        ctx["quote"] = {
            "country_code": "ZA",
            "currency": "ZAR",
            "amount_cents": amount_cents,
            "zar_amount_cents": amount_cents,
            "est_zar_cents": amount_cents,
            "version": "2025-flat-zar-sms",
        }
    
    if subject == "sms":
        from app.payments.country_prices import enabled_product_quote
        central = enabled_product_quote('sms','registration',ctx.get('country_code') or session.get('country_code'))
        if central:
            ctx['quote'] = dict(subject=subject,country_code=central['country_code'],currency=central['local_currency'],
                amount_cents=central['local_amount_cents'],zar_amount_cents=central['zar_amount_cents'],
                est_zar_cents=central['zar_amount_cents'],version=central['price_version'],price_id=central['id'])
    # ---------- SPECIAL CASE: BILLING (MUNICIPAL) ----------
    if subject == "billing":
        # BYPASS Paystack ON INITIAL REGISTRATION (30-DAY TRIAL)
        ctx["quote"] = {
            "country_code": "ZA",
            "currency": "ZAR",
            "amount_cents": 0,
            "zar_amount_cents": 0,
            "est_zar_cents": 0,
            "version": "2026-billing-trial",
        }
        
    if subject == "billing_registration":
        # POST-TRIAL REGISTRATION FEE
        ctx["quote"] = {
            "country_code": "ZA",
            "currency": "ZAR",
            "amount_cents": 10000,
            "zar_amount_cents": 10000,
            "est_zar_cents": 10000,
            "version": "2026-billing-reg",
        }
    # ---------- END BILLING SPECIAL CASE ----------

    if "quote" not in ctx:
        ctx["error"] = f"No price configuration found for {subject}."

    # 3) Normal paid flow: keep your existing pricing + Paystack logic here
    q = ctx.get("quote")

    # ----- COUNTRY PRICE CHECKER INTERCEPT -----
    if subject not in ("sms", "cultural_fire", "billing", "metro_billing"):
        from app.enrollment.logic import get_quote_for_subject_country
        from app.models.auth import AuthSubject
        
        established_country = db.session.execute(
            db.text("SELECT country_code FROM user_enrollment WHERE user_id = :uid AND country_code IS NOT NULL AND status != 'archived' ORDER BY id ASC LIMIT 1"),
            {"uid": user_id}
        ).scalar()

        if established_country:
            established_country = established_country.strip().upper()
            quote_country = None
            if q and q.get("country_code"):
                quote_country = q.get("country_code").strip().upper()
            elif session.get("subject_slug") == subject and session.get("country_code"):
                quote_country = session.get("country_code").strip().upper()
            elif request.form.get("country"):
                quote_country = request.form.get("country").strip().upper()

            # If mismatch and not yet acknowledged
            if quote_country and quote_country != established_country and request.form.get("acknowledge_mismatch") != "1":
                subj_obj = AuthSubject.query.filter(db.func.lower(AuthSubject.slug) == subject).first()
                if subj_obj:
                    # Recalculate using established country
                    new_quote_row = get_quote_for_subject_country(subj_obj.id, established_country)
                    if new_quote_row:
                        # Get country names
                        from app.models.payment import RefCountryCurrency
                        q_country_obj = db.session.execute(db.text("SELECT name FROM ref_country_currency WHERE alpha2 = :c LIMIT 1"), {"c": quote_country}).scalar() or quote_country
                        e_country_obj = db.session.execute(db.text("SELECT name FROM ref_country_currency WHERE alpha2 = :c LIMIT 1"), {"c": established_country}).scalar() or established_country
                        
                        # Get other enrolled slugs
                        other_enrolls = db.session.execute(
                            db.text("SELECT s.slug FROM user_enrollment e JOIN auth_subject s ON e.subject_id = s.id WHERE e.user_id = :uid AND e.status != 'archived' AND s.slug != :slug"),
                            {"uid": user_id, "slug": subject}
                        ).scalars().all()

                        return render_template(
                            "auth/country_price_checker.html",
                            subject=subject,
                            quote_country_code=quote_country,
                            quote_country_name=q_country_obj,
                            user_country_code=established_country,
                            user_country_name=e_country_obj,
                            local_currency=new_quote_row.local_currency,
                            local_amount_cents=new_quote_row.local_amount_cents,
                            zar_amount_cents=new_quote_row.zar_amount_cents,
                            other_slugs=other_enrolls
                        )

            # If acknowledged or matched, FORCE the established country
            if quote_country and quote_country != established_country:
                subj_obj = AuthSubject.query.filter(db.func.lower(AuthSubject.slug) == subject).first()
                if subj_obj:
                    new_quote_row = get_quote_for_subject_country(subj_obj.id, established_country)
                    if new_quote_row:
                        q = {
                            "country_code": new_quote_row.country_code,
                            "currency": new_quote_row.local_currency,
                            "amount_cents": new_quote_row.local_amount_cents,
                            "zar_amount_cents": new_quote_row.zar_amount_cents,
                            "est_zar_cents": new_quote_row.zar_amount_cents,
                            "version": new_quote_row.price_version,
                        }
                        ctx["quote"] = q
                        session.modified = True
    # ----- END COUNTRY PRICE CHECKER INTERCEPT -----
    
    # Fallback to session quote_baton if available for this subject
    if not q and session.get("subject_slug") == subject and session.get("zar_amount_cents"):
        q = {
            "country_code": session.get("country_code"),
            "currency": session.get("local_currency"),
            "amount_cents": session.get("local_amount_cents"),
            "zar_amount_cents": session.get("zar_amount_cents"),
            "est_zar_cents": session.get("zar_amount_cents"),
            "version": session.get("price_version"),
            "price_id": session.get("price_id"),
        }
        ctx["quote"] = q
        session.modified = True

    if not q:
        from app.payments.country_prices import subject_country_quote, PricingError
        country = (ctx.get('country_code') or session.get('country_code') or session.get('pp_country'))
        try:
            price = subject_country_quote(subject, country)
            q = dict(subject=subject, country_code=price['country_code'], currency=price['local_currency'],
                     amount_cents=price['local_amount_cents'], zar_amount_cents=price['zar_amount_cents'],
                     est_zar_cents=price['zar_amount_cents'], version=price['price_version'], price_id=price['id'])
        except PricingError:
            q = {}

    from app.models.auth import AuthSubject
    subj_obj_pre = AuthSubject.query.filter(db.func.lower(AuthSubject.slug) == subject.lower()).first()
    is_free = subj_obj_pre and subj_obj_pre.commercial_mode == "free"

    if not q or not int(q.get("amount_cents") or 0):
        if subject in ("cultural_fire", "culturalfire") or is_free:
            _c = "ZA"
            _curr = "ZAR"
            if q:
                _c = q.get("country_code", "ZA")
                _curr = q.get("currency", "ZAR")
            else:
                _c = (
                    (ctx.get("country_code") or "").strip().upper()
                    or getattr(g, "country_iso2", "ZA")
                    or "ZA"
                )
                try:
                    from app.payments.pricing import currency_for_country_code
                    _curr = currency_for_country_code(_c) or "ZAR"
                except Exception:
                    pass

            q = {
                "country_code": _c,
                "currency": _curr,
                "amount_cents": 0,
                "zar_amount_cents": 0,
                "est_zar_cents": 0,
                "version": "2026-free-bypass"
            }
        else:
            flash(
                "Pricing is not configured for this course yet. Please contact us.",
                "danger",
            )
            return redirect(url_for("public_bp.welcome"))

    # Check if the enrollment already has a locked price to prevent exploitation
    existing_enrollment = db.session.execute(
        db.text("SELECT zar_amount_cents FROM user_enrollment WHERE id = :eid"),
        {"eid": enrollment_id}
    ).first()

    if not existing_enrollment or not existing_enrollment.zar_amount_cents or existing_enrollment.zar_amount_cents <= 0:
        db.session.execute(
            db.text(
                """
                UPDATE user_enrollment
                   SET country_code        = :cc,
                       local_currency      = :cur,
                       local_amount_cents  = :amt,
                       zar_amount_cents    = :zar_amt,
                       price_version       = :ver,
                       price_id            = :pid,
                       price_locked_at     = CURRENT_TIMESTAMP
                 WHERE id = :eid
                """
            ),
            {
                "cc":  q.get("country_code"),
                "cur": q.get("currency") or "ZAR",
                "amt": int(q.get("amount_cents") or 0),
                "zar_amt": int(q.get("est_zar_cents") or q.get("zar_amount_cents") or q.get("amount_cents") or 0),
                "ver": q.get("version") or "2025-11",
                "pid": q.get("price_id"),
                "eid": enrollment_id,
            },
        )
        db.session.commit()

    row = db.session.execute(
        db.text(
            """
            SELECT local_currency, local_amount_cents
              FROM user_enrollment
             WHERE id = :eid
            """
        ),
        {"eid": enrollment_id},
    ).first()

    quoted_currency = (row[0] if row and row[0] else "ZAR")
    quoted_amount_cents = int(row[1] or 0) if row else 0

    if quoted_amount_cents <= 0:
        if subject == "uip":
            flash("Pricing could not be determined. Please try again or contact us.", "uip_pricing_error")
            return redirect(url_for("uip_bp.uip_start"))
        else:
            flash("Pricing could not be determined. Please try again or contact us.", "danger")
            return redirect(url_for("public_bp.welcome"))

    user_email = (
        (request.values.get("email") or "").strip().lower()
        or (ctx.get("email") or "").strip().lower()
    )

    if not user_email:
        flash("We couldn't confirm your email address. Please register again.", "warning")
        return redirect(url_for("auth_bp.register", subject=subject))

    # next_url already defined above
    from app.models.auth import AuthSubject, UserEnrollment
    from datetime import timedelta
    
    subj_obj = AuthSubject.query.filter(db.func.lower(AuthSubject.slug) == subject.lower()).first()
    if subj_obj:
        session["just_paid_subject_id"] = subj_obj.id
        
        # If the subject is completely free, bypass payment
        if subj_obj.commercial_mode == "free":
            ue = db.session.get(UserEnrollment, enrollment_id)
            if ue:
                ue.status = "active"
                db.session.commit()
            if subj_obj.slug in ["cultural_fire", "culturalfire"]:
                return redirect(url_for("cultural_bp.cultural_fire_router"))
                
            if next_url and ("/sace/claim_code" in next_url or "/sace/provisioning" in next_url):
                return redirect(next_url)
                
            return redirect(url_for("auth_bp.bridge_dashboard"))
            
        # If the subject has a trial period, bypass payment and set trial expiration
        if subj_obj.trial_days and float(subj_obj.trial_days) > 0:
            if not (current_app.config.get("TESTING") or request.host.startswith("127.0.0.1") or request.host.startswith("localhost")):
                ue = db.session.get(UserEnrollment, enrollment_id)
                if ue:
                    ue.status = "active"
                    # Set trial period based on the subject's configuration
                    ue.trial_end = datetime.utcnow() + timedelta(days=int(float(subj_obj.trial_days)))
                    db.session.commit()
                if subj_obj.slug in ["cultural_fire", "culturalfire"]:
                    return redirect(url_for("cultural_bp.cultural_fire_router"))
                return redirect(url_for("auth_bp.bridge_dashboard"))



    # If they reach here, there is NO free access and NO trial, and we no longer use vouchers.
    # Route directly to the payment gateway.
    return redirect(url_for("paystack_bp.paystack_start", email=user_email, subject=subject, debug=0))

@auth_bp.after_request
def protect_login_response(response):
    from app.auth.rcm_context import rcm_auth_destination
    rcm_registration=(request.endpoint=='auth_bp.register' and (rcm_auth_destination(request.values.get('next')) or request.values.get('subject')=='retire'))
    if request.endpoint == "auth_bp.login" or rcm_registration:
        # A form token belongs to one session; never cache/reuse login responses.
        response.headers["Cache-Control"] = "private, no-store, max-age=0"
        response.headers["Pragma"] = "no-cache"
        response.headers["Expires"] = "0"
        response.vary.add("Cookie")
    return response


@auth_bp.route("/login", methods=["GET", "POST"])
def login():
    from app.program_sace.access import prepare_provisioning_auth
    prepare_provisioning_auth(request.args.get("next"))
    from app.auth.rcm_context import rcm_auth_destination
    rcm_next=rcm_auth_destination(request.values.get('next'))
    if not rcm_next and request.values.get('subject')=='retire':
        rcm_next='/retire/other'
    form = LoginForm()

    # GET: prefill email for convenience (kept same behavior)
    if request.method == "GET":
        form.email.data = current_app.config.get("DEFAULT_LOGIN_EMAIL", "")
        if rcm_next:form.email.data = ''
        return render_template("auth/login.html", form=form,next_url=rcm_next or request.args.get("next"))

    # POST validation
    if not form.validate_on_submit():
        flash("Please correct the errors below.", "warning")
        return render_template("auth/login.html", form=form,next_url=rcm_next or request.args.get("next")), 200

    # Normalize inputs
    email = (form.email.data or "").strip().lower()
    password_attempt = form.password.data or ""

    user = (User.query.filter(db.func.lower(User.email)==email).first() if rcm_next
            else User.query.filter_by(email=email).first())
    if not user:
        try:
            from app.admin.security_audit import EVENT_AUTH_LOGIN_FAILED, mark_security_event
            mark_security_event(EVENT_AUTH_LOGIN_FAILED, auth_outcome="denied", programme="auth", verified_admin=False, summary="Invalid login credentials")
        except Exception:
            pass
        flash("Invalid email or password.", "danger")
        return render_template("auth/login.html", form=form,next_url=rcm_next or request.args.get("next")), 200

    # --- Password verification + legacy upgrade ---
    from werkzeug.security import check_password_hash, generate_password_hash

    def _check_hash(pw_hash: str, attempt: str) -> bool:
        # Prefer model's method if present, else raw werkzeug
        if hasattr(user, "check_password"):
            try:
                return bool(user.check_password(attempt))
            except Exception:
                # fall back to direct hash check
                pass
        return check_password_hash(pw_hash, attempt)

    is_ok = False
    pw_hash = getattr(user, "password_hash", None)

    if pw_hash:
        # normal modern path
        is_ok = _check_hash(pw_hash, password_attempt)

    else:
        # legacy plaintext path (user.password stored in DB)
        legacy_plain = getattr(user, "password", None)
        if legacy_plain:
            # upgrade: create password_hash from legacy plaintext once
            new_hash = generate_password_hash(legacy_plain)

            if hasattr(user, "set_password"):
                # if model implements set_password, let it manage fields
                try:
                    user.set_password(legacy_plain)
                except Exception:
                    # fallback to manual if their set_password explodes
                    user.password_hash = new_hash
            else:
                user.password_hash = new_hash

            # try wipe legacy cleartext
            try:
                setattr(user, "password", None)
            except Exception:
                pass

            db.session.commit()

            # now verify against what they just typed
            is_ok = _check_hash(user.password_hash, password_attempt)

    if not is_ok:
        try:
            from app.admin.security_audit import EVENT_AUTH_LOGIN_FAILED, mark_security_event
            mark_security_event(EVENT_AUTH_LOGIN_FAILED, auth_outcome="denied", programme="auth", verified_admin=False, user_id=int(user.id), summary="Invalid password on sign-in")
        except Exception:
            pass
        flash("Invalid email or password.", "danger")
        return render_template("auth/login.html", form=form,next_url=rcm_next or request.args.get("next")), 200

    # ── Auth success ─────────────────────────────────────────
    # purge old session keys to avoid stale state bleed across account switches
    clear_auth_session_privileges(session)

    # remember_me checkbox name fix:
    # template uses form.remember → so use that safely
    remember_flag = False
    if hasattr(form, "remember"):
        remember_flag = bool(getattr(form.remember, "data", False))
    elif hasattr(form, "remember_me"):
        remember_flag = bool(getattr(form.remember_me, "data", False))

    if rcm_next:
        # Validation has completed, so rotate the prior session now. Carry only
        # the public selected quote, never another account's IDs or privileges.
        from app.auth.rcm_context import rcm_payment_snapshot
        country=session.get('rcm_country')
        quote=rcm_payment_snapshot(session.get('rcm_purchase_quote'),country)
        session.clear()
        if isinstance(country,str) and len(country)==2 and country.isascii() and country.isalpha():
            session['rcm_country']=country.upper()
            if quote:session['rcm_purchase_quote']=quote

    if not login_user(user, remember=remember_flag, fresh=True):
        logout_user()
        flash("This account cannot sign in. Please contact support.", "danger")
        return render_template("auth/login.html", form=form,next_url=rcm_next or request.args.get("next")), 200

    # ── Identity scaffold (we'll set admin AFTER we compute it) ──
    session["is_authenticated"] = True
    session["email"] = (user.email or "").lower()
    session["user_id"] = int(user.id)
    session["user_name"] = (
        user.name
        or (user.email.split("@", 1)[0] if user.email else "")
    )

    # ---------- permissions + enrollment snapshot ----------
    from sqlalchemy import inspect, text
    from sqlalchemy.exc import OperationalError, ProgrammingError
    insp = inspect(db.engine)
    tables = set(insp.get_table_names())

    def _exists(*names: str) -> bool:
        return all(n in tables for n in names)

    # 1) global admin? (strictly active entries in auth_approved_admin)
    is_admin_global = False
    if _exists("auth_approved_admin"):
        try:
            is_admin_global = db.session.execute(
                text(
                    "SELECT 1 FROM auth_approved_admin "
                    "WHERE lower(trim(email))=lower(trim(:e)) "
                    "  AND lower(cast(active as text)) IN ('1', 'true', 't') "
                    "LIMIT 1"
                ),
                {"e": email}
            ).fetchone() is not None
        except (OperationalError, ProgrammingError):
            is_admin_global = False

    # stash it
    session["is_admin"] = bool(is_admin_global)

    # Global AIT administrator activity notification for successful existing-user login (fail-safe)
    try:
        from app.admin.user_activity_notifications import record_user_login
        record_user_login(
            int(user.id),
            user_name=user.name,
            session=db.session,
        )
    except Exception:
        pass

    # 2) subject admin slugs
    admin_subjects = []
    if _exists("auth_subject_admin", "auth_subject"):
        try:
            rows = db.session.execute(
                text("""
                    SELECT s.slug
                    FROM auth_subject_admin sa
                    JOIN auth_subject s ON s.id = sa.subject_id
                    WHERE lower(sa.email) = lower(:e)
                """),
                {"e": email}
            ).fetchall()
            from app.sace_activity import subject_slugs
            admin_subjects = [r.slug for r in rows if r.slug not in subject_slugs()]
        except (OperationalError, ProgrammingError):
            pass
    session["admin_subjects"] = admin_subjects

    # 3) enrolled subject slugs (from user_enrollment)
    enrolled_subjects = []
    if _exists("user_enrollment", "auth_subject"):
        try:
            rows = db.session.execute(
                text("""
                    SELECT s.slug
                    FROM user_enrollment ue
                    JOIN auth_subject s ON s.id = ue.subject_id
                    WHERE ue.user_id = :uid
                      AND (
                         s.commercial_mode = 'free' OR
                         s.requires_price = 0 OR
                         ue.status IN ('active', 'started', 'enrolled', 'paid', 'receptionist') OR
                         (ue.trial_end IS NOT NULL AND ue.trial_end > CURRENT_TIMESTAMP) OR
                         (ue.expires_at IS NOT NULL AND ue.expires_at > CURRENT_TIMESTAMP)
                      )
                """),
                {"uid": user.id}
            ).fetchall()
            enrolled_subjects = [r.slug for r in rows]
        except (OperationalError, ProgrammingError) as ex:
            current_app.logger.warning(f"[login] user_enrollment join not usable: {ex!r}")
    else:
        current_app.logger.info("[login] tables user_enrollment/auth_subject missing; no enrolled slugs")
    session["enrolled_subjects"] = enrolled_subjects

    # 4) build access map purely from admin/enrolled sets
    subjects_access = {}
    if _exists("auth_subject"):
        try:
            rows = db.session.execute(
                text("""
                    SELECT s.slug
                    FROM auth_subject s
                    WHERE s.is_active = 1
                    ORDER BY s.sort_order, s.name
                """)
            ).fetchall()
            slugs = [r.slug for r in rows]
            admin_set = set(admin_subjects)
            enrolled_set = set(enrolled_subjects)

            for slug in slugs:
                if is_admin_global or slug in admin_set:
                    level = "admin"
                elif slug in enrolled_set:
                    level = "enrolled"
                else:
                    level = "locked"
                subjects_access[slug] = level

        except (OperationalError, ProgrammingError) as ex:
            current_app.logger.warning(f"[login] auth_subject not usable: {ex!r}")
    else:
        current_app.logger.info("[login] table auth_subject missing; no subjects_access")
    session["subjects_access"] = subjects_access

    # NOW that we know is_admin, assign role
    session["role"] = "admin" if session.get("is_admin") else "user"

    # ---------- redirect ----------
    
    # SACE Pre-Registered Personnel / Evaluator Override
    from urllib.parse import urljoin, urlparse
    def _is_safe_url(target: str) -> bool:
        if not target:
            return False
        ref = urlparse(request.host_url)
        test = urlparse(urljoin(request.host_url, target))
        return (
            (test.scheme in ("http", "https"))
            and (ref.netloc == test.netloc)
        )

    next_url = request.args.get("next") or rcm_next
    
    # Intercept legacy Paystack_start redirects (from cached URLs) to use register_decision instead
    if next_url and "Paystack_start" in next_url and "spv" not in next_url:
        import re as regex
        m = regex.search(r'subject=([^&]+)', next_url)
        subj = m.group(1) if m else "cultural_fire"
        next_url = url_for("auth_bp.register_decision", subject=subj)

    from app.sace_activity import resolve_response
    activity_response = resolve_response(next_url, request.values.get('subject'))
    if activity_response is not None:
        resp = activity_response
    elif next_url and _is_safe_url(next_url) and urlparse(next_url).path != "/sace/provisioning":
        if rcm_next:current_app.logger.info('RCM shared Sign In succeeded; continuation=%s',rcm_next)
        resp = redirect(next_url)
    else:
        resp = redirect(url_for("auth_bp.bridge_dashboard"))

    if not remember_flag:
        try:
            resp.delete_cookie("remember_token")
        except Exception:
            pass
    return resp


@auth_bp.route("/logout", methods=["GET", "POST"])
def logout():
    departing_uid = getattr(current_user, "id", None) if getattr(current_user, "is_authenticated", False) else None
    try:
        from app.admin.security_audit import EVENT_AUTH_LOGOUT, mark_security_event
        from app.admin.user_activity_notifications import is_authorised_platform_admin
        mark_security_event(
            EVENT_AUTH_LOGOUT,
            auth_outcome="allowed",
            programme="auth",
            verified_admin=is_authorised_platform_admin(),
            user_id=int(departing_uid) if departing_uid is not None else None,
            summary="User signed out",
        )
    except Exception:
        pass
    logout_user()      # clears Flask-Login session + remember data
    session.clear()    # wipe our own keys

    # Extra-safe: explicitly delete remember cookie if set
    resp = redirect(url_for("public_bp.welcome"))
    try:
        resp.delete_cookie("remember_token")
    except Exception:
        pass
    resp.headers["Cache-Control"] = "private, no-store, no-cache, must-revalidate, max-age=0"
    resp.headers["Pragma"] = "no-cache"
    resp.headers["Expires"] = "0"
    resp.vary.add("Cookie")

    #flash("Logged out.", "info")
    return resp

@auth_bp.route("/admin/select_subject", methods=["GET", "POST"])
@login_required
def select_subject():
    if not current_user.has_role('admin'):
        flash("Access denied", "danger")
        return redirect(url_for("public_bp.welcome"))

    available_subjects = [
        ("billing", "Billing"),
        ("reading", "Reading"),
        ("home", "Math (HOME)"),
        ("loss", "Loss Counselling")
    ]

    if request.method == "POST":
        chosen_subject = request.form.get("subject")
        if chosen_subject:
            session["subject"] = chosen_subject

            # ✅ Call the helper to get the dashboard endpoint
            endpoint = get_dashboard_route("admin", chosen_subject)
            print(f"[DEBUG] Admin selected → subject='{chosen_subject}', endpoint='{endpoint}'")

            if endpoint:
                return redirect(url_for(endpoint))
            else:
                flash("No dashboard available for this selection.", "warning")
                return redirect(url_for("public_bp.welcome"))

        flash("Please select a subject.", "warning")

    return render_template("auth/select_subject.html", subjects=available_subjects)

# add this near the top of the file after auth_bp = Blueprint(...)

@auth_bp.route("/dev-login/reading/admin")
def dev_login_reading_admin():
    if not current_app.debug: abort(404)
    session.update({"email": "san@gmail.com", "role": "admin", "subject": "reading", "is_admin": True})
    ep, p = get_dashboard_route("admin", subject="reading", with_params=True)
    return redirect(url_for(ep, **(p or {})))

@auth_bp.route("/admin/login")
def admin_login_shortcut():
    admin_email = current_app.config.get("DEFAULT_LOGIN_EMAIL", "san@gmail.com")
    return redirect(url_for("auth_bp.login", email=admin_email))

@auth_bp.route("/dashboard")
@login_required
def bridge_dashboard():
    # One authenticated Bridge entry for ordinary users and platform admins.
    # Activity-specific routing remains enforced by the canonical Bridge.
    return redirect(url_for("bridge_bp.bridge"))

@login_required
@auth_bp.route("/dashboard/learn/<subject>", methods=["GET"])
def learner_subject_dashboard(subject):
    subj_key = (subject or "").strip().lower()
    if subj_key == "retire":
        return redirect(url_for("retire_bp.entry"))
    if subj_key == "billing":
        return redirect(url_for("billing_bp.learner_dashboard"))
    if subj_key == "mechanic":
        return redirect(url_for("mechanic_bp.mechanic_dashboard"))
    if subj_key in {"sace", "sace_hub", "sace_endorsement"}:
        return redirect(url_for("auth_bp.dashboard_info", subject=subj_key))

    row = db.session.execute(
        text("""
            SELECT id,
                   COALESCE(slug, name) AS slug,
                   COALESCE(name, slug) AS name,
                   bypass_dashboard_endpoint,
                   start_endpoint
              FROM auth_subject
             WHERE LOWER(COALESCE(slug, name)) = :s
             LIMIT 1
        """),
        {"s": subj_key},
    ).mappings().first()

    if not row:
        return render_template("errors/not_found.html"), 404

    # Direct bypass (no "Press Next" screen)
    if row.get("bypass_dashboard_endpoint"):
        return redirect(url_for(row["bypass_dashboard_endpoint"]))

    slug = ((row.get("slug") or "")).strip().lower()



    # -------------------------------------------------
    # Determine start URL for generic "Press Next" screen
    # -------------------------------------------------
    if slug in ('hiq', 'healthcore'):
        start_url = url_for("healthcore_bp.healthcore_dashboard")
    elif row.get("start_endpoint"):
        try:
            start_url = url_for(row["start_endpoint"])
        except BuildError:
            start_url = url_for("auth_bp.bridge_dashboard")
    else:
        try:
            start_url = url_for(f"{slug}_bp.subject_home")
        except BuildError:
            start_url = url_for("auth_bp.bridge_dashboard")

    just_paid = bool(session.pop("just_paid", False))

    uid = getattr(current_user, 'id', None)
    if uid:
        enr = db.session.execute(
            text("SELECT status FROM user_enrollment WHERE user_id = :uid AND subject_id = :sid AND status = 'completed' LIMIT 1"),
            {"uid": uid, "sid": row["id"]}
        ).fetchone()
        if enr:
            return redirect(start_url)

    return render_template(
        "auth/learner_subject_dashboard.html",
        subject=row,
        start_url=start_url,
        just_paid=just_paid,
        color_bar="bg-indigo-600",
    )

@auth_bp.route("/dashboard/info/<subject>", methods=["GET"])
def dashboard_info(subject: str):
    if subject.strip().lower()=='retire':
        return redirect(url_for('retire_bp.entry') if current_user.is_authenticated else url_for('auth_bp.login',next=url_for('retire_bp.entry')))
    from app.sace_activity import explicit_activity, resolve_response
    activity = explicit_activity(subject=subject.strip().lower())
    if activity:
        if not current_user.is_authenticated:
            return redirect(url_for('auth_bp.login', next=activity.entry()))
        return resolve_response(subject=subject.strip().lower())
    # Endorsement authority is checked by SACE, independently of commerce.
    if subject.strip().lower() in {"sace", "sace_hub", "sace_endorsement"}:
        endpoint = ("sace_bp.claim_code" if session.get("pending_sace_code")
                    and session.get("sace_evaluator_pledged") else "sace_bp.dashboard")
        return redirect(url_for(endpoint))

    email = session.get("email")
    if not email:
        return redirect(url_for("auth_bp.login"))

    from app.models.auth import User
    user = db.session.scalar(db.text('SELECT id FROM "user" WHERE lower(email) = :e'), {"e": email.lower()})
    if not user:
        return redirect(url_for("auth_bp.login"))

    row = db.session.execute(
        db.text("SELECT id, slug, name, program_type, commercial_mode, billing_scope FROM auth_subject WHERE slug = :slug AND is_active = 1"),
        {"slug": subject.strip().lower()}
    ).fetchone()
    
    if not row:
        abort(404)

    # Check if they already have an enrollment
    ue_status = db.session.scalar(
        db.text("SELECT status FROM user_enrollment WHERE user_id = :uid AND subject_id = :sid AND status != 'archived' LIMIT 1"),
        {"uid": user, "sid": row.id}
    )

    is_active = ue_status in ("active", "expired", "completed", "paid", "started", "enrolled", "teacher")
    if not is_active and getattr(row, 'billing_scope', 'user') == 'organization' and ue_status == 'pending':
        is_active = True

    if is_active:
        if row.slug == 'practice_crm':
            return redirect(url_for("practice_crm_bp.pipeline"))
        flash(f"Welcome back to {row.name}!", "success")
        return redirect(url_for("auth_bp.learner_subject_dashboard", subject=row.slug))
        
    # SPECIAL: Practice CRM staff might not have a formal enrollment, but they have a CrmPracticeUser row
    if row.slug == 'practice_crm':
        from app.models.practice_crm import CrmPracticeUser
        pu = CrmPracticeUser.query.filter_by(user_id=user, status='active').first()
        if pu:
            return redirect(url_for("practice_crm_bp.pipeline"))

    # Auto-enroll if the subject is free
    if row.program_type == 'free' or row.commercial_mode == 'free':
        from app.services.enrollment import _ensure_enrollment_row
        from app.auth.pricing_helpers import mark_loss_enrollment_free
        eid = _ensure_enrollment_row(user_id=user, subject_slug=row.slug)
        mark_loss_enrollment_free(eid)
        flash(f"You have successfully enrolled in {row.name}!", "success")
        return redirect(url_for("auth_bp.bridge_dashboard"))

    # For paid subjects, send them to the register/payment flow
    flash(f"Please complete registration or payment to unlock {row.name}.", "info")
    return redirect(url_for("auth_bp.register_decision", subject=row.slug))

@auth_bp.route("/dev-login")
def dev_login():
    if not current_app.debug:
        abort(404)

    email   = (request.args.get("email") or "dev@example.com").strip().lower()
    name    = (request.args.get("name")  or email.split("@")[0].title())
    role_in = (request.args.get("role")  or "admin").strip().lower()  # default to admin for dev
    subject = (request.args.get("subject") or "").strip().lower()
    try:
        uid = int(request.args.get("user_id") or 1)
    except ValueError:
        uid = 1

    # derive subject like "reading_admin" -> "reading"
    if not subject and "_" in role_in:
        subject = role_in.split("_", 1)[0]

    # compute is_admin: from role OR from DB allowlist
    is_admin = role_in == "admin" or role_in.endswith("_admin")
    if not is_admin and email:
        try:
            with db.engine.begin() as conn:
                ok = conn.execute(
                    text("SELECT 1 FROM auth_approved_admin WHERE lower(email)=lower(:e) LIMIT 1"),
                    {"e": email}
                ).scalar()
                is_admin = bool(ok)
        except Exception as ex:
            current_app.logger.warning("DEV-LOGIN allowlist check failed: %r", ex)

    role = "admin" if is_admin else ("learner" if role_in in {"learner","reading_learner","loss_learner"} else role_in)

    set_identity(session,
        uid=uid, name=name, email=email, role=role, subject=subject, is_admin=is_admin
    )

    # Land somewhere sensible
    return redirect(url_for("admin_bp.bridge_dashboard" if is_admin else "auth_bp.bridge_dashboard"))

@auth_bp.route("/whoami")
def whoami():
    keys = ["user_id","user_name","user_email","email","role","user_role","subject","is_admin"]
    return {k: session.get(k) for k in keys}

@auth_bp.route("/dev/elevate")
def dev_elevate():
    if not current_app.debug:
        abort(404)
    session["role"] = "admin"
    session["user_role"] = "admin"
    session["is_admin"] = True
    session.setdefault("user_email", session.get("email","dev@example.com"))
    return redirect(url_for("admin_bp.bridge_dashboard"))

def _is_safe_url(target: str) -> bool:
    if not target:
        return False
    ref = urlparse(request.host_url)
    test = urlparse(urljoin(request.host_url, target))
    return (test.scheme in ("http", "https")) and (ref.netloc == test.netloc)

def is_global_admin(email: str) -> bool:
    if not email:
        return False
    row = db.session.execute(text("""
        # NEW (use view that always has 'active')
        SELECT 1
        FROM approved_admins
        WHERE lower(email)=lower(:e)
        AND active=1
        LIMIT 1

    """), {"e": email}).fetchone()
    return row is not None

def _resolve_dashboard(is_admin: bool, subject: str | None):
    """
    Decide where to send the user after dev-login.
    Tries endpoints in order; falls back to welcome if missing.
    """
    subject = (subject or "").lower()

    # Admin first
    if is_admin:
        for ep in ("admin_bp.dashboard", "admin_bp.bridge", "admin_bp.index"):
            try:
                url_for(ep)
                return ep, {}
            except Exception:
                pass

    # Subject-specific (learner/editor etc.)
    subject_targets = {
        "loss":    [("loss_bp.result_dashboard", {}),
                    ("loss_bp.course_start", {})],
        "reading": [("reading_bp.dashboard", {}),
                    ("reading_bp.admin_dashboard", {}),
                    ("reading_bp.index", {})],
        "billing": [("admin_bp.billing_dashboard", {}),
                    ("admin_bp.dashboard", {})],
        "home":    [("public_bp.dashboard", {}),
                    ("public_bp.welcome", {})],
    }
    for ep, params in subject_targets.get(subject, []):
        # Admin first (unchanged)
        # ...
        # Subject-agnostic bridge next
        try:
            url_for("auth_bp.bridge_dashboard", role="learner")
            return "auth_bp.bridge_dashboard", {"role": "learner"}
        except Exception:
            pass
        return "public_bp.welcome", {}

def redirect_to_first(*endpoints):
    """Redirect to the first endpoint that exists. Logs what it picked."""
    for ep in endpoints:
        try:
            return redirect(url_for(ep))
        except Exception:
            continue
    current_app.logger.warning("No admin dashboard endpoint found; falling back to public welcome")
    return redirect(url_for("public_bp.welcome"))

def _is_valid_password(pw: str) -> bool:
    return bool(pw and len(pw) >= 3)

def _safe_next():
    return request.args.get("next") or request.referrer or "/"

@auth_bp.route("/forgot", methods=["GET", "POST"], endpoint="forgot")
def forgot():
    if request.method != "POST":
        return render_template("auth/forgot.html")
    from app.auth.password_reset_security import (
        GENERIC_MESSAGE, URL_TOKEN_MARKER, ResetRequestError, reserve_request, start_delivery)
    from flask import make_response
    try:
        # All submissions count, including unknown, malformed or cooling-down accounts.
        reserve_request()
        email = (request.form.get("email") or "").strip().lower()
        reset_url_pattern = url_for('auth_bp.reset', token=URL_TOKEN_MARKER, _external=True)
        start_delivery(email, reset_url_pattern)
    except ResetRequestError as exc:
        if exc.status == 429:
            response = make_response(GENERIC_MESSAGE, 429)
            response.mimetype = 'text/plain'
            response.headers['Retry-After'] = str(exc.retry_after)
            response.headers['Cache-Control'] = 'no-store'
            return response
        # Missing IP/configuration is also a generic response and never sends.
    except Exception as exc:
        current_app.logger.error('Password reset request unavailable (%s)', type(exc).__name__)
    flash(GENERIC_MESSAGE, "info")
    response = redirect(url_for("auth_bp.login"))
    response.headers['Cache-Control'] = 'no-store'
    return response

@auth_bp.route("/reset/<token>", methods=["GET", "POST"], endpoint="reset")
def reset(token):
    user_id = load_reset_token(token)
    if not user_id:
        flash("Reset link is invalid or expired.", "danger")
        return redirect(url_for("auth_bp.forgot"))

    user = User.query.get(user_id)
    if not user:
        flash("Account not found.", "danger")
        return redirect(url_for("auth_bp.forgot"))

    if request.method == "POST":
        pw = request.form.get("password") or ""
        if len(pw) < 8:
            flash("Password must be at least 8 characters.", "warning")
            return render_template("auth/reset.html")
        user.set_password(pw)
        db.session.commit()
        flash("Password updated. Please sign in.", "success")
        return redirect(url_for("auth_bp.login"))
    return render_template("auth/reset.html")

@auth_bp.get("/debug/mailconfig")
def debug_mailconfig():
    from flask import current_app as app, jsonify
    cfg = {k: app.config.get(k) for k in (
        "MAIL_SERVER","MAIL_PORT","MAIL_USE_TLS","MAIL_USE_SSL",
        "MAIL_USERNAME","MAIL_DEFAULT_SENDER"
    )}
    cfg["MAIL_PASSWORD_SET"] = bool(app.config.get("MAIL_PASSWORD"))
    return jsonify(cfg), 200

def _build_enrol_decision(user, subject_slug, subject_name):
    """
    Returns a tiny object/dict with .case, .subject_slug, .subject_name, .completed_at (optional).
    Cases: 'already_active' | 'closed' | 'other_subjects' | 'payment_pending' | None
    """
    from types import SimpleNamespace
    D = SimpleNamespace(case=None, subject_slug=subject_slug, subject_name=subject_name, completed_at=None)

    # adapt these imports/attributes to your models
    from app.models import UserEnrollment

    if not user:
        return D  # no decision needed

    # enrollment for this subject?
    q = UserEnrollment.query.filter_by(user_id=user.id)
    # use whichever field identifies the subject
    if hasattr(UserEnrollment, "subject_slug"):
        q_subj = q.filter_by(subject_slug=subject_slug)
    elif hasattr(UserEnrollment, "program"):
        q_subj = q.filter_by(program=subject_slug)
    else:
        q_subj = q  # last resort

    row = q_subj.first()

    if row:
        status = getattr(row, "status", None)
        payment_pending = getattr(row, "payment_pending", False)
        completed = getattr(row, "completed", False)

        if payment_pending:
            D.case = "payment_pending"
            return D

        if status == "active" or (completed in (False, 0) and status not in ("closed", "completed")):
            D.case = "already_active"
            return D

        if status in ("closed", "completed") or completed in (True, 1):
            D.case = "closed"
            # optional: supply a date if you have it
            D.completed_at = getattr(row, "updated_at", None) or getattr(row, "created_at", None)
            return D

    # user exists, but no enrollment for this subject → offer enrol
    # (only if user has other enrollments)
    other = q.first()
    if other:
        D.case = "other_subjects"

    return D

@auth_bp.route("/reenrol", methods=["POST"])
def reenrol_existing_user():
    subject = (request.form.get("subject") or "").strip().lower()
    email   = (request.form.get("email") or "").strip().lower()
    role    = (request.form.get("role") or "user").strip().lower()
    if not subject or not email:
        abort(400, "subject and email required")
    user = User.query.filter_by(email=email).first()
    if not user:
        flash("Account not found for that email. Please register.", "warning")
        return redirect(url_for("auth_bp.register", subject=subject, role=role, email=email))
    
    # get the actual user instance for this email (oldest row)
    u = User.query.filter(
            db.func.lower(User.email) == email.lower()
        ).order_by(User.id.asc()).first()

    if u:
        clear_auth_session_privileges(session)
        login_user(u, remember=True)          # <-- pass the instance
        is_admin_global = check_admin(u.email)
        session["is_authenticated"] = True
        session["user_id"]   = int(u.id)
        session["email"]     = (u.email or "").lower()
        session["is_admin"]  = bool(is_admin_global)
        session["role"]      = "admin" if is_admin_global else "user"
        session["user_name"] = u.name or session["email"].split("@", 1)[0]

    sid = subject_id_from_slug(subject)
    if sid:
        ensure_pending_enrollment(user_id=user.id, subject_id=sid, program=subject)
    if subject == "loss":
        return redirect(url_for("loss_bp.about"))
    if subject == "reading":
        return redirect(url_for("reading_bp.about"))
    return redirect(url_for("public_bp.welcome"))

@auth_bp.route("/enrollment/restart/<int:subject_id>", methods=["POST"])
@login_required
def restart_enrollment(subject_id):
    from app.auth.helpers import archive_enrollment, subject_slug_from_id
    archive_enrollment(current_user.id, subject_id)
    flash("Previous enrollment archived. You can start fresh now.", "info")
    slug = subject_slug_from_id(subject_id) or "loss"
    # Send them back to register (or subject’s about) to begin fresh
    return redirect(url_for("auth_bp.register", subject=slug, role="user"))

EMAIL_RX = re.compile(r"^[^@\s]+@[^@\s]+\.[^@\s]+$")

def normalize_email(s: str) -> str:
    return (s or "").strip().lower()

def htmx_redirect(to_url: str):
    """Return an HTMX-friendly redirect (HX-Redirect) and also works in plain browser."""
    resp = make_response("", 204)
    resp.headers["HX-Redirect"] = to_url
    return resp

def decide(email: str, subject_slug: str):
    """Return a dict describing what we should do for this email+subject."""
    ctx = {"status": "ok", "message": "", "action": "create"}

    if not EMAIL_RX.match(email):
        return {"status": "error", "message": "Please enter a valid email address.", "action": None}

    user = db.session.scalar(select(User).where(User.email == email))
    subject = db.session.scalar(select(AuthSubject).where((AuthSubject.slug == subject_slug) | (AuthSubject.name == subject_slug)))

    if not subject:
        return {"status": "error", "message": "Subject not found.", "action": None}

    if user:
        if getattr(user, "active", 1) == 0:
            return {"status": "warn", "message": "This account is inactive. Please contact support.", "action": None}

        # Check enrollment state
        ae = db.session.scalar(
            select(UserEnrollment)
            .where(UserEnrollment.user_id == user.id, UserEnrollment.subject_id == subject.id)
            .limit(1)
        )
        if ae:
            # already has an enrollment… choose where to send them
            return {"status": "ok", "message": "You’re already enrolled. We’ll take you to your dashboard.", "action": "resume"}

        # no enrollment yet -> ask for password to link to existing account
        return {"status": "ok", "message": "Account exists. Enter password to continue.", "action": "login"}

    # New user path
    return {"status": "ok", "message": "We’ll create your account and enroll you.", "action": "create"}

@auth_bp.post("/register/decision-preview")
def register_decision_preview():
    email = normalize_email(request.form.get("email"))
    subject = (request.form.get("subject") or "loss").strip().lower()
    role = (request.form.get("role") or "user").strip().lower()

    ctx = decide(email, subject)
    # Important: return HTML (200), not 204
    return render_template("auth/_decision_preview.html", ctx=ctx, subject=subject, role=role), 200

@auth_bp.post("/register/confirm")
def register_confirm():
    action = (request.form.get("action") or "").strip()
    role   = (request.form.get("role") or "").strip().lower()   # <-- per-role from the form
    ctx    = session.get("reg_ctx") or {}
    cemail = ctx.get("keep_email") or _canon_email_py(ctx.get("email",""))

    if action != "archive_only" or not role:
        flash("No action taken.", "info")
        return redirect(url_for("auth_bp.register_decision"), code=303)

    # Keep the lowest-id row active for this (email, role); others inactive.
    sql = f"""
    WITH dup AS (
      SELECT u.id, ROW_NUMBER() OVER (ORDER BY u.id) AS rn
      FROM "user" u
      WHERE ({EMAIL_CANON_SQL}) = :cemail
        AND lower(u.role) = :role
    )
    UPDATE "user"
    SET is_active = CASE WHEN id = (SELECT id FROM dup WHERE rn=1) THEN 1 ELSE 0 END
    WHERE id IN (SELECT id FROM dup);
    """
    db.session.execute(text(sql), {"cemail": cemail, "role": role})
    db.session.commit()

    flash(f"Consolidated duplicates for role '{role}'.", "success")
    return redirect(url_for("auth_bp.register_decision", just_archived=1), code=303)

@auth_bp.get("/api/countries")
def api_countries():
    q = (request.args.get("q") or "").strip()
    return jsonify(search_countries(q, limit=20))

@auth_bp.get("/api/price/<subject>/<country>")
def api_price_for_country(subject, country):
    from app.models.auth import AuthSubject
    from app.extensions import db
    from app.payments.pricing import price_for_country, price_cents_for, currency_for_country_code
    
    subj_id = db.session.execute(db.select(AuthSubject.id).filter_by(slug=subject)).scalar_one_or_none()
    if not subj_id:
        return jsonify({"error": "Subject not found"}), 404

    # Try parity pricing first (subject_country_price)
    local_cents, zar_cents, currency = price_for_country(subj_id, country)
    
    amount_cents = local_cents

    if amount_cents is None or amount_cents == 0:
        return jsonify({"error": "Price not found"}), 404
        
    amount = amount_cents / 100.0
    display_price = f"R {amount:,.2f}" if currency == "ZAR" else f"{currency} {amount:,.2f}"
    
    from app.enrollment.logic import get_quote_for_subject_country
    row = get_quote_for_subject_country(subj_id, country)
    price_id = row.id if row else None
    is_discount = getattr(row, 'is_discount', False) if row else False

    return jsonify({
        "country": country,
        "currency": currency,
        "amount": amount_cents,
        "amount_cents": amount_cents,
        "zar_amount_cents": zar_cents,
        "display_price": display_price,
        "price_id": price_id,
        "is_discount": is_discount
    })

def consolidate_duplicates_silently(cemail: str):
    """Keep lowest-id per role for this canonical email. Move UE rows, deactivate losers."""
    # 0) fresh temps
    db.session.execute(text("DROP TABLE IF EXISTS tmp_cand"))
    db.session.execute(text("DROP TABLE IF EXISTS tmp_keepers"))
    db.session.execute(text("DROP TABLE IF EXISTS tmp_losers"))

    # 1) candidates for this canonical email
    db.session.execute(text(f"""
        CREATE TEMP TABLE tmp_cand AS
        SELECT u.id AS id, lower(u.role) AS role
        FROM "user" u
        WHERE ({EMAIL_CANON_SQL}) = :cemail
    """), {"cemail": cemail})

    # 2) survivor (lowest id) per role
    db.session.execute(text("""
        CREATE TEMP TABLE tmp_keepers AS
        SELECT role, MIN(id) AS survivor_id
        FROM tmp_cand
        GROUP BY role
    """))

    # 3) losers (others in that role)
    db.session.execute(text("""
        CREATE TEMP TABLE tmp_losers AS
        SELECT c.id AS loser_id, c.role, k.survivor_id
        FROM tmp_cand c
        JOIN tmp_keepers k ON k.role = c.role
        WHERE c.id <> k.survivor_id
    """))

    # 4) move non-colliding enrollments loser -> survivor
    db.session.execute(text("""
        UPDATE user_enrollment
        SET user_id = (
          SELECT survivor_id FROM tmp_losers
          WHERE loser_id = user_enrollment.user_id
        )
        WHERE user_id IN (SELECT loser_id FROM tmp_losers)
          AND NOT EXISTS (
            SELECT 1 FROM user_enrollment ue2
            WHERE ue2.user_id = (
                SELECT survivor_id FROM tmp_losers
                WHERE loser_id = user_enrollment.user_id
            )
            AND ue2.subject_id = user_enrollment.subject_id
          )
    """))

    # 5) delete duplicate enrollments remaining on losers
    db.session.execute(text("""
        DELETE FROM user_enrollment
        WHERE user_id IN (SELECT loser_id FROM tmp_losers)
          AND EXISTS (
            SELECT 1 FROM user_enrollment ue2
            WHERE ue2.user_id = (
                SELECT survivor_id FROM tmp_losers
                WHERE loser_id = user_enrollment.user_id
            )
            AND ue2.subject_id = user_enrollment.subject_id
          )
    """))

    # 6) deactivate losers; ensure survivors active
    db.session.execute(text("""UPDATE "user" SET is_active = 0
                               WHERE id IN (SELECT loser_id FROM tmp_losers)"""))
    db.session.execute(text("""UPDATE "user" SET is_active = 1
                               WHERE id IN (SELECT survivor_id FROM tmp_keepers)"""))

    # 7) (optional) clean up
    db.session.execute(text("DROP TABLE IF EXISTS tmp_losers"))
    db.session.execute(text("DROP TABLE IF EXISTS tmp_keepers"))
    db.session.execute(text("DROP TABLE IF EXISTS tmp_cand"))

    db.session.commit()

def hash_password(password):
    return generate_password_hash(password)

def _canon_email_py(e: str) -> str:
    e = (e or "").strip().lower()
    if "@" not in e:
        return e
    local, domain = e.split("@", 1)
    local = local.split("+", 1)[0]
    return f"{local}@{domain}"

EMAIL_CANON_SQL = """
CASE
  WHEN instr(lower(trim(u.email)),'@') > 0 THEN
    CASE
      WHEN instr(substr(lower(trim(u.email)),1,instr(lower(trim(u.email)),'@')-1), '+') > 0
        THEN substr(lower(trim(u.email)),1, instr(lower(trim(u.email)),'+')-1)
      ELSE substr(lower(trim(u.email)),1, instr(lower(trim(u.email)),'@')-1)
    END || '@' || substr(lower(trim(u.email)), instr(lower(trim(u.email)),'@')+1)
  ELSE lower(trim(u.email))
END
"""


def _save_reg_ctx(role, subject, email, full_name, next_url, country_code=None):
    """
    Store in-progress registration data in session so later
    steps (register_decision, payment, finalization) can read it.
    We're going to extend this to include password_hash safely.
    """
    session["reg_ctx"] = {
        "role": role,
        "subject": subject,
        "email": email,
        "full_name": full_name,
        "next_url": next_url,
        "country_code": country_code,
    }


def _finalize_user_after_payment():
    """
    Call this right after payment success, *before* redirecting to dashboard.
    Returns the created-or-existing user object.
    """

    reg_ctx = session.get("reg_ctx", {}) or {}

    # 1) Inputs: add fallbacks; never raise
    email_norm   = (reg_ctx.get("email") or reg_ctx.get("email_lower")
                    or session.get("pending_email")
                    or request.args.get("email", "")
                ).strip().lower()
    full_name    = (reg_ctx.get("full_name") or "").strip()
    
    #subject_slug = (reg_ctx.get("subject") or session.get("pending_subject") or "loss").strip().lower()

    subject_slug = (
        reg_ctx.get("subject")
        or session.get("pending_subject")
        or request.args.get("subject")
        or ""
    ).strip().lower()

    if not subject_slug:
        current_app.logger.error(
            "[finalize_user_after_payment] Missing subject_slug"
        )
        return None, next_url
    
    staged_hash  = reg_ctx.get("password_hash") or generate_password_hash("PLEASE_RESET_PASSWORD")
    next_url     = reg_ctx.get("next_url") or "/"
    if not email_norm:
        current_app.logger.error("[finalize_user_after_payment] no email available after return")
        return None, next_url  # caller will show a gentle error

    # 2) Create-or-get user; only set password_hash if creating
    user = User.query.filter_by(email=email_norm).first()
    created_new_user = False
    if not user:
        user = User(email=email_norm, name=(full_name or email_norm.split("@", 1)[0]))
        user.password_hash = staged_hash
        if hasattr(user, "password"):
            try: setattr(user, "password", None)
            except Exception: pass
        db.session.add(user); db.session.flush()
        created_new_user = True

    # 3) Promote enrollment to active WITHOUT started_at column
    sid = db.session.execute(sa_text(
        "SELECT id FROM auth_subject WHERE slug=:s OR name=:s LIMIT 1"
    ), {"s": subject_slug}).scalar()
    prior_enr_status = None
    if sid:
        prior_enr_status = db.session.execute(
            sa_text("SELECT status FROM user_enrollment WHERE user_id=:uid AND subject_id=:sid LIMIT 1"),
            {"uid": user.id, "sid": int(sid)},
        ).scalar()
        db.session.execute(sa_text("""
            INSERT INTO user_enrollment (user_id, subject_id, status)
            VALUES (:uid, :sid, 'active')
            ON CONFLICT(user_id, subject_id) DO UPDATE SET status='active'
        """), {"uid": user.id, "sid": int(sid)})

    db.session.commit()

    # Global AIT administrator activity notifications (fail-safe)
    try:
        from app.admin.user_activity_notifications import (
            record_programme_enrolment,
            record_user_registration,
        )
        reg_cc = (
            (reg_ctx.get("country_code") or "").strip().upper()
            or ((reg_ctx.get("quote") or {}).get("country_code") or "").strip().upper()
            or None
        )
        if created_new_user:
            record_user_registration(
                int(user.id),
                user_name=user.name,
                country_code=reg_cc,
                programme_slug=subject_slug,
                session=db.session,
            )
        if sid and (prior_enr_status or "").lower() not in ("active", "paid"):
            record_programme_enrolment(
                int(user.id),
                programme_slug=subject_slug,
                subject_id=int(sid),
                country_code=reg_cc,
                session=db.session,
            )
    except Exception:
        pass


    # Log them in and hydrate session, like login() does
    login_user(user, remember=True, fresh=True)

    # purge then repopulate session keys exactly the same shape as login() builds
    clear_auth_session_privileges(session)

    session["is_authenticated"] = True
    session["email"] = email_norm
    session["user_id"] = int(user.id)
    session["user_name"] = full_name if full_name else email_norm.split("@", 1)[0]

    # at signup they're just a learner
    session["is_admin"] = False
    session["admin_subjects"] = []

    # enrolled_subjects snapshot: just this subject for now
    session["enrolled_subjects"] = [subject_slug]
    session["subjects_access"] = {subject_slug: "enrolled"}

    session["role"] = "user"

    return user, next_url

def _compute_subject_start_url(slug: str) -> str:
    """
    Given a subject slug like "loss" or "reading",
    return the URL the first Start button should go to.

    This lets each subject own its own onboarding flow without
    hardcoding if/elif inside the view.
    """

    slug = (slug or "").strip().lower()

    # per-subject start endpoint priority:
    # - list of endpoint names we try in order
    # - first one that exists wins
    SUBJECT_START_ENDPOINTS = {
        # Loss: first go to the subject_home ("Getting ready for the assessment")
        "loss": [
            "loss_bp.subject_home",
        ],

        # Reading: try custom preflight first, fall back to subject_home
        "reading": [
            "reading_bp.preflight_reading",
            "reading_bp.subject_home",
        ],
        
        "home": [
            "home_bp.learner_dashboard",
        ],

        # you can add more subjects here later, eg:
        # "math": [
        #     "math_bp.subject_welcome",
        #     "math_bp.subject_home",
        # ],
    }

    # default generic guess if not in SUBJECT_START_ENDPOINTS:
    # we assume each subject has its own blueprint named "<slug>_bp"
    # and that blueprint exposes .subject_home
    if slug not in SUBJECT_START_ENDPOINTS:
        SUBJECT_START_ENDPOINTS[slug] = [f"{slug}_bp.subject_home"]

    # try each candidate endpoint until one resolves
    for endpoint_name in SUBJECT_START_ENDPOINTS[slug]:
        try:
            return url_for(endpoint_name)
        except BuildError as ex:
            current_app.logger.debug(
                f"_compute_subject_start_url: endpoint {endpoint_name} not available for {slug}: {ex}"
            )
            continue

    # final safe fallback
    return url_for("auth_bp.bridge_dashboard")

def fetch_subject_price(subject_slug: str, role: str = "user"):
    """Legacy tuple contract; roles retain entitlements, not separate country money."""
    from app.payments.country_prices import subject_country_quote, PricingError
    try:
        quote=subject_country_quote(subject_slug)
    except PricingError:
        return None,None
    return quote['local_amount_cents'],quote['local_currency']


def _resolve_subject_from_request() -> tuple[int, str]:
    """
    Resolve (subject_id, subject_slug) from:
    - ?subject / form["subject"]
    - ?subject_id / form["subject_id"]
    - reg_ctx["subject"]
    """
    reg_ctx = session.get("reg_ctx") or {}

    slug = (
        (request.values.get("subject") or request.args.get("subject") or "") or
        (reg_ctx.get("subject") or "")
    ).strip().lower()

    sid = request.values.get("subject_id", type=int) or request.args.get("subject_id", type=int)

    # slug only → look up id
    if slug and not sid:
        row = db.session.execute(
            sa_text("SELECT id FROM auth_subject WHERE slug = :s"),
            {"s": slug},
        ).first()
        if row:
            sid = int(row.id)

    # id only → look up slug
    if sid and not slug:
        row = db.session.execute(
            sa_text("SELECT slug FROM auth_subject WHERE id = :sid"),
            {"sid": sid},
        ).first()
        if row:
            slug = row.slug

    if not sid or not slug:
        abort(400, "Missing subject")

    # keep it in reg_ctx for later steps
    reg_ctx["subject"] = slug
    session["reg_ctx"] = reg_ctx
    session.modified = True

    return sid, slug

@auth_bp.route("/api/invite/log", methods=["POST"])
@login_required
def log_invite():
    from app.models.auth import InviteLog
    data = request.get_json() or {}
    phone = data.get("phone")
    program = data.get("program")
    invite_type = data.get("type", "generic")
    
    if phone and program:
        log_entry = InviteLog(
            sender_id=current_user.id,
            recipient_phone=phone,
            program_slug=program,
            invite_type=invite_type
        )
        db.session.add(log_entry)
        db.session.commit()
        return {"status": "ok", "message": "Logged"}
    
    return {"status": "error", "message": "Missing phone or program"}, 400


@auth_bp.route("/franchise/dashboard")
@login_required
def franchise_dashboard():
    from app.models.auth import FranchiseLicense
    # Get all licenses for this facilitator
    licenses = FranchiseLicense.query.filter_by(user_id=current_user.id).all()
    return render_template("auth/franchise_dashboard.html", licenses=licenses)

@auth_bp.route("/franchise/register_students", methods=["POST"])
@login_required
def franchise_register_students():
    from app.models.auth import FranchiseLicense, User, UserEnrollment
    from werkzeug.security import generate_password_hash
    
    license_id = request.form.get("license_id")
    emails_raw = request.form.get("emails")
    
    franchise = FranchiseLicense.query.filter_by(id=license_id, user_id=current_user.id).first()
    if not franchise:
        flash("Invalid license.", "danger")
        return redirect(url_for("auth_bp.franchise_dashboard"))
        
    # parse emails
    import re
    email_list = [e.strip().lower() for e in re.split(r'[,;\s\n]+', emails_raw) if e.strip()]
    email_list = list(set(email_list)) # remove duplicates
    
    if not email_list:
        flash("No valid emails provided.", "warning")
        return redirect(url_for("auth_bp.franchise_dashboard"))
        
    remaining = franchise.total_seats - franchise.used_seats
    if len(email_list) > remaining:
        flash(f"You only have {remaining} seats left, but you tried to add {len(email_list)} students. Please reduce the list.", "danger")
        return redirect(url_for("auth_bp.franchise_dashboard"))
        
    registered_count = 0
    for email in email_list:
        # Check if user exists
        student = User.query.filter(db.func.lower(User.email) == email).first()
        if not student:
            # Create the student account with a default password
            # In a production environment, this would trigger a password reset email
            default_pw = generate_password_hash("Student2026!")
            student = User(email=email, name=email.split('@')[0], password_hash=default_pw, is_active=1)
            db.session.add(student)
            db.session.flush() # get ID
            
        # Check if they are already enrolled
        existing_enrollment = UserEnrollment.query.filter_by(user_id=student.id, subject_id=franchise.subject_id).first()
        if not existing_enrollment:
            enrollment = UserEnrollment(user_id=student.id, subject_id=franchise.subject_id, status='active')
            db.session.add(enrollment)
            franchise.used_seats += 1
            registered_count += 1
            
    db.session.commit()
    flash(f"Successfully registered and granted access to {registered_count} students!", "success")
    return redirect(url_for("auth_bp.franchise_dashboard"))


@auth_bp.get('/sace/activities')
@login_required
def choose_sace_activity():
    from app.sace_activity import activities, choose
    authorised = [activity for activity in activities() if activity.has_authority()]
    if not authorised:
        abort(403)
    return choose(authorised)
