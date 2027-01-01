from datetime import timezone

from flask import Blueprint, flash, redirect, render_template, session, url_for
from flask_login import current_user, login_required
from app.auth.routes import check_admin, get_all_subjects
from app.bridge.helpers import get_user_enrollment
from app.models.auth import AuthSubject, User, UserEnrollment
from app.modes.helpers import determine_access, modes_checkpoint
from app.time_utils import SA_TIMEZONE, app_now
from app.extensions import db
from app.utils.enrollment import ensure_free_enrollment



bridge_bp = Blueprint("bridge_bp", __name__)


BRIDGE_EP = "bridge_bp.bridge"

@bridge_bp.route("/bridge", endpoint="bridge")
@login_required
def bridge_dashboard():
    from app.sace_activity import resolve_response
    activity_response = resolve_response()
    if activity_response is not None:
        return activity_response
    user = current_user
    print(f"[DEBUG] Bridge route entered for user={getattr(user, 'id', None)}")

    # … continue with admin/learner path logic

    tiles = []
    # … continue with admin/learner path logic unchanged

    catalogue=list(get_all_subjects())
    rcm_subject=next((s for s in catalogue if s.slug=='retire' and getattr(s,'is_active',True) and not getattr(s,'is_hidden_on_bridge',False)),None)
    rcm_entry_available=False
    enrollment_rows=get_user_enrollment(user.id) if rcm_subject else None
    if rcm_subject:
        from app.program_retire.bridge_access import bridge_entry_available
        rcm_entry_available=bridge_entry_available(enrollment_rows,rcm_subject.id)

    # --- Admin path ---
    platform_admin = check_admin(user.email)
    enrolled_bridge_subjects = []
    if platform_admin:
        for subj in catalogue:
            if subj.slug == 'spv' or getattr(subj, 'is_hidden_on_bridge', False):
                continue

            if subj.slug == "admin_general":
                href = url_for("general_bp.index")
            elif subj.slug == "admin":
                href = url_for("admin_bp.index")
            else:
                href = url_for("admin_bp.subject_dashboard", subject=subj.slug)

            tiles.append({
                "subject": subj,
                "slug": subj.slug,
                "name": subj.name,
                "access_level": "admin",
                "href": href
            })
            
        # Keep one SPV placeholder tile, independent of legacy subject metadata.
        tiles.append({
            "subject": {
                "name": "SPV",
                "description": "Special Purpose Vehicle",
                "slug": "spv"
            },
            "slug": "spv",
            "name": "SPV",
            "access_level": "admin",
            "message": "Special Purpose Vehicle",
            "href": url_for("admin_bp.subject_dashboard", subject="spv")
        })

        session.update({
            "user_id": user.id,
            "access_level": "admin",
            "is_admin": True,
            "role": "admin"
        })
        print(f"[DEBUG] Bridge: admin branch fired for user={user.id}")

    # --- Learner path (includes Cultural Fire via program_type/commercial_mode) ---
    else:
        session["is_admin"] = False
        session["role"] = "user"
        session.pop("access_level", None)
        session.pop("user_role", None)
        session.pop("admin_subjects", None)
        if enrollment_rows is None:enrollment_rows=get_user_enrollment(user.id)
        enrollments = {e.subject_id: e for e in enrollment_rows}
        enrolled_bridge_subjects = [
            s for s in catalogue
            if s.id in enrollments and getattr(enrollments[s.id], 'status', None) != 'archived' and (s.slug!='retire' or rcm_entry_available)
        ]
        subjects = [s for s in catalogue if s.id in enrollments and s.slug!='retire']
        if rcm_subject and rcm_entry_available:
            if rcm_subject not in enrolled_bridge_subjects:
                enrolled_bridge_subjects.append(rcm_subject)
            tiles.append(dict(subject=rcm_subject,slug='retire',name=rcm_subject.name,access_level='available',
                href=url_for('retire_bp.dashboard_entry'),message='Open your retirement home or manage your free association request.'))

        # Track if we've added CRM tile so we don't duplicate
        crm_added = False

        for subj in subjects:
            # We don't want these subjects showing up as a separate tile on the bridge
            if subj.slug in ['home_premium', 'staff'] or getattr(subj, 'is_hidden_on_bridge', False):
                continue

            enrollment = enrollments.get(subj.id)
            if not enrollment:
                continue
                
            if subj.slug == 'practice_crm':
                crm_added = True

            session.update({
                "user_id": enrollment.user_id,
                "enrollment_id": enrollment.id,
                "subject_id": subj.id
            })

            # Retrieve dynamic token balance for BudgetCash status
            budget_status_message = None
            if subj.slug == 'budget':
                try:
                    from app.models.auth import AitTokenWallet
                    b_wallet = AitTokenWallet.query.filter_by(user_id=user.id).first()
                    b_balance = b_wallet.balance if b_wallet else 0
                except Exception:
                    b_balance = getattr(getattr(user, 'wallet', None), 'balance', 0)
                budget_status_message = f"BudgetCash — Active | Wallet: {b_balance} tokens"

            if subj.slug == 'billing':
                if getattr(enrollment, "status", None) not in ("active", "completed", "paid") and subj.commercial_mode == "free":
                    ensure_free_enrollment(session["user_id"], subj.slug)
                if getattr(enrollment, "country_code", None):
                    session["country_code"] = str(enrollment.country_code).strip().upper()
                tiles.append({
                    "subject": subj,
                    "slug": subj.slug,
                    "name": subj.name,
                    "access_level": "enrolled",
                    "enrollment_id": enrollment.id,
                    "message": "Manage your properties, statements and leases.",
                    "href": url_for("billing_bp.learner_dashboard"),
                })
                continue

            if subj.slug == 'mechanic':
                if getattr(enrollment, "status", None) in ("active", "completed", "paid"):
                    if getattr(enrollment, "country_code", None):
                        session["country_code"] = str(enrollment.country_code).strip().upper()
                    try:
                        pt_href = url_for("mechanic_bp.mechanic_dashboard")
                    except Exception:
                        pt_href = url_for("modes_bp.modes_checkpoint_route", subject_slug=subj.slug)
                    tiles.append({
                        "subject": subj,
                        "slug": subj.slug,
                        "name": subj.name,
                        "access_level": "enrolled",
                        "enrollment_id": enrollment.id,
                        "message": "Your paid program is active.",
                        "href": pt_href,
                    })
                else:
                    tiles.append({
                        "subject": subj,
                        "slug": subj.slug,
                        "name": subj.name,
                        "access_level": "locked",
                        "href": url_for("payment_bp.pricing_base", subject=subj.slug),
                    })
                continue

            # Branch by program_type + commercial_mode

            match (subj.program_type, subj.commercial_mode):
                case ("lifelong", "paid"):
                    if subj.slug == "cfi_judge":
                        # User specifically requested that CFI Judge does NOT get its own tile on the bridge.
                        # It should only be accessed via the Showcase Dashboard.
                        continue
                    else:
                        tiles.append({
                            "subject": subj,
                            "slug": subj.slug,
                            "name": subj.name,
                            "access_level": "enrolled",
                            "enrollment_id": enrollment.id,
                            "message": "You are enrolled in Cultural Fire — lifelong program.",
                            "href": url_for("cultural_bp.cultural_fire_router", role="participant")
                        })
                    
                case ("course", "free") | ("free", "free"):
                    ensure_free_enrollment(session["user_id"], subj.slug)
                    tiles.append({
                        "subject": subj,
                        "slug": subj.slug,
                        "name": subj.name,
                        "access_level": "enrolled",
                        "message": "You are enrolled in the free program.",
                        "href": url_for("modes_bp.modes_checkpoint_route", subject_slug=subj.slug)
                    })

                case ("trial", "free"):
                    ensure_free_enrollment(session["user_id"], subj.slug)
                    tiles.append({
                        "subject": subj,
                        "slug": subj.slug,
                        "name": subj.name,
                        "access_level": "enrolled",
                        "message": "Your free trial program is active.",
                        "href": url_for("modes_bp.modes_checkpoint_route", subject_slug=subj.slug)
                    })

                case ("trial", "paid"):
                    tiles.append({
                        "subject": subj,
                        "slug": subj.slug,
                        "name": subj.name,
                        "access_level": "enrolled",
                        "message": budget_status_message if budget_status_message else "Your trial/subscription program is active.",
                        "href": url_for("modes_bp.modes_checkpoint_route", subject_slug=subj.slug)
                    })

                case ("course", "paid") | ("paid", "paid") | (None, "paid") | ("subscription", "paid"):
                    tiles.append({
                        "subject": subj,
                        "slug": subj.slug,
                        "name": subj.name,
                        "access_level": "enrolled",
                        "message": "Your paid program is active.",
                        "href": url_for("modes_bp.modes_checkpoint_route", subject_slug=subj.slug)
                    })

                case ("paid", "free"):
                    if getattr(enrollment, "status", "active") in ("active", "completed"):
                        tiles.append({
                            "subject": subj,
                            "slug": subj.slug,
                            "name": subj.name,
                            "access_level": "enrolled",
                            "message": "Your paid program is active.",
                            "href": url_for("modes_bp.modes_checkpoint_route", subject_slug=subj.slug)
                        })
                    else:
                        tiles.append({
                            "subject": subj,
                            "slug": subj.slug,
                            "name": subj.name,
                            "access_level": "locked",
                            "href": url_for("payment_bp.pricing_base", subject=subj.slug)
                        })
                    
                case ("system", "free") | (None, "free") | ("subscription", "free"):
                    ensure_free_enrollment(session["user_id"], subj.slug)
                    tiles.append({
                        "subject": subj,
                        "slug": subj.slug,
                        "name": subj.name,
                        "access_level": "enrolled",
                        "message": "You are enrolled in the free program.",
                        "href": url_for("modes_bp.modes_checkpoint_route", subject_slug=subj.slug)
                    })

                case _:
                    flash(f"Enrollment state could not be resolved for {subj.name} ({subj.program_type}, {subj.commercial_mode}).", "error")
                    tiles.append({
                        "subject": subj,
                        "slug": subj.slug,
                        "name": subj.name,
                        "href": url_for("payment_bp.pricing_base", subject=subj.slug)
                    })

            if budget_status_message and tiles and tiles[-1].get("slug") == "budget" and tiles[-1].get("access_level") == "enrolled":
                tiles[-1]["message"] = budget_status_message

        if not crm_added:
            from app.models.practice_crm import CrmPracticeUser
            pu = CrmPracticeUser.query.filter_by(user_id=user.id, status='active').first()
            if pu:
                crm_subj = AuthSubject.query.filter_by(slug='practice_crm').first()
                if crm_subj:
                    if crm_subj not in enrolled_bridge_subjects:
                        enrolled_bridge_subjects.append(crm_subj)
                    tiles.append({
                        "subject": crm_subj,
                        "slug": crm_subj.slug,
                        "name": crm_subj.name,
                        "access_level": "enrolled",
                        "message": "You have staff access to Practice CRM.",
                        "href": url_for("modes_bp.modes_checkpoint_route", subject_slug=crm_subj.slug)
                    })

        # Check if user is enrolled only in BudgetCash
        is_single_budget = (not platform_admin and len(tiles) == 1 and tiles[0].get("slug") == "budget")
        budget_wallet_balance = 0
        if is_single_budget:
            try:
                from app.models.auth import AitTokenWallet
                b_wallet = AitTokenWallet.query.filter_by(user_id=user.id).first()
                budget_wallet_balance = b_wallet.balance if b_wallet else 0
            except Exception:
                budget_wallet_balance = getattr(getattr(user, 'wallet', None), 'balance', 0)

    from app.franchisees import should_show_franchise_bridge_tile
    show_franchise_tile = False if platform_admin else should_show_franchise_bridge_tile(enrolled_bridge_subjects)
    return render_template("auth/bridge_dashboard.html", user=user, subjects=tiles,
                           platform_admin_bridge=platform_admin,rcm_entry_available=rcm_entry_available,
                           show_global_franchise_tile=show_franchise_tile,
                           is_single_budget=is_single_budget if 'is_single_budget' in locals() else False,
                           budget_wallet_balance=budget_wallet_balance if 'budget_wallet_balance' in locals() else 0)

def handle_lifelong_paid_enrollment(user, subj):
    enrollment = UserEnrollment.query.filter_by(user_id=user.id, subject_id=subj.id).first()
    if not enrollment:
        enrollment = UserEnrollment()
        enrollment.user_id = user.id
        enrollment.subject_id = subj.id
        enrollment.status = "pending"
        db.session.add(enrollment)
        db.session.commit()
        print(f"[DEBUG] Created new lifelong paid enrollment for user={user.id}, subject_id={subj.id}")

    # Patch baton/session
    session.update({
        "user_id": enrollment.user_id,
        "enrollment_id": enrollment.id,
        "subject_id": subj.id,
        "subject_slug": subj.slug,
        "program_type": subj.program_type,
        "commercial_mode": subj.commercial_mode,
        "start_endpoint": subj.start_endpoint,
        "about_endpoint": subj.about_endpoint
    })
    print(f"[DEBUG] Bridge baton rebuilt from enrollment={enrollment.id}, subj={subj.slug}")
    return enrollment


def dispatch_enrollment(user, subj):
    if subj.program_type == "lifelong" and subj.commercial_mode == "paid":
        return handle_lifelong_paid_enrollment(user, subj)
    elif subj.program_type == "trial" and subj.commercial_mode == "free":
        return handle_trial_free_enrollment(user, subj)
    # add more branches for other combinations
    print(f"[DEBUG] No helper defined for program_type={subj.program_type}, commercial_mode={subj.commercial_mode}")
    return None

def handle_trial_free_enrollment(user, subj):
    enrollment = UserEnrollment.query.filter_by(user_id=user.id, subject_id=subj.id).first()
    if not enrollment:
        enrollment = UserEnrollment()
        enrollment.user_id = user.id
        enrollment.subject_id = subj.id
        enrollment.status = "trial"
        db.session.add(enrollment)
        db.session.commit()
        print(f"[DEBUG] Created new trial free enrollment for user={user.id}, subject_id={subj.id}")

    # Patch baton/session
    session.update({
        "user_id": enrollment.user_id,
        "enrollment_id": enrollment.id,
        "subject_id": subj.id,
        "subject_slug": subj.slug,
        "program_type": subj.program_type,
        "commercial_mode": subj.commercial_mode,
        "start_endpoint": subj.start_endpoint,
        "about_endpoint": subj.about_endpoint
    })
    print(f"[DEBUG] Bridge baton rebuilt from enrollment={enrollment.id}, subj={subj.slug}")
    return enrollment




