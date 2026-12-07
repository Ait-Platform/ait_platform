from flask import Blueprint, current_app, jsonify, redirect, request, url_for
from flask_login import current_user

# One admin blueprint for the whole admin area
admin_bp = Blueprint("admin_bp", __name__, url_prefix="/admin")

@admin_bp.before_request
def _guard():
    from app.admin.user_activity_notifications import is_authorised_platform_admin

    # Strictly guard all admin JSON API endpoints with 403 JSON + no-store
    if request.path.startswith('/admin/api/'):
        if not is_authorised_platform_admin():
            from app.admin.security_audit import EVENT_ADMIN_API_DENIED, mark_security_event
            mark_security_event(
                EVENT_ADMIN_API_DENIED,
                auth_outcome="denied",
                verified_admin=False,
                summary="Unauthorised admin API request blocked",
            )
            resp = jsonify({"error": "Forbidden"})
            resp.status_code = 403
            resp.headers["Cache-Control"] = "private, no-store, no-cache, must-revalidate, max-age=0"
            resp.headers["Pragma"] = "no-cache"
            resp.vary.add("Cookie")
            return resp
        return None

    # Every route under /admin/* requires an active, DB-verified platform administrator.
    if not is_authorised_platform_admin():
        from app.admin.security_audit import (
            EVENT_ADMIN_ACCESS_DENIED,
            EVENT_STALE_ADMIN_PRIVILEGE,
            _has_stale_admin_session_flag,
            mark_security_event,
        )
        stale_flag = _has_stale_admin_session_flag(False)
        mark_security_event(
            EVENT_STALE_ADMIN_PRIVILEGE if stale_flag else EVENT_ADMIN_ACCESS_DENIED,
            auth_outcome="denied",
            verified_admin=False,
            stale_admin_flag=stale_flag,
            summary="Denied protected admin route with stale admin flag" if stale_flag else "Denied protected admin route",
        )
        if request.method != "GET" or (
            getattr(current_user, "is_authenticated", False)
            and request.path.startswith('/admin/billing/tariffs')
        ):
            if request.is_json:
                resp = jsonify({"error": "Forbidden"})
            else:
                resp = current_app.make_response(("Forbidden", 403))
            resp.status_code = 403
            resp.headers["Cache-Control"] = "private, no-store, no-cache, must-revalidate, max-age=0"
            resp.headers["Pragma"] = "no-cache"
            resp.vary.add("Cookie")
            return resp
        resp = redirect(url_for("public_bp.welcome"))
        resp.headers["Cache-Control"] = "private, no-store, max-age=0"
        resp.vary.add("Cookie")
        return resp
    return None

from app.admin import core                          # /admin/
from .general import routes as _general
from .security import routes as _security
from .security import modules_control as _modules_control

# Programs (Subjects)
from .programs import routes as _programs
from .programs import chapters as _chapters
from .programs import lessons as _lessons
from .programs import assessments as _assessments
from .programs.reading import routes as _reading
from .programs.billing import routes as _billing
from .programs.loss import routes as _loss
from .programs.home import routes as _home
from .programs.grade12_core_math import routes as _math

# RCM-only token policy controls; no commercial execution.
from . import retirement_pricing as _retirement_pricing
