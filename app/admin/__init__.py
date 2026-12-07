from flask import Blueprint, jsonify, redirect, request, url_for
from flask_login import current_user
from app.utils.roles import is_admin

# One admin blueprint for the whole admin area
admin_bp = Blueprint("admin_bp", __name__, url_prefix="/admin")

@admin_bp.before_request
def _guard():
    # Allow authenticated property managers to access billing statement routes
    if request.path.startswith('/admin/billing/') and current_user.is_authenticated:
        return None

    # Strictly guard global admin activity notification APIs with 403 JSON
    if request.path.startswith('/admin/api/user-activity'):
        from app.admin.user_activity_notifications import is_authorised_platform_admin
        if not is_authorised_platform_admin():
            resp = jsonify({"error": "Forbidden"})
            resp.status_code = 403
            resp.headers["Cache-Control"] = "private, no-store, no-cache, must-revalidate, max-age=0"
            resp.headers["Pragma"] = "no-cache"
            resp.vary.add("Cookie")
            return resp
        return None

    # Strictly guard global admin activity notification settings page
    if request.path.startswith('/admin/user-activity-notifications'):
        from app.admin.user_activity_notifications import is_authorised_platform_admin
        if not is_authorised_platform_admin():
            if request.method != "GET":
                resp = jsonify({"error": "Forbidden"})
                resp.status_code = 403
                resp.headers["Cache-Control"] = "private, no-store, max-age=0"
                resp.vary.add("Cookie")
                return resp
            resp = redirect(url_for("public_bp.welcome"))
            resp.headers["Cache-Control"] = "private, no-store, max-age=0"
            resp.vary.add("Cookie")
            return resp
        return None
        
    if not is_admin():
        return redirect(url_for("public_bp.welcome"))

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
