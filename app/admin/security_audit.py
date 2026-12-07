"""Global AIT Security Audit Logging service.

Reuses the existing ``core_audit_event`` table with ``entity_type = 'ait_security_audit'``
(zero database migrations, cleanly isolated from ``ait_user_activity`` live notifications
and preserving all existing historical records).

Records security-relevant requests AFTER request processing so the exact final HTTP
response status code and real database-verified administrator authority are captured.
Strictly excludes credentials, tokens, cookies, request/response bodies, sensitive query
strings, bank details, and personal/financial document contents.
"""

from __future__ import annotations

import hashlib
import io
import json
import logging
import re
import uuid
from datetime import date, datetime, time, timezone
from typing import Any

from flask import g, has_request_context, request, session as flask_session
from flask_login import current_user
from sqlalchemy import text

from app.extensions import db

logger = logging.getLogger(__name__)

ENTITY_TYPE_SECURITY_AUDIT = "ait_security_audit"

# Canonical security event categories (stored in core_audit_event.action & details.event_category)
EVENT_AUTH_LOGIN_SUCCESS = "auth_login_success"
EVENT_AUTH_LOGIN_FAILED = "auth_login_failed"
EVENT_AUTH_LOGOUT = "auth_logout"
EVENT_ADMIN_ACCESS_ALLOWED = "admin_access_allowed"
EVENT_ADMIN_ACCESS_DENIED = "admin_access_denied"
EVENT_ADMIN_API_DENIED = "admin_api_denied"
EVENT_STALE_ADMIN_PRIVILEGE = "stale_admin_privilege_detected"
EVENT_ADMIN_PRIVILEGE_CHANGE = "admin_privilege_change"
EVENT_FRANCHISE_ADMIN_ACTION = "franchise_admin_action"
EVENT_TARIFF_CHANGE = "tariff_change"
EVENT_SUBSCRIPTION_CONTROL_CHANGE = "subscription_control_change"
EVENT_SECURITY_CONFIG_CHANGE = "security_config_change"
EVENT_ADMIN_FINANCIAL_ACTION = "admin_financial_action"

SECURITY_EVENT_LABELS: dict[str, str] = {
    EVENT_AUTH_LOGIN_SUCCESS: "Authentication Success",
    EVENT_AUTH_LOGIN_FAILED: "Authentication Failed",
    EVENT_AUTH_LOGOUT: "Sign Out",
    EVENT_ADMIN_ACCESS_ALLOWED: "Admin Access Allowed",
    EVENT_ADMIN_ACCESS_DENIED: "Admin Access Denied",
    EVENT_ADMIN_API_DENIED: "Admin API Access Denied",
    EVENT_STALE_ADMIN_PRIVILEGE: "Stale Admin Privilege Detected",
    EVENT_ADMIN_PRIVILEGE_CHANGE: "Admin Privilege Change",
    EVENT_FRANCHISE_ADMIN_ACTION: "Franchise Admin Action",
    EVENT_TARIFF_CHANGE: "Token Tariff Change",
    EVENT_SUBSCRIPTION_CONTROL_CHANGE: "Subscription Control Change",
    EVENT_SECURITY_CONFIG_CHANGE: "Security / Config Change",
    EVENT_ADMIN_FINANCIAL_ACTION: "Admin Financial Action",
}

ALL_SECURITY_EVENT_CATEGORIES = tuple(SECURITY_EVENT_LABELS.keys())

PROGRAMME_LABELS: dict[str, str] = {
    "admin": "Platform Administration",
    "auth": "Authentication",
    "billing": "Property Management",
    "mechanic": "ProTrade",
    "franchise": "Global Franchise",
    "payments": "Payments & Pricing",
    "retire": "RCM",
    "sace": "SACE",
    "home": "HOME",
    "reading": "Reading",
    "loss": "Loss & Grief",
    "uip": "UIP",
    "adv_math": "Advanced Math",
    "platform": "AIT Platform",
}

_PROTECTED_NON_ADMIN_PREFIXES = (
    "/admin/franchisees",
    "/payments/pricing",
    "/mechanic/admin/",
    "/billing/admin/",
    "/fix-sace",
    "/_debug/routes",
    "/__routes",
    "/__blueprints",
)

_TOKEN_SEG_RE = re.compile(r"/[A-Za-z0-9_-]{24,}(?=/|$)")
_NUMERIC_SEG_RE = re.compile(r"/\d+(?=/|$)")


def _dialect_name(session) -> str:
    try:
        bind = session.get_bind()
        return getattr(getattr(bind, "dialect", None), "name", "") or ""
    except Exception:
        return ""


def _table_exists(table_name: str, session) -> bool:
    try:
        with session.begin_nested():
            if _dialect_name(session) == "sqlite":
                row = session.execute(
                    text("SELECT 1 FROM sqlite_master WHERE type='table' AND name=:t LIMIT 1"),
                    {"t": table_name},
                ).first()
                return row is not None
            return session.execute(text("SELECT to_regclass(:t)"), {"t": table_name}).scalar() is not None
    except Exception:
        return False


def compute_ip_hash() -> str:
    """Privacy-preserving 16-char SHA-256 IP hash matching visit_log convention."""
    if not has_request_context():
        return ""
    try:
        raw_ip = (request.headers.get("X-Forwarded-For") or request.remote_addr or "").split(",")[0].strip()
        return hashlib.sha256(raw_ip.encode("utf-8")).hexdigest()[:16] if raw_ip else ""
    except Exception:
        return ""


def normalise_route_path() -> str:
    """Return a parameter-normalised route path without query strings or sensitive identifiers."""
    if not has_request_context():
        return ""
    try:
        if request.url_rule and request.url_rule.rule:
            return str(request.url_rule.rule)[:180]
        raw_path = (request.path or "/").split("?", 1)[0]
        cleaned = _TOKEN_SEG_RE.sub("/<token>", raw_path)
        cleaned = _NUMERIC_SEG_RE.sub("/<id>", cleaned)
        return cleaned[:180]
    except Exception:
        return "/"


def infer_programme(path: str, endpoint: str | None = None) -> str:
    p = (path or "").lower()
    ep = (endpoint or "").lower()
    if p.startswith("/login") or p.startswith("/logout") or ep.startswith("auth_bp."):
        return "auth"
    if "/franchisees" in p or ep.startswith("franchisee_bp."):
        return "franchise"
    if "/pm-" in p or "/billing" in p or ep.startswith("billing_bp."):
        return "billing"
    if "/mechanic" in p or ep.startswith("mechanic_bp."):
        return "mechanic"
    if "/payments" in p or ep.startswith("payment_bp."):
        return "payments"
    if "/retire" in p:
        return "retire"
    if "/sace" in p or "/fix-sace" in p:
        return "sace"
    if "/home" in p:
        return "home"
    if "/reading" in p:
        return "reading"
    if "/loss" in p:
        return "loss"
    if "/uip" in p:
        return "uip"
    if "/adv_math" in p:
        return "adv_math"
    if p.startswith("/admin"):
        return "admin"
    return "platform"


def mark_security_event(
    event_category: str,
    *,
    auth_outcome: str | None = None,
    programme: str | None = None,
    summary: str | None = None,
    verified_admin: bool | None = None,
    stale_admin_flag: bool | None = None,
    user_id: int | None = None,
) -> None:
    """Attach explicit security audit metadata to the current request context."""
    if not has_request_context():
        return
    g._ait_security_audit_mark = {
        "event_category": event_category,
        "auth_outcome": auth_outcome,
        "programme": programme,
        "summary": (summary or "")[:160] if summary else None,
        "verified_admin": verified_admin,
        "stale_admin_flag": stale_admin_flag,
        "user_id": user_id,
    }


def _has_stale_admin_session_flag(verified_admin: bool) -> bool:
    if verified_admin or not has_request_context():
        return False
    try:
        return bool(
            flask_session.get("is_admin")
            or (flask_session.get("role") or "").strip().lower() == "admin"
        )
    except Exception:
        return False


def _is_security_relevant_path(path: str) -> bool:
    p = (path or "").lower()
    if p.startswith("/static/") or p.startswith("/healthz"):
        return False
    if p.startswith("/admin/"):
        return True
    if p in ("/admin", "/login", "/logout"):
        return True
    return any(p.startswith(prefix) for prefix in _PROTECTED_NON_ADMIN_PREFIXES)


def _classify_request(
    *,
    path: str,
    method: str,
    status_code: int,
    verified_admin: bool,
    stale_flag: bool,
    location: str,
    explicit_mark: dict[str, Any] | None,
) -> tuple[str, str, str | None] | None:
    """Return (event_category, auth_outcome, summary) or None if non-security noise."""
    p = (path or "").lower()
    m = (method or "GET").upper()
    loc = (location or "").lower()

    if explicit_mark and explicit_mark.get("event_category"):
        cat = explicit_mark["event_category"]
        outcome = explicit_mark.get("auth_outcome")
        if not outcome:
            if cat in (EVENT_AUTH_LOGIN_FAILED, EVENT_ADMIN_ACCESS_DENIED, EVENT_ADMIN_API_DENIED, EVENT_STALE_ADMIN_PRIVILEGE):
                outcome = "denied"
            elif status_code >= 500:
                outcome = "failed"
            elif status_code in (401, 403):
                outcome = "denied"
            else:
                outcome = "allowed"
        return cat, outcome, explicit_mark.get("summary")

    # Stale admin session flags detected anywhere (even on non-admin paths)
    if stale_flag and not _is_security_relevant_path(p):
        return EVENT_STALE_ADMIN_PRIVILEGE, "denied", "Stale admin session flag present for non-platform-admin"

    if not _is_security_relevant_path(p):
        return None

    # Suppress routine authorised 30s background notification polling noise (still log denials!)
    if p.startswith("/admin/api/user-activity") and m == "GET" and verified_admin and status_code == 200:
        return None

    # Authentication routes
    if p == "/login":
        if m != "POST":
            return None
        if status_code in (301, 302, 303) and getattr(current_user, "is_authenticated", False):
            return EVENT_AUTH_LOGIN_SUCCESS, "allowed", "Successful sign-in"
        return EVENT_AUTH_LOGIN_FAILED, "denied", "Failed sign-in attempt"

    if p == "/logout":
        return EVENT_AUTH_LOGOUT, "allowed", "User signed out"

    # Determine whether this protected admin request was denied
    is_unauthorised_redirect = (
        status_code in (301, 302, 303, 307, 308)
        and (not verified_admin)
        and (loc in ("/", "") or loc.endswith("/") or "/login" in loc or "/welcome" in loc)
    )
    is_denied = (status_code in (401, 403)) or is_unauthorised_redirect or (not verified_admin and status_code >= 300)

    if is_denied:
        if p.startswith("/admin/api/") or p.endswith("/log-voucher"):
            return EVENT_ADMIN_API_DENIED, "denied", "Unauthorised admin API request"
        if stale_flag:
            return EVENT_STALE_ADMIN_PRIVILEGE, "denied", "Denied protected admin access with stale admin session flag"
        return EVENT_ADMIN_ACCESS_DENIED, "denied", "Unauthorised redirect or denial on protected admin route"

    # Authorised platform admin actions (must have verified_admin=True)
    if not verified_admin:
        # Non-verified user reaching a non-denied status on a protected path is a security anomaly
        return EVENT_ADMIN_ACCESS_DENIED, "denied", "Unverified access state on protected route"

    outcome = "failed" if status_code >= 500 else "allowed"
    if m in ("POST", "PUT", "PATCH", "DELETE"):
        if p.startswith("/admin/franchisees"):
            return EVENT_FRANCHISE_ADMIN_ACTION, outcome, "Franchise administrative update"
        if p.startswith("/admin/tariffs") or p.startswith("/admin/billing/tariffs") or p.startswith("/mechanic/admin/pricing") or p.startswith("/mechanic/admin/vat") or p.startswith("/admin/retire/pricing"):
            return EVENT_TARIFF_CHANGE, outcome, "Tariff or pricing configuration update"
        if p.startswith("/admin/pm-subscriptions"):
            return EVENT_SUBSCRIPTION_CONTROL_CHANGE, outcome, "PM monthly subscription control update"
        if p.startswith("/admin/pm-activity-register/email") or p.startswith("/admin/billing/ledger") or p.startswith("/admin/billing/tenant/payment"):
            return EVENT_ADMIN_FINANCIAL_ACTION, outcome, "Administrative financial action"
        if (
            p.startswith("/admin/modules_control")
            or p.startswith("/admin/bridge_modules_control")
            or p.startswith("/admin/programs")
            or p.startswith("/admin/settings")
            or p.startswith("/admin/vouchers")
            or p.startswith("/admin/security/")
            or p.startswith("/payments/pricing")
            or p.startswith("/admin/user-activity-notifications")
            or p.startswith("/admin/uip-provisioning")
            or p.startswith("/fix-sace")
        ):
            return EVENT_SECURITY_CONFIG_CHANGE, outcome, "Security or programme configuration update"
        return EVENT_ADMIN_ACCESS_ALLOWED, outcome, "Authorised admin write action"

    # Authorised GET reads on high-value admin financial / security / hub routes
    if p.startswith("/admin/pm-activity-register/pdf") or p.startswith("/admin/security/paystack-logs"):
        return EVENT_ADMIN_FINANCIAL_ACTION, outcome, "Authorised admin financial register view/export"
    if p.startswith("/fix-sace"):
        return EVENT_SECURITY_CONFIG_CHANGE, outcome, "Authorised maintenance action"
    return EVENT_ADMIN_ACCESS_ALLOWED, outcome, "Authorised admin workspace access"


def record_security_event(
    *,
    event_category: str,
    auth_outcome: str,
    http_status: int,
    http_method: str,
    route: str,
    programme: str,
    verified_admin: bool,
    user_id: int | None = None,
    request_ref: str | None = None,
    ip_hash: str | None = None,
    stale_admin_flag: bool = False,
    summary: str | None = None,
    session=None,
) -> int | None:
    """Fail-safe, savepoint-isolated writer persisting a sanitised security audit event."""
    sess = session or db.session
    try:
        if not _table_exists("core_audit_event", sess):
            return None

        # Never accidentally commit uncommitted caller business mutations
        if getattr(sess, "new", None) or getattr(sess, "dirty", None) or getattr(sess, "deleted", None):
            return None

        now_utc = datetime.now(timezone.utc)
        now_naive = now_utc.replace(tzinfo=None)
        clean_uid: int | None = None
        if user_id is not None:
            try:
                clean_uid = int(user_id)
            except (TypeError, ValueError):
                clean_uid = None

        clean_ip_hash = (ip_hash or "")[:16]
        clean_req_ref = (request_ref or str(uuid.uuid4())[:8])[:32]
        clean_route = (route or "/").split("?", 1)[0][:180]
        clean_method = (http_method or "GET").upper()[:12]
        clean_status = int(http_status)
        clean_outcome = auth_outcome if auth_outcome in ("allowed", "denied", "failed") else "denied"
        clean_prog = (programme or "platform").strip().lower()[:40]
        clean_cat = (event_category or EVENT_ADMIN_ACCESS_DENIED).strip()[:64]

        payload = {
            "timestamp": now_utc.strftime("%Y-%m-%dT%H:%M:%SZ"),
            "request_ref": clean_req_ref,
            "user_id": clean_uid,
            "programme": clean_prog,
            "route": clean_route,
            "http_method": clean_method,
            "http_status": clean_status,
            "auth_outcome": clean_outcome,
            "event_category": clean_cat,
            "verified_admin": bool(verified_admin),
            "stale_admin_flag": bool(stale_admin_flag),
            "ip_hash": clean_ip_hash,
            "summary": (summary or SECURITY_EVENT_LABELS.get(clean_cat, clean_cat))[:160],
        }
        encoded = json.dumps(payload, separators=(",", ":"), sort_keys=True)
        params = {
            "uid": clean_uid,
            "action": clean_cat,
            "etype": ENTITY_TYPE_SECURITY_AUDIT,
            "details": encoded,
            "ip": clean_ip_hash or None,
            "now": now_naive,
        }

        with sess.begin_nested():
            if _dialect_name(sess) == "sqlite":
                sess.execute(
                    text(
                        """
                        INSERT INTO core_audit_event
                            (organization_id, user_id, action, entity_type, entity_id, details, ip_address, created_at)
                        VALUES (NULL, :uid, :action, :etype, NULL, :details, :ip, :now)
                        """
                    ),
                    params,
                )
                new_id = sess.execute(text("SELECT last_insert_rowid()")).scalar()
            else:
                new_id = sess.execute(
                    text(
                        """
                        INSERT INTO core_audit_event
                            (organization_id, user_id, action, entity_type, entity_id, details, ip_address, created_at)
                        VALUES (NULL, :uid, :action, :etype, NULL, :details, :ip, :now)
                        RETURNING id
                        """
                    ),
                    params,
                ).scalar()

        sess.commit()
        return int(new_id) if new_id is not None else None
    except Exception:
        logger.debug("Security audit log write skipped due to non-fatal error", exc_info=True)
        return None


def record_security_audit_after_request(response) -> None:
    """After-request hook capturing final HTTP status and verified admin authority."""
    if not has_request_context():
        return
    try:
        from app.admin.user_activity_notifications import is_authorised_platform_admin

        explicit_mark = getattr(g, "_ait_security_audit_mark", None)
        path = (request.path or "").split("?", 1)[0]
        method = (request.method or "GET").upper()
        status_code = int(getattr(response, "status_code", 0) or 0)
        location = response.headers.get("Location", "") if hasattr(response, "headers") else ""

        if explicit_mark and explicit_mark.get("verified_admin") is not None:
            verified_admin = bool(explicit_mark["verified_admin"])
        else:
            verified_admin = is_authorised_platform_admin()

        if explicit_mark and explicit_mark.get("stale_admin_flag") is not None:
            stale_flag = bool(explicit_mark["stale_admin_flag"])
        else:
            stale_flag = _has_stale_admin_session_flag(verified_admin)

        classified = _classify_request(
            path=path,
            method=method,
            status_code=status_code,
            verified_admin=verified_admin,
            stale_flag=stale_flag,
            location=location,
            explicit_mark=explicit_mark,
        )
        if classified is None:
            return

        event_category, auth_outcome, summary = classified

        uid = explicit_mark.get("user_id") if explicit_mark else None
        if uid is None and getattr(current_user, "is_authenticated", False):
            uid = getattr(current_user, "id", None)

        programme = (
            (explicit_mark.get("programme") if explicit_mark else None)
            or infer_programme(path, request.endpoint)
        )
        req_ref = getattr(g, "reqid", None) or str(uuid.uuid4())[:8]

        record_security_event(
            event_category=event_category,
            auth_outcome=auth_outcome,
            http_status=status_code,
            http_method=method,
            route=normalise_route_path(),
            programme=programme,
            verified_admin=verified_admin,
            user_id=uid,
            request_ref=req_ref,
            ip_hash=compute_ip_hash(),
            stale_admin_flag=stale_flag,
            summary=summary,
            session=db.session,
        )
    except Exception:
        logger.debug("record_security_audit_after_request suppressed error", exc_info=True)


def _parse_event_row(row) -> dict[str, Any]:
    raw: dict[str, Any] = {}
    if row.details:
        try:
            parsed = json.loads(row.details)
            if isinstance(parsed, dict):
                raw = parsed
        except Exception:
            raw = {}

    created_dt = row.created_at
    if isinstance(created_dt, str):
        try:
            created_dt = datetime.fromisoformat(created_dt.replace("Z", "+00:00"))
        except Exception:
            created_dt = None
    if isinstance(created_dt, datetime):
        if created_dt.tzinfo is None:
            created_utc = created_dt.replace(tzinfo=timezone.utc)
        else:
            created_utc = created_dt.astimezone(timezone.utc)
        ts_iso = created_utc.strftime("%Y-%m-%dT%H:%M:%SZ")
        ts_display = created_utc.strftime("%Y-%m-%d %H:%M:%S UTC")
    else:
        ts_iso = str(raw.get("timestamp") or "")
        ts_display = ts_iso

    cat = str(raw.get("event_category") or row.action or "")
    prog = str(raw.get("programme") or "platform").lower()
    outcome = str(raw.get("auth_outcome") or "denied").lower()
    try:
        http_status = int(raw.get("http_status") or 0)
    except (TypeError, ValueError):
        http_status = 0

    return {
        "id": int(row.id),
        "timestamp": ts_iso,
        "timestamp_display": ts_display,
        "request_ref": str(raw.get("request_ref") or ""),
        "user_id": row.user_id if row.user_id is not None else raw.get("user_id"),
        "programme": prog,
        "programme_label": PROGRAMME_LABELS.get(prog, prog.replace("_", " ").title()),
        "route": str(raw.get("route") or ""),
        "http_method": str(raw.get("http_method") or ""),
        "http_status": http_status,
        "auth_outcome": outcome,
        "event_category": cat,
        "event_label": SECURITY_EVENT_LABELS.get(cat, cat.replace("_", " ").title()),
        "verified_admin": bool(raw.get("verified_admin", False)),
        "stale_admin_flag": bool(raw.get("stale_admin_flag", False)),
        "ip_hash": str(row.ip_address or raw.get("ip_hash") or ""),
        "summary": str(raw.get("summary") or ""),
    }


def query_security_audit_log(
    *,
    date_from: str | None = None,
    date_to: str | None = None,
    user_id: int | None = None,
    programme: str | None = None,
    event_category: str | None = None,
    auth_outcome: str | None = None,
    http_status: int | None = None,
    page: int = 1,
    per_page: int = 50,
    max_rows: int | None = None,
    session=None,
) -> dict[str, Any]:
    """Query paginated, filtered security audit records (newest first)."""
    sess = session or db.session
    safe_page = max(1, int(page or 1))
    safe_per_page = max(1, min(int(per_page or 50), 200))

    empty = {
        "rows": [],
        "total": 0,
        "page": safe_page,
        "per_page": safe_per_page,
        "total_pages": 1,
        "summary_counts": {"total": 0, "allowed": 0, "denied": 0, "failed": 0},
    }
    if not _table_exists("core_audit_event", sess):
        return empty

    where = ["entity_type = :etype"]
    params: dict[str, Any] = {"etype": ENTITY_TYPE_SECURITY_AUDIT}

    if date_from:
        try:
            d_from = date.fromisoformat(date_from.strip())
            where.append("created_at >= :dt_from")
            params["dt_from"] = datetime.combine(d_from, time.min)
        except ValueError:
            pass
    if date_to:
        try:
            d_to = date.fromisoformat(date_to.strip())
            where.append("created_at <= :dt_to")
            params["dt_to"] = datetime.combine(d_to, time.max)
        except ValueError:
            pass
    if user_id is not None:
        where.append("user_id = :uid")
        params["uid"] = int(user_id)
    if event_category and event_category.strip():
        where.append("action = :act")
        params["act"] = event_category.strip()

    sql = (
        "SELECT id, user_id, action, details, ip_address, created_at "
        "FROM core_audit_event "
        f"WHERE {' AND '.join(where)} "
        "ORDER BY id DESC "
        "LIMIT 2000"
    )
    try:
        with sess.begin_nested():
            db_rows = sess.execute(text(sql), params).fetchall()
    except Exception:
        logger.exception("Failed querying security audit log")
        return empty

    prog_f = (programme or "").strip().lower()
    outcome_f = (auth_outcome or "").strip().lower()
    status_f = int(http_status) if http_status is not None else None

    filtered: list[dict[str, Any]] = []
    counts = {"total": 0, "allowed": 0, "denied": 0, "failed": 0}
    for r in db_rows:
        item = _parse_event_row(r)
        if prog_f and item["programme"] != prog_f:
            continue
        if outcome_f and item["auth_outcome"] != outcome_f:
            continue
        if status_f is not None and item["http_status"] != status_f:
            continue
        filtered.append(item)
        counts["total"] += 1
        if item["auth_outcome"] in counts:
            counts[item["auth_outcome"]] += 1

    total = len(filtered)
    if max_rows is not None:
        return {
            "rows": filtered[:max_rows],
            "total": total,
            "page": 1,
            "per_page": max_rows,
            "total_pages": 1,
            "summary_counts": counts,
        }

    total_pages = max(1, (total + safe_per_page - 1) // safe_per_page)
    safe_page = min(safe_page, total_pages)
    start = (safe_page - 1) * safe_per_page
    end = start + safe_per_page
    return {
        "rows": filtered[start:end],
        "total": total,
        "page": safe_page,
        "per_page": safe_per_page,
        "total_pages": total_pages,
        "summary_counts": counts,
    }


def render_security_audit_pdf(
    result: dict[str, Any],
    *,
    filters: dict[str, Any] | None = None,
) -> bytes:
    """Render a landscape A4 PDF of the filtered Security Audit Log using ReportLab."""
    from reportlab.lib import colors
    from reportlab.lib.pagesizes import A4, landscape
    from reportlab.lib.styles import ParagraphStyle, getSampleStyleSheet
    from reportlab.lib.units import mm
    from reportlab.platypus import Paragraph, SimpleDocTemplate, Spacer, Table, TableStyle

    buf = io.BytesIO()
    doc = SimpleDocTemplate(
        buf,
        pagesize=landscape(A4),
        leftMargin=12 * mm,
        rightMargin=12 * mm,
        topMargin=14 * mm,
        bottomMargin=14 * mm,
        title="AIT Security Audit Log",
    )
    styles = getSampleStyleSheet()
    title_style = ParagraphStyle(
        "AuditTitle", parent=styles["Heading2"], fontSize=14, textColor=colors.HexColor("#0f172a"), spaceAfter=4
    )
    meta_style = ParagraphStyle(
        "AuditMeta", parent=styles["Normal"], fontSize=8.5, textColor=colors.HexColor("#475569"), spaceAfter=8
    )
    cell_style = ParagraphStyle(
        "AuditCell", parent=styles["Normal"], fontSize=7.5, leading=9.5, textColor=colors.HexColor("#0f172a")
    )

    story = [Paragraph("AIT Platform — Security Audit Log", title_style)]
    now_str = datetime.now(timezone.utc).strftime("%Y-%m-%d %H:%M UTC")
    sc = result.get("summary_counts") or {}
    filter_parts = [f"{k}={v}" for k, v in (filters or {}).items() if v not in (None, "")]
    filter_txt = ", ".join(filter_parts) if filter_parts else "All events"
    story.append(
        Paragraph(
            f"Generated: {now_str} &nbsp;|&nbsp; Filters: {filter_txt} &nbsp;|&nbsp; "
            f"Total: {sc.get('total', 0)} (Allowed: {sc.get('allowed', 0)}, Denied: {sc.get('denied', 0)}, Failed: {sc.get('failed', 0)})",
            meta_style,
        )
    )
    story.append(Spacer(1, 3 * mm))

    headers = [
        "Timestamp (UTC)",
        "Ref",
        "User ID",
        "Programme",
        "Method",
        "Route",
        "Status",
        "Outcome",
        "Event Category",
        "Verified Admin",
        "IP Hash",
    ]
    table_data = [[Paragraph(f"<b>{h}</b>", cell_style) for h in headers]]
    for row in result.get("rows") or []:
        uid_txt = str(row["user_id"]) if row.get("user_id") is not None else "Anon"
        admin_txt = "Yes" if row.get("verified_admin") else ("Stale!" if row.get("stale_admin_flag") else "No")
        table_data.append(
            [
                Paragraph(row.get("timestamp_display", ""), cell_style),
                Paragraph(row.get("request_ref", ""), cell_style),
                Paragraph(uid_txt, cell_style),
                Paragraph(row.get("programme_label", ""), cell_style),
                Paragraph(row.get("http_method", ""), cell_style),
                Paragraph(row.get("route", ""), cell_style),
                Paragraph(str(row.get("http_status", "")), cell_style),
                Paragraph((row.get("auth_outcome") or "").upper(), cell_style),
                Paragraph(row.get("event_label", ""), cell_style),
                Paragraph(admin_txt, cell_style),
                Paragraph(row.get("ip_hash", ""), cell_style),
            ]
        )

    if len(table_data) == 1:
        table_data.append([Paragraph("No security audit events match the selected filters.", cell_style)] + [""] * 10)

    col_widths = [30 * mm, 16 * mm, 14 * mm, 26 * mm, 13 * mm, 52 * mm, 13 * mm, 17 * mm, 38 * mm, 18 * mm, 26 * mm]
    tbl = Table(table_data, colWidths=col_widths, repeatRows=1)
    tbl.setStyle(
        TableStyle(
            [
                ("BACKGROUND", (0, 0), (-1, 0), colors.HexColor("#e2e8f0")),
                ("GRID", (0, 0), (-1, -1), 0.4, colors.HexColor("#cbd5e1")),
                ("VALIGN", (0, 0), (-1, -1), "TOP"),
                ("ROWBACKGROUNDS", (0, 1), (-1, -1), [colors.white, colors.HexColor("#f8fafc")]),
                ("TOPPADDING", (0, 0), (-1, -1), 3),
                ("BOTTOMPADDING", (0, 0), (-1, -1), 3),
                ("LEFTPADDING", (0, 0), (-1, -1), 3),
                ("RIGHTPADDING", (0, 0), (-1, -1), 3),
            ]
        )
    )
    story.append(tbl)
    doc.build(story)
    return buf.getvalue()
