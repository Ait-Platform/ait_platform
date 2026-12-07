"""Global AIT Live User Activity Notifications service.

Reusable, platform-wide (non-programme-specific) notification recording,
preference management, cursor-based polling, and per-admin read tracking for
authorised platform administrators.

Storage reuses existing production tables with zero database migrations:
  - ``core_audit_event`` for append-only user activity records
  - ``system_settings`` for notification settings and per-admin read watermarks

All recording helpers are strictly fail-safe and savepoint-isolated so
notification errors can never interfere with registration, login, or enrolment.
"""

from __future__ import annotations

import hashlib
import json
import logging
from datetime import datetime, timedelta, timezone
from typing import Any

from flask import session as flask_session
from flask_login import current_user
from sqlalchemy import text

from app.extensions import db

logger = logging.getLogger(__name__)

_UNSET = object()

# Canonical core_audit_event identifiers
ENTITY_TYPE_USER_ACTIVITY = "ait_user_activity"

ACTION_USER_REGISTRATION = "ait_activity_user_registration"
ACTION_USER_LOGIN = "ait_activity_user_login"
ACTION_PROGRAMME_ENROLMENT = "ait_activity_programme_enrolment"

EVENT_TYPE_TO_ACTION = {
    "registration": ACTION_USER_REGISTRATION,
    "login": ACTION_USER_LOGIN,
    "enrolment": ACTION_PROGRAMME_ENROLMENT,
}
ACTION_TO_EVENT_TYPE = {v: k for k, v in EVENT_TYPE_TO_ACTION.items()}

EVENT_LABELS = {
    "registration": "New User Registration",
    "login": "User Login",
    "enrolment": "Programme Enrolment",
}

ALL_ACTIVITY_ACTIONS = tuple(EVENT_TYPE_TO_ACTION.values())

# system_settings keys
SETTINGS_KEY = "ait_user_activity_notif_settings"
ADMIN_READ_KEY_PREFIX = "ait_user_activity_read:"

DEFAULT_NOTIFICATION_SETTINGS = {
    "registration": True,
    "login": True,
    "enrolment": True,
    "sound": False,
}

# Short dedupe window for rapid duplicate login POSTs (double-submit protection)
LOGIN_DEDUPE_WINDOW_SECONDS = 15

# Friendly fallback labels when auth_subject.name is unavailable or generic
_PROGRAMME_FALLBACK_NAMES = {
    "billing": "Property Management",
    "metro_billing": "Property Management",
    "budget": "BudgetCash",
    "mechanic": "ProTrade",
    "sace": "SACE",
    "sace_hub": "SACE Hub",
    "sace_endorsement": "SACE Endorsement",
    "cptd": "CPTD",
    "loss": "Loss & Grief",
    "reading": "Reading",
    "home": "Home",
    "debtors": "Debtors",
    "cultural_fire": "Cultural Fire",
    "culturalfire": "Cultural Fire",
    "uip": "UIP",
    "tpx": "TPX",
}


def is_user_authorised_platform_admin(user, session=None) -> bool:
    """Return True strictly if ``user`` is an active user with an active ``auth_approved_admin`` row.

    Never trusts ``user.role``, ``user.is_admin``, stale session keys, Franchise
    registrations, ``auth_subject_admin``, controllers, or auditors.
    """
    if user is None:
        return False
    if getattr(user, "is_authenticated", True) is False:
        return False
    raw_uid = getattr(user, "id", None)
    try:
        uid = int(raw_uid)
    except (TypeError, ValueError):
        return False
    if uid <= 0:
        return False

    sess = session or db.session
    try:
        if not _table_exists("auth_approved_admin", sess):
            return False
        with sess.begin_nested():
            row = sess.execute(
                text(
                    """
                    SELECT u.id, u.email
                      FROM "user" u
                      JOIN auth_approved_admin aa
                        ON LOWER(TRIM(aa.email)) = LOWER(TRIM(u.email))
                     WHERE u.id = :uid
                       AND LOWER(CAST(u.is_active AS TEXT)) IN ('1', 'true', 't')
                       AND LOWER(CAST(aa.active AS TEXT)) IN ('1', 'true', 't')
                     LIMIT 1
                    """
                ),
                {"uid": uid},
            ).first()
            return bool(row and row.email)
    except Exception:
        return False


def is_authorised_platform_admin(session=None) -> bool:
    """Return True strictly for an authenticated, active, approved platform administrator.

    Re-verifies the authenticated Flask-Login user directly against the active
    ``user`` record and the active ``auth_approved_admin`` allowlist on every
    check. Never trusts stale session flags (``session['is_admin']``,
    ``session['role']``), ``user.role``, ``auth_subject_admin``, Franchise
    registrations, controllers, auditors, or programme-level roles.
    """
    if not (current_user and getattr(current_user, "is_authenticated", False)):
        return False

    raw_uid = getattr(current_user, "id", None)
    try:
        uid = int(raw_uid)
    except (TypeError, ValueError):
        return False
    if uid <= 0:
        return False

    # Reject desynchronised/stale session cookies whose user_id disagrees with current_user
    sess_uid = flask_session.get("user_id")
    if sess_uid is not None:
        try:
            if int(sess_uid) != uid:
                return False
        except (TypeError, ValueError):
            return False

    sess = session or db.session
    try:
        if not _table_exists("auth_approved_admin", sess):
            return False
        with sess.begin_nested():
            row = sess.execute(
                text(
                    """
                    SELECT u.id, u.email
                      FROM "user" u
                      JOIN auth_approved_admin aa
                        ON LOWER(TRIM(aa.email)) = LOWER(TRIM(u.email))
                     WHERE u.id = :uid
                       AND LOWER(CAST(u.is_active AS TEXT)) IN ('1', 'true', 't')
                       AND LOWER(CAST(aa.active AS TEXT)) IN ('1', 'true', 't')
                     LIMIT 1
                    """
                ),
                {"uid": uid},
            ).first()
            if not row or not row.email:
                return False
            auth_email = str(row.email).strip().lower()
            sess_email = (flask_session.get("email") or "").strip().lower()
            if sess_email and sess_email != auth_email:
                return False
            return True
    except Exception:
        return False


def current_admin_actor_key(session=None) -> str | None:
    """Stable short key identifying the currently verified platform administrator."""
    if not is_authorised_platform_admin(session=session):
        return None
    uid = getattr(current_user, "id", None)
    if uid is not None:
        try:
            return str(int(uid))
        except (TypeError, ValueError):
            return None
    return None


def _dialect_name(session) -> str:
    try:
        bind = session.get_bind()
        return getattr(getattr(bind, "dialect", None), "name", "") or ""
    except Exception:
        return ""


def _table_exists(table_name: str, session) -> bool:
    """Safely check whether a table exists in the active search_path."""
    try:
        with session.begin_nested():
            dialect = _dialect_name(session)
            if dialect == "sqlite":
                row = session.execute(
                    text("SELECT 1 FROM sqlite_master WHERE type='table' AND name=:t LIMIT 1"),
                    {"t": table_name},
                ).first()
                return row is not None
            reg = session.execute(
                text("SELECT to_regclass(:t)"),
                {"t": table_name},
            ).scalar()
            return reg is not None
    except Exception:
        return False


def _clean_country_code(country_code: str | None) -> str | None:
    cc = (country_code or "").strip().upper()
    if len(cc) == 2 and cc.isascii() and cc.isalpha():
        return cc
    return None


def _clean_text(value: str | None, max_len: int = 120) -> str | None:
    if value is None:
        return None
    cleaned = " ".join(str(value).strip().split())
    if not cleaned:
        return None
    return cleaned[:max_len]


def _resolve_user_name(user_id: int | None, explicit_name: str | None, session) -> str:
    cleaned = _clean_text(explicit_name, max_len=120)
    if cleaned:
        return cleaned
    if user_id is not None:
        try:
            with session.begin_nested():
                row = session.execute(
                    text('SELECT name, email FROM "user" WHERE id = :uid LIMIT 1'),
                    {"uid": int(user_id)},
                ).first()
                if row:
                    if row.name and str(row.name).strip():
                        return _clean_text(row.name, max_len=120) or "AIT User"
                    if row.email and "@" in str(row.email):
                        local = str(row.email).split("@", 1)[0]
                        pretty = local.replace(".", " ").replace("_", " ").title()
                        return _clean_text(pretty, max_len=120) or "AIT User"
        except Exception:
            pass
    return "AIT User"


def _resolve_country_display(country_code: str | None, session) -> tuple[str | None, str | None]:
    cc = _clean_country_code(country_code)
    if not cc:
        return None, None
    country_name = None
    try:
        with session.begin_nested():
            if _table_exists("ref_country_currency", session):
                name = session.execute(
                    text(
                        "SELECT name FROM ref_country_currency "
                        "WHERE UPPER(alpha2) = :cc LIMIT 1"
                    ),
                    {"cc": cc},
                ).scalar()
                country_name = _clean_text(name, max_len=100)
    except Exception:
        country_name = None
    return cc, (country_name or cc)


def _lookup_user_recorded_country(user_id: int | None, session) -> str | None:
    """Return an explicitly recorded country_code from the user's enrolments, if any."""
    if user_id is None:
        return None
    try:
        with session.begin_nested():
            if not _table_exists("user_enrollment", session):
                return None
            row = session.execute(
                text(
                    """
                    SELECT country_code
                      FROM user_enrollment
                     WHERE user_id = :uid
                       AND country_code IS NOT NULL
                       AND TRIM(country_code) <> ''
                     ORDER BY CASE WHEN status IN ('active', 'paid') THEN 0 ELSE 1 END,
                              id DESC
                     LIMIT 1
                    """
                ),
                {"uid": int(user_id)},
            ).first()
            if row and row.country_code:
                return _clean_country_code(row.country_code)
    except Exception:
        return None
    return None


def _resolve_programme_display(
    programme_slug: str | None = None,
    subject_id: int | None = None,
    session=None,
) -> tuple[str | None, str | None, int | None]:
    """Return (slug, friendly_name, subject_id) strictly from recorded programme data."""
    slug = (programme_slug or "").strip().lower() or None
    sid = int(subject_id) if subject_id is not None else None
    name = None

    if session is not None and _table_exists("auth_subject", session):
        try:
            with session.begin_nested():
                row = None
                if sid is not None:
                    row = session.execute(
                        text("SELECT id, slug, name FROM auth_subject WHERE id = :sid LIMIT 1"),
                        {"sid": sid},
                    ).first()
                elif slug:
                    row = session.execute(
                        text(
                            "SELECT id, slug, name FROM auth_subject "
                            "WHERE LOWER(slug) = :slug LIMIT 1"
                        ),
                        {"slug": slug},
                    ).first()
                if row:
                    sid = int(row.id)
                    slug = (row.slug or slug or "").strip().lower() or None
                    name = _clean_text(row.name, max_len=120)
        except Exception:
            pass

    if slug in ("billing", "metro_billing"):
        name = "Property Management"
    elif not name and slug:
        name = _PROGRAMME_FALLBACK_NAMES.get(slug) or slug.replace("_", " ").title()

    return slug, name, sid


def _get_setting_json(key: str, session) -> dict[str, Any] | None:
    if not _table_exists("system_settings", session):
        return None
    try:
        with session.begin_nested():
            raw = session.execute(
                text("SELECT value FROM system_settings WHERE key = :k LIMIT 1"),
                {"k": key},
            ).scalar()
            if not raw:
                return None
            parsed = json.loads(raw)
            return parsed if isinstance(parsed, dict) else None
    except Exception:
        return None


def _set_setting_json(key: str, payload: dict[str, Any], session) -> bool:
    if not _table_exists("system_settings", session):
        return False
    encoded = json.dumps(payload, separators=(",", ":"), sort_keys=True)
    if len(encoded) > 255:
        logger.warning("Refusing to write oversized system_settings payload for key=%s", key)
        return False
    try:
        with session.begin_nested():
            updated = session.execute(
                text(
                    "UPDATE system_settings "
                    "SET value = :val, updated_at = CURRENT_TIMESTAMP "
                    "WHERE key = :k"
                ),
                {"k": key, "val": encoded},
            ).rowcount
            if not updated:
                session.execute(
                    text(
                        "INSERT INTO system_settings (key, value, updated_at) "
                        "VALUES (:k, :val, CURRENT_TIMESTAMP)"
                    ),
                    {"k": key, "val": encoded},
                )
        session.commit()
        return True
    except Exception:
        logger.exception("Failed to save system_settings key=%s", key)
        try:
            session.rollback()
        except Exception:
            pass
        return False


def get_notification_settings(session=None) -> dict[str, bool]:
    """Return global admin notification settings with safe defaults."""
    sess = session or db.session
    stored = _get_setting_json(SETTINGS_KEY, sess) or {}
    return {
        "registration": bool(stored.get("registration", DEFAULT_NOTIFICATION_SETTINGS["registration"])),
        "login": bool(stored.get("login", DEFAULT_NOTIFICATION_SETTINGS["login"])),
        "enrolment": bool(stored.get("enrolment", DEFAULT_NOTIFICATION_SETTINGS["enrolment"])),
        "sound": bool(stored.get("sound", DEFAULT_NOTIFICATION_SETTINGS["sound"])),
    }


def save_notification_settings(settings_in: dict[str, Any], session=None) -> dict[str, bool]:
    """Persist global admin notification settings in system_settings."""
    sess = session or db.session
    normalised = {
        "registration": bool(settings_in.get("registration", False)),
        "login": bool(settings_in.get("login", False)),
        "enrolment": bool(settings_in.get("enrolment", False)),
        "sound": bool(settings_in.get("sound", False)),
    }
    _set_setting_json(SETTINGS_KEY, normalised, sess)
    return normalised


def get_admin_last_read_id(admin_actor_key: str | None, session=None) -> int:
    """Return the last read activity event ID for the given administrator."""
    if not admin_actor_key:
        return 0
    sess = session or db.session
    data = _get_setting_json(f"{ADMIN_READ_KEY_PREFIX}{admin_actor_key}", sess) or {}
    try:
        return max(0, int(data.get("last_read_id", 0)))
    except (TypeError, ValueError):
        return 0


def mark_all_activity_read(
    admin_actor_key: str | None,
    up_to_id: int | None = None,
    session=None,
) -> dict[str, int]:
    """Mark activity notifications up to ``up_to_id`` (or latest) as read for an admin.

    Never deletes underlying ``core_audit_event`` records.
    """
    sess = session or db.session
    current_last = get_admin_last_read_id(admin_actor_key, session=sess)
    latest_id = 0
    if _table_exists("core_audit_event", sess):
        try:
            with sess.begin_nested():
                latest_id = int(
                    sess.execute(
                        text(
                            """
                            SELECT COALESCE(MAX(id), 0)
                              FROM core_audit_event
                             WHERE entity_type = :etype
                               AND action IN (:a1, :a2, :a3)
                            """
                        ),
                        {
                            "etype": ENTITY_TYPE_USER_ACTIVITY,
                            "a1": ACTION_USER_REGISTRATION,
                            "a2": ACTION_USER_LOGIN,
                            "a3": ACTION_PROGRAMME_ENROLMENT,
                        },
                    ).scalar()
                    or 0
                )
        except Exception:
            latest_id = current_last

    target_id = latest_id
    if up_to_id is not None:
        try:
            req_id = int(up_to_id)
            if req_id > 0:
                target_id = min(req_id, latest_id) if latest_id > 0 else req_id
        except (TypeError, ValueError):
            pass

    new_last = max(current_last, target_id)
    if admin_actor_key:
        _set_setting_json(
            f"{ADMIN_READ_KEY_PREFIX}{admin_actor_key}",
            {"last_read_id": new_last},
            sess,
        )

    unread = _count_unread(new_last, sess)
    return {
        "last_read_id": new_last,
        "latest_id": latest_id,
        "unread_count": unread,
    }


def _count_unread(last_read_id: int, session) -> int:
    if not _table_exists("core_audit_event", session):
        return 0
    try:
        with session.begin_nested():
            return int(
                session.execute(
                    text(
                        """
                        SELECT COUNT(*)
                          FROM core_audit_event
                         WHERE entity_type = :etype
                           AND action IN (:a1, :a2, :a3)
                           AND id > :last_read_id
                        """
                    ),
                    {
                        "etype": ENTITY_TYPE_USER_ACTIVITY,
                        "a1": ACTION_USER_REGISTRATION,
                        "a2": ACTION_USER_LOGIN,
                        "a3": ACTION_PROGRAMME_ENROLMENT,
                        "last_read_id": int(last_read_id),
                    },
                ).scalar()
                or 0
            )
    except Exception:
        return 0


def _insert_activity_event(
    *,
    action: str,
    user_id: int | None,
    entity_id: int | None,
    details_dict: dict[str, Any],
    dedupe_key: str | None = None,
    dedupe_window_seconds: int | None = None,
    session=None,
) -> int | None:
    """Fail-safe, savepoint-isolated writer for core_audit_event."""
    sess = session or db.session
    try:
        if not _table_exists("core_audit_event", sess):
            return None

        payload = dict(details_dict)
        if dedupe_key:
            payload["dedupe_key"] = dedupe_key

        with sess.begin_nested():
            # Duplicate prevention
            if dedupe_key:
                like_pattern = f'%"dedupe_key":"{dedupe_key}"%'
                like_pattern_spaced = f'%"dedupe_key": "{dedupe_key}"%'
                if dedupe_window_seconds is not None and dedupe_window_seconds > 0:
                    cutoff = datetime.now(timezone.utc).replace(tzinfo=None) - timedelta(seconds=int(dedupe_window_seconds))
                    existing = sess.execute(
                        text(
                            """
                            SELECT id
                              FROM core_audit_event
                             WHERE entity_type = :etype
                               AND action = :action
                               AND (details LIKE :p1 OR details LIKE :p2)
                               AND created_at >= :cutoff
                             ORDER BY id DESC
                             LIMIT 1
                            """
                        ),
                        {
                            "etype": ENTITY_TYPE_USER_ACTIVITY,
                            "action": action,
                            "p1": like_pattern,
                            "p2": like_pattern_spaced,
                            "cutoff": cutoff,
                        },
                    ).scalar()
                else:
                    existing = sess.execute(
                        text(
                            """
                            SELECT id
                              FROM core_audit_event
                             WHERE entity_type = :etype
                               AND action = :action
                               AND (details LIKE :p1 OR details LIKE :p2)
                             ORDER BY id DESC
                             LIMIT 1
                            """
                        ),
                        {
                            "etype": ENTITY_TYPE_USER_ACTIVITY,
                            "action": action,
                            "p1": like_pattern,
                            "p2": like_pattern_spaced,
                        },
                    ).scalar()
                if existing is not None:
                    return None

            encoded = json.dumps(payload, separators=(",", ":"), sort_keys=True)
            dialect = _dialect_name(sess)
            params = {
                "uid": int(user_id) if user_id is not None else None,
                "action": action,
                "etype": ENTITY_TYPE_USER_ACTIVITY,
                "eid": int(entity_id) if entity_id is not None else None,
                "details": encoded,
                "now": datetime.now(timezone.utc).replace(tzinfo=None),
            }
            if dialect == "sqlite":
                sess.execute(
                    text(
                        """
                        INSERT INTO core_audit_event
                            (organization_id, user_id, action, entity_type, entity_id, details, created_at)
                        VALUES (NULL, :uid, :action, :etype, :eid, :details, :now)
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
                            (organization_id, user_id, action, entity_type, entity_id, details, created_at)
                        VALUES (NULL, :uid, :action, :etype, :eid, :details, :now)
                        RETURNING id
                        """
                    ),
                    params,
                ).scalar()

        sess.commit()
        return int(new_id) if new_id is not None else None
    except Exception:
        logger.exception("Global user activity notification write failed (action=%s)", action)
        try:
            sess.rollback()
        except Exception:
            pass
        return None


def record_user_registration(
    user_id: int,
    *,
    user_name: str | None = None,
    country_code: str | None = None,
    programme_slug: str | None = None,
    session=None,
) -> int | None:
    """Record a New User Registration notification event (deduped once per user)."""
    sess = session or db.session
    try:
        uid = int(user_id)
        display_name = _resolve_user_name(uid, user_name, sess)
        cc, country_name = _resolve_country_display(country_code, sess)
        slug, prog_name, _sid = _resolve_programme_display(programme_slug=programme_slug, session=sess)

        details = {
            "user_name": display_name,
            "country_code": cc,
            "country_name": country_name,
            "programme_slug": slug,
            "programme_name": prog_name,
        }
        return _insert_activity_event(
            action=ACTION_USER_REGISTRATION,
            user_id=uid,
            entity_id=uid,
            details_dict=details,
            dedupe_key=f"reg:{uid}",
            session=sess,
        )
    except Exception:
        logger.exception("record_user_registration failed for user_id=%r", user_id)
        return None


def record_user_login(
    user_id: int,
    *,
    user_name: str | None = None,
    country_code: str | None = None,
    programme_slug: str | None = None,
    session=None,
) -> int | None:
    """Record a Successful User Login notification event.

    Uses a short dedupe window to prevent double-submit duplicates while
    capturing genuine separate logins. Never called for failed logins,
    page refreshes, or session renewals.
    """
    sess = session or db.session
    try:
        uid = int(user_id)
        display_name = _resolve_user_name(uid, user_name, sess)
        recorded_cc = _clean_country_code(country_code) or _lookup_user_recorded_country(uid, sess)
        cc, country_name = _resolve_country_display(recorded_cc, sess)
        slug, prog_name, _sid = _resolve_programme_display(programme_slug=programme_slug, session=sess)

        details = {
            "user_name": display_name,
            "country_code": cc,
            "country_name": country_name,
            "programme_slug": slug,
            "programme_name": prog_name,
        }
        return _insert_activity_event(
            action=ACTION_USER_LOGIN,
            user_id=uid,
            entity_id=uid,
            details_dict=details,
            dedupe_key=f"login:{uid}",
            dedupe_window_seconds=LOGIN_DEDUPE_WINDOW_SECONDS,
            session=sess,
        )
    except Exception:
        logger.exception("record_user_login failed for user_id=%r", user_id)
        return None


def record_programme_enrolment(
    user_id: int,
    *,
    programme_slug: str | None = None,
    subject_id: int | None = None,
    enrollment_id: int | None = None,
    user_name: str | None = None,
    country_code: Any = _UNSET,
    session=None,
) -> int | None:
    """Record a Programme Enrolment notification event (deduped once per user+programme)."""
    sess = session or db.session
    try:
        uid = int(user_id)
        slug, prog_name, resolved_sid = _resolve_programme_display(
            programme_slug=programme_slug,
            subject_id=subject_id,
            session=sess,
        )
        if not slug and resolved_sid is None:
            return None

        # Only look up country_code from user_enrollment when caller omitted country_code.
        # If caller explicitly passed country_code=None, respect that and do not guess.
        if country_code is _UNSET:
            cc_candidate = None
            if enrollment_id is not None and _table_exists("user_enrollment", sess):
                try:
                    with sess.begin_nested():
                        row_cc = sess.execute(
                            text("SELECT country_code FROM user_enrollment WHERE id = :eid LIMIT 1"),
                            {"eid": int(enrollment_id)},
                        ).scalar()
                        cc_candidate = _clean_country_code(row_cc)
                except Exception:
                    cc_candidate = None
        else:
            cc_candidate = _clean_country_code(country_code)

        display_name = _resolve_user_name(uid, user_name, sess)
        cc, country_name = _resolve_country_display(cc_candidate, sess)

        dedupe_target = str(resolved_sid) if resolved_sid is not None else str(slug)
        details = {
            "user_name": display_name,
            "country_code": cc,
            "country_name": country_name,
            "programme_slug": slug,
            "programme_name": prog_name,
        }
        return _insert_activity_event(
            action=ACTION_PROGRAMME_ENROLMENT,
            user_id=uid,
            entity_id=int(enrollment_id) if enrollment_id is not None else resolved_sid,
            details_dict=details,
            dedupe_key=f"enrol:{uid}:{dedupe_target}",
            session=sess,
        )
    except Exception:
        logger.exception(
            "record_programme_enrolment failed for user_id=%r slug=%r sid=%r",
            user_id,
            programme_slug,
            subject_id,
        )
        return None


def _serialise_activity_row(row, last_read_id: int) -> dict[str, Any]:
    """Convert a core_audit_event row to a strictly sanitised public-safe admin DTO."""
    event_type = ACTION_TO_EVENT_TYPE.get(row.action, "login")
    raw_details: dict[str, Any] = {}
    if row.details:
        try:
            parsed = json.loads(row.details)
            if isinstance(parsed, dict):
                raw_details = parsed
        except Exception:
            raw_details = {}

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
        created_iso = created_utc.strftime("%Y-%m-%dT%H:%M:%SZ")
        display_time = created_utc.strftime("%d %b %Y, %H:%M UTC")
    else:
        created_iso = ""
        display_time = ""

    event_id = int(row.id)
    user_name = _clean_text(raw_details.get("user_name"), max_len=120) or "AIT User"
    country_code = _clean_country_code(raw_details.get("country_code"))
    country_name = _clean_text(raw_details.get("country_name"), max_len=100) if country_code else None
    programme_name = _clean_text(raw_details.get("programme_name"), max_len=120)

    return {
        "id": event_id,
        "event_type": event_type,
        "event_label": EVENT_LABELS.get(event_type, "User Activity"),
        "user_name": user_name,
        "country_code": country_code,
        "country_name": country_name,
        "programme_name": programme_name,
        "created_at": created_iso,
        "display_time": display_time,
        "is_read": event_id <= int(last_read_id),
    }


def fetch_activity_feed(
    admin_actor_key: str | None,
    *,
    after_id: int | None = None,
    limit: int = 25,
    session=None,
) -> dict[str, Any]:
    """Fetch recent activity or cursor-incremental new events for an administrator.

    - When ``after_id`` is omitted (initial load / opening bell panel): returns up to
      ``limit`` most recent events in newest-first order.
    - When ``after_id`` is supplied (lightweight polling): returns only events with
      ``id > after_id`` in oldest-first order (so live pop-ups appear chronologically).
    """
    sess = session or db.session
    safe_limit = max(1, min(int(limit or 25), 50))
    settings = get_notification_settings(session=sess)
    last_read_id = get_admin_last_read_id(admin_actor_key, session=sess)

    if not _table_exists("core_audit_event", sess):
        return {
            "admin_actor": str(admin_actor_key) if admin_actor_key else None,
            "events": [],
            "latest_id": 0,
            "last_read_id": last_read_id,
            "unread_count": 0,
            "settings": settings,
        }

    events: list[dict[str, Any]] = []
    latest_id = 0
    unread_count = 0

    try:
        with sess.begin_nested():
            latest_id = int(
                sess.execute(
                    text(
                        """
                        SELECT COALESCE(MAX(id), 0)
                          FROM core_audit_event
                         WHERE entity_type = :etype
                           AND action IN (:a1, :a2, :a3)
                        """
                    ),
                    {
                        "etype": ENTITY_TYPE_USER_ACTIVITY,
                        "a1": ACTION_USER_REGISTRATION,
                        "a2": ACTION_USER_LOGIN,
                        "a3": ACTION_PROGRAMME_ENROLMENT,
                    },
                ).scalar()
                or 0
            )

            unread_count = int(
                sess.execute(
                    text(
                        """
                        SELECT COUNT(*)
                          FROM core_audit_event
                         WHERE entity_type = :etype
                           AND action IN (:a1, :a2, :a3)
                           AND id > :last_read_id
                        """
                    ),
                    {
                        "etype": ENTITY_TYPE_USER_ACTIVITY,
                        "a1": ACTION_USER_REGISTRATION,
                        "a2": ACTION_USER_LOGIN,
                        "a3": ACTION_PROGRAMME_ENROLMENT,
                        "last_read_id": last_read_id,
                    },
                ).scalar()
                or 0
            )

            if after_id is not None:
                rows = sess.execute(
                    text(
                        """
                        SELECT id, action, details, created_at
                          FROM core_audit_event
                         WHERE entity_type = :etype
                           AND action IN (:a1, :a2, :a3)
                           AND id > :after_id
                         ORDER BY id ASC
                         LIMIT :lim
                        """
                    ),
                    {
                        "etype": ENTITY_TYPE_USER_ACTIVITY,
                        "a1": ACTION_USER_REGISTRATION,
                        "a2": ACTION_USER_LOGIN,
                        "a3": ACTION_PROGRAMME_ENROLMENT,
                        "after_id": int(after_id),
                        "lim": safe_limit,
                    },
                ).fetchall()
            else:
                rows = sess.execute(
                    text(
                        """
                        SELECT id, action, details, created_at
                          FROM core_audit_event
                         WHERE entity_type = :etype
                           AND action IN (:a1, :a2, :a3)
                         ORDER BY id DESC
                         LIMIT :lim
                        """
                    ),
                    {
                        "etype": ENTITY_TYPE_USER_ACTIVITY,
                        "a1": ACTION_USER_REGISTRATION,
                        "a2": ACTION_USER_LOGIN,
                        "a3": ACTION_PROGRAMME_ENROLMENT,
                        "lim": safe_limit,
                    },
                ).fetchall()

            events = [_serialise_activity_row(r, last_read_id) for r in rows]
    except Exception:
        logger.exception("fetch_activity_feed failed")

    return {
        "admin_actor": str(admin_actor_key) if admin_actor_key else None,
        "events": events,
        "latest_id": latest_id,
        "last_read_id": last_read_id,
        "unread_count": unread_count,
        "settings": settings,
    }
