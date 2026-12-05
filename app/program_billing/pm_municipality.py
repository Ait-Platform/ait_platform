"""Property Management South Africa launch & municipality support policy.

Automated municipal tariff calculations, reconciliation and METSOA are currently
configured for eThekwini Municipality only. Users in other municipalities can
register and use Property Management fully (properties, owners, tenants, leases,
rental accounts, payments, independently calculated utility charges in tenant
ledgers, and Tenant Statements of Account).

Storage design (zero schema migrations):
- Registration municipality is carried in session (`pm_municipality`) and persisted
  in `user_enrollment.price_version` as `pm-tariff:<municipality>` for `billing`
  enrollments.
- Municipality selection at registration NEVER permanently locks a manager to one
  municipality across all properties: managers can set a property-level municipality
  context in session (`pm_property_municipalities`), and existing properties with
  configured meters or municipal accounts retain automated eThekwini utilities.
- Underlying international country and currency architecture (`ref_country_currency`,
  `resolve_pm_local_currency`, `activate_pm_enrollment`) remains intact for future
  expansion.
"""
from __future__ import annotations

from typing import Optional

from flask import abort, has_request_context, session as flask_session
from sqlalchemy import text

PM_LAUNCH_COUNTRY_CODE = "ZA"
PM_LAUNCH_COUNTRY_NAME = "South Africa"
PM_LAUNCH_CURRENCY_CODE = "ZAR"

MUNICIPALITY_ETHEKWINI = "ethekwini"
MUNICIPALITY_OTHER = "other"

MUNICIPALITY_OPTIONS = (
    (MUNICIPALITY_ETHEKWINI, "eThekwini Municipality"),
    (MUNICIPALITY_OTHER, "Other Municipality"),
)

_MUNICIPALITY_LABELS = dict(MUNICIPALITY_OPTIONS)

UNSUPPORTED_MUNICIPALITY_MESSAGE = (
    "Automated municipal tariff calculations, reconciliation and METSOA are currently "
    "configured for eThekwini Municipality only. For properties in other municipalities, "
    "calculate utility charges independently and capture them directly in your tenants' "
    "accounts via the Ledger Hub."
)


def normalize_municipality(value: Optional[str]) -> Optional[str]:
    raw = (value or "").strip().lower()
    if not raw:
        return None
    if raw in ("ethekwini", "ethekwini municipality", "durban"):
        return MUNICIPALITY_ETHEKWINI
    if raw in ("other", "other municipality"):
        return MUNICIPALITY_OTHER
    return None


def municipality_label(code: Optional[str]) -> str:
    norm = normalize_municipality(code)
    return _MUNICIPALITY_LABELS.get(norm or "", "Not specified")


def municipality_supports_automated_utilities(code: Optional[str]) -> bool:
    norm = normalize_municipality(code)
    # Only eThekwini Municipality is currently configured for automated municipal tariffs,
    # reconciliation and METSOA. Unknown/legacy None defaults to supported to protect
    # pre-existing eThekwini accounts created before municipality capture was introduced.
    return norm != MUNICIPALITY_OTHER


def encode_enrollment_municipality(municipality: Optional[str]) -> str:
    norm = normalize_municipality(municipality)
    if norm:
        return f"pm-tariff:{norm}"
    return "pm-tariff"


def decode_enrollment_municipality(price_version: Optional[str]) -> Optional[str]:
    raw = (price_version or "").strip().lower()
    if raw.startswith("pm-tariff:"):
        return normalize_municipality(raw.split(":", 1)[1])
    return None


def _table_exists(name: str, db_session) -> bool:
    try:
        with db_session.begin_nested():
            return db_session.execute(text("SELECT to_regclass(:name)"), {"name": name}).scalar() is not None
    except Exception:
        return False


def get_user_registration_municipality(
    user_id: Optional[int],
    *,
    session_dict=None,
    db_session=None,
) -> Optional[str]:
    """Return the municipality selected by this PM user (persisted enrollment or session)."""
    if db_session is None:
        from app.extensions import db
        db_session = db.session

    if user_id is not None and _table_exists("user_enrollment", db_session) and _table_exists("auth_subject", db_session):
        try:
            with db_session.begin_nested():
                pv = db_session.execute(
                    text("""
                        SELECT ue.price_version
                          FROM user_enrollment ue
                          JOIN auth_subject s ON s.id = ue.subject_id
                         WHERE ue.user_id = :uid AND lower(s.slug) = 'billing'
                         ORDER BY ue.id DESC
                         LIMIT 1
                    """),
                    {"uid": int(user_id)},
                ).scalar()
            decoded = decode_enrollment_municipality(pv)
            if decoded:
                return decoded
        except Exception:
            pass

    sess = session_dict if session_dict is not None else (flask_session if has_request_context() else None)
    if sess is not None:
        return normalize_municipality(sess.get("pm_municipality"))
    return None


def set_property_municipality_override(
    property_id: int,
    municipality: Optional[str],
    *,
    session_dict=None,
) -> Optional[str]:
    """Set a per-property municipality context in session so managers are never locked globally."""
    norm = normalize_municipality(municipality)
    if not norm:
        return None
    sess = session_dict if session_dict is not None else (flask_session if has_request_context() else None)
    if sess is not None:
        overrides = dict(sess.get("pm_property_municipalities") or {})
        overrides[str(int(property_id))] = norm
        sess["pm_property_municipalities"] = overrides
        sess.modified = True
    return norm


def _property_has_existing_automated_utilities(property_id: int, db_session) -> bool:
    pid = int(property_id)
    if _table_exists("bil_muni_account", db_session):
        try:
            with db_session.begin_nested():
                if db_session.execute(
                    text("SELECT 1 FROM bil_muni_account WHERE property_id = :p LIMIT 1"),
                    {"p": pid},
                ).scalar():
                    return True
        except Exception:
            pass
    if _table_exists("bil_meter", db_session):
        try:
            with db_session.begin_nested():
                if db_session.execute(
                    text("SELECT 1 FROM bil_meter WHERE property_id = :p LIMIT 1"),
                    {"p": pid},
                ).scalar():
                    return True
        except Exception:
            pass
    return False


def _property_manager_id(property_id: int, db_session) -> Optional[int]:
    if not _table_exists("bil_property", db_session):
        return None
    try:
        with db_session.begin_nested():
            uid = db_session.execute(
                text("SELECT manager_id FROM bil_property WHERE id = :p"),
                {"p": int(property_id)},
            ).scalar()
        return int(uid) if uid is not None else None
    except Exception:
        return None


def resolve_property_municipality(
    property_id: int,
    *,
    user_id: Optional[int] = None,
    session_dict=None,
    db_session=None,
) -> str:
    """Resolve effective municipality context for a specific property.

    Priority:
    1. Explicit per-property municipality override in session (allows mixed-municipality portfolios).
    2. Existing automated municipal accounts/meters on the property -> eThekwini (protects existing setups).
    3. Manager's registration municipality (`user_enrollment.price_version` or `session['pm_municipality']`).
    4. Legacy pre-existing accounts without recorded municipality -> eThekwini.
    """
    if db_session is None:
        from app.extensions import db
        db_session = db.session

    sess = session_dict if session_dict is not None else (flask_session if has_request_context() else None)
    if sess is not None:
        overrides = sess.get("pm_property_municipalities")
        if isinstance(overrides, dict):
            override = normalize_municipality(overrides.get(str(int(property_id))))
            if override:
                return override

    if _property_has_existing_automated_utilities(property_id, db_session):
        return MUNICIPALITY_ETHEKWINI

    effective_uid = user_id
    if effective_uid is None:
        effective_uid = _property_manager_id(property_id, db_session)
    if effective_uid is None and has_request_context():
        try:
            from flask_login import current_user
            if getattr(current_user, "is_authenticated", False):
                effective_uid = int(current_user.id)
        except Exception:
            effective_uid = None

    reg_muni = get_user_registration_municipality(
        effective_uid,
        session_dict=sess,
        db_session=db_session,
    )
    if reg_muni:
        return reg_muni

    return MUNICIPALITY_ETHEKWINI


def property_supports_automated_utilities(
    property_id: int,
    *,
    user_id: Optional[int] = None,
    session_dict=None,
    db_session=None,
) -> bool:
    code = resolve_property_municipality(
        property_id,
        user_id=user_id,
        session_dict=session_dict,
        db_session=db_session,
    )
    return municipality_supports_automated_utilities(code)


def require_supported_municipality(
    property_id: int,
    *,
    user_id: Optional[int] = None,
    session_dict=None,
    db_session=None,
) -> str:
    """Enforce that eThekwini automated tariffs, reconciliation and METSOA cannot run on unsupported municipalities."""
    code = resolve_property_municipality(
        property_id,
        user_id=user_id,
        session_dict=session_dict,
        db_session=db_session,
    )
    if not municipality_supports_automated_utilities(code):
        abort(400, description=UNSUPPORTED_MUNICIPALITY_MESSAGE)
    return code
