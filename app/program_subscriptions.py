"""Reusable AIT Monthly Token Subscription engine (activated for Property Management).

Architecture principles:
- Extensible per-(user_id, program_slug) design; currently activated exclusively
  for Property Management (``program_slug = 'billing'``).
- Exact ``Decimal`` arithmetic throughout (``NUMERIC(12,2)``) — zero float math.
- Documented billing timezone: ``Africa/Johannesburg`` (SAST, UTC+02:00, no DST).
- Calendar-month anniversary cycle with 29/30/31 and leap-year clamping that
  preserves the original ``anniversary_day`` anchor.
- Zero negative wallet balances; zero partial subscription deductions.
- Seven-calendar-day grace period (full access with reminder), followed by
  server-enforced read-only suspension (existing data, statements, Preview,
  Print, Download, Wallet, and Purchase Tokens remain accessible).
- Approved two-tier restoration policy:
    * Within 7-day grace period: deducts due cycle and preserves original
      ``anniversary_day`` anchor.
    * After suspension: deducts ONE current monthly cycle only (no arrears
      accumulation), starts a fresh prospective calendar month from the
      restoration date, and re-anchors ``anniversary_day`` to the restoration day.
- Global activation control in ``system_settings`` defaults to OFF; activating
  or re-enabling assigns prospective commencement/renewal dates to existing
  property owners with zero retrospective deductions.
- Atomic row-level locking (``FOR UPDATE``) + DB-level unique constraints
  prevent lost wallet balances and duplicate subscription deductions under
  concurrent requests, callbacks, refreshes, or retries.
- ``ait_token_transaction`` remains the sole user-facing financial ledger.
"""
from __future__ import annotations

import calendar
import io
import json
import logging
import os
import threading
from dataclasses import dataclass
from datetime import date, datetime, timedelta, timezone
from decimal import Decimal
from typing import Any, Callable, Dict, List, Optional, Sequence, Tuple

from sqlalchemy import text
from sqlalchemy.exc import IntegrityError

from app.extensions import db
from app.program_billing.pm_pricing import (
    PM_PROGRAM_SLUG,
    classify_manager_portfolio,
    pm_pricing_config,
    wallet_supports_fractional_tokens,
)
from app.program_pricing import format_tokens, q2

PT_PROGRAM_SLUG = "mechanic"
PT_PROGRAM_LABEL = "ProTrade"


def _load_pt_pricing_config(session=None, *, seed: bool = False):
    from app.program_mechanic.pt_pricing import pt_pricing_config

    return pt_pricing_config(session=session, seed=seed)

try:
    from zoneinfo import ZoneInfo
except ImportError:  # pragma: no cover
    ZoneInfo = None  # type: ignore

logger = logging.getLogger(__name__)

BILLING_TIMEZONE_NAME = "Africa/Johannesburg"
SAST_FALLBACK_TZ = timezone(timedelta(hours=2))

GRACE_PERIOD_DAYS = 7
REMINDER_LEAD_DAYS = 7

CONTROL_SETTINGS_KEY = "pm_monthly_subscription_control"
SCHEDULE_STATUS_SETTINGS_KEY = "pm_monthly_subscription_schedule_status"
SWEEP_ADVISORY_LOCK_KEY = "ait_pm_monthly_subscription_sweep"
PT_CONTROL_SETTINGS_KEY = "pt_monthly_subscription_control"
PT_SCHEDULE_STATUS_SETTINGS_KEY = "pt_monthly_subscription_schedule_status"
PT_SWEEP_ADVISORY_LOCK_KEY = "ait_pt_monthly_subscription_sweep"
SCHEDULE_UTC_CRON = "15 22 * * *"
SCHEDULE_SAST_DISPLAY = "00:15 SAST (daily)"
SCHEDULE_UTC_DISPLAY = "22:15 UTC (preceding day)"
SCHEDULER_SERVICE_NAME = "ait-subscription-scheduler"
SHARED_SCHEDULER_CLI_COMMAND = "flask run-programme-subscriptions"

_SWEEP_THREAD_LOCK = threading.Lock()
_SWEEP_THREAD_LOCKS_GUARD = threading.Lock()
_SWEEP_THREAD_LOCKS: Dict[str, threading.Lock] = {}

ACTIVE_SUBSCRIPTION_PROGRAMMES = frozenset({PM_PROGRAM_SLUG, PT_PROGRAM_SLUG})

STATUS_LABELS = {
    "not_commenced": "Not Commenced",
    "active": "Active",
    "grace_period": "Grace Period",
    "suspended": "Suspended (Read-Only)",
}


@dataclass(frozen=True)
class ProgrammeSubscriptionAdapter:
    """Programme-specific adapter plugged into the shared AIT monthly subscription engine."""

    program_slug: str
    program_label: str
    control_settings_key: str
    schedule_status_settings_key: str
    sweep_advisory_lock_key: str
    qualifying_entity_label: str
    classify_portfolio: Callable[..., dict]
    load_pricing_config: Callable[..., Any]
    active_user_ids: Callable[..., List[int]]
    has_qualifying_entities: Callable[[dict], bool]
    schema_ready_check: Callable[[Any], bool]
    wallet_description_prefix: str = ""
    post_franchise_charges: bool = False


_SUBSCRIPTION_ADAPTERS: Dict[str, ProgrammeSubscriptionAdapter] = {}


def register_subscription_adapter(adapter: ProgrammeSubscriptionAdapter) -> None:
    _SUBSCRIPTION_ADAPTERS[adapter.program_slug] = adapter


def get_subscription_adapter(program_slug: str) -> ProgrammeSubscriptionAdapter:
    slug = (program_slug or "").strip().lower()
    adapter = _SUBSCRIPTION_ADAPTERS.get(slug)
    if adapter is None:
        raise ValueError(f"Unregistered subscription programme: {program_slug}")
    return adapter


def registered_subscription_programmes() -> Tuple[str, ...]:
    return tuple(_SUBSCRIPTION_ADAPTERS.keys())


def billing_tz():
    if ZoneInfo is not None:
        try:
            return ZoneInfo(BILLING_TIMEZONE_NAME)
        except Exception:
            pass
    return SAST_FALLBACK_TZ


def billing_now(now_utc: Optional[datetime] = None) -> datetime:
    base = now_utc or datetime.now(timezone.utc)
    if base.tzinfo is None:
        base = base.replace(tzinfo=timezone.utc)
    return base.astimezone(billing_tz())


def billing_today(now_utc: Optional[datetime] = None) -> date:
    return billing_now(now_utc).date()


def add_calendar_month(base_date: date, anniversary_day: int, months: int = 1) -> date:
    """Advance ``base_date`` by ``months`` calendar months while honouring ``anniversary_day``.

    When a target month has fewer days than ``anniversary_day`` (e.g. 29/30/31 in Feb
    or 31 in Apr), clamps to the final calendar day of that month without mutating
    the original ``anniversary_day`` anchor.
    """
    anchor = max(1, min(int(anniversary_day), 31))
    total_months = (base_date.year * 12 + (base_date.month - 1)) + int(months)
    target_year, target_month_zero = divmod(total_months, 12)
    target_month = target_month_zero + 1
    last_day = calendar.monthrange(target_year, target_month)[1]
    return date(target_year, target_month, min(anchor, last_day))


def format_decimal_2dp(value: Any) -> str:
    return f"{q2(value or Decimal('0.00')):.2f}"


def _table_exists(name: str, session) -> bool:
    try:
        with session.begin_nested():
            return session.execute(text("SELECT to_regclass(:n)"), {"n": name}).scalar() is not None
    except Exception:
        return False


def subscription_schema_ready(session=None) -> bool:
    sess = session or db.session
    return (
        wallet_supports_fractional_tokens(sess)
        and _table_exists("ait_program_subscription", sess)
        and _table_exists("ait_program_subscription_period", sess)
    )


def protrade_document_supports_subscription(session=None) -> bool:
    """Return True when protrade_document allows NULL token_transaction_id (migration 024)
    or when protrade_document is absent in an isolated subscription-only schema.
    """
    sess = session or db.session
    if not _table_exists("protrade_document", sess):
        return True
    try:
        with sess.begin_nested():
            attnotnull = sess.execute(
                text(
                    """
                    SELECT attnotnull
                      FROM pg_attribute
                     WHERE attrelid = to_regclass('protrade_document')
                       AND attname = 'token_transaction_id'
                       AND NOT attisdropped
                     LIMIT 1
                    """
                )
            ).scalar()
        return attnotnull is False
    except Exception:
        return False


def pt_business_identity_prerequisites(session=None) -> Dict[str, Any]:
    """Verify ProTrade migration 023 (`protrade_business` + `mech_shops.business_id`) and zero unlinked active shops."""
    sess = session or db.session
    try:
        with sess.begin_nested():
            has_shops = sess.execute(text("SELECT to_regclass('mech_shops')")).scalar() is not None
    except Exception:
        has_shops = False
    if not has_shops:
        return {"schema_ready": True, "unlinked_active_shops": 0, "ready": True}
    try:
        with sess.begin_nested():
            has_biz = sess.execute(text("SELECT to_regclass('protrade_business')")).scalar() is not None
    except Exception:
        has_biz = False
    if not has_biz:
        return {"schema_ready": False, "unlinked_active_shops": None, "ready": False}
    try:
        with sess.begin_nested():
            has_col = (
                sess.execute(
                    text("""
                        SELECT 1 FROM pg_attribute
                         WHERE attrelid = to_regclass('mech_shops')
                           AND attname = 'business_id'
                           AND NOT attisdropped
                         LIMIT 1
                    """)
                ).scalar()
                is not None
            )
            if not has_col:
                return {"schema_ready": False, "unlinked_active_shops": None, "ready": False}
            has_status = (
                sess.execute(
                    text("""
                        SELECT 1 FROM pg_attribute
                         WHERE attrelid = to_regclass('mech_shops')
                           AND attname = 'onboarding_status'
                           AND NOT attisdropped
                         LIMIT 1
                    """)
                ).scalar()
                is not None
            )
            status_clause = (
                "AND COALESCE(NULLIF(trim(onboarding_status), ''), 'active') = 'active'"
                if has_status
                else ""
            )
            unlinked = int(
                sess.execute(
                    text(f"""
                        SELECT COUNT(*)::int
                          FROM mech_shops
                         WHERE business_id IS NULL
                           AND length(trim(COALESCE(business_name, ''))) > 0
                           {status_clause}
                    """)
                ).scalar()
                or 0
            )
        return {
            "schema_ready": True,
            "unlinked_active_shops": unlinked,
            "ready": unlinked == 0,
        }
    except Exception:
        return {"schema_ready": False, "unlinked_active_shops": None, "ready": False}


def pt_commercial_activation_prerequisites(session=None) -> Dict[str, Any]:
    """Return granular migration & business-identity readiness for ProTrade commercial activation."""
    sess = session or db.session
    sub_ready = subscription_schema_ready(sess)
    doc_ready = protrade_document_supports_subscription(sess)
    biz = pt_business_identity_prerequisites(sess)
    missing: List[str] = []
    if not sub_ready:
        missing.append("Shared subscription migrations (ait_sub_001, ait_sub_002)")
    if not biz["schema_ready"]:
        missing.append("ProTrade business identity migration (protrade_business_identity_023)")
    elif not biz["ready"]:
        missing.append(
            f"{biz['unlinked_active_shops']} active ProTrade shop(s) still lack an independent business identity"
        )
    if not doc_ready:
        missing.append("ProTrade subscription document migration (protrade_subscription_documents_024)")
    return {
        "subscription_schema_ready": sub_ready,
        "business_identity_schema_ready": bool(biz["schema_ready"]),
        "unlinked_active_shops": biz["unlinked_active_shops"],
        "business_identity_ready": bool(biz["ready"]),
        "document_migration_ready": doc_ready,
        "ready": bool(sub_ready and doc_ready and biz["ready"]),
        "missing": missing,
    }


def pt_subscription_schema_ready(session=None) -> bool:
    sess = session or db.session
    return bool(pt_commercial_activation_prerequisites(sess)["ready"])


def _active_pt_operator_ids(session) -> List[int]:
    if not _table_exists("mech_shops", session):
        return []
    try:
        from app.program_mechanic.pt_pricing import business_identity_schema_ready
        if business_identity_schema_ready(session):
            rows = session.execute(
                text(
                    """
                    SELECT DISTINCT s.user_id
                      FROM mech_shops s
                      LEFT JOIN protrade_business b ON b.id = s.business_id
                     WHERE s.user_id IS NOT NULL
                       AND COALESCE(s.onboarding_status, 'active') = 'active'
                       AND (b.id IS NULL OR COALESCE(b.is_archived, false) = false)
                     ORDER BY s.user_id
                    """
                )
            ).scalars().all()
        else:
            rows = session.execute(
                text(
                    """
                    SELECT DISTINCT user_id
                      FROM mech_shops
                     WHERE user_id IS NOT NULL
                       AND COALESCE(onboarding_status, 'active') = 'active'
                     ORDER BY user_id
                    """
                )
            ).scalars().all()
        return [int(r) for r in rows if r is not None]
    except Exception:
        return []


def _classify_pt_portfolio_for_subscription(
    user_id: int,
    *,
    session=None,
    currency_code: Optional[str] = None,
) -> dict:
    """Adapt ``classify_pt_operator_portfolio`` into the shared subscription engine's summary contract."""
    from app.program_mechanic.pt_pricing import classify_pt_operator_portfolio

    sess = session or db.session
    raw = classify_pt_operator_portfolio(int(user_id), session=sess)
    cfg = raw["config"]
    franchise = raw.get("franchise") or {}
    std_tot = q2(raw["combined_standard_tariff"])
    disc_tot = q2(raw["total_discount"])
    monthly_tot = q2(raw["total_monthly_tokens"])
    margin_tot = q2(raw["total_potential_franchisee_margin"])

    clients_norm: List[dict] = []
    for idx, c in enumerate(raw.get("clients") or [], start=1):
        clients_norm.append({
            "index": idx,
            "client_key": c["client_key"],
            "business_id": c.get("business_id"),
            "label": c["label"],
            "owner_assigned": True,
            "counts_toward_commercial": True,
            "property_ids": [],
            "property_names": [],
            "property_count": int(c.get("shop_count", 0)),
            "shop_ids": list(c.get("shop_ids") or []),
            "shop_names": list(c.get("shop_names") or []),
            "shop_count": int(c.get("shop_count", 0)),
            "trades": list(c.get("trades") or []),
            "has_active_boq": bool(c.get("has_active_boq", False)),
            "meter_count": 0,
            "account_count": 0,
            "uses_utilities": False,
            "tier": c["tier"],
            "tier_label": c["tier_label"],
            "standard_tariff": q2(c["standard_tariff"]),
            "discount_pct": int(c.get("discount_pct", 0)),
            "discount_amount": q2(c.get("discount_amount", Decimal("0.00"))),
            "retained_portion": q2(c.get("discount_amount", Decimal("0.00"))),
            "ait_charge": q2(c["ait_charge"]),
            "potential_franchisee_margin": q2(c.get("potential_franchisee_margin", Decimal("0.00"))),
        })

    return {
        "program_slug": PT_PROGRAM_SLUG,
        "program_label": PT_PROGRAM_LABEL,
        "user_id": int(user_id),
        "config": cfg.to_dict(currency_code=currency_code),
        "classification": raw["classification"],
        "classification_label": raw["classification_label"],
        "independent_client_count": int(raw["independent_client_count"]),
        "qualifying_client_count": int(raw["independent_client_count"]),
        "property_count": int(raw["total_shop_count"]),
        "business_count": int(raw["independent_client_count"]),
        "shop_count": int(raw["total_shop_count"]),
        "basic_client_count": int(raw["basic_client_count"]),
        "comprehensive_client_count": int(raw["comprehensive_client_count"]),
        "qualifies_for_commercial": bool(raw["qualifies_for_commercial"]),
        "commercial_qualifying_clients": int(cfg.commercial_qualifying_clients),
        "commercial_discount_pct": int(cfg.commercial_discount_pct),
        "applied_discount_pct": int(raw["commercial_discount_pct"]),
        "is_active_franchisee": bool(franchise.get("is_active_franchisee", False)),
        "programme_franchise_enabled": bool(franchise.get("programme_enabled", False)),
        "is_franchise_eligible": bool(raw["is_eligible_franchisee"]),
        "franchisee_number": franchise.get("franchisee_number"),
        "standard_total": std_tot,
        "standard_total_display": format_tokens(std_tot),
        "standard_total_2dp": format_decimal_2dp(std_tot),
        "discount_total": disc_tot,
        "discount_total_display": format_tokens(disc_tot),
        "discount_total_2dp": format_decimal_2dp(disc_tot),
        "retained_total": disc_tot,
        "potential_franchisee_margin_total": margin_tot,
        "potential_franchisee_margin_total_display": format_tokens(margin_tot),
        "potential_franchisee_margin_total_2dp": format_decimal_2dp(margin_tot),
        "monthly_tariff": monthly_tot,
        "monthly_tariff_display": format_tokens(monthly_tot),
        "monthly_tariff_2dp": format_decimal_2dp(monthly_tot),
        "clients": clients_norm,
    }


# ---------------------------------------------------------------------------
# Global Monthly Subscription Activation Controls (default: OFF per programme)
# ---------------------------------------------------------------------------


def get_programme_subscription_control(program_slug: str, *, session=None) -> Dict[str, Any]:
    """Read global monthly subscription activation state for ``program_slug`` (default OFF)."""
    adapter = get_subscription_adapter(program_slug)
    sess = session or db.session
    default_state = {
        "program_slug": adapter.program_slug,
        "program_label": adapter.program_label,
        "enabled": False,
        "activated_date": None,
        "updated_at": None,
        "updated_by": None,
        "schema_ready": adapter.schema_ready_check(sess),
        "billing_timezone": BILLING_TIMEZONE_NAME,
    }
    if not _table_exists("system_settings", sess):
        return default_state
    try:
        with sess.begin_nested():
            raw = sess.execute(
                text("SELECT value FROM system_settings WHERE key = :k LIMIT 1"),
                {"k": adapter.control_settings_key},
            ).scalar()
        if raw:
            parsed = json.loads(raw)
            if isinstance(parsed, dict):
                default_state["enabled"] = bool(parsed.get("enabled", False))
                default_state["activated_date"] = parsed.get("activated_date")
                default_state["updated_at"] = parsed.get("updated_at")
                default_state["updated_by"] = parsed.get("updated_by")
    except Exception:
        logger.exception("Failed reading %s", adapter.control_settings_key)
    return default_state


def is_programme_monthly_billing_enabled(program_slug: str, *, session=None) -> bool:
    sess = session or db.session
    ctrl = get_programme_subscription_control(program_slug, session=sess)
    return bool(ctrl["enabled"] and ctrl["schema_ready"])


def get_pm_subscription_control(session=None) -> Dict[str, Any]:
    """Read global PM monthly subscription activation state from system_settings (default OFF)."""
    return get_programme_subscription_control(PM_PROGRAM_SLUG, session=session)


def is_pm_monthly_billing_enabled(session=None) -> bool:
    return is_programme_monthly_billing_enabled(PM_PROGRAM_SLUG, session=session)


def get_pt_subscription_control(session=None) -> Dict[str, Any]:
    """Read global ProTrade monthly subscription activation state from system_settings (default OFF)."""
    return get_programme_subscription_control(PT_PROGRAM_SLUG, session=session)


def is_pt_monthly_billing_enabled(session=None) -> bool:
    return is_programme_monthly_billing_enabled(PT_PROGRAM_SLUG, session=session)


def _save_system_setting_json(key: str, payload: dict, session) -> None:
    encoded = json.dumps(payload, separators=(",", ":"), sort_keys=True)
    if len(encoded) > 255:
        raise ValueError(f"Settings payload for {key} exceeds 255 characters")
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


def _active_property_manager_ids(session) -> List[int]:
    if not _table_exists("bil_property", session):
        return []
    cols = set(
        session.execute(
            text("SELECT column_name FROM information_schema.columns WHERE table_name = 'bil_property'")
        ).scalars().all()
    )
    archived_sql = "AND COALESCE(is_archived, false) = false" if "is_archived" in cols else ""
    rows = session.execute(
        text(f"SELECT DISTINCT manager_id FROM bil_property WHERE manager_id IS NOT NULL {archived_sql} ORDER BY manager_id")
    ).scalars().all()
    return [int(r) for r in rows if r is not None]


def set_programme_monthly_billing_enabled(
    program_slug: str,
    enabled: bool,
    *,
    actor_email: Optional[str] = None,
    as_of_date: Optional[date] = None,
    session=None,
) -> Dict[str, Any]:
    """Toggle global monthly billing ON or OFF for a registered programme.

    Safeguards:
    - Refuses activation if required database migrations are not applied.
    - When activating (or re-enabling after a pause), existing users with active
      qualifying entities receive a prospective commencement / renewal date equal to
      ``today`` (never backdated and never accumulating charges for disabled periods).
    - Preserves all existing wallet balances without deducting during the toggle.
    """
    adapter = get_subscription_adapter(program_slug)
    sess = session or db.session
    if enabled and not adapter.schema_ready_check(sess):
        raise RuntimeError(
            f"Cannot activate {adapter.program_label} monthly billing until required subscription migrations are applied."
        )

    today = as_of_date or billing_today()
    now_iso = datetime.now(timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ")
    payload = {
        "enabled": bool(enabled),
        "activated_date": today.isoformat() if enabled else None,
        "updated_at": now_iso,
        "updated_by": (actor_email or "")[:80] or None,
    }
    _save_system_setting_json(adapter.control_settings_key, payload, sess)

    prospective_initialized = 0
    rebased_after_disable = 0

    if enabled and _table_exists("ait_program_subscription", sess):
        # Existing users with active qualifying entities get prospective commencement = today
        # (NEVER backdated; zero retrospective billing).
        user_ids = adapter.active_user_ids(sess)
        for uid in user_ids:
            sub = sess.execute(
                text("""
                    SELECT id, status, commencement_date, next_renewal_date, current_period_end
                      FROM ait_program_subscription
                     WHERE user_id = :uid AND program_slug = :slug
                     FOR UPDATE
                """),
                {"uid": uid, "slug": adapter.program_slug},
            ).mappings().first()

            if sub is None:
                sess.execute(
                    text("""
                        INSERT INTO ait_program_subscription (
                            user_id, program_slug, status,
                            commencement_date, anniversary_day, next_renewal_date,
                            created_at, updated_at
                        )
                        VALUES (
                            :uid, :slug, 'not_commenced',
                            :today, :aday, :today,
                            CURRENT_TIMESTAMP, CURRENT_TIMESTAMP
                        )
                    """),
                    {
                        "uid": uid,
                        "slug": adapter.program_slug,
                        "today": today,
                        "aday": today.day,
                    },
                )
                prospective_initialized += 1
            else:
                # Rebase any stale past-due renewal dates prospectively to `today` so zero
                # retrospective cycles accrue after a pause. Never shorten an active future period.
                next_ren = sub["next_renewal_date"]
                if next_ren is not None and next_ren < today:
                    new_status = "not_commenced" if sub["status"] == "not_commenced" else "active"
                    sess.execute(
                        text("""
                            UPDATE ait_program_subscription
                               SET status = :st,
                                   anniversary_day = :aday,
                                   next_renewal_date = :today,
                                   grace_until = NULL,
                                   suspended_at = NULL,
                                   outstanding_tariff = NULL,
                                   outstanding_period_key = NULL,
                                   updated_at = CURRENT_TIMESTAMP
                             WHERE id = :sid
                        """),
                        {"st": new_status, "aday": today.day, "today": today, "sid": int(sub["id"])},
                    )
                    rebased_after_disable += 1

    sess.commit()
    result = get_programme_subscription_control(adapter.program_slug, session=sess)
    result["prospective_initialized"] = prospective_initialized
    result["rebased_after_disable"] = rebased_after_disable
    return result


def set_pm_monthly_billing_enabled(
    enabled: bool,
    *,
    actor_email: Optional[str] = None,
    as_of_date: Optional[date] = None,
    session=None,
) -> Dict[str, Any]:
    """Toggle global Property Management monthly billing ON or OFF."""
    return set_programme_monthly_billing_enabled(
        PM_PROGRAM_SLUG,
        enabled,
        actor_email=actor_email,
        as_of_date=as_of_date,
        session=session,
    )


def set_pt_monthly_billing_enabled(
    enabled: bool,
    *,
    actor_email: Optional[str] = None,
    as_of_date: Optional[date] = None,
    session=None,
) -> Dict[str, Any]:
    """Toggle global ProTrade monthly billing ON or OFF."""
    return set_programme_monthly_billing_enabled(
        PT_PROGRAM_SLUG,
        enabled,
        actor_email=actor_email,
        as_of_date=as_of_date,
        session=session,
    )


# Register Property Management and ProTrade adapters on the shared engine.
register_subscription_adapter(
    ProgrammeSubscriptionAdapter(
        program_slug=PM_PROGRAM_SLUG,
        program_label="Property Management",
        control_settings_key=CONTROL_SETTINGS_KEY,
        schedule_status_settings_key=SCHEDULE_STATUS_SETTINGS_KEY,
        sweep_advisory_lock_key=SWEEP_ADVISORY_LOCK_KEY,
        qualifying_entity_label="property",
        classify_portfolio=classify_manager_portfolio,
        load_pricing_config=pm_pricing_config,
        active_user_ids=_active_property_manager_ids,
        has_qualifying_entities=lambda s: int(s.get("property_count") or 0) > 0,
        schema_ready_check=subscription_schema_ready,
        wallet_description_prefix="",
        post_franchise_charges=True,
    )
)

register_subscription_adapter(
    ProgrammeSubscriptionAdapter(
        program_slug=PT_PROGRAM_SLUG,
        program_label=PT_PROGRAM_LABEL,
        control_settings_key=PT_CONTROL_SETTINGS_KEY,
        schedule_status_settings_key=PT_SCHEDULE_STATUS_SETTINGS_KEY,
        sweep_advisory_lock_key=PT_SWEEP_ADVISORY_LOCK_KEY,
        qualifying_entity_label="independent business",
        classify_portfolio=_classify_pt_portfolio_for_subscription,
        load_pricing_config=_load_pt_pricing_config,
        active_user_ids=_active_pt_operator_ids,
        has_qualifying_entities=lambda s: int(s.get("independent_client_count") or 0) > 0,
        schema_ready_check=pt_subscription_schema_ready,
        wallet_description_prefix="ProTrade ",
        post_franchise_charges=True,
    )
)


# ---------------------------------------------------------------------------
# Portfolio Anchor History & Snapshot Builders
# ---------------------------------------------------------------------------


def _parse_anchor_history(raw_json: Optional[str]) -> List[str]:
    if not raw_json:
        return []
    try:
        parsed = json.loads(raw_json)
        if isinstance(parsed, list):
            return [str(x) for x in parsed if x]
    except Exception:
        pass
    return []


def _updated_anchor_history(existing_keys: List[str], current_anchor: Optional[str]) -> List[str]:
    keys = list(existing_keys)
    if current_anchor and current_anchor not in keys:
        keys.append(current_anchor)
    return keys


def _serialize_config_snapshot(summary: dict, *, program_slug: str = PM_PROGRAM_SLUG) -> str:
    cfg = summary.get("config") or {}
    snap = {
        "pricing_policy_version": "commercial-growth-incentive-v2-franchise",
        "program_slug": str(summary.get("program_slug") or program_slug),
        "basic_monthly_tokens": str(q2(cfg.get("basic_monthly_tokens", 50))),
        "comprehensive_monthly_tokens": str(q2(cfg.get("comprehensive_monthly_tokens", 75))),
        "commercial_qualifying_clients": int(cfg.get("commercial_qualifying_clients", 3)),
        "commercial_discount_pct": int(cfg.get("commercial_discount_pct", 50)),
        "minimum_topup_tokens": int(cfg.get("minimum_topup_tokens", 50)),
    }
    return json.dumps(snap, separators=(",", ":"), sort_keys=True)


def _serialize_portfolio_snapshot(summary: dict) -> str:
    """Serialize immutable per-client portfolio breakdown (Franchisee SOA ready)."""
    clients_out = []
    for idx, c in enumerate(summary.get("clients") or [], start=1):
        disc_amt = str(q2(c.get("discount_amount", c.get("retained_portion", Decimal("0.00")))))
        ait_amt = str(q2(c["ait_charge"]))
        entry = {
            "index": int(c.get("index", idx)),
            "client_key": c["client_key"],
            "label": c["label"],
            "owner_assigned": bool(c.get("owner_assigned", True)),
            "counts_toward_commercial": bool(c.get("counts_toward_commercial", True)),
            "property_ids": [int(pid) for pid in (c.get("property_ids") or [])],
            "property_names": list(c.get("property_names") or []),
            "property_count": int(c.get("property_count", 0)),
            "meter_count": int(c.get("meter_count", 0)),
            "account_count": int(c.get("account_count", 0)),
            "uses_utilities": bool(c.get("uses_utilities", False)),
            "tier": c["tier"],
            "tier_label": c["tier_label"],
            "full_client_tariff": str(q2(c["standard_tariff"])),
            "commercial_discount_pct": int(c.get("discount_pct", 0)),
            "commercial_discount_amount": disc_amt,
            "ait_charge": ait_amt,
            "ait_deduction": ait_amt,
            "potential_franchisee_margin": disc_amt,
            "franchisee_margin": disc_amt,
        }
        if "business_id" in c or "shop_ids" in c:
            entry["business_id"] = c.get("business_id")
            entry["shop_ids"] = [int(sid) for sid in (c.get("shop_ids") or [])]
            entry["shop_names"] = list(c.get("shop_names") or [])
            entry["trades"] = list(c.get("trades") or [])
            entry["has_active_boq"] = bool(c.get("has_active_boq", False))
        clients_out.append(entry)
    std_tot = str(q2(summary["standard_total"]))
    disc_tot = str(q2(summary.get("discount_total", summary.get("retained_total", Decimal("0.00")))))
    ait_tot = str(q2(summary["monthly_tariff"]))
    payload = {
        "pricing_policy_version": "commercial-growth-incentive-v2-franchise",
        "program_slug": str(summary.get("program_slug") or PM_PROGRAM_SLUG),
        "classification": summary["classification"],
        "classification_label": summary["classification_label"],
        "independent_client_count": int(summary["independent_client_count"]),
        "qualifying_client_count": int(summary.get("qualifying_client_count", summary["independent_client_count"])),
        "property_count": int(summary["property_count"]),
        "qualifies_for_commercial": bool(summary.get("qualifies_for_commercial", False)),
        "commercial_qualifying_clients": int(summary.get("commercial_qualifying_clients", 3)),
        "commercial_discount_pct": int(summary.get("commercial_discount_pct", 50)),
        "applied_discount_pct": int(summary.get("applied_discount_pct", 0)),
        "is_active_franchisee": bool(summary.get("is_active_franchisee", False)),
        "programme_franchise_enabled": bool(summary.get("programme_franchise_enabled", False)),
        "is_franchise_eligible": bool(summary.get("is_franchise_eligible", False)),
        "franchisee_number": summary.get("franchisee_number"),
        "combined_standard_tariff": std_tot,
        "total_full_client_tariff": std_tot,
        "commercial_discount_amount": disc_tot,
        "actual_ait_deduction": ait_tot,
        "total_ait_deduction": ait_tot,
        "potential_franchisee_margin": disc_tot,
        "total_franchisee_margin": disc_tot,
        "clients": clients_out,
    }
    return json.dumps(payload, separators=(",", ":"), sort_keys=True)


def _subscription_tx_description(classification_label: str, *, prefix: str = "") -> str:
    return f"{prefix}{classification_label} monthly subscription"


def _ensure_and_lock_wallet(user_id: int, session) -> Tuple[int, Decimal]:
    """Ensure wallet row exists and acquire a FOR UPDATE lock, returning (wallet_id, balance)."""
    row = session.execute(
        text("SELECT id, balance FROM ait_token_wallet WHERE user_id = :uid FOR UPDATE"),
        {"uid": int(user_id)},
    ).mappings().first()
    if row is None:
        session.execute(
            text("""
                INSERT INTO ait_token_wallet (user_id, balance, created_at)
                VALUES (:uid, 0.00, CURRENT_TIMESTAMP)
                ON CONFLICT (user_id) DO NOTHING
            """),
            {"uid": int(user_id)},
        )
        row = session.execute(
            text("SELECT id, balance FROM ait_token_wallet WHERE user_id = :uid FOR UPDATE"),
            {"uid": int(user_id)},
        ).mappings().first()
    return int(row["id"]), q2(row["balance"])


def _get_or_create_locked_subscription(user_id: int, program_slug: str, session) -> dict:
    """Ensure subscription control row exists and acquire a FOR UPDATE row lock."""
    row = session.execute(
        text("""
            SELECT * FROM ait_program_subscription
             WHERE user_id = :uid AND program_slug = :slug
             FOR UPDATE
        """),
        {"uid": int(user_id), "slug": program_slug},
    ).mappings().first()
    if row is None:
        session.execute(
            text("""
                INSERT INTO ait_program_subscription (
                    user_id, program_slug, status, created_at, updated_at
                )
                VALUES (:uid, :slug, 'not_commenced', CURRENT_TIMESTAMP, CURRENT_TIMESTAMP)
                ON CONFLICT (user_id, program_slug) DO NOTHING
            """),
            {"uid": int(user_id), "slug": program_slug},
        )
        row = session.execute(
            text("""
                SELECT * FROM ait_program_subscription
                 WHERE user_id = :uid AND program_slug = :slug
                 FOR UPDATE
            """),
            {"uid": int(user_id), "slug": program_slug},
        ).mappings().first()
    return dict(row)


def _atomic_charge_or_mark_unpaid(
    *,
    sub: dict,
    user_id: int,
    program_slug: str,
    period_start: date,
    period_end: date,
    anniversary_day: int,
    billing_trigger: str,
    today: date,
    now_utc: datetime,
    commencement_date: date,
    commenced_at: datetime,
    grace_until_target: date,
    session,
) -> Dict[str, Any]:
    """Execute one idempotent atomic billing attempt under active FOR UPDATE locks.

    Guarantees:
    - Checks ``ait_program_subscription_period`` for ``(subscription_id, period_key)`` first.
    - Locks ``ait_token_wallet`` (``FOR UPDATE``) so concurrent Paystack purchases or other
      programme debits can never cause lost updates or double deductions.
    - Never creates a negative balance or partial deduction.
    - Clearly distinguishes paid vs unpaid period records via ``is_paid``, ``status``,
      ``wallet_transaction_id``, and ``deducted_at``.
    """
    sub_id = int(sub["id"])
    period_key = period_start.isoformat()
    period_ref = f"SUB-{program_slug.upper()}-{int(user_id)}-{period_key}"

    existing_period = session.execute(
        text("""
            SELECT * FROM ait_program_subscription_period
             WHERE subscription_id = :sid AND period_key = :pkey
             FOR UPDATE
        """),
        {"sid": sub_id, "pkey": period_key},
    ).mappings().first()

    if existing_period and bool(existing_period["is_paid"]):
        return {
            "outcome": "already_paid",
            "subscription_id": sub_id,
            "period_key": period_key,
            "period_reference": existing_period["period_reference"],
            "tariff_tokens": q2(existing_period["tariff_tokens"]),
            "wallet_transaction_id": int(existing_period["wallet_transaction_id"]),
        }

    # Compute live portfolio & Franchise-gated Commercial state via programme adapter
    adapter = get_subscription_adapter(program_slug)
    summary = adapter.classify_portfolio(user_id, session=session)

    required_tokens = q2(summary["monthly_tariff"])
    standard_total = q2(summary["standard_total"])
    retained_margin = q2(summary["retained_total"])
    classification = str(summary["classification"])
    classification_label = str(summary["classification_label"])
    client_count = int(summary["independent_client_count"])
    cfg_snap = _serialize_config_snapshot(summary, program_slug=adapter.program_slug)
    port_snap = _serialize_portfolio_snapshot(summary)

    wallet_id, available = _ensure_and_lock_wallet(user_id, session)

    if available >= required_tokens:
        # Atomic deduction: relative guarded SQL update under FOR UPDATE lock prevents
        # lost updates from concurrent wallet purchases or other programme deductions.
        updated_bal = session.execute(
            text("""
                UPDATE ait_token_wallet
                   SET balance = balance - :amt
                 WHERE id = :wid
                   AND balance >= :amt
             RETURNING balance
            """),
            {"amt": required_tokens, "wid": wallet_id},
        ).scalar()
        if updated_bal is None:
            # Concurrent debit reduced balance below required; treat cleanly as insufficient
            available = q2(
                session.execute(
                    text("SELECT balance FROM ait_token_wallet WHERE id = :wid"),
                    {"wid": wallet_id},
                ).scalar()
                or Decimal("0.00")
            )
        else:
            new_balance = q2(updated_bal)
            tx_desc = _subscription_tx_description(
                classification_label,
                prefix=adapter.wallet_description_prefix,
            )
            tx_id = int(
                session.execute(
                    text("""
                        INSERT INTO ait_token_transaction (wallet_id, amount, description, created_at)
                        VALUES (:wid, :amt, :desc, :created_at)
                        RETURNING id
                    """),
                    {
                        "wid": wallet_id,
                        "amt": q2(-required_tokens),
                        "desc": tx_desc,
                        "created_at": now_utc.replace(tzinfo=None),
                    },
                ).scalar_one()
            )

            if existing_period:
                # Transition existing unpaid grace/suspended period into paid
                period_id = int(existing_period["id"])
                session.execute(
                    text("""
                        UPDATE ait_program_subscription_period
                           SET period_start = :pstart,
                               period_end = :pend,
                               billing_trigger = :trig,
                               is_paid = TRUE,
                               status = 'paid',
                               classification = :cls,
                               independent_client_count = :ccnt,
                               tariff_tokens = :tariff,
                               standard_total_tokens = :std_tot,
                               retained_margin_tokens = :ret_tot,
                               config_snapshot_json = :cfg_snap,
                               portfolio_snapshot_json = :port_snap,
                               wallet_transaction_id = :txid,
                               deducted_at = :ded_at,
                               grace_until = NULL,
                               updated_at = CURRENT_TIMESTAMP
                         WHERE id = :pid
                    """),
                    {
                        "pstart": period_start,
                        "pend": period_end,
                        "trig": billing_trigger,
                        "cls": classification,
                        "ccnt": client_count,
                        "tariff": required_tokens,
                        "std_tot": standard_total,
                        "ret_tot": retained_margin,
                        "cfg_snap": cfg_snap,
                        "port_snap": port_snap,
                        "txid": tx_id,
                        "ded_at": now_utc,
                        "pid": period_id,
                    },
                )
            else:
                period_id = int(
                    session.execute(
                        text("""
                            INSERT INTO ait_program_subscription_period (
                                subscription_id, user_id, program_slug,
                                period_key, period_reference, period_start, period_end,
                                billing_trigger, is_paid, status,
                                classification, independent_client_count,
                                tariff_tokens, standard_total_tokens, retained_margin_tokens,
                                config_snapshot_json, portfolio_snapshot_json,
                                wallet_transaction_id, deducted_at, grace_until,
                                created_at, updated_at
                            )
                            VALUES (
                                :sid, :uid, :slug,
                                :pkey, :pref, :pstart, :pend,
                                :trig, TRUE, 'paid',
                                :cls, :ccnt,
                                :tariff, :std_tot, :ret_tot,
                                :cfg_snap, :port_snap,
                                :txid, :ded_at, NULL,
                                CURRENT_TIMESTAMP, CURRENT_TIMESTAMP
                            )
                            RETURNING id
                        """),
                        {
                            "sid": sub_id,
                            "uid": int(user_id),
                            "slug": program_slug,
                            "pkey": period_key,
                            "pref": period_ref,
                            "pstart": period_start,
                            "pend": period_end,
                            "trig": billing_trigger,
                            "cls": classification,
                            "ccnt": client_count,
                            "tariff": required_tokens,
                            "std_tot": standard_total,
                            "ret_tot": retained_margin,
                            "cfg_snap": cfg_snap,
                            "port_snap": port_snap,
                            "txid": tx_id,
                            "ded_at": now_utc,
                        },
                    ).scalar_one()
                )

            session.execute(
                text("""
                    UPDATE ait_program_subscription
                       SET status = 'active',
                           commenced_at = COALESCE(commenced_at, :comm_at),
                           commencement_date = COALESCE(commencement_date, :comm_date),
                           anniversary_day = :aday,
                           current_period_start = :pstart,
                           current_period_end = :pend,
                           next_renewal_date = :pend,
                           grace_until = NULL,
                           suspended_at = NULL,
                           last_paid_classification = :cls,
                           last_paid_tariff = :tariff,
                           last_deduction_at = :ded_at,
                           last_wallet_transaction_id = :txid,
                           outstanding_tariff = NULL,
                           outstanding_period_key = NULL,
                           updated_at = CURRENT_TIMESTAMP
                     WHERE id = :sid
                """),
                {
                    "comm_at": commenced_at,
                    "comm_date": commencement_date,
                    "aday": int(anniversary_day),
                    "pstart": period_start,
                    "pend": period_end,
                    "cls": classification,
                    "tariff": required_tokens,
                    "ded_at": now_utc,
                    "txid": tx_id,
                    "sid": sub_id,
                },
            )
            return {
                "outcome": "paid",
                "program_slug": program_slug,
                "subscription_id": sub_id,
                "subscription_period_id": period_id,
                "period_key": period_key,
                "period_reference": period_ref,
                "classification": classification,
                "classification_label": classification_label,
                "tariff_tokens": required_tokens,
                "new_balance": new_balance,
                "wallet_transaction_id": tx_id,
                "period_start": period_start,
                "period_end": period_end,
                "anniversary_day": int(anniversary_day),
            }

    # Insufficient tokens: NEVER allow negative balance or partial deduction
    unpaid_status = "suspended" if today > grace_until_target else "grace_period"
    shortfall = q2(required_tokens - available)
    suspended_at_val = now_utc if unpaid_status == "suspended" else None

    if existing_period:
        session.execute(
            text("""
                UPDATE ait_program_subscription_period
                   SET is_paid = FALSE,
                       status = :st,
                       classification = :cls,
                       independent_client_count = :ccnt,
                       tariff_tokens = :tariff,
                       standard_total_tokens = :std_tot,
                       retained_margin_tokens = :ret_tot,
                       config_snapshot_json = :cfg_snap,
                       portfolio_snapshot_json = :port_snap,
                       grace_until = :guntil,
                       updated_at = CURRENT_TIMESTAMP
                 WHERE id = :pid
            """),
            {
                "st": unpaid_status,
                "cls": classification,
                "ccnt": client_count,
                "tariff": required_tokens,
                "std_tot": standard_total,
                "ret_tot": retained_margin,
                "cfg_snap": cfg_snap,
                "port_snap": port_snap,
                "guntil": grace_until_target,
                "pid": int(existing_period["id"]),
            },
        )
    else:
        session.execute(
            text("""
                INSERT INTO ait_program_subscription_period (
                    subscription_id, user_id, program_slug,
                    period_key, period_reference, period_start, period_end,
                    billing_trigger, is_paid, status,
                    classification, independent_client_count,
                    tariff_tokens, standard_total_tokens, retained_margin_tokens,
                    config_snapshot_json, portfolio_snapshot_json,
                    wallet_transaction_id, deducted_at, grace_until,
                    created_at, updated_at
                )
                VALUES (
                    :sid, :uid, :slug,
                    :pkey, :pref, :pstart, :pend,
                    :trig, FALSE, :st,
                    :cls, :ccnt,
                    :tariff, :std_tot, :ret_tot,
                    :cfg_snap, :port_snap,
                    NULL, NULL, :guntil,
                    CURRENT_TIMESTAMP, CURRENT_TIMESTAMP
                )
            """),
            {
                "sid": sub_id,
                "uid": int(user_id),
                "slug": program_slug,
                "pkey": period_key,
                "pref": period_ref,
                "pstart": period_start,
                "pend": period_end,
                "trig": billing_trigger,
                "st": unpaid_status,
                "cls": classification,
                "ccnt": client_count,
                "tariff": required_tokens,
                "std_tot": standard_total,
                "ret_tot": retained_margin,
                "cfg_snap": cfg_snap,
                "port_snap": port_snap,
                "guntil": grace_until_target,
            },
        )

    session.execute(
        text("""
            UPDATE ait_program_subscription
               SET status = :st,
                   commenced_at = COALESCE(commenced_at, :comm_at),
                   commencement_date = COALESCE(commencement_date, :comm_date),
                   anniversary_day = COALESCE(anniversary_day, :aday),
                   next_renewal_date = COALESCE(next_renewal_date, :pstart),
                   grace_until = :guntil,
                   suspended_at = CASE WHEN :st = 'suspended' THEN COALESCE(suspended_at, :susp_at) ELSE NULL END,
                   outstanding_tariff = :tariff,
                   outstanding_period_key = :pkey,
                   updated_at = CURRENT_TIMESTAMP
             WHERE id = :sid
        """),
        {
            "st": unpaid_status,
            "comm_at": commenced_at,
            "comm_date": commencement_date,
            "aday": int(anniversary_day),
            "pstart": period_start,
            "guntil": grace_until_target,
            "susp_at": suspended_at_val,
            "tariff": required_tokens,
            "pkey": period_key,
            "sid": sub_id,
        },
    )
    return {
        "outcome": unpaid_status,
        "subscription_id": sub_id,
        "period_key": period_key,
        "period_reference": period_ref,
        "classification": classification,
        "classification_label": classification_label,
        "required_tokens": required_tokens,
        "available_tokens": available,
        "shortfall_tokens": shortfall,
        "grace_until": grace_until_target,
    }


def _try_post_franchise_client_charges(res: dict, session) -> None:
    """Distinct, fail-safe post-commit hook for Franchisee client charges on paid periods.

    - Strictly runs AFTER the AIT Token Wallet deduction has committed.
    - Respects each programme adapter's ``post_franchise_charges`` flag (enabled for PM and PT).
    - No-op when that programme's Franchisee Client Billing switch is OFF (default).
    - Never affects the AIT wallet if an error occurs; missing client charges are
      recoverable via ``reconcile_missing_franchise_client_charges()``.
    """
    if not isinstance(res, dict) or res.get("outcome") != "paid":
        return
    slug = str(res.get("program_slug") or PM_PROGRAM_SLUG)
    try:
        adapter = get_subscription_adapter(slug)
        if not adapter.post_franchise_charges:
            return
    except Exception:
        return
    spid = res.get("subscription_period_id")
    if not spid:
        return
    try:
        from app.franchise_client_billing import post_franchise_client_charges_for_period
        fc_res = post_franchise_client_charges_for_period(int(spid), session=session)
        if isinstance(fc_res, dict):
            res["franchise_charges_posted"] = int(fc_res.get("posted", 0))
    except Exception:
        logger.exception("Post-commit Franchisee client charge posting failed for period_id=%s", spid)
        try:
            session.rollback()
        except Exception:
            pass


# ---------------------------------------------------------------------------
# Public Lifecycle Operations (Shared Engine + PM / PT Wrappers)
# ---------------------------------------------------------------------------


def commence_programme_subscription(
    user_id: int,
    program_slug: str,
    *,
    as_of_date: Optional[date] = None,
    now_utc: Optional[datetime] = None,
    session=None,
) -> Dict[str, Any]:
    """Commence a programme's monthly subscription when the user creates their first qualifying entity.

    - No-op when that programme's global monthly billing switch is OFF.
    - Never resets or double-charges an already commenced subscription.
    - If a user is already active and just added another qualifying entity,
      reports any upcoming tariff change (applied prospectively at next renewal).
    """
    adapter = get_subscription_adapter(program_slug)
    sess = session or db.session
    if not is_programme_monthly_billing_enabled(adapter.program_slug, session=sess):
        return {"outcome": "billing_disabled"}

    utc_now = now_utc or datetime.now(timezone.utc)
    today = as_of_date or billing_today(utc_now)

    try:
        sub = _get_or_create_locked_subscription(user_id, adapter.program_slug, sess)
        if sub["status"] == "not_commenced" and sub["last_deduction_at"] is None:
            summary_check = adapter.classify_portfolio(user_id, session=sess)
            if not adapter.has_qualifying_entities(summary_check):
                sess.commit()
                return {"outcome": "no_qualifying_entities"}

            anniversary_day = int(sub["anniversary_day"] or today.day)
            comm_date = sub["commencement_date"] or today
            period_start = today
            period_end = add_calendar_month(period_start, anniversary_day)
            grace_until = period_start + timedelta(days=GRACE_PERIOD_DAYS)

            res = _atomic_charge_or_mark_unpaid(
                sub=sub,
                user_id=user_id,
                program_slug=adapter.program_slug,
                period_start=period_start,
                period_end=period_end,
                anniversary_day=anniversary_day,
                billing_trigger="commencement",
                today=today,
                now_utc=utc_now,
                commencement_date=comm_date,
                commenced_at=utc_now,
                grace_until_target=grace_until,
                session=sess,
            )
            sess.commit()
            _try_post_franchise_client_charges(res, sess)
            return res

        # Already commenced: detect mid-cycle tariff/qualification change (no immediate charge or refund!)
        summary = adapter.classify_portfolio(user_id, session=sess)
        sess.commit()

        upcoming_tariff = q2(summary["monthly_tariff"])
        paid_tariff = q2(sub["last_paid_tariff"]) if sub.get("last_paid_tariff") is not None else None
        tariff_changed = paid_tariff is not None and upcoming_tariff != paid_tariff
        return {
            "outcome": "already_commenced",
            "status": sub["status"],
            "tariff_changed": tariff_changed,
            "paid_tariff": paid_tariff,
            "upcoming_tariff": upcoming_tariff,
            "upcoming_classification_label": summary["classification_label"],
            "qualifies_for_commercial": bool(summary["qualifies_for_commercial"]),
            "is_franchise_eligible": bool(summary["is_franchise_eligible"]),
            "next_renewal_date": sub.get("next_renewal_date"),
        }
    except IntegrityError:
        sess.rollback()
        return {"outcome": "concurrent_duplicate_prevented"}
    except Exception:
        sess.rollback()
        logger.exception("commence_programme_subscription(%s) failed for user_id=%s", adapter.program_slug, user_id)
        raise


def commence_pm_subscription_on_first_property(
    user_id: int,
    *,
    as_of_date: Optional[date] = None,
    now_utc: Optional[datetime] = None,
    session=None,
) -> Dict[str, Any]:
    """Commence a Property Management monthly subscription when the user creates their first property."""
    return commence_programme_subscription(
        user_id,
        PM_PROGRAM_SLUG,
        as_of_date=as_of_date,
        now_utc=now_utc,
        session=session,
    )


def commence_pt_subscription_on_first_business(
    user_id: int,
    *,
    as_of_date: Optional[date] = None,
    now_utc: Optional[datetime] = None,
    session=None,
) -> Dict[str, Any]:
    """Commence a ProTrade monthly subscription when the user registers their first qualifying independent business."""
    return commence_programme_subscription(
        user_id,
        PT_PROGRAM_SLUG,
        as_of_date=as_of_date,
        now_utc=now_utc,
        session=session,
    )


def sync_programme_portfolio_notice(user_id: int, program_slug: str, *, session=None) -> Optional[Dict[str, Any]]:
    """Evaluate mid-cycle portfolio/Franchise tariff changes and return an upcoming-renewal notice.

    Never performs mid-cycle deductions, refunds, or pro-rata adjustments, and never mutates
    historical paid period records.
    """
    adapter = get_subscription_adapter(program_slug)
    sess = session or db.session
    if not subscription_schema_ready(sess):
        return None
    try:
        sub = sess.execute(
            text("""
                SELECT * FROM ait_program_subscription
                 WHERE user_id = :uid AND program_slug = :slug
                 LIMIT 1
            """),
            {"uid": int(user_id), "slug": adapter.program_slug},
        ).mappings().first()
        if not sub:
            return None

        summary = adapter.classify_portfolio(user_id, session=sess)
        upcoming_tariff = q2(summary["monthly_tariff"])
        paid_tariff = q2(sub["last_paid_tariff"]) if sub.get("last_paid_tariff") is not None else None
        if paid_tariff is not None and upcoming_tariff != paid_tariff and sub["status"] == "active":
            notice_text = (
                f"Your portfolio classification is now {summary['classification_label']} "
                f"({format_tokens(upcoming_tariff)} tokens/month), effective at your next monthly renewal."
            )
            if summary["qualifies_for_commercial"]:
                notice_text = (
                    f"You now qualify for the Commercial Franchisee discount "
                    f"({summary['commercial_discount_pct']}% off combined standard tariffs): "
                    f"{format_tokens(upcoming_tariff)} tokens/month, effective at your next monthly renewal."
                )
            elif sub.get("last_paid_classification") == "commercial" and summary["is_franchise_eligible"]:
                notice_text = (
                    f"Your portfolio is currently below the Commercial Franchisee threshold "
                    f"({summary['qualifying_client_count']} of {summary['commercial_qualifying_clients']} independent clients). "
                    f"Standard combined tariff of {format_tokens(upcoming_tariff)} tokens/month will apply at your next renewal."
                )
            return {
                "paid_tariff": paid_tariff,
                "upcoming_tariff": upcoming_tariff,
                "upcoming_tariff_display": format_tokens(upcoming_tariff),
                "classification_label": summary["classification_label"],
                "qualifies_for_commercial": bool(summary["qualifies_for_commercial"]),
                "is_franchise_eligible": bool(summary["is_franchise_eligible"]),
                "notice_text": notice_text,
                "next_renewal_date": sub.get("next_renewal_date"),
            }
        return None
    except Exception:
        sess.rollback()
        return None


def sync_pm_portfolio_anchor_and_notice(user_id: int, *, session=None) -> Optional[Dict[str, Any]]:
    return sync_programme_portfolio_notice(user_id, PM_PROGRAM_SLUG, session=session)


def sync_pt_portfolio_notice(user_id: int, *, session=None) -> Optional[Dict[str, Any]]:
    return sync_programme_portfolio_notice(user_id, PT_PROGRAM_SLUG, session=session)


def process_user_subscription(
    user_id: int,
    *,
    program_slug: str = PM_PROGRAM_SLUG,
    as_of_date: Optional[date] = None,
    now_utc: Optional[datetime] = None,
    session=None,
) -> Dict[str, Any]:
    """Process one user's subscription lifecycle atomically (renewal, grace transition, or restoration).

    Enforces:
    - No-op when that programme's global billing switch is OFF.
    - No-op for users who have 0 qualifying entities and never commenced.
    - Grace period restoration retains original ``anniversary_day``.
    - Post-suspension restoration charges ONE prospective cycle from ``today`` and
      re-anchors ``anniversary_day = today.day`` (zero arrears accumulation).
    """
    sess = session or db.session
    if program_slug not in _SUBSCRIPTION_ADAPTERS:
        return {"outcome": "programme_inactive"}
    adapter = get_subscription_adapter(program_slug)
    if not is_programme_monthly_billing_enabled(adapter.program_slug, session=sess):
        return {"outcome": "billing_disabled"}

    utc_now = now_utc or datetime.now(timezone.utc)
    today = as_of_date or billing_today(utc_now)

    try:
        sub = sess.execute(
            text("""
                SELECT * FROM ait_program_subscription
                 WHERE user_id = :uid AND program_slug = :slug
                 FOR UPDATE
            """),
            {"uid": int(user_id), "slug": adapter.program_slug},
        ).mappings().first()
        if sub is None:
            return {"outcome": "not_commenced"}
        sub = dict(sub)
        status = sub["status"]

        # 1) Prospective commencement for existing users initialized when Admin turned billing ON
        if status == "not_commenced":
            due_date = sub.get("next_renewal_date")
            if due_date is None or today < due_date:
                return {"outcome": "not_due_yet"}
            # Ensure user still has at least one active qualifying entity
            entity_summary = adapter.classify_portfolio(user_id, session=sess)
            if not adapter.has_qualifying_entities(entity_summary):
                return {"outcome": "no_active_properties" if adapter.program_slug == PM_PROGRAM_SLUG else "no_active_businesses"}
            # Prospective cycle starts today (never backdated)
            p_start = today
            aday = int(sub.get("anniversary_day") or today.day)
            p_end = add_calendar_month(p_start, aday)
            g_until = p_start + timedelta(days=GRACE_PERIOD_DAYS)
            res = _atomic_charge_or_mark_unpaid(
                sub=sub,
                user_id=user_id,
                program_slug=adapter.program_slug,
                period_start=p_start,
                period_end=p_end,
                anniversary_day=aday,
                billing_trigger="commencement",
                today=today,
                now_utc=utc_now,
                commencement_date=p_start,
                commenced_at=utc_now,
                grace_until_target=g_until,
                session=sess,
            )
            sess.commit()
            _try_post_franchise_client_charges(res, sess)
            return res

        # 2) Active subscription: check if renewal is due
        if status == "active":
            due_date = sub.get("next_renewal_date")
            if due_date is None or today < due_date:
                return {"outcome": "active_current", "next_renewal_date": due_date}
            aday = int(sub.get("anniversary_day") or due_date.day)
            g_until = due_date + timedelta(days=GRACE_PERIOD_DAYS)

            # If sweep was delayed past grace window and user still hasn't been billed,
            # check wallet first: if affordable and within grace, keep anchor; if past grace,
            # check whether restoration (prospective) or suspension applies.
            if today > g_until:
                wallet_id, avail = _ensure_and_lock_wallet(user_id, sess)
                summary = adapter.classify_portfolio(user_id, session=sess)
                req = q2(summary["monthly_tariff"])
                if avail >= req:
                    p_start = today
                    new_aday = today.day
                    p_end = add_calendar_month(p_start, new_aday)
                    res = _atomic_charge_or_mark_unpaid(
                        sub=sub,
                        user_id=user_id,
                        program_slug=adapter.program_slug,
                        period_start=p_start,
                        period_end=p_end,
                        anniversary_day=new_aday,
                        billing_trigger="restoration",
                        today=today,
                        now_utc=utc_now,
                        commencement_date=sub.get("commencement_date") or p_start,
                        commenced_at=sub.get("commenced_at") or utc_now,
                        grace_until_target=g_until,
                        session=sess,
                    )
                    sess.commit()
                    _try_post_franchise_client_charges(res, sess)
                    return res

            p_start = due_date
            p_end = add_calendar_month(p_start, aday)
            res = _atomic_charge_or_mark_unpaid(
                sub=sub,
                user_id=user_id,
                program_slug=adapter.program_slug,
                period_start=p_start,
                period_end=p_end,
                anniversary_day=aday,
                billing_trigger="renewal",
                today=today,
                now_utc=utc_now,
                commencement_date=sub.get("commencement_date") or p_start,
                commenced_at=sub.get("commenced_at") or utc_now,
                grace_until_target=g_until,
                session=sess,
            )
            sess.commit()
            _try_post_franchise_client_charges(res, sess)
            return res

        # 3) Grace Period: retain original anniversary anchor if paid within grace;
        #    transition to suspended once today > grace_until.
        if status == "grace_period":
            due_date = sub.get("next_renewal_date") or today
            aday = int(sub.get("anniversary_day") or due_date.day)
            g_until = sub.get("grace_until") or (due_date + timedelta(days=GRACE_PERIOD_DAYS))

            if today <= g_until:
                p_start = due_date
                p_end = add_calendar_month(p_start, aday)
                res = _atomic_charge_or_mark_unpaid(
                    sub=sub,
                    user_id=user_id,
                    program_slug=adapter.program_slug,
                    period_start=p_start,
                    period_end=p_end,
                    anniversary_day=aday,
                    billing_trigger="renewal",
                    today=today,
                    now_utc=utc_now,
                    commencement_date=sub.get("commencement_date") or p_start,
                    commenced_at=sub.get("commenced_at") or utc_now,
                    grace_until_target=g_until,
                    session=sess,
                )
                sess.commit()
                _try_post_franchise_client_charges(res, sess)
                return res

            # Grace expired (today > g_until): transition to suspended (or restore if tokens now sufficient)
            _wid, avail = _ensure_and_lock_wallet(user_id, sess)
            summary = adapter.classify_portfolio(user_id, session=sess)
            req = q2(summary["monthly_tariff"])
            if avail >= req:
                # Restore prospectively from today with new anniversary anchor (zero arrears)
                p_start = today
                new_aday = today.day
                p_end = add_calendar_month(p_start, new_aday)
                res = _atomic_charge_or_mark_unpaid(
                    sub=sub,
                    user_id=user_id,
                    program_slug=adapter.program_slug,
                    period_start=p_start,
                    period_end=p_end,
                    anniversary_day=new_aday,
                    billing_trigger="restoration",
                    today=today,
                    now_utc=utc_now,
                    commencement_date=sub.get("commencement_date") or p_start,
                    commenced_at=sub.get("commenced_at") or utc_now,
                    grace_until_target=g_until,
                    session=sess,
                )
                sess.commit()
                _try_post_franchise_client_charges(res, sess)
                return res

            # Still insufficient: mark suspended
            p_start = due_date
            p_end = add_calendar_month(p_start, aday)
            res = _atomic_charge_or_mark_unpaid(
                sub=sub,
                user_id=user_id,
                program_slug=adapter.program_slug,
                period_start=p_start,
                period_end=p_end,
                anniversary_day=aday,
                billing_trigger="renewal",
                today=today,
                now_utc=utc_now,
                commencement_date=sub.get("commencement_date") or p_start,
                commenced_at=sub.get("commenced_at") or utc_now,
                grace_until_target=g_until,
                session=sess,
            )
            sess.commit()
            return res

        # 4) Suspended: two-tier restoration policy (1 prospective month from restoration date,
        #    re-anchored anniversary_day = today.day, zero accumulated arrears).
        if status == "suspended":
            _wid, avail = _ensure_and_lock_wallet(user_id, sess)
            summary = adapter.classify_portfolio(user_id, session=sess)
            req = q2(summary["monthly_tariff"])
            if avail < req:
                # Refresh outstanding tariff display without touching historical periods
                sess.execute(
                    text("""
                        UPDATE ait_program_subscription
                           SET outstanding_tariff = :req,
                               updated_at = CURRENT_TIMESTAMP
                         WHERE id = :sid
                    """),
                    {"req": req, "sid": int(sub["id"])},
                )
                sess.commit()
                return {
                    "outcome": "still_suspended",
                    "required_tokens": req,
                    "available_tokens": avail,
                    "shortfall_tokens": q2(req - avail),
                }

            p_start = today
            new_aday = today.day
            p_end = add_calendar_month(p_start, new_aday)
            res = _atomic_charge_or_mark_unpaid(
                sub=sub,
                user_id=user_id,
                program_slug=adapter.program_slug,
                period_start=p_start,
                period_end=p_end,
                anniversary_day=new_aday,
                billing_trigger="restoration",
                today=today,
                now_utc=utc_now,
                commencement_date=sub.get("commencement_date") or p_start,
                commenced_at=sub.get("commenced_at") or utc_now,
                grace_until_target=today + timedelta(days=GRACE_PERIOD_DAYS),
                session=sess,
            )
            sess.commit()
            _try_post_franchise_client_charges(res, sess)
            return res

        return {"outcome": "noop"}
    except IntegrityError:
        sess.rollback()
        return {"outcome": "concurrent_duplicate_prevented"}
    except Exception:
        sess.rollback()
        logger.exception("process_user_subscription(%s) failed for user_id=%s", program_slug, user_id)
        raise


def try_restore_subscription_after_topup(
    user_id: int,
    *,
    program_slug: Optional[str] = None,
    preferred_program_slug: Optional[str] = None,
    as_of_date: Optional[date] = None,
    now_utc: Optional[datetime] = None,
    session=None,
) -> Optional[Dict[str, Any]]:
    """Fail-safe post-credit hook restoring eligible grace_period or suspended subscriptions.

    - When ``program_slug`` is supplied, checks only that programme and returns its result.
    - When ``program_slug`` is None, checks all enabled registered programmes on the global
      wallet (starting with ``preferred_program_slug`` if provided) so a verified Paystack
      top-up restores both PM and PT cleanly without touching Paystack settlement logic.
    """
    sess = session or db.session
    if program_slug is not None:
        slugs = [program_slug]
    else:
        ordered = list(registered_subscription_programmes())
        if preferred_program_slug and preferred_program_slug in ordered:
            ordered.remove(preferred_program_slug)
            ordered.insert(0, preferred_program_slug)
        slugs = ordered

    results: Dict[str, Dict[str, Any]] = {}
    for slug in slugs:
        try:
            if not is_programme_monthly_billing_enabled(slug, session=sess):
                continue
            row = sess.execute(
                text("""
                    SELECT status FROM ait_program_subscription
                     WHERE user_id = :uid AND program_slug = :slug
                     LIMIT 1
                """),
                {"uid": int(user_id), "slug": slug},
            ).mappings().first()
            if not row or row["status"] not in ("grace_period", "suspended"):
                continue
            res = process_user_subscription(
                user_id,
                program_slug=slug,
                as_of_date=as_of_date,
                now_utc=now_utc,
                session=sess,
            )
            if res is not None:
                results[slug] = res
        except Exception:
            logger.exception("Post-topup subscription restoration check failed for user_id=%s slug=%s", user_id, slug)
            try:
                sess.rollback()
            except Exception:
                pass

    if program_slug is not None:
        return results.get(program_slug)
    if preferred_program_slug and preferred_program_slug in results:
        return results[preferred_program_slug]
    return next(iter(results.values()), None)


def try_restore_pm_subscription_after_topup(
    user_id: int,
    *,
    as_of_date: Optional[date] = None,
    now_utc: Optional[datetime] = None,
    session=None,
) -> Optional[Dict[str, Any]]:
    """Fail-safe post-credit hook: automatically restores grace_period or suspended PM subscriptions."""
    return try_restore_subscription_after_topup(
        user_id,
        program_slug=PM_PROGRAM_SLUG,
        as_of_date=as_of_date,
        now_utc=now_utc,
        session=session,
    )


def try_restore_pt_subscription_after_topup(
    user_id: int,
    *,
    as_of_date: Optional[date] = None,
    now_utc: Optional[datetime] = None,
    session=None,
) -> Optional[Dict[str, Any]]:
    """Fail-safe post-credit hook: automatically restores grace_period or suspended ProTrade subscriptions."""
    return try_restore_subscription_after_topup(
        user_id,
        program_slug=PT_PROGRAM_SLUG,
        as_of_date=as_of_date,
        now_utc=now_utc,
        session=session,
    )


def _get_thread_sweep_lock(lock_key: str) -> threading.Lock:
    with _SWEEP_THREAD_LOCKS_GUARD:
        lock = _SWEEP_THREAD_LOCKS.get(lock_key)
        if lock is None:
            lock = threading.Lock()
            _SWEEP_THREAD_LOCKS[lock_key] = lock
        return lock


def _acquire_sweep_lock(session, lock_key: str = SWEEP_ADVISORY_LOCK_KEY) -> tuple[bool, str]:
    """Acquire non-blocking programme-specific sweep lock to prevent overlapping runs."""
    dialect = ""
    try:
        bind = session.get_bind()
        dialect = getattr(getattr(bind, "dialect", None), "name", "") or ""
    except Exception:
        dialect = ""

    if dialect == "postgresql":
        acquired = bool(
            session.execute(
                text("SELECT pg_try_advisory_lock(hashtextextended(:k, 0))"),
                {"k": lock_key},
            ).scalar()
        )
        return acquired, "pg"

    acquired = _get_thread_sweep_lock(lock_key).acquire(blocking=False)
    return acquired, "thread"


def _release_sweep_lock(session, mode: str, lock_key: str = SWEEP_ADVISORY_LOCK_KEY) -> None:
    try:
        if mode == "pg":
            try:
                session.execute(
                    text("SELECT pg_advisory_unlock(hashtextextended(:k, 0))"),
                    {"k": lock_key},
                )
                session.commit()
            except Exception:
                # If the transaction was aborted by an earlier error, roll back first
                # so the session-level PostgreSQL advisory lock is always released cleanly.
                try:
                    session.rollback()
                except Exception:
                    pass
                session.execute(
                    text("SELECT pg_advisory_unlock(hashtextextended(:k, 0))"),
                    {"k": lock_key},
                )
                session.commit()
        elif mode == "thread":
            _get_thread_sweep_lock(lock_key).release()
    except Exception:
        logger.debug("Sweep lock release warning", exc_info=True)
        try:
            if mode == "pg":
                session.rollback()
        except Exception:
            pass


def _save_sweep_schedule_status(
    summary: Dict[str, Any],
    session,
    *,
    settings_key: str = SCHEDULE_STATUS_SETTINGS_KEY,
    shared_dispatcher: bool = False,
) -> None:
    """Persist compact latest sweep execution summary in system_settings (<= 255 chars).

    Preserves ``sh`` (UTC timestamp of the last successful live shared-dispatcher CLI
    execution) across subsequent manual/dry-run status updates so Admin monitoring
    accurately distinguishes implementation-ready/Render-pending from live-verified.
    """
    if not _table_exists("system_settings", session):
        return
    prior_sh = ""
    try:
        with session.begin_nested():
            raw_prior = session.execute(
                text("SELECT value FROM system_settings WHERE key = :k LIMIT 1"),
                {"k": settings_key},
            ).scalar()
        if raw_prior:
            parsed_prior = json.loads(raw_prior)
            if isinstance(parsed_prior, dict):
                prior_sh = str(parsed_prior.get("sh") or "")[:24]
    except Exception:
        prior_sh = ""

    trigger_code = str(summary.get("trigger") or "manual")[:12]
    outcome_code = str(summary.get("outcome") or "completed")[:24]
    errors_count = int(summary.get("errors", 0) or 0)
    is_dry = bool(summary.get("dry_run"))
    verified_shared_cli_at = prior_sh
    if (
        shared_dispatcher
        and trigger_code == "cli"
        and not is_dry
        and errors_count == 0
        and outcome_code in ("completed", "disabled", "schema_not_ready")
    ):
        verified_shared_cli_at = str(summary.get("executed_at_utc") or "")[:24]

    msg = str(summary.get("error_summary") or "").strip()[:48]
    compact: Dict[str, Any] = {
        "at": str(summary.get("executed_at_utc") or "")[:24],
        "as": str(summary.get("as_of_date") or "")[:10],
        "tr": trigger_code,
        "out": outcome_code,
        "ex": int(summary.get("examined", 0)),
        "pd": int(summary.get("paid", 0)),
        "ins": int(summary.get("insufficient_balance", 0)),
        "gr": int(summary.get("grace_period", 0)),
        "su": int(summary.get("suspended", 0)),
        "sk": int(summary.get("skipped", 0)),
        "fc": int(summary.get("franchise_charges_reconciled", 0)),
        "er": errors_count,
        "dry": 1 if is_dry else 0,
        "msg": msg,
    }
    if verified_shared_cli_at:
        compact["sh"] = verified_shared_cli_at
    encoded = json.dumps(compact, separators=(",", ":"))
    if len(encoded) > 250:
        compact["msg"] = ""
        encoded = json.dumps(compact, separators=(",", ":"))[:250]
    try:
        with session.begin_nested():
            updated = session.execute(
                text(
                    "UPDATE system_settings SET value = :v, updated_at = CURRENT_TIMESTAMP "
                    "WHERE key = :k"
                ),
                {"k": settings_key, "v": encoded},
            ).rowcount
            if not updated:
                session.execute(
                    text(
                        "INSERT INTO system_settings (key, value, updated_at) "
                        "VALUES (:k, :v, CURRENT_TIMESTAMP)"
                    ),
                    {"k": settings_key, "v": encoded},
                )
        session.commit()
    except Exception:
        logger.debug("Could not persist %s subscription schedule status", settings_key, exc_info=True)
        try:
            session.rollback()
        except Exception:
            pass


def _parse_last_run_status(settings_key: str, session) -> Optional[Dict[str, Any]]:
    if not _table_exists("system_settings", session):
        return None
    try:
        with session.begin_nested():
            raw = session.execute(
                text("SELECT value FROM system_settings WHERE key = :k LIMIT 1"),
                {"k": settings_key},
            ).scalar()
        if not raw:
            return None
        data = json.loads(raw)
        if not isinstance(data, dict):
            return None
        at_utc_str = str(data.get("at") or "")
        at_sast_display = at_utc_str
        try:
            dt_utc = datetime.fromisoformat(at_utc_str.replace("Z", "+00:00"))
            dt_sast = dt_utc.astimezone(billing_tz())
            at_sast_display = dt_sast.strftime("%d %b %Y, %H:%M SAST")
        except Exception:
            pass
        outcome_code = str(data.get("out") or "unknown")
        outcome_labels = {
            "completed": "Completed",
            "completed_with_errors": "Completed with Errors",
            "disabled": "Skipped — Activation OFF",
            "schema_not_ready": "Skipped — Prerequisites Not Ready",
            "dry_run": "Dry Run Preview (No Changes)",
            "dry_run_disabled": "Dry Run — Activation OFF",
            "already_running": "Skipped — Already Running",
        }
        trigger_code = str(data.get("tr") or "manual")
        trigger_labels = {
            "scheduled": "Scheduled HTTP Cron",
            "manual": "Manual (Admin)",
            "cli": "Native CLI (Render Cron)",
        }
        sh_utc_str = str(data.get("sh") or "").strip()
        sh_sast_display = ""
        if sh_utc_str:
            sh_sast_display = sh_utc_str
            try:
                sh_dt_utc = datetime.fromisoformat(sh_utc_str.replace("Z", "+00:00"))
                sh_sast_display = sh_dt_utc.astimezone(billing_tz()).strftime("%d %b %Y, %H:%M SAST")
            except Exception:
                pass
        return {
            "executed_at_utc": at_utc_str,
            "executed_at_sast": at_sast_display,
            "as_of_date": str(data.get("as") or ""),
            "trigger": trigger_code,
            "trigger_label": trigger_labels.get(trigger_code, trigger_code.title()),
            "outcome": outcome_code,
            "outcome_label": outcome_labels.get(outcome_code, outcome_code.replace("_", " ").title()),
            "examined": int(data.get("ex", 0)),
            "paid": int(data.get("pd", 0)),
            "insufficient_balance": int(data.get("ins", 0)),
            "grace_period": int(data.get("gr", 0)),
            "suspended": int(data.get("su", 0)),
            "skipped": int(data.get("sk", 0)),
            "franchise_charges_reconciled": int(data.get("fc", 0)),
            "errors": int(data.get("er", 0)),
            "dry_run": bool(data.get("dry", 0)),
            "error_summary": str(data.get("msg") or ""),
            "shared_cli_verified_at_utc": sh_utc_str,
            "shared_cli_verified_at_sast": sh_sast_display,
        }
    except Exception:
        return None


def get_pm_scheduling_status(*, app_config: Optional[Dict[str, Any]] = None, session=None) -> Dict[str, Any]:
    """Return verifiable scheduling configuration and last recorded execution status for PM."""
    sess = session or db.session
    pm_ctrl = get_pm_subscription_control(session=sess)

    franchise_enabled = False
    franchise_schema_ready = False
    try:
        from app.franchise_client_billing import get_franchise_client_billing_control
        fc_ctrl = get_franchise_client_billing_control(session=sess)
        franchise_enabled = bool(fc_ctrl.get("enabled"))
        franchise_schema_ready = bool(fc_ctrl.get("schema_ready"))
    except Exception:
        franchise_enabled = False

    secret = ""
    if app_config:
        secret = str(app_config.get("AIT_SUBSCRIPTION_CRON_SECRET") or "").strip()
    if not secret:
        secret = (os.environ.get("AIT_SUBSCRIPTION_CRON_SECRET") or "").strip()
    cron_secret_configured = len(secret) >= 16

    last_run = _parse_last_run_status(SCHEDULE_STATUS_SETTINGS_KEY, sess)

    return {
        "cron_secret_configured": cron_secret_configured,
        "schedule_sast": SCHEDULE_SAST_DISPLAY,
        "schedule_utc": SCHEDULE_UTC_DISPLAY,
        "schedule_utc_cron": SCHEDULE_UTC_CRON,
        "billing_timezone": BILLING_TIMEZONE_NAME,
        "pm_billing_enabled": bool(pm_ctrl.get("enabled")),
        "pm_schema_ready": bool(pm_ctrl.get("schema_ready")),
        "franchise_billing_enabled": franchise_enabled,
        "franchise_schema_ready": franchise_schema_ready,
        "last_run": last_run,
    }


def get_pt_scheduling_status(*, app_config: Optional[Dict[str, Any]] = None, session=None) -> Dict[str, Any]:
    """Return ProTrade scheduling, prerequisite, and execution status for Admin monitoring.

    Distinguishes clearly between:
    1. Shared scheduler implementation ready (code deployed).
    2. Render Cron configuration/verification pending (no live shared CLI execution recorded yet).
    3. Successful live shared scheduler execution verified (``flask run-programme-subscriptions``
       recorded a clean non-dry-run CLI execution for ProTrade).
    """
    sess = session or db.session
    pt_ctrl = get_pt_subscription_control(session=sess)
    prereq = pt_commercial_activation_prerequisites(sess)

    franchise_enabled = False
    franchise_schema_ready = False
    try:
        from app.franchise_client_billing import get_pt_franchise_client_billing_control
        fc_ctrl = get_pt_franchise_client_billing_control(session=sess)
        franchise_enabled = bool(fc_ctrl.get("enabled"))
        franchise_schema_ready = bool(fc_ctrl.get("schema_ready"))
    except Exception:
        franchise_enabled = False

    last_run = _parse_last_run_status(PT_SCHEDULE_STATUS_SETTINGS_KEY, sess)
    verified_at_utc = str((last_run or {}).get("shared_cli_verified_at_utc") or "").strip()
    verified_at_sast = str((last_run or {}).get("shared_cli_verified_at_sast") or "").strip()
    shared_verified = bool(verified_at_utc)

    if shared_verified:
        sched_state = "verified"
        sched_label = "Verified — Shared Render Cron Active"
    else:
        sched_state = "pending_render_verification"
        sched_label = "Implementation Ready — Render Update Pending"

    return {
        "program_slug": PT_PROGRAM_SLUG,
        "program_label": PT_PROGRAM_LABEL,
        "automatic_scheduler_implemented": True,
        "render_configuration_pending": not shared_verified,
        "automatic_scheduler_verified": shared_verified,
        "automatic_scheduler_connected": shared_verified,
        "automatic_scheduler_state": sched_state,
        "automatic_scheduler_status_label": sched_label,
        "last_verified_cli_run_utc": verified_at_utc,
        "last_verified_cli_run_sast": verified_at_sast,
        "scheduler_service_name": SCHEDULER_SERVICE_NAME,
        "scheduler_command": SHARED_SCHEDULER_CLI_COMMAND,
        "schedule_sast": SCHEDULE_SAST_DISPLAY,
        "schedule_utc": SCHEDULE_UTC_DISPLAY,
        "schedule_utc_cron": SCHEDULE_UTC_CRON,
        "billing_timezone": BILLING_TIMEZONE_NAME,
        "pt_billing_enabled": bool(pt_ctrl.get("enabled")),
        "pt_schema_ready": bool(pt_ctrl.get("schema_ready")),
        "prerequisites": prereq,
        "franchise_billing_enabled": franchise_enabled,
        "franchise_schema_ready": franchise_schema_ready,
        "franchise_can_activate": bool(franchise_schema_ready and prereq["business_identity_ready"]),
        "last_run": last_run,
    }


def _evaluate_due_sweep_dry_run(
    *,
    today: date,
    candidate_rows: List[Dict[str, Any]],
    session,
    program_slug: str = PM_PROGRAM_SLUG,
) -> Dict[str, Any]:
    """Read-only simulation of due renewals/grace/suspension without any DB mutations."""
    adapter = get_subscription_adapter(program_slug)
    examined = 0
    paid = 0
    insufficient = 0
    grace = 0
    suspended = 0
    skipped = 0
    errors = 0

    for sub in candidate_rows:
        examined += 1
        uid = int(sub["user_id"])
        try:
            summary = adapter.classify_portfolio(uid, session=session)
            if not adapter.has_qualifying_entities(summary):
                skipped += 1
                continue
            req = q2(summary["monthly_tariff"])
            bal = session.execute(
                text("SELECT balance FROM ait_token_wallet WHERE user_id = :uid LIMIT 1"),
                {"uid": uid},
            ).scalar()
            avail = q2(bal) if bal is not None else Decimal("0.00")
            status = str(sub.get("status") or "not_commenced")
            due_date = sub.get("next_renewal_date") or today
            g_until = sub.get("grace_until") or (due_date + timedelta(days=GRACE_PERIOD_DAYS))

            if avail >= req:
                paid += 1
            else:
                insufficient += 1
                if status == "suspended" or today > g_until:
                    suspended += 1
                else:
                    grace += 1
        except Exception:
            errors += 1
            logger.exception("Dry-run %s sweep simulation error for user_id=%s", adapter.program_slug, uid)

    return {
        "examined": examined,
        "processed": examined,
        "paid": paid,
        "insufficient_balance": insufficient,
        "grace_period": grace,
        "suspended": suspended,
        "skipped": skipped,
        "errors": errors,
    }


def run_programme_monthly_subscription_sweep(
    program_slug: str,
    *,
    as_of_date: Optional[date] = None,
    now_utc: Optional[datetime] = None,
    trigger: str = "manual",
    dry_run: bool = False,
    record_status: bool = True,
    shared_dispatcher: bool = False,
    session=None,
) -> Dict[str, Any]:
    """Shared idempotent daily/manual renewal, grace, suspension & Franchisee reconciliation sweep.

    Safeguards:
    - Programme-specific advisory lock prevents overlapping executions.
    - Respects each programme's independent monthly billing and Franchisee Client Billing switches.
    - ``dry_run=True`` performs zero wallet, subscription, period, or client-ledger mutations.
    """
    adapter = get_subscription_adapter(program_slug)
    sess = session or db.session
    utc_now = now_utc or datetime.now(timezone.utc)
    if utc_now.tzinfo is None:
        utc_now = utc_now.replace(tzinfo=timezone.utc)
    today = as_of_date or billing_today(utc_now)
    clean_trigger = (trigger or "manual").strip().lower()
    if clean_trigger not in ("scheduled", "manual", "cli"):
        clean_trigger = "manual"

    ctrl = get_programme_subscription_control(adapter.program_slug, session=sess)
    raw_enabled = bool(ctrl.get("enabled"))
    schema_ready = bool(ctrl.get("schema_ready"))
    billing_enabled = bool(raw_enabled and schema_ready)

    acquired, lock_mode = _acquire_sweep_lock(sess, lock_key=adapter.sweep_advisory_lock_key)
    if not acquired:
        return {
            "program_slug": adapter.program_slug,
            "program_label": adapter.program_label,
            "enabled": billing_enabled,
            "schema_ready": schema_ready,
            "dry_run": bool(dry_run),
            "trigger": clean_trigger,
            "outcome": "already_running",
            "skipped_due_to_lock": True,
            "as_of_date": today.isoformat(),
            "executed_at_utc": utc_now.strftime("%Y-%m-%dT%H:%M:%SZ"),
            "examined": 0,
            "processed": 0,
            "paid": 0,
            "insufficient_balance": 0,
            "grace_period": 0,
            "suspended": 0,
            "skipped": 0,
            "franchise_charges_reconciled": 0,
            "errors": 0,
            "error_summary": "",
        }

    try:
        if not billing_enabled:
            if raw_enabled and not schema_ready:
                disabled_outcome = "schema_not_ready"
            else:
                disabled_outcome = "dry_run_disabled" if dry_run else "disabled"
            summary: Dict[str, Any] = {
                "program_slug": adapter.program_slug,
                "program_label": adapter.program_label,
                "enabled": False,
                "schema_ready": schema_ready,
                "dry_run": bool(dry_run),
                "trigger": clean_trigger,
                "outcome": disabled_outcome,
                "skipped_due_to_lock": False,
                "as_of_date": today.isoformat(),
                "executed_at_utc": utc_now.strftime("%Y-%m-%dT%H:%M:%SZ"),
                "examined": 0,
                "processed": 0,
                "paid": 0,
                "insufficient_balance": 0,
                "grace_period": 0,
                "suspended": 0,
                "skipped": 0,
                "franchise_charges_reconciled": 0,
                "errors": 0,
                "error_summary": "",
            }
            if dry_run:
                try:
                    prev = preview_programme_subscription_activation(adapter.program_slug, as_of_date=today, session=sess)
                    summary["preview_eligible_count"] = int(prev.get("eligible_count", 0))
                    summary["preview_sufficient_count"] = int(prev.get("sufficient_count", 0))
                    summary["preview_shortfall_count"] = int(prev.get("shortfall_count", 0))
                except Exception:
                    logger.warning(
                        "Dry-run preview skipped cleanly for %s (schema_ready=%s)",
                        adapter.program_slug,
                        schema_ready,
                        exc_info=True,
                    )
                    try:
                        sess.rollback()
                    except Exception:
                        pass
                    summary["preview_eligible_count"] = 0
                    summary["preview_sufficient_count"] = 0
                    summary["preview_shortfall_count"] = 0
            if record_status:
                _save_sweep_schedule_status(
                    summary,
                    sess,
                    settings_key=adapter.schedule_status_settings_key,
                    shared_dispatcher=shared_dispatcher,
                )
            return summary

        candidate_rows = sess.execute(
            text("""
                SELECT id, user_id, status, next_renewal_date, grace_until
                  FROM ait_program_subscription
                 WHERE program_slug = :slug
                   AND (
                        (status IN ('not_commenced', 'active') AND next_renewal_date IS NOT NULL AND next_renewal_date <= :today)
                     OR status IN ('grace_period', 'suspended')
                   )
                 ORDER BY id ASC
            """),
            {"slug": adapter.program_slug, "today": today},
        ).mappings().all()

        if dry_run:
            sim = _evaluate_due_sweep_dry_run(
                today=today,
                candidate_rows=[dict(r) for r in candidate_rows],
                session=sess,
                program_slug=adapter.program_slug,
            )
            summary = {
                "program_slug": adapter.program_slug,
                "program_label": adapter.program_label,
                "enabled": True,
                "schema_ready": schema_ready,
                "dry_run": True,
                "trigger": clean_trigger,
                "outcome": "dry_run",
                "skipped_due_to_lock": False,
                "as_of_date": today.isoformat(),
                "executed_at_utc": utc_now.strftime("%Y-%m-%dT%H:%M:%SZ"),
                "franchise_charges_reconciled": 0,
                "error_summary": "",
                **sim,
            }
            if record_status:
                _save_sweep_schedule_status(
                    summary,
                    sess,
                    settings_key=adapter.schedule_status_settings_key,
                    shared_dispatcher=shared_dispatcher,
                )
            return summary

        counts: Dict[str, Any] = {
            "program_slug": adapter.program_slug,
            "program_label": adapter.program_label,
            "enabled": True,
            "schema_ready": schema_ready,
            "dry_run": False,
            "trigger": clean_trigger,
            "outcome": "completed",
            "skipped_due_to_lock": False,
            "as_of_date": today.isoformat(),
            "executed_at_utc": utc_now.strftime("%Y-%m-%dT%H:%M:%SZ"),
            "examined": len(candidate_rows),
            "processed": 0,
            "paid": 0,
            "insufficient_balance": 0,
            "grace_period": 0,
            "suspended": 0,
            "skipped": 0,
            "franchise_charges_reconciled": 0,
            "errors": 0,
            "error_summary": "",
        }
        error_notes: List[str] = []

        for row in candidate_rows:
            uid = int(row["user_id"])
            try:
                res = process_user_subscription(
                    uid,
                    program_slug=adapter.program_slug,
                    as_of_date=today,
                    now_utc=utc_now,
                    session=sess,
                )
                counts["processed"] += 1
                counts["franchise_charges_reconciled"] += int(res.get("franchise_charges_posted", 0))
                outcome = res.get("outcome")
                if outcome == "paid":
                    counts["paid"] += 1
                elif outcome == "grace_period":
                    counts["grace_period"] += 1
                    counts["insufficient_balance"] += 1
                elif outcome in ("suspended", "still_suspended"):
                    counts["suspended"] += 1
                    counts["insufficient_balance"] += 1
                else:
                    counts["skipped"] += 1
            except Exception as exc:
                counts["errors"] += 1
                if len(error_notes) < 2:
                    error_notes.append(f"user#{uid}:{type(exc).__name__}")
                logger.exception("%s sweep error for user_id=%s", adapter.program_slug, uid)
                try:
                    sess.rollback()
                except Exception:
                    pass

        # Idempotently reconcile any missing post-activation paid-period Franchisee client charges
        if adapter.post_franchise_charges:
            try:
                from app.franchise_client_billing import reconcile_missing_franchise_client_charges
                rec = reconcile_missing_franchise_client_charges(
                    program_slug=adapter.program_slug,
                    session=sess,
                )
                counts["franchise_charges_reconciled"] += int(rec.get("charges_posted", 0))
                counts["franchise_reconciliation_enabled"] = bool(rec.get("enabled", False))
            except Exception as exc:
                counts["errors"] += 1
                error_notes.append(f"fc_reconcile:{type(exc).__name__}")
                logger.exception("Franchisee client charge reconciliation failed during %s sweep", adapter.program_slug)
                try:
                    sess.rollback()
                except Exception:
                    pass

        if counts["errors"] > 0:
            counts["outcome"] = "completed_with_errors"
            counts["error_summary"] = "; ".join(error_notes)[:48]

        if record_status:
            _save_sweep_schedule_status(
                counts,
                sess,
                settings_key=adapter.schedule_status_settings_key,
                shared_dispatcher=shared_dispatcher,
            )
        return counts
    finally:
        _release_sweep_lock(sess, lock_mode, lock_key=adapter.sweep_advisory_lock_key)


def run_pm_monthly_subscription_sweep(
    *,
    as_of_date: Optional[date] = None,
    now_utc: Optional[datetime] = None,
    trigger: str = "manual",
    dry_run: bool = False,
    record_status: bool = True,
    session=None,
) -> Dict[str, Any]:
    """Idempotent daily renewal/grace/suspension & Franchisee reconciliation sweep for PM."""
    return run_programme_monthly_subscription_sweep(
        PM_PROGRAM_SLUG,
        as_of_date=as_of_date,
        now_utc=now_utc,
        trigger=trigger,
        dry_run=dry_run,
        record_status=record_status,
        session=session,
    )


def run_pt_monthly_subscription_sweep(
    *,
    as_of_date: Optional[date] = None,
    now_utc: Optional[datetime] = None,
    trigger: str = "manual",
    dry_run: bool = False,
    record_status: bool = True,
    session=None,
) -> Dict[str, Any]:
    """Idempotent daily/manual renewal, grace, suspension & Franchisee reconciliation sweep for PT."""
    return run_programme_monthly_subscription_sweep(
        PT_PROGRAM_SLUG,
        as_of_date=as_of_date,
        now_utc=now_utc,
        trigger=trigger,
        dry_run=dry_run,
        record_status=record_status,
        session=session,
    )


def run_all_programme_subscription_sweeps(
    *,
    program_slugs: Optional[Sequence[str]] = None,
    as_of_date: Optional[date] = None,
    now_utc: Optional[datetime] = None,
    trigger: str = "cli",
    dry_run: bool = False,
    record_status: bool = True,
    session=None,
) -> Dict[str, Any]:
    """Shared multi-programme subscription dispatcher for the single Render Cron Job.

    Dispatches each registered programme adapter independently (currently Property
    Management ``billing`` and ProTrade ``mechanic``):
    - Each programme evaluates its own activation switch, prerequisite/schema checks,
      Franchisee Client Billing switch, advisory lock, transaction boundary, and
      execution status record.
    - A failure or missing migration in one programme is isolated, rolled back, and
      recorded for that programme only — it never blocks or aborts other programmes.
    """
    sess = session or db.session
    utc_now = now_utc or datetime.now(timezone.utc)
    if utc_now.tzinfo is None:
        utc_now = utc_now.replace(tzinfo=timezone.utc)
    today = as_of_date or billing_today(utc_now)
    clean_trigger = (trigger or "cli").strip().lower()
    if clean_trigger not in ("scheduled", "manual", "cli"):
        clean_trigger = "cli"

    # Home-funded RCM uses its own wallet scope, sharing dispatch/calendar/status only.
    from app.program_retire.subscriptions import sweep as rcm_home_sweep
    home_sweeps={'retire':rcm_home_sweep}
    if program_slugs:
        target_slugs: List[str] = []
        seen: set[str] = set()
        for raw_slug in program_slugs:
            if raw_slug.strip().lower() in home_sweeps:
                if 'retire' not in seen:seen.add('retire');target_slugs.append('retire')
                continue
            adapter = get_subscription_adapter(raw_slug)
            if adapter.program_slug not in seen:
                seen.add(adapter.program_slug)
                target_slugs.append(adapter.program_slug)
    else:
        target_slugs = list(registered_subscription_programmes())+list(home_sweeps)

    results_by_slug: Dict[str, Dict[str, Any]] = {}
    failed_programmes: List[str] = []

    totals = {
        "examined": 0,
        "processed": 0,
        "paid": 0,
        "insufficient_balance": 0,
        "grace_period": 0,
        "suspended": 0,
        "skipped": 0,
        "franchise_charges_reconciled": 0,
        "errors": 0,
    }

    for slug in target_slugs:
        from types import SimpleNamespace
        adapter = SimpleNamespace(program_label='Retirement Centre Management',schedule_status_settings_key='rcm_monthly_subscription_schedule_status') if slug in home_sweeps else get_subscription_adapter(slug)
        try:
            if slug in home_sweeps:
                res=home_sweeps[slug](as_of_date=today,now_utc=utc_now,trigger=clean_trigger,dry_run=bool(dry_run),record_status=record_status,session=sess)
            else:
                res = run_programme_monthly_subscription_sweep(
                    slug,
                    as_of_date=today,
                    now_utc=utc_now,
                    trigger=clean_trigger,
                    dry_run=bool(dry_run),
                    record_status=record_status,
                    shared_dispatcher=True,
                    session=sess,
                )
        except Exception as exc:
            logger.exception("Isolated unhandled subscription sweep failure for programme=%s", slug)
            try:
                sess.rollback()
            except Exception:
                pass
            res = {
                "program_slug": slug,
                "program_label": adapter.program_label,
                "enabled": False,
                "schema_ready": False,
                "dry_run": bool(dry_run),
                "trigger": clean_trigger,
                "outcome": "completed_with_errors",
                "skipped_due_to_lock": False,
                "as_of_date": today.isoformat(),
                "executed_at_utc": utc_now.strftime("%Y-%m-%dT%H:%M:%SZ"),
                "examined": 0,
                "processed": 0,
                "paid": 0,
                "insufficient_balance": 0,
                "grace_period": 0,
                "suspended": 0,
                "skipped": 0,
                "franchise_charges_reconciled": 0,
                "errors": 1,
                "error_summary": f"sweep:{type(exc).__name__}"[:48],
            }
            if record_status:
                try:
                    _save_sweep_schedule_status(res, sess, settings_key=adapter.schedule_status_settings_key)
                except Exception:
                    try:
                        sess.rollback()
                    except Exception:
                        pass

        results_by_slug[slug] = res
        for key in totals:
            totals[key] += int(res.get(key, 0) or 0)
        if int(res.get("errors", 0) or 0) > 0:
            failed_programmes.append(slug)

    outcomes = {str(r.get("outcome") or "") for r in results_by_slug.values()}
    if totals["errors"] > 0:
        aggregate_outcome = "completed_with_errors"
    elif outcomes and len(outcomes) == 1 and next(iter(outcomes)) in (
        "disabled",
        "dry_run_disabled",
        "already_running",
        "schema_not_ready",
    ):
        aggregate_outcome = next(iter(outcomes))
    elif dry_run:
        aggregate_outcome = "dry_run"
    else:
        aggregate_outcome = "completed"

    return {
        "trigger": clean_trigger,
        "dry_run": bool(dry_run),
        "as_of_date": today.isoformat(),
        "executed_at_utc": utc_now.strftime("%Y-%m-%dT%H:%M:%SZ"),
        "programmes_executed": target_slugs,
        "programmes": results_by_slug,
        "failed_programmes": failed_programmes,
        "outcome": aggregate_outcome,
        **totals,
    }


# ---------------------------------------------------------------------------
# Access & UI State Helpers (Wallet, PM Hub, Read-Only Guard, Admin Preview)
# ---------------------------------------------------------------------------


def get_programme_subscription_state(
    user_id: int,
    program_slug: str,
    *,
    as_of_date: Optional[date] = None,
    currency_code: Optional[str] = None,
    evaluate_due: bool = False,
    session=None,
) -> Dict[str, Any]:
    """Return authoritative subscription & access state for a user in ``program_slug``.

    When ``evaluate_due=True`` and billing is enabled, processes any overdue renewal /
    grace-expiry transition atomically so server-side read-only guards are always exact
    even between daily scheduled sweeps.
    """
    adapter = get_subscription_adapter(program_slug)
    sess = session or db.session
    today = as_of_date or billing_today()
    billing_enabled = is_programme_monthly_billing_enabled(adapter.program_slug, session=sess)

    if evaluate_due and billing_enabled:
        try:
            process_user_subscription(user_id, program_slug=adapter.program_slug, as_of_date=today, session=sess)
        except Exception:
            logger.exception("On-demand %s subscription evaluation failed for user_id=%s", adapter.program_slug, user_id)

    sub = None
    if _table_exists("ait_program_subscription", sess):
        with sess.begin_nested():
            row = sess.execute(
                text("""
                    SELECT * FROM ait_program_subscription
                     WHERE user_id = :uid AND program_slug = :slug
                     LIMIT 1
                """),
                {"uid": int(user_id), "slug": adapter.program_slug},
            ).mappings().first()
            sub = dict(row) if row else None

    summary = adapter.classify_portfolio(
        user_id,
        session=sess,
        currency_code=currency_code,
    )

    available = Decimal("0.00")
    if _table_exists("ait_token_wallet", sess):
        with sess.begin_nested():
            bal = sess.execute(
                text("SELECT balance FROM ait_token_wallet WHERE user_id = :uid LIMIT 1"),
                {"uid": int(user_id)},
            ).scalar()
            if bal is not None:
                available = q2(bal)

    upcoming_tariff = q2(summary["monthly_tariff"])
    status = sub["status"] if sub else "not_commenced"
    next_renewal_date = sub.get("next_renewal_date") if sub else None
    grace_until = sub.get("grace_until") if sub else None
    commencement_date = sub.get("commencement_date") if sub else None
    last_deduction_at = sub.get("last_deduction_at") if sub else None
    last_paid_tariff = q2(sub["last_paid_tariff"]) if (sub and sub.get("last_paid_tariff") is not None) else None
    last_paid_classification = sub.get("last_paid_classification") if sub else None

    # Effective read-only status: ONLY suspended when global billing is ON
    effective_status = status
    if billing_enabled and status == "grace_period" and grace_until and today > grace_until:
        effective_status = "suspended"

    is_read_only = bool(billing_enabled and effective_status == "suspended")

    required_for_due = q2(sub["outstanding_tariff"]) if (sub and sub.get("outstanding_tariff") is not None) else upcoming_tariff
    if effective_status in ("grace_period", "suspended"):
        # During suspended state, restoration uses current live applicable tariff
        if effective_status == "suspended":
            required_for_due = upcoming_tariff
        shortfall = q2(max(Decimal("0.00"), required_for_due - available))
    else:
        shortfall = Decimal("0.00")

    reminder_days_left = None
    show_renewal_reminder = False
    if billing_enabled and effective_status == "active" and next_renewal_date is not None:
        delta_days = (next_renewal_date - today).days
        if 0 <= delta_days <= REMINDER_LEAD_DAYS:
            show_renewal_reminder = True
            reminder_days_left = delta_days

    tariff_differs = bool(
        last_paid_tariff is not None
        and upcoming_tariff != last_paid_tariff
        and effective_status == "active"
    )

    return {
        "program_slug": adapter.program_slug,
        "program_label": adapter.program_label,
        "billing_enabled": billing_enabled,
        "billing_timezone": BILLING_TIMEZONE_NAME,
        "status": effective_status,
        "status_label": STATUS_LABELS.get(effective_status, "Not Commenced"),
        "is_read_only": is_read_only,
        "available_balance": available,
        "available_balance_display": format_tokens(available),
        "available_balance_2dp": format_decimal_2dp(available),
        "classification": summary["classification"],
        "classification_label": summary["classification_label"],
        "independent_client_count": summary["independent_client_count"],
        "qualifying_client_count": summary["qualifying_client_count"],
        "qualifies_for_commercial": summary["qualifies_for_commercial"],
        "commercial_qualifying_clients": summary["commercial_qualifying_clients"],
        "commercial_discount_pct": summary["commercial_discount_pct"],
        "applied_discount_pct": summary["applied_discount_pct"],
        "is_active_franchisee": summary["is_active_franchisee"],
        "programme_franchise_enabled": summary["programme_franchise_enabled"],
        "is_franchise_eligible": summary["is_franchise_eligible"],
        "franchisee_number": summary["franchisee_number"],
        "standard_total": summary["standard_total"],
        "standard_total_display": summary["standard_total_display"],
        "standard_total_2dp": summary["standard_total_2dp"],
        "discount_total": summary["discount_total"],
        "discount_total_display": summary["discount_total_display"],
        "discount_total_2dp": summary["discount_total_2dp"],
        "potential_franchisee_margin_total": summary["potential_franchisee_margin_total"],
        "potential_franchisee_margin_total_display": summary["potential_franchisee_margin_total_display"],
        "potential_franchisee_margin_total_2dp": summary["potential_franchisee_margin_total_2dp"],
        "upcoming_tariff": upcoming_tariff,
        "upcoming_tariff_display": format_tokens(upcoming_tariff),
        "upcoming_tariff_2dp": format_decimal_2dp(upcoming_tariff),
        "last_paid_tariff": last_paid_tariff,
        "last_paid_tariff_display": format_tokens(last_paid_tariff) if last_paid_tariff is not None else None,
        "last_paid_classification": last_paid_classification,
        "tariff_differs": tariff_differs,
        "commencement_date": commencement_date,
        "next_renewal_date": next_renewal_date,
        "grace_until": grace_until,
        "last_deduction_at": last_deduction_at,
        "required_tariff": required_for_due,
        "required_tariff_display": format_tokens(required_for_due),
        "shortfall": shortfall,
        "shortfall_display": format_tokens(shortfall),
        "show_renewal_reminder": show_renewal_reminder,
        "reminder_days_left": reminder_days_left,
        "summary": summary,
    }


def get_pm_subscription_state(
    user_id: int,
    *,
    as_of_date: Optional[date] = None,
    currency_code: Optional[str] = None,
    evaluate_due: bool = False,
    session=None,
) -> Dict[str, Any]:
    """Return authoritative PM subscription & access state for a user."""
    return get_programme_subscription_state(
        user_id,
        PM_PROGRAM_SLUG,
        as_of_date=as_of_date,
        currency_code=currency_code,
        evaluate_due=evaluate_due,
        session=session,
    )


def get_pt_subscription_state(
    user_id: int,
    *,
    as_of_date: Optional[date] = None,
    currency_code: Optional[str] = None,
    evaluate_due: bool = False,
    session=None,
) -> Dict[str, Any]:
    """Return authoritative ProTrade subscription & access state for a user."""
    return get_programme_subscription_state(
        user_id,
        PT_PROGRAM_SLUG,
        as_of_date=as_of_date,
        currency_code=currency_code,
        evaluate_due=evaluate_due,
        session=session,
    )


def has_active_paid_subscription_coverage(
    user_id: int,
    program_slug: str,
    *,
    as_of_date: Optional[date] = None,
    session=None,
) -> bool:
    """Return True if ``user_id`` has an already-paid subscription period covering ``today``.

    Guarantees zero double-charging during deactivation transitions (ON -> OFF while a user's
    already-paid monthly period has not yet expired).
    """
    sess = session or db.session
    if not _table_exists("ait_program_subscription_period", sess):
        return False
    today = as_of_date or billing_today()
    try:
        with sess.begin_nested():
            covered = sess.execute(
                text(
                    """
                    SELECT 1
                      FROM ait_program_subscription_period
                     WHERE user_id = :uid
                       AND program_slug = :slug
                       AND is_paid = TRUE
                       AND period_start <= :today
                       AND period_end > :today
                     LIMIT 1
                    """
                ),
                {"uid": int(user_id), "slug": program_slug, "today": today},
            ).scalar()
        return covered is not None
    except Exception:
        return False


def pt_activity_covered_by_subscription(
    user_id: int,
    *,
    as_of_date: Optional[date] = None,
    session=None,
) -> bool:
    """Return True when covered ProTrade activities must NOT incur separate transaction charges.

    Covers BOTH:
    1. ProTrade monthly subscription billing is currently activated (ON), AND
    2. Transition safety: user holds an already-paid PT subscription period covering ``today``
       even if global PT activation was subsequently toggled OFF (preventing double charging).
    """
    sess = session or db.session
    if is_pt_monthly_billing_enabled(session=sess):
        return True
    return has_active_paid_subscription_coverage(
        user_id,
        PT_PROGRAM_SLUG,
        as_of_date=as_of_date,
        session=sess,
    )


def is_pt_user_suspended(
    user_id: int,
    *,
    as_of_date: Optional[date] = None,
    session=None,
) -> bool:
    """Return True only when PT monthly billing is ON and ``user_id`` is read-only suspended."""
    sess = session or db.session
    if not is_pt_monthly_billing_enabled(session=sess):
        return False
    st = get_pt_subscription_state(
        user_id,
        as_of_date=as_of_date,
        evaluate_due=True,
        session=sess,
    )
    return bool(st.get("is_read_only", False))


def preview_programme_subscription_activation(
    program_slug: str,
    *,
    as_of_date: Optional[date] = None,
    session=None,
) -> Dict[str, Any]:
    """Read-only administrative preview of expected prospective deductions before activation."""
    adapter = get_subscription_adapter(program_slug)
    sess = session or db.session
    today = as_of_date or billing_today()
    cfg = adapter.load_pricing_config(session=sess)
    ctrl = get_programme_subscription_control(adapter.program_slug, session=sess)
    user_ids = adapter.active_user_ids(sess)

    rows: List[dict] = []
    total_standard = Decimal("0.00")
    total_discount = Decimal("0.00")
    total_expected = Decimal("0.00")
    total_actual_deducted = Decimal("0.00")
    total_paid_periods = 0
    total_sufficient = 0
    total_shortfall = 0

    paid_totals_by_uid: Dict[int, Dict[str, Any]] = {}
    if user_ids and _table_exists("ait_program_subscription_period", sess):
        try:
            with sess.begin_nested():
                p_agg = sess.execute(
                    text("""
                        SELECT user_id,
                               COUNT(*)::int AS paid_cnt,
                               COALESCE(SUM(tariff_tokens), 0.00) AS paid_sum
                          FROM ait_program_subscription_period
                         WHERE program_slug = :slug
                           AND is_paid = TRUE
                           AND status = 'paid'
                           AND user_id = ANY(:ids)
                         GROUP BY user_id
                    """),
                    {"slug": adapter.program_slug, "ids": user_ids},
                ).mappings().all()
            for pa in p_agg:
                paid_totals_by_uid[int(pa["user_id"])] = {
                    "count": int(pa["paid_cnt"] or 0),
                    "sum": q2(pa["paid_sum"] or Decimal("0.00")),
                }
        except Exception:
            paid_totals_by_uid = {}

    if user_ids:
        users = sess.execute(
            text('SELECT id, name, email FROM "user" WHERE id = ANY(:ids) ORDER BY lower(COALESCE(name, email)), id'),
            {"ids": user_ids},
        ).mappings().all()
        for u in users:
            uid = int(u["id"])
            st = get_programme_subscription_state(uid, adapter.program_slug, as_of_date=today, evaluate_due=False, session=sess)
            summary_obj = st["summary"]
            std_t = q2(st["standard_total"])
            disc_t = q2(st["discount_total"])
            tariff = st["upcoming_tariff"]
            avail = st["available_balance"]
            shortfall = q2(max(Decimal("0.00"), tariff - avail))
            prospective_date = st["next_renewal_date"] if (st["next_renewal_date"] and st["next_renewal_date"] >= today) else today
            paid_info = paid_totals_by_uid.get(uid) or {"count": 0, "sum": Decimal("0.00")}

            total_standard = q2(total_standard + std_t)
            total_discount = q2(total_discount + disc_t)
            total_expected = q2(total_expected + tariff)
            total_actual_deducted = q2(total_actual_deducted + paid_info["sum"])
            total_paid_periods += paid_info["count"]
            if shortfall > 0:
                total_shortfall += 1
            else:
                total_sufficient += 1

            clients_list = list(summary_obj.get("clients") or [])
            basic_c = int(summary_obj.get("basic_client_count", sum(1 for c in clients_list if c.get("tier") == "basic")))
            comp_c = int(summary_obj.get("comprehensive_client_count", sum(1 for c in clients_list if c.get("tier") == "comprehensive")))

            rows.append({
                "user_id": uid,
                "user_name": u["name"] or u["email"] or f"User #{uid}",
                "user_email": u["email"] or "",
                "classification": st["classification"],
                "classification_label": st["classification_label"],
                "is_franchise_eligible": bool(st["is_franchise_eligible"]),
                "is_active_franchisee": bool(st["is_active_franchisee"]),
                "franchisee_number": st.get("franchisee_number"),
                "qualifies_for_commercial": bool(st["qualifies_for_commercial"]),
                "applied_discount_pct": int(st["applied_discount_pct"]),
                "independent_client_count": summary_obj["independent_client_count"],
                "basic_client_count": basic_c,
                "comprehensive_client_count": comp_c,
                "property_count": summary_obj["property_count"],
                "shop_count": int(summary_obj.get("shop_count", summary_obj["property_count"])),
                "standard_total": std_t,
                "standard_total_2dp": f"{std_t:.2f}",
                "standard_total_display": format_tokens(std_t),
                "discount_total": disc_t,
                "discount_total_2dp": f"{disc_t:.2f}",
                "discount_total_display": format_tokens(disc_t),
                "monthly_tariff": tariff,
                "monthly_tariff_2dp": f"{tariff:.2f}",
                "monthly_tariff_display": format_tokens(tariff),
                "available_balance": avail,
                "available_balance_display": format_tokens(avail),
                "shortfall": shortfall,
                "shortfall_display": format_tokens(shortfall),
                "current_status": st["status"],
                "current_status_label": st["status_label"],
                "commencement_date": st.get("commencement_date"),
                "next_renewal_date": st.get("next_renewal_date"),
                "grace_until": st.get("grace_until"),
                "last_deduction_at": st.get("last_deduction_at"),
                "last_paid_tariff": st.get("last_paid_tariff"),
                "last_paid_tariff_display": st.get("last_paid_tariff_display"),
                "paid_periods_count": paid_info["count"],
                "total_actual_deducted": paid_info["sum"],
                "total_actual_deducted_display": format_tokens(paid_info["sum"]),
                "prospective_date": prospective_date,
                "can_cover": shortfall == Decimal("0.00"),
            })

    return {
        "program_slug": adapter.program_slug,
        "program_label": adapter.program_label,
        "as_of_date": today,
        "control": ctrl,
        "config": cfg.to_dict(),
        "rows": rows,
        "eligible_count": len(rows),
        "sufficient_count": total_sufficient,
        "shortfall_count": total_shortfall,
        "total_standard_tokens": total_standard,
        "total_standard_display": format_tokens(total_standard),
        "total_discount_tokens": total_discount,
        "total_discount_display": format_tokens(total_discount),
        "total_expected_tokens": total_expected,
        "total_expected_display": format_tokens(total_expected),
        "total_actual_deducted_tokens": total_actual_deducted,
        "total_actual_deducted_display": format_tokens(total_actual_deducted),
        "total_paid_periods": total_paid_periods,
    }


def preview_pm_subscription_activation(*, as_of_date: Optional[date] = None, session=None) -> Dict[str, Any]:
    return preview_programme_subscription_activation(PM_PROGRAM_SLUG, as_of_date=as_of_date, session=session)


def preview_pt_subscription_activation(*, as_of_date: Optional[date] = None, session=None) -> Dict[str, Any]:
    return preview_programme_subscription_activation(PT_PROGRAM_SLUG, as_of_date=as_of_date, session=session)


# ---------------------------------------------------------------------------
# Wallet Transaction Ledger Statement & PDF Output (Single User Financial Record)
# ---------------------------------------------------------------------------


def build_wallet_ledger_statement(
    user_id: int,
    *,
    date_from: Optional[date] = None,
    date_to: Optional[date] = None,
    session=None,
) -> Dict[str, Any]:
    """Build exact reconciled Credit / Debit / Running Balance statement from ait_token_transaction."""
    sess = session or db.session
    wallet_row = None
    if _table_exists("ait_token_wallet", sess):
        wallet_row = sess.execute(
            text("SELECT id, balance, created_at FROM ait_token_wallet WHERE user_id = :uid LIMIT 1"),
            {"uid": int(user_id)},
        ).mappings().first()

    if not wallet_row:
        return {
            "wallet_id": None,
            "date_from": date_from,
            "date_to": date_to,
            "opening_balance": Decimal("0.00"),
            "opening_balance_display": "0.00",
            "total_credits": Decimal("0.00"),
            "total_credits_display": "0.00",
            "total_deductions": Decimal("0.00"),
            "total_deductions_display": "0.00",
            "closing_balance": Decimal("0.00"),
            "closing_balance_display": "0.00",
            "current_wallet_balance": Decimal("0.00"),
            "current_wallet_balance_display": "0.00",
            "rows": [],
        }

    wid = int(wallet_row["id"])
    wallet_balance = q2(wallet_row["balance"])

    all_txns = sess.execute(
        text("""
            SELECT id, amount, description, created_at
              FROM ait_token_transaction
             WHERE wallet_id = :wid
             ORDER BY created_at ASC, id ASC
        """),
        {"wid": wid},
    ).mappings().all()

    opening = Decimal("0.00")
    total_credits = Decimal("0.00")
    total_deductions = Decimal("0.00")
    running = Decimal("0.00")
    rows: List[dict] = []

    tz = billing_tz()

    for tx in all_txns:
        amt = q2(tx["amount"])
        created = tx["created_at"]
        if isinstance(created, datetime):
            if created.tzinfo is None:
                local_dt = created.replace(tzinfo=timezone.utc).astimezone(tz)
            else:
                local_dt = created.astimezone(tz)
            tx_date = local_dt.date()
            date_label = local_dt.strftime("%d %b %Y")
            datetime_label = local_dt.strftime("%d %b %Y, %H:%M")
        else:
            tx_date = None
            date_label = ""
            datetime_label = ""

        if date_from is not None and tx_date is not None and tx_date < date_from:
            opening = q2(opening + amt)
            running = opening
            continue

        if date_to is not None and tx_date is not None and tx_date > date_to:
            continue

        running = q2(running + amt)
        credit = amt if amt > 0 else Decimal("0.00")
        debit = q2(-amt) if amt < 0 else Decimal("0.00")
        total_credits = q2(total_credits + credit)
        total_deductions = q2(total_deductions + debit)

        rows.append({
            "id": int(tx["id"]),
            "date": tx_date,
            "date_label": date_label,
            "datetime_label": datetime_label,
            "description": tx["description"] or "Wallet Transaction",
            "amount": amt,
            "credit": credit,
            "credit_display": f"{credit:.2f}" if credit > 0 else "—",
            "debit": debit,
            "debit_display": f"{debit:.2f}" if debit > 0 else "—",
            "balance": running,
            "balance_display": f"{running:.2f}",
        })

    closing = q2(opening + total_credits - total_deductions)
    return {
        "wallet_id": wid,
        "date_from": date_from,
        "date_to": date_to,
        "opening_balance": opening,
        "opening_balance_display": f"{opening:.2f}",
        "total_credits": total_credits,
        "total_credits_display": f"{total_credits:.2f}",
        "total_deductions": total_deductions,
        "total_deductions_display": f"{total_deductions:.2f}",
        "closing_balance": closing,
        "closing_balance_display": f"{closing:.2f}",
        "current_wallet_balance": wallet_balance,
        "current_wallet_balance_display": f"{wallet_balance:.2f}",
        "rows": rows,
    }


def render_wallet_ledger_pdf(
    statement: Dict[str, Any],
    *,
    user_name: str,
    user_email: str,
    programme_label: str = "AIT Token Wallet",
) -> bytes:
    """Render a clean printable PDF of the Token Wallet Transaction Ledger using ReportLab."""
    from reportlab.lib import colors
    from reportlab.lib.pagesizes import A4
    from reportlab.lib.styles import ParagraphStyle, getSampleStyleSheet
    from reportlab.lib.units import mm
    from reportlab.platypus import Paragraph, SimpleDocTemplate, Spacer, Table, TableStyle

    buf = io.BytesIO()
    doc = SimpleDocTemplate(
        buf,
        pagesize=A4,
        leftMargin=16 * mm,
        rightMargin=16 * mm,
        topMargin=16 * mm,
        bottomMargin=16 * mm,
        title="AIT Token Wallet Transaction Ledger",
    )
    styles = getSampleStyleSheet()
    title_style = ParagraphStyle("LedgerTitle", parent=styles["Heading1"], fontSize=15, textColor=colors.HexColor("#0f172a"), spaceAfter=4)
    meta_style = ParagraphStyle("LedgerMeta", parent=styles["Normal"], fontSize=9, textColor=colors.HexColor("#334155"), leading=13)
    cell_style = ParagraphStyle("LedgerCell", parent=styles["Normal"], fontSize=8.5, textColor=colors.HexColor("#0f172a"), leading=11)

    elements = []
    elements.append(Paragraph(f"{programme_label} — Transaction Ledger", title_style))

    df = statement["date_from"].strftime("%d %b %Y") if statement.get("date_from") else "Beginning"
    dt = statement["date_to"].strftime("%d %b %Y") if statement.get("date_to") else billing_today().strftime("%d %b %Y")
    gen_str = billing_now().strftime("%d %b %Y, %H:%M SAST")
    elements.append(
        Paragraph(
            f"<b>Account:</b> {user_name} ({user_email})<br/>"
            f"<b>Period:</b> {df} to {dt} &nbsp;&nbsp;|&nbsp;&nbsp; <b>Generated:</b> {gen_str}",
            meta_style,
        )
    )
    elements.append(Spacer(1, 5 * mm))

    # Summary strip
    summary_data = [
        ["Opening Balance", "Total Credits", "Total Deductions", "Closing Balance"],
        [
            f"{statement['opening_balance_display']} tokens",
            f"{statement['total_credits_display']} tokens",
            f"{statement['total_deductions_display']} tokens",
            f"{statement['closing_balance_display']} tokens",
        ],
    ]
    summary_tbl = Table(summary_data, colWidths=[44 * mm, 44 * mm, 44 * mm, 44 * mm])
    summary_tbl.setStyle(
        TableStyle([
            ("BACKGROUND", (0, 0), (-1, 0), colors.HexColor("#f1f5f9")),
            ("TEXTCOLOR", (0, 0), (-1, 0), colors.HexColor("#334155")),
            ("FONTNAME", (0, 0), (-1, 0), "Helvetica-Bold"),
            ("FONTSIZE", (0, 0), (-1, 0), 8),
            ("FONTNAME", (0, 1), (-1, 1), "Helvetica-Bold"),
            ("FONTSIZE", (0, 1), (-1, 1), 10),
            ("TEXTCOLOR", (0, 1), (-1, 1), colors.HexColor("#0f172a")),
            ("BOX", (0, 0), (-1, -1), 0.6, colors.HexColor("#cbd5e1")),
            ("INNERGRID", (0, 0), (-1, -1), 0.4, colors.HexColor("#e2e8f0")),
            ("TOPPADDING", (0, 0), (-1, -1), 6),
            ("BOTTOMPADDING", (0, 0), (-1, -1), 6),
            ("LEFTPADDING", (0, 0), (-1, -1), 6),
            ("RIGHTPADDING", (0, 0), (-1, -1), 6),
        ])
    )
    elements.append(summary_tbl)
    elements.append(Spacer(1, 5 * mm))

    table_rows = [["Date", "Description", "Credit", "Debit", "Balance"]]
    table_rows.append([
        df,
        Paragraph("Opening balance brought forward", cell_style),
        "—",
        "—",
        statement["opening_balance_display"],
    ])
    for r in statement["rows"]:
        table_rows.append([
            r["date_label"],
            Paragraph(r["description"], cell_style),
            r["credit_display"],
            r["debit_display"],
            r["balance_display"],
        ])
    table_rows.append([
        "",
        Paragraph("<b>Period Totals / Closing Balance</b>", cell_style),
        statement["total_credits_display"],
        statement["total_deductions_display"],
        statement["closing_balance_display"],
    ])

    ledger_tbl = Table(table_rows, colWidths=[26 * mm, 78 * mm, 24 * mm, 24 * mm, 24 * mm], repeatRows=1)
    ledger_tbl.setStyle(
        TableStyle([
            ("BACKGROUND", (0, 0), (-1, 0), colors.HexColor("#1e293b")),
            ("TEXTCOLOR", (0, 0), (-1, 0), colors.white),
            ("FONTNAME", (0, 0), (-1, 0), "Helvetica-Bold"),
            ("FONTSIZE", (0, 0), (-1, 0), 8.5),
            ("FONTSIZE", (0, 1), (-1, -1), 8.5),
            ("ALIGN", (2, 0), (-1, -1), "RIGHT"),
            ("VALIGN", (0, 0), (-1, -1), "TOP"),
            ("ROWBACKGROUNDS", (0, 1), (-1, -2), [colors.white, colors.HexColor("#f8fafc")]),
            ("BACKGROUND", (0, -1), (-1, -1), colors.HexColor("#ecfdf5")),
            ("FONTNAME", (0, -1), (-1, -1), "Helvetica-Bold"),
            ("LINEABOVE", (0, -1), (-1, -1), 0.8, colors.HexColor("#0f172a")),
            ("BOX", (0, 0), (-1, -1), 0.5, colors.HexColor("#cbd5e1")),
            ("INNERGRID", (0, 0), (-1, -2), 0.3, colors.HexColor("#e2e8f0")),
            ("TOPPADDING", (0, 0), (-1, -1), 5),
            ("BOTTOMPADDING", (0, 0), (-1, -1), 5),
            ("LEFTPADDING", (0, 0), (-1, -1), 5),
            ("RIGHTPADDING", (0, 0), (-1, -1), 5),
        ])
    )
    elements.append(ledger_tbl)
    doc.build(elements)
    return buf.getvalue()
