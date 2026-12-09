"""Programme-independent Global AIT Franchisee Client Management & Financial Engine.

Architecture:
- Common AIT Franchisee financial layer integrated first with Property Management ('billing'),
  with an extensible programme-adapter registry so ProTrade ('mechanic'/'protrade') and future
  programmes plug in without duplicating client accounts, ledgers, payments, SOAs, or reporting.
- Strictly separates the three financial relationships:
    1. AIT Token Wallet (Franchisee <-> AIT)
    2. Franchisee Client Account (Client <-> Franchisee)
    3. Programme Debtor Account (e.g. PM Tenant Ledger / PT Shop Debtor Ledger)
- Paid-period-only client charge posting derived solely from immutable
  ``ait_program_subscription_period`` snapshots (zero charges during unpaid grace/suspension,
  zero retrospective charges prior to activation, zero duplicates, idempotent reconciliation).
- Append-only immutable ledger using exact ``Decimal`` arithmetic and ``pm_soa_002``-aligned
  reversals/replacements.
- Strict confidentiality: Client SOAs never disclose Commercial discounts, Franchisee margins,
  AIT Token Wallet balances, or internal AIT deductions.
- Banking details are strictly access-controlled and never written to application logs.
"""
from __future__ import annotations

import calendar
import io
import json
import logging
import re
import uuid
from dataclasses import dataclass
from datetime import date, datetime, timezone
from decimal import Decimal, InvalidOperation
from typing import Any, Callable, Dict, List, Optional, Tuple

from sqlalchemy import text
from sqlalchemy.exc import IntegrityError

from app.extensions import db
from app.franchisees import (
    franchise_programme_settings,
    get_user_franchise_eligibility,
    is_franchise_enabled,
    programme_display_name,
)
from app.program_pricing import currency_symbol_for, format_tokens, q2
from app.program_subscriptions import billing_now, billing_today, billing_tz

logger = logging.getLogger(__name__)

FRANCHISE_CLIENT_BILLING_CONTROL_KEY = "franchise_client_billing_control"
PT_FRANCHISE_CLIENT_BILLING_CONTROL_KEY = "pt_franchise_client_billing_control"
PROGRAMME_CLIENT_BILLING_CONTROL_KEYS: Dict[str, str] = {
    "billing": FRANCHISE_CLIENT_BILLING_CONTROL_KEY,
    "mechanic": PT_FRANCHISE_CLIENT_BILLING_CONTROL_KEY,
}
VALID_PAYMENT_METHODS = frozenset({"eft", "cash", "card", "other"})
PAYMENT_METHOD_LABELS = {
    "eft": "EFT",
    "cash": "Cash",
    "card": "Card",
    "other": "Other",
}


def _table_exists(name: str, session) -> bool:
    try:
        with session.begin_nested():
            return session.execute(text("SELECT to_regclass(:n)"), {"n": name}).scalar() is not None
    except Exception:
        return False


def franchise_client_schema_ready(session=None) -> bool:
    sess = session or db.session
    return (
        _table_exists("franchise_client_account", sess)
        and _table_exists("franchise_client_transaction", sess)
        and _table_exists("franchise_billing_profile", sess)
    )


def pt_business_identity_schema_ready(session=None) -> bool:
    """Lightweight check for ``protrade_business`` + ``mech_shops.business_id`` without importing PT routes."""
    sess = session or db.session
    if not (_table_exists("protrade_business", sess) and _table_exists("mech_shops", sess)):
        return False
    try:
        with sess.begin_nested():
            return (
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
    except Exception:
        return False


def format_money(amount: Any, currency_code: Optional[str] = None) -> str:
    val = q2(amount or Decimal("0.00"))
    sym = currency_symbol_for(currency_code)
    if val < 0:
        return f"-{sym}{abs(val):.2f}"
    return f"{sym}{val:.2f}"


def parse_reporting_month(raw: Optional[str]) -> Tuple[str, date, date]:
    clean = str(raw or "").strip()
    if not re.fullmatch(r"\d{4}-(0[1-9]|1[0-2])", clean):
        today = billing_today()
        clean = today.strftime("%Y-%m")
    year, month = int(clean[:4]), int(clean[5:7])
    last_day = calendar.monthrange(year, month)[1]
    return clean, date(year, month, 1), date(year, month, last_day)


# ---------------------------------------------------------------------------
# Per-Programme Franchisee Client Billing Controls (Default OFF)
# ---------------------------------------------------------------------------


def _client_billing_control_key(program_slug: str = "billing") -> str:
    slug = (program_slug or "billing").strip().lower()
    if slug in PROGRAMME_CLIENT_BILLING_CONTROL_KEYS:
        return PROGRAMME_CLIENT_BILLING_CONTROL_KEYS[slug]
    return f"{slug}_franchise_client_billing_control"


def get_programme_franchise_client_billing_control(
    program_slug: str = "billing",
    *,
    session=None,
) -> Dict[str, Any]:
    """Read independent Franchisee client billing activation state for ``program_slug`` (default OFF)."""
    sess = session or db.session
    slug = (program_slug or "billing").strip().lower()
    settings_key = _client_billing_control_key(slug)
    state: Dict[str, Any] = {
        "program_slug": slug,
        "program_label": programme_display_name(slug),
        "enabled": False,
        "activated_at": None,
        "updated_at": None,
        "updated_by": None,
        "schema_ready": franchise_client_schema_ready(sess),
    }
    if not _table_exists("system_settings", sess):
        return state
    try:
        with sess.begin_nested():
            raw = sess.execute(
                text("SELECT value FROM system_settings WHERE key = :k LIMIT 1"),
                {"k": settings_key},
            ).scalar()
        if raw:
            parsed = json.loads(raw)
            if isinstance(parsed, dict):
                state["enabled"] = bool(parsed.get("enabled", False))
                state["activated_at"] = parsed.get("activated_at")
                state["updated_at"] = parsed.get("updated_at")
                state["updated_by"] = parsed.get("updated_by")
    except Exception:
        logger.exception("Failed reading %s", settings_key)
    return state


def is_programme_franchise_client_billing_enabled(
    program_slug: str = "billing",
    *,
    session=None,
) -> bool:
    sess = session or db.session
    ctrl = get_programme_franchise_client_billing_control(program_slug, session=sess)
    return bool(ctrl["enabled"] and ctrl["schema_ready"])


def set_programme_franchise_client_billing_enabled(
    program_slug: str,
    enabled: bool,
    *,
    actor_email: Optional[str] = None,
    now_utc: Optional[datetime] = None,
    session=None,
) -> Dict[str, Any]:
    """Toggle independent Franchisee client billing ON or OFF for ``program_slug`` (prospective ``activated_at``)."""
    sess = session or db.session
    slug = (program_slug or "billing").strip().lower()
    settings_key = _client_billing_control_key(slug)
    if enabled and not franchise_client_schema_ready(sess):
        raise RuntimeError(
            "Cannot activate Franchisee client billing until migration franchise_client_001 is applied."
        )
    ts = (now_utc or datetime.now(timezone.utc)).astimezone(timezone.utc)
    iso = ts.strftime("%Y-%m-%dT%H:%M:%SZ")
    existing = get_programme_franchise_client_billing_control(slug, session=sess)
    # Preserve original activated_at if already enabled; set fresh prospective timestamp on enable
    activated_at = (existing.get("activated_at") or iso) if enabled else None
    payload = {
        "enabled": bool(enabled),
        "activated_at": activated_at,
        "updated_at": iso,
        "updated_by": (actor_email or "")[:80] or None,
    }
    encoded = json.dumps(payload, separators=(",", ":"), sort_keys=True)
    updated = sess.execute(
        text("UPDATE system_settings SET value = :v, updated_at = CURRENT_TIMESTAMP WHERE key = :k"),
        {"k": settings_key, "v": encoded},
    ).rowcount
    if not updated:
        sess.execute(
            text("INSERT INTO system_settings (key, value, updated_at) VALUES (:k, :v, CURRENT_TIMESTAMP)"),
            {"k": settings_key, "v": encoded},
        )
    sess.commit()
    return get_programme_franchise_client_billing_control(slug, session=sess)


def get_franchise_client_billing_control(session=None) -> Dict[str, Any]:
    """Read Property Management ('billing') Franchisee client billing activation state (default OFF)."""
    return get_programme_franchise_client_billing_control("billing", session=session)


def is_franchise_client_billing_enabled(session=None) -> bool:
    return is_programme_franchise_client_billing_enabled("billing", session=session)


def set_franchise_client_billing_enabled(
    enabled: bool,
    *,
    actor_email: Optional[str] = None,
    now_utc: Optional[datetime] = None,
    session=None,
) -> Dict[str, Any]:
    """Toggle Property Management ('billing') Franchisee client billing ON or OFF."""
    return set_programme_franchise_client_billing_enabled(
        "billing",
        enabled,
        actor_email=actor_email,
        now_utc=now_utc,
        session=session,
    )


def get_pt_franchise_client_billing_control(session=None) -> Dict[str, Any]:
    """Read ProTrade ('mechanic') Franchisee client billing activation state (default OFF)."""
    return get_programme_franchise_client_billing_control("mechanic", session=session)


def is_pt_franchise_client_billing_enabled(session=None) -> bool:
    return is_programme_franchise_client_billing_enabled("mechanic", session=session)


def set_pt_franchise_client_billing_enabled(
    enabled: bool,
    *,
    actor_email: Optional[str] = None,
    now_utc: Optional[datetime] = None,
    session=None,
) -> Dict[str, Any]:
    """Toggle ProTrade ('mechanic') Franchisee client billing ON or OFF."""
    return set_programme_franchise_client_billing_enabled(
        "mechanic",
        enabled,
        actor_email=actor_email,
        now_utc=now_utc,
        session=session,
    )


def _parse_iso_utc(raw: Optional[str]) -> Optional[datetime]:
    if not raw:
        return None
    try:
        dt = datetime.fromisoformat(str(raw).replace("Z", "+00:00"))
        if dt.tzinfo is None:
            dt = dt.replace(tzinfo=timezone.utc)
        return dt.astimezone(timezone.utc)
    except Exception:
        return None


# ---------------------------------------------------------------------------
# Extensible Programme Adapter Registry (PM Active Now; PT Plugs In Later)
# ---------------------------------------------------------------------------


@dataclass(frozen=True)
class FranchiseProgrammeAdapter:
    program_slug: str
    program_label: str
    code_prefix: str
    list_portfolios: Callable[[int, Any], dict]
    resolve_currency: Callable[[int, Any], str]
    build_activity_rows: Callable[[int, str, Any], dict]


_PROGRAMME_ADAPTERS: Dict[str, FranchiseProgrammeAdapter] = {}


def register_franchise_client_programme(adapter: FranchiseProgrammeAdapter) -> None:
    _PROGRAMME_ADAPTERS[adapter.program_slug.strip().lower()] = adapter


def get_franchise_programme_adapter(program_slug: str) -> Optional[FranchiseProgrammeAdapter]:
    return _PROGRAMME_ADAPTERS.get((program_slug or "").strip().lower())


def registered_client_billing_programmes() -> Tuple[str, ...]:
    return tuple(_PROGRAMME_ADAPTERS.keys())


def _pm_collective_owner_names_by_property(property_ids: List[int], session) -> Dict[int, str]:
    """Read optional PM collective owner display names from bil_utilities_capture_audit (display only)."""
    if not property_ids or not _table_exists("bil_utilities_capture_audit", session):
        return {}
    try:
        with session.begin_nested():
            rows = session.execute(
                text("""
                    SELECT DISTINCT ON (property_id) property_id, after_data
                      FROM bil_utilities_capture_audit
                     WHERE kind = 'collective_owner'
                       AND property_id = ANY(:pids)
                     ORDER BY property_id, id DESC
                """),
                {"pids": [int(p) for p in property_ids]},
            ).mappings().all()
        result: Dict[int, str] = {}
        for r in rows:
            raw = r["after_data"]
            data = json.loads(raw) if isinstance(raw, str) else (raw if isinstance(raw, dict) else {})
            name = str(data.get("collective_owner_name") or data.get("name") or data.get("display_name") or "").strip()
            if name:
                result[int(r["property_id"])] = name
        return result
    except Exception:
        return {}


def _pm_list_portfolios(user_id: int, session) -> dict:
    from app.program_billing.pm_pricing import classify_manager_portfolio

    summary = classify_manager_portfolio(int(user_id), session=session)
    all_pids = [int(pid) for c in summary.get("clients") or [] for pid in c.get("property_ids") or []]
    collective_map = _pm_collective_owner_names_by_property(all_pids, session)

    portfolios = []
    for c in summary.get("clients") or []:
        if not c.get("owner_assigned", False):
            # Unassigned properties are never registered Franchisee clients
            continue
        display_name = c["label"]
        for pid in c.get("property_ids") or []:
            if int(pid) in collective_map:
                display_name = collective_map[int(pid)]
                break
        portfolios.append({
            "client_key": c["client_key"],
            "display_name": display_name,
            "legal_label": c["label"],
            "tier": c["tier"],
            "tier_label": c["tier_label"],
            "property_ids": [int(p) for p in c.get("property_ids") or []],
            "property_names": list(c.get("property_names") or []),
            "property_count": int(c.get("property_count", 0)),
            "meter_count": int(c.get("meter_count", 0)),
            "account_count": int(c.get("account_count", 0)),
            "standard_tariff": q2(c["standard_tariff"]),
            "ait_charge": q2(c["ait_charge"]),
            "potential_margin": q2(c["potential_franchisee_margin"]),
            "discount_pct": int(c.get("discount_pct", 0)),
        })
    return {
        "summary": summary,
        "portfolios": portfolios,
    }


def _pm_resolve_currency(user_id: int, session) -> str:
    from app.program_billing.pm_pricing import resolve_pm_local_currency

    resolved = resolve_pm_local_currency(user_id=int(user_id), prefer_enrollment=True, session=session)
    cur = (resolved.get("currency_code") or "").strip().upper()
    if cur and re.fullmatch(r"[A-Z]{3}", cur):
        return cur
    return "ZAR"


def _pm_build_activity_rows(user_id: int, reporting_month: str, session) -> dict:
    data = _pm_list_portfolios(user_id, session)
    summary = data["summary"]
    portfolios = data["portfolios"]

    has_tenants = _table_exists("bil_tenant", session)
    tenant_cols: set = set()
    if has_tenants:
        try:
            with session.begin_nested():
                tenant_cols = set(
                    session.execute(
                        text("SELECT column_name FROM information_schema.columns WHERE table_name = 'bil_tenant'")
                    ).scalars().all()
                )
        except Exception:
            tenant_cols = set()
    has_muni_stmts = _table_exists("bil_municipal_statement", session) and _table_exists("bil_muni_account", session)

    rows = []
    tot_props = 0
    tot_tenancies = 0
    tot_meters = 0
    tot_accounts = 0
    tot_bills = 0
    tot_std = Decimal("0.00")
    tot_ait = Decimal("0.00")
    tot_margin = Decimal("0.00")

    for p in portfolios:
        pids = p["property_ids"]
        active_tenancies = 0
        if has_tenants and pids:
            active_clause = "AND COALESCE(is_active, true) = true" if "is_active" in tenant_cols else ""
            with session.begin_nested():
                active_tenancies = int(
                    session.execute(
                        text(f"SELECT COUNT(*)::int FROM bil_tenant WHERE property_id = ANY(:pids) {active_clause}"),
                        {"pids": pids},
                    ).scalar()
                    or 0
                )
        muni_bills = 0
        if has_muni_stmts and pids:
            with session.begin_nested():
                muni_bills = int(
                    session.execute(
                        text("""
                            SELECT COUNT(*)::int
                              FROM bil_municipal_statement s
                              JOIN bil_muni_account a ON a.id = s.account_id
                             WHERE a.property_id = ANY(:pids)
                               AND s.period = :period
                        """),
                        {"pids": pids, "period": reporting_month},
                    ).scalar()
                    or 0
                )

        tot_props += p["property_count"]
        tot_tenancies += active_tenancies
        tot_meters += p["meter_count"]
        tot_accounts += p["account_count"]
        tot_bills += muni_bills
        tot_std = q2(tot_std + p["standard_tariff"])
        tot_ait = q2(tot_ait + p["ait_charge"])
        tot_margin = q2(tot_margin + p["potential_margin"])

        rows.append({
            "client_key": p["client_key"],
            "client_name": p["display_name"],
            "classification": p["tier"],
            "classification_label": p["tier_label"],
            "registered_properties": p["property_count"],
            "property_names": p["property_names"],
            "active_tenancies": active_tenancies,
            "registered_meters": p["meter_count"],
            "municipal_accounts": p["account_count"],
            "monthly_municipal_bills": muni_bills,
            "standard_client_tariff": p["standard_tariff"],
            "standard_client_tariff_2dp": f"{p['standard_tariff']:.2f}",
            "ait_charge": p["ait_charge"],
            "ait_charge_2dp": f"{p['ait_charge']:.2f}",
            "potential_margin": p["potential_margin"],
            "potential_margin_2dp": f"{p['potential_margin']:.2f}",
        })

    return {
        "reporting_month": reporting_month,
        "summary": summary,
        "rows": rows,
        "totals": {
            "client_count": len(rows),
            "registered_properties": tot_props,
            "active_tenancies": tot_tenancies,
            "registered_meters": tot_meters,
            "municipal_accounts": tot_accounts,
            "monthly_municipal_bills": tot_bills,
            "standard_client_tariff": tot_std,
            "standard_client_tariff_2dp": f"{tot_std:.2f}",
            "ait_charge": tot_ait,
            "ait_charge_2dp": f"{tot_ait:.2f}",
            "potential_margin": tot_margin,
            "potential_margin_2dp": f"{tot_margin:.2f}",
        },
    }


register_franchise_client_programme(
    FranchiseProgrammeAdapter(
        program_slug="billing",
        program_label="Property Management",
        code_prefix="PM",
        list_portfolios=_pm_list_portfolios,
        resolve_currency=_pm_resolve_currency,
        build_activity_rows=_pm_build_activity_rows,
    )
)


def _pt_trade_label(raw_trade: Optional[str]) -> str:
    clean = str(raw_trade or "mechanic").strip().lower()
    if clean == "boq":
        return "BOQ"
    return clean.replace("_", " ").title()


def _pt_list_portfolios(user_id: int, session) -> dict:
    """Derive ProTrade Franchisee client portfolios strictly from permanent ``protrade_business`` identities.

    Safeguards:
    - One independent ``protrade_business`` record equals ONE Franchisee client, regardless
      of how many shops, branches, or trades are linked to it.
    - Debtors NEVER count as Franchisee clients.
    - Temporary pre-migration ``pt-shop:<id>`` identifiers are NEVER exposed as permanent
      financial client accounts.
    """
    from app.program_mechanic.pt_pricing import (
        business_identity_schema_ready,
        classify_pt_operator_portfolio,
    )

    if not business_identity_schema_ready(session):
        return {
            "summary": {
                "program_slug": "mechanic",
                "program_label": "ProTrade",
                "qualifies_for_commercial": False,
                "commercial_qualifying_clients": 3,
                "commercial_discount_pct": 50,
                "standard_total": Decimal("0.00"),
                "monthly_tariff": Decimal("0.00"),
                "potential_franchisee_margin_total": Decimal("0.00"),
                "clients": [],
            },
            "portfolios": [],
        }

    raw = classify_pt_operator_portfolio(int(user_id), session=session)
    cfg = raw["config"]
    is_eligible_franchisee = bool(raw.get("is_eligible_franchisee", False))

    permanent_clients = [
        c
        for c in (raw.get("clients") or [])
        if c.get("business_id") is not None and str(c.get("client_key") or "").startswith("pt-biz:")
    ]

    # Recompute commercial allocation if any unlinked temporary pt-shop:* entries were excluded
    if len(permanent_clients) != len(raw.get("clients") or []):
        qualifies_for_commercial = bool(
            is_eligible_franchisee and len(permanent_clients) >= cfg.commercial_qualifying_clients
        )
        std_items = [(c["client_key"], q2(c["standard_tariff"])) for c in permanent_clients]
        allocation = cfg.allocate_commercial_charges(
            std_items,
            qualifies_for_commercial=qualifies_for_commercial,
        )
        per_client = allocation["per_client"]
        std_total = q2(allocation["combined_standard"])
        ait_total = q2(allocation["total_ait_charge"])
        margin_total = q2(allocation["total_potential_franchisee_margin"])
        applied_discount_pct = int(allocation["discount_pct"])
    else:
        qualifies_for_commercial = bool(raw.get("qualifies_for_commercial", False))
        per_client = {
            c["client_key"]: {
                "standard_tariff": q2(c["standard_tariff"]),
                "discount_pct": int(c.get("discount_pct", 0)),
                "ait_charge": q2(c["ait_charge"]),
                "potential_franchisee_margin": q2(c["potential_franchisee_margin"]),
            }
            for c in permanent_clients
        }
        std_total = q2(raw.get("combined_standard_tariff", Decimal("0.00")))
        ait_total = q2(raw.get("total_monthly_tokens", Decimal("0.00")))
        margin_total = q2(raw.get("total_potential_franchisee_margin", Decimal("0.00")))
        applied_discount_pct = int(raw.get("commercial_discount_pct", 0))

    portfolios = []
    for c in permanent_clients:
        alloc = per_client[c["client_key"]]
        trades = list(c.get("trades") or [])
        shop_names = list(c.get("shop_names") or [])
        portfolios.append({
            "client_key": c["client_key"],
            "business_id": int(c["business_id"]),
            "display_name": c["label"],
            "legal_label": c["label"],
            "tier": c["tier"],
            "tier_label": c["tier_label"],
            "shop_ids": [int(sid) for sid in (c.get("shop_ids") or [])],
            "shop_names": shop_names,
            "shop_count": int(c.get("shop_count", len(c.get("shop_ids") or []))),
            "trades": trades,
            "trades_display": ", ".join(_pt_trade_label(t) for t in trades),
            "has_active_boq": bool(c.get("has_active_boq", False)),
            "property_ids": [],
            "property_names": shop_names,
            "property_count": int(c.get("shop_count", len(c.get("shop_ids") or []))),
            "contact_email": (c.get("contact_email") or "").strip(),
            "contact_phone": (c.get("contact_phone") or "").strip(),
            "standard_tariff": q2(alloc["standard_tariff"]),
            "ait_charge": q2(alloc["ait_charge"]),
            "potential_margin": q2(alloc["potential_franchisee_margin"]),
            "discount_pct": int(alloc.get("discount_pct", 0)),
        })

    summary = {
        "program_slug": "mechanic",
        "program_label": "ProTrade",
        "user_id": int(user_id),
        "independent_client_count": len(portfolios),
        "qualifies_for_commercial": qualifies_for_commercial,
        "commercial_qualifying_clients": int(cfg.commercial_qualifying_clients),
        "commercial_discount_pct": int(cfg.commercial_discount_pct),
        "applied_discount_pct": applied_discount_pct,
        "standard_total": std_total,
        "monthly_tariff": ait_total,
        "potential_franchisee_margin_total": margin_total,
        "clients": portfolios,
    }
    return {
        "summary": summary,
        "portfolios": portfolios,
    }


def _pt_resolve_currency(user_id: int, session) -> str:
    from app.program_mechanic.pt_pricing import resolve_pt_local_currency

    resolved = resolve_pt_local_currency(user_id=int(user_id), prefer_enrollment=True, session=session)
    cur = (resolved.get("currency_code") or "").strip().upper()
    if cur and re.fullmatch(r"[A-Z]{3}", cur):
        return cur
    return "ZAR"


def _pt_build_activity_rows(user_id: int, reporting_month: str, session) -> dict:
    """Preserve the existing cumulative ProTrade Client Activity view until Stage 5 monthly redesign."""
    rows_out: List[dict] = []
    totals = {"quotations": 0, "invoices": 0, "soas": 0, "tokens_used": 0}
    if _table_exists("mech_shops", session):
        has_docs = _table_exists("protrade_document", session)
        if has_docs:
            with session.begin_nested():
                db_rows = session.execute(
                    text("""
                        SELECT s.business_name,
                               s.trade,
                               COALESCE(r.quotations, 0)::int AS quotations,
                               COALESCE(r.invoices, 0)::int AS invoices,
                               COALESCE(r.soas, 0)::int AS soas,
                               COALESCE(r.tokens_used, 0)::int AS tokens_used
                          FROM mech_shops s
                          LEFT JOIN (
                              SELECT shop_id,
                                     SUM(CASE WHEN kind = 'quote' THEN 1 ELSE 0 END) AS quotations,
                                     SUM(CASE WHEN kind = 'invoice' THEN 1 ELSE 0 END) AS invoices,
                                     SUM(CASE WHEN kind = 'soa' THEN 1 ELSE 0 END) AS soas,
                                     SUM(COALESCE(tokens, 0)) AS tokens_used
                                FROM protrade_document
                               WHERE user_id = :uid
                               GROUP BY shop_id
                          ) r ON r.shop_id = s.id
                         WHERE s.user_id = :uid
                         ORDER BY s.business_name ASC, s.id ASC
                    """),
                    {"uid": int(user_id)},
                ).mappings().all()
        else:
            with session.begin_nested():
                db_rows = session.execute(
                    text("""
                        SELECT business_name, trade,
                               0 AS quotations, 0 AS invoices, 0 AS soas, 0 AS tokens_used
                          FROM mech_shops
                         WHERE user_id = :uid
                         ORDER BY business_name ASC, id ASC
                    """),
                    {"uid": int(user_id)},
                ).mappings().all()
        for r in db_rows:
            item = {
                "business_name": r["business_name"] or "Business",
                "trade": r["trade"] or "mechanic",
                "quotations": int(r["quotations"] or 0),
                "invoices": int(r["invoices"] or 0),
                "soas": int(r["soas"] or 0),
                "tokens_used": int(r["tokens_used"] or 0),
            }
            rows_out.append(item)
            for k in totals:
                totals[k] += item[k]

    return {
        "reporting_month": reporting_month,
        "mode": "pt_legacy_cumulative",
        "rows": rows_out,
        "totals": totals,
    }


register_franchise_client_programme(
    FranchiseProgrammeAdapter(
        program_slug="mechanic",
        program_label="ProTrade",
        code_prefix="PT",
        list_portfolios=_pt_list_portfolios,
        resolve_currency=_pt_resolve_currency,
        build_activity_rows=_pt_build_activity_rows,
    )
)


# ---------------------------------------------------------------------------
# Authorisation Helpers (Strict Server-Side Access Enforcement)
# ---------------------------------------------------------------------------


def authorised_franchise_programmes_for_user(user_id: int, session=None) -> List[dict]:
    """Return Franchise programmes currently enabled for an active Franchisee."""
    sess = session or db.session
    explicit = franchise_programme_settings(session=sess)
    programmes: List[dict] = []
    if is_franchise_enabled("billing", explicit=explicit, name="Property Management"):
        programmes.append({
            "slug": "billing",
            "label": "Property Management",
            "client_billing_supported": True,
        })
    if is_franchise_enabled("mechanic", explicit=explicit, name="ProTrade"):
        programmes.append({
            "slug": "mechanic",
            "label": "ProTrade",
            "client_billing_supported": True,
        })
    return programmes


def get_authorised_client_account(
    franchisee_user_id: int,
    client_account_id: int,
    *,
    expected_program_slug: Optional[str] = None,
    session=None,
) -> dict:
    """Fetch a ``franchise_client_account`` owned by ``franchisee_user_id`` with optional programme check."""
    sess = session or db.session
    if not franchise_client_schema_ready(sess):
        raise PermissionError("Franchisee client account storage is not available.")
    acc = sess.execute(
        text("SELECT * FROM franchise_client_account WHERE id = :aid LIMIT 1"),
        {"aid": int(client_account_id)},
    ).mappings().first()
    if not acc or int(acc["franchisee_user_id"]) != int(franchisee_user_id):
        raise PermissionError("Client account not found or does not belong to your Franchise account.")
    acc_slug = str(acc["program_slug"] or "").strip().lower()
    if expected_program_slug is not None:
        exp = str(expected_program_slug or "").strip().lower()
        if exp and acc_slug != exp:
            raise PermissionError("Client account does not belong to the selected Franchise programme.")
    return dict(acc)


def require_franchise_programme_access(
    user_id: int,
    program_slug: str,
    *,
    require_active_for_write: bool = False,
    allow_suspended_readonly: bool = True,
    session=None,
) -> dict:
    """Enforce server-side Franchise registration and programme eligibility."""
    sess = session or db.session
    slug = (program_slug or "").strip().lower()
    elig = get_user_franchise_eligibility(int(user_id), slug, session=sess)
    if not elig["has_registration"] or elig["registration_status"] != "Approved":
        raise PermissionError("An approved Franchise registration is required to access Franchisee client accounts.")
    if not elig["programme_franchise_enabled"]:
        raise PermissionError(f"Franchise participation is not currently enabled for {programme_display_name(slug)}.")
    if elig["is_suspended"]:
        if require_active_for_write or not allow_suspended_readonly:
            raise PermissionError("Your Franchise registration is suspended. New financial transactions are disabled.")
    return elig


# ---------------------------------------------------------------------------
# Client Account Synchronisation & Listing
# ---------------------------------------------------------------------------


def _next_account_code(franchisee_number: Optional[str], code_prefix: str, session) -> str:
    seq_val = int(session.execute(text("SELECT nextval('franchise_client_code_seq')")).scalar_one())
    fr_part = re.sub(r"[^A-Z0-9-]", "", str(franchisee_number or "FR").upper())[:16] or "FR"
    return f"{fr_part}-{code_prefix}-{seq_val:04d}"


def sync_franchise_client_accounts(
    franchisee_user_id: int,
    program_slug: str = "billing",
    *,
    session=None,
) -> List[dict]:
    """Synchronise Franchisee client accounts from live programme portfolios without duplicating clients.

    - Uses canonical legal portfolio ``client_key`` as immutable financial identity.
    - Uses collective owner name (where configured) for display only.
    - Preserves historical accounts & transactions as ``status='inactive'`` when a portfolio ends.
    """
    sess = session or db.session
    slug = (program_slug or "").strip().lower()
    adapter = get_franchise_programme_adapter(slug)
    if adapter is None or not franchise_client_schema_ready(sess):
        return []

    elig = get_user_franchise_eligibility(int(franchisee_user_id), slug, session=sess)
    if not elig["has_registration"] or elig["registration_status"] != "Approved":
        return []

    data = adapter.list_portfolios(int(franchisee_user_id), sess)
    portfolios = data["portfolios"]
    currency_code = adapter.resolve_currency(int(franchisee_user_id), sess)
    live_by_key = {p["client_key"]: p for p in portfolios}

    existing_rows = sess.execute(
        text("""
            SELECT * FROM franchise_client_account
             WHERE franchisee_user_id = :uid AND program_slug = :slug
             ORDER BY id ASC
        """),
        {"uid": int(franchisee_user_id), "slug": slug},
    ).mappings().all()
    existing_by_key = {str(r["client_key"]): dict(r) for r in existing_rows}

    # Only create/mutate accounts when Franchisee is active & programme enabled; suspended/read-only skips writes
    can_write = bool(elig["is_eligible_for_programme"])
    if can_write:
        for key, p in live_by_key.items():
            if key not in existing_by_key:
                code = _next_account_code(elig.get("franchisee_number"), adapter.code_prefix, sess)
                c_email = (p.get("contact_email") or "").strip()[:254] or None
                c_phone = (p.get("contact_phone") or "").strip()[:40] or None
                sess.execute(
                    text("""
                        INSERT INTO franchise_client_account (
                            franchise_registration_id, franchisee_user_id, program_slug,
                            client_key, account_code, display_name,
                            contact_email, contact_phone,
                            currency_code, status,
                            first_seen_at, created_at, updated_at
                        )
                        VALUES (
                            :rid, :uid, :slug,
                            :ckey, :code, :dname,
                            :cemail, :cphone,
                            :cur, 'active',
                            CURRENT_TIMESTAMP, CURRENT_TIMESTAMP, CURRENT_TIMESTAMP
                        )
                        ON CONFLICT (franchisee_user_id, program_slug, client_key) DO NOTHING
                    """),
                    {
                        "rid": int(elig["registration_id"]),
                        "uid": int(franchisee_user_id),
                        "slug": slug,
                        "ckey": key,
                        "code": code,
                        "dname": str(p["display_name"])[:200],
                        "cemail": c_email,
                        "cphone": c_phone,
                        "cur": currency_code,
                    },
                )
            else:
                ex = existing_by_key[key]
                new_name = str(p["display_name"])[:200]
                c_email = (p.get("contact_email") or "").strip()[:254] or None
                c_phone = (p.get("contact_phone") or "").strip()[:40] or None
                needs_email_backfill = bool(c_email and not (ex.get("contact_email") or "").strip())
                needs_phone_backfill = bool(c_phone and not (ex.get("contact_phone") or "").strip())
                if ex["status"] != "active" or ex["display_name"] != new_name or needs_email_backfill or needs_phone_backfill:
                    sess.execute(
                        text("""
                            UPDATE franchise_client_account
                               SET display_name = :dname,
                                   contact_email = COALESCE(NULLIF(contact_email, ''), :cemail),
                                   contact_phone = COALESCE(NULLIF(contact_phone, ''), :cphone),
                                   status = 'active',
                                   inactive_at = NULL,
                                   updated_at = CURRENT_TIMESTAMP
                             WHERE id = :aid
                        """),
                        {"dname": new_name, "cemail": c_email, "cphone": c_phone, "aid": int(ex["id"])},
                    )

        # Mark departed portfolios inactive while preserving historical accounts and ledgers
        for key, ex in existing_by_key.items():
            if key not in live_by_key and ex["status"] == "active":
                sess.execute(
                    text("""
                        UPDATE franchise_client_account
                           SET status = 'inactive',
                               inactive_at = COALESCE(inactive_at, CURRENT_TIMESTAMP),
                               updated_at = CURRENT_TIMESTAMP
                         WHERE id = :aid
                    """),
                    {"aid": int(ex["id"])},
                )
        sess.commit()

    # Reload accounts with exact Decimal balances from immutable ledger
    accounts = sess.execute(
        text("""
            SELECT a.*,
                   COALESCE((
                       SELECT SUM(t.debit_amount - t.credit_amount)
                         FROM franchise_client_transaction t
                        WHERE t.client_account_id = a.id
                   ), 0.00) AS balance
              FROM franchise_client_account a
             WHERE a.franchisee_user_id = :uid
               AND a.program_slug = :slug
             ORDER BY CASE WHEN a.status = 'active' THEN 0 ELSE 1 END, lower(a.display_name), a.id
        """),
        {"uid": int(franchisee_user_id), "slug": slug},
    ).mappings().all()

    out = []
    for row in accounts:
        live = live_by_key.get(str(row["client_key"]))
        bal = q2(row["balance"] or Decimal("0.00"))
        cur = str(row["currency_code"])
        std_tariff = live["standard_tariff"] if live else Decimal("0.00")
        out.append({
            "id": int(row["id"]),
            "account_code": row["account_code"],
            "client_key": row["client_key"],
            "display_name": row["display_name"],
            "contact_email": row["contact_email"] or "",
            "contact_phone": row["contact_phone"] or "",
            "program_slug": row["program_slug"],
            "program_label": adapter.program_label,
            "currency_code": cur,
            "currency_symbol": currency_symbol_for(cur),
            "status": row["status"],
            "status_label": "Active" if row["status"] == "active" else "Inactive",
            "classification": live["tier"] if live else "inactive",
            "classification_label": live["tier_label"] if live else "Inactive",
            "property_count": int(live["property_count"]) if live else 0,
            "property_names": list(live["property_names"]) if live else [],
            "shop_count": int(live.get("shop_count", 0)) if live else 0,
            "shop_names": list(live.get("shop_names") or []) if live else [],
            "trades": list(live.get("trades") or []) if live else [],
            "trades_display": str(live.get("trades_display") or "") if live else "",
            "monthly_client_tariff": std_tariff,
            "monthly_client_tariff_2dp": f"{std_tariff:.2f}",
            "monthly_client_tariff_display": format_money(std_tariff, cur) if live else "—",
            "balance": bal,
            "balance_2dp": f"{bal:.2f}",
            "balance_display": format_money(bal, cur),
            "is_credit_balance": bal < 0,
        })
    return out


# ---------------------------------------------------------------------------
# Paid-Period-Only Client Charge Posting & Idempotent Reconciliation
# ---------------------------------------------------------------------------


def post_franchise_client_charges_for_period(
    subscription_period_id: int,
    *,
    session=None,
) -> Dict[str, Any]:
    """Post immutable monthly client charges for ONE paid subscription period.

    Safeguards:
    - No-op when that programme's Franchisee client billing control switch is OFF or schema unavailable.
    - Paid-period-only: refuses unpaid ``grace_period`` or ``suspended`` periods.
    - No retrospective charges: refuses periods deducted prior to ``activated_at``.
    - Reads frozen ``portfolio_snapshot_json`` only (never recalculates live tariffs).
    - Never creates permanent ProTrade financial client accounts from temporary ``pt-shop:*`` IDs.
    - Validates subscription period ownership & programme identity against each client account.
    - DB partial unique indexes prevent duplicates even under retries or concurrent calls.
    - Separate financial event: never mutates ``ait_token_wallet``, ``bil_tenant_ledger``, or PT debtors.
    """
    sess = session or db.session
    if not franchise_client_schema_ready(sess) or not _table_exists("ait_program_subscription_period", sess):
        return {"outcome": "client_billing_disabled", "posted": 0, "skipped": 0}

    period = sess.execute(
        text("SELECT * FROM ait_program_subscription_period WHERE id = :pid LIMIT 1"),
        {"pid": int(subscription_period_id)},
    ).mappings().first()
    if not period:
        return {"outcome": "period_not_found", "posted": 0, "skipped": 0}

    slug = str(period["program_slug"] or "").strip().lower()
    ctrl = get_programme_franchise_client_billing_control(slug, session=sess)
    if not (ctrl["enabled"] and ctrl["schema_ready"]):
        return {"outcome": "client_billing_disabled", "posted": 0, "skipped": 0}

    activated_dt = _parse_iso_utc(ctrl.get("activated_at"))

    if not bool(period["is_paid"]) or str(period["status"]) != "paid" or period["deducted_at"] is None:
        return {"outcome": "period_not_paid", "posted": 0, "skipped": 0}

    ded_at = period["deducted_at"]
    if isinstance(ded_at, datetime):
        if ded_at.tzinfo is None:
            ded_at = ded_at.replace(tzinfo=timezone.utc)
        else:
            ded_at = ded_at.astimezone(timezone.utc)
        if activated_dt is not None and ded_at < activated_dt:
            return {"outcome": "pre_activation_skipped", "posted": 0, "skipped": 0}

    adapter = get_franchise_programme_adapter(slug)
    if adapter is None:
        return {"outcome": "programme_unsupported", "posted": 0, "skipped": 0}

    uid = int(period["user_id"])
    elig = get_user_franchise_eligibility(uid, slug, session=sess)
    snap = json.loads(period["portfolio_snapshot_json"] or "{}")

    # Verify user had/has valid Franchise registration for this programme
    snap_eligible = bool(snap.get("is_franchise_eligible", False))
    if not elig["has_registration"] or elig["registration_status"] != "Approved":
        return {"outcome": "not_franchisee", "posted": 0, "skipped": 0}
    if not (elig["is_eligible_for_programme"] or snap_eligible):
        return {"outcome": "franchise_not_eligible", "posted": 0, "skipped": 0}

    clients = list(snap.get("clients") or [])
    if not clients:
        return {"outcome": "no_clients_in_snapshot", "posted": 0, "skipped": 0}

    currency_code = adapter.resolve_currency(uid, sess)
    p_start = period["period_start"]
    p_end = period["period_end"]
    p_key = str(period["period_key"])
    p_ref = str(period["period_reference"])

    posted = 0
    skipped = 0

    for c in clients:
        if not c.get("owner_assigned", True):
            skipped += 1
            continue
        client_key = str(c.get("client_key") or "").strip()
        if not client_key:
            skipped += 1
            continue
        # Never create permanent financial client identities from temporary pre-migration PT shop IDs
        if slug == "mechanic" and not client_key.startswith("pt-biz:"):
            skipped += 1
            continue

        full_tariff = q2(c.get("full_client_tariff") or Decimal("0.00"))
        if full_tariff <= Decimal("0.00"):
            skipped += 1
            continue

        # Resolve or create Franchisee client account owned by this exact (user_id, program_slug)
        acc = sess.execute(
            text("""
                SELECT id, franchisee_user_id, program_slug, currency_code
                  FROM franchise_client_account
                 WHERE franchisee_user_id = :uid
                   AND program_slug = :slug
                   AND client_key = :ckey
                 LIMIT 1
            """),
            {"uid": uid, "slug": slug, "ckey": client_key},
        ).mappings().first()

        if acc is None:
            code = _next_account_code(elig.get("franchisee_number"), adapter.code_prefix, sess)
            dname = str(c.get("label") or client_key)[:200]
            c_email = None
            c_phone = None
            if slug == "mechanic" and c.get("business_id") is not None and _table_exists("protrade_business", sess):
                try:
                    with sess.begin_nested():
                        b_contact = sess.execute(
                            text(
                                "SELECT contact_email, contact_phone FROM protrade_business "
                                "WHERE id = :bid AND user_id = :uid LIMIT 1"
                            ),
                            {"bid": int(c["business_id"]), "uid": uid},
                        ).mappings().first()
                    if b_contact:
                        c_email = (b_contact.get("contact_email") or "").strip()[:254] or None
                        c_phone = (b_contact.get("contact_phone") or "").strip()[:40] or None
                except Exception:
                    pass
            sess.execute(
                text("""
                    INSERT INTO franchise_client_account (
                        franchise_registration_id, franchisee_user_id, program_slug,
                        client_key, account_code, display_name,
                        contact_email, contact_phone,
                        currency_code, status,
                        first_seen_at, created_at, updated_at
                    )
                    VALUES (
                        :rid, :uid, :slug,
                        :ckey, :code, :dname,
                        :cemail, :cphone,
                        :cur, 'active',
                        CURRENT_TIMESTAMP, CURRENT_TIMESTAMP, CURRENT_TIMESTAMP
                    )
                    ON CONFLICT (franchisee_user_id, program_slug, client_key) DO NOTHING
                """),
                {
                    "rid": int(elig["registration_id"]),
                    "uid": uid,
                    "slug": slug,
                    "ckey": client_key,
                    "code": code,
                    "dname": dname,
                    "cemail": c_email,
                    "cphone": c_phone,
                    "cur": currency_code,
                },
            )
            acc = sess.execute(
                text("""
                    SELECT id, franchisee_user_id, program_slug, currency_code
                      FROM franchise_client_account
                     WHERE franchisee_user_id = :uid
                       AND program_slug = :slug
                       AND client_key = :ckey
                     LIMIT 1
                """),
                {"uid": uid, "slug": slug, "ckey": client_key},
            ).mappings().one()

        # Ownership & programme validation against subscription period
        if int(acc["franchisee_user_id"]) != uid or str(acc["program_slug"]) != slug:
            raise ValueError("Client account ownership/programme mismatch against subscription period.")

        acc_id = int(acc["id"])
        acc_cur = str(acc["currency_code"])

        # Duplicate check before insert (reinforced by DB partial unique indexes)
        already = sess.execute(
            text("""
                SELECT id FROM franchise_client_transaction
                 WHERE client_account_id = :aid
                   AND tx_type = 'monthly_charge'
                   AND (subscription_period_id = :spid OR period_key = :pkey)
                 LIMIT 1
            """),
            {"aid": acc_id, "spid": int(period["id"]), "pkey": p_key},
        ).scalar()
        if already is not None:
            skipped += 1
            continue

        tier = str(c.get("tier") or "basic")
        tier_label = str(c.get("tier_label") or ("Comprehensive" if tier == "comprehensive" else "Basic"))
        desc = (
            f"{adapter.program_label} — {tier_label} Monthly Service "
            f"({p_start.strftime('%d %b %Y')} to {p_end.strftime('%d %b %Y')})"
        )
        client_snap = {
            "period_reference": p_ref,
            "period_key": p_key,
            "period_start": p_start.isoformat(),
            "period_end": p_end.isoformat(),
            "tier": tier,
            "tier_label": tier_label,
            "full_client_tariff": f"{full_tariff:.2f}",
            "currency_code": acc_cur,
            "property_ids": c.get("property_ids") or [],
            "property_names": c.get("property_names") or [],
        }
        if slug == "mechanic" or "business_id" in c or "shop_ids" in c:
            client_snap["business_id"] = c.get("business_id")
            client_snap["shop_ids"] = c.get("shop_ids") or []
            client_snap["shop_names"] = c.get("shop_names") or []
            client_snap["trades"] = c.get("trades") or []

        try:
            with sess.begin_nested():
                sess.execute(
                    text("""
                        INSERT INTO franchise_client_transaction (
                            client_account_id, franchisee_user_id, program_slug,
                            tx_date, tx_type, reference, description, currency_code,
                            debit_amount, credit_amount,
                            subscription_period_id, period_key, period_start, period_end,
                            tariff_classification, pricing_snapshot_json,
                            created_by, created_at
                        )
                        VALUES (
                            :aid, :uid, :slug,
                            :txd, 'monthly_charge', :ref, :desc, :cur,
                            :deb, 0.00,
                            :spid, :pkey, :pstart, :pend,
                            :tier, :snap,
                            :actor, CURRENT_TIMESTAMP
                        )
                    """),
                    {
                        "aid": acc_id,
                        "uid": uid,
                        "slug": slug,
                        "txd": p_start,
                        "ref": p_ref,
                        "desc": desc[:300],
                        "cur": acc_cur,
                        "deb": full_tariff,
                        "spid": int(period["id"]),
                        "pkey": p_key,
                        "pstart": p_start,
                        "pend": p_end,
                        "tier": tier,
                        "snap": json.dumps(client_snap, separators=(",", ":"), sort_keys=True),
                        "actor": uid,
                    },
                )
            posted += 1
        except IntegrityError:
            skipped += 1

    sess.commit()
    return {
        "outcome": "posted" if posted > 0 else "already_reconciled",
        "subscription_period_id": int(period["id"]),
        "posted": posted,
        "skipped": skipped,
    }


def reconcile_missing_franchise_client_charges(
    *,
    user_id: Optional[int] = None,
    program_slug: str = "billing",
    session=None,
) -> Dict[str, Any]:
    """Idempotent recovery: post any missing client charges for post-activation paid periods.

    Guarantees:
    - Never creates retrospective charges for periods paid before ``activated_at``.
    - Never posts charges for unpaid grace or suspended periods.
    - Safe to run repeatedly; already-posted client charges are skipped cleanly.
    """
    sess = session or db.session
    slug = (program_slug or "billing").strip().lower()
    ctrl = get_programme_franchise_client_billing_control(slug, session=sess)
    if not (ctrl["enabled"] and ctrl["schema_ready"]):
        return {"enabled": False, "periods_checked": 0, "charges_posted": 0, "charges_skipped": 0}

    activated_dt = _parse_iso_utc(ctrl.get("activated_at"))

    filters = ["program_slug = :slug", "is_paid = TRUE", "status = 'paid'", "deducted_at IS NOT NULL"]
    params: Dict[str, Any] = {"slug": slug}
    if user_id is not None:
        filters.append("user_id = :uid")
        params["uid"] = int(user_id)
    if activated_dt is not None:
        filters.append("deducted_at >= :act_at")
        params["act_at"] = activated_dt

    period_ids = sess.execute(
        text(f"SELECT id FROM ait_program_subscription_period WHERE {' AND '.join(filters)} ORDER BY id ASC"),
        params,
    ).scalars().all()

    total_posted = 0
    total_skipped = 0
    for pid in period_ids:
        res = post_franchise_client_charges_for_period(int(pid), session=sess)
        total_posted += int(res.get("posted", 0))
        total_skipped += int(res.get("skipped", 0))

    return {
        "enabled": True,
        "periods_checked": len(period_ids),
        "charges_posted": total_posted,
        "charges_skipped": total_skipped,
    }


# ---------------------------------------------------------------------------
# Payment Capture & Append-Only Accounting Reversals
# ---------------------------------------------------------------------------


def record_franchise_client_payment(
    franchisee_user_id: int,
    client_account_id: int,
    *,
    tx_date: date,
    amount: Any,
    payment_method: str,
    payment_reference: str,
    notes: Optional[str] = None,
    idempotency_key: Optional[str] = None,
    actor_id: Optional[int] = None,
    session=None,
) -> Dict[str, Any]:
    """Record an immutable payment received directly from a Franchisee client.

    Never touches ``ait_token_wallet`` or programme debtor ledgers (e.g. ``bil_tenant_ledger``).
    Enforces ownership, active non-suspended Franchise status, positive exact Decimal amount,
    and duplicate submission protection via ``idempotency_key``.
    """
    sess = session or db.session
    if not franchise_client_schema_ready(sess):
        raise RuntimeError("Franchisee client ledger schema is not available.")

    acc = sess.execute(
        text("SELECT * FROM franchise_client_account WHERE id = :aid FOR UPDATE"),
        {"aid": int(client_account_id)},
    ).mappings().first()
    if not acc or int(acc["franchisee_user_id"]) != int(franchisee_user_id):
        raise PermissionError("Client account not found or does not belong to your Franchise account.")

    slug = str(acc["program_slug"])
    require_franchise_programme_access(
        int(franchisee_user_id),
        slug,
        require_active_for_write=True,
        session=sess,
    )

    try:
        dec_amount = q2(Decimal(str(amount).strip()))
    except (InvalidOperation, ValueError, TypeError):
        raise ValueError("Enter a valid payment amount.")
    if dec_amount <= Decimal("0.00"):
        raise ValueError("Payment amount must be greater than zero.")

    method = (payment_method or "").strip().lower()
    if method not in VALID_PAYMENT_METHODS:
        raise ValueError("Select a valid payment method (EFT, Cash, Card, or Other).")

    ref = " ".join((payment_reference or "").split())[:120]
    if not ref:
        raise ValueError("Enter a payment reference.")

    clean_notes = (notes or "").strip()[:1000] or None
    idem = (idempotency_key or "").strip()[:64] or None
    if idem:
        existing = sess.execute(
            text("""
                SELECT id, credit_amount, currency_code, reference
                  FROM franchise_client_transaction
                 WHERE client_account_id = :aid AND idempotency_key = :idem
                 LIMIT 1
            """),
            {"aid": int(acc["id"]), "idem": idem},
        ).mappings().first()
        if existing:
            return {
                "duplicate": True,
                "transaction_id": int(existing["id"]),
                "amount": q2(existing["credit_amount"]),
                "currency_code": existing["currency_code"],
                "reference": existing["reference"],
            }

    method_label = PAYMENT_METHOD_LABELS.get(method, method.upper())
    desc = f"Payment received ({method_label})"
    if clean_notes:
        desc = f"{desc} — {clean_notes}"

    try:
        tx_id = int(
            sess.execute(
                text("""
                    INSERT INTO franchise_client_transaction (
                        client_account_id, franchisee_user_id, program_slug,
                        tx_date, tx_type, reference, description, currency_code,
                        debit_amount, credit_amount,
                        payment_method, payment_reference, notes, idempotency_key,
                        created_by, created_at
                    )
                    VALUES (
                        :aid, :uid, :slug,
                        :txd, 'payment', :ref, :desc, :cur,
                        0.00, :cred,
                        :pmethod, :pref, :notes, :idem,
                        :actor, CURRENT_TIMESTAMP
                    )
                    RETURNING id
                """),
                {
                    "aid": int(acc["id"]),
                    "uid": int(franchisee_user_id),
                    "slug": slug,
                    "txd": tx_date,
                    "ref": ref,
                    "desc": desc[:300],
                    "cur": str(acc["currency_code"]),
                    "cred": dec_amount,
                    "pmethod": method,
                    "pref": ref,
                    "notes": clean_notes,
                    "idem": idem,
                    "actor": int(actor_id or franchisee_user_id),
                },
            ).scalar_one()
        )
        sess.commit()
    except IntegrityError:
        sess.rollback()
        if idem:
            existing = sess.execute(
                text("""
                    SELECT id, credit_amount, currency_code, reference
                      FROM franchise_client_transaction
                     WHERE client_account_id = :aid AND idempotency_key = :idem
                     LIMIT 1
                """),
                {"aid": int(acc["id"]), "idem": idem},
            ).mappings().first()
            if existing:
                return {
                    "duplicate": True,
                    "transaction_id": int(existing["id"]),
                    "amount": q2(existing["credit_amount"]),
                    "currency_code": existing["currency_code"],
                    "reference": existing["reference"],
                }
        raise ValueError("This payment submission could not be saved because of a duplicate reference.")

    return {
        "duplicate": False,
        "transaction_id": tx_id,
        "amount": dec_amount,
        "currency_code": str(acc["currency_code"]),
        "reference": ref,
    }


def reverse_franchise_client_transaction(
    franchisee_user_id: int,
    transaction_id: int,
    *,
    reason: str,
    replacement_amount: Any = None,
    replacement_date: Optional[date] = None,
    replacement_method: Optional[str] = None,
    replacement_reference: Optional[str] = None,
    expected_account_id: Optional[int] = None,
    actor_id: Optional[int] = None,
    session=None,
) -> Dict[str, Any]:
    """Append-only reversal (and optional atomic replacement) preserving full audit history.

    Never edits or deletes the original posted row.
    """
    sess = session or db.session
    if not franchise_client_schema_ready(sess):
        raise RuntimeError("Franchisee client ledger schema is not available.")

    clean_reason = " ".join((reason or "").split())[:2000]
    if not clean_reason:
        raise ValueError("Provide a clear reason for reversing this transaction.")

    orig = sess.execute(
        text("SELECT * FROM franchise_client_transaction WHERE id = :tid FOR UPDATE"),
        {"tid": int(transaction_id)},
    ).mappings().first()
    if not orig or int(orig["franchisee_user_id"]) != int(franchisee_user_id):
        raise PermissionError("Transaction not found or does not belong to your Franchise account.")
    if expected_account_id is not None and int(orig["client_account_id"]) != int(expected_account_id):
        raise PermissionError("Transaction does not belong to the specified client account.")

    slug = str(orig["program_slug"])
    require_franchise_programme_access(
        int(franchisee_user_id),
        slug,
        require_active_for_write=True,
        session=sess,
    )

    if str(orig["tx_type"]) == "correction_reversal":
        raise ValueError("A reversal entry cannot itself be reversed.")

    already_reversed = sess.execute(
        text("""
            SELECT id FROM franchise_client_transaction
             WHERE correction_of_id = :tid AND correction_role = 'reversal'
             LIMIT 1
        """),
        {"tid": int(orig["id"])},
    ).scalar()
    if already_reversed is not None:
        raise ValueError("This transaction has already been reversed.")

    group_id = uuid.uuid4().hex  # 32 chars
    rev_debit = q2(orig["credit_amount"])
    rev_credit = q2(orig["debit_amount"])
    rev_ref = f"REV-{orig['id']}"
    rev_desc = f"Reversal of {orig['reference']} ({orig['description']}) — {clean_reason}"
    today = billing_today()

    rev_id = int(
        sess.execute(
            text("""
                INSERT INTO franchise_client_transaction (
                    client_account_id, franchisee_user_id, program_slug,
                    tx_date, tx_type, reference, description, currency_code,
                    debit_amount, credit_amount,
                    correction_of_id, correction_role, correction_group, correction_reason,
                    created_by, created_at
                )
                VALUES (
                    :aid, :uid, :slug,
                    :txd, 'correction_reversal', :ref, :desc, :cur,
                    :deb, :cred,
                    :cof, 'reversal', :cgroup, :creason,
                    :actor, CURRENT_TIMESTAMP
                )
                RETURNING id
            """),
            {
                "aid": int(orig["client_account_id"]),
                "uid": int(franchisee_user_id),
                "slug": slug,
                "txd": today,
                "ref": rev_ref[:120],
                "desc": rev_desc[:300],
                "cur": str(orig["currency_code"]),
                "deb": rev_debit,
                "cred": rev_credit,
                "cof": int(orig["id"]),
                "cgroup": group_id,
                "creason": clean_reason,
                "actor": int(actor_id or franchisee_user_id),
            },
        ).scalar_one()
    )

    rep_id = None
    if replacement_amount is not None and str(replacement_amount).strip() != "":
        try:
            rep_amt = q2(Decimal(str(replacement_amount).strip()))
        except (InvalidOperation, ValueError, TypeError):
            sess.rollback()
            raise ValueError("Enter a valid replacement amount.")
        if rep_amt <= Decimal("0.00"):
            sess.rollback()
            raise ValueError("Replacement amount must be greater than zero.")

        # Preserve original direction (credit if reversing a payment, debit if reversing a charge)
        orig_was_credit = q2(orig["credit_amount"]) > Decimal("0.00")
        rep_deb = Decimal("0.00") if orig_was_credit else rep_amt
        rep_cred = rep_amt if orig_was_credit else Decimal("0.00")
        rep_method = (replacement_method or orig.get("payment_method") or "").strip().lower() or None
        if rep_method and rep_method not in VALID_PAYMENT_METHODS:
            sess.rollback()
            raise ValueError("Select a valid payment method for the replacement entry.")
        rep_ref = " ".join((replacement_reference or orig["reference"] or f"CORR-{orig['id']}").split())[:120]
        rep_desc = f"Corrected entry replacing {orig['reference']} — {clean_reason}"

        rep_id = int(
            sess.execute(
                text("""
                    INSERT INTO franchise_client_transaction (
                        client_account_id, franchisee_user_id, program_slug,
                        tx_date, tx_type, reference, description, currency_code,
                        debit_amount, credit_amount,
                        payment_method, payment_reference,
                        correction_of_id, correction_role, correction_group, correction_reason,
                        created_by, created_at
                    )
                    VALUES (
                        :aid, :uid, :slug,
                        :txd, 'correction_replacement', :ref, :desc, :cur,
                        :deb, :cred,
                        :pmethod, :pref,
                        :cof, 'replacement', :cgroup, :creason,
                        :actor, CURRENT_TIMESTAMP
                    )
                    RETURNING id
                """),
                {
                    "aid": int(orig["client_account_id"]),
                    "uid": int(franchisee_user_id),
                    "slug": slug,
                    "txd": replacement_date or orig["tx_date"],
                    "ref": rep_ref,
                    "desc": rep_desc[:300],
                    "cur": str(orig["currency_code"]),
                    "deb": rep_deb,
                    "cred": rep_cred,
                    "pmethod": rep_method,
                    "pref": rep_ref if orig_was_credit else None,
                    "cof": int(orig["id"]),
                    "cgroup": group_id,
                    "creason": clean_reason,
                    "actor": int(actor_id or franchisee_user_id),
                },
            ).scalar_one()
        )

    sess.commit()
    return {
        "reversal_id": rev_id,
        "replacement_id": rep_id,
        "correction_group": group_id,
    }


# ---------------------------------------------------------------------------
# Franchisee Billing & Banking Profile (Strict Access, Excluded from Logs)
# ---------------------------------------------------------------------------


def get_franchise_billing_profile(franchisee_user_id: int, *, session=None) -> dict:
    """Return Franchisee contact & optional banking details (never logged)."""
    sess = session or db.session
    reg = sess.execute(
        text("""
            SELECT id, full_name, cellphone, email, franchisee_number
              FROM franchise_registration
             WHERE user_id = :uid
             LIMIT 1
        """),
        {"uid": int(franchisee_user_id)},
    ).mappings().first() if _table_exists("franchise_registration", sess) else None

    prof = None
    if _table_exists("franchise_billing_profile", sess):
        prof = sess.execute(
            text("SELECT * FROM franchise_billing_profile WHERE franchisee_user_id = :uid LIMIT 1"),
            {"uid": int(franchisee_user_id)},
        ).mappings().first()

    reg_name = (reg["full_name"] if reg else None) or ""
    reg_email = (reg["email"] if reg else None) or ""
    reg_phone = (reg["cellphone"] if reg else None) or ""
    fr_num = (reg["franchisee_number"] if reg else None) or ""

    business_name = ((prof["business_name"] if prof else None) or reg_name).strip()
    contact_email = ((prof["contact_email"] if prof else None) or reg_email).strip()
    contact_phone = ((prof["contact_phone"] if prof else None) or reg_phone).strip()
    bank_name = ((prof["bank_name"] if prof else None) or "").strip()
    account_holder = ((prof["account_holder"] if prof else None) or "").strip()
    account_number = ((prof["account_number"] if prof else None) or "").strip()
    branch_code = ((prof["branch_code"] if prof else None) or "").strip()
    account_type = ((prof["account_type"] if prof else None) or "").strip()
    payment_reference_hint = ((prof["payment_reference_hint"] if prof else None) or "").strip()

    return {
        "franchise_registration_id": int(reg["id"]) if reg else None,
        "franchisee_number": fr_num,
        "business_name": business_name,
        "contact_email": contact_email,
        "contact_phone": contact_phone,
        "bank_name": bank_name,
        "account_holder": account_holder,
        "account_number": account_number,
        "branch_code": branch_code,
        "account_type": account_type,
        "payment_reference_hint": payment_reference_hint,
        "has_banking_details": bool(bank_name and account_number),
    }


def save_franchise_billing_profile(
    franchisee_user_id: int,
    form_data: dict,
    *,
    program_slug: str = "billing",
    actor_id: Optional[int] = None,
    session=None,
) -> dict:
    """Save Franchisee SOA contact & banking profile (active Franchisees only; never logs values)."""
    sess = session or db.session
    if not franchise_client_schema_ready(sess):
        raise RuntimeError("Franchisee billing profile schema is not available.")

    elig = require_franchise_programme_access(
        int(franchisee_user_id),
        program_slug,
        require_active_for_write=True,
        session=sess,
    )

    def _clean(key: str, max_len: int) -> Optional[str]:
        val = " ".join(str(form_data.get(key) or "").split())[:max_len]
        return val or None

    vals = {
        "rid": int(elig["registration_id"]),
        "uid": int(franchisee_user_id),
        "bname": _clean("business_name", 160),
        "cemail": _clean("contact_email", 254),
        "cphone": _clean("contact_phone", 40),
        "bank": _clean("bank_name", 120),
        "holder": _clean("account_holder", 160),
        "accno": _clean("account_number", 64),
        "branch": _clean("branch_code", 32),
        "atype": _clean("account_type", 40),
        "hint": _clean("payment_reference_hint", 160),
        "actor": int(actor_id or franchisee_user_id),
    }

    updated = sess.execute(
        text("""
            UPDATE franchise_billing_profile
               SET business_name = :bname,
                   contact_email = :cemail,
                   contact_phone = :cphone,
                   bank_name = :bank,
                   account_holder = :holder,
                   account_number = :accno,
                   branch_code = :branch,
                   account_type = :atype,
                   payment_reference_hint = :hint,
                   updated_by = :actor,
                   updated_at = CURRENT_TIMESTAMP
             WHERE franchisee_user_id = :uid
        """),
        vals,
    ).rowcount
    if not updated:
        sess.execute(
            text("""
                INSERT INTO franchise_billing_profile (
                    franchise_registration_id, franchisee_user_id,
                    business_name, contact_email, contact_phone,
                    bank_name, account_holder, account_number, branch_code, account_type,
                    payment_reference_hint, updated_by, created_at, updated_at
                )
                VALUES (
                    :rid, :uid,
                    :bname, :cemail, :cphone,
                    :bank, :holder, :accno, :branch, :atype,
                    :hint, :actor, CURRENT_TIMESTAMP, CURRENT_TIMESTAMP
                )
            """),
            vals,
        )
    sess.commit()
    return get_franchise_billing_profile(int(franchisee_user_id), session=sess)


def update_client_account_contact(
    franchisee_user_id: int,
    client_account_id: int,
    *,
    contact_email: Optional[str] = None,
    contact_phone: Optional[str] = None,
    session=None,
) -> None:
    """Update optional client contact email/phone (never alters account_code, client_key, or ledger)."""
    sess = session or db.session
    acc = sess.execute(
        text("SELECT id, franchisee_user_id, program_slug FROM franchise_client_account WHERE id = :aid FOR UPDATE"),
        {"aid": int(client_account_id)},
    ).mappings().first()
    if not acc or int(acc["franchisee_user_id"]) != int(franchisee_user_id):
        raise PermissionError("Client account not found or does not belong to your Franchise account.")
    require_franchise_programme_access(
        int(franchisee_user_id),
        str(acc["program_slug"]),
        require_active_for_write=True,
        session=sess,
    )
    cemail = (contact_email or "").strip()[:254] or None
    cphone = (contact_phone or "").strip()[:40] or None
    sess.execute(
        text("""
            UPDATE franchise_client_account
               SET contact_email = :em,
                   contact_phone = :ph,
                   updated_at = CURRENT_TIMESTAMP
             WHERE id = :aid
        """),
        {"em": cemail, "ph": cphone, "aid": int(acc["id"])},
    )
    sess.commit()


# ---------------------------------------------------------------------------
# Individual Client Statement of Account (Strictly Confidential — Zero Margins!)
# ---------------------------------------------------------------------------


def build_client_soa(
    franchisee_user_id: int,
    client_account_id: int,
    *,
    date_from: Optional[date] = None,
    date_to: Optional[date] = None,
    expected_program_slug: Optional[str] = None,
    allow_admin: bool = False,
    session=None,
) -> dict:
    """Build exact reconciled Client Statement of Account.

    STRICT CONFIDENTIALITY: Never includes Commercial discount, Franchisee margin,
    AIT Token Wallet balance, or internal AIT deductions.
    """
    sess = session or db.session
    if not franchise_client_schema_ready(sess):
        raise RuntimeError("Franchisee client ledger schema is not available.")

    acc = sess.execute(
        text("SELECT * FROM franchise_client_account WHERE id = :aid LIMIT 1"),
        {"aid": int(client_account_id)},
    ).mappings().first()
    if not acc:
        raise PermissionError("Client account not found.")
    if not allow_admin and int(acc["franchisee_user_id"]) != int(franchisee_user_id):
        raise PermissionError("You are not authorised to view this client account.")
    if expected_program_slug is not None:
        exp_slug = str(expected_program_slug or "").strip().lower()
        if exp_slug and str(acc["program_slug"] or "").strip().lower() != exp_slug:
            raise PermissionError("Client account does not belong to the selected Franchise programme.")
    if not allow_admin:
        require_franchise_programme_access(
            int(franchisee_user_id),
            str(acc["program_slug"]),
            require_active_for_write=False,
            allow_suspended_readonly=True,
            session=sess,
        )

    owner_uid = int(acc["franchisee_user_id"])
    cur = str(acc["currency_code"])
    profile = get_franchise_billing_profile(owner_uid, session=sess)

    all_txns = sess.execute(
        text("""
            SELECT t.*,
                   EXISTS (
                       SELECT 1 FROM franchise_client_transaction r
                        WHERE r.correction_of_id = t.id AND r.correction_role = 'reversal'
                   ) AS is_reversed
              FROM franchise_client_transaction t
             WHERE t.client_account_id = :aid
             ORDER BY t.tx_date ASC, t.id ASC
        """),
        {"aid": int(acc["id"])},
    ).mappings().all()

    opening = Decimal("0.00")
    total_debits = Decimal("0.00")
    total_credits = Decimal("0.00")
    running = Decimal("0.00")
    rows: List[dict] = []

    for t in all_txns:
        d = t["tx_date"]
        deb = q2(t["debit_amount"])
        cred = q2(t["credit_amount"])
        net = q2(deb - cred)

        if date_from is not None and d < date_from:
            opening = q2(opening + net)
            running = opening
            continue
        if date_to is not None and d > date_to:
            continue

        running = q2(running + net)
        total_debits = q2(total_debits + deb)
        total_credits = q2(total_credits + cred)
        rows.append({
            "id": int(t["id"]),
            "tx_date": d,
            "date_label": d.strftime("%d %b %Y"),
            "tx_type": str(t["tx_type"]),
            "reference": str(t["reference"]),
            "description": str(t["description"]),
            "payment_method": t.get("payment_method"),
            "payment_method_label": PAYMENT_METHOD_LABELS.get(str(t.get("payment_method") or ""), ""),
            "debit": deb,
            "debit_display": f"{deb:.2f}" if deb > 0 else "—",
            "credit": cred,
            "credit_display": f"{cred:.2f}" if cred > 0 else "—",
            "balance": running,
            "balance_display": f"{running:.2f}",
            "is_reversed": bool(t["is_reversed"]),
            "correction_of_id": t.get("correction_of_id"),
            "correction_role": t.get("correction_role"),
        })

    closing = q2(opening + total_debits - total_credits)
    if closing > Decimal("0.00"):
        balance_status_label = "Amount Outstanding"
        balance_status_amount = closing
    elif closing < Decimal("0.00"):
        balance_status_label = "Credit Balance"
        balance_status_amount = abs(closing)
    else:
        balance_status_label = "Settled"
        balance_status_amount = Decimal("0.00")

    return {
        "client_account_id": int(acc["id"]),
        "account_code": str(acc["account_code"]),
        "client_name": str(acc["display_name"]),
        "client_email": str(acc["contact_email"] or ""),
        "client_phone": str(acc["contact_phone"] or ""),
        "client_status": str(acc["status"]),
        "program_slug": str(acc["program_slug"]),
        "program_label": programme_display_name(str(acc["program_slug"])),
        "currency_code": cur,
        "currency_symbol": currency_symbol_for(cur),
        "date_from": date_from,
        "date_to": date_to,
        "period_label": (
            f"{date_from.strftime('%d %b %Y') if date_from else 'Beginning'} to "
            f"{date_to.strftime('%d %b %Y') if date_to else billing_today().strftime('%d %b %Y')}"
        ),
        "franchisee": {
            "business_name": profile["business_name"],
            "contact_email": profile["contact_email"],
            "contact_phone": profile["contact_phone"],
            "bank_name": profile["bank_name"],
            "account_holder": profile["account_holder"],
            "account_number": profile["account_number"],
            "branch_code": profile["branch_code"],
            "account_type": profile["account_type"],
            "payment_reference_hint": profile["payment_reference_hint"],
            "has_banking_details": profile["has_banking_details"],
        },
        "opening_balance": opening,
        "opening_balance_display": format_money(opening, cur),
        "total_debits": total_debits,
        "total_debits_display": format_money(total_debits, cur),
        "total_credits": total_credits,
        "total_credits_display": format_money(total_credits, cur),
        "closing_balance": closing,
        "closing_balance_display": format_money(closing, cur),
        "balance_status_label": balance_status_label,
        "balance_status_amount": balance_status_amount,
        "balance_status_amount_display": format_money(balance_status_amount, cur),
        "rows": rows,
    }


# ---------------------------------------------------------------------------
# Franchisee Monthly Financial Summary & Activity Register
# ---------------------------------------------------------------------------


def build_franchise_financial_summary(
    franchisee_user_id: int,
    program_slug: str = "billing",
    *,
    reporting_month: Optional[str] = None,
    allow_admin: bool = False,
    session=None,
) -> dict:
    """Build exact reconciled monthly Franchisee Financial Summary distinguishing potential margin from cash received."""
    sess = session or db.session
    slug = (program_slug or "billing").strip().lower()
    if not allow_admin:
        require_franchise_programme_access(
            int(franchisee_user_id),
            slug,
            require_active_for_write=False,
            allow_suspended_readonly=True,
            session=sess,
        )

    adapter = get_franchise_programme_adapter(slug)
    if adapter is None:
        raise ValueError(f"Unsupported Franchisee client programme: {slug}")

    month_str, month_start, month_end = parse_reporting_month(reporting_month)
    cur = adapter.resolve_currency(int(franchisee_user_id), sess)
    live_data = adapter.list_portfolios(int(franchisee_user_id), sess)
    live_summary = live_data["summary"]
    portfolios = live_data["portfolios"]

    basic_count = sum(1 for p in portfolios if p["tier"] == "basic")
    comp_count = sum(1 for p in portfolios if p["tier"] == "comprehensive")

    opening_client_balance = Decimal("0.00")
    total_client_charges = Decimal("0.00")
    payments_received = Decimal("0.00")
    adjustments_net = Decimal("0.00")
    closing_outstanding_balances = Decimal("0.00")

    if franchise_client_schema_ready(sess):
        tx_rows = sess.execute(
            text("""
                SELECT tx_date, tx_type, debit_amount, credit_amount, correction_of_id
                  FROM franchise_client_transaction
                 WHERE franchisee_user_id = :uid
                   AND program_slug = :slug
                   AND tx_date <= :mend
                 ORDER BY tx_date ASC, id ASC
            """),
            {"uid": int(franchisee_user_id), "slug": slug, "mend": month_end},
        ).mappings().all()

        # Map original tx types so reversals attribute accurately to charges vs payments
        orig_types: Dict[int, str] = {}
        ref_ids = [int(r["correction_of_id"]) for r in tx_rows if r.get("correction_of_id")]
        if ref_ids:
            for r in sess.execute(
                text("SELECT id, tx_type FROM franchise_client_transaction WHERE id = ANY(:ids)"),
                {"ids": ref_ids},
            ).mappings().all():
                orig_types[int(r["id"])] = str(r["tx_type"])

        for r in tx_rows:
            d = r["tx_date"]
            deb = q2(r["debit_amount"])
            cred = q2(r["credit_amount"])
            net = q2(deb - cred)
            if d < month_start:
                opening_client_balance = q2(opening_client_balance + net)
                continue

            ttype = str(r["tx_type"])
            if ttype == "monthly_charge":
                total_client_charges = q2(total_client_charges + deb)
            elif ttype == "payment":
                payments_received = q2(payments_received + cred)
            elif ttype in ("correction_reversal", "correction_replacement"):
                orig_t = orig_types.get(int(r["correction_of_id"] or 0), "")
                if orig_t == "payment":
                    payments_received = q2(payments_received + cred - deb)
                elif orig_t == "monthly_charge":
                    total_client_charges = q2(total_client_charges + deb - cred)
                else:
                    adjustments_net = q2(adjustments_net + net)
            else:
                adjustments_net = q2(adjustments_net + net)

        closing_outstanding_balances = q2(
            opening_client_balance + total_client_charges + adjustments_net - payments_received
        )

    # Actual AIT subscription deductions & period-snapshot potential margin for this month
    ait_deductions = Decimal("0.00")
    snapshot_standard_total = Decimal("0.00")
    snapshot_margin_total = Decimal("0.00")
    paid_periods_count = 0
    if _table_exists("ait_program_subscription_period", sess):
        p_rows = sess.execute(
            text("""
                SELECT tariff_tokens, standard_total_tokens, retained_margin_tokens
                  FROM ait_program_subscription_period
                 WHERE user_id = :uid
                   AND program_slug = :slug
                   AND is_paid = TRUE
                   AND status = 'paid'
                   AND period_start >= :mstart
                   AND period_start <= :mend
            """),
            {"uid": int(franchisee_user_id), "slug": slug, "mstart": month_start, "mend": month_end},
        ).mappings().all()
        paid_periods_count = len(p_rows)
        for pr in p_rows:
            ait_deductions = q2(ait_deductions + q2(pr["tariff_tokens"]))
            snapshot_standard_total = q2(snapshot_standard_total + q2(pr["standard_total_tokens"]))
            snapshot_margin_total = q2(snapshot_margin_total + q2(pr["retained_margin_tokens"]))

    # Potential Franchisee margin:
    # From actual paid period snapshots when paid periods exist (exact client charges - AIT deduction);
    # otherwise fall back to total_client_charges - ait_deductions if charges exist, else live projection.
    if paid_periods_count > 0:
        potential_margin = snapshot_margin_total
        margin_source = "paid_subscription_snapshot"
    elif total_client_charges > Decimal("0.00"):
        potential_margin = q2(total_client_charges - ait_deductions)
        margin_source = "posted_client_charges"
    else:
        potential_margin = q2(live_summary.get("potential_franchisee_margin_total", Decimal("0.00")))
        margin_source = "live_portfolio_projection"

    # Actual net cash position = Cash actually received from clients - Actual AIT subscription deductions
    actual_net_cash_position = q2(payments_received - ait_deductions)

    return {
        "reporting_month": month_str,
        "month_start": month_start,
        "month_end": month_end,
        "program_slug": slug,
        "program_label": adapter.program_label,
        "currency_code": cur,
        "currency_symbol": currency_symbol_for(cur),
        "active_independent_clients": len(portfolios),
        "basic_clients": basic_count,
        "comprehensive_clients": comp_count,
        "qualifies_for_commercial": bool(live_summary.get("qualifies_for_commercial", False)),
        "commercial_qualifying_clients": int(live_summary.get("commercial_qualifying_clients", 3)),
        "commercial_discount_pct": int(live_summary.get("commercial_discount_pct", 50)),
        "opening_client_balance": opening_client_balance,
        "opening_client_balance_display": format_money(opening_client_balance, cur),
        "total_client_charges": total_client_charges,
        "total_client_charges_display": format_money(total_client_charges, cur),
        "payments_received": payments_received,
        "payments_received_display": format_money(payments_received, cur),
        "adjustments_net": adjustments_net,
        "adjustments_net_display": format_money(adjustments_net, cur),
        "outstanding_client_balances": closing_outstanding_balances,
        "outstanding_client_balances_display": format_money(closing_outstanding_balances, cur),
        "ait_subscription_deductions": ait_deductions,
        "ait_subscription_deductions_display": format_money(ait_deductions, cur),
        "potential_franchisee_margin": potential_margin,
        "potential_franchisee_margin_display": format_money(potential_margin, cur),
        "margin_source": margin_source,
        "actual_net_cash_position": actual_net_cash_position,
        "actual_net_cash_position_display": format_money(actual_net_cash_position, cur),
        "paid_periods_count": paid_periods_count,
        "live_standard_total": q2(live_summary.get("standard_total", Decimal("0.00"))),
        "live_standard_total_display": format_money(live_summary.get("standard_total", Decimal("0.00")), cur),
        "live_ait_charge": q2(live_summary.get("monthly_tariff", Decimal("0.00"))),
        "live_ait_charge_display": format_money(live_summary.get("monthly_tariff", Decimal("0.00")), cur),
        "live_potential_margin": q2(live_summary.get("potential_franchisee_margin_total", Decimal("0.00"))),
        "live_potential_margin_display": format_money(live_summary.get("potential_franchisee_margin_total", Decimal("0.00")), cur),
    }


def build_franchise_activity_register(
    franchisee_user_id: int,
    program_slug: str = "billing",
    *,
    reporting_month: Optional[str] = None,
    allow_admin: bool = False,
    session=None,
) -> dict:
    sess = session or db.session
    slug = (program_slug or "billing").strip().lower()
    if not allow_admin:
        require_franchise_programme_access(
            int(franchisee_user_id),
            slug,
            require_active_for_write=False,
            allow_suspended_readonly=True,
            session=sess,
        )
    adapter = get_franchise_programme_adapter(slug)
    if adapter is None:
        raise ValueError(f"Unsupported Franchisee client programme: {slug}")
    month_str, _, _ = parse_reporting_month(reporting_month)
    cur = adapter.resolve_currency(int(franchisee_user_id), sess)
    res = adapter.build_activity_rows(int(franchisee_user_id), month_str, sess)
    res["program_slug"] = slug
    res["program_label"] = adapter.program_label
    res["currency_code"] = cur
    res["currency_symbol"] = currency_symbol_for(cur)
    return res


# ---------------------------------------------------------------------------
# Administrative Read-Only Franchisee Oversight
# ---------------------------------------------------------------------------


def build_admin_franchise_oversight(*, reporting_month: Optional[str] = None, session=None) -> dict:
    """Read-only administrative overview across all registered Franchisees (never mutates records)."""
    sess = session or db.session
    month_str, month_start, month_end = parse_reporting_month(reporting_month)
    explicit = franchise_programme_settings(session=sess)
    ctrl = get_franchise_client_billing_control(session=sess)

    table_name = None
    if _table_exists("franchise_registration", sess):
        table_name = "franchise_registration"
    elif _table_exists("ait_franchisee_registration", sess):
        table_name = "ait_franchisee_registration"
    if not table_name:
        return {"reporting_month": month_str, "control": ctrl, "rows": []}

    regs = sess.execute(
        text(f"SELECT id, user_id, email, full_name, status, franchisee_number, history FROM {table_name} ORDER BY id DESC")
    ).mappings().all()

    from app.franchisees import _history_is_suspended

    pm_enabled = is_franchise_enabled("billing", explicit=explicit, name="Property Management")
    pt_enabled = is_franchise_enabled("mechanic", explicit=explicit, name="ProTrade")
    approved_programmes = []
    if pm_enabled:
        approved_programmes.append("Property Management")
    if pt_enabled:
        approved_programmes.append("ProTrade")

    rows = []
    for reg in regs:
        uid = reg["user_id"]
        is_susp = _history_is_suspended(reg.get("history"))
        is_active = str(reg["status"]) == "Approved" and not is_susp
        status_label = "Suspended" if is_susp else ("Active" if is_active else str(reg["status"]))

        fin = None
        if uid is not None and pm_enabled:
            try:
                fin = build_franchise_financial_summary(
                    int(uid),
                    "billing",
                    reporting_month=month_str,
                    allow_admin=True,
                    session=sess,
                )
            except Exception:
                fin = None

        rows.append({
            "registration_id": int(reg["id"]),
            "user_id": int(uid) if uid is not None else None,
            "franchisee_name": reg["full_name"] or reg["email"],
            "email": reg["email"],
            "franchisee_number": reg["franchisee_number"] or "Not assigned",
            "status_label": status_label,
            "is_active": is_active,
            "is_suspended": is_susp,
            "approved_programmes": list(approved_programmes) if is_active else [],
            "independent_client_count": fin["active_independent_clients"] if fin else 0,
            "qualifies_for_commercial": fin["qualifies_for_commercial"] if fin else False,
            "standard_client_charges": fin["total_client_charges"] if fin else Decimal("0.00"),
            "standard_client_charges_display": fin["total_client_charges_display"] if fin else "0.00",
            "live_standard_total_display": format_money(fin["live_standard_total"], fin["currency_code"]) if fin else "0.00",
            "ait_subscription_deductions": fin["ait_subscription_deductions"] if fin else Decimal("0.00"),
            "ait_subscription_deductions_display": fin["ait_subscription_deductions_display"] if fin else "0.00",
            "potential_franchisee_margin": fin["potential_franchisee_margin"] if fin else Decimal("0.00"),
            "potential_franchisee_margin_display": fin["potential_franchisee_margin_display"] if fin else "0.00",
            "payments_received": fin["payments_received"] if fin else Decimal("0.00"),
            "payments_received_display": fin["payments_received_display"] if fin else "0.00",
            "outstanding_client_balances": fin["outstanding_client_balances"] if fin else Decimal("0.00"),
            "outstanding_client_balances_display": fin["outstanding_client_balances_display"] if fin else "0.00",
        })

    return {
        "reporting_month": month_str,
        "control": ctrl,
        "approved_programmes": approved_programmes,
        "rows": rows,
    }


# ---------------------------------------------------------------------------
# ReportLab PDF Renderers (Client SOA, Financial Summary, Activity Register)
# ---------------------------------------------------------------------------


def render_client_soa_pdf(soa: dict) -> bytes:
    """Render Individual Client Statement of Account as A4 PDF (strictly confidential: zero margins/discounts)."""
    from xml.sax.saxutils import escape as xe
    from reportlab.lib import colors
    from reportlab.lib.pagesizes import A4
    from reportlab.lib.styles import ParagraphStyle, getSampleStyleSheet
    from reportlab.lib.units import mm
    from reportlab.platypus import Paragraph, SimpleDocTemplate, Spacer, Table, TableStyle

    buf = io.BytesIO()
    doc = SimpleDocTemplate(
        buf,
        pagesize=A4,
        leftMargin=15 * mm,
        rightMargin=15 * mm,
        topMargin=15 * mm,
        bottomMargin=15 * mm,
        title=f"Statement of Account — {soa['account_code']}",
    )
    styles = getSampleStyleSheet()
    title_s = ParagraphStyle("SoaTitle", parent=styles["Heading1"], fontSize=15, textColor=colors.HexColor("#0f172a"), spaceAfter=4)
    meta_s = ParagraphStyle("SoaMeta", parent=styles["Normal"], fontSize=8.8, leading=12.5, textColor=colors.HexColor("#334155"))
    cell_s = ParagraphStyle("SoaCell", parent=styles["Normal"], fontSize=8.2, leading=10.5, textColor=colors.HexColor("#0f172a"))

    fr = soa["franchisee"]
    gen_str = billing_now().strftime("%d %b %Y, %H:%M SAST")
    elements = [
        Paragraph("Statement of Account", title_s),
        Paragraph(
            f"<b>Issued By:</b> {xe(fr['business_name'])} "
            f"{'(' + xe(fr['contact_email']) + ')' if fr['contact_email'] else ''}"
            f"{' &middot; ' + xe(fr['contact_phone']) if fr['contact_phone'] else ''}<br/>"
            f"<b>Client:</b> {xe(soa['client_name'])} &nbsp;&nbsp;|&nbsp;&nbsp; "
            f"<b>Account Reference:</b> {xe(soa['account_code'])}<br/>"
            f"<b>Programme:</b> {xe(soa['program_label'])} &nbsp;&nbsp;|&nbsp;&nbsp; "
            f"<b>Statement Period:</b> {xe(soa['period_label'])} &nbsp;&nbsp;|&nbsp;&nbsp; "
            f"<b>Generated:</b> {gen_str}",
            meta_s,
        ),
        Spacer(1, 4 * mm),
    ]

    summary_tbl = Table(
        [
            ["Opening Balance", "Total Debits", "Total Credits", soa["balance_status_label"]],
            [
                soa["opening_balance_display"],
                soa["total_debits_display"],
                soa["total_credits_display"],
                soa["balance_status_amount_display"],
            ],
        ],
        colWidths=[45 * mm] * 4,
    )
    summary_tbl.setStyle(
        TableStyle([
            ("BACKGROUND", (0, 0), (-1, 0), colors.HexColor("#f1f5f9")),
            ("FONTNAME", (0, 0), (-1, 0), "Helvetica-Bold"),
            ("FONTSIZE", (0, 0), (-1, 0), 8),
            ("FONTNAME", (0, 1), (-1, 1), "Helvetica-Bold"),
            ("FONTSIZE", (0, 1), (-1, 1), 10),
            ("BOX", (0, 0), (-1, -1), 0.5, colors.HexColor("#cbd5e1")),
            ("INNERGRID", (0, 0), (-1, -1), 0.35, colors.HexColor("#e2e8f0")),
            ("TOPPADDING", (0, 0), (-1, -1), 5),
            ("BOTTOMPADDING", (0, 0), (-1, -1), 5),
            ("LEFTPADDING", (0, 0), (-1, -1), 6),
            ("RIGHTPADDING", (0, 0), (-1, -1), 6),
        ])
    )
    elements.extend([summary_tbl, Spacer(1, 4 * mm)])

    tx_rows = [["Date", "Reference", "Description", "Debit", "Credit", "Balance"]]
    tx_rows.append([
        soa["date_from"].strftime("%d %b %Y") if soa.get("date_from") else "",
        "—",
        Paragraph("Opening balance brought forward", cell_s),
        "—",
        "—",
        f"{soa['opening_balance']:.2f}",
    ])
    for r in soa["rows"]:
        tx_rows.append([
            r["date_label"],
            Paragraph(xe(r["reference"]), cell_s),
            Paragraph(xe(r["description"]), cell_s),
            r["debit_display"],
            r["credit_display"],
            r["balance_display"],
        ])
    tx_rows.append([
        "",
        "",
        Paragraph(f"<b>Closing Balance ({xe(soa['balance_status_label'])})</b>", cell_s),
        f"{soa['total_debits']:.2f}",
        f"{soa['total_credits']:.2f}",
        f"{soa['closing_balance']:.2f}",
    ])

    tbl = Table(tx_rows, colWidths=[22 * mm, 28 * mm, 64 * mm, 22 * mm, 22 * mm, 22 * mm], repeatRows=1)
    tbl.setStyle(
        TableStyle([
            ("BACKGROUND", (0, 0), (-1, 0), colors.HexColor("#1e293b")),
            ("TEXTCOLOR", (0, 0), (-1, 0), colors.white),
            ("FONTNAME", (0, 0), (-1, 0), "Helvetica-Bold"),
            ("FONTSIZE", (0, 0), (-1, 0), 8.2),
            ("FONTSIZE", (0, 1), (-1, -1), 8.0),
            ("ALIGN", (3, 0), (-1, -1), "RIGHT"),
            ("VALIGN", (0, 0), (-1, -1), "TOP"),
            ("ROWBACKGROUNDS", (0, 1), (-1, -2), [colors.white, colors.HexColor("#f8fafc")]),
            ("BACKGROUND", (0, -1), (-1, -1), colors.HexColor("#eff6ff")),
            ("FONTNAME", (0, -1), (-1, -1), "Helvetica-Bold"),
            ("LINEABOVE", (0, -1), (-1, -1), 0.8, colors.HexColor("#0f172a")),
            ("BOX", (0, 0), (-1, -1), 0.5, colors.HexColor("#cbd5e1")),
            ("INNERGRID", (0, 0), (-1, -2), 0.3, colors.HexColor("#e2e8f0")),
            ("TOPPADDING", (0, 0), (-1, -1), 4.5),
            ("BOTTOMPADDING", (0, 0), (-1, -1), 4.5),
            ("LEFTPADDING", (0, 0), (-1, -1), 4.5),
            ("RIGHTPADDING", (0, 0), (-1, -1), 4.5),
        ])
    )
    elements.append(tbl)

    if fr.get("has_banking_details"):
        elements.append(Spacer(1, 5 * mm))
        bank_lines = [
            f"<b>Banking Details for Payment</b>",
            f"Bank: {xe(fr['bank_name'])} &nbsp;&nbsp;|&nbsp;&nbsp; Account Holder: {xe(fr['account_holder'] or fr['business_name'])}",
            f"Account Number: {xe(fr['account_number'])}"
            + (f" &nbsp;&nbsp;|&nbsp;&nbsp; Branch Code: {xe(fr['branch_code'])}" if fr.get("branch_code") else "")
            + (f" &nbsp;&nbsp;|&nbsp;&nbsp; Type: {xe(fr['account_type'])}" if fr.get("account_type") else ""),
            f"Payment Reference: {xe(fr['payment_reference_hint'] or soa['account_code'])}",
        ]
        elements.append(Paragraph("<br/>".join(bank_lines), meta_s))

    doc.build(elements)
    return buf.getvalue()


def render_franchise_financial_summary_pdf(summary: dict, *, franchisee_name: str, franchisee_number: str) -> bytes:
    """Render Monthly Franchisee Financial Summary as A4 PDF."""
    from xml.sax.saxutils import escape as xe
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
        title=f"Franchisee Financial Summary — {summary['reporting_month']}",
    )
    styles = getSampleStyleSheet()
    title_s = ParagraphStyle("FinTitle", parent=styles["Heading1"], fontSize=15, textColor=colors.HexColor("#0f172a"), spaceAfter=4)
    meta_s = ParagraphStyle("FinMeta", parent=styles["Normal"], fontSize=9, leading=13, textColor=colors.HexColor("#334155"))

    elements = [
        Paragraph("Franchisee Monthly Financial Summary", title_s),
        Paragraph(
            f"<b>Franchisee:</b> {xe(franchisee_name)} ({xe(franchisee_number)})<br/>"
            f"<b>Programme:</b> {xe(summary['program_label'])} &nbsp;&nbsp;|&nbsp;&nbsp; "
            f"<b>Month:</b> {xe(summary['reporting_month'])} &nbsp;&nbsp;|&nbsp;&nbsp; "
            f"<b>Generated:</b> {billing_now().strftime('%d %b %Y, %H:%M SAST')}",
            meta_s,
        ),
        Spacer(1, 5 * mm),
    ]

    qual_text = (
        f"Qualifies ({summary['commercial_discount_pct']}% Commercial discount on combined tariff)"
        if summary["qualifies_for_commercial"]
        else f"Standard tariffs ({summary['active_independent_clients']} of {summary['commercial_qualifying_clients']} qualifying clients)"
    )

    rows = [
        ["Financial Item", "Value"],
        ["Active Independent Clients", str(summary["active_independent_clients"])],
        ["Basic Clients", str(summary["basic_clients"])],
        ["Comprehensive Clients", str(summary["comprehensive_clients"])],
        ["Commercial Qualification", qual_text],
        ["Opening Client Balances", summary["opening_client_balance_display"]],
        ["Total Client Charges (Period)", summary["total_client_charges_display"]],
        ["Payments Received (Cash Collected)", summary["payments_received_display"]],
        ["Outstanding Client Balances (Closing)", summary["outstanding_client_balances_display"]],
        ["Actual AIT Subscription Deductions", summary["ait_subscription_deductions_display"]],
        ["Potential Franchisee Margin", summary["potential_franchisee_margin_display"]],
        ["Actual Net Cash Position (Payments Received - AIT Deductions)", summary["actual_net_cash_position_display"]],
    ]

    tbl = Table(rows, colWidths=[118 * mm, 60 * mm])
    tbl.setStyle(
        TableStyle([
            ("BACKGROUND", (0, 0), (-1, 0), colors.HexColor("#1e293b")),
            ("TEXTCOLOR", (0, 0), (-1, 0), colors.white),
            ("FONTNAME", (0, 0), (-1, 0), "Helvetica-Bold"),
            ("FONTSIZE", (0, 0), (-1, -1), 9),
            ("ALIGN", (1, 0), (1, -1), "RIGHT"),
            ("ROWBACKGROUNDS", (0, 1), (-1, -2), [colors.white, colors.HexColor("#f8fafc")]),
            ("BACKGROUND", (0, -1), (-1, -1), colors.HexColor("#ecfdf5")),
            ("FONTNAME", (0, -1), (-1, -1), "Helvetica-Bold"),
            ("BOX", (0, 0), (-1, -1), 0.6, colors.HexColor("#cbd5e1")),
            ("INNERGRID", (0, 0), (-1, -1), 0.35, colors.HexColor("#e2e8f0")),
            ("TOPPADDING", (0, 0), (-1, -1), 6),
            ("BOTTOMPADDING", (0, 0), (-1, -1), 6),
            ("LEFTPADDING", (0, 0), (-1, -1), 7),
            ("RIGHTPADDING", (0, 0), (-1, -1), 7),
        ])
    )
    elements.append(tbl)
    elements.append(Spacer(1, 4 * mm))
    elements.append(
        Paragraph(
            "Note: Unpaid client charges are receivables, not cash received. Commercial Growth Incentive discounts "
            "reduce the Franchisee's AIT Token Wallet deduction and are not an AIT commission payment.",
            meta_s,
        )
    )
    doc.build(elements)
    return buf.getvalue()


def render_franchise_activity_register_pdf(activity: dict, *, franchisee_name: str, franchisee_number: str) -> bytes:
    """Render Franchisee Activity Register as landscape A4 PDF."""
    from xml.sax.saxutils import escape as xe
    from reportlab.lib import colors
    from reportlab.lib.pagesizes import A4, landscape
    from reportlab.lib.styles import ParagraphStyle, getSampleStyleSheet
    from reportlab.lib.units import mm
    from reportlab.platypus import Paragraph, SimpleDocTemplate, Spacer, Table, TableStyle

    buf = io.BytesIO()
    doc = SimpleDocTemplate(
        buf,
        pagesize=landscape(A4),
        leftMargin=11 * mm,
        rightMargin=11 * mm,
        topMargin=12 * mm,
        bottomMargin=12 * mm,
        title=f"Franchisee Activity Register — {activity['reporting_month']}",
    )
    styles = getSampleStyleSheet()
    title_s = ParagraphStyle("ActTitle", parent=styles["Heading1"], fontSize=14, textColor=colors.HexColor("#0f172a"), spaceAfter=3)
    meta_s = ParagraphStyle("ActMeta", parent=styles["Normal"], fontSize=8.5, leading=12, textColor=colors.HexColor("#334155"))
    cell_s = ParagraphStyle("ActCell", parent=styles["Normal"], fontSize=7.8, leading=10, textColor=colors.HexColor("#0f172a"))

    elements = [
        Paragraph(f"Franchisee Activity Register — {xe(activity['program_label'])}", title_s),
        Paragraph(
            f"<b>Franchisee:</b> {xe(franchisee_name)} ({xe(franchisee_number)}) &nbsp;&nbsp;|&nbsp;&nbsp; "
            f"<b>Reporting Month:</b> {xe(activity['reporting_month'])} &nbsp;&nbsp;|&nbsp;&nbsp; "
            f"<b>Generated:</b> {billing_now().strftime('%d %b %Y, %H:%M SAST')}",
            meta_s,
        ),
        Spacer(1, 4 * mm),
    ]

    rows = [[
        "Client",
        "Classification",
        "Properties",
        "Tenancies",
        "Meters",
        "Muni Accounts",
        "Monthly Bills",
        "Standard Tariff",
        "AIT Charge",
        "Potential Margin",
    ]]
    for r in activity["rows"]:
        rows.append([
            Paragraph(xe(r["client_name"]), cell_s),
            r["classification_label"],
            str(r["registered_properties"]),
            str(r["active_tenancies"]),
            str(r["registered_meters"]),
            str(r["municipal_accounts"]),
            str(r["monthly_municipal_bills"]),
            r["standard_client_tariff_2dp"],
            r["ait_charge_2dp"],
            r["potential_margin_2dp"],
        ])
    t = activity["totals"]
    rows.append([
        "Total",
        f"{t['client_count']} clients",
        str(t["registered_properties"]),
        str(t["active_tenancies"]),
        str(t["registered_meters"]),
        str(t["municipal_accounts"]),
        str(t["monthly_municipal_bills"]),
        t["standard_client_tariff_2dp"],
        t["ait_charge_2dp"],
        t["potential_margin_2dp"],
    ])

    tbl = Table(
        rows,
        colWidths=[58 * mm, 28 * mm, 20 * mm, 20 * mm, 18 * mm, 24 * mm, 23 * mm, 28 * mm, 28 * mm, 28 * mm],
        repeatRows=1,
    )
    tbl.setStyle(
        TableStyle([
            ("BACKGROUND", (0, 0), (-1, 0), colors.HexColor("#1e293b")),
            ("TEXTCOLOR", (0, 0), (-1, 0), colors.white),
            ("FONTNAME", (0, 0), (-1, 0), "Helvetica-Bold"),
            ("FONTSIZE", (0, 0), (-1, -1), 8),
            ("ALIGN", (2, 0), (-1, -1), "RIGHT"),
            ("ROWBACKGROUNDS", (0, 1), (-1, -2), [colors.white, colors.HexColor("#f8fafc")]),
            ("BACKGROUND", (0, -1), (-1, -1), colors.HexColor("#eff6ff")),
            ("FONTNAME", (0, -1), (-1, -1), "Helvetica-Bold"),
            ("LINEABOVE", (0, -1), (-1, -1), 0.8, colors.HexColor("#0f172a")),
            ("BOX", (0, 0), (-1, -1), 0.5, colors.HexColor("#cbd5e1")),
            ("INNERGRID", (0, 0), (-1, -2), 0.3, colors.HexColor("#e2e8f0")),
            ("TOPPADDING", (0, 0), (-1, -1), 4.5),
            ("BOTTOMPADDING", (0, 0), (-1, -1), 4.5),
        ])
    )
    elements.append(tbl)
    doc.build(elements)
    return buf.getvalue()


def render_franchise_client_register_pdf(
    accounts: List[dict],
    *,
    program_slug: str,
    program_label: str,
    franchisee_name: str,
    franchisee_number: str,
) -> bytes:
    """Render Franchisee Client Register as landscape A4 PDF for PM or ProTrade."""
    from xml.sax.saxutils import escape as xe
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
        topMargin=12 * mm,
        bottomMargin=12 * mm,
        title=f"Franchisee Client Register — {program_label}",
    )
    styles = getSampleStyleSheet()
    title_s = ParagraphStyle("RegTitle", parent=styles["Heading1"], fontSize=14, textColor=colors.HexColor("#0f172a"), spaceAfter=3)
    meta_s = ParagraphStyle("RegMeta", parent=styles["Normal"], fontSize=8.5, leading=12, textColor=colors.HexColor("#334155"))
    cell_s = ParagraphStyle("RegCell", parent=styles["Normal"], fontSize=7.8, leading=10, textColor=colors.HexColor("#0f172a"))

    elements = [
        Paragraph(f"Franchisee Client Register — {xe(program_label)}", title_s),
        Paragraph(
            f"<b>Franchisee:</b> {xe(franchisee_name)} ({xe(franchisee_number)}) &nbsp;&nbsp;|&nbsp;&nbsp; "
            f"<b>Programme:</b> {xe(program_label)} &nbsp;&nbsp;|&nbsp;&nbsp; "
            f"<b>Generated:</b> {billing_now().strftime('%d %b %Y, %H:%M SAST')}",
            meta_s,
        ),
        Spacer(1, 4 * mm),
    ]

    is_pt = (program_slug or "").strip().lower() == "mechanic"
    if is_pt:
        rows = [[
            "Client Code",
            "Business Name",
            "Associated Shops & Trades",
            "Classification",
            "Standard Tariff",
            "Contact",
            "Account Balance",
            "Status",
        ]]
        for a in accounts:
            shops_txt = ", ".join(a.get("shop_names") or []) or "—"
            trades_txt = a.get("trades_display") or ""
            shop_trade = f"{shops_txt}" + (f" ({trades_txt})" if trades_txt else "")
            contact_parts = [p for p in (a.get("contact_email"), a.get("contact_phone")) if p]
            contact_txt = " / ".join(contact_parts) or "—"
            bal_txt = a["balance_display"] + (" (Cr)" if a.get("is_credit_balance") else "")
            rows.append([
                a["account_code"],
                Paragraph(xe(a["display_name"]), cell_s),
                Paragraph(xe(shop_trade), cell_s),
                a["classification_label"],
                a["monthly_client_tariff_display"],
                Paragraph(xe(contact_txt), cell_s),
                bal_txt,
                a["status_label"],
            ])
        col_widths = [32 * mm, 44 * mm, 58 * mm, 26 * mm, 25 * mm, 42 * mm, 26 * mm, 20 * mm]
        right_align_cols = (4, 6)
    else:
        rows = [[
            "Client Code",
            "Client Name",
            "Classification",
            "Properties",
            "Standard Tariff",
            "Contact",
            "Account Balance",
            "Status",
        ]]
        for a in accounts:
            contact_parts = [p for p in (a.get("contact_email"), a.get("contact_phone")) if p]
            contact_txt = " / ".join(contact_parts) or "—"
            bal_txt = a["balance_display"] + (" (Cr)" if a.get("is_credit_balance") else "")
            rows.append([
                a["account_code"],
                Paragraph(xe(a["display_name"]), cell_s),
                a["classification_label"],
                str(a.get("property_count", 0)),
                a["monthly_client_tariff_display"],
                Paragraph(xe(contact_txt), cell_s),
                bal_txt,
                a["status_label"],
            ])
        col_widths = [34 * mm, 58 * mm, 28 * mm, 22 * mm, 28 * mm, 52 * mm, 29 * mm, 22 * mm]
        right_align_cols = (3, 4, 6)

    if len(rows) == 1:
        rows.append(["—", "No registered independent Franchisee clients yet.", "", "", "", "", "", ""])

    tbl = Table(rows, colWidths=col_widths, repeatRows=1)
    style_cmds = [
        ("BACKGROUND", (0, 0), (-1, 0), colors.HexColor("#1e293b")),
        ("TEXTCOLOR", (0, 0), (-1, 0), colors.white),
        ("FONTNAME", (0, 0), (-1, 0), "Helvetica-Bold"),
        ("FONTSIZE", (0, 0), (-1, -1), 8),
        ("VALIGN", (0, 0), (-1, -1), "TOP"),
        ("ROWBACKGROUNDS", (0, 1), (-1, -1), [colors.white, colors.HexColor("#f8fafc")]),
        ("BOX", (0, 0), (-1, -1), 0.5, colors.HexColor("#cbd5e1")),
        ("INNERGRID", (0, 0), (-1, -1), 0.3, colors.HexColor("#e2e8f0")),
        ("TOPPADDING", (0, 0), (-1, -1), 4.5),
        ("BOTTOMPADDING", (0, 0), (-1, -1), 4.5),
    ]
    for ci in right_align_cols:
        style_cmds.append(("ALIGN", (ci, 0), (ci, -1), "RIGHT"))
    tbl.setStyle(TableStyle(style_cmds))
    elements.append(tbl)
    doc.build(elements)
    return buf.getvalue()


def render_pt_legacy_activity_pdf(report: dict, *, generated: str) -> bytes:
    """Render existing ProTrade cumulative Client Activity Report as A4 PDF via ReportLab."""
    from xml.sax.saxutils import escape as xe
    from reportlab.lib import colors
    from reportlab.lib.pagesizes import A4
    from reportlab.lib.styles import ParagraphStyle, getSampleStyleSheet
    from reportlab.lib.units import mm
    from reportlab.platypus import Paragraph, SimpleDocTemplate, Spacer, Table, TableStyle

    buf = io.BytesIO()
    doc = SimpleDocTemplate(
        buf,
        pagesize=A4,
        leftMargin=15 * mm,
        rightMargin=15 * mm,
        topMargin=15 * mm,
        bottomMargin=15 * mm,
        title="Client Activity Report — ProTrade",
    )
    styles = getSampleStyleSheet()
    title_s = ParagraphStyle("PtActTitle", parent=styles["Heading1"], fontSize=15, textColor=colors.HexColor("#0f172a"), spaceAfter=4)
    meta_s = ParagraphStyle("PtActMeta", parent=styles["Normal"], fontSize=8.8, leading=12.5, textColor=colors.HexColor("#334155"))
    cell_s = ParagraphStyle("PtActCell", parent=styles["Normal"], fontSize=8.2, leading=10.5, textColor=colors.HexColor("#0f172a"))

    elements = [
        Paragraph("Client Activity Report — ProTrade", title_s),
        Paragraph(
            f"<b>Franchisee:</b> {xe(str(report.get('name') or ''))} &nbsp;&nbsp;|&nbsp;&nbsp; "
            f"<b>Franchisee Number:</b> {xe(str(report.get('number') or ''))}<br/>"
            f"<b>Report Date:</b> {xe(str(generated)[:10])} {xe(str(generated)[11:19])} SAST",
            meta_s,
        ),
        Spacer(1, 4 * mm),
    ]

    rows = [["Client / Shop", "Trade", "Quotations", "Invoices", "SOAs", "Tokens Used"]]
    for r in report.get("rows") or []:
        rows.append([
            Paragraph(xe(str(r.get("business_name") or "Business")), cell_s),
            _pt_trade_label(r.get("trade")),
            str(int(r.get("quotations") or 0)),
            str(int(r.get("invoices") or 0)),
            str(int(r.get("soas") or 0)),
            str(int(r.get("tokens_used") or 0)),
        ])
    t = report.get("totals") or {}
    rows.append([
        "TOTAL",
        "",
        str(int(t.get("quotations") or 0)),
        str(int(t.get("invoices") or 0)),
        str(int(t.get("soas") or 0)),
        str(int(t.get("tokens_used") or 0)),
    ])

    tbl = Table(rows, colWidths=[58 * mm, 32 * mm, 22 * mm, 22 * mm, 20 * mm, 26 * mm], repeatRows=1)
    tbl.setStyle(
        TableStyle([
            ("BACKGROUND", (0, 0), (-1, 0), colors.HexColor("#1e293b")),
            ("TEXTCOLOR", (0, 0), (-1, 0), colors.white),
            ("FONTNAME", (0, 0), (-1, 0), "Helvetica-Bold"),
            ("FONTSIZE", (0, 0), (-1, -1), 8.2),
            ("ALIGN", (2, 0), (-1, -1), "RIGHT"),
            ("ROWBACKGROUNDS", (0, 1), (-1, -2), [colors.white, colors.HexColor("#f8fafc")]),
            ("BACKGROUND", (0, -1), (-1, -1), colors.HexColor("#eff6ff")),
            ("FONTNAME", (0, -1), (-1, -1), "Helvetica-Bold"),
            ("LINEABOVE", (0, -1), (-1, -1), 0.8, colors.HexColor("#0f172a")),
            ("BOX", (0, 0), (-1, -1), 0.5, colors.HexColor("#cbd5e1")),
            ("INNERGRID", (0, 0), (-1, -2), 0.3, colors.HexColor("#e2e8f0")),
            ("TOPPADDING", (0, 0), (-1, -1), 4.5),
            ("BOTTOMPADDING", (0, 0), (-1, -1), 4.5),
        ])
    )
    elements.append(tbl)
    elements.append(Spacer(1, 3 * mm))
    elements.append(
        Paragraph(
            "Completed document receipts only; drafts, previews and reprints are excluded. "
            "Tokens Used includes recorded BOQ section charges at their original values.",
            meta_s,
        )
    )
    doc.build(elements)
    return buf.getvalue()
