"""Property Management automatic classification, portfolio identification & pricing engine.

Implements AIT's three-tier Property Management pricing model:
- Basic: one independent client portfolio without Utilities Management (50 tokens/month).
- Comprehensive: one independent client portfolio using Utilities Management (75 tokens/month).
- Commercial: weighted pricing for multiple independent client portfolios
  (first client 100%, every additional independent client 50%).

All monetary/token arithmetic uses exact ``Decimal`` — fractional tariffs (e.g. 37.50)
are never rounded. Collective Owner display names never determine billing identity.
"""
from __future__ import annotations

from dataclasses import dataclass
from decimal import Decimal
from typing import Dict, FrozenSet, List, Optional, Tuple

from sqlalchemy import text

from app.program_pricing import (
    CURRENCY_SYMBOLS,
    TierTariffConfig,
    currency_symbol_for,
    ensure_programme_tier_tariffs,
    format_local_amount,
    format_tokens,
    load_programme_tier_config,
    q2,
)

PM_PROGRAM_SLUG = "billing"


def pm_pricing_config(session=None, *, seed: bool = False) -> TierTariffConfig:
    return load_programme_tier_config(PM_PROGRAM_SLUG, session=session, seed=seed)


def ensure_pm_pricing_tariffs(session=None) -> bool:
    return ensure_programme_tier_tariffs(PM_PROGRAM_SLUG, session=session)


def country_currency_map(session=None) -> Dict[str, str]:
    """Read active alpha2 -> ISO currency code mapping from ref_country_currency.

    Independent of subject_country_price: used only to identify the user's local
    currency for 1 token = 1 local currency unit display.
    """
    if session is None:
        from app.extensions import db
        session = db.session
    if not _table_exists("ref_country_currency", session):
        return {}
    try:
        with session.begin_nested():
            rows = session.execute(
                text("SELECT upper(alpha2) AS code, upper(currency) AS currency FROM ref_country_currency WHERE currency IS NOT NULL")
            ).mappings().all()
        return {
            str(r["code"]).strip(): str(r["currency"]).strip()
            for r in rows
            if r["code"] and r["currency"]
        }
    except Exception:
        return {}


def resolve_pm_local_currency(
    *,
    user_id: Optional[int] = None,
    country_code: Optional[str] = None,
    explicit_currency: Optional[str] = None,
    prefer_enrollment: bool = False,
    session=None,
) -> dict:
    """Resolve the user's local currency for PM display without consulting subject_country_price.

    Never hardcodes ZAR when no country or currency is known.
    When ``prefer_enrollment=True`` and ``user_id`` is provided, the user's persisted
    ``user_enrollment`` (country_code / local_currency) takes precedence over ambient
    session country_code values so subsequent sessions always honor enrollment state.
    """
    if session is None:
        from app.extensions import db
        session = db.session

    def _lookup_currency_for_country(code: Optional[str]) -> Optional[str]:
        if not code or not _table_exists("ref_country_currency", session):
            return None
        try:
            with session.begin_nested():
                found = session.execute(
                    text("SELECT upper(currency) FROM ref_country_currency WHERE upper(alpha2) = :cc LIMIT 1"),
                    {"cc": code},
                ).scalar()
            if found and len(str(found).strip()) == 3:
                return str(found).strip().upper()
        except Exception:
            return None
        return None

    def _load_enrollment_country_currency(uid: Optional[int]) -> Tuple[Optional[str], Optional[str]]:
        if uid is None or not (_table_exists("user_enrollment", session) and _table_exists("auth_subject", session)):
            return None, None
        try:
            with session.begin_nested():
                enr = session.execute(
                    text("""
                        SELECT ue.country_code, ue.local_currency
                        FROM user_enrollment ue
                        JOIN auth_subject s ON s.id = ue.subject_id
                        WHERE ue.user_id = :uid AND lower(s.slug) = 'billing'
                        ORDER BY ue.id DESC
                        LIMIT 1
                    """),
                    {"uid": int(uid)},
                ).mappings().first()
            if not enr:
                return None, None
            enr_cc = str(enr["country_code"]).strip().upper() if enr.get("country_code") else None
            if enr_cc and (len(enr_cc) != 2 or not enr_cc.isalpha()):
                enr_cc = None
            enr_cur = str(enr["local_currency"]).strip().upper() if enr.get("local_currency") else None
            if enr_cur and (len(enr_cur) != 3 or not enr_cur.isalpha()):
                enr_cur = None
            if not enr_cur and enr_cc:
                enr_cur = _lookup_currency_for_country(enr_cc)
            return enr_cc, enr_cur
        except Exception:
            return None, None

    cc = (country_code or "").strip().upper() or None
    if cc and (len(cc) != 2 or not cc.isalpha()):
        cc = None
    cur = (explicit_currency or "").strip().upper() or None
    if cur and (len(cur) != 3 or not cur.isalpha()):
        cur = None

    if prefer_enrollment and user_id is not None:
        enr_cc, enr_cur = _load_enrollment_country_currency(user_id)
        if enr_cc or enr_cur:
            cc = enr_cc or cc
            cur = enr_cur or cur
        if not cur and cc:
            cur = _lookup_currency_for_country(cc)
    else:
        if not cur and cc:
            cur = _lookup_currency_for_country(cc)
        if not cur and user_id is not None:
            enr_cc, enr_cur = _load_enrollment_country_currency(user_id)
            if not cc and enr_cc:
                cc = enr_cc
            if enr_cur:
                cur = enr_cur

    return {
        "country_code": cc,
        "currency_code": cur,
        "currency_symbol": currency_symbol_for(cur),
        "has_currency": bool(cur),
    }


def _table_exists(name: str, session) -> bool:
    try:
        with session.begin_nested():
            return session.execute(text("SELECT to_regclass(:name)"), {"name": name}).scalar() is not None
    except Exception:
        return False


def _table_columns(name: str, session) -> set:
    try:
        with session.begin_nested():
            rows = session.execute(
                text("SELECT column_name FROM information_schema.columns WHERE table_name = :t"),
                {"t": name},
            ).scalars().all()
            return set(rows)
    except Exception:
        return set()


def _owner_identity_key(row: dict) -> str:
    """Stable legal identity key for a registered owner (never uses Collective Owner display name)."""
    id_num = "".join(str(row.get("identity_number") or "").split()).lower()
    id_type = str(row.get("identity_type") or "").strip().lower()
    if id_num:
        return f"id:{id_type}:{id_num}"
    return f"owner:{int(row['owner_id'])}"


def _active_property_rows(manager_id: int, session) -> List[dict]:
    if not _table_exists("bil_property", session):
        return []
    cols = _table_columns("bil_property", session)
    archived_filter = "AND COALESCE(is_archived, false) = false" if "is_archived" in cols else ""
    rows = session.execute(
        text(f"""
            SELECT id, name
            FROM bil_property
            WHERE manager_id = :u {archived_filter}
            ORDER BY id ASC
        """),
        {"u": int(manager_id)},
    ).mappings().all()
    return [dict(r) for r in rows]


def _owners_by_property(property_ids: List[int], session) -> Dict[int, List[dict]]:
    if not property_ids:
        return {}
    if not (_table_exists("bil_property_ownership", session) and _table_exists("bil_owner_identity", session)):
        return {}
    a_cols = _table_columns("bil_property_ownership", session)
    o_cols = _table_columns("bil_owner_identity", session)
    if not ({"id", "property_id", "owner_id"} <= a_cols and {"id", "display_name"} <= o_cols):
        return {}

    filters = ["a.property_id = ANY(:pids)"]
    if "supersedes_id" in a_cols:
        filters.append("NOT EXISTS (SELECT 1 FROM bil_property_ownership newer WHERE newer.supersedes_id = a.id)")
    if "effective_to" in a_cols:
        filters.append("(a.effective_to IS NULL OR a.effective_to >= CURRENT_DATE)")
    id_type_sql = "o.identity_type" if "identity_type" in o_cols else "'' AS identity_type"
    id_num_sql = "o.identity_number" if "identity_number" in o_cols else "'' AS identity_number"

    rows = session.execute(
        text(f"""
            SELECT a.property_id, a.owner_id, o.display_name, {id_type_sql}, {id_num_sql}
            FROM bil_property_ownership a
            JOIN bil_owner_identity o ON o.id = a.owner_id
            WHERE {' AND '.join(filters)}
            ORDER BY a.property_id ASC, a.owner_id ASC
        """),
        {"pids": [int(p) for p in property_ids]},
    ).mappings().all()
    grouped: Dict[int, List[dict]] = {}
    for row in rows:
        grouped.setdefault(int(row["property_id"]), []).append(dict(row))
    return grouped


def _utilities_counts_by_property(property_ids: List[int], session) -> Tuple[Dict[int, int], Dict[int, int]]:
    meter_counts: Dict[int, int] = {}
    account_counts: Dict[int, int] = {}
    if not property_ids:
        return meter_counts, account_counts
    pids = [int(p) for p in property_ids]
    if _table_exists("bil_meter", session):
        m_cols = _table_columns("bil_meter", session)
        status_sql = "AND COALESCE(lower(status), 'active') <> 'deleted'" if "status" in m_cols else ""
        for r in session.execute(
            text(f"""
                SELECT property_id, COUNT(*)::int AS cnt
                FROM bil_meter
                WHERE property_id = ANY(:pids) {status_sql}
                GROUP BY property_id
            """),
            {"pids": pids},
        ).mappings().all():
            meter_counts[int(r["property_id"])] = int(r["cnt"])
    if _table_exists("bil_muni_account", session):
        for r in session.execute(
            text("""
                SELECT property_id, COUNT(*)::int AS cnt
                FROM bil_muni_account
                WHERE property_id = ANY(:pids)
                GROUP BY property_id
            """),
            {"pids": pids},
        ).mappings().all():
            account_counts[int(r["property_id"])] = int(r["cnt"])
    return meter_counts, account_counts


def classify_manager_portfolio(
    manager_id: int,
    session=None,
    *,
    config: Optional[TierTariffConfig] = None,
    assume_utilities_property_id: Optional[int] = None,
    currency_code: Optional[str] = None,
    anchor_client_key: Optional[str] = None,
    prior_anchor_keys: Optional[List[str]] = None,
) -> dict:
    """Compute live client portfolios, automatic tier classification, and exact monthly tariff.

    - Preserves manager-level isolation.
    - Groups properties owned by the same registered owner (or same joint-ownership set)
      into one independent client portfolio.
    - Ignores Collective Owner display names and tenant counts for client identification.
    - Utilities Management is active for a client portfolio iff any property in that portfolio
      has at least one registered meter or municipal account (never triggered by opening Utilities Hub).
    - Respects a persisted billing anchor (``anchor_client_key``) and prior anchor history
      (``prior_anchor_keys``) so temporary removal/reactivation cannot game Commercial pricing.
    """
    if session is None:
        from app.extensions import db
        session = db.session
    cfg = config or pm_pricing_config(session=session)
    props = _active_property_rows(manager_id, session)
    pids = [int(p["id"]) for p in props]
    owners_map = _owners_by_property(pids, session)
    meter_counts, account_counts = _utilities_counts_by_property(pids, session)

    # Group properties by canonical legal ownership set.
    buckets: Dict[Tuple[str, ...], dict] = {}
    for prop in props:
        pid = int(prop["id"])
        prop_owners = owners_map.get(pid) or []
        if prop_owners:
            owner_keys = tuple(sorted({_owner_identity_key(o) for o in prop_owners}))
            owner_names = []
            seen_names = set()
            for o in prop_owners:
                nm = str(o.get("display_name") or "").strip()
                if nm and nm not in seen_names:
                    seen_names.add(nm)
                    owner_names.append(nm)
            portfolio_label = " & ".join(owner_names) if owner_names else prop["name"]
            owner_assigned = True
        else:
            owner_keys = (f"unassigned_property:{pid}",)
            owner_names = []
            portfolio_label = prop["name"]
            owner_assigned = False

        bucket = buckets.get(owner_keys)
        if bucket is None:
            bucket = {
                "client_key": "|".join(owner_keys),
                "label": portfolio_label,
                "owner_assigned": owner_assigned,
                "owner_names": list(owner_names),
                "first_property_id": pid,
                "properties": [],
                "meter_count": 0,
                "account_count": 0,
                "has_utilities": False,
            }
            buckets[owner_keys] = bucket

        m_cnt = meter_counts.get(pid, 0)
        a_cnt = account_counts.get(pid, 0)
        prop_uses_utilities = (m_cnt > 0 or a_cnt > 0 or (assume_utilities_property_id is not None and pid == int(assume_utilities_property_id)))
        bucket["properties"].append({"id": pid, "name": prop["name"], "meter_count": m_cnt, "account_count": a_cnt})
        bucket["meter_count"] += m_cnt
        bucket["account_count"] += a_cnt
        if prop_uses_utilities:
            bucket["has_utilities"] = True

    # Stable deterministic order: earliest active property id identifies default order.
    # If an explicit billing anchor (or earlier historical anchor that has been reactivated)
    # is among the active clients, promote it to index 0 so temporary archive/unarchive
    # cannot manipulate the Commercial 100% vs 50% anchor rule.
    ordered_clients = sorted(buckets.values(), key=lambda b: (b["first_property_id"], b["client_key"]))
    active_keys = {c["client_key"] for c in ordered_clients}
    effective_anchor_key = None
    if prior_anchor_keys:
        for hist_key in prior_anchor_keys:
            if hist_key in active_keys:
                effective_anchor_key = hist_key
                break
    if effective_anchor_key is None and anchor_client_key and anchor_client_key in active_keys:
        effective_anchor_key = anchor_client_key
    if effective_anchor_key is not None:
        ordered_clients = sorted(
            ordered_clients,
            key=lambda b: (0 if b["client_key"] == effective_anchor_key else 1, b["first_property_id"], b["client_key"]),
        )
    elif ordered_clients:
        effective_anchor_key = ordered_clients[0]["client_key"]

    client_breakdown: List[dict] = []
    total_ait_charge = Decimal("0.00")
    total_standard = Decimal("0.00")
    total_retained = Decimal("0.00")

    for idx, client in enumerate(ordered_clients):
        is_first = idx == 0
        uses_utilities = bool(client["has_utilities"])
        client_tier = "comprehensive" if uses_utilities else "basic"
        client_tier_label = "Comprehensive" if uses_utilities else "Basic"
        standard_tariff, ait_charge, retained = cfg.weighted_monthly_for(uses_utilities, is_first_client=is_first)
        total_standard = q2(total_standard + standard_tariff)
        total_ait_charge = q2(total_ait_charge + ait_charge)
        total_retained = q2(total_retained + retained)
        m_cnt_total = int(client["meter_count"])
        a_cnt_total = int(client["account_count"])
        if uses_utilities:
            util_parts = []
            if m_cnt_total > 0:
                util_parts.append(f"{m_cnt_total} registered {'meter' if m_cnt_total == 1 else 'meters'}")
            if a_cnt_total > 0:
                util_parts.append(f"{a_cnt_total} municipal {'account' if a_cnt_total == 1 else 'accounts'}")
            if not util_parts:
                util_parts.append("Utilities Management enabled")
            reason_text = f"Automated Utilities active ({', '.join(util_parts)})"
        else:
            reason_text = "Basic Property Management (no registered meters or municipal accounts)"
        if not client.get("owner_assigned", True):
            reason_text += " · No registered owner linked yet"

        client_breakdown.append({
            "index": idx + 1,
            "is_first_client": is_first,
            "client_key": client["client_key"],
            "label": client["label"],
            "owner_assigned": bool(client.get("owner_assigned", True)),
            "owner_names": list(client.get("owner_names") or []),
            "property_ids": [p["id"] for p in client["properties"]],
            "property_names": [p["name"] for p in client["properties"]],
            "property_count": len(client["properties"]),
            "meter_count": m_cnt_total,
            "account_count": a_cnt_total,
            "uses_utilities": uses_utilities,
            "tier": client_tier,
            "tier_label": client_tier_label,
            "classification_reason": reason_text,
            "weight_pct": 100 if is_first else cfg.commercial_additional_rate_pct,
            "standard_tariff": standard_tariff,
            "standard_tariff_display": format_tokens(standard_tariff),
            "standard_tariff_2dp": f"{standard_tariff:.2f}",
            "standard_tariff_local": format_local_amount(standard_tariff, currency_code),
            "ait_charge": ait_charge,
            "ait_charge_display": format_tokens(ait_charge),
            "ait_charge_2dp": f"{ait_charge:.2f}",
            "ait_charge_local": format_local_amount(ait_charge, currency_code),
            "retained_portion": retained,
            "retained_portion_display": format_tokens(retained),
            "retained_portion_2dp": f"{retained:.2f}",
            "retained_portion_local": format_local_amount(retained, currency_code),
        })

    client_count = len(client_breakdown)
    if client_count >= 2:
        classification = "commercial"
        classification_label = "Commercial"
    elif client_count == 1 and client_breakdown[0]["uses_utilities"]:
        classification = "comprehensive"
        classification_label = "Comprehensive"
    else:
        classification = "basic"
        classification_label = "Basic"

    # A newly registered manager with 0 properties yet classifies as Basic (50 tokens/month baseline).
    if client_count == 0:
        total_ait_charge = q2(cfg.basic_monthly_tokens)
        total_standard = q2(cfg.basic_monthly_tokens)
        total_retained = Decimal("0.00")

    resolved_currency = (currency_code or "").strip().upper() or None
    return {
        "manager_id": int(manager_id),
        "currency_code": resolved_currency,
        "currency_symbol": currency_symbol_for(resolved_currency),
        "classification": classification,
        "classification_label": classification_label,
        "independent_client_count": client_count,
        "property_count": len(props),
        "uses_utilities": any(c["uses_utilities"] for c in client_breakdown),
        "monthly_tariff": total_ait_charge,
        "monthly_tariff_display": format_tokens(total_ait_charge),
        "monthly_tariff_2dp": f"{total_ait_charge:.2f}",
        "monthly_tariff_local": format_local_amount(total_ait_charge, resolved_currency),
        "standard_total": total_standard,
        "standard_total_display": format_tokens(total_standard),
        "standard_total_2dp": f"{total_standard:.2f}",
        "standard_total_local": format_local_amount(total_standard, resolved_currency),
        "retained_total": total_retained,
        "retained_total_display": format_tokens(total_retained),
        "retained_total_2dp": f"{total_retained:.2f}",
        "retained_total_local": format_local_amount(total_retained, resolved_currency),
        "clients": client_breakdown,
        "anchor_client_key": effective_anchor_key,
        "config": cfg.to_dict(currency_code=resolved_currency),
    }


def utilities_activation_impact(manager_id: int, property_id: int, session=None) -> dict:
    """Return pricing-implication details before committing a first meter or municipal account on a property."""
    if session is None:
        from app.extensions import db
        session = db.session
    cfg = pm_pricing_config(session=session)
    before = classify_manager_portfolio(manager_id, session=session, config=cfg)
    pid = int(property_id)
    current_client = next((c for c in before["clients"] if pid in c["property_ids"]), None)
    if current_client is not None and current_client["uses_utilities"]:
        return {
            "will_reclassify": False,
            "property_id": pid,
            "before": before,
            "after": before,
            "client_before": current_client,
            "client_after": current_client,
        }
    after = classify_manager_portfolio(manager_id, session=session, config=cfg, assume_utilities_property_id=pid)
    after_client = next((c for c in after["clients"] if pid in c["property_ids"]), None)
    return {
        "will_reclassify": True,
        "property_id": pid,
        "before": before,
        "after": after,
        "client_before": current_client,
        "client_after": after_client,
        "before_client_charge": current_client["ait_charge_display"] if current_client else format_tokens(cfg.basic_monthly_tokens),
        "after_client_charge": after_client["ait_charge_display"] if after_client else format_tokens(cfg.comprehensive_monthly_tokens),
        "before_total": before["monthly_tariff_display"],
        "after_total": after["monthly_tariff_display"],
        "before_classification": before["classification_label"],
        "after_classification": after["classification_label"],
        "is_additional_commercial_client": bool(after_client and not after_client["is_first_client"]),
    }


def wallet_supports_fractional_tokens(session=None) -> bool:
    """Return True only if ait_token_wallet.balance and ait_token_transaction.amount are numeric/decimal."""
    if session is None:
        from app.extensions import db
        session = db.session
    try:
        rows = session.execute(
            text("""
                SELECT table_name, column_name, data_type
                FROM information_schema.columns
                WHERE (table_name = 'ait_token_wallet' AND column_name = 'balance')
                   OR (table_name = 'ait_token_transaction' AND column_name = 'amount')
            """)
        ).mappings().all()
        if len(rows) < 2:
            return False
        return all(str(r["data_type"]).lower() in ("numeric", "decimal") for r in rows)
    except Exception:
        return False


def evaluate_monthly_billing_safeguards(manager_id: int, billing_month: str, session=None) -> dict:
    """Dry-run safeguard evaluation for the monthly charging engine (never deducts or rounds).

    Explicitly blocks live monthly deduction activation until:
    1. ``ait_token_wallet.balance`` and ``ait_token_transaction.amount`` support exact fractional
       tokens (e.g. NUMERIC(12, 2) for 37.50 / 87.50) via an approved database migration;
    2. An idempotent monthly billing ledger table (UNIQUE manager_id, billing_month) exists; and
    3. Policy rules (billing date anchor, insufficient balance handling, mid-month changes,
       discontinued client portfolios, first-client lock) are explicitly approved.
    """
    if session is None:
        from app.extensions import db
        session = db.session
    summary = classify_manager_portfolio(manager_id, session=session)
    fractional_ready = wallet_supports_fractional_tokens(session)
    monthly_ledger_ready = _table_exists("pm_monthly_billing_charge", session)
    has_fractional_charge = summary["monthly_tariff"] != summary["monthly_tariff"].to_integral_value()

    blockers = []
    if not fractional_ready:
        blockers.append(
            "Wallet schema migration required: ait_token_wallet.balance and ait_token_transaction.amount "
            "are currently INTEGER and cannot store fractional tariffs (e.g. 37.50 / 87.50) without rounding."
        )
    if not monthly_ledger_ready:
        blockers.append(
            "Monthly billing ledger migration required: dedicated idempotent pm_monthly_billing_charge "
            "(UNIQUE manager_id, billing_month) and client billing anchor table not yet created."
        )

    return {
        "manager_id": int(manager_id),
        "billing_month": str(billing_month),
        "summary": summary,
        "monthly_tariff": summary["monthly_tariff"],
        "has_fractional_charge": has_fractional_charge,
        "wallet_supports_fractional_tokens": fractional_ready,
        "monthly_ledger_ready": monthly_ledger_ready,
        "live_deduction_enabled": False,
        "blockers": blockers,
    }


def pm_admin_activity_register(reporting_month: Optional[str] = None, session=None) -> dict:
    """Read-only administrative monitoring register for Property Management users.

    Reports strictly:
      - Registered user (name, email)
      - Current pricing classification (Basic / Comprehensive / Commercial)
      - Independent client count
      - Property count (active)
      - Active tenancy count
      - Registered meter count
      - Municipal bills processed during the reporting month
      - Calculated monthly tariff

    Explicitly excludes lease generation counts, addendum generation counts, and
    total token consumption statistics. Monitoring counts never trigger separate charges.
    """
    from datetime import datetime, timezone
    import re

    if session is None:
        from app.extensions import db
        session = db.session

    month = str(reporting_month or "").strip()
    if not re.fullmatch(r"\d{4}-(0[1-9]|1[0-2])", month):
        month = datetime.now(timezone.utc).strftime("%Y-%m")

    cfg = pm_pricing_config(session=session)
    if not _table_exists("user", session):
        return {"reporting_month": month, "rows": [], "config": cfg.to_dict()}

    has_enrollment = _table_exists("user_enrollment", session) and _table_exists("auth_subject", session)
    has_props = _table_exists("bil_property", session)

    user_ids = set()
    if has_enrollment:
        for uid in session.execute(
            text("""
                SELECT DISTINCT ue.user_id
                FROM user_enrollment ue
                JOIN auth_subject s ON s.id = ue.subject_id
                WHERE lower(s.slug) = 'billing'
                  AND COALESCE(lower(ue.status), '') NOT IN ('archived', 'deleted', 'canceled')
            """)
        ).scalars().all():
            if uid is not None:
                user_ids.add(int(uid))
    if has_props:
        for uid in session.execute(
            text("SELECT DISTINCT manager_id FROM bil_property WHERE manager_id IS NOT NULL")
        ).scalars().all():
            if uid is not None:
                user_ids.add(int(uid))

    if not user_ids:
        return {"reporting_month": month, "rows": [], "config": cfg.to_dict()}

    users = session.execute(
        text('SELECT id, name, email FROM "user" WHERE id = ANY(:ids) ORDER BY lower(COALESCE(name, email)), id'),
        {"ids": sorted(user_ids)},
    ).mappings().all()

    has_tenants = _table_exists("bil_tenant", session)
    tenant_cols = _table_columns("bil_tenant", session) if has_tenants else set()
    has_muni_stmts = _table_exists("bil_municipal_statement", session) and _table_exists("bil_muni_account", session)

    rows = []
    for u in users:
        uid = int(u["id"])
        sub_state = None
        try:
            from app.program_subscriptions import get_pm_subscription_state
            sub_state = get_pm_subscription_state(uid, evaluate_due=False, session=session)
        except Exception:
            sub_state = None

        summary = (sub_state or {}).get("summary") or classify_manager_portfolio(uid, session=session, config=cfg)
        active_pids = [pid for client in summary["clients"] for pid in client["property_ids"]]
        meter_count = sum(int(client["meter_count"]) for client in summary["clients"])

        active_tenancies = 0
        if has_tenants and active_pids:
            active_clause = "AND COALESCE(is_active, true) = true" if "is_active" in tenant_cols else ""
            active_tenancies = int(
                session.execute(
                    text(f"SELECT COUNT(*)::int FROM bil_tenant WHERE property_id = ANY(:pids) {active_clause}"),
                    {"pids": active_pids},
                ).scalar()
                or 0
            )

        muni_bills_month = 0
        if has_muni_stmts and active_pids:
            muni_bills_month = int(
                session.execute(
                    text("""
                        SELECT COUNT(*)::int
                        FROM bil_municipal_statement s
                        JOIN bil_muni_account a ON a.id = s.account_id
                        WHERE a.property_id = ANY(:pids)
                          AND s.period = :period
                    """),
                    {"pids": active_pids, "period": month},
                ).scalar()
                or 0
            )

        rows.append({
            "user_id": uid,
            "user_name": (u["name"] or "").strip() or (u["email"] or f"User #{uid}"),
            "user_email": u["email"] or "",
            "classification": summary["classification"],
            "classification_label": summary["classification_label"],
            "independent_client_count": summary["independent_client_count"],
            "property_count": summary["property_count"],
            "active_tenancy_count": active_tenancies,
            "registered_meter_count": meter_count,
            "municipal_bills_month": muni_bills_month,
            "monthly_tariff": summary["monthly_tariff"],
            "monthly_tariff_display": summary["monthly_tariff_display"],
            "available_balance": sub_state["available_balance"] if sub_state else Decimal("0.00"),
            "available_balance_display": sub_state["available_balance_display"] if sub_state else "0",
            "commencement_date": sub_state["commencement_date"] if sub_state else None,
            "last_deduction_at": sub_state["last_deduction_at"] if sub_state else None,
            "next_renewal_date": sub_state["next_renewal_date"] if sub_state else None,
            "subscription_status": sub_state["status"] if sub_state else "not_commenced",
            "subscription_status_label": sub_state["status_label"] if sub_state else "Not Commenced",
            "shortfall": sub_state["shortfall"] if sub_state else Decimal("0.00"),
            "shortfall_display": sub_state["shortfall_display"] if sub_state else "0",
        })

    return {
        "reporting_month": month,
        "rows": rows,
        "config": cfg.to_dict(),
    }


def get_pm_user_tariff_breakdown(user_id: int, session=None) -> Optional[dict]:
    """Read-only per-portfolio tariff breakdown for a PM user directly from the pricing engine.

    Never duplicates tariff calculation logic; reuses ``get_pm_subscription_state`` /
    ``classify_manager_portfolio`` including persisted Commercial anchor history.
    """
    if session is None:
        from app.extensions import db
        session = db.session
    if not _table_exists("user", session):
        return None
    u = session.execute(
        text('SELECT id, name, email FROM "user" WHERE id = :uid LIMIT 1'),
        {"uid": int(user_id)},
    ).mappings().first()
    if not u:
        return None

    sub_state = None
    try:
        from app.program_subscriptions import get_pm_subscription_state
        sub_state = get_pm_subscription_state(int(user_id), evaluate_due=False, session=session)
    except Exception:
        sub_state = None

    summary = (sub_state or {}).get("summary") or classify_manager_portfolio(int(user_id), session=session)
    clients = list(summary.get("clients") or [])
    return {
        "user_id": int(u["id"]),
        "user_name": (u["name"] or "").strip() or (u["email"] or f"User #{u['id']}"),
        "user_email": u["email"] or "",
        "classification": summary["classification"],
        "classification_label": summary["classification_label"],
        "independent_client_count": int(summary["independent_client_count"]),
        "property_count": int(summary["property_count"]),
        "total_meter_count": sum(int(c["meter_count"]) for c in clients),
        "total_account_count": sum(int(c["account_count"]) for c in clients),
        "standard_total": summary["standard_total"],
        "standard_total_display": summary["standard_total_display"],
        "standard_total_2dp": summary.get("standard_total_2dp", f"{summary['standard_total']:.2f}"),
        "monthly_tariff": summary["monthly_tariff"],
        "monthly_tariff_display": summary["monthly_tariff_display"],
        "monthly_tariff_2dp": summary.get("monthly_tariff_2dp", f"{summary['monthly_tariff']:.2f}"),
        "retained_total": summary["retained_total"],
        "retained_total_2dp": summary.get("retained_total_2dp", f"{summary['retained_total']:.2f}"),
        "available_balance_display": sub_state["available_balance_display"] if sub_state else "0",
        "subscription_status_label": sub_state["status_label"] if sub_state else "Not Commenced",
        "clients": clients,
    }
