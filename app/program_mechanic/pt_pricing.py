"""ProTrade (PT) independent business identity, BOQ classification & commercial pricing engine.

Implements AIT's approved ProTrade Monthly Subscription & Commercial Growth Incentive model:
- Commercial client identity is the independent business (``protrade_business``), NEVER
  its debtors, individual trades, or individual branches.
- Multiple trades or branches explicitly linked to the same ``protrade_business`` record
  count as ONE independent client.
- Unrelated businesses are NEVER merged automatically based on similar names.
- Basic (50 tokens/month default): independent business without active BOQ functionality.
- Comprehensive (75 tokens/month default): independent business with ACTIVE BOQ
  functionality (at least one active shop with ``trade == 'boq'``). Historical BOQ quotes
  or documents do NOT trigger Comprehensive classification when BOQ functionality is not
  currently active on that business.
- Ordinary users pay 100% of the combined standard tariff irrespective of client count.
- Qualifying Franchisees (active, approved, non-suspended Franchise registration enabled
  for ProTrade AND at least ``commercial_qualifying_clients`` independent business clients,
  default 3) receive ``commercial_discount_pct`` (default 50%) across the ENTIRE combined
  standard tariff — exact ``Decimal`` arithmetic via shared ``TierTariffConfig``.

Zero-downtime pre-migration compatibility:
If ``protrade_business_identity_023`` has not yet been applied, safely treats each active
``mech_shops`` row as a standalone independent business (``pt-shop:<id>``) without failing
or guessing groupings by name.
"""
from __future__ import annotations

from decimal import Decimal
from typing import Dict, List, Optional, Tuple

from sqlalchemy import text

from app.program_pricing import (
    PT_CENTRAL_TIER_TARIFFS,
    TierTariffConfig,
    currency_symbol_for,
    ensure_programme_tier_tariffs,
    format_tokens,
    load_programme_tier_config,
    q2,
)

PT_PROGRAM_SLUG = "mechanic"
PT_PROGRAM_LABEL = "ProTrade"

PT_TARIFF_DEFAULTS: Dict[str, int] = {action: val for action, val, _ in PT_CENTRAL_TIER_TARIFFS}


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
                text(
                    """
                    SELECT attname
                      FROM pg_attribute
                     WHERE attrelid = to_regclass(:name)
                       AND attnum > 0
                       AND NOT attisdropped
                    """
                ),
                {"name": name},
            ).scalars().all()
            return set(rows)
    except Exception:
        return set()


def business_identity_schema_ready(session=None) -> bool:
    """Return True only when ``protrade_business`` and ``mech_shops.business_id`` exist."""
    if session is None:
        from app.extensions import db
        session = db.session
    if not _table_exists("protrade_business", session):
        return False
    return "business_id" in _table_columns("mech_shops", session)


def pt_pricing_config(session=None, *, seed: bool = False) -> TierTariffConfig:
    """Read live ProTrade tariff configuration from central Admin Tariffs (exact Decimal)."""
    return load_programme_tier_config(PT_PROGRAM_SLUG, session=session, seed=seed)


def ensure_pt_pricing_tariffs(session=None) -> bool:
    """Seed missing ProTrade central tariff and signup bonus rows without overwriting values."""
    return ensure_programme_tier_tariffs(PT_PROGRAM_SLUG, session=session)


def resolve_pt_local_currency(
    *,
    user_id: Optional[int] = None,
    country_code: Optional[str] = None,
    explicit_currency: Optional[str] = None,
    prefer_enrollment: bool = False,
    session=None,
) -> dict:
    """Resolve the user's local currency for ProTrade 1:1 display without subject_country_price.

    Mirrors ``resolve_pm_local_currency`` for canonical slug ``mechanic``:
    never hardcodes ZAR when no country or currency is known.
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
                    text(
                        """
                        SELECT ue.country_code, ue.local_currency
                          FROM user_enrollment ue
                          JOIN auth_subject s ON s.id = ue.subject_id
                         WHERE ue.user_id = :uid AND lower(s.slug) = 'mechanic'
                         ORDER BY ue.id DESC
                         LIMIT 1
                        """
                    ),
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


def list_user_businesses(user_id: int, *, include_archived: bool = False, session=None) -> List[dict]:
    """List explicit ``protrade_business`` records owned by ``user_id`` (read-only)."""
    if session is None:
        from app.extensions import db
        session = db.session
    if not business_identity_schema_ready(session):
        return []
    archived_sql = "" if include_archived else "AND COALESCE(is_archived, false) = false"
    with session.begin_nested():
        rows = session.execute(
            text(
                f"""
                SELECT id, user_id, business_name, registration_number, tax_number,
                       contact_email, contact_phone, is_archived, created_at
                  FROM protrade_business
                 WHERE user_id = :uid {archived_sql}
                 ORDER BY lower(business_name) ASC, id ASC
                """
            ),
            {"uid": int(user_id)},
        ).mappings().all()
    return [dict(r) for r in rows]


def get_shop_business_map(user_id: int, session=None) -> Dict[int, dict]:
    """Return ``{shop_id: business_dict}`` for owned shops when the business schema is ready."""
    if session is None:
        from app.extensions import db
        session = db.session
    if not business_identity_schema_ready(session):
        return {}
    with session.begin_nested():
        rows = session.execute(
            text(
                """
                SELECT s.id AS shop_id, b.id AS business_id, b.business_name,
                       b.registration_number, b.tax_number, b.is_archived
                  FROM mech_shops s
                  JOIN protrade_business b ON b.id = s.business_id
                 WHERE s.user_id = :uid AND b.user_id = :uid
                """
            ),
            {"uid": int(user_id)},
        ).mappings().all()
    return {int(r["shop_id"]): dict(r) for r in rows}


def create_or_link_shop_business(
    *,
    user_id: int,
    shop_id: int,
    business_name: str,
    registration_number: Optional[str] = None,
    tax_number: Optional[str] = None,
    contact_email: Optional[str] = None,
    contact_phone: Optional[str] = None,
    target_business_id: Optional[int] = None,
    create_new_business: bool = False,
    session=None,
) -> Optional[int]:
    """Ensure ``mech_shops.business_id`` points to an owned ``protrade_business`` row.

    - Strictly enforces ``user_id`` ownership (raises ``PermissionError`` / ``ValueError``
      if ``target_business_id`` is not owned by ``user_id`` or is archived).
    - Never merges unrelated businesses by name similarity.
    - Returns ``None`` safely if migration ``protrade_business_identity_023`` is not yet applied.
    """
    if session is None:
        from app.extensions import db
        session = db.session
    if not business_identity_schema_ready(session):
        return None

    uid = int(user_id)
    sid = int(shop_id)
    clean_name = str(business_name or "").strip()[:150] or f"Business #{sid}"

    if target_business_id is not None and not create_new_business:
        biz = session.execute(
            text(
                """
                SELECT id FROM protrade_business
                 WHERE id = :bid AND user_id = :uid AND COALESCE(is_archived, false) = false
                """
            ),
            {"bid": int(target_business_id), "uid": uid},
        ).scalar()
        if biz is None:
            raise LookupError("Selected independent business was not found for this account.")
        session.execute(
            text("UPDATE mech_shops SET business_id = :bid WHERE id = :sid AND user_id = :uid"),
            {"bid": int(biz), "sid": sid, "uid": uid},
        )
        return int(biz)

    if not create_new_business:
        existing_bid = session.execute(
            text("SELECT business_id FROM mech_shops WHERE id = :sid AND user_id = :uid"),
            {"sid": sid, "uid": uid},
        ).scalar()
        if existing_bid is not None:
            # Keep existing grouping intact; update metadata only when this business owns 1 shop
            shop_count = session.execute(
                text("SELECT COUNT(*) FROM mech_shops WHERE business_id = :bid AND user_id = :uid"),
                {"bid": int(existing_bid), "uid": uid},
            ).scalar() or 0
            if int(shop_count) == 1:
                session.execute(
                    text(
                        """
                        UPDATE protrade_business
                           SET business_name = :name,
                               registration_number = COALESCE(:reg, registration_number),
                               tax_number = COALESCE(:tax, tax_number),
                               contact_email = COALESCE(:email, contact_email),
                               contact_phone = COALESCE(:phone, contact_phone),
                               updated_at = CURRENT_TIMESTAMP
                         WHERE id = :bid AND user_id = :uid
                        """
                    ),
                    {
                        "name": clean_name,
                        "reg": (registration_number or "").strip() or None,
                        "tax": (tax_number or "").strip() or None,
                        "email": (contact_email or "").strip() or None,
                        "phone": (contact_phone or "").strip() or None,
                        "bid": int(existing_bid),
                        "uid": uid,
                    },
                )
            return int(existing_bid)

    new_bid = session.execute(
        text(
            """
            INSERT INTO protrade_business (
                user_id, business_name, registration_number, tax_number,
                contact_email, contact_phone, is_archived, created_at, updated_at
            )
            VALUES (
                :uid, :name, :reg, :tax, :email, :phone, false,
                CURRENT_TIMESTAMP, CURRENT_TIMESTAMP
            )
            RETURNING id
            """
        ),
        {
            "uid": uid,
            "name": clean_name,
            "reg": (registration_number or "").strip() or None,
            "tax": (tax_number or "").strip() or None,
            "email": (contact_email or "").strip() or None,
            "phone": (contact_phone or "").strip() or None,
        },
    ).scalar_one()
    session.execute(
        text("UPDATE mech_shops SET business_id = :bid WHERE id = :sid AND user_id = :uid"),
        {"bid": int(new_bid), "sid": sid, "uid": uid},
    )
    return int(new_bid)


def _is_active_shop_row(shop: dict) -> bool:
    name = str(shop.get("business_name") or "").strip()
    if not name:
        return False
    status = str(shop.get("onboarding_status") or "").strip().lower()
    if status.startswith("draft_") or status in {"archived", "inactive", "disabled"}:
        return False
    return True


def _active_shop_rows(user_id: int, session) -> List[dict]:
    if not _table_exists("mech_shops", session):
        return []
    cols = _table_columns("mech_shops", session)
    has_biz_col = "business_id" in cols and _table_exists("protrade_business", session)
    select_biz = "s.business_id" if has_biz_col else "NULL::integer"
    select_reg = "s.registration_number" if "registration_number" in cols else "NULL::text"
    select_tax = "s.tax_number" if "tax_number" in cols else "NULL::text"
    select_status = "s.onboarding_status" if "onboarding_status" in cols else "'active'::text"
    select_trade = "s.trade" if "trade" in cols else "'mechanic'::text"
    select_email = "s.email" if "email" in cols else "NULL::text"
    select_phone = "s.phone" if "phone" in cols else "NULL::text"

    with session.begin_nested():
        rows = session.execute(
            text(
                f"""
                SELECT s.id, s.user_id, s.business_name, {select_trade} AS trade,
                       {select_status} AS onboarding_status,
                       {select_reg} AS registration_number,
                       {select_tax} AS tax_number,
                       {select_email} AS email,
                       {select_phone} AS phone,
                       {select_biz} AS business_id
                  FROM mech_shops s
                 WHERE s.user_id = :uid
                 ORDER BY s.id ASC
                """
            ),
            {"uid": int(user_id)},
        ).mappings().all()
    return [dict(r) for r in rows if _is_active_shop_row(dict(r))]


def classify_pt_operator_portfolio(
    user_id: int,
    *,
    session=None,
    config: Optional[TierTariffConfig] = None,
) -> dict:
    """Classify an operator's ProTrade portfolio by independent business (read-only).

    Classification rules:
    - Each independent business (``protrade_business.id`` when schema ready, or
      standalone ``mech_shops.id`` if pre-migration/unlinked) is ONE client.
    - Multiple trades or branches under the same ``business_id`` count as ONE client.
    - **Comprehensive** requires **active BOQ functionality** (at least one active shop
      under that business with ``trade == 'boq'`` OR at least one active, non-archived
      Project BOQ linked to that business/shop). Historical BOQ quotes/documents do
      NOT trigger Comprehensive classification.
    - **Basic** applies to all independent businesses without active BOQ functionality.
    - **Commercial discount (Franchise-gated):** requires BOTH an active, approved,
      non-suspended Franchise registration enabled for ProTrade (``mechanic``) AND at
      least ``config.commercial_qualifying_clients`` (default 3) active independent
      business clients. Applies ``config.commercial_discount_pct`` (default 50%) to the
      entire combined standard tariff using exact ``Decimal`` arithmetic.
    """
    if session is None:
        from app.extensions import db
        session = db.session

    cfg = config or pt_pricing_config(session=session)
    shops = _active_shop_rows(int(user_id), session)

    businesses_by_id: Dict[int, dict] = {}
    if business_identity_schema_ready(session):
        for biz in list_user_businesses(int(user_id), include_archived=True, session=session):
            businesses_by_id[int(biz["id"])] = biz

    pboq_biz_ids: set = set()
    pboq_shop_ids: set = set()
    try:
        from app.program_mechanic.project_boq import active_project_boq_business_and_shop_ids
        pboq_biz_ids, pboq_shop_ids = active_project_boq_business_and_shop_ids(int(user_id), session=session)
    except Exception:
        pboq_biz_ids, pboq_shop_ids = set(), set()

    # Group active shops by explicit independent business identity ONLY (never by name).
    grouped: Dict[str, dict] = {}
    for shop in shops:
        bid = shop.get("business_id")
        biz = businesses_by_id.get(int(bid)) if bid is not None else None
        if biz is not None:
            if biz.get("is_archived"):
                # Archived business excluded from active billing portfolio
                continue
            client_key = f"pt-biz:{int(biz['id'])}"
            label = str(biz.get("business_name") or shop.get("business_name") or f"Business #{biz['id']}").strip()
            business_id = int(biz["id"])
            reg_no = biz.get("registration_number") or shop.get("registration_number")
            tax_no = biz.get("tax_number") or shop.get("tax_number")
            email = biz.get("contact_email") or shop.get("email")
            phone = biz.get("contact_phone") or shop.get("phone")
        else:
            client_key = f"pt-shop:{int(shop['id'])}"
            label = str(shop.get("business_name") or f"Shop #{shop['id']}").strip()
            business_id = None
            reg_no = shop.get("registration_number")
            tax_no = shop.get("tax_number")
            email = shop.get("email")
            phone = shop.get("phone")

        entry = grouped.setdefault(
            client_key,
            {
                "client_key": client_key,
                "business_id": business_id,
                "label": label,
                "registration_number": reg_no,
                "tax_number": tax_no,
                "contact_email": email,
                "contact_phone": phone,
                "shop_ids": [],
                "shop_names": [],
                "trades": [],
                "has_active_boq": False,
            },
        )
        entry["shop_ids"].append(int(shop["id"]))
        shop_name = str(shop.get("business_name") or "").strip()
        if shop_name and shop_name not in entry["shop_names"]:
            entry["shop_names"].append(shop_name)
        trade = str(shop.get("trade") or "mechanic").strip().lower()
        if trade not in entry["trades"]:
            entry["trades"].append(trade)
        # Active BOQ functionality (Standard BOQ OR Project BOQ) determines Comprehensive —
        # NEVER historical BOQ documents.
        if trade == "boq":
            entry["has_active_boq"] = True
        if (business_id is not None and business_id in pboq_biz_ids) or (int(shop["id"]) in pboq_shop_ids):
            entry["has_active_boq"] = True
            if "project_boq" not in entry["trades"]:
                entry["trades"].append("project_boq")

    # Include any active non-archived business that owns an active Project BOQ even without a shop row
    for pbid in sorted(pboq_biz_ids):
        biz = businesses_by_id.get(int(pbid))
        if not biz or biz.get("is_archived"):
            continue
        ck = f"pt-biz:{int(pbid)}"
        if ck not in grouped:
            grouped[ck] = {
                "client_key": ck,
                "business_id": int(pbid),
                "label": str(biz.get("business_name") or f"Business #{pbid}").strip(),
                "registration_number": biz.get("registration_number"),
                "tax_number": biz.get("tax_number"),
                "contact_email": biz.get("contact_email"),
                "contact_phone": biz.get("contact_phone"),
                "shop_ids": [],
                "shop_names": [],
                "trades": ["project_boq"],
                "has_active_boq": True,
            }

    from app.franchisees import get_user_franchise_eligibility

    franchise = get_user_franchise_eligibility(int(user_id), PT_PROGRAM_SLUG, session=session)
    is_eligible_franchisee = bool(franchise.get("is_eligible_for_programme", False))

    ordered_clients = sorted(grouped.values(), key=lambda c: (c["label"].lower(), c["client_key"]))
    independent_client_count = len(ordered_clients)
    qualifies_for_commercial = bool(
        is_eligible_franchisee and independent_client_count >= cfg.commercial_qualifying_clients
    )

    standard_items: List[Tuple[str, Decimal]] = []
    for c in ordered_clients:
        c["tier"] = "comprehensive" if c["has_active_boq"] else "basic"
        c["tier_label"] = "Comprehensive" if c["has_active_boq"] else "Basic"
        std = cfg.standard_monthly_for(c["has_active_boq"])
        standard_items.append((c["client_key"], std))

    allocation = cfg.allocate_commercial_charges(
        standard_items,
        qualifies_for_commercial=qualifies_for_commercial,
    )

    basic_count = 0
    comprehensive_count = 0
    clients_out: List[dict] = []
    for c in ordered_clients:
        alloc = allocation["per_client"][c["client_key"]]
        if c["tier"] == "comprehensive":
            comprehensive_count += 1
        else:
            basic_count += 1
        clients_out.append(
            {
                "client_key": c["client_key"],
                "business_id": c["business_id"],
                "label": c["label"],
                "registration_number": c["registration_number"],
                "tax_number": c["tax_number"],
                "contact_email": c["contact_email"],
                "contact_phone": c["contact_phone"],
                "shop_ids": list(c["shop_ids"]),
                "shop_names": list(c["shop_names"]),
                "shop_count": len(c["shop_ids"]),
                "trades": list(c["trades"]),
                "has_active_boq": bool(c["has_active_boq"]),
                "tier": c["tier"],
                "tier_label": c["tier_label"],
                "standard_tariff": alloc["standard_tariff"],
                "discount_pct": alloc["discount_pct"],
                "discount_amount": alloc["discount_amount"],
                "ait_charge": alloc["ait_charge"],
                "potential_franchisee_margin": alloc["potential_franchisee_margin"],
                "standard_tariff_display": format_tokens(alloc["standard_tariff"]),
                "ait_charge_display": format_tokens(alloc["ait_charge"]),
                "potential_margin_display": format_tokens(alloc["potential_franchisee_margin"]),
            }
        )

    if qualifies_for_commercial:
        portfolio_classification = "commercial"
        portfolio_classification_label = f"Commercial ({cfg.commercial_discount_pct}% Franchisee Discount)"
    elif comprehensive_count > 0 and basic_count > 0:
        portfolio_classification = "mixed"
        portfolio_classification_label = "Basic + Comprehensive"
    elif comprehensive_count > 0:
        portfolio_classification = "comprehensive"
        portfolio_classification_label = "Comprehensive"
    elif basic_count > 0:
        portfolio_classification = "basic"
        portfolio_classification_label = "Basic"
    else:
        portfolio_classification = "none"
        portfolio_classification_label = "No Active Businesses"

    return {
        "program_slug": PT_PROGRAM_SLUG,
        "program_label": PT_PROGRAM_LABEL,
        "user_id": int(user_id),
        "config": cfg,
        "franchise": franchise,
        "is_eligible_franchisee": is_eligible_franchisee,
        "qualifies_for_commercial": qualifies_for_commercial,
        "qualifying_clients_required": cfg.commercial_qualifying_clients,
        "commercial_discount_pct": allocation["discount_pct"],
        "independent_client_count": independent_client_count,
        "basic_client_count": basic_count,
        "comprehensive_client_count": comprehensive_count,
        "total_shop_count": len(shops),
        "classification": portfolio_classification,
        "classification_label": portfolio_classification_label,
        "combined_standard_tariff": allocation["combined_standard"],
        "total_discount": allocation["total_discount"],
        "total_monthly_tokens": allocation["total_ait_charge"],
        "total_potential_franchisee_margin": allocation["total_potential_franchisee_margin"],
        "combined_standard_display": format_tokens(allocation["combined_standard"]),
        "total_monthly_display": format_tokens(allocation["total_ait_charge"]),
        "total_margin_display": format_tokens(allocation["total_potential_franchisee_margin"]),
        "clients": clients_out,
    }
