"""ProTrade Project BOQ — Measurement-Based Construction Costing Engine.

Core principles:
- Measurements are the single source of truth for measurement-linked quantities.
- Exact ``Decimal`` arithmetic throughout internally; rounded only for presentation.
- Zero hardcoded engineering allowances, formwork sides, or prices.
- Clear distinction between directly entered quantities and calculated quantities.
- Incomplete / unpriced activities are explicitly flagged, never silently treated as zero-cost.
- Incompatible units or materially different specifications are never combined in summaries.
- Issued BOQ snapshots are frozen immutably so later working edits never alter issued documents.
- Strict user, business, and shop isolation; zero separate Project BOQ billing charges.
"""
from __future__ import annotations

import hashlib
import io
import json
import logging
import re
from datetime import datetime, timezone
from decimal import Decimal, InvalidOperation, ROUND_HALF_UP
from .boq_foundation_quantities import decimal_quantities
from typing import Any, Dict, List, Optional, Tuple

from sqlalchemy import text

from app.extensions import db
from app.program_mechanic.project_boq_catalog import (
    CATALOGUE_BY_CODE,
    COMPONENT_CATEGORY_LABELS,
    QUANTITY_MODE_LABELS,
    infer_component_category,
)
from app.program_mechanic.pt_pricing import currency_symbol_for, resolve_pt_local_currency

logger = logging.getLogger(__name__)

ZERO = Decimal("0")
ONE = Decimal("1")
TWO_DP = Decimal("0.01")
THREE_DP = Decimal("0.001")

REPORT_TYPES: List[Tuple[str, str]] = [
    ("measurement_schedule", "Measurement Schedule"),
    ("detailed_boq", "Detailed BOQ"),
    ("cost_summary", "Cost Summary"),
    ("cost_analysis", "Construction Cost Analysis"),
    ("material_schedule", "Material Schedule"),
    ("activity_schedule", "Item Schedule"),
]
REPORT_TYPE_LABELS: Dict[str, str] = dict(REPORT_TYPES)

SCOPE_TYPES: List[Tuple[str, str]] = [
    ("project", "Entire Project"),
    ("block", "Individual Block"),
    ("level", "Individual Level"),
    ("component", "Individual Component"),
    ("measurement", "Individual Measurement Reference"),
    ("activity", "Selected Item"),
    ("material", "Selected Material"),
]
SCOPE_TYPE_LABELS: Dict[str, str] = dict(SCOPE_TYPES)

PRESENTATION_MODES: List[Tuple[str, str]] = [
    ("summary_client", "Summary BOQ — Client Presentation"),
    ("detailed_client", "Detailed BOQ — Client Presentation"),
    ("internal_working", "Internal Working Copy"),
]
PRESENTATION_MODE_LABELS: Dict[str, str] = dict(PRESENTATION_MODES)


def resolve_presentation_mode(report_type: str, presentation: Optional[str] = None) -> Tuple[str, str, bool]:
    """Resolve canonical presentation mode ``(code, label, is_internal)``.

    - Explicit ``summary_client`` -> lump-sum client BOQ (never discloses internal costing).
    - Explicit ``detailed_client`` -> itemised client BOQ (activities, qty, unit, client rate, amount).
    - Explicit ``internal_working`` -> full supporting internal working copy (clearly marked).
    - When omitted (legacy callers / pre-refinement issued snapshots), preserves existing defaults:
      ``cost_summary`` -> ``summary_client``, all other report types -> ``internal_working``.
    """
    if report_type=="cost_analysis":return "internal_working",PRESENTATION_MODE_LABELS["internal_working"],True
    raw = (presentation or "").strip().lower()
    if raw in PRESENTATION_MODE_LABELS:
        return raw, PRESENTATION_MODE_LABELS[raw], raw == "internal_working"
    if report_type == "cost_summary":
        return "summary_client", PRESENTATION_MODE_LABELS["summary_client"], False
    return "internal_working", PRESENTATION_MODE_LABELS["internal_working"], True


# ---------------------------------------------------------------------------
# Decimal & Formatting Helpers
# ---------------------------------------------------------------------------


def parse_decimal(value: Any, *, allow_zero: bool = True, allow_negative: bool = False) -> Optional[Decimal]:
    if value is None:
        return None
    raw = str(value).strip().replace(",", "").replace(" ", "")
    if not raw:
        return None
    try:
        dec = Decimal(raw)
    except (InvalidOperation, ValueError):
        return None
    if not dec.is_finite():
        return None
    if not allow_negative and dec < ZERO:
        return None
    if not allow_zero and dec <= ZERO:
        return None
    return dec


def round_2dp(value: Optional[Decimal]) -> Decimal:
    if value is None:
        return Decimal("0.00")
    return Decimal(value).quantize(TWO_DP, rounding=ROUND_HALF_UP)


def fmt_money(value: Optional[Decimal]) -> str:
    if value is None:
        return "—"
    return f"{round_2dp(value):,.2f}"


def fmt_qty(value: Optional[Decimal], places: int = 2) -> str:
    if value is None:
        return "—"
    q = Decimal("1").scaleb(-places)
    return f"{Decimal(value).quantize(q, rounding=ROUND_HALF_UP):,.{places}f}"


def fmt_dim(value: Optional[Decimal]) -> str:
    if value is None:
        return ""
    norm = Decimal(value).normalize()
    text_val = format(norm, "f")
    if "." in text_val:
        text_val = text_val.rstrip("0").rstrip(".")
    return text_val or "0"


def _dec_str(value: Optional[Decimal]) -> Optional[str]:
    return str(value) if value is not None else None


# ---------------------------------------------------------------------------
# Schema Readiness & Pre-Migration Compatibility
# ---------------------------------------------------------------------------


def project_boq_schema_ready(session=None) -> bool:
    """Return True when BOQ tables and dynamic Unified Price List columns exist."""
    sess = session or db.session
    try:
        with sess.begin_nested():
            ok_proj = sess.execute(text("SELECT to_regclass('protrade_project_boq')")).scalar() is not None
            ok_node = sess.execute(text("SELECT to_regclass('protrade_project_node')")).scalar() is not None
            ok_meas = sess.execute(text("SELECT to_regclass('protrade_project_measurement')")).scalar() is not None
            ok_act = sess.execute(text("SELECT to_regclass('protrade_project_activity')")).scalar() is not None
            ok_cost = sess.execute(text("SELECT to_regclass('protrade_project_cost_item')")).scalar() is not None
            ok_iss = sess.execute(text("SELECT to_regclass('protrade_project_boq_issue')")).scalar() is not None
            ok_prices = sess.execute(text("SELECT count(*) FROM pg_attribute WHERE attrelid=to_regclass('protrade_boq_items') AND attname IN ('activity_code','unit_id') AND NOT attisdropped")).scalar() == 2
        return bool(ok_proj and ok_node and ok_meas and ok_act and ok_cost and ok_iss and ok_prices)
    except Exception:
        return False


def initialise_shop_boq(user_id: int, shop_id: int, session=None):
    """Initialise on Shop Setup POST only; serialise on the owned shop row.

    Existing projects, including archived projects, are never changed or merged.
    The caller owns the transaction.
    """
    sess = session or db.session
    if not project_boq_schema_ready(sess):
        return None
    shop = sess.execute(text("""
        SELECT id, business_id, business_name, trade
          FROM mech_shops WHERE id = :sid AND user_id = :uid FOR UPDATE
    """), {"sid": int(shop_id), "uid": int(user_id)}).mappings().first()
    if not shop or shop["trade"] != "boq":
        raise LookupError("BOQ shop not found.")
    existing = sess.execute(text("""
        SELECT id FROM protrade_project_boq
         WHERE user_id = :uid AND shop_id = :sid ORDER BY id LIMIT 1
    """), {"sid": int(shop_id), "uid": int(user_id)}).scalar()
    if existing is not None:
        return int(existing)
    currency = resolve_pt_local_currency(
        user_id=int(user_id), prefer_enrollment=True, session=sess,
    ).get("currency_code") or "ZAR"
    return int(sess.execute(text("""
        INSERT INTO protrade_project_boq
            (user_id, business_id, shop_id, name, currency_code)
        VALUES (:uid, :bid, :sid, :name, :currency) RETURNING id
    """), {"uid": int(user_id), "bid": shop["business_id"],
           "sid": int(shop_id), "name": (shop["business_name"] or "BOQ")[:160],
           "currency": currency}).scalar_one())


def active_project_boq_business_and_shop_ids(user_id: int, session=None) -> Tuple[set[int], set[int]]:
    """Return ``(business_ids, shop_ids)`` with active (non-archived) Project BOQs for Comprehensive tiering.

    Returns empty sets cleanly before migration ``protrade_project_boq_025`` is applied.
    """
    sess = session or db.session
    if not project_boq_schema_ready(sess):
        return set(), set()
    try:
        with sess.begin_nested():
            rows = sess.execute(
                text("""
                    SELECT business_id, shop_id
                      FROM protrade_project_boq
                     WHERE user_id = :uid
                       AND COALESCE(is_archived, FALSE) = FALSE
                """),
                {"uid": int(user_id)},
            ).mappings().all()
        biz_ids = {int(r["business_id"]) for r in rows if r["business_id"] is not None}
        shop_ids = {int(r["shop_id"]) for r in rows if r["shop_id"] is not None}
        return biz_ids, shop_ids
    except Exception:
        return set(), set()


# ---------------------------------------------------------------------------
# Price List Reuse (Read-Only Lookup from Unified ProTrade Price List)
# ---------------------------------------------------------------------------


def load_shop_activity_catalogue(user_id: int, shop_id: Optional[int], session=None, include_items=False, complete_components=False):
    """Adapt the existing Unified Price List, without another definition store."""
    from app.models.mechanic import MechShop, ProTradeBoqItem, MechCatalogPart
    from app.program_mechanic.routes import selected_price_list
    from app.protrade_boq_catalog import quotation_catalogue, UNITS
    if not shop_id:
        return []
    shop = MechShop.query.filter_by(id=int(shop_id), user_id=int(user_id)).first()
    if not shop:
        raise LookupError("Shop not found.")
    if complete_components:
        from .project_boq_catalog import COMPONENT_CATEGORIES, component_catalogue_category
        from .boq_activity_codes import COMPONENT_PREFIXES
        prefix_categories = {prefix: category for category, prefix in COMPONENT_PREFIXES.items()}
        prefix_categories.update(BM='beam', RET='retaining_wall', ROOF='roofing')
        component_groups = {key: dict(category=key, label=label, items=[], units=list(UNITS))
                            for key, label in COMPONENT_CATEGORIES}
        rows = (session or db.session).execute(text("""
            SELECT id,trade,code,description,unit,unit_id,combined_rate,material_rate,labour_rate,activity_code
              FROM protrade_boq_items
             WHERE user_id=:uid AND shop_id=:sid AND (:include_items OR activity_code IS NULL)
             ORDER BY id
        """), dict(uid=int(user_id), sid=int(shop_id),include_items=include_items)).mappings().all()
        for item in rows:
            # Permanent component prefixes resolve rows retained under legacy broad trades.
            category = prefix_categories.get(item['code'].split('-', 1)[0]) or component_catalogue_category('', item['trade'])
            if category not in component_groups:
                continue  # Unclassified legacy definitions require explicit mapping, not a guessed component.
            group = component_groups[category]
            group['items'].append(dict(code=item['code'], name=item['description'], unit=item['unit'],
                source_key='boq:'+str(item['id']), category=category, parent_activity_code=item['activity_code'], unit_id=item['unit_id'],
                rate_mode='combined' if item['combined_rate'] is not None else 'split',
                combined_rate=str(item['combined_rate']) if item['combined_rate'] is not None else None,
                material_rate=str(item['material_rate']) if item['material_rate'] is not None else None,
                labour_rate=str(item['labour_rate']) if item['labour_rate'] is not None else None))
            if item['unit'] not in group['units']: group['units'].append(item['unit'])
        from app.protrade_boq_catalog import component_work_items_for
        for category, group in component_groups.items():
            for definition in component_work_items_for(category):
                # Saved unit variants retain their sources and prices; definitions supply no Unit.
                if any(entry['code'] == definition['code']
                       and entry['name'].strip().casefold() == definition['description'].strip().casefold()
                       for entry in group['items']):
                    continue
                group['items'].append(dict(code=definition['code'], name=definition['description'], unit='',
                    source_key='template:component:'+category+':'+definition['code'], category=category,
                    parent_activity_code=None, unit_id=None, rate_mode='combined',
                    combined_rate=None, material_rate=None, labour_rate=None))
        return list(component_groups.values())
    items, categories = quotation_catalogue(int(user_id), shop, ProTradeBoqItem,
                                           MechShop, MechCatalogPart, selected_price_list(shop))
    groups = []
    for category in categories:
        entries = []
        for item in items:
            if item.catalogue_key != category["key"] or (not include_items and (getattr(item,"activity_code",None) or any(e["code"] == item.code for e in entries))):
                continue
            source = f"boq:{item.id}" if isinstance(item.id, int) else str(item.id)
            entries.append(dict(code=item.code, name=item.description, unit=item.unit,
                source_key=source, category=item.catalogue_key, parent_activity_code=getattr(item,"activity_code",None), unit_id=getattr(item,"unit_id",None),
                rate_mode=item.rate_basis,
                material_rate=str(item.material_rate) if item.material_rate is not None else None,
                labour_rate=str(item.labour_rate) if item.labour_rate is not None else None,
                combined_rate=str(item.combined_rate) if item.combined_rate is not None else None))
        groups.append(dict(category=category["key"], label=category["label"], items=entries,
                           units=list(dict.fromkeys(list(UNITS) + [i["unit"] for i in entries]))))
    return groups


def load_shop_price_list_options(user_id: int, shop_id: Optional[int], session=None):
    """The costing rate picker uses the same shop-owned Unified Price List."""
    groups=load_shop_activity_catalogue(user_id,shop_id,session=session,include_items=True)
    known={item['source_key'] for group in groups for item in group['items']}
    for group in load_shop_activity_catalogue(user_id,shop_id,session=session,include_items=True,complete_components=True):
        extra=[item for item in group['items'] if item['source_key'].startswith('boq:') and item['unit'] and item['source_key'] not in known]
        if extra:groups.append(dict(group,items=extra));known.update(item['source_key'] for item in extra)
    return [dict(item, description=item["name"], trade=group["category"],
                 effective_rate=(str((parse_decimal(item["material_rate"]) or ZERO) + (parse_decimal(item["labour_rate"]) or ZERO))
                    if item["rate_mode"] == "split" and (item["material_rate"] is not None or item["labour_rate"] is not None)
                    else item["combined_rate"]),
                 label=f"{item['code']} - {item['name']} ({item['unit']})")
            for group in groups
            for item in group["items"]]


def load_shop_boq_specifications(user_id: int, shop_id: Optional[int], session=None):
    """Reuse saved specifications across the authenticated shop's BOQs."""
    if not shop_id:
        return []
    sess = session or db.session
    rows = sess.execute(text("""
        SELECT DISTINCT a.activity_code, a.category, c.unit, c.description
          FROM protrade_project_cost_item c
          JOIN protrade_project_activity a ON a.id=c.activity_id
               AND a.project_id=c.project_id AND a.component_id=c.component_id AND a.user_id=c.user_id
          JOIN protrade_project_boq p ON p.id=c.project_id AND p.user_id=c.user_id
          JOIN mech_shops s ON s.id=p.shop_id AND s.user_id=p.user_id
         WHERE c.user_id=:uid AND p.shop_id=:sid
           AND c.description IS NOT NULL AND length(trim(c.description))>0
         ORDER BY a.category, a.activity_code, c.unit, c.description
    """), {"uid": int(user_id), "sid": int(shop_id)}).mappings().all()
    return [dict(row) for row in rows]


# ---------------------------------------------------------------------------
# Pure Calculation Engine (Single Source of Truth)
# ---------------------------------------------------------------------------


def evaluate_measurement_row(row: Dict[str, Any]) -> Dict[str, Any]:
    """Compute exact full-precision Linear, Area, and Volume for a measurement row.

    Distinguishes directly entered quantities (``direct``) from dimension-calculated
    quantities (``calculated``).
    """
    qty = Decimal(str(row["quantity"])) if row.get("quantity") is not None else ONE
    length = Decimal(str(row["length_m"])) if row.get("length_m") is not None else None
    width = Decimal(str(row["width_m"])) if row.get("width_m") is not None else None
    height = Decimal(str(row["height_depth_m"])) if row.get("height_depth_m") is not None else None
    d_lin = Decimal(str(row["direct_linear_m"])) if row.get("direct_linear_m") is not None else None
    d_area = Decimal(str(row["direct_area_m2"])) if row.get("direct_area_m2") is not None else None
    d_vol = Decimal(str(row["direct_volume_m3"])) if row.get("direct_volume_m3") is not None else None

    if d_lin is not None:
        linear_m, linear_source = d_lin, "direct"
    elif length is not None:
        linear_m, linear_source = qty * length, "calculated"
    else:
        linear_m, linear_source = None, "none"

    if d_area is not None:
        area_m2, area_source = d_area, "direct"
    elif length is not None and width is not None:
        area_m2, area_source = qty * length * width, "calculated"
    else:
        area_m2, area_source = None, "none"

    if d_vol is not None:
        volume_m3, volume_source = d_vol, "direct"
    elif length is not None and width is not None and height is not None:
        volume_m3, volume_source = qty * length * width * height, "calculated"
    else:
        volume_m3, volume_source = None, "none"

    return {
        **row,
        "quantity_dec": qty,
        "length_dec": length,
        "width_dec": width,
        "height_dec": height,
        "direct_linear_dec": d_lin,
        "direct_area_dec": d_area,
        "direct_volume_dec": d_vol,
        "linear_m": linear_m,
        "linear_source": linear_source,
        "area_m2": area_m2,
        "area_source": area_source,
        "volume_m3": volume_m3,
        "volume_source": volume_source,
        "has_direct_entry": any(s == "direct" for s in (linear_source, area_source, volume_source)),
        "linear_display": fmt_qty(linear_m, 2),
        "area_display": fmt_qty(area_m2, 2),
        "volume_display": fmt_qty(volume_m3, 2),
        "qty_display": fmt_dim(qty),
        "length_display": fmt_dim(length),
        "width_display": fmt_dim(width),
        "height_display": fmt_dim(height),
    }


def _measurement_quantity_contribution(item: Dict[str, Any], m: Dict[str, Any]) -> Optional[Decimal]:
    """Compute exact full-precision quantity contributed by a single measurement row ``m``."""
    mode = str(item.get("quantity_mode") or "manual")
    if mode == "linear":
        return m["linear_m"]
    if mode == "area":
        return m["area_m2"]
    if mode == "volume":
        return m["volume_m3"]
    if mode == "volume_allowance":
        vol = m["volume_m3"]
        factor = Decimal(str(item["allowance_factor"])) if item.get("allowance_factor") is not None else None
        if vol is None or factor is None or factor <= ZERO:
            return None
        return vol * factor
    if mode == "surface_sides":
        sides = Decimal(str(item["sides_count"])) if item.get("sides_count") is not None else None
        if sides is None or sides <= ZERO:
            return None
        extra_h = Decimal(str(item["extra_height_m"])) if item.get("extra_height_m") is not None else None
        eff_h = extra_h if extra_h is not None else m["height_dec"]
        lin = m["linear_m"]  # already includes qty * length (or direct linear)
        if lin is None or eff_h is None:
            return None
        return lin * eff_h * sides
    if mode == "activity_dimensions":
        ex_l = Decimal(str(item["extra_length_m"])) if item.get("extra_length_m") is not None else None
        ex_w = Decimal(str(item["extra_width_m"])) if item.get("extra_width_m") is not None else None
        ex_h = Decimal(str(item["extra_height_m"])) if item.get("extra_height_m") is not None else None
        # Supports separate trench/excavation width & depth while tracking measurement length!
        eff_lin = (m["quantity_dec"] * ex_l) if ex_l is not None else m["linear_m"]
        eff_w = ex_w if ex_w is not None else m["width_dec"]
        eff_h = ex_h if ex_h is not None else m["height_dec"]
        if eff_lin is None:
            return None
        if eff_w is not None and eff_h is not None:
            return eff_lin * eff_w * eff_h
        if eff_w is not None:
            return eff_lin * eff_w
        if eff_h is not None:
            return eff_lin * eff_h
        return eff_lin
    return None


def evaluate_cost_item(
    item: Dict[str, Any],
    component_measurements: List[Dict[str, Any]],
    measurements_by_id: Dict[int, Dict[str, Any]],
    activity_row: Dict[str, Any],
) -> Dict[str, Any]:
    """Evaluate exact quantity, effective rate, amount, completeness, and per-measurement breakdown."""
    mode = str(item.get("quantity_mode") or "manual")
    meas_id = item.get("measurement_id")
    target_measurements: List[Dict[str, Any]] = []
    if meas_id is not None and int(meas_id) in measurements_by_id:
        target_measurements = [measurements_by_id[int(meas_id)]]
    else:
        target_measurements = list(component_measurements)

    per_measurement_qty: Dict[int, Decimal] = {}
    computed_qty: Optional[Decimal] = None
    quantity_source_label = QUANTITY_MODE_LABELS.get(mode, mode)

    if item.get("geometry_id"):
        computed_qty = item.get("geometry_quantity")
        quantity_source_label = "Geometry: " + item.get("geometry_basis", "gross")
    elif mode == "manual":
        mq = Decimal(str(item["manual_quantity"])) if item.get("manual_quantity") is not None else None
        computed_qty = mq
        if mq is not None and meas_id is not None and int(meas_id) in measurements_by_id:
            per_measurement_qty[int(meas_id)] = mq
    elif mode == "activity_dimensions" and not target_measurements:
        # Allow standalone activity dimensions even if no measurement rows exist yet
        ex_l = Decimal(str(item["extra_length_m"])) if item.get("extra_length_m") is not None else None
        ex_w = Decimal(str(item["extra_width_m"])) if item.get("extra_width_m") is not None else None
        ex_h = Decimal(str(item["extra_height_m"])) if item.get("extra_height_m") is not None else None
        dims = [d for d in (ex_l, ex_w, ex_h) if d is not None]
        if dims:
            prod = ONE
            for d in dims:
                prod *= d
            computed_qty = prod
    else:
        total = ZERO
        any_valid = False
        for m in target_measurements:
            contrib = _measurement_quantity_contribution(item, m)
            if contrib is not None:
                any_valid = True
                total += contrib
                per_measurement_qty[int(m["id"])] = contrib
        if any_valid:
            computed_qty = total

    rate_mode = str(item.get("rate_mode") or "combined")
    combined_rate = Decimal(str(item["combined_rate"])) if item.get("combined_rate") is not None else None
    material_rate = Decimal(str(item["material_rate"])) if item.get("material_rate") is not None else None
    labour_rate = Decimal(str(item["labour_rate"])) if item.get("labour_rate") is not None else None

    effective_rate: Optional[Decimal] = None
    if rate_mode == "split":
        if material_rate is not None or labour_rate is not None:
            effective_rate = (material_rate or ZERO) + (labour_rate or ZERO)
    else:
        effective_rate = combined_rate

    missing_qty = computed_qty is None
    missing_rate = effective_rate is None
    is_incomplete = bool(missing_qty or missing_rate)
    if missing_qty and missing_rate:
        incomplete_reason = "Incomplete — missing quantity & rate"
    elif missing_qty:
        if mode == "volume_allowance" and item.get("allowance_factor") is None:
            incomplete_reason = "Incomplete — enter allowance factor"
        elif mode == "surface_sides" and item.get("sides_count") is None:
            incomplete_reason = "Incomplete — enter number of sides"
        else:
            incomplete_reason = "Incomplete — missing quantity"
    elif missing_rate:
        incomplete_reason = "Unpriced — enter rate"
    else:
        incomplete_reason = ""

    amount_exact: Optional[Decimal] = None
    amount_2dp: Optional[Decimal] = None
    per_measurement_amount: Dict[int, Decimal] = {}
    if not is_incomplete and computed_qty is not None and effective_rate is not None:
        amount_exact = computed_qty * effective_rate
        amount_2dp = round_2dp(amount_exact)
        for mid, mq_val in per_measurement_qty.items():
            per_measurement_amount[mid] = mq_val * effective_rate

    # Build human-readable formula summary
    formula_parts: List[str] = []
    if mode == "linear":
        formula_parts.append("Linked linear")
    elif mode == "area":
        formula_parts.append("Linked area")
    elif mode == "volume":
        formula_parts.append("Linked volume")
    elif mode == "volume_allowance":
        af = fmt_dim(Decimal(str(item["allowance_factor"]))) if item.get("allowance_factor") is not None else "?"
        formula_parts.append(f"Volume × {af} {item.get('unit') or ''}/m³".strip())
    elif mode == "surface_sides":
        sc = fmt_dim(Decimal(str(item["sides_count"]))) if item.get("sides_count") is not None else "?"
        eh = fmt_dim(Decimal(str(item["extra_height_m"]))) if item.get("extra_height_m") is not None else "meas. H"
        formula_parts.append(f"Length × {eh} × {sc} sides × Qty")
    elif mode == "activity_dimensions":
        el = fmt_dim(Decimal(str(item["extra_length_m"]))) if item.get("extra_length_m") is not None else "meas. L"
        ew = fmt_dim(Decimal(str(item["extra_width_m"]))) if item.get("extra_width_m") is not None else "meas. W"
        eh = fmt_dim(Decimal(str(item["extra_height_m"]))) if item.get("extra_height_m") is not None else "meas. H"
        formula_parts.append(f"{el} × {ew} × {eh}")
    else:
        if activity_row.get("activity_code") == "DIRECT-COMPONENT-LUMPSUM":
            formula_parts.append("Direct component lump sum")
        elif str(item.get("unit") or "").strip().lower() == "sum" and computed_qty == ONE:
            formula_parts.append("Direct lump sum")
        else:
            formula_parts.append("Direct quantity × rate")

    linked_ref = "All component measurements"
    if meas_id is not None and int(meas_id) in measurements_by_id:
        linked_ref = f"Ref: {measurements_by_id[int(meas_id)]['reference']}"
    elif mode == "manual":
        if activity_row.get("activity_code") == "DIRECT-COMPONENT-LUMPSUM":
            linked_ref = "Direct component lump sum"
        else:
            linked_ref = "Independent (direct)"

    if item.get("geometry_id"):
        linked_ref = "Geometry: " + item.get("geometry_label", "")
        overlap = item.get("geometry_overlap")
        formula_parts = ["Shared geometry " + item.get("geometry_basis", "gross"),
                         "Declared overlap: " + (fmt_qty(overlap, 2) if overlap is not None else "incomplete") + " " + str(item.get("unit", ""))]
        formula_parts.extend(item.get("geometry_warnings", []))
    mat_spec = (item.get("material_spec") or activity_row.get("material_group") or "").strip()

    return {
        **item,
        "activity_name": activity_row["activity_name"],
        "activity_code": activity_row["activity_code"],
        "activity_category": activity_row["category"],
        "is_component_lump_sum": activity_row.get("activity_code") == "DIRECT-COMPONENT-LUMPSUM",
        "material_spec_effective": mat_spec,
        "linked_ref_label": linked_ref,
        "formula_label": " · ".join(formula_parts),
        "quantity_mode_label": quantity_source_label,
        "computed_qty": computed_qty,
        "computed_qty_display": fmt_qty(computed_qty, 2),
        "effective_rate": effective_rate,
        "effective_rate_display": fmt_money(effective_rate),
        "amount_exact": amount_exact,
        "amount_2dp": amount_2dp,
        "amount_display": fmt_money(amount_exact),
        "is_incomplete": is_incomplete,
        "incomplete_reason": incomplete_reason,
        "per_measurement_qty": per_measurement_qty,
        "per_measurement_amount": per_measurement_amount,
    }


# ---------------------------------------------------------------------------
# Full Project State Loader & 7-Level Consolidator
# ---------------------------------------------------------------------------

DIRECT_COMPONENT_LUMPSUM_CODE = "DIRECT-COMPONENT-LUMPSUM"


def list_user_projects(
    user_id: int,
    *,
    include_archived: bool = False,
    shop_id: Optional[int] = None,
    session=None,
) -> List[Dict[str, Any]]:
    sess = session or db.session
    if not project_boq_schema_ready(sess):
        return []
    arch_sql = "" if include_archived else "AND COALESCE(p.is_archived, FALSE) = FALSE"
    shop_sql = "AND (p.shop_id = :sid OR p.shop_id IS NULL)" if shop_id is not None else ""
    params: Dict[str, Any] = {"uid": int(user_id)}
    if shop_id is not None:
        params["sid"] = int(shop_id)
    rows = sess.execute(
        text(f"""
            SELECT p.id, p.user_id, p.business_id, p.shop_id, p.debtor_id,
                   p.name, p.project_code, p.location, p.description,
                   p.currency_code, p.is_archived, p.created_at, p.updated_at,
                   s.business_name AS shop_name
              FROM protrade_project_boq p
              LEFT JOIN mech_shops s ON s.id = p.shop_id AND s.user_id = p.user_id
             WHERE p.user_id = :uid {arch_sql} {shop_sql}
             ORDER BY p.updated_at DESC, p.id DESC
        """),
        params,
    ).mappings().all()
    return [dict(r) for r in rows]


def list_user_projects_with_totals(
    user_id: int,
    *,
    include_archived: bool = False,
    shop_id: Optional[int] = None,
    session=None,
) -> List[Dict[str, Any]]:
    """Return saved BOQ projects with dynamically calculated live total costs for the Project Register."""
    sess = session or db.session
    base_rows = list_user_projects(user_id, include_archived=include_archived, shop_id=shop_id, session=sess)
    enriched: List[Dict[str, Any]] = []
    for row in base_rows:
        st = compute_project_state(int(row["id"]), int(user_id), session=sess)
        if st:
            row["currency_code"] = st["project"]["currency_code"]
            row["currency_symbol"] = st["project"]["currency_symbol"]
            row["business_name"] = st["project"].get("business_name") or row.get("shop_name") or ""
            row["total_cost_2dp"] = st["summaries"]["project_total_cost_2dp"]
            row["total_cost_display"] = st["summaries"]["project_total_cost_display"]
            row["incomplete_count"] = st["summaries"]["project_incomplete_count"]
            row["component_count"] = len(st["components"])
        else:
            row["currency_symbol"] = currency_symbol_for(row.get("currency_code") or "ZAR")
            row["business_name"] = row.get("shop_name") or ""
            row["total_cost_2dp"] = Decimal("0.00")
            row["total_cost_display"] = "0.00"
            row["incomplete_count"] = 0
            row["component_count"] = 0
        row["status_label"] = "Archived" if row.get("is_archived") else "Active"
        enriched.append(row)
    return enriched


def list_historical_standard_boq_quotes(
    user_id: int,
    *,
    shop_id: Optional[int] = None,
    session=None,
) -> List[Dict[str, Any]]:
    """Read-only listing of preserved historical Standard BOQ quotations (never deletes or converts)."""
    sess = session or db.session
    try:
        with sess.begin_nested():
            if sess.execute(text("SELECT to_regclass('protrade_boq_quotes')")).scalar() is None:
                return []
            shop_sql = "AND q.shop_id = :sid" if shop_id is not None else ""
            params: Dict[str, Any] = {"uid": int(user_id)}
            if shop_id is not None:
                params["sid"] = int(shop_id)
            rows = sess.execute(
                text(f"""
                    SELECT q.id, q.shop_id, q.debtor_id, q.trade, q.quote_number,
                           q.client_name, q.grand_total, q.created_at,
                           s.business_name AS shop_name
                      FROM protrade_boq_quotes q
                      JOIN mech_shops s ON s.id = q.shop_id AND s.user_id = q.user_id
                     WHERE q.user_id = :uid AND lower(COALESCE(q.trade, '')) = 'boq' {shop_sql}
                     ORDER BY q.created_at DESC, q.id DESC
                     LIMIT 50
                """),
                params,
            ).mappings().all()
        out: List[Dict[str, Any]] = []
        for r in rows:
            d = dict(r)
            d["grand_total_display"] = fmt_money(Decimal(str(d.get("grand_total") or "0")))
            out.append(d)
        return out
    except Exception:
        return []


@decimal_quantities
def compute_project_state(project_id: int, user_id: int, session=None, include_output_support=True, measurements_only=False) -> Optional[Dict[str, Any]]:
    """Load and dynamically recalculate the entire Project BOQ tree and all 7 consolidated summaries."""
    sess = session or db.session
    if not project_boq_schema_ready(sess):
        return None

    proj = sess.execute(
        text("""
            SELECT p.id, p.user_id, p.business_id, p.shop_id, p.debtor_id,
                   p.name, p.project_code, p.location, p.description,
                   p.currency_code, p.is_archived, p.created_at, p.updated_at,
                   s.business_name AS shop_name, s.address AS shop_address,
                   s.phone AS shop_phone, s.email AS shop_email
              FROM protrade_project_boq p
              LEFT JOIN mech_shops s ON s.id = p.shop_id AND s.user_id = p.user_id
             WHERE p.id = :pid AND p.user_id = :uid
             LIMIT 1
        """),
        {"pid": int(project_id), "uid": int(user_id)},
    ).mappings().first()
    if not proj:
        return None
    project = dict(proj)

    # Resolve business name & currency cleanly
    biz_name = project.get("shop_name") or ""
    if project.get("business_id") is not None:
        try:
            with sess.begin_nested():
                bn = sess.execute(
                    text("SELECT business_name FROM protrade_business WHERE id = :bid AND user_id = :uid"),
                    {"bid": int(project["business_id"]), "uid": int(user_id)},
                ).scalar()
            if bn:
                biz_name = str(bn)
        except Exception:
            pass
    project["business_name"] = biz_name

    cur_info = resolve_pt_local_currency(
        user_id=int(user_id),
        explicit_currency=project.get("currency_code"),
        prefer_enrollment=False,
        session=sess,
    )
    currency_code = cur_info.get("currency_code") or project.get("currency_code") or "ZAR"
    currency_symbol = currency_symbol_for(currency_code)
    project["currency_code"] = currency_code
    project["currency_symbol"] = currency_symbol

    # Load hierarchy nodes
    node_rows = [
        dict(r)
        for r in sess.execute(
            text("""
                SELECT id, project_id, parent_id, node_type, name,
                       shape_reference, component_category, sort_order, notes
                  FROM protrade_project_node
                 WHERE project_id = :pid AND user_id = :uid
                 ORDER BY sort_order ASC, id ASC
            """),
            {"pid": int(project_id), "uid": int(user_id)},
        ).mappings().all()
    ]
    from .boq_level_heights import apply_structure
    apply_structure(sess,project_id,user_id,node_rows)
    nodes_by_id: Dict[int, Dict[str, Any]] = {int(n["id"]): n for n in node_rows}

    # Build breadcrumb paths and ancestry maps for every node
    def _ancestors(node_id: int) -> Tuple[Optional[Dict[str, Any]], Optional[Dict[str, Any]]]:
        block_node = None
        level_node = None
        cur = nodes_by_id.get(node_id)
        seen = set()
        while cur and int(cur["id"]) not in seen:
            seen.add(int(cur["id"]))
            if cur["node_type"] == "block":
                block_node = cur
            elif cur["node_type"] == "level":
                level_node = cur
            pid_parent = cur.get("parent_id")
            cur = nodes_by_id.get(int(pid_parent)) if pid_parent is not None else None
        return block_node, level_node

    blocks: List[Dict[str, Any]] = []
    levels: List[Dict[str, Any]] = []
    components: List[Dict[str, Any]] = []
    for n in node_rows:
        nid = int(n["id"])
        blk, lvl = _ancestors(nid)
        n["block_id"] = int(blk["id"]) if blk else None
        n["block_name"] = blk["name"] if blk else None
        n["level_id"] = int(lvl["id"]) if lvl else None
        n["level_name"] = lvl["name"] if lvl else None
        parts = [project["name"]]
        if blk and n["node_type"] != "block":
            parts.append(blk["name"])
        if lvl and n["node_type"] != "level":
            parts.append(lvl["name"])
        parts.append(n["name"])
        n["breadcrumb"] = " — ".join(parts)
        n["short_path"] = " / ".join(parts[1:]) if len(parts) > 1 else n["name"]
        if n["node_type"] == "block":
            n["levels"] = []
            n["direct_components"] = []
            blocks.append(n)
        elif n["node_type"] == "level":
            n["components"] = []
            if not n.get("inactive_structure"):levels.append(n)
        elif n["node_type"] == "component":
            n["inferred_category"] = infer_component_category(n["name"], n.get("component_category"))
            n["category_label"] = COMPONENT_CATEGORY_LABELS.get(n["inferred_category"], n["inferred_category"].title())
            components.append(n)

    # Wire tree children
    direct_project_components: List[Dict[str, Any]] = []
    for lvl in levels:
        pid_p = lvl.get("parent_id")
        if pid_p is not None and int(pid_p) in nodes_by_id and nodes_by_id[int(pid_p)]["node_type"] == "block":
            nodes_by_id[int(pid_p)]["levels"].append(lvl)
    for comp in components:
        pid_p = comp.get("parent_id")
        if pid_p is not None and int(pid_p) in nodes_by_id:
            parent = nodes_by_id[int(pid_p)]
            if parent["node_type"] == "level":
                parent["components"].append(comp)
            elif parent["node_type"] == "block":
                parent["direct_components"].append(comp)
            else:
                direct_project_components.append(comp)
        else:
            direct_project_components.append(comp)

    for block in blocks:block["levels"].sort(key=lambda node:(node.get("construction_level",10000),node.get("sort_order",0),node["id"]))

    if measurements_only:
        return dict(project=project, nodes_by_id=nodes_by_id, blocks=blocks, levels=levels, _capture_only=True)

    # Load measurements & evaluate dynamically
    meas_rows_raw = [
        dict(r)
        for r in sess.execute(
            text("""
                SELECT id, project_id, component_id, reference, description,
                       quantity, length_m, width_m, height_depth_m,
                       direct_linear_m, direct_area_m2, direct_volume_m3,
                       sort_order, notes
                  FROM protrade_project_measurement
                 WHERE project_id = :pid AND user_id = :uid
                 ORDER BY component_id ASC, sort_order ASC, id ASC
            """),
            {"pid": int(project_id), "uid": int(user_id)},
        ).mappings().all()
    ]
    measurements_by_component: Dict[int, List[Dict[str, Any]]] = {}
    measurements_by_id: Dict[int, Dict[str, Any]] = {}
    all_measurements: List[Dict[str, Any]] = []
    for raw_m in meas_rows_raw:
        m = evaluate_measurement_row(raw_m)
        cid = int(m["component_id"])
        comp_node = nodes_by_id.get(cid)
        m["component_name"] = comp_node["name"] if comp_node else ""
        m["component_breadcrumb"] = comp_node["breadcrumb"] if comp_node else ""
        m["block_id"] = comp_node["block_id"] if comp_node else None
        m["block_name"] = comp_node["block_name"] if comp_node else None
        m["level_id"] = comp_node["level_id"] if comp_node else None
        m["level_name"] = comp_node["level_name"] if comp_node else None
        measurements_by_component.setdefault(cid, []).append(m)
        measurements_by_id[int(m["id"])] = m
        all_measurements.append(m)

    # Load selected activities
    act_rows = [
        dict(r)
        for r in sess.execute(
            text("""
                SELECT id, project_id, component_id, activity_code, activity_name,
                       category, material_group, unit, is_custom, sort_order
                  FROM protrade_project_activity
                 WHERE project_id = :pid AND user_id = :uid
                 ORDER BY component_id ASC, sort_order ASC, id ASC
            """),
            {"pid": int(project_id), "uid": int(user_id)},
        ).mappings().all()
    ]
    from .boq_working_state import inactive_items
    inactive=inactive_items(sess,project_id,user_id)
    act_rows=[row for row in act_rows if int(row['id']) not in inactive]
    activities_by_component: Dict[int, List[Dict[str, Any]]] = {}
    activities_by_id: Dict[int, Dict[str, Any]] = {}
    for a in act_rows:
        activities_by_component.setdefault(int(a["component_id"]), []).append(a)
        activities_by_id[int(a["id"])] = a

    # Load & evaluate cost items dynamically against current measurements
    cost_rows_raw = [
        dict(r)
        for r in sess.execute(
            text("""
                SELECT id, project_id, component_id, activity_id, measurement_id,
                       description, unit, quantity_mode, allowance_factor, sides_count,
                       extra_length_m, extra_width_m, extra_height_m, manual_quantity,
                       rate_mode, combined_rate, material_rate, labour_rate,
                       price_list_source, material_spec, notes
                  FROM protrade_project_cost_item
                 WHERE project_id = :pid AND user_id = :uid
                 ORDER BY component_id ASC, activity_id ASC, id ASC
            """),
            {"pid": int(project_id), "uid": int(user_id)},
        ).mappings().all()
    ]
    from app.program_mechanic.boq_geometry import apply_links
    apply_links(sess, project_id, user_id, cost_rows_raw)
    cost_items_by_component: Dict[int, List[Dict[str, Any]]] = {}
    all_cost_items: List[Dict[str, Any]] = []
    measurement_dependent_counts: Dict[int, int] = {}

    for raw_c in cost_rows_raw:
        cid = int(raw_c["component_id"])
        aid = int(raw_c["activity_id"])
        act = activities_by_id.get(aid)
        if not act:
            continue
        comp_meas = measurements_by_component.get(cid, [])
        ev = evaluate_cost_item(raw_c, comp_meas, measurements_by_id, act)
        comp_node = nodes_by_id.get(cid)
        ev["component_name"] = comp_node["name"] if comp_node else ""
        ev["component_breadcrumb"] = comp_node["breadcrumb"] if comp_node else ""
        ev["block_id"] = comp_node["block_id"] if comp_node else None
        ev["block_name"] = comp_node["block_name"] if comp_node else None
        ev["level_id"] = comp_node["level_id"] if comp_node else None
        ev["level_name"] = comp_node["level_name"] if comp_node else None

        # Track dependent costing warnings per measurement row
        if ev.get("measurement_id") is not None:
            mid = int(ev["measurement_id"])
            measurement_dependent_counts[mid] = measurement_dependent_counts.get(mid, 0) + 1
        elif ev.get("quantity_mode") != "manual":
            for m in comp_meas:
                mid = int(m["id"])
                measurement_dependent_counts[mid] = measurement_dependent_counts.get(mid, 0) + 1

        cost_items_by_component.setdefault(cid, []).append(ev)
        all_cost_items.append(ev)

    # Saved report totals are one read-only synthetic charge per Block/Level, never activity cost items.
    from .boq_foundation_posting import state_lines
    foundation_report_lines=state_lines(sess,project_id,user_id,nodes_by_id,evaluate_cost_item)
    for report_lines in foundation_report_lines.values():all_cost_items.extend(report_lines)
    from .boq_basic_costing import state_lines as basic_state_lines
    basic_lines=basic_state_lines(sess,project_id,user_id,nodes_by_id,all_cost_items,evaluate_cost_item)
    for lines in basic_lines.values():all_cost_items.extend(lines)
    from .boq_output_support import covered_placeholder,load_support
    covered_placeholder_ids={c['id'] for c in all_cost_items if covered_placeholder(c,nodes_by_id,foundation_report_lines)}
    # Keep placeholders in the direct editor, but do not require a second costing basis.
    all_cost_items=[c for c in all_cost_items if c['id'] not in covered_placeholder_ids]
    foundation_support=load_support(sess,project_id,user_id,nodes_by_id,foundation_report_lines) if include_output_support else dict(rows=[],issues=[])
    outstanding_items=[dict(component_id=c['component_id'],activity_id=c['activity_id'],block_id=c.get('block_id'),level_id=c.get('level_id'),block=c.get('block_name',''),level=c.get('level_name',''),component=c.get('component_name',''),activity=c['activity_name'],issue='Item '+str(c['id'])+': '+str(c.get('description') or c['activity_name'])+' - '+c['incomplete_reason'],workspace='direct',cost_item_id=c['id']) for c in all_cost_items if c['is_incomplete']]
    outstanding_items.extend(foundation_support['issues'])


    # -----------------------------------------------------------------------
    # 7-Level Automatic Consolidation
    # -----------------------------------------------------------------------

    # 1. Measurement Summary
    measurement_summaries: List[Dict[str, Any]] = []
    measurement_summary_by_id: Dict[int, Dict[str, Any]] = {}
    for m in all_measurements:
        mid = int(m["id"])
        cid = int(m["component_id"])
        m["dependent_cost_count"] = measurement_dependent_counts.get(mid, 0)
        m_cost_exact = ZERO
        m_incomplete = 0
        m_lines: List[Dict[str, Any]] = []
        for c in cost_items_by_component.get(cid, []):
            if mid in c["per_measurement_qty"]:
                q_val = c["per_measurement_qty"][mid]
                amt_val = c["per_measurement_amount"].get(mid)
                if amt_val is not None:
                    m_cost_exact += amt_val
                else:
                    m_incomplete += 1
                m_lines.append({
                    "cost_item_id": c["id"],
                    "activity_name": c["activity_name"],
                    "unit": c["unit"],
                    "quantity": q_val,
                    "quantity_display": fmt_qty(q_val, 2),
                    "rate": c["effective_rate"],
                    "rate_display": c["effective_rate_display"],
                    "amount": amt_val,
                    "amount_display": fmt_money(amt_val),
                    "is_incomplete": amt_val is None,
                })
            elif c.get("measurement_id") == mid and c["is_incomplete"]:
                m_incomplete += 1
                m_lines.append({
                    "cost_item_id": c["id"],
                    "activity_name": c["activity_name"],
                    "unit": c["unit"],
                    "quantity": c["computed_qty"],
                    "quantity_display": c["computed_qty_display"],
                    "rate": c["effective_rate"],
                    "rate_display": c["effective_rate_display"],
                    "amount": None,
                    "amount_display": "—",
                    "is_incomplete": True,
                })
        ms = {
            "measurement_id": mid,
            "component_id": cid,
            "component_name": m["component_name"],
            "component_breadcrumb": m["component_breadcrumb"],
            "block_id": m["block_id"],
            "block_name": m["block_name"],
            "level_id": m["level_id"],
            "level_name": m["level_name"],
            "reference": m["reference"],
            "description": m.get("description") or "",
            "linear_m": m["linear_m"],
            "linear_display": m["linear_display"],
            "area_m2": m["area_m2"],
            "area_display": m["area_display"],
            "volume_m3": m["volume_m3"],
            "volume_display": m["volume_display"],
            "total_cost": m_cost_exact,
            "total_cost_2dp": round_2dp(m_cost_exact),
            "total_cost_display": fmt_money(m_cost_exact),
            "incomplete_count": m_incomplete,
            "cost_lines": m_lines,
        }
        measurement_summaries.append(ms)
        measurement_summary_by_id[mid] = ms

    # 2. Component Summary
    component_summaries: List[Dict[str, Any]] = []
    component_summary_by_id: Dict[int, Dict[str, Any]] = {}
    for comp in components:
        cid = int(comp["id"])
        c_meas = measurements_by_component.get(cid, [])
        c_acts = activities_by_component.get(cid, [])
        c_costs = [c for c in cost_items_by_component.get(cid, []) if c["id"] not in covered_placeholder_ids] + foundation_report_lines.get(cid, []) + basic_lines.get(cid, [])

        tot_lin = sum((m["linear_m"] for m in c_meas if m["linear_m"] is not None), ZERO)
        tot_area = sum((m["area_m2"] for m in c_meas if m["area_m2"] is not None), ZERO)
        tot_vol = sum((m["volume_m3"] for m in c_meas if m["volume_m3"] is not None), ZERO)
        tot_cost = sum((c["amount_exact"] for c in c_costs if c["amount_exact"] is not None), ZERO)
        inc_cnt = sum(1 for c in c_costs if c["is_incomplete"])

        cs = {
            "component_id": cid,
            "name": comp["name"],
            "shape_reference": comp.get("shape_reference") or "",
            "category_label": comp["category_label"],
            "breadcrumb": comp["breadcrumb"],
            "short_path": comp["short_path"],
            "block_id": comp["block_id"],
            "block_name": comp["block_name"],
            "level_id": comp["level_id"],
            "level_name": comp["level_name"],
            "measurement_count": len(c_meas),
            "activity_count": len(c_acts),
            "cost_item_count": len(c_costs),
            "cost_lines": c_costs,
            "total_linear_m": tot_lin,
            "total_linear_display": fmt_qty(tot_lin, 2),
            "total_area_m2": tot_area,
            "total_area_display": fmt_qty(tot_area, 2),
            "total_volume_m3": tot_vol,
            "total_volume_display": fmt_qty(tot_vol, 2),
            "total_cost": tot_cost,
            "total_cost_2dp": round_2dp(tot_cost),
            "total_cost_display": fmt_money(tot_cost),
            "incomplete_count": inc_cnt,
        }
        if foundation_report_lines.get(cid):cs["foundation_report"]=foundation_report_lines[cid][0]["foundation_report"]
        comp["summary"] = cs
        component_summaries.append(cs)
        component_summary_by_id[cid] = cs

    # 3. Level Summary
    level_summaries: List[Dict[str, Any]] = []
    level_summary_by_id: Dict[int, Dict[str, Any]] = {}
    for lvl in levels:
        lid = int(lvl["id"])
        l_comps = [component_summary_by_id[int(c["id"])] for c in lvl["components"] if int(c["id"]) in component_summary_by_id]
        tot_cost = sum((cs["total_cost"] for cs in l_comps), ZERO)
        inc_cnt = sum(cs["incomplete_count"] for cs in l_comps)
        ls = {
            "level_id": lid,
            "name": lvl["name"],
            "block_id": lvl["block_id"],
            "block_name": lvl["block_name"],
            "breadcrumb": lvl["breadcrumb"],
            "component_count": len(l_comps),
            "total_cost": tot_cost,
            "total_cost_2dp": round_2dp(tot_cost),
            "total_cost_display": fmt_money(tot_cost),
            "incomplete_count": inc_cnt,
            "components": l_comps,
        }
        lvl["summary"] = ls
        level_summaries.append(ls)
        level_summary_by_id[lid] = ls

    # 4. Block Summary
    block_summaries: List[Dict[str, Any]] = []
    block_summary_by_id: Dict[int, Dict[str, Any]] = {}
    for blk in blocks:
        bid = int(blk["id"])
        b_levels = [level_summary_by_id[int(lv["id"])] for lv in blk["levels"] if int(lv["id"]) in level_summary_by_id]
        b_direct = [component_summary_by_id[int(c["id"])] for c in blk["direct_components"] if int(c["id"]) in component_summary_by_id]
        tot_cost = sum((ls["total_cost"] for ls in b_levels), ZERO) + sum((cs["total_cost"] for cs in b_direct), ZERO)
        inc_cnt = sum(ls["incomplete_count"] for ls in b_levels) + sum(cs["incomplete_count"] for cs in b_direct)
        comp_cnt = sum(ls["component_count"] for ls in b_levels) + len(b_direct)
        bs = {
            "block_id": bid,
            "name": blk["name"],
            "shape_reference": blk.get("shape_reference") or "",
            "level_count": len(b_levels),
            "component_count": comp_cnt,
            "total_cost": tot_cost,
            "total_cost_2dp": round_2dp(tot_cost),
            "total_cost_display": fmt_money(tot_cost),
            "incomplete_count": inc_cnt,
            "levels": b_levels,
            "direct_components": b_direct,
        }
        blk["summary"] = bs
        block_summaries.append(bs)
        block_summary_by_id[bid] = bs

    # 5. Project Total
    project_total_cost = sum((cs["total_cost"] for cs in component_summaries), ZERO)
    project_incomplete_count = sum(cs["incomplete_count"] for cs in component_summaries)

    # 6. Activity Summary (grouped strictly by (activity_name.lower(), unit) — never mixes incompatible units!)
    activity_groups: Dict[Tuple[str, str], Dict[str, Any]] = {}
    for c in all_cost_items:
        key = (c["activity_name"].strip().lower(), c["unit"].strip())
        grp = activity_groups.setdefault(
            key,
            {
                "activity_name": c["activity_name"].strip(),
                "unit": c["unit"].strip(),
                "total_quantity": ZERO,
                "has_quantity": False,
                "total_cost": ZERO,
                "incomplete_count": 0,
                "item_count": 0,
                "component_names": [],
                "block_names": [],
            },
        )
        grp["item_count"] += 1
        if c["computed_qty"] is not None:
            grp["total_quantity"] += c["computed_qty"]
            grp["has_quantity"] = True
        if c["amount_exact"] is not None:
            grp["total_cost"] += c["amount_exact"]
        if c["is_incomplete"]:
            grp["incomplete_count"] += 1
        if c["component_name"] and c["component_name"] not in grp["component_names"]:
            grp["component_names"].append(c["component_name"])
        if c["block_name"] and c["block_name"] not in grp["block_names"]:
            grp["block_names"].append(c["block_name"])

    activity_summaries: List[Dict[str, Any]] = []
    for grp in sorted(activity_groups.values(), key=lambda g: (g["activity_name"].lower(), g["unit"].lower())):
        grp["total_quantity_display"] = fmt_qty(grp["total_quantity"], 2) if grp["has_quantity"] else "—"
        grp["total_cost_2dp"] = round_2dp(grp["total_cost"])
        grp["total_cost_display"] = fmt_money(grp["total_cost"])
        activity_summaries.append(grp)

    # 7. Material Summary (grouped strictly by (material_spec.lower(), unit) — NEVER merges incompatible specs/units!)
    material_groups: Dict[Tuple[str, str], Dict[str, Any]] = {}
    for c in all_cost_items:
        spec = (c.get("material_spec_effective") or "").strip()
        if not spec:
            continue
        key = (spec.lower(), c["unit"].strip())
        grp = material_groups.setdefault(
            key,
            {
                "material_spec": spec,
                "unit": c["unit"].strip(),
                "total_quantity": ZERO,
                "has_quantity": False,
                "total_cost": ZERO,
                "incomplete_count": 0,
                "item_count": 0,
                "components": [],
                "blocks": [],
            },
        )
        grp["item_count"] += 1
        if c["computed_qty"] is not None:
            grp["total_quantity"] += c["computed_qty"]
            grp["has_quantity"] = True
        if c["amount_exact"] is not None:
            grp["total_cost"] += c["amount_exact"]
        if c["is_incomplete"]:
            grp["incomplete_count"] += 1
        if c["component_name"] and c["component_name"] not in grp["components"]:
            grp["components"].append(c["component_name"])
        if c["block_name"] and c["block_name"] not in grp["blocks"]:
            grp["blocks"].append(c["block_name"])

    material_summaries: List[Dict[str, Any]] = []
    for grp in sorted(material_groups.values(), key=lambda g: (g["material_spec"].lower(), g["unit"].lower())):
        grp["total_quantity_display"] = fmt_qty(grp["total_quantity"], 2) if grp["has_quantity"] else "—"
        grp["total_cost_2dp"] = round_2dp(grp["total_cost"])
        grp["total_cost_display"] = fmt_money(grp["total_cost"])
        material_summaries.append(grp)

    # Issued BOQ snapshots register
    issued_snapshots = [
        dict(r)
        for r in sess.execute(
            text("""
                SELECT id, issue_number, report_type, scope_type, scope_label,
                       currency_code, total_cost, incomplete_count, issued_by_name, issued_at
                  FROM protrade_project_boq_issue
                 WHERE project_id = :pid AND user_id = :uid
                 ORDER BY issued_at DESC, id DESC
            """),
            {"pid": int(project_id), "uid": int(user_id)},
        ).mappings().all()
    ]
    for iss in issued_snapshots:
        iss["report_type_label"] = REPORT_TYPE_LABELS.get(iss["report_type"], iss["report_type"])
        iss["scope_type_label"] = SCOPE_TYPE_LABELS.get(iss["scope_type"], iss["scope_type"])
        iss["total_cost_display"] = fmt_money(Decimal(str(iss["total_cost"] or "0")))

    return {
        "project": project,
        "blocks": blocks,
        "levels": levels,
        "components": components,
        "direct_project_components": direct_project_components,
        "nodes_by_id": nodes_by_id,
        "measurements": all_measurements,
        "measurements_by_component": measurements_by_component,
        "measurements_by_id": measurements_by_id,
        "activities": act_rows,
        "activities_by_component": activities_by_component,
        "activities_by_id": activities_by_id,
        "cost_items": all_cost_items,
        "cost_items_by_component": cost_items_by_component,
        "foundation_output_measurements":foundation_support["rows"],
        "outstanding_items":outstanding_items,
        "summaries": {
            "measurements": measurement_summaries,
            "measurement_by_id": measurement_summary_by_id,
            "components": component_summaries,
            "component_by_id": component_summary_by_id,
            "levels": level_summaries,
            "level_by_id": level_summary_by_id,
            "blocks": block_summaries,
            "block_by_id": block_summary_by_id,
            "activities": activity_summaries,
            "materials": material_summaries,
            "project_total_cost": project_total_cost,
            "project_total_cost_2dp": round_2dp(project_total_cost),
            "project_total_cost_display": fmt_money(project_total_cost),
            "project_incomplete_count": project_incomplete_count,
            "direct_components_total_cost": sum(
                (component_summary_by_id[int(c["id"])]["total_cost"] for c in direct_project_components if int(c["id"]) in component_summary_by_id),
                ZERO,
            ),
        },
        "issued_snapshots": issued_snapshots,
    }


# ---------------------------------------------------------------------------
# Selective Reporting Builder (5 Report Types × 7 Scopes + Optional Block Filter)
# ---------------------------------------------------------------------------


@decimal_quantities
def build_selective_report(
    state: Dict[str, Any],
    *,
    report_type: str = "detailed_boq",
    scope_type: str = "project",
    scope_id: Optional[int] = None,
    scope_value: Optional[str] = None,
    block_filter_id: Optional[int] = None,
    presentation: Optional[str] = None,
) -> Dict[str, Any]:
    """Build a JSON-serialisable report payload for Preview, Print, PDF, Email, or Immutable Issue."""
    rtype = report_type if report_type in REPORT_TYPE_LABELS else "detailed_boq"
    stype = scope_type if scope_type in SCOPE_TYPE_LABELS else "project"
    if rtype=="cost_analysis" and stype not in ("project","block","level"):stype="project"
    pres_code, pres_label, is_internal = resolve_presentation_mode(rtype, presentation)
    if pres_code == "summary_client" and rtype != "cost_analysis":
        from werkzeug.exceptions import BadRequest
        if stype not in ('project', 'block', 'level'):
            raise BadRequest('Client Quote uses Project, Block or Level scope. Select a quotation scope in BOQ Output.')
        if stype != 'project':
            target = state['nodes_by_id'].get(scope_id)
            if not target or target.get('node_type') != stype:
                raise BadRequest('Select a valid owned Block or Level for the quotation.')
        if block_filter_id and state['nodes_by_id'].get(block_filter_id, {}).get('node_type') != 'block':
            raise BadRequest('Select a valid owned Block filter.')
    project = state["project"]
    cur_sym = project["currency_symbol"]

    measurements = list(state["measurements"])
    from .boq_output_support import output_cost_lines
    cost_items = output_cost_lines(state["cost_items"])
    components = list(state["components"])
    scope_label = f"{project['name']} — Entire Project"

    if stype == "block" and scope_id is not None:
        blk = state["nodes_by_id"].get(int(scope_id))
        if blk and blk["node_type"] == "block":
            scope_label = f"{project['name']} — {blk['name']}"
            measurements = [m for m in measurements if m.get("block_id") == int(scope_id)]
            cost_items = [c for c in cost_items if c.get("block_id") == int(scope_id)]
            components = [c for c in components if c.get("block_id") == int(scope_id)]
    elif stype == "level" and scope_id is not None:
        lvl = state["nodes_by_id"].get(int(scope_id))
        if lvl and lvl["node_type"] == "level":
            scope_label = lvl["breadcrumb"]
            measurements = [m for m in measurements if m.get("level_id") == int(scope_id)]
            cost_items = [c for c in cost_items if c.get("level_id") == int(scope_id)]
            components = [c for c in components if c.get("level_id") == int(scope_id)]
    elif stype == "component" and scope_id is not None:
        comp = state["nodes_by_id"].get(int(scope_id))
        if comp and comp["node_type"] == "component":
            scope_label = comp["breadcrumb"]
            measurements = [m for m in measurements if int(m["component_id"]) == int(scope_id)]
            cost_items = [c for c in cost_items if int(c["component_id"]) == int(scope_id)]
            components = [comp]
    elif stype == "measurement" and scope_id is not None:
        meas = state["measurements_by_id"].get(int(scope_id))
        if meas:
            scope_label = f"{meas['component_breadcrumb']} — Ref {meas['reference']}"
            measurements = [meas]
            ms = state["summaries"]["measurement_by_id"].get(int(scope_id))
            # Project only the lines attributed to this specific measurement
            scoped_costs: List[Dict[str, Any]] = []
            for c in cost_items:
                if int(c["component_id"]) != int(meas["component_id"]):
                    continue
                if int(scope_id) in c["per_measurement_qty"] or c.get("measurement_id") == int(scope_id):
                    q_val = c["per_measurement_qty"].get(int(scope_id), c["computed_qty"])
                    amt_val = c["per_measurement_amount"].get(int(scope_id))
                    scoped_costs.append({
                        **c,
                        "computed_qty": q_val,
                        "computed_qty_display": fmt_qty(q_val, 2),
                        "amount_exact": amt_val,
                        "amount_display": fmt_money(amt_val),
                        "is_incomplete": amt_val is None,
                    })
            cost_items = scoped_costs
            comp_node = state["nodes_by_id"].get(int(meas["component_id"]))
            components = [comp_node] if comp_node else []
    elif stype == "activity" and scope_value:
        needle = scope_value.strip().lower()
        scope_label = f"{project['name']} — Item: {scope_value.strip()}"
        cost_items = [c for c in cost_items if needle in c["activity_name"].strip().lower()]
        if block_filter_id is not None:
            blk = state["nodes_by_id"].get(int(block_filter_id))
            if blk:
                scope_label += f" ({blk['name']})"
                cost_items = [c for c in cost_items if c.get("block_id") == int(block_filter_id)]
        comp_ids = {int(c["component_id"]) for c in cost_items}
        measurements = [m for m in measurements if int(m["component_id"]) in comp_ids]
        components = [c for c in components if int(c["id"]) in comp_ids]
    elif stype == "material" and scope_value:
        needle = scope_value.strip().lower()
        scope_label = f"{project['name']} — Material: {scope_value.strip()}"
        cost_items = [c for c in cost_items if needle in (c.get("material_spec_effective") or "").strip().lower()]
        if block_filter_id is not None:
            blk = state["nodes_by_id"].get(int(block_filter_id))
            if blk:
                scope_label += f" ({blk['name']})"
                cost_items = [c for c in cost_items if c.get("block_id") == int(block_filter_id)]
        comp_ids = {int(c["component_id"]) for c in cost_items}
        measurements = [m for m in measurements if int(m["component_id"]) in comp_ids]
        components = [c for c in components if int(c["id"]) in comp_ids]

    if stype=='project' and block_filter_id is not None:
        blk=state['nodes_by_id'].get(int(block_filter_id))
        if blk and blk['node_type']=='block':
            measurements=[m for m in measurements if m.get('block_id')==int(block_filter_id)]
            cost_items=[c for c in cost_items if c.get('block_id')==int(block_filter_id)]
            components=[c for c in components if c.get('block_id')==int(block_filter_id)]
            scope_label+=' / '+blk['name']
    component_ids={c['id'] for c in components}
    outstanding=[entry for entry in state.get('outstanding_items',[]) if entry.get('component_id') in component_ids or (entry.get('component_id') is None and stype=='project' and (block_filter_id is None or entry.get('block_id')==block_filter_id))]
    if stype in ('activity','material','measurement'):
        visible_cost_ids={c['id'] for c in cost_items}
        outstanding=[entry for entry in outstanding if (stype!='measurement' and entry.get('workspace')=='measurement') or entry.get('cost_item_id') in visible_cost_ids]
    total_linear = sum((m["linear_m"] for m in measurements if m["linear_m"] is not None), ZERO)
    total_area = sum((m["area_m2"] for m in measurements if m["area_m2"] is not None), ZERO)
    total_volume = sum((m["volume_m3"] for m in measurements if m["volume_m3"] is not None), ZERO)
    total_cost = sum((c["amount_exact"] for c in cost_items if c["amount_exact"] is not None), ZERO)
    incomplete_count = len(outstanding)

    # Scoped Material & Activity aggregations (compatible unit + spec rules enforced)
    mat_agg: Dict[Tuple[str, str], Dict[str, Any]] = {}
    act_agg: Dict[Tuple[str, str], Dict[str, Any]] = {}
    comp_agg: Dict[int, Dict[str, Any]] = {}
    block_agg: Dict[str, Dict[str, Any]] = {}

    for c in cost_items:
        # Activity summary
        akey = (c["activity_name"].strip().lower(), c["unit"].strip())
        ag = act_agg.setdefault(
            akey,
            {"activity_name": c["activity_name"].strip(), "unit": c["unit"].strip(), "qty": ZERO, "has_qty": False, "cost": ZERO, "incomplete": 0, "locations": []},
        )
        if c["computed_qty"] is not None:
            ag["qty"] += c["computed_qty"]
            ag["has_qty"] = True
        if c["amount_exact"] is not None:
            ag["cost"] += c["amount_exact"]
        if c["is_incomplete"]:
            ag["incomplete"] += 1
        loc = c.get("component_breadcrumb") or c.get("component_name") or ""
        if loc and loc not in ag["locations"]:
            ag["locations"].append(loc)

        # Material summary
        spec = (c.get("material_spec_effective") or "").strip()
        if spec:
            mkey = (spec.lower(), c["unit"].strip())
            mg = mat_agg.setdefault(
                mkey,
                {"material_spec": spec, "unit": c["unit"].strip(), "qty": ZERO, "has_qty": False, "cost": ZERO, "incomplete": 0, "locations": []},
            )
            if c["computed_qty"] is not None:
                mg["qty"] += c["computed_qty"]
                mg["has_qty"] = True
            if c["amount_exact"] is not None:
                mg["cost"] += c["amount_exact"]
            if c["is_incomplete"]:
                mg["incomplete"] += 1
            if loc and loc not in mg["locations"]:
                mg["locations"].append(loc)

        # Component summary
        cid = int(c["component_id"])
        cg = comp_agg.setdefault(
            cid,
            {
                "component_id": cid,
                "component_name": c.get("component_name") or c["component_breadcrumb"],
                "breadcrumb": c["component_breadcrumb"],
                "block_name": c.get("block_name") or "Direct / Project-Level",
                "cost": ZERO,
                "incomplete": 0,
            },
        )
        if c["amount_exact"] is not None:
            cg["cost"] += c["amount_exact"]
        if c["is_incomplete"]:
            cg["incomplete"] += 1

        bname = c.get("block_name") or "Direct / Project-Level"
        bg = block_agg.setdefault(bname, {"block_name": bname, "cost": ZERO, "incomplete": 0})
        if c["amount_exact"] is not None:
            bg["cost"] += c["amount_exact"]
        if c["is_incomplete"]:
            bg["incomplete"] += 1

    serialised_measurements = [
        {
            "id": int(m["id"]),
            "component_id":m["component_id"],
            "component_breadcrumb": m["component_breadcrumb"],
            "reference": m["reference"],
            "description": m.get("description") or "",
            "qty": m["qty_display"],
            "length": m["length_display"],
            "width": m["width_display"],
            "height": m["height_display"],
            "linear": m["linear_display"],
            "linear_source": m["linear_source"],
            "area": m["area_display"],
            "area_source": m["area_source"],
            "volume": m["volume_display"],
            "volume_source": m["volume_source"],
        }
        for m in measurements
    ]

    # JSON foundation measurements join the Output payload only, never direct-cost quantity evaluation.
    existing_refs={(m.get('component_id'),m['reference'].upper()) for m in serialised_measurements}
    if stype!='measurement':
        for row in state.get('foundation_output_measurements',[]):
            if row['component_id'] not in component_ids or (row['component_id'],row['reference'].upper()) in existing_refs:continue
            serialised_measurements.append(row)
            existing_refs.add((row['component_id'],row['reference'].upper()))
            total_linear+=parse_decimal(row.get('linear_raw')) or ZERO
            total_area+=parse_decimal(row.get('area_raw')) or ZERO
            total_volume+=parse_decimal(row.get('volume_raw')) or ZERO

    serialised_cost_items = []
    client_detailed_rows = []
    for c in cost_items:
        rmode = str(c.get("rate_mode") or "combined")
        mr_dec = Decimal(str(c["material_rate"])) if c.get("material_rate") is not None else None
        lr_dec = Decimal(str(c["labour_rate"])) if c.get("labour_rate") is not None else None
        if rmode == "split" and (mr_dec is not None or lr_dec is not None):
            rate_breakdown = f"Mat {fmt_money(mr_dec or ZERO)} + Lab {fmt_money(lr_dec or ZERO)} = {c['effective_rate_display']}"
        else:
            rate_breakdown = f"Combined {c['effective_rate_display']}" if c["effective_rate"] is not None else "Unpriced"

        act_name = c["activity_name"].strip()
        desc_text = (c.get("description") or "").strip()
        client_label = desc_text if desc_text and desc_text.lower() != act_name.lower() else act_name

        serialised_cost_items.append({
            "id": int(c["id"]),
            "component_name": c.get("component_name") or "",
            "component_breadcrumb": c["component_breadcrumb"],
            "activity_name": act_name,
            "description": desc_text,
            "material_spec": c.get("material_spec_effective") or "",
            "linked_ref": c["linked_ref_label"],
            "formula": c["formula_label"],
            "quantity_mode": c.get("quantity_mode") or "manual",
            "quantity_mode_label": c.get("quantity_mode_label") or "",
            "unit": c["unit"],
            "quantity": c["computed_qty_display"],
            "rate_mode": rmode,
            "material_rate": fmt_money(mr_dec) if mr_dec is not None else "—",
            "labour_rate": fmt_money(lr_dec) if lr_dec is not None else "—",
            "rate_breakdown": rate_breakdown,
            "rate": c["effective_rate_display"],
            "amount": c["amount_display"],
            "amount_2dp": str(round_2dp(c["amount_exact"])) if c["amount_exact"] is not None else None,
            "is_incomplete": bool(c["is_incomplete"]),
            "incomplete_reason": c["incomplete_reason"],
        })

        client_detailed_rows.append({
            "description": client_label,
            "component_name": c.get("component_name") or "",
            "unit": c["unit"],
            "quantity": c["computed_qty_display"],
            "rate": c["effective_rate_display"],
            "amount": c["amount_display"],
            "amount_2dp": str(round_2dp(c["amount_exact"])) if c["amount_exact"] is not None else None,
            "is_incomplete": bool(c["is_incomplete"]),
        })

    # Clean lump-sum rows for Client Summary BOQ (reconciles strictly to total_cost)
    comp_name_counts: Dict[str, int] = {}
    for cg in comp_agg.values():
        key_n = cg["component_name"].strip().lower()
        comp_name_counts[key_n] = comp_name_counts.get(key_n, 0) + 1
    client_summary_rows: List[Dict[str, Any]] = []
    for cg in comp_agg.values():
        cname = cg["component_name"].strip()
        if comp_name_counts.get(cname.lower(), 0) > 1 and cg["block_name"] != "Direct / Project-Level":
            disp_name = f"{cg['block_name']} — {cname}"
        else:
            disp_name = cname
        client_summary_rows.append({
            "description": disp_name,
            "amount": fmt_money(cg["cost"]),
            "amount_2dp": str(round_2dp(cg["cost"])),
        })

    serialised_materials = [
        {
            "material_spec": mg["material_spec"],
            "unit": mg["unit"],
            "quantity": fmt_qty(mg["qty"], 2) if mg["has_qty"] else "—",
            "cost": fmt_money(mg["cost"]),
            "incomplete": mg["incomplete"],
            "locations": mg["locations"],
        }
        for mg in sorted(mat_agg.values(), key=lambda x: (x["material_spec"].lower(), x["unit"].lower()))
    ]

    serialised_activities = [
        {
            "activity_name": ag["activity_name"],
            "unit": ag["unit"],
            "quantity": fmt_qty(ag["qty"], 2) if ag["has_qty"] else "—",
            "cost": fmt_money(ag["cost"]),
            "incomplete": ag["incomplete"],
            "locations": ag["locations"],
        }
        for ag in sorted(act_agg.values(), key=lambda x: (x["activity_name"].lower(), x["unit"].lower()))
    ]

    serialised_blocks = [
        {
            "block_name": bg["block_name"],
            "cost": fmt_money(bg["cost"]),
            "cost_2dp": str(round_2dp(bg["cost"])),
            "incomplete": bg["incomplete"],
        }
        for bg in block_agg.values()
    ]

    serialised_components = [
        {
            "component_id": cg["component_id"],
            "component_name": cg["component_name"],
            "breadcrumb": cg["breadcrumb"],
            "block_name": cg["block_name"],
            "cost": fmt_money(cg["cost"]),
            "cost_2dp": str(round_2dp(cg["cost"])),
            "incomplete": cg["incomplete"],
        }
        for cg in comp_agg.values()
    ]

    report = {
        "project_id": int(project["id"]),
        "project_name": project["name"],
        "project_code": project.get("project_code") or "",
        "project_location": project.get("location") or "",
        "issuer_name": project.get("business_name") or project.get("shop_name") or "ProTrade",
        "issuer_address": project.get("shop_address") or "",
        "issuer_phone": project.get("shop_phone") or "",
        "issuer_email": project.get("shop_email") or "",
        "currency_code": project["currency_code"],
        "currency_symbol": cur_sym,
        "report_type": rtype,
        "report_type_label": REPORT_TYPE_LABELS[rtype],
        "presentation": pres_code,
        "presentation_label": pres_label,
        "is_internal": is_internal,
        "scope_type": stype,
        "scope_type_label": SCOPE_TYPE_LABELS[stype],
        "scope_label": scope_label,
        "generated_at_utc": datetime.now(timezone.utc).strftime("%Y-%m-%d %H:%M UTC"),
        "is_issued": False,
        "issue_number": None,
        "totals": {
            "linear": fmt_qty(total_linear, 2),
            "area": fmt_qty(total_area, 2),
            "volume": fmt_qty(total_volume, 2),
            "cost": fmt_money(total_cost),
            "cost_2dp": str(round_2dp(total_cost)),
            "incomplete_count": incomplete_count,
        },
        "client_summary_rows": client_summary_rows,
        "client_detailed_rows": client_detailed_rows,
        "measurements": serialised_measurements,
        "outstanding_items":outstanding,
        "cost_items": serialised_cost_items,
        "geometry_disclosures": [
            str(c.get('description') or c['activity_name']) + ' — ' + c.get('geometry_label','') +
            ': ' + c.get('geometry_basis','gross') + ' quantity basis; ' +
            '; '.join(label + ' ' + fmt_qty(c.get(key),2) + ' ' + c['unit'] for label,key in
                      [('Gross','geometry_gross'),('Declared overlap','geometry_overlap'),('Deductions','geometry_deductions'),('Net','geometry_net')]) +
            '. ' + ' '.join(c.get('geometry_warnings',[]))
            for c in cost_items if c.get('geometry_id')],
        "materials": serialised_materials,
        "activities": serialised_activities,
        "blocks": serialised_blocks,
        "components": serialised_components,
    }
    if rtype=="cost_analysis":
        from .boq_cost_analysis import build as cost_analysis
        bid=scope_id if stype=='block' else block_filter_id
        lid=scope_id if stype=='level' else None
        if lid:bid=state['nodes_by_id'].get(int(lid),{}).get('parent_id')
        report['cost_analysis']=cost_analysis(db.session,state,int(project['user_id']),bid,lid)
        report['totals']['area']=report['cost_analysis']['floor_area']
        report['totals']['cost']=report['cost_analysis']['total']
        report['totals']['cost_2dp']=report['cost_analysis']['total'].replace(',','')
    if pres_code == 'summary_client' and rtype != 'cost_analysis':
        from .boq_client_quote import apply
        apply(report, state, stype, scope_id, block_filter_id)
    return report



def issue_project_boq_snapshot(
    project_id: int,
    user_id: int,
    *,
    report_type: str,
    scope_type: str,
    scope_id: Optional[int] = None,
    scope_value: Optional[str] = None,
    block_filter_id: Optional[int] = None,
    presentation: Optional[str] = None,
    issued_by_name: str = "",
    expected_quote_fingerprint: Optional[str] = None,
    session=None,
) -> Dict[str, Any]:
    """Freeze and store an immutable issued Project BOQ snapshot in ``protrade_project_boq_issue``."""
    sess = session or db.session
    state = compute_project_state(project_id, user_id, session=sess)
    if not state:
        raise ValueError("Project BOQ not found")

    report = build_selective_report(
        state,
        report_type=report_type,
        scope_type=scope_type,
        scope_id=scope_id,
        scope_value=scope_value,
        block_filter_id=block_filter_id,
        presentation=presentation,
    )
    from .boq_client_quote import validate
    validate(report, expected_quote_fingerprint, issuing=True)
    next_seq = int(
        sess.execute(
            text("SELECT COUNT(*) FROM protrade_project_boq_issue WHERE project_id = :pid"),
            {"pid": int(project_id)},
        ).scalar()
        or 0
    ) + 1
    issue_number = f"PBOQ-{int(project_id):04d}-R{next_seq}"
    report["is_issued"] = True
    report["issue_number"] = issue_number
    report["issued_by_name"] = issued_by_name

    row_id = int(
        sess.execute(
            text("""
                INSERT INTO protrade_project_boq_issue (
                    project_id, user_id, issue_number, report_type, scope_type,
                    scope_label, currency_code, total_cost, incomplete_count,
                    snapshot_json, issued_by_name
                )
                VALUES (
                    :pid, :uid, :ino, :rt, :st, :sl, :cur, :tc, :inc, :snap, :by
                )
                RETURNING id
            """),
            {
                "pid": int(project_id),
                "uid": int(user_id),
                "ino": issue_number,
                "rt": report["report_type"],
                "st": report["scope_type"],
                "sl": report["scope_label"][:255],
                "cur": report["currency_code"][:10],
                "tc": Decimal(report["totals"]["cost_2dp"]),
                "inc": int(report["totals"]["incomplete_count"]),
                "snap": json.dumps(report, separators=(",", ":")),
                "by": (issued_by_name or "")[:160],
            },
        ).scalar_one()
    )
    sess.commit()
    return {"id": row_id, "issue_number": issue_number, "report": report}


def load_issued_snapshot(issue_id: int, project_id: int, user_id: int, session=None) -> Optional[Dict[str, Any]]:
    sess = session or db.session
    row = sess.execute(
        text("""
            SELECT id, issue_number, snapshot_json, issued_at
              FROM protrade_project_boq_issue
             WHERE id = :iid AND project_id = :pid AND user_id = :uid
             LIMIT 1
        """),
        {"iid": int(issue_id), "pid": int(project_id), "uid": int(user_id)},
    ).mappings().first()
    if not row:
        return None
    report = json.loads(row["snapshot_json"])
    report["issue_id"] = int(row["id"])
    report["issue_number"] = row["issue_number"]
    report["is_issued"] = True
    # Backward-compatible presentation defaults for snapshots issued before presentation modes
    pres_code, pres_label, is_internal = resolve_presentation_mode(
        report.get("report_type", "detailed_boq"),
        report.get("presentation"),
    )
    report.setdefault("presentation", pres_code)
    report.setdefault("presentation_label", pres_label)
    report.setdefault("is_internal", is_internal)
    if "client_summary_rows" not in report:
        report["client_summary_rows"] = [
            {
                "description": c.get("component_name") or c.get("breadcrumb") or "Work Section",
                "amount": c.get("cost", "0.00"),
                "amount_2dp": c.get("cost_2dp"),
            }
            for c in report.get("components", [])
        ]
    if "client_detailed_rows" not in report:
        report["client_detailed_rows"] = [
            {
                "description": (c.get("description") or "").strip() or c.get("activity_name", ""),
                "component_name": c.get("component_name") or "",
                "unit": c.get("unit", ""),
                "quantity": c.get("quantity", "—"),
                "rate": c.get("rate", "—"),
                "amount": c.get("amount", "—"),
                "amount_2dp": c.get("amount_2dp"),
                "is_incomplete": bool(c.get("is_incomplete")),
            }
            for c in report.get("cost_items", [])
        ]
    return report


# ---------------------------------------------------------------------------
# ReportLab PDF Renderer (Client Summary, Client Detailed & Internal Working Copy)
# ---------------------------------------------------------------------------


def render_project_boq_pdf(report: Dict[str, Any]) -> bytes:
    """Render any Project BOQ report (working or immutable issued snapshot) via ReportLab."""
    from reportlab.lib import colors
    from reportlab.lib.pagesizes import A4, landscape
    from reportlab.lib.styles import ParagraphStyle, getSampleStyleSheet
    from reportlab.lib.units import mm
    from reportlab.platypus import Paragraph, SimpleDocTemplate, Spacer, Table, TableStyle

    rtype = report["report_type"]
    pres_code, pres_label, is_internal = resolve_presentation_mode(rtype, report.get("presentation"))
    is_client_summary = pres_code == "summary_client"
    is_client_detailed = pres_code == "detailed_client"
    use_landscape = (
        (not is_client_summary and not is_client_detailed and rtype in ("measurement_schedule", "detailed_boq", "cost_analysis"))
    )
    page_size = landscape(A4) if use_landscape else A4

    buf = io.BytesIO()
    if is_client_summary:
        doc_title_label = "Client Quote" if report.get("composite_quote") else "Summary BOQ"
    elif is_client_detailed:
        doc_title_label = "Detailed BOQ"
    else:
        doc_title_label = f"{report['report_type_label']} (Internal Working Copy)"

    doc = SimpleDocTemplate(
        buf,
        pagesize=page_size,
        leftMargin=12 * mm,
        rightMargin=12 * mm,
        topMargin=14 * mm,
        bottomMargin=14 * mm,
        title=f"{report['project_name']} - {doc_title_label}",
    )

    styles = getSampleStyleSheet()
    h1 = ParagraphStyle("PBOQH1", parent=styles["Heading1"], fontSize=14, leading=18, textColor=colors.HexColor("#0f172a"), spaceAfter=2)
    h2 = ParagraphStyle("PBOQH2", parent=styles["Heading2"], fontSize=10.5, leading=14, textColor=colors.HexColor("#0f172a"), spaceBefore=6, spaceAfter=3)
    meta_s = ParagraphStyle("PBOQMeta", parent=styles["Normal"], fontSize=8.5, leading=11.5, textColor=colors.HexColor("#334155"))
    cell_s = ParagraphStyle("PBOQCell", parent=styles["Normal"], fontSize=8, leading=10, textColor=colors.HexColor("#0f172a"))
    cell_r = ParagraphStyle("PBOQCellR", parent=cell_s, alignment=2)
    cell_b = ParagraphStyle("PBOQCellB", parent=cell_s, fontName="Helvetica-Bold")
    cell_br = ParagraphStyle("PBOQCellBR", parent=cell_b, alignment=2)
    warn_s = ParagraphStyle("PBOQWarn", parent=styles["Normal"], fontSize=8.5, leading=11, textColor=colors.HexColor("#92400e"))
    internal_s = ParagraphStyle("PBOQInternal", parent=styles["Normal"], fontName="Helvetica-Bold", fontSize=9, leading=12, textColor=colors.HexColor("#991b1b"))

    cur = report["currency_symbol"]
    status_tag = f"ISSUED BOQ ({report['issue_number']})" if report.get("is_issued") else "WORKING BOQ DRAFT — SUBJECT TO REVISION"

    story: List[Any] = []
    if is_internal:
        banner_tbl = Table(
            [[Paragraph("INTERNAL WORKING COPY — NOT FOR CLIENT DISTRIBUTION", internal_s)]],
            colWidths=[page_size[0] - 24 * mm],
        )
        banner_tbl.setStyle(TableStyle([
            ("BACKGROUND", (0, 0), (-1, -1), colors.HexColor("#fef2f2")),
            ("BOX", (0, 0), (-1, -1), 0.9, colors.HexColor("#dc2626")),
            ("TOPPADDING", (0, 0), (-1, -1), 5),
            ("BOTTOMPADDING", (0, 0), (-1, -1), 5),
            ("LEFTPADDING", (0, 0), (-1, -1), 7),
        ]))
        story.append(banner_tbl)
        story.append(Spacer(1, 3.5 * mm))

    story.extend([
        Paragraph(f"{report['issuer_name']} — {doc_title_label}", h1),
        Paragraph(
            f"<b>Project:</b> {report['project_name']} &nbsp;|&nbsp; "
            f"<b>Scope:</b> {report['scope_label']} &nbsp;|&nbsp; "
            f"<b>Status:</b> {status_tag} &nbsp;|&nbsp; "
            f"<b>Generated:</b> {report['generated_at_utc']}",
            meta_s,
        ),
        Spacer(1, 5 * mm),
    ])

    if not report.get("composite_quote") and int(report["totals"].get("incomplete_count", 0)) > 0:
        story.append(
            Paragraph(
                f"<b>Notice:</b> {report['totals']['incomplete_count']} outstanding item(s) require review. Open the Outstanding Items Register in BOQ Output for locations and fixes. Saved report charges remain included.",
                warn_s,
            )
        )
        story.append(Spacer(1, 3 * mm))

    from xml.sax.saxutils import escape
    for disclosure in ([] if report.get('composite_quote') else report.get('geometry_disclosures', [])):
        story.append(Paragraph(escape(disclosure), warn_s))
        story.append(Spacer(1, 2 * mm))

    base_style = TableStyle([
        ("BACKGROUND", (0, 0), (-1, 0), colors.HexColor("#e2e8f0")),
        ("TEXTCOLOR", (0, 0), (-1, 0), colors.HexColor("#0f172a")),
        ("FONTNAME", (0, 0), (-1, 0), "Helvetica-Bold"),
        ("FONTSIZE", (0, 0), (-1, 0), 8),
        ("GRID", (0, 0), (-1, -1), 0.35, colors.HexColor("#cbd5e1")),
        ("VALIGN", (0, 0), (-1, -1), "TOP"),
        ("TOPPADDING", (0, 0), (-1, -1), 4),
        ("BOTTOMPADDING", (0, 0), (-1, -1), 4),
        ("LEFTPADDING", (0, 0), (-1, -1), 4),
        ("RIGHTPADDING", (0, 0), (-1, -1), 4),
        ("BACKGROUND", (0, -1), (-1, -1), colors.HexColor("#f1f5f9")),
        ("LINEABOVE", (0, -1), (-1, -1), 1.0, colors.HexColor("#475569")),
    ])

    avail_w = page_size[0] - 24 * mm

    if rtype=="cost_analysis":
        from xml.sax.saxutils import escape as xml_escape
        analysis=report['cost_analysis']
        story.append(Paragraph(xml_escape(analysis['status']),meta_s))
        data=[['Block','Level','Area m2','Basic','Additional','Total','Cost/m2','Costing stage','Outstanding']]
        for row in analysis['rows']:data.append([Paragraph(xml_escape(str(row[key])),cell_s) for key in ('block','level','floor_area','basic','additional','total','rate','stage','outstanding')])
        data.append(['Selected scope','',analysis['floor_area'],analysis['basic'],analysis['additional'],analysis['total'],analysis['rate'],'',''])
        table=Table(data,colWidths=[avail_w*f for f in (.09,.09,.09,.10,.10,.10,.10,.12,.21)],repeatRows=1);table.setStyle(base_style);story.append(table)
        story.append(Paragraph(xml_escape(analysis['note']),meta_s))
        if 'rate_cost' in analysis:story.append(Paragraph(xml_escape('Current rate basis: R'+analysis['rate_cost']+' / '+analysis['floor_area']+' m2.'),meta_s))
        for issue in analysis['issues']:story.append(Paragraph(xml_escape(issue),warn_s))
    elif report.get('composite_quote'):
        quote_heading = ParagraphStyle('PBOQQuoteHeading', parent=h2, keepWithNext=True)
        quote_total = ParagraphStyle('PBOQQuoteTotal', parent=cell_br, fontSize=10.5, leading=14)
        for block in report['quote_blocks']:
            story.append(Paragraph(escape(block['name']), quote_heading))
            data = [[Paragraph(escape(label), cell_b if index == 0 else cell_br)
                     for index, label in enumerate(['Level', f'Basic Cost ({cur})', f'Additional Cost ({cur})', f'Level Total ({cur})'])]]
            for row in block['rows']:
                data.append([Paragraph(escape(str(row[key])), cell_s if key == 'level' else cell_br if key == 'total' else cell_r) for key in ('level', 'basic', 'additional', 'total')])
            data.append([Paragraph('Block Total', cell_b), '', '', Paragraph(block['total'], cell_br)])
            table = Table(data, colWidths=[avail_w * f for f in (.40, .20, .20, .20)], repeatRows=1, hAlign='LEFT')
            table.setStyle(base_style)
            table.setStyle(TableStyle([
                ('ALIGN', (1, 0), (-1, -1), 'RIGHT'),
                ('BACKGROUND', (0, 0), (-1, 0), colors.HexColor('#f1f5f9')),
                ('BACKGROUND', (0, -1), (-1, -1), colors.HexColor('#f8fafc')),
                ('TOPPADDING', (0, 0), (-1, -1), 7),
                ('BOTTOMPADDING', (0, 0), (-1, -1), 7),
                ('LEFTPADDING', (0, 0), (-1, -1), 8),
                ('RIGHTPADDING', (0, 0), (-1, -1), 8),
            ]))
            story.extend([table, Spacer(1, 5 * mm)])
        total_table = Table([[Paragraph(escape(f"Project Grand Total: {cur}{report['totals']['cost']}"), quote_total)]], colWidths=[avail_w])
        total_table.setStyle(TableStyle([
            ('BACKGROUND', (0, 0), (-1, -1), colors.HexColor('#f1f5f9')),
            ('BOX', (0, 0), (-1, -1), .5, colors.HexColor('#cbd5e1')),
            ('TOPPADDING', (0, 0), (-1, -1), 10),
            ('BOTTOMPADDING', (0, 0), (-1, -1), 10),
            ('RIGHTPADDING', (0, 0), (-1, -1), 8),
        ]))
        story.append(total_table)
    elif is_client_summary:
        # Summary BOQ — Client Presentation: Lump-sum per component/work section ONLY.
        # Strictly excludes measurements, material/labour rates, allowances, and formulas.
        headers = ["Description", f"Amount ({cur})"]
        rows_data = [headers]
        for row in report.get("client_summary_rows", []):
            rows_data.append([
                Paragraph(row["description"], cell_s),
                Paragraph(f"{cur}{row['amount']}", cell_r),
            ])
        rows_data.append([
            Paragraph("Total", cell_b),
            Paragraph(f"{cur}{report['totals']['cost']}", cell_br),
        ])
        widths = [avail_w * 0.72, avail_w * 0.28]
        t = Table(rows_data, colWidths=widths, repeatRows=1)
        t.setStyle(base_style)
        story.append(t)

    elif is_client_detailed:
        # Detailed BOQ — Client Presentation: Activities, quantities, units, applicable client rate, amounts.
        # Strictly excludes confidential material/labour split, measurement dimensions, and internal formulas.
        headers = ["Description", "Unit", "Quantity", f"Rate ({cur})", f"Amount ({cur})"]
        rows_data = [headers]
        for row in report.get("client_detailed_rows", []):
            rows_data.append([
                Paragraph(row["description"], cell_s),
                Paragraph(row["unit"], cell_s),
                Paragraph(row["quantity"], cell_r),
                Paragraph(row["rate"], cell_r),
                Paragraph(f"{cur}{row['amount']}" if not row.get("is_incomplete") else "Unpriced", cell_br if not row.get("is_incomplete") else cell_r),
            ])
        rows_data.append([
            Paragraph("Total", cell_b), "", "", "",
            Paragraph(f"{cur}{report['totals']['cost']}", cell_br),
        ])
        widths = [avail_w * f for f in (0.44, 0.10, 0.14, 0.16, 0.16)]
        t = Table(rows_data, colWidths=widths, repeatRows=1)
        t.setStyle(base_style)
        story.append(t)

    elif rtype == "measurement_schedule":
        headers = ["Component", "Ref", "Qty", "Length (m)", "Width (m)", "H / D (m)", "Linear (m)", "Area (m²)", "Volume (m³)"]
        rows_data = [headers]
        for m in report["measurements"]:
            a_tag = " *" if m["area_source"] == "direct" else ""
            v_tag = " *" if m["volume_source"] == "direct" else ""
            l_tag = " *" if m["linear_source"] == "direct" else ""
            rows_data.append([
                Paragraph(m["component_breadcrumb"], cell_s),
                Paragraph(m["reference"], cell_b),
                Paragraph(m["qty"], cell_r),
                Paragraph(m["length"] or "—", cell_r),
                Paragraph(m["width"] or "—", cell_r),
                Paragraph(m["height"] or "—", cell_r),
                Paragraph(f"{m['linear']}{l_tag}", cell_r),
                Paragraph(f"{m['area']}{a_tag}", cell_r),
                Paragraph(f"{m['volume']}{v_tag}", cell_r),
            ])
        rows_data.append([
            Paragraph("Total", cell_b), "", "", "", "", "",
            Paragraph(report["totals"]["linear"], cell_br),
            Paragraph(report["totals"]["area"], cell_br),
            Paragraph(report["totals"]["volume"], cell_br),
        ])
        widths = [avail_w * f for f in (0.25, 0.11, 0.07, 0.09, 0.09, 0.09, 0.10, 0.10, 0.10)]
        t = Table(rows_data, colWidths=widths, repeatRows=1)
        t.setStyle(base_style)
        story.append(t)
        story.append(Spacer(1, 2.5 * mm))
        story.append(Paragraph("* Indicates directly entered quantity (override/external measurement).", meta_s))

    elif rtype == "detailed_boq":
        # Internal Working Copy: full hierarchy, measurements, calculation method, material & labour breakdown
        headers = ["Component", "Item / Description", "Linked Ref / Formula", "Unit", "Quantity", f"Rate Breakdown ({cur})", f"Amount ({cur})", "Status"]
        rows_data = [headers]
        for c in report["cost_items"]:
            label = c["activity_name"] + (f" — {c['description']}" if c["description"] and c["description"].lower() != c["activity_name"].lower() else "")
            rate_info = c.get("rate_breakdown") or c["rate"]
            rows_data.append([
                Paragraph(c["component_breadcrumb"], cell_s),
                Paragraph(label, cell_s),
                Paragraph(f"{c['linked_ref']}<br/>{c['formula']}", cell_s),
                Paragraph(c["unit"], cell_s),
                Paragraph(c["quantity"], cell_r),
                Paragraph(rate_info, cell_r),
                Paragraph(c["amount"], cell_br if not c["is_incomplete"] else cell_r),
                Paragraph("Complete" if not c["is_incomplete"] else c["incomplete_reason"], cell_s),
            ])
        rows_data.append([
            Paragraph("Total Estimated Cost", cell_b), "", "", "", "", "",
            Paragraph(f"{cur}{report['totals']['cost']}", cell_br),
            Paragraph(f"{report['totals']['incomplete_count']} incomplete" if report["totals"]["incomplete_count"] else "All priced", cell_b),
        ])
        widths = [avail_w * f for f in (0.18, 0.19, 0.18, 0.06, 0.07, 0.14, 0.10, 0.08)]
        t = Table(rows_data, colWidths=widths, repeatRows=1)
        t.setStyle(base_style)
        story.append(t)

        if report.get("measurements"):
            story.append(Spacer(1, 5 * mm))
            story.append(Paragraph("Supporting Measurement Schedule (Internal Reference)", h2))
            m_headers = ["Component", "Ref", "Qty", "Length (m)", "Width (m)", "H / D (m)", "Linear (m)", "Area (m²)", "Volume (m³)"]
            m_rows = [m_headers]
            for m in report["measurements"]:
                m_rows.append([
                    Paragraph(m["component_breadcrumb"], cell_s),
                    Paragraph(m["reference"], cell_b),
                    Paragraph(m["qty"], cell_r),
                    Paragraph(m["length"] or "—", cell_r),
                    Paragraph(m["width"] or "—", cell_r),
                    Paragraph(m["height"] or "—", cell_r),
                    Paragraph(m["linear"], cell_r),
                    Paragraph(m["area"], cell_r),
                    Paragraph(m["volume"], cell_r),
                ])
            m_rows.append([
                Paragraph("Total", cell_b), "", "", "", "", "",
                Paragraph(report["totals"]["linear"], cell_br),
                Paragraph(report["totals"]["area"], cell_br),
                Paragraph(report["totals"]["volume"], cell_br),
            ])
            m_widths = [avail_w * f for f in (0.25, 0.11, 0.07, 0.09, 0.09, 0.09, 0.10, 0.10, 0.10)]
            mt = Table(m_rows, colWidths=m_widths, repeatRows=1)
            mt.setStyle(base_style)
            story.append(mt)

    elif rtype == "cost_summary":
        headers = ["Block / Scope", "Component", "Incomplete Items", f"Estimated Cost ({cur})"]
        rows_data = [headers]
        if report["components"]:
            for c in report["components"]:
                rows_data.append([
                    Paragraph(c["block_name"], cell_s),
                    Paragraph(c["breadcrumb"], cell_s),
                    Paragraph(str(c["incomplete"]), cell_r),
                    Paragraph(f"{cur}{c['cost']}", cell_r),
                ])
        else:
            for b in report["blocks"]:
                rows_data.append([
                    Paragraph(b["block_name"], cell_b),
                    Paragraph("All components", cell_s),
                    Paragraph(str(b["incomplete"]), cell_r),
                    Paragraph(f"{cur}{b['cost']}", cell_r),
                ])
        rows_data.append([
            Paragraph("Total Development Cost", cell_b), "",
            Paragraph(str(report["totals"]["incomplete_count"]), cell_br),
            Paragraph(f"{cur}{report['totals']['cost']}", cell_br),
        ])
        widths = [avail_w * f for f in (0.25, 0.43, 0.12, 0.20)]
        t = Table(rows_data, colWidths=widths, repeatRows=1)
        t.setStyle(base_style)
        story.append(t)

    elif rtype == "material_schedule":
        headers = ["Material Specification", "Unit", "Consolidated Qty", f"Estimated Cost ({cur})", "Locations"]
        rows_data = [headers]
        for m in report["materials"]:
            rows_data.append([
                Paragraph(m["material_spec"], cell_b),
                Paragraph(m["unit"], cell_s),
                Paragraph(m["quantity"], cell_r),
                Paragraph(f"{cur}{m['cost']}", cell_r),
                Paragraph(", ".join(m["locations"][:6]), cell_s),
            ])
        rows_data.append([
            Paragraph("Total Material Cost", cell_b), "", "",
            Paragraph(f"{cur}{report['totals']['cost']}", cell_br),
            Paragraph("Compatible units & specifications only", cell_s),
        ])
        widths = [avail_w * f for f in (0.27, 0.10, 0.15, 0.18, 0.30)]
        t = Table(rows_data, colWidths=widths, repeatRows=1)
        t.setStyle(base_style)
        story.append(t)

    else:  # activity_schedule
        headers = ["Item", "Unit", "Consolidated Qty", f"Estimated Cost ({cur})", "Incomplete", "Locations"]
        rows_data = [headers]
        for a in report["activities"]:
            rows_data.append([
                Paragraph(a["activity_name"], cell_b),
                Paragraph(a["unit"], cell_s),
                Paragraph(a["quantity"], cell_r),
                Paragraph(f"{cur}{a['cost']}", cell_r),
                Paragraph(str(a["incomplete"]), cell_r),
                Paragraph(", ".join(a["locations"][:5]), cell_s),
            ])
        rows_data.append([
            Paragraph("Total Item Cost", cell_b), "", "",
            Paragraph(f"{cur}{report['totals']['cost']}", cell_br),
            Paragraph(str(report["totals"]["incomplete_count"]), cell_br), "",
        ])
        widths = [avail_w * f for f in (0.25, 0.09, 0.14, 0.16, 0.09, 0.27)]
        t = Table(rows_data, colWidths=widths, repeatRows=1)
        t.setStyle(base_style)
        story.append(t)

    def _footer(canvas, doc_obj):
        canvas.saveState()
        canvas.setFont("Helvetica", 7.5)
        canvas.setFillColor(colors.HexColor("#991b1b") if is_internal else colors.HexColor("#475569"))
        footer_left = (
            f"INTERNAL WORKING COPY — NOT FOR CLIENT DISTRIBUTION · {report['project_name']}"
            if is_internal
            else f"ProTrade BOQ · {report['project_name']} · E&OE"
        )
        canvas.drawString(12 * mm, 8 * mm, footer_left)
        canvas.drawRightString(page_size[0] - 12 * mm, 8 * mm, f"Page {doc_obj.page}")
        canvas.restoreState()

    doc.build(story, onFirstPage=_footer, onLaterPages=_footer)
    return buf.getvalue()


def safe_pdf_filename(report: Dict[str, Any]) -> str:
    pres = (report.get("presentation") or "").strip()
    pres_part = f"_{pres}" if pres else ""
    slug = re.sub(r"[^A-Za-z0-9._-]+", "_", f"{report['project_name']}_{report['report_type']}{pres_part}").strip("_")[:70]
    suffix = f"_{report['issue_number']}" if report.get("issue_number") else ""
    return f"ProjectBOQ_{slug}{suffix}.pdf"


def send_project_boq_email(
    *,
    user_id: int,
    shop_id: Optional[int],
    report: Dict[str, Any],
    pdf_bytes: bytes,
    to_email: str,
    subject: str,
    message: str,
    request_nonce: str,
    session=None,
) -> Tuple[bool, str, int]:
    """Send Project BOQ PDF using the shared AIT mailer with duplicate-send protection."""
    from email_validator import EmailNotValidError, validate_email
    from flask import current_app

    sess = session or db.session
    try:
        address = validate_email((to_email or "").strip(), check_deliverability=False).normalized
    except EmailNotValidError:
        return False, "Enter a valid recipient email address.", 400

    clean_subject = (subject or f"{report['project_name']} - {report['report_type_label']}").strip()
    clean_body = (message or "Please find the requested Project BOQ report attached.").strip()
    if not clean_subject or len(clean_subject) > 200 or any(c in clean_subject for c in "\r\n") or not clean_body or len(clean_body) > 5000:
        return False, "Enter a valid subject (up to 200 characters) and message.", 400

    pres_tag = report.get("presentation") or "internal"
    sel_key = f"project_boq:{report['project_id']}:{report['report_type']}:{pres_tag}:{report.get('issue_number') or report['scope_type']}"[:100]
    req_key = hashlib.sha256(f"pboq:{user_id}:{sel_key}:{request_nonce}".encode()).hexdigest()

    has_email_log = False
    try:
        with sess.begin_nested():
            has_email_log = sess.execute(text("SELECT to_regclass('protrade_output_email')")).scalar() is not None
    except Exception:
        has_email_log = False

    if has_email_log and shop_id:
        existing = sess.execute(
            text("SELECT id, status FROM protrade_output_email WHERE request_key = :rk AND user_id = :uid LIMIT 1"),
            {"rk": req_key, "uid": int(user_id)},
        ).mappings().first()
        if existing:
            return False, "This report email was already submitted. Generate a fresh preview before sending again.", 409
        try:
            sess.execute(
                text("""
                    INSERT INTO protrade_output_email (request_key, user_id, shop_id, debtor_id, selection, recipient, status)
                    VALUES (:rk, :uid, :sid, NULL, :sel, :rec, 'attempted')
                """),
                {"rk": req_key, "uid": int(user_id), "sid": int(shop_id), "sel": sel_key, "rec": address[:150]},
            )
            sess.commit()
        except Exception:
            sess.rollback()
            return False, "This report email was already submitted.", 409

    from app.utils.mailer import send_standard_report_email
    try:
        sent = send_standard_report_email(
            to_email=address,
            subject=clean_subject,
            pdf_url="",
            pdf_bytes=pdf_bytes,
            filename=safe_pdf_filename(report),
            message=clean_body,
            document_label=f"Project BOQ — {report['report_type_label']}",
        )
        if not sent:
            raise RuntimeError("SMTP transport did not confirm acceptance")
    except Exception:
        if has_email_log and shop_id:
            try:
                sess.execute(
                    text("UPDATE protrade_output_email SET status = 'uncertain' WHERE request_key = :rk AND user_id = :uid"),
                    {"rk": req_key, "uid": int(user_id)},
                )
                sess.commit()
            except Exception:
                sess.rollback()
        return False, "Email delivery could not be confirmed. Automatic retry is blocked to prevent duplicates.", 503

    if has_email_log and shop_id:
        try:
            sess.execute(
                text("UPDATE protrade_output_email SET status = 'accepted' WHERE request_key = :rk AND user_id = :uid"),
                {"rk": req_key, "uid": int(user_id)},
            )
            sess.commit()
        except Exception:
            sess.rollback()
    return True, f"Project BOQ PDF sent to {address}.", 200
