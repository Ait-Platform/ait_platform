"""Dynamic Hub & Workspace builder for Admin Platform Token Tariffs (/admin/tariffs).

Preserves existing database architecture:
- Complimentary registration tokens remain stored in ``universal_signup_bonus``.
- Programme tariffs remain stored in ``universal_token_tariff``.
- Legacy retired PM registration tariff rows are hidden and never modified.
- Audited ProTrade tariff rows remain read-only here with link to ProTrade Pricing.
- Programme list is discovered dynamically from ``auth_subject``, ``universal_token_tariff``,
  ``universal_signup_bonus``, and active ``ProgrammePricingDefinition`` registrations —
  never hardcoded — so future AIT programmes appear automatically.
"""
from __future__ import annotations

from typing import Dict, List, Optional, Tuple

from sqlalchemy import text

from app.models.auth import AuthSubject
from app.models.billing import SignupBonus, TokenTariff
from app.program_pricing import (
    PM_RETIRED_TARIFF_ACTIONS,
    PM_TARIFF_ACTION_ORDER,
    PT_TARIFF_ACTION_LABELS,
    PT_TARIFF_ACTION_ORDER,
    get_programme_pricing_definition,
    registered_programme_pricing_slugs,
)

GLOBAL_WORKSPACE_KEY = "__global__"
SHARED_PLATFORM_SLUGS = frozenset({"", "global", "platform", "shared", "system"})
INTERNAL_ADMIN_SUBJECTS = frozenset({"admin", "admin_general", "admin_secure"})

# Canonicalises legacy alternate slugs in universal_token_tariff / universal_signup_bonus
# onto their corresponding auth_subject slug without altering stored DB values.
SLUG_TO_CANONICAL: Dict[str, str] = {
    "culturalfire": "cultural_fire",
    "protrade": "mechanic",
}

HUMAN_ACTION_LABELS: Dict[str, str] = {
    "pm_basic_monthly_tokens": "Basic monthly tariff",
    "pm_comprehensive_monthly_tokens": "Comprehensive monthly tariff",
    "pm_commercial_qualifying_clients": "Commercial qualifying client count",
    "pm_commercial_discount_pct": "Commercial discount percentage",
    "pm_minimum_topup_tokens": "Minimum token top-up",
    **PT_TARIFF_ACTION_LABELS,
    "quote": "Quotation",
    "invoice": "Invoice",
    "soa": "Statement of Account",
    "boq_section": "BOQ section",
    "ledger_entry": "Cashbook entry",
    "save_transaction": "Save transaction",
    "enquiry_intake": "Enquiry intake",
    "generate_schedule": "Generate schedule",
    "ad_upload": "Advert upload",
    "judge_assignment": "Judge assignment",
    "mc_assignment": "MC assignment",
    "talent_submission_other": "Talent submission (Other)",
    "talent_submission_pageant": "Talent submission (Pageant)",
}


def humanise_slug(slug: str) -> str:
    clean = (slug or "").strip()
    if not clean:
        return "Global Platform Settings"
    return clean.replace("_", " ").replace("-", " ").title()


def humanise_action_name(action_name: str) -> str:
    key = (action_name or "").strip()
    if key in HUMAN_ACTION_LABELS:
        return HUMAN_ACTION_LABELS[key]
    return key.replace("_", " ").replace("-", " ").strip().capitalize() or "Tariff setting"


def _canonical_key(raw_slug: Optional[str]) -> str:
    slug = (raw_slug or "").strip().lower()
    if slug in SHARED_PLATFORM_SLUGS:
        return GLOBAL_WORKSPACE_KEY
    return SLUG_TO_CANONICAL.get(slug, slug)


def _subject_name_map(session) -> Dict[str, str]:
    names: Dict[str, str] = {}
    try:
        with session.begin_nested():
            rows = session.execute(
                text("SELECT lower(slug) AS slug, name, COALESCE(is_active, 1) AS is_active FROM auth_subject")
            ).mappings().all()
        for r in rows:
            slug = str(r["slug"] or "").strip().lower()
            if not slug or slug in INTERNAL_ADMIN_SUBJECTS:
                continue
            label = str(r["name"] or "").strip() or humanise_slug(slug)
            names[slug] = label
    except Exception:
        for subj in AuthSubject.query.all():
            slug = (subj.slug or "").strip().lower()
            if slug and slug not in INTERNAL_ADMIN_SUBJECTS:
                names[slug] = (subj.name or "").strip() or humanise_slug(slug)
    # Prefer ProgrammePricingDefinition.program_label for registered programmes (e.g. billing -> Property Management, mechanic -> ProTrade)
    for slug in registered_programme_pricing_slugs():
        defn = get_programme_pricing_definition(slug)
        if defn and defn.program_label:
            names[slug] = defn.program_label
    return names


def _tariff_unit_and_bounds(tariff: TokenTariff) -> Tuple[str, int, Optional[int]]:
    slug = (tariff.program_slug or "").strip().lower()
    action = (tariff.action_name or "").strip()
    if (slug == "billing" and action == "pm_commercial_qualifying_clients") or (
        slug == "mechanic" and action == "pt_commercial_qualifying_clients"
    ):
        return "Clients", 2, None
    if (slug == "billing" and action == "pm_commercial_discount_pct") or (
        slug == "mechanic" and action == "pt_commercial_discount_pct"
    ):
        return "%", 0, 100
    if (slug == "billing" and action == "pm_minimum_topup_tokens") or (
        slug == "mechanic" and action == "pt_minimum_topup_tokens"
    ):
        return "Tokens", 1, None
    return "Tokens", 0, None


def _tariff_sort_key(canonical_slug: str, tariff: TokenTariff):
    action = (tariff.action_name or "").strip()
    raw_slug = (tariff.program_slug or "").strip().lower()
    if canonical_slug == "billing":
        try:
            idx = PM_TARIFF_ACTION_ORDER.index(action)
        except ValueError:
            idx = len(PM_TARIFF_ACTION_ORDER)
        return (0, idx, humanise_action_name(action).lower())
    if canonical_slug == "mechanic":
        if raw_slug == "mechanic" and action in PT_TARIFF_ACTION_ORDER:
            return (0, PT_TARIFF_ACTION_ORDER.index(action), humanise_action_name(action).lower())
        if raw_slug == "protrade":
            return (2, 0, humanise_action_name(action).lower())
        return (1, 0, humanise_action_name(action).lower())
    return (1, 0, humanise_action_name(action).lower())


def discover_tariff_workspaces(session) -> Dict[str, dict]:
    """Discover all programme tariff workspaces dynamically from DB + pricing registry.

    Returns an ordered dict mapping workspace key -> workspace descriptor.
    """
    subject_names = _subject_name_map(session)

    all_tariffs = TokenTariff.query.order_by(TokenTariff.program_slug, TokenTariff.action_name, TokenTariff.id).all()
    all_bonuses = SignupBonus.query.order_by(SignupBonus.program_slug, SignupBonus.id).all()

    buckets: Dict[str, dict] = {}

    def _ensure_bucket(key: str) -> dict:
        if key not in buckets:
            is_global = key == GLOBAL_WORKSPACE_KEY
            label = "Global Platform Settings" if is_global else subject_names.get(key, humanise_slug(key))
            buckets[key] = {
                "key": key,
                "label": label,
                "is_global": is_global,
                "bonuses": [],
                "tariffs": [],
            }
        return buckets[key]

    # Include registered pricing programmes (e.g. Property Management, ProTrade)
    for slug in registered_programme_pricing_slugs():
        _ensure_bucket(_canonical_key(slug))

    # Populate signup bonuses (universal_signup_bonus)
    for bonus in all_bonuses:
        key = _canonical_key(bonus.program_slug)
        if key in INTERNAL_ADMIN_SUBJECTS:
            continue
        _ensure_bucket(key)["bonuses"].append(bonus)

    # Populate tariffs (universal_token_tariff), filtering out retired PM registration keys
    for tariff in all_tariffs:
        raw_slug = (tariff.program_slug or "").strip().lower()
        if raw_slug == "billing" and (tariff.action_name or "").strip() in PM_RETIRED_TARIFF_ACTIONS:
            continue
        key = _canonical_key(raw_slug)
        if key in INTERNAL_ADMIN_SUBJECTS:
            continue
        _ensure_bucket(key)["tariffs"].append(tariff)

    # Always make Global Platform Settings selectable for shared platform configuration
    _ensure_bucket(GLOBAL_WORKSPACE_KEY)

    # Sort individual programmes alphabetically by human label, with Global Platform Settings last
    program_keys = sorted(
        (k for k in buckets if k != GLOBAL_WORKSPACE_KEY),
        key=lambda k: buckets[k]["label"].lower(),
    )
    ordered: Dict[str, dict] = {}
    for k in program_keys + [GLOBAL_WORKSPACE_KEY]:
        b = buckets[k]
        b["tariffs"].sort(key=lambda t: _tariff_sort_key(k, t))
        rows = []
        for bonus in b["bonuses"]:
            label = "Complimentary registration tokens"
            if b["is_global"] and (bonus.program_slug or "").strip():
                label = f"Complimentary registration tokens ({humanise_slug(bonus.program_slug)})"
            rows.append({
                "kind": "bonus",
                "id": int(bonus.id),
                "field_name": f"bonus_{int(bonus.id)}",
                "label": label,
                "current_value": int(bonus.bonus_tokens if bonus.bonus_tokens is not None else 0),
                "unit": "Tokens",
                "min_value": 0,
                "max_value": None,
                "readonly": False,
                "readonly_note": None,
                "readonly_endpoint": None,
            })
        for tariff in b["tariffs"]:
            unit, min_val, max_val = _tariff_unit_and_bounds(tariff)
            is_audited_protrade = (tariff.program_slug or "").strip().lower() == "protrade"
            rows.append({
                "kind": "tariff",
                "id": int(tariff.id),
                "field_name": f"tariff_{int(tariff.id)}",
                "label": humanise_action_name(tariff.action_name),
                "current_value": int(tariff.base_token_cost if tariff.base_token_cost is not None else 0),
                "unit": unit,
                "min_value": min_val,
                "max_value": max_val,
                "readonly": is_audited_protrade,
                "readonly_note": "Managed via audited ProTrade Pricing" if is_audited_protrade else None,
                "readonly_endpoint": "mechanic_bp.protrade_pricing" if is_audited_protrade else None,
            })
        b["rows"] = rows
        b["has_editable_rows"] = any(not r["readonly"] for r in rows)
        ordered[k] = b
    return ordered


def save_programme_workspace(selected_key: str, form_data, session) -> Tuple[bool, str, str]:
    """Validate and atomically save ONLY the selected programme's tariff & bonus settings.

    Returns ``(ok, category, message)``. Never modifies unrelated programmes, retired PM keys,
    or audited ProTrade pricing rows.
    """
    workspaces = discover_tariff_workspaces(session)
    workspace = workspaces.get(selected_key)
    if workspace is None:
        return False, "danger", "Selected programme workspace was not found."

    bonus_by_id = {int(b.id): b for b in workspace["bonuses"]}
    tariff_by_id = {
        int(t.id): t
        for t in workspace["tariffs"]
        if (t.program_slug or "").strip().lower() != "protrade"
        and not ((t.program_slug or "").strip().lower() == "billing" and t.action_name in PM_RETIRED_TARIFF_ACTIONS)
    }

    pending_bonuses: List[Tuple[SignupBonus, int]] = []
    pending_tariffs: List[Tuple[TokenTariff, int]] = []

    for row in workspace["rows"]:
        if row["readonly"]:
            continue
        field = row["field_name"]
        if field not in form_data:
            continue
        raw_val = (form_data.get(field) or "").strip()
        try:
            parsed = int(raw_val)
        except (TypeError, ValueError):
            return False, "danger", f"{row['label']} must be a whole number."

        min_val = row["min_value"]
        max_val = row["max_value"]
        if parsed < min_val:
            if row["kind"] == "tariff" and row["label"].lower().startswith("minimum token top-up"):
                return False, "danger", "Minimum token top-up must be at least 1 token."
            if row["kind"] == "tariff" and row["label"].lower().startswith("commercial qualifying client"):
                return False, "danger", "Commercial qualifying client count must be at least 2."
            return False, "danger", f"{row['label']} must be at least {min_val}."
        if max_val is not None and parsed > max_val:
            if row["unit"] == "%":
                return False, "danger", f"{row['label']} must be between {min_val}% and {max_val}%."
            return False, "danger", f"{row['label']} must be between {min_val} and {max_val}."

        if row["kind"] == "bonus":
            bonus_obj = bonus_by_id.get(row["id"])
            if bonus_obj is not None:
                pending_bonuses.append((bonus_obj, parsed))
        elif row["kind"] == "tariff":
            tariff_obj = tariff_by_id.get(row["id"])
            if tariff_obj is not None:
                pending_tariffs.append((tariff_obj, parsed))

    if not pending_bonuses and not pending_tariffs:
        return True, "info", f"No editable settings submitted for {workspace['label']}."

    for bonus_obj, new_val in pending_bonuses:
        bonus_obj.bonus_tokens = new_val
    for tariff_obj, new_val in pending_tariffs:
        tariff_obj.base_token_cost = new_val

    session.commit()
    return True, "success", f"{workspace['label']} settings saved."
