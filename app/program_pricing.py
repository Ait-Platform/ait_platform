"""Reusable three-tier programme pricing architecture (activated exclusively for Property Management).

Design principles:
- Central Admin-configurable tariffs stored in existing ``universal_token_tariff``
  and ``universal_signup_bonus`` tables (zero database migrations).
- Exact ``Decimal`` arithmetic throughout — never rounds fractional tariffs such as 37.50.
- Any AIT programme may register a ``ProgrammePricingDefinition`` specifying its own
  functional dividing line between Basic and Comprehensive; currently registered and
  activated exclusively for Property Management (``billing``).
- Never alters ProTrade pricing, BOQ functionality, Franchise functionality, or RCM.
"""
from __future__ import annotations

from dataclasses import dataclass
from decimal import Decimal
from typing import Callable, Dict, Iterable, List, Optional, Tuple

from sqlalchemy import text


TWO_PLACES = Decimal("0.01")

CURRENCY_SYMBOLS: Dict[str, str] = {
    "ZAR": "R",
    "GBP": "£",
    "INR": "₹",
    "USD": "$",
    "EUR": "€",
    "NGN": "₦",
    "GHS": "₵",
    "KES": "KSh ",
    "RWF": "FRw ",
    "AUD": "A$",
    "CAD": "C$",
    "NZD": "NZ$",
    "BWP": "P",
    "NAD": "N$",
    "ZMW": "ZK",
}


def q2(value) -> Decimal:
    """Normalise a Decimal/int/str token quantity to exact 2 decimal places without rounding loss."""
    return Decimal(str(value)).quantize(TWO_PLACES)


def format_tokens(value) -> str:
    """Format exact token quantity cleanly (e.g. '50', '75', '37.50', '87.50')."""
    d = q2(value)
    if d == d.to_integral_value():
        return str(int(d))
    return f"{d:.2f}"


def currency_symbol_for(currency_code: Optional[str]) -> str:
    """Return display symbol/prefix for an ISO currency code (never defaults to ZAR)."""
    code = (currency_code or "").strip().upper()
    if not code:
        return ""
    return CURRENCY_SYMBOLS.get(code, f"{code} ")


def format_local_amount(value, currency_code: Optional[str]) -> str:
    """Format a PM tariff in exact 1:1 local currency without FX conversion or rounding.

    Examples: (50, 'ZAR') -> 'R50', (50, 'GBP') -> '£50', (50, 'INR') -> '₹50',
    (37.50, 'GBP') -> '£37.50', (50, None) -> '50 local currency units'.
    """
    num = format_tokens(value)
    code = (currency_code or "").strip().upper()
    if not code:
        return f"{num} local currency units"
    return f"{currency_symbol_for(code)}{num}"


@dataclass(frozen=True)
class TierTariffConfig:
    program_slug: str
    program_label: str
    basic_registration_fee: Decimal
    comprehensive_registration_fee: Decimal
    basic_complimentary_tokens: int
    comprehensive_complimentary_tokens: int
    basic_monthly_tokens: Decimal
    comprehensive_monthly_tokens: Decimal
    commercial_additional_rate_pct: int
    minimum_topup_tokens: int

    @property
    def additional_multiplier(self) -> Decimal:
        return Decimal(self.commercial_additional_rate_pct) / Decimal(100)

    def standard_monthly_for(self, uses_comprehensive_feature: bool) -> Decimal:
        return q2(self.comprehensive_monthly_tokens if uses_comprehensive_feature else self.basic_monthly_tokens)

    def weighted_monthly_for(self, uses_comprehensive_feature: bool, *, is_first_client: bool) -> Tuple[Decimal, Decimal, Decimal]:
        """Return (standard_tariff, ait_charge, retained_portion) as exact Decimals."""
        standard = self.standard_monthly_for(uses_comprehensive_feature)
        if is_first_client:
            return standard, standard, Decimal("0.00")
        ait_charge = q2(standard * self.additional_multiplier)
        retained = q2(standard - ait_charge)
        return standard, ait_charge, retained

    def to_dict(self, currency_code: Optional[str] = None) -> dict:
        code = (currency_code or "").strip().upper() or None
        add_basic = q2(self.basic_monthly_tokens * self.additional_multiplier)
        add_comp = q2(self.comprehensive_monthly_tokens * self.additional_multiplier)
        return {
            "program_slug": self.program_slug,
            "program_label": self.program_label,
            "currency_code": code,
            "currency_symbol": currency_symbol_for(code),
            "basic_registration_fee": self.basic_registration_fee,
            "comprehensive_registration_fee": self.comprehensive_registration_fee,
            "basic_complimentary_tokens": self.basic_complimentary_tokens,
            "comprehensive_complimentary_tokens": self.comprehensive_complimentary_tokens,
            "basic_monthly_tokens": self.basic_monthly_tokens,
            "comprehensive_monthly_tokens": self.comprehensive_monthly_tokens,
            "commercial_additional_rate_pct": self.commercial_additional_rate_pct,
            "minimum_topup_tokens": self.minimum_topup_tokens,
            "additional_basic_monthly_tokens": add_basic,
            "additional_comprehensive_monthly_tokens": add_comp,
            "additional_basic_retained_tokens": q2(self.basic_monthly_tokens - add_basic),
            "additional_comprehensive_retained_tokens": q2(self.comprehensive_monthly_tokens - add_comp),
            "basic_monthly_display": format_tokens(self.basic_monthly_tokens),
            "comprehensive_monthly_display": format_tokens(self.comprehensive_monthly_tokens),
            "additional_basic_display": format_tokens(add_basic),
            "additional_comprehensive_display": format_tokens(add_comp),
            "basic_registration_display": format_tokens(self.basic_registration_fee),
            "comprehensive_registration_display": format_tokens(self.comprehensive_registration_fee),
            "basic_monthly_local": format_local_amount(self.basic_monthly_tokens, code),
            "comprehensive_monthly_local": format_local_amount(self.comprehensive_monthly_tokens, code),
            "additional_basic_local": format_local_amount(add_basic, code),
            "additional_comprehensive_local": format_local_amount(add_comp, code),
            "basic_registration_local": format_local_amount(self.basic_registration_fee, code),
            "comprehensive_registration_local": format_local_amount(self.comprehensive_registration_fee, code),
            "minimum_topup_local": format_local_amount(self.minimum_topup_tokens, code),
        }


@dataclass(frozen=True)
class ProgrammePricingDefinition:
    """Extensible per-programme pricing definition."""
    program_slug: str
    program_label: str
    comprehensive_feature_name: str
    basic_description: str
    comprehensive_description: str
    commercial_description: str
    defaults: Tuple[Tuple[str, int, str], ...]
    active: bool = True


PM_CENTRAL_TIER_TARIFFS: Tuple[Tuple[str, int, str], ...] = (
    ("pm_basic_registration_fee", 50, "Basic once-off registration (local units)"),
    ("pm_comprehensive_registration_fee", 75, "Comprehensive once-off registration (local units)"),
    ("pm_basic_complimentary_tokens", 50, "Basic complimentary registration tokens"),
    ("pm_comprehensive_complimentary_tokens", 75, "Comprehensive complimentary registration tokens"),
    ("pm_basic_monthly_tokens", 50, "Basic monthly tariff (tokens)"),
    ("pm_comprehensive_monthly_tokens", 75, "Comprehensive monthly tariff (tokens)"),
    ("pm_commercial_additional_rate_pct", 50, "Commercial additional-client rate (% of standard tariff)"),
    ("pm_minimum_topup_tokens", 50, "Minimum wallet top-up (tokens)"),
)

PM_TARIFF_ACTION_LABELS: Dict[str, str] = {action: label for action, _, label in PM_CENTRAL_TIER_TARIFFS}
PM_TARIFF_ACTION_ORDER: Tuple[str, ...] = tuple(action for action, _, _ in PM_CENTRAL_TIER_TARIFFS)

_REGISTRY: Dict[str, ProgrammePricingDefinition] = {}


def register_programme_pricing(definition: ProgrammePricingDefinition) -> None:
    _REGISTRY[definition.program_slug] = definition


def get_programme_pricing_definition(program_slug: str) -> Optional[ProgrammePricingDefinition]:
    return _REGISTRY.get((program_slug or "").strip().lower())


def active_programme_pricing_slugs() -> Tuple[str, ...]:
    return tuple(slug for slug, defn in _REGISTRY.items() if defn.active)


# Register Property Management as the sole active programme under the new three-tier model.
register_programme_pricing(
    ProgrammePricingDefinition(
        program_slug="billing",
        program_label="Property Management",
        comprehensive_feature_name="Utilities Management",
        basic_description="Property Management without Utilities Management.",
        comprehensive_description="Property Management including Utilities Management.",
        commercial_description="Weighted pricing for multiple independent client portfolios.",
        defaults=PM_CENTRAL_TIER_TARIFFS,
        active=True,
    )
)


def _table_exists(name: str, session) -> bool:
    try:
        with session.begin_nested():
            return session.execute(text("SELECT to_regclass(:name)"), {"name": name}).scalar() is not None
    except Exception:
        return False


def ensure_programme_tier_tariffs(program_slug: str, session=None) -> bool:
    """Seed missing central three-tier tariff rows in universal_token_tariff & universal_signup_bonus."""
    defn = get_programme_pricing_definition(program_slug)
    if defn is None or not defn.active:
        return False
    if session is None:
        from app.extensions import db
        session = db.session
    if not _table_exists("universal_token_tariff", session):
        return False
    for action_name, default_val, _ in defn.defaults:
        session.execute(
            text("""
                INSERT INTO universal_token_tariff (program_slug, action_name, base_token_cost)
                VALUES (:slug, :action, :cost)
                ON CONFLICT (program_slug, action_name) DO NOTHING
            """),
            {"slug": defn.program_slug, "action": action_name, "cost": int(default_val)},
        )
    if _table_exists("universal_signup_bonus", session):
        default_bonus = next(
            (val for act, val, _ in defn.defaults if act.endswith("_basic_complimentary_tokens")),
            50,
        )
        session.execute(
            text("""
                INSERT INTO universal_signup_bonus (program_slug, bonus_tokens)
                VALUES (:slug, :bonus)
                ON CONFLICT (program_slug) DO NOTHING
            """),
            {"slug": defn.program_slug, "bonus": int(default_bonus)},
        )
    return True


def load_programme_tier_config(program_slug: str, session=None, *, seed: bool = False) -> TierTariffConfig:
    """Read live central three-tier pricing configuration from universal_token_tariff (read-only by default)."""
    defn = get_programme_pricing_definition(program_slug)
    if defn is None:
        raise ValueError(f"Unsupported programme pricing slug: {program_slug}")
    values = {action: int(default_val) for action, default_val, _ in defn.defaults}
    if session is None:
        try:
            from app.extensions import db
            session = db.session
        except Exception:
            session = None
    found_actions = set()
    if session is not None and _table_exists("universal_token_tariff", session):
        if seed:
            try:
                with session.begin_nested():
                    ensure_programme_tier_tariffs(defn.program_slug, session=session)
            except Exception:
                pass
        try:
            with session.begin_nested():
                rows = session.execute(
                    text("""
                        SELECT action_name, base_token_cost
                        FROM universal_token_tariff
                        WHERE program_slug = :slug AND action_name = ANY(:actions)
                    """),
                    {"slug": defn.program_slug, "actions": [a for a, _, _ in defn.defaults]},
                ).mappings().all()
            for row in rows:
                if row["base_token_cost"] is not None:
                    values[row["action_name"]] = max(0, int(row["base_token_cost"]))
                    found_actions.add(row["action_name"])
        except Exception:
            pass

    if (
        session is not None
        and "pm_basic_complimentary_tokens" not in found_actions
        and _table_exists("universal_signup_bonus", session)
    ):
        try:
            with session.begin_nested():
                bonus_val = session.execute(
                    text("SELECT bonus_tokens FROM universal_signup_bonus WHERE program_slug = :slug LIMIT 1"),
                    {"slug": defn.program_slug},
                ).scalar()
            if bonus_val is not None:
                values["pm_basic_complimentary_tokens"] = max(0, int(bonus_val))
        except Exception:
            pass

    # Clamp percentage to [0, 100] and minimum top-up to at least 1.
    rate_pct = min(100, max(0, int(values["pm_commercial_additional_rate_pct"])))
    min_topup = max(1, int(values["pm_minimum_topup_tokens"]))
    return TierTariffConfig(
        program_slug=defn.program_slug,
        program_label=defn.program_label,
        basic_registration_fee=q2(values["pm_basic_registration_fee"]),
        comprehensive_registration_fee=q2(values["pm_comprehensive_registration_fee"]),
        basic_complimentary_tokens=int(values["pm_basic_complimentary_tokens"]),
        comprehensive_complimentary_tokens=int(values["pm_comprehensive_complimentary_tokens"]),
        basic_monthly_tokens=q2(values["pm_basic_monthly_tokens"]),
        comprehensive_monthly_tokens=q2(values["pm_comprehensive_monthly_tokens"]),
        commercial_additional_rate_pct=rate_pct,
        minimum_topup_tokens=min_topup,
    )


def grant_once_registration_complimentary_tokens(
    user_id: int,
    program_slug: str,
    *,
    session=None,
    tokens_override: Optional[int] = None,
) -> Tuple[bool, int]:
    """Grant registration complimentary tokens at most once per eligible user/programme.

    Safeguards:
    - Locks the user's global wallet row (or advisory-locks per user+programme) to prevent races.
    - Never resets or reduces an existing wallet balance.
    - Checks for any prior complimentary/trial/registration token grant for this programme
      so complimentary tokens are granted strictly once per eligible registration.
    Returns (granted_now, tokens_granted).
    """
    if session is None:
        from app.extensions import db
        session = db.session
    slug = (program_slug or "").strip().lower()
    if not _table_exists("ait_token_wallet", session) or not _table_exists("ait_token_transaction", session):
        return False, 0

    defn = get_programme_pricing_definition(slug)
    if tokens_override is not None:
        tokens = max(0, int(tokens_override))
    elif defn is not None and defn.active:
        cfg = load_programme_tier_config(slug, session=session, seed=False)
        tokens = max(0, int(cfg.basic_complimentary_tokens))
    else:
        tokens = 50
    if tokens <= 0:
        return False, 0

    uid = int(user_id)
    try:
        session.execute(
            text("SELECT pg_advisory_xact_lock(hashtextextended(:k, 0))"),
            {"k": f"ait-signup-complimentary:{slug}:{uid}"},
        )
    except Exception:
        pass

    wallet = session.execute(
        text("SELECT id, balance FROM ait_token_wallet WHERE user_id = :u FOR UPDATE"),
        {"u": uid},
    ).mappings().first()

    if wallet is None:
        wallet_id = session.execute(
            text("""
                INSERT INTO ait_token_wallet (user_id, balance, created_at)
                VALUES (:u, 0, CURRENT_TIMESTAMP)
                RETURNING id
            """),
            {"u": uid},
        ).scalar_one()
    else:
        wallet_id = int(wallet["id"])

    label = defn.program_label if defn else slug.replace("_", " ").title()
    marker = f"{label} Complimentary Registration Tokens"
    prior = session.execute(
        text("""
            SELECT id FROM ait_token_transaction
            WHERE wallet_id = :wid
              AND amount > 0
              AND (
                    lower(description) LIKE :marker_like
                 OR lower(description) = 'registration trial bonus'
              )
            LIMIT 1
        """),
        {"wid": wallet_id, "marker_like": f"%{label.lower()} complimentary registration%"},
    ).first()
    if prior is not None:
        return False, 0

    session.execute(
        text("UPDATE ait_token_wallet SET balance = balance + :amt WHERE id = :wid"),
        {"amt": tokens, "wid": wallet_id},
    )
    session.execute(
        text("""
            INSERT INTO ait_token_transaction (wallet_id, amount, description, created_at)
            VALUES (:wid, :amt, :desc, CURRENT_TIMESTAMP)
        """),
        {"wid": wallet_id, "amt": tokens, "desc": f"{marker} ({tokens} Tokens)"},
    )
    return True, tokens
