"""Reusable programme pricing architecture (activated exclusively for Property Management).

Design principles:
- Central Admin-configurable tariffs stored in existing ``universal_token_tariff``
  and ``universal_signup_bonus`` tables (zero database migrations).
- Exact ``Decimal`` arithmetic throughout — never rounds fractional tariffs such as 37.50
  or 112.50, with deterministic cent-level residual allocation where odd discount
  percentages apply.
- Approved Commercial Growth Incentive policy (Franchise-gated):
    * Basic & Comprehensive remain the underlying per-client service tariffs.
    * Ordinary PM users pay 100% of their combined applicable Basic & Comprehensive
      tariffs irrespective of client count.
    * Qualifying Franchisees (active Franchise registration applicable to Property
      Management AND at least ``commercial_qualifying_clients`` registered independent
      clients, default 3) receive ``commercial_discount_pct`` (default 50%) across
      their entire combined monthly tariff, including the first client.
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
ONE_CENT = Decimal("0.01")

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
    complimentary_tokens: int
    complimentary_tokens_configured: bool
    basic_monthly_tokens: Decimal
    comprehensive_monthly_tokens: Decimal
    commercial_qualifying_clients: int
    commercial_discount_pct: int
    minimum_topup_tokens: int

    @property
    def basic_complimentary_tokens(self) -> int:
        """Read-only alias to the single global complimentary registration allocation."""
        return self.complimentary_tokens

    @property
    def commercial_discount_rate(self) -> Decimal:
        return Decimal(self.commercial_discount_pct) / Decimal(100)

    def standard_monthly_for(self, uses_comprehensive_feature: bool) -> Decimal:
        return q2(self.comprehensive_monthly_tokens if uses_comprehensive_feature else self.basic_monthly_tokens)

    def allocate_commercial_charges(
        self,
        standard_items: List[Tuple[str, Decimal]],
        *,
        qualifies_for_commercial: bool,
    ) -> dict:
        """Compute exact Decimal totals and per-client allocations under the Commercial Growth Incentive.

        Guarantees that ``sum(client.ait_charge) == total_ait_charge`` and
        ``sum(client.discount_amount) == total_discount_amount`` to the exact cent,
        including for odd discount percentages (e.g. 33%, 17%).
        """
        normalized: List[Tuple[str, Decimal]] = [(str(k), q2(amt)) for k, amt in standard_items]
        combined_standard = q2(sum((amt for _, amt in normalized), Decimal("0.00")))

        if not qualifies_for_commercial or self.commercial_discount_pct <= 0 or not normalized:
            per_client: Dict[str, dict] = {}
            for key, std in normalized:
                per_client[key] = {
                    "standard_tariff": std,
                    "discount_pct": 0,
                    "discount_amount": Decimal("0.00"),
                    "ait_charge": std,
                    "potential_franchisee_margin": Decimal("0.00"),
                }
            return {
                "qualifies_for_commercial": bool(qualifies_for_commercial),
                "discount_pct": self.commercial_discount_pct if qualifies_for_commercial else 0,
                "combined_standard": combined_standard,
                "total_discount": Decimal("0.00"),
                "total_ait_charge": combined_standard,
                "total_potential_franchisee_margin": Decimal("0.00"),
                "per_client": per_client,
            }

        pct = int(self.commercial_discount_pct)
        disc_rate = Decimal(pct) / Decimal(100)
        payable_rate = Decimal(100 - pct) / Decimal(100)
        total_discount = q2(combined_standard * disc_rate)
        total_ait = q2(combined_standard - total_discount)

        # Initial per-client cent-quantised AIT charges
        raw_ait: Dict[str, Decimal] = {
            key: q2(std * payable_rate) for key, std in normalized
        }
        allocated_sum = q2(sum(raw_ait.values(), Decimal("0.00")))
        residual = q2(total_ait - allocated_sum)

        # Deterministically distribute any ±0.01 rounding residual across clients sorted by key
        if residual != Decimal("0.00") and normalized:
            step = ONE_CENT if residual > 0 else -ONE_CENT
            steps_remaining = int(abs(residual) / ONE_CENT)
            sorted_keys = sorted(k for k, _ in normalized)
            std_map = dict(normalized)
            idx = 0
            safety = 0
            while steps_remaining > 0 and safety < steps_remaining + len(sorted_keys) * 2:
                k = sorted_keys[idx % len(sorted_keys)]
                candidate = q2(raw_ait[k] + step)
                if Decimal("0.00") <= candidate <= std_map[k]:
                    raw_ait[k] = candidate
                    steps_remaining -= 1
                idx += 1
                safety += 1

        per_client = {}
        for key, std in normalized:
            ait_amt = q2(raw_ait[key])
            disc_amt = q2(std - ait_amt)
            per_client[key] = {
                "standard_tariff": std,
                "discount_pct": pct,
                "discount_amount": disc_amt,
                "ait_charge": ait_amt,
                "potential_franchisee_margin": disc_amt,
            }

        return {
            "qualifies_for_commercial": True,
            "discount_pct": pct,
            "combined_standard": combined_standard,
            "total_discount": total_discount,
            "total_ait_charge": total_ait,
            "total_potential_franchisee_margin": total_discount,
            "per_client": per_client,
        }

    def to_dict(self, currency_code: Optional[str] = None) -> dict:
        code = (currency_code or "").strip().upper() or None
        return {
            "program_slug": self.program_slug,
            "program_label": self.program_label,
            "currency_code": code,
            "currency_symbol": currency_symbol_for(code),
            "complimentary_tokens": self.complimentary_tokens,
            "complimentary_tokens_configured": self.complimentary_tokens_configured,
            "basic_complimentary_tokens": self.complimentary_tokens,
            "basic_monthly_tokens": self.basic_monthly_tokens,
            "comprehensive_monthly_tokens": self.comprehensive_monthly_tokens,
            "commercial_qualifying_clients": self.commercial_qualifying_clients,
            "commercial_discount_pct": self.commercial_discount_pct,
            "minimum_topup_tokens": self.minimum_topup_tokens,
            "basic_monthly_display": format_tokens(self.basic_monthly_tokens),
            "comprehensive_monthly_display": format_tokens(self.comprehensive_monthly_tokens),
            "basic_monthly_local": format_local_amount(self.basic_monthly_tokens, code),
            "comprehensive_monthly_local": format_local_amount(self.comprehensive_monthly_tokens, code),
            "minimum_topup_local": format_local_amount(self.minimum_topup_tokens, code),
            "one_token_local": format_local_amount(1, code),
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
    tariffs_enabled: bool = True
    default_complimentary_tokens: Optional[int] = None
    basic_monthly_key: str = "pm_basic_monthly_tokens"
    comprehensive_monthly_key: str = "pm_comprehensive_monthly_tokens"
    qualifying_clients_key: str = "pm_commercial_qualifying_clients"
    discount_pct_key: str = "pm_commercial_discount_pct"
    minimum_topup_key: str = "pm_minimum_topup_tokens"


# Active Property Management tariff settings managed in Admin -> Platform Token Tariffs.
# Retired legacy keys (registration fees, PM-specific complimentary keys, and superseded
# first-client additional-rate weighting) are hidden and ignored by active PM pricing logic;
# historical DB rows are preserved without migration. Complimentary registration tokens use
# universal_signup_bonus as the single source of truth.
PM_RETIRED_TARIFF_ACTIONS = frozenset({
    "pm_basic_registration_fee",
    "pm_comprehensive_registration_fee",
    "pm_basic_complimentary_tokens",
    "pm_comprehensive_complimentary_tokens",
    "pm_commercial_additional_rate_pct",
})

PM_CENTRAL_TIER_TARIFFS: Tuple[Tuple[str, int, str], ...] = (
    ("pm_basic_monthly_tokens", 50, "Basic monthly tariff"),
    ("pm_comprehensive_monthly_tokens", 75, "Comprehensive monthly tariff"),
    ("pm_commercial_qualifying_clients", 3, "Commercial qualifying client count"),
    ("pm_commercial_discount_pct", 50, "Commercial discount percentage"),
    ("pm_minimum_topup_tokens", 50, "Minimum token top-up"),
)

PM_TARIFF_ACTION_LABELS: Dict[str, str] = {action: label for action, _, label in PM_CENTRAL_TIER_TARIFFS}
PM_TARIFF_ACTION_ORDER: Tuple[str, ...] = tuple(action for action, _, _ in PM_CENTRAL_TIER_TARIFFS)

PT_CENTRAL_TIER_TARIFFS: Tuple[Tuple[str, int, str], ...] = (
    ("pt_basic_monthly_tokens", 50, "Basic monthly tariff"),
    ("pt_comprehensive_monthly_tokens", 75, "Comprehensive monthly tariff"),
    ("pt_commercial_qualifying_clients", 3, "Franchisee qualifying clients"),
    ("pt_commercial_discount_pct", 50, "Franchisee commercial discount"),
    ("pt_minimum_topup_tokens", 50, "Minimum token purchase"),
)

PT_TARIFF_ACTION_LABELS: Dict[str, str] = {action: label for action, _, label in PT_CENTRAL_TIER_TARIFFS}
PT_TARIFF_ACTION_ORDER: Tuple[str, ...] = tuple(action for action, _, _ in PT_CENTRAL_TIER_TARIFFS)

_REGISTRY: Dict[str, ProgrammePricingDefinition] = {}


def register_programme_pricing(definition: ProgrammePricingDefinition) -> None:
    _REGISTRY[definition.program_slug] = definition


def get_programme_pricing_definition(program_slug: str) -> Optional[ProgrammePricingDefinition]:
    return _REGISTRY.get((program_slug or "").strip().lower())


def active_programme_pricing_slugs() -> Tuple[str, ...]:
    return tuple(slug for slug, defn in _REGISTRY.items() if defn.active)


def registered_programme_pricing_slugs() -> Tuple[str, ...]:
    return tuple(slug for slug, defn in _REGISTRY.items() if defn.active or defn.tariffs_enabled)


# Register Property Management as the sole active monthly-billing programme while PT activation is OFF.
register_programme_pricing(
    ProgrammePricingDefinition(
        program_slug="billing",
        program_label="Property Management",
        comprehensive_feature_name="Utilities Management",
        basic_description="Property Management without Utilities Management.",
        comprehensive_description="Property Management including Utilities Management.",
        commercial_description="Franchise-gated Commercial Growth Incentive discount on combined client portfolios.",
        defaults=PM_CENTRAL_TIER_TARIFFS,
        active=True,
        tariffs_enabled=True,
        default_complimentary_tokens=None,
    )
)

# Register ProTrade ('mechanic') for central Admin Tariffs & public pricing (subscription activation OFF).
register_programme_pricing(
    ProgrammePricingDefinition(
        program_slug="mechanic",
        program_label="ProTrade",
        comprehensive_feature_name="Multi-trade Bill of Quantities (BOQ)",
        basic_description="ProTrade shop management, Price Lists, quotations, invoices, statements and document output.",
        comprehensive_description="All Basic functionality plus multi-trade Bill of Quantities (BOQ).",
        commercial_description="Franchise-gated Commercial Growth Incentive discount on combined independent businesses.",
        defaults=PT_CENTRAL_TIER_TARIFFS,
        active=False,
        tariffs_enabled=True,
        default_complimentary_tokens=50,
        basic_monthly_key="pt_basic_monthly_tokens",
        comprehensive_monthly_key="pt_comprehensive_monthly_tokens",
        qualifying_clients_key="pt_commercial_qualifying_clients",
        discount_pct_key="pt_commercial_discount_pct",
        minimum_topup_key="pt_minimum_topup_tokens",
    )
)


def _table_exists(name: str, session) -> bool:
    try:
        with session.begin_nested():
            return session.execute(text("SELECT to_regclass(:name)"), {"name": name}).scalar() is not None
    except Exception:
        return False


def get_global_complimentary_tokens(program_slug: str, session=None) -> Optional[int]:
    """Read complimentary registration token allocation from the single global source of truth.

    Source of truth: ``universal_signup_bonus.bonus_tokens`` for ``program_slug``.
    Never reads retired PM-specific tariff keys and never silently falls back to 100 or 50.
    Returns ``None`` when no row is configured.
    """
    slug = (program_slug or "").strip().lower()
    if not slug:
        return None
    if session is None:
        try:
            from app.extensions import db
            session = db.session
        except Exception:
            return None
    if session is None or not _table_exists("universal_signup_bonus", session):
        return None
    try:
        with session.begin_nested():
            bonus_val = session.execute(
                text("SELECT bonus_tokens FROM universal_signup_bonus WHERE program_slug = :slug LIMIT 1"),
                {"slug": slug},
            ).scalar()
        if bonus_val is not None:
            return max(0, int(bonus_val))
    except Exception:
        return None
    return None


def ensure_programme_tier_tariffs(program_slug: str, session=None) -> bool:
    """Seed missing active central three-tier tariff rows in universal_token_tariff."""
    defn = get_programme_pricing_definition(program_slug)
    if defn is None or not (defn.active or defn.tariffs_enabled):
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
    if defn.default_complimentary_tokens is not None and _table_exists("universal_signup_bonus", session):
        try:
            with session.begin_nested():
                existing_bonus = session.execute(
                    text("SELECT id FROM universal_signup_bonus WHERE program_slug = :slug LIMIT 1"),
                    {"slug": defn.program_slug},
                ).first()
                if existing_bonus is None:
                    session.execute(
                        text("""
                            INSERT INTO universal_signup_bonus (program_slug, bonus_tokens)
                            VALUES (:slug, :tokens)
                        """),
                        {"slug": defn.program_slug, "tokens": max(0, int(defn.default_complimentary_tokens))},
                    )
        except Exception:
            pass
    return True


def load_programme_tier_config(program_slug: str, session=None, *, seed: bool = False) -> TierTariffConfig:
    """Read live central three-tier pricing configuration (read-only by default).

    Monthly tariffs, commercial qualifying count/discount %, and minimum top-up come from
    ``universal_token_tariff``. Complimentary registration tokens come exclusively
    from the global ``universal_signup_bonus`` configuration.
    """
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
        except Exception:
            pass

    global_bonus = get_global_complimentary_tokens(defn.program_slug, session=session)
    complimentary_configured = global_bonus is not None
    if global_bonus is not None:
        complimentary_tokens = int(global_bonus)
    elif defn.default_complimentary_tokens is not None:
        complimentary_tokens = max(0, int(defn.default_complimentary_tokens))
    else:
        complimentary_tokens = 0

    # Clamp threshold to >= 2, percentage to [0, 100], and minimum top-up to >= 1.
    qualifying_clients = max(2, int(values[defn.qualifying_clients_key]))
    discount_pct = min(100, max(0, int(values[defn.discount_pct_key])))
    min_topup = max(1, int(values[defn.minimum_topup_key]))
    return TierTariffConfig(
        program_slug=defn.program_slug,
        program_label=defn.program_label,
        complimentary_tokens=complimentary_tokens,
        complimentary_tokens_configured=complimentary_configured,
        basic_monthly_tokens=q2(values[defn.basic_monthly_key]),
        comprehensive_monthly_tokens=q2(values[defn.comprehensive_monthly_key]),
        commercial_qualifying_clients=qualifying_clients,
        commercial_discount_pct=discount_pct,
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
    - Reads the single global complimentary allocation from ``universal_signup_bonus``
      (never hardcoded 50, never silent fallback to 100, never retired PM-specific keys).
    - Locks the user's global wallet row (and advisory-locks per user+programme) to prevent races.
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
    else:
        configured = get_global_complimentary_tokens(slug, session=session)
        if configured is not None:
            tokens = max(0, int(configured))
        elif defn is not None and defn.default_complimentary_tokens is not None:
            tokens = max(0, int(defn.default_complimentary_tokens))
        else:
            tokens = 0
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
