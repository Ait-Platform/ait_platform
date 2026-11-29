# app/utils/pricing.py
from sqlalchemy import text
from app.extensions import db
from flask import current_app
from decimal import Decimal
from typing import Optional, Union
from datetime import datetime
from sqlalchemy import and_, or_, func

from app.models.auth import AuthSubject, AuthPricing



DEFAULT_CURRENCY = "ZAR"

def get_currency() -> str:
    return (current_app.config.get("PAYSTACK_CURRENCY") or DEFAULT_CURRENCY).upper()


# Change this to your real table name:
TABLE = "subject_pricing"


def _resolve_subject_id(subject) -> Optional[int]:

    if isinstance(subject, int):
        return subject
    if isinstance(subject, str):
        slug = subject.strip().lower()
        row = (db.session.query(AuthSubject.id)
               .filter(func.lower(func.coalesce(AuthSubject.slug, AuthSubject.name)) == slug)
               .first())
        return row[0] if row else None
    if hasattr(subject, "id"):
        return int(getattr(subject, "id"))
    if hasattr(subject, "slug") and getattr(subject, "slug"):
        return _resolve_subject_id(getattr(subject, "slug"))
    if hasattr(subject, "name") and getattr(subject, "name"):
        return _resolve_subject_id(getattr(subject, "name"))
    return None

def format_currency(amount: Decimal, currency: str = "ZAR") -> str:
    return f"{currency} {amount:.2f}"


def _plan_row(subject_slug: str, role: str, plan: str):
    from app.payments.country_prices import subject_country_quote, PricingError
    if plan != 'enrollment':
        # Separate products require an explicit authoritative product mapping.
        return None
    try:
        quote = subject_country_quote(subject_slug)
    except PricingError:
        return None
    return dict(currency=quote['local_currency'], amount_cents=quote['local_amount_cents'])


def get_subject_plan(subject_slug: str, role: str, plan: str = "enrollment"):
    row = _plan_row(subject_slug, role, plan)
    if not row:
        return None
    amount_major = (Decimal(row["amount_cents"] or 0) / Decimal(100)).quantize(Decimal("0.01"))
    return {"currency": row["currency"], "amount": amount_major}

def get_subject_price(subject_slug: str, role: str, plan: str = "enrollment", currency: str | None = None):
    # convenience wrapper if you need just the Decimal
    res = get_subject_plan(subject_slug, role, plan)
    return res and res["amount"]

# app/utils/pricing.py
from decimal import Decimal

MIN_BY_CCY = {"ZAR": Decimal("20.00"), "USD": Decimal("2.00")}
def clamp_min(amount: Decimal, currency: str) -> Decimal:
    from app.payments.country_prices import validate_transaction
    validate_transaction(int(amount * 100), currency)
    return amount
