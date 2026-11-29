# app/payments/quote.py
from datetime import datetime
from flask import current_app
from app.extensions import db
from app.models.auth import UserEnrollment
from app.payments.pricing import get_parity_anchor_cents, price_cents_for, price_for_country
from decimal import Decimal
from sqlalchemy import text
from decimal import Decimal, ROUND_HALF_UP

def detect_country(request) -> str:
    cc = (request.headers.get("CF-IPCountry") or "").strip().upper()
    if len(cc) == 2:
        return cc
    return (request.form.get("country") or "ZA").strip().upper()

def lock_enrollment_quote(enrollment_id: int, subject_slug: str, request, price_version="2025-11"):
    country = detect_country(request)
    currency = "ZAR"
    from app.payments.country_prices import get_country_price
    from app.payments.pricing import subject_id_for
    quote = get_country_price(subject_id_for(subject_slug), country)
    amount_cents = quote['zar_amount_cents']
    price_version = quote['price_version']

    ue = UserEnrollment.query.get(enrollment_id)
    if not ue:
        return

    ue.country_code = country
    ue.quoted_currency = currency
    ue.quoted_amount_cents = amount_cents
    ue.price_version = price_version
    ue.price_locked_at = datetime.utcnow()
    db.session.commit()

def fx_for_country_code(code: str) -> Decimal | None:
    """
    Returns fx_to_zar if available.
    Returns None if:
      - row missing
      - fx_to_zar NULL or <= 0
      - table errors
    """
    try:
        row = db.session.execute(
            text("""
                SELECT fx_to_zar
                FROM ref_country_currency
                WHERE alpha2 = :cc AND is_active = 1
                LIMIT 1
            """),
            {"cc": code},
        ).first()
    except Exception as exc:
        current_app.logger.warning(
            "fx_for_country_code error for %s: %s", code, exc
        )
        return None

    if not row or row.fx_to_zar is None:
        return None

    fx = Decimal(str(row.fx_to_zar))
    return fx if fx > 0 else None



DISCOUNT_RATE = Decimal("0.10")  # 10% off on ZAR anchor


def build_amount_quote(subject, country_code: str, discounted: bool) -> dict:
    """Current exact country price, retaining the existing explicit discount rule."""
    from app.payments.country_prices import get_country_price, validate_transaction, PricingError
    from app.payments.pricing import subject_id_for
    from flask import abort
    try:
        row = get_country_price(subject_id_for(subject) if isinstance(subject, str) else subject, country_code)
        factor = Decimal("0.90") if discounted else Decimal(1)
        local = int((Decimal(row['local_amount_cents']) * factor).quantize(Decimal(1), rounding=ROUND_HALF_UP))
        zar = int((Decimal(row['zar_amount_cents']) * factor).quantize(Decimal(1), rounding=ROUND_HALF_UP))
        validate_transaction(zar, 'ZAR')
    except PricingError as exc:
        abort(409, description=str(exc))
    return dict(anchor_zar_cents=row['zar_amount_cents'], final_zar_cents=zar,
        final_zar_str=f"{Decimal(zar)/100:.2f}", local_cents=local,
        local_currency=row['local_currency'], is_discount=bool(discounted),
        price_id=row['id'], price_version=row['price_version'], country_code=row['country_code'])
