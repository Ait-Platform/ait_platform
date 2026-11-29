from app.extensions import db
from app.models.payment import SubjectCountryPrice


def get_quote_for_subject_country(subject_id, country_code, price_id=None):
    from app.payments.country_prices import get_country_price, PricingError
    try:
        row = get_country_price(subject_id, country_code)
    except PricingError:
        return None
    if price_id and int(price_id) != row['id']:
        return None
    return SubjectCountryPrice.query.filter_by(id=row['id'], is_active=True).one_or_none()
