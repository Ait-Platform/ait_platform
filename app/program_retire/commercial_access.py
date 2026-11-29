"""Verified home commercial eligibility; never inferred from user payment access."""
from sqlalchemy.exc import SQLAlchemyError
from app.extensions import db


def joining_available():
    from .payment_storage import ready, sql
    try:
        if not ready():return False
        return bool(db.session.scalar(sql("""SELECT EXISTS(
            SELECT 1 FROM {schema}.retirement_home_wallet w
            JOIN {schema}.retirement_registration_order o ON o.reference=w.activation_reference AND o.organisation_id=w.organisation_id
            JOIN {schema}.retirement_home_credit c ON c.reference=o.reference AND c.organisation_id=w.organisation_id
            WHERE o.status='paid' AND o.paid_at IS NOT NULL AND w.accepts_members
                AND c.tokens=o.tokens AND c.amount_cents=o.amount_cents AND c.currency=o.settlement_currency)""")))
    except SQLAlchemyError:
        db.session.rollback()
        return False
