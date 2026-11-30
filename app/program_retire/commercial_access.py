"""Verified home commercial eligibility; never inferred from user payment access."""
from sqlalchemy.exc import SQLAlchemyError
from app.extensions import db


def joining_available():
    from .home_access import commercial_homes
    try:return bool(commercial_homes(accepting=True))
    except SQLAlchemyError:
        db.session.rollback()
        return False
