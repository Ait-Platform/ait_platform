"""Read-only schema availability and fixed RCM SQL namespace."""
from sqlalchemy import text
from app.extensions import db

SUBJECT_ID=46
SUBJECT='retire'
SCHEMA='public'
TABLES=('retirement_registration_order','retirement_home_wallet','retirement_home_credit')


def sql(statement):
    return text(statement.replace('{schema}',SCHEMA))


def ready():
    return all(db.session.scalar(sql('SELECT to_regclass(:name) IS NOT NULL'),
        {'name':SCHEMA+'.'+table}) for table in TABLES)
