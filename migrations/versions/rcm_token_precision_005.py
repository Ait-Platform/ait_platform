"""Allow exact local-price token entitlements; no repricing or credit changes.

Separate production approval required. Published 003/004 remain immutable.
"""
from alembic import op
import sqlalchemy as sa

revision='rcm_token_precision_005'
down_revision=('rcm_commercial_payment_003','rcm_owner_cardinality_004')
branch_labels=None
depends_on=None
SCHEMA='public'


def upgrade():
    context=op.get_context()
    config=getattr(context,'config',None)
    if not (context.opts.get('rcm_token_precision_approved') is True or
            config is not None and config.attributes.get('rcm_token_precision_approved') is True):
        raise RuntimeError('RCM token precision requires explicit migration authorisation')
    bind=op.get_bind()
    if context.as_sql or bind.dialect.name!='postgresql':
        raise RuntimeError('Use a guarded online PostgreSQL transaction')
    bind.execute(sa.text("SET LOCAL lock_timeout='5s'"))
    bind.execute(sa.text("SET LOCAL statement_timeout='30s'"))
    quote=bind.dialect.identifier_preparer.quote
    schema=quote(SCHEMA)
    order=schema+'.retirement_registration_order'
    credit=schema+'.retirement_home_credit'
    # Refuse unexpected dependencies. Drop/recreate only the already validated
    # credit-terms FK, with its exact definition and original constraint name.
    refs=bind.execute(sa.text("""SELECT c.conname,pg_get_constraintdef(c.oid) AS definition,
        c.conrelid=CAST(:credit AS regclass) AS expected_table,
        ARRAY(SELECT a.attname FROM unnest(c.conkey) WITH ORDINALITY k(attnum,n)
          JOIN pg_attribute a ON a.attrelid=c.conrelid AND a.attnum=k.attnum ORDER BY k.n) AS columns,
        c.convalidated
        FROM pg_constraint c WHERE c.contype='f' AND c.confrelid=CAST(:orders AS regclass)
        AND EXISTS(SELECT 1 FROM unnest(c.confkey) k(attnum) JOIN pg_attribute a
          ON a.attrelid=c.confrelid AND a.attnum=k.attnum WHERE a.attname='tokens')"""),
        {'orders':SCHEMA+'.retirement_registration_order','credit':SCHEMA+'.retirement_home_credit'}).mappings().all()
    if len(refs)!=1 or not refs[0]['expected_table'] or not refs[0]['convalidated'] or list(refs[0]['columns'])!=['reference','organisation_id','tokens','amount_cents','currency']:
        raise RuntimeError('Unexpected token foreign-key dependencies; preserve and review')
    for table in ('retirement_registration_order','retirement_home_credit'):
        typename=bind.scalar(sa.text("""SELECT format_type(a.atttypid,a.atttypmod)
            FROM pg_attribute a WHERE a.attrelid=to_regclass(:table) AND a.attname='tokens' AND NOT a.attisdropped"""),{'table':SCHEMA+'.'+table})
        if typename!='integer':raise RuntimeError('Unexpected token schema; do not replay this migration')
    fk=refs[0]
    bind.execute(sa.text('ALTER TABLE '+credit+' DROP CONSTRAINT '+quote(fk['conname'])))
    for table in (order,credit):
        bind.execute(sa.text('ALTER TABLE '+table+' ALTER COLUMN tokens TYPE numeric(20,2) USING tokens::numeric(20,2)'))
    bind.execute(sa.text('ALTER TABLE '+credit+' ADD CONSTRAINT '+quote(fk['conname'])+' '+fk['definition']))


def downgrade():
    raise RuntimeError('Forward-only: preserve fractional entitlements and financial history')
