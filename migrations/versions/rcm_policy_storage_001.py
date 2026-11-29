"""Retain complete RCM pricing policy/history in the existing settings store.

No setting values, keys, defaults, constraints or commercial parameters change.
"""
from alembic import op
import sqlalchemy as sa

revision='rcm_policy_storage_001'
down_revision='e510e680be6d'
branch_labels=None
depends_on=None
TABLE_SCHEMA='public'


def upgrade():
    context=op.get_context()
    config=getattr(context,'config',None)
    approved=context.opts.get('rcm_policy_storage_approved') is True or (
        config is not None and config.attributes.get('rcm_policy_storage_approved') is True)
    if not approved:
        raise RuntimeError('RCM policy storage requires explicit migration authorisation')
    bind=op.get_bind()
    if bind.dialect.name!='postgresql' or context.as_sql:
        raise RuntimeError('Run online on verified PostgreSQL in one guarded transaction')
    op.execute("SET LOCAL lock_timeout='5s'")
    op.execute("SET LOCAL statement_timeout='30s'")
    table=TABLE_SCHEMA+'.system_settings'
    column=bind.execute(sa.text("""SELECT format_type(a.atttypid,a.atttypmod) AS type,a.attnotnull
        FROM pg_attribute a JOIN pg_class c ON c.oid=a.attrelid
        WHERE a.attrelid=to_regclass(:table) AND a.attname='value'
        AND NOT a.attisdropped AND c.relkind='r'"""),{'table':table}).mappings().one_or_none()
    if not column or column['type'] not in ('character varying(255)','text') or not column['attnotnull']:
        raise RuntimeError('Unexpected settings storage schema; stop for review')
    if column['type']!='text':
        op.alter_column('system_settings','value',schema=TABLE_SCHEMA,
            existing_type=sa.String(255),type_=sa.Text(),existing_nullable=False)
    # No downgrade to varchar: future policies/history legitimately exceed 255.


def downgrade():
    raise RuntimeError('Forward-only: narrowing would risk loss of settings and pricing history')
