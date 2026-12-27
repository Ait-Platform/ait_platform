"""Expanded municipal agreement capture. PREPARED ONLY: execution requires approval."""
from alembic import op
import sqlalchemy as sa
from sqlalchemy.dialects import postgresql as pg
revision='pm_arrangement_capture_002'
down_revision='pm_muni_manager_unique_001'
branch_labels=None
depends_on=None


def upgrade():
    context=op.get_context()
    if not getattr(context,'config',None) or context.config.attributes.get('pm_arrangement_capture_approved') is not True:
        raise RuntimeError('Arrangement capture migration requires an explicitly approved Alembic context')
    if op.get_bind().dialect.name!='postgresql':raise RuntimeError('PostgreSQL required')
    op.execute("SET LOCAL lock_timeout = '10s'")
    op.add_column('bil_municipal_arrangement',sa.Column('capture_terms',pg.JSONB(),nullable=False,server_default=sa.text("'{}'::jsonb")))
    op.create_check_constraint('ck_muni_arrangement_capture','bil_municipal_arrangement',
        "jsonb_typeof(capture_terms)='object' AND (capture_terms='{}'::jsonb OR COALESCE(capture_terms->'schema_version'='1'::jsonb,false))")
    op.drop_constraint('ck_muni_arrangement_amounts','bil_municipal_arrangement',type_='check')
    op.create_check_constraint('ck_muni_arrangement_amounts','bil_municipal_arrangement',
        "original_amount>0 AND instalment_amount>0 AND instalments BETWEEN 1 AND 600 "
        "AND original_amount>instalment_amount*(instalments-1) "
        "AND (COALESCE(capture_terms->'schema_version'='1'::jsonb,false) OR original_amount<=instalment_amount*instalments)")


def downgrade():raise RuntimeError('Forward-only: preserve agreement terms, payments and audit history.')
