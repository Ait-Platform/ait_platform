"""PREPARED ONLY: nullable home contact fields; no backfill or financial changes."""
from alembic import op
import sqlalchemy as sa

revision='rcm_home_profile_009'
down_revision='rcm_home_name_unique_008'
branch_labels=None
depends_on=None

DDL="""
ALTER TABLE public.retirement_organisation
 ADD COLUMN address text,
 ADD COLUMN contact_person varchar(200),
 ADD COLUMN telephone varchar(50),
 ADD COLUMN email varchar(254);
"""


def upgrade():
    if not op.get_context().config.attributes.get('rcm_home_profile_approved'):
        raise RuntimeError('009 is prepared only. Verified identity, backup, SQL review and separate approval required.')
    bind=op.get_bind()
    if bind.dialect.name!='postgresql':raise RuntimeError('PostgreSQL required')
    inspector=sa.inspect(bind)
    columns={column['name'] for column in inspector.get_columns('retirement_organisation',schema='public')}
    if not {'id','name','owner_user_id','home_country_code'}<=columns:
        raise RuntimeError('Approved RCM home prerequisites missing; no changes made')
    if columns & {'address','contact_person','telephone','email'}:
        raise RuntimeError('Unexpected existing/partial home profile fields. Review before approval; never overwrite.')
    op.execute(sa.text(DDL))


def downgrade():
    raise RuntimeError('Forward-only: preserve captured home contact details')
