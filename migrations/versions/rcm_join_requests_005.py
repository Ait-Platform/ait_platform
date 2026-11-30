"""Home/relationship requests only; no commercial, membership or role backfill."""
from alembic import op
import sqlalchemy as sa
revision='rcm_join_requests_005'
down_revision='rcm_commercial_payment_003'
depends_on=None
branch_labels=None


def upgrade():
    bind=op.get_bind()
    if bind.dialect.name!='postgresql':raise RuntimeError('PostgreSQL required')
    # Do NOT replay or reconcile the historical Stage 1-3 schema here.
    catalog=sa.inspect(bind)
    expected={'retirement_waiting_user':{'id','user_id','preferred_name','home_name_clue','discovery_consent','consent_updated_at','created_at','updated_at'},
        'retirement_organisation':{'id','owner_user_id'},
        'retirement_membership':{'id','organisation_id','user_id','status','requested_role_id','approved_role_id','requested_at','reviewed_at','reviewed_by_user_id','review_reason','association_approved_at','association_approved_by_user_id'},
        'retirement_role':{'id','code','name'},
        'retirement_association_review':{'id','organisation_id','waiting_user_id','decision','reviewed_by_user_id','reviewed_at','version'}}
    for table,columns in expected.items():
        if not catalog.has_table(table) or not columns<={c['name'] for c in catalog.get_columns(table)}:
            raise RuntimeError('RCM association foundation requires separate approved reconciliation: '+table)
    member_columns={c['name']:c for c in catalog.get_columns('retirement_membership')}
    if not member_columns['status']['nullable']:
        raise RuntimeError('RCM association-only membership requires nullable legacy status; reconcile separately')
    for table,columns in [('retirement_waiting_user',{'user_id'}),('retirement_membership',{'organisation_id','user_id'})]:
        unique=[set(c['column_names']) for c in catalog.get_unique_constraints(table)]
        unique += [set(c['column_names']) for c in catalog.get_indexes(table) if c.get('unique') and not c.get('dialect_options',{}).get('postgresql_where')]
        if columns not in unique:raise RuntimeError('RCM association uniqueness guard is missing: '+table)
    op.create_table('retirement_join_request',
        sa.Column('waiting_user_id',sa.Integer(),sa.ForeignKey('retirement_waiting_user.id'),nullable=False),
        sa.Column('organisation_id',sa.Integer(),sa.ForeignKey('retirement_organisation.id'),nullable=False),
        sa.Column('relationship_kind',sa.String(32),nullable=False),
        sa.Column('requested_at',sa.DateTime(timezone=True),nullable=False,server_default=sa.func.now()),
        sa.PrimaryKeyConstraint('waiting_user_id','organisation_id','relationship_kind'),
        sa.CheckConstraint("relationship_kind IN ('staff','resident','family_representative')",name='ck_rcm_join_relationship'))
    op.create_index('ix_rcm_join_home','retirement_join_request',['organisation_id','waiting_user_id'])


def downgrade():raise RuntimeError('Forward-only: preserve association request history.')
