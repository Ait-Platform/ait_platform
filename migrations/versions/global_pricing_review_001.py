"""Add explicit pricing products and quarterly approval records; no repricing.

Independent global branch. Requires separately authorised guarded execution.
"""
from alembic import op
import sqlalchemy as sa
revision = 'global_pricing_review_001'
down_revision = None
branch_labels = ('global_pricing_review',)
depends_on = None

def upgrade():
    context=op.get_context()
    if not (context.opts.get('global_pricing_review_approved') is True or
            context.config.attributes.get('global_pricing_review_approved') is True):
        raise RuntimeError('Global pricing review schema requires explicit authorisation')
    if context.as_sql or op.get_bind().dialect.name!='postgresql':
        raise RuntimeError('Use a guarded online PostgreSQL transaction')
    op.execute("SET LOCAL lock_timeout='5s'")
    op.execute("SET LOCAL statement_timeout='30s'")
    inspector=sa.inspect(op.get_bind())
    columns={c['name'] for c in inspector.get_columns('subject_country_price',schema='public')}
    if not {'id','subject_id','country_code','local_currency','local_amount_cents','zar_amount_cents','price_version','is_active'}.issubset(columns):
        raise RuntimeError('Country price prerequisites require review')
    if 'product_code' in columns or inspector.has_table('global_pricing_review',schema='public'):
        raise RuntimeError('Existing/partial global pricing schema requires review; preserve it')
    unique_keys=inspector.get_unique_constraints('subject_country_price',schema='public')
    if any(set(item['column_names'])=={'subject_id','country_code'} for item in unique_keys):
        raise RuntimeError('Legacy country-price uniqueness needs an approved version-preserving constraint plan')
    op.add_column('subject_country_price',sa.Column('product_code',sa.String(32),nullable=False,server_default='programme'),schema='public')
    # Do not delete/reconcile duplicates or drop old constraints automatically.
    op.create_table('global_pricing_policy',
        sa.Column('version',sa.Integer,primary_key=True),
        sa.Column('policy',sa.JSON,nullable=False),
        sa.Column('approved_by',sa.Integer,sa.ForeignKey('public.user.id'),nullable=False),
        sa.Column('approved_at',sa.DateTime(timezone=True),nullable=False,server_default=sa.func.now()),
        schema='public')
    op.create_table('global_pricing_review',
        sa.Column('id',sa.String(36),primary_key=True),
        sa.Column('period',sa.String(7),nullable=False),
        sa.Column('baseline_hash',sa.String(64),nullable=False),
        sa.Column('policy_version',sa.Integer,sa.ForeignKey('public.global_pricing_policy.version'),nullable=False),
        sa.Column('policy',sa.JSON,nullable=False),
        sa.Column('proposal',sa.JSON,nullable=False),
        sa.Column('status',sa.String(16),nullable=False,server_default='draft'),
        sa.Column('created_at',sa.DateTime(timezone=True),nullable=False,server_default=sa.func.now()),
        sa.Column('approved_by',sa.Integer,sa.ForeignKey('public.user.id')),
        sa.Column('approved_at',sa.DateTime(timezone=True)),
        sa.UniqueConstraint('period','policy_version','baseline_hash',name='uq_global_pricing_quarter_policy'),
        sa.CheckConstraint("status IN ('draft','published')",name='ck_global_pricing_review_status'),
        schema='public')

def downgrade():
    raise RuntimeError('Forward-only: preserve pricing history and approval evidence')
