"""Commercial-only alternative for fresh home-payment schema deployment.

Sibling of 002: fresh installations target this revision directly from the
already-applied policy storage revision. Published 002 remains immutable.
No operational membership, roles or waiting-room prerequisites or mutations.
"""
from alembic import op
import sqlalchemy as sa

revision='rcm_commercial_payment_003'
down_revision='rcm_policy_storage_001'
branch_labels=None
depends_on=None

DDL = [
"""CREATE TABLE public.retirement_registration_order (
 id varchar(36) PRIMARY KEY,
 owner_user_id integer NOT NULL REFERENCES public."user"(id),
 home_name varchar(200) NOT NULL CHECK (length(trim(home_name))>0),
 name_key varchar(200) NOT NULL,
 email varchar(255) NOT NULL,
 tokens integer NOT NULL CHECK(tokens>0),
 policy_version integer NOT NULL CHECK(policy_version>0),
 pricing_values jsonb NOT NULL,
 status varchar(20) NOT NULL DEFAULT 'draft' CHECK(status IN ('draft','initializing','initialized','paid')),
 reference varchar(80) NOT NULL UNIQUE,
 country_code varchar(2), local_currency varchar(3), local_cents bigint,
 settlement_currency varchar(3), amount_cents bigint, price_id integer, price_version integer,
 authorization_url text,
 organisation_id integer UNIQUE REFERENCES public.retirement_organisation(id),
 created_at timestamptz NOT NULL DEFAULT now(), paid_at timestamptz,
 CONSTRAINT uq_rcm_registration_owner_name UNIQUE(owner_user_id,name_key),
 CONSTRAINT uq_rcm_order_home_reference UNIQUE(reference,organisation_id),
 CONSTRAINT uq_rcm_order_credit_terms UNIQUE(reference,organisation_id,tokens,amount_cents,settlement_currency),
 CONSTRAINT ck_rcm_order_quote CHECK(status='draft' OR
   (country_code IS NOT NULL AND local_currency IS NOT NULL AND local_cents IS NOT NULL AND local_cents>0
    AND settlement_currency IS NOT NULL AND amount_cents IS NOT NULL AND amount_cents>0 AND price_id IS NOT NULL AND price_version IS NOT NULL)),
 CONSTRAINT ck_rcm_order_paid CHECK((status='paid')=(organisation_id IS NOT NULL AND paid_at IS NOT NULL)),
 CONSTRAINT ck_rcm_order_home CHECK((organisation_id IS NULL)=(paid_at IS NULL))
)""",
"""CREATE TABLE public.retirement_home_wallet (
 organisation_id integer PRIMARY KEY REFERENCES public.retirement_organisation(id),
 balance numeric NOT NULL DEFAULT 0 CHECK(balance>=0),
 activated_at timestamptz NOT NULL,
 activation_reference varchar(80) NOT NULL UNIQUE REFERENCES public.retirement_registration_order(reference),
 accepts_members boolean NOT NULL DEFAULT true,
 FOREIGN KEY(activation_reference,organisation_id) REFERENCES public.retirement_registration_order(reference,organisation_id)
)""",
"""CREATE TABLE public.retirement_home_credit (
 reference varchar(80) PRIMARY KEY REFERENCES public.retirement_registration_order(reference),
 organisation_id integer NOT NULL REFERENCES public.retirement_home_wallet(organisation_id),
 tokens integer NOT NULL CHECK(tokens>0),
 amount_cents bigint NOT NULL CHECK(amount_cents>0),
 currency varchar(3) NOT NULL,
 created_at timestamptz NOT NULL DEFAULT now(),
 FOREIGN KEY(reference,organisation_id,tokens,amount_cents,currency) REFERENCES public.retirement_registration_order(reference,organisation_id,tokens,amount_cents,settlement_currency)
)"""
]


def upgrade():
    context=op.get_context()
    config=getattr(context,'config',None)
    if not (context.opts.get('rcm_commercial_payment_approved') is True or
            config is not None and config.attributes.get('rcm_commercial_payment_approved') is True):
        raise RuntimeError('RCM commercial payments require explicit migration authorisation')
    bind=op.get_bind()
    if bind.dialect.name!='postgresql' or context.as_sql:
        raise RuntimeError('Run online in a guarded PostgreSQL transaction')
    op.execute("SET LOCAL lock_timeout='5s'")
    op.execute("SET LOCAL statement_timeout='30s'")
    inspector=sa.inspect(bind)
    targets=('retirement_registration_order','retirement_home_wallet','retirement_home_credit')
    if any(inspector.has_table(table,schema='public') for table in targets):
        raise RuntimeError('Existing payment tables require ancestry/schema review; preserve all records and do not replay either migration')
    required={'user':{'id'},'retirement_organisation':{'id','name','owner_user_id'},
              'Paystack_payment':{'user_id','email','subject_slug','amount_cents','currency','status','checkout_id','gateway_reference','paid_at','created_at'}}
    for table,columns in required.items():
        if not columns.issubset({c['name'] for c in inspector.get_columns(table,schema='public')}):
            raise RuntimeError('Missing commercial identity/receipt prerequisite: '+table)
    unique_owners=inspector.get_unique_constraints('retirement_organisation',schema='public')+[i for i in inspector.get_indexes('retirement_organisation',schema='public') if i.get('unique')]
    if any(set(u['column_names'])=={'owner_user_id'} for u in unique_owners):
        raise RuntimeError('Obsolete one-home-per-owner uniqueness requires separate identity-schema review')
    for ddl in DDL:op.execute(ddl)


def downgrade():
    raise RuntimeError('Forward-only: preserve home payment and financial history')
