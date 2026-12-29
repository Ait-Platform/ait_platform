"""PREPARED ONLY: free setup/request schema; execution requires separate approval.

Sibling to published join_requests_005. Does not require/replay that migration or
merge its tracking head. Existing tables are reused only if their shape validates.
No historical identity association, wallet credit or token-policy backfill.
"""
from alembic import op
import sqlalchemy as sa

revision='rcm_free_access_006'
down_revision='rcm_commercial_payment_003'
branch_labels=None
depends_on=None

DDL = r"""
-- PREPARED ONLY: requires verified production identity, backup and explicit approval.
-- No token policy, existing balance, payment, organisation or membership row updates.
CREATE TABLE IF NOT EXISTS public.retirement_role (
 id serial PRIMARY KEY, code varchar(64) NOT NULL UNIQUE, name varchar(100) NOT NULL
);
INSERT INTO public.retirement_role(code,name)
 SELECT 'organisation_owner','Organisation Admin / Owner'
 WHERE NOT EXISTS (SELECT 1 FROM public.retirement_role WHERE code='organisation_owner');
CREATE TABLE IF NOT EXISTS public.retirement_membership (
 id serial PRIMARY KEY,
 organisation_id integer NOT NULL REFERENCES public.retirement_organisation(id),
 user_id integer NOT NULL REFERENCES public."user"(id),
 requested_role_id integer REFERENCES public.retirement_role(id),
 approved_role_id integer REFERENCES public.retirement_role(id),
 status varchar(16), requested_at timestamptz NOT NULL DEFAULT now(),
 reviewed_at timestamptz, reviewed_by_user_id integer REFERENCES public."user"(id), review_reason text,
 CONSTRAINT uq_retirement_membership_org_user UNIQUE(organisation_id,user_id),
 CONSTRAINT ck_retirement_membership_status CHECK(status IN ('pending','active','denied','disabled')),
 CONSTRAINT ck_retirement_membership_active_role CHECK(status!='active' OR approved_role_id IS NOT NULL),
 CONSTRAINT ck_retirement_membership_unapproved_role CHECK(status NOT IN ('pending','denied') OR approved_role_id IS NULL)
);
ALTER TABLE public.retirement_membership ADD COLUMN IF NOT EXISTS association_approved_at timestamptz;
ALTER TABLE public.retirement_membership ADD COLUMN IF NOT EXISTS association_approved_by_user_id integer REFERENCES public."user"(id);
ALTER TABLE public.retirement_membership ALTER COLUMN status DROP NOT NULL;
ALTER TABLE public.retirement_organisation ADD COLUMN IF NOT EXISTS home_country_code varchar(2);
ALTER TABLE public.retirement_home_wallet ALTER COLUMN activated_at DROP NOT NULL;
ALTER TABLE public.retirement_home_wallet ALTER COLUMN activation_reference DROP NOT NULL;
DO $$ BEGIN
 IF NOT EXISTS(SELECT 1 FROM pg_constraint WHERE conrelid='public.retirement_membership'::regclass AND conname='ck_retirement_membership_association_pair') THEN
  ALTER TABLE public.retirement_membership ADD CONSTRAINT ck_retirement_membership_association_pair CHECK((association_approved_at IS NULL)=(association_approved_by_user_id IS NULL));
 END IF;
 IF NOT EXISTS(SELECT 1 FROM pg_constraint WHERE conrelid='public.retirement_membership'::regclass AND conname='ck_retirement_membership_association_only') THEN
  ALTER TABLE public.retirement_membership ADD CONSTRAINT ck_retirement_membership_association_only CHECK(status IS NOT NULL OR (association_approved_at IS NOT NULL AND requested_role_id IS NULL AND approved_role_id IS NULL));
 END IF;
 IF NOT EXISTS(SELECT 1 FROM pg_constraint WHERE conrelid='public.retirement_home_wallet'::regclass AND conname='ck_rcm_wallet_unfunded') THEN
  ALTER TABLE public.retirement_home_wallet ADD CONSTRAINT ck_rcm_wallet_unfunded CHECK((activated_at IS NULL)=(activation_reference IS NULL) AND (activation_reference IS NOT NULL OR balance=0));
 END IF;
 IF NOT EXISTS(SELECT 1 FROM pg_constraint WHERE conrelid='public.retirement_organisation'::regclass AND conname='ck_rcm_home_country') THEN
  ALTER TABLE public.retirement_organisation ADD CONSTRAINT ck_rcm_home_country CHECK(home_country_code IS NULL OR home_country_code ~ '^[A-Z]{2}$');
 END IF;
END $$;
CREATE TABLE IF NOT EXISTS public.retirement_waiting_user (
 id serial PRIMARY KEY, user_id integer NOT NULL UNIQUE REFERENCES public."user"(id),
 preferred_name varchar(200) NOT NULL CHECK(length(trim(preferred_name))>0), home_name_clue varchar(200),
 discovery_consent boolean NOT NULL, consent_updated_at timestamptz NOT NULL,
 created_at timestamptz NOT NULL DEFAULT now(), updated_at timestamptz NOT NULL DEFAULT now()
);
CREATE TABLE IF NOT EXISTS public.retirement_association_review (
 id serial PRIMARY KEY, organisation_id integer NOT NULL REFERENCES public.retirement_organisation(id),
 waiting_user_id integer NOT NULL REFERENCES public.retirement_waiting_user(id),
 decision varchar(16) NOT NULL CHECK(decision IN ('approve','not_ours')),
 reviewed_by_user_id integer NOT NULL REFERENCES public."user"(id), reviewed_at timestamptz NOT NULL DEFAULT now(),
 version integer NOT NULL CHECK(version>0),
 CONSTRAINT uq_retirement_association_review_version UNIQUE(organisation_id,waiting_user_id,version)
);
CREATE TABLE IF NOT EXISTS public.retirement_join_request (
 waiting_user_id integer NOT NULL REFERENCES public.retirement_waiting_user(id),
 organisation_id integer NOT NULL REFERENCES public.retirement_organisation(id),
 relationship_kind varchar(32) NOT NULL CHECK(relationship_kind IN ('staff','resident','family_representative')),
 requested_at timestamptz NOT NULL DEFAULT now(),
 PRIMARY KEY(waiting_user_id,organisation_id,relationship_kind)
);
CREATE INDEX IF NOT EXISTS ix_rcm_join_home ON public.retirement_join_request(organisation_id,waiting_user_id);
"""


def upgrade():
    context=op.get_context()
    if not getattr(context.config,'attributes',{}).get('rcm_free_access_approved'):
        raise RuntimeError('rcm_free_access_006 is prepared only; verified identity, backup and explicit execution approval are required')
    bind=op.get_bind()
    if bind.dialect.name!='postgresql':raise RuntimeError('PostgreSQL required')
    inspector=sa.inspect(bind)
    prerequisites={'user':{'id'},'retirement_organisation':{'id','name','owner_user_id'},
        'retirement_home_wallet':{'organisation_id','balance','activated_at','activation_reference','accepts_members'}}
    for table,required in prerequisites.items():
        if not inspector.has_table(table,schema='public') or not required<={c['name'] for c in inspector.get_columns(table,schema='public')}:
            raise RuntimeError('Verify existing production foundation before approving migration: '+table)
    # No app imports/startup. Reviewed statements run only within Alembic's transaction.
    op.execute(sa.text(DDL))
    inspector=sa.inspect(bind)
    required={
      'retirement_role':{'id','code','name'},
      'retirement_membership':{'id','organisation_id','user_id','status','requested_role_id','approved_role_id','requested_at','reviewed_at','reviewed_by_user_id','review_reason','association_approved_at','association_approved_by_user_id'},
      'retirement_waiting_user':{'id','user_id','preferred_name','home_name_clue','discovery_consent','consent_updated_at','created_at','updated_at'},
      'retirement_association_review':{'id','organisation_id','waiting_user_id','decision','reviewed_by_user_id','reviewed_at','version'},
      'retirement_join_request':{'waiting_user_id','organisation_id','relationship_kind','requested_at'}}
    for table,columns in required.items():
        if not columns<={c['name'] for c in inspector.get_columns(table,schema='public')}:
            raise RuntimeError('Existing partial table requires explicit review: '+table)
    for table,columns in [('retirement_role',{'code'}),('retirement_membership',{'organisation_id','user_id'}),('retirement_waiting_user',{'user_id'}),('retirement_association_review',{'organisation_id','waiting_user_id','version'}),('retirement_join_request',{'waiting_user_id','organisation_id','relationship_kind'})]:
        uniques=[set(c['column_names']) for c in inspector.get_unique_constraints(table,schema='public')]
        uniques.append(set(inspector.get_pk_constraint(table,schema='public')['constrained_columns']))
        if columns not in uniques:raise RuntimeError('Existing table uniqueness requires review: '+table)


def downgrade():
    raise RuntimeError('Forward-only: preserve identities, requests, balances and history')
