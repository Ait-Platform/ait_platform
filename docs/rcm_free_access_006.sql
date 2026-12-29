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
