-- PREPARED ONLY: apply after separately approved rcm_free_access_006.
-- No existing home, wallet balance, payment, membership or policy row is rewritten.
CREATE TABLE public.retirement_home_subscription (
 organisation_id integer PRIMARY KEY REFERENCES public.retirement_home_wallet(organisation_id),
 commenced_on date NOT NULL,
 anniversary_day integer NOT NULL CHECK(anniversary_day BETWEEN 1 AND 31),
 next_due_on date NOT NULL CHECK(next_due_on>commenced_on),
 monthly_tokens numeric NOT NULL CHECK(monthly_tokens=50),
 policy_version integer NOT NULL CHECK(policy_version=1),
 created_at timestamptz NOT NULL DEFAULT now()
);
CREATE TABLE public.retirement_home_token_event (
 id bigserial PRIMARY KEY,
 organisation_id integer NOT NULL REFERENCES public.retirement_home_subscription(organisation_id),
 kind varchar(20) NOT NULL CHECK(kind IN ('complimentary','monthly')),
 period_start date NOT NULL,
 tokens numeric NOT NULL,
 balance_after numeric NOT NULL CHECK(balance_after>=0),
 policy_version integer NOT NULL CHECK(policy_version=1),
 created_at timestamptz NOT NULL DEFAULT now(),
 UNIQUE(organisation_id,kind,period_start),
 CHECK((kind='complimentary' AND tokens=50) OR (kind='monthly' AND tokens=-50))
);
CREATE UNIQUE INDEX uq_rcm_home_complimentary_once ON public.retirement_home_token_event(organisation_id) WHERE kind='complimentary';
CREATE INDEX ix_rcm_home_subscription_due ON public.retirement_home_subscription(next_due_on,organisation_id);
CREATE FUNCTION public.rcm_home_event_immutable() RETURNS trigger LANGUAGE plpgsql AS $$
BEGIN RAISE EXCEPTION 'RCM home token events are immutable'; END $$;
CREATE TRIGGER rcm_home_event_immutable BEFORE UPDATE OR DELETE ON public.retirement_home_token_event
 FOR EACH ROW EXECUTE FUNCTION public.rcm_home_event_immutable();
-- 006 required zero balance until purchase; a legitimate 50-token gift now funds that wallet.
ALTER TABLE public.retirement_home_wallet DROP CONSTRAINT ck_rcm_wallet_unfunded;
ALTER TABLE public.retirement_home_wallet ADD CONSTRAINT ck_rcm_wallet_activation_pair
 CHECK((activated_at IS NULL)=(activation_reference IS NULL));
-- Remove only the single-column organisation_id UNIQUE on registration orders.
-- Retain owner/name-key uniqueness, reference uniqueness and all composite credit FKs.
DO $$ DECLARE target record; BEGIN
 FOR target IN SELECT c.conname FROM pg_constraint c
 JOIN pg_attribute a ON a.attrelid=c.conrelid AND a.attname='organisation_id'
 WHERE c.conrelid='public.retirement_registration_order'::regclass
 AND c.contype='u' AND c.conkey=ARRAY[a.attnum]::smallint[] LOOP
  EXECUTE format('ALTER TABLE public.retirement_registration_order DROP CONSTRAINT %I',target.conname);
 END LOOP;
END $$;
