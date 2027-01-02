"""PREPARED ONLY: isolated administrator cash records, budgets and rent commitments."""
from alembic import op
import sqlalchemy as sa

revision = 'rcm_accounts_016'
down_revision = 'rcm_representative_scope_015'
branch_labels = None
depends_on = None

DDL = r'''
CREATE TABLE public.retirement_account_month (
 organisation_id integer NOT NULL REFERENCES public.retirement_organisation(id),
 period date NOT NULL CHECK(EXTRACT(DAY FROM period)=1),
 currency varchar(3) NOT NULL CHECK(currency ~ '^[A-Z]{3}$'),
 created_at timestamptz NOT NULL DEFAULT now(),created_by_user_id integer NOT NULL REFERENCES public."user"(id),
 PRIMARY KEY(organisation_id,period)
);
CREATE TABLE public.retirement_account_charge (
 organisation_id integer NOT NULL,period date NOT NULL,resident_id bigint NOT NULL,
 reference varchar(32) NOT NULL,resident_name varchar(500) NOT NULL,
 amount numeric(14,2) CHECK(amount>=0),
 PRIMARY KEY(organisation_id,period,resident_id),
 FOREIGN KEY(organisation_id,period) REFERENCES public.retirement_account_month(organisation_id,period),
 FOREIGN KEY(organisation_id,resident_id) REFERENCES public.retirement_resident(organisation_id,id)
);
CREATE TABLE public.retirement_account_entry (
 id bigserial PRIMARY KEY,organisation_id integer NOT NULL,period date NOT NULL,
 kind varchar(12) NOT NULL CHECK(kind IN ('income','expense')),
 category varchar(40) NOT NULL CHECK(category IN ('contributions','donations','subsidies','sundry_income','custom_income',
 'rent','utilities','food','wages','repairs','garden','cleaning','medical','insurance','telephone','administration','transport','sundry_expense','custom_expense')),
 payment_date date NOT NULL,resident_id bigint,allocation_period date,
 description varchar(500) NOT NULL,reference varchar(200),amount numeric(14,2) NOT NULL CHECK(amount>0),
 currency varchar(3) NOT NULL CHECK(currency ~ '^[A-Z]{3}$'),
 revision integer NOT NULL DEFAULT 1 CHECK(revision>0),voided_at timestamptz,voided_by_user_id integer REFERENCES public."user"(id),
 created_at timestamptz NOT NULL DEFAULT now(),updated_at timestamptz NOT NULL DEFAULT now(),
 created_by_user_id integer NOT NULL REFERENCES public."user"(id),updated_by_user_id integer NOT NULL REFERENCES public."user"(id),
 FOREIGN KEY(organisation_id,period) REFERENCES public.retirement_account_month(organisation_id,period),
 FOREIGN KEY(organisation_id,resident_id) REFERENCES public.retirement_resident(organisation_id,id),
 FOREIGN KEY(organisation_id,allocation_period,resident_id) REFERENCES public.retirement_account_charge(organisation_id,period,resident_id),
 CHECK(period=date_trunc('month',payment_date)::date),
 CHECK(allocation_period IS NULL OR EXTRACT(DAY FROM allocation_period)=1),
 CHECK((kind='income' AND category IN ('contributions','donations','subsidies','sundry_income','custom_income'))
  OR (kind='expense' AND category IN ('rent','utilities','food','wages','repairs','garden','cleaning','medical','insurance','telephone','administration','transport','sundry_expense','custom_expense'))),
 CHECK((category='contributions' AND resident_id IS NOT NULL AND allocation_period IS NOT NULL)
  OR (category='rent' AND resident_id IS NULL AND allocation_period IS NOT NULL)
  OR (category NOT IN ('contributions','rent') AND resident_id IS NULL AND allocation_period IS NULL)),
 CHECK((voided_at IS NULL)=(voided_by_user_id IS NULL))
);
CREATE INDEX ix_rcm_account_entry_month ON public.retirement_account_entry(organisation_id,period,kind);
CREATE INDEX ix_rcm_account_entry_resident ON public.retirement_account_entry(organisation_id,resident_id,allocation_period);
CREATE TABLE public.retirement_account_budget (
 organisation_id integer NOT NULL,period date NOT NULL,category varchar(40) NOT NULL,
 amount numeric(14,2) CHECK(amount>=0),revision integer NOT NULL DEFAULT 1 CHECK(revision>0),
 PRIMARY KEY(organisation_id,period,category),
 FOREIGN KEY(organisation_id,period) REFERENCES public.retirement_account_month(organisation_id,period),
 CHECK(category IN ('donations','subsidies','sundry_income','custom_income','rent','utilities','food','wages','repairs','garden','cleaning','medical','insurance','telephone','administration','transport','sundry_expense','custom_expense'))
);
CREATE TABLE public.retirement_account_rent (
 id bigserial PRIMARY KEY,organisation_id integer NOT NULL REFERENCES public.retirement_organisation(id),
 effective_period date NOT NULL CHECK(EXTRACT(DAY FROM effective_period)=1),
 amount numeric(14,2) NOT NULL CHECK(amount>=0),currency varchar(3) NOT NULL CHECK(currency ~ '^[A-Z]{3}$'),
 recorded_at timestamptz NOT NULL DEFAULT now(),recorded_by_user_id integer NOT NULL REFERENCES public."user"(id)
);
CREATE INDEX ix_rcm_account_rent_effective ON public.retirement_account_rent(organisation_id,effective_period,id);
CREATE TABLE public.retirement_account_event (
 id bigserial PRIMARY KEY,organisation_id integer NOT NULL REFERENCES public.retirement_organisation(id),
 request_key uuid NOT NULL UNIQUE,action varchar(32) NOT NULL,object_key varchar(200) NOT NULL,
 before_data jsonb NOT NULL,after_data jsonb NOT NULL,reason varchar(1000),
 recorded_at timestamptz NOT NULL DEFAULT now(),recorded_by_user_id integer NOT NULL REFERENCES public."user"(id)
);
CREATE TABLE public.retirement_account_output_email (
 request_key varchar(64) PRIMARY KEY,organisation_id integer NOT NULL REFERENCES public.retirement_organisation(id),
 user_id integer NOT NULL REFERENCES public."user"(id),report_digest varchar(64) NOT NULL,
 status varchar(16) NOT NULL CHECK(status IN ('attempted','accepted','uncertain')),
 created_at timestamptz NOT NULL DEFAULT now(),finished_at timestamptz
);
CREATE FUNCTION public.rcm_account_immutable_guard() RETURNS trigger LANGUAGE plpgsql AS $$
BEGIN RAISE EXCEPTION 'Preserve financial history; record an explicit forward correction'; END $$;
CREATE TRIGGER rcm_account_month_history BEFORE UPDATE OR DELETE ON public.retirement_account_month
 FOR EACH ROW EXECUTE FUNCTION public.rcm_account_immutable_guard();
CREATE TRIGGER rcm_account_charge_history BEFORE UPDATE OR DELETE ON public.retirement_account_charge
 FOR EACH ROW EXECUTE FUNCTION public.rcm_account_immutable_guard();
CREATE TRIGGER rcm_account_rent_history BEFORE UPDATE OR DELETE ON public.retirement_account_rent
 FOR EACH ROW EXECUTE FUNCTION public.rcm_account_immutable_guard();
CREATE TRIGGER rcm_account_event_history BEFORE UPDATE OR DELETE ON public.retirement_account_event
 FOR EACH ROW EXECUTE FUNCTION public.rcm_account_immutable_guard();
CREATE FUNCTION public.rcm_account_entry_guard() RETURNS trigger LANGUAGE plpgsql AS $$
DECLARE month_currency text;allocation_currency text;
BEGIN
 IF TG_OP='DELETE' THEN RAISE EXCEPTION 'Remove financial entries by audited void, never deletion'; END IF;
 SELECT currency INTO month_currency FROM public.retirement_account_month
  WHERE organisation_id=NEW.organisation_id AND period=NEW.period;
 IF month_currency IS DISTINCT FROM NEW.currency THEN RAISE EXCEPTION 'Financial month currency mismatch'; END IF;
 IF NEW.category IN ('contributions','rent') THEN
  SELECT currency INTO allocation_currency FROM public.retirement_account_month
   WHERE organisation_id=NEW.organisation_id AND period=NEW.allocation_period;
  IF NOT FOUND AND NEW.category='rent' THEN
   SELECT currency INTO allocation_currency FROM public.retirement_account_rent
    WHERE organisation_id=NEW.organisation_id AND effective_period<=NEW.allocation_period
    ORDER BY effective_period DESC,id DESC LIMIT 1;
  END IF;
  IF allocation_currency IS NOT NULL AND allocation_currency<>NEW.currency THEN
   RAISE EXCEPTION 'Cross-currency payment allocation requires explicit review'; END IF;
 END IF;
 IF TG_OP='UPDATE' THEN
 IF (ROW(NEW.id,NEW.organisation_id,NEW.kind,NEW.created_at,NEW.created_by_user_id)
  IS DISTINCT FROM ROW(OLD.id,OLD.organisation_id,OLD.kind,OLD.created_at,OLD.created_by_user_id)
  OR NEW.revision<>OLD.revision+1 OR OLD.voided_at IS NOT NULL) THEN
  RAISE EXCEPTION 'Financial identity/history is permanent; use the current revision'; END IF;
 END IF;
 RETURN NEW;
END $$;
CREATE TRIGGER rcm_account_entry_history BEFORE INSERT OR UPDATE OR DELETE ON public.retirement_account_entry
 FOR EACH ROW EXECUTE FUNCTION public.rcm_account_entry_guard();
CREATE FUNCTION public.rcm_account_budget_guard() RETURNS trigger LANGUAGE plpgsql AS $$
BEGIN
 IF TG_OP='DELETE' THEN RAISE EXCEPTION 'Preserve budget history; clear explicitly with a new revision'; END IF;
 IF ROW(NEW.organisation_id,NEW.period,NEW.category) IS DISTINCT FROM ROW(OLD.organisation_id,OLD.period,OLD.category)
  OR NEW.revision<>OLD.revision+1 THEN RAISE EXCEPTION 'Budget identity is permanent'; END IF;
 RETURN NEW;
END $$;
CREATE TRIGGER rcm_account_budget_history BEFORE UPDATE OR DELETE ON public.retirement_account_budget
 FOR EACH ROW EXECUTE FUNCTION public.rcm_account_budget_guard();
'''


def upgrade():
    context=op.get_context()
    if context.config.attributes.get('rcm_accounts_approved') is not True:
        raise RuntimeError('016 prepared only. Fresh backup, exact schema review and separate guarded execution approval required.')
    bind=op.get_bind()
    if context.as_sql or bind.dialect.name!='postgresql' or not bind.in_transaction():
        raise RuntimeError('Use a separately approved online PostgreSQL transaction.')
    heads=set(bind.scalars(sa.text('SELECT version_num FROM public.alembic_version')))
    if down_revision not in heads or revision in heads:
        raise RuntimeError('016 requires active direct parent 015 only.')
    if any(name.startswith('retirement_account_') for name in sa.inspect(bind).get_table_names(schema='public')):
        raise RuntimeError('Unexpected existing financial tables; stop for review.')
    bind.exec_driver_sql("SET LOCAL lock_timeout='5s'")
    bind.exec_driver_sql("SET LOCAL statement_timeout='60s'")
    bind.exec_driver_sql(DDL)


def downgrade():
    raise RuntimeError('Preserve financial records and audit history; prepare a separately approved forward correction.')
