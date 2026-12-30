"""PREPARED ONLY: home-owned residents and durable Output email reservations."""
from alembic import op
import sqlalchemy as sa
revision='rcm_resident_register_010'
down_revision='rcm_home_profile_009'
branch_labels=None
depends_on=None

DDL="""
CREATE TABLE public.retirement_resident (
 id bigserial PRIMARY KEY,
 organisation_id integer NOT NULL REFERENCES public.retirement_organisation(id),
 reference varchar(32) GENERATED ALWAYS AS ('RES' || lpad(id::text,greatest(6,length(id::text)),'0')) STORED NOT NULL,
 first_names varchar(200) NOT NULL, surname varchar(200) NOT NULL,
 identity_kind varchar(16) NOT NULL,
 identity_ciphertext text, identity_digest varchar(64), identity_last4 varchar(4),
 demographic_digest varchar(64) NOT NULL,
 date_of_birth date, manual_age integer,
 sex varchar(16) NOT NULL, admission_date date NOT NULL,
 monthly_contribution numeric(14,2) NOT NULL, contribution_currency varchar(3) NOT NULL,
 status varchar(16) NOT NULL DEFAULT 'Active', revision integer NOT NULL DEFAULT 1,
 created_at timestamptz NOT NULL DEFAULT now(), updated_at timestamptz NOT NULL DEFAULT now(),
 created_by_user_id integer NOT NULL REFERENCES public."user"(id),
 updated_by_user_id integer NOT NULL REFERENCES public."user"(id),
 CONSTRAINT uq_rcm_resident_home_id UNIQUE(organisation_id,id),
 CONSTRAINT uq_rcm_resident_reference UNIQUE(organisation_id,reference),
 CONSTRAINT uq_rcm_resident_identity UNIQUE(organisation_id,identity_digest),
 CONSTRAINT ck_rcm_resident_name CHECK(length(trim(first_names))>0 AND length(trim(surname))>0),
 CONSTRAINT ck_rcm_resident_identity_kind CHECK(identity_kind IN ('none','sa_id','passport')),
 CONSTRAINT ck_rcm_resident_identity_pair CHECK((identity_ciphertext IS NULL)=(identity_digest IS NULL) AND (identity_ciphertext IS NULL)=(identity_last4 IS NULL) AND (identity_kind='none')=(identity_ciphertext IS NULL)),
 CONSTRAINT ck_rcm_resident_sex CHECK(sex IN ('Female','Male','Other','Not stated')),
 CONSTRAINT ck_rcm_resident_status CHECK(status IN ('Active','Inactive','Discharged','Deceased')),
 CONSTRAINT ck_rcm_resident_contribution CHECK(monthly_contribution>=0 AND monthly_contribution<1000000000000),
 CONSTRAINT ck_rcm_resident_currency CHECK(contribution_currency ~ '^[A-Z]{3}$'),
 CONSTRAINT ck_rcm_resident_age CHECK(manual_age IS NULL OR manual_age BETWEEN 0 AND 150),
 CONSTRAINT ck_rcm_resident_revision CHECK(revision>0)
);
CREATE UNIQUE INDEX uq_rcm_resident_demographic ON public.retirement_resident(organisation_id,demographic_digest) WHERE identity_digest IS NULL;
CREATE INDEX ix_rcm_resident_home_status ON public.retirement_resident(organisation_id,status);
CREATE FUNCTION public.rcm_resident_permanent_identity() RETURNS trigger LANGUAGE plpgsql AS $$
BEGIN
 IF TG_OP='DELETE' THEN RAISE EXCEPTION 'Retain permanent resident records; update status instead'; END IF;
 IF NEW.id<>OLD.id OR NEW.organisation_id<>OLD.organisation_id THEN
  RAISE EXCEPTION 'Resident reference and home identity are permanent';
 END IF;
 RETURN NEW;
END $$;
CREATE TRIGGER rcm_resident_permanent_identity BEFORE UPDATE OR DELETE ON public.retirement_resident
 FOR EACH ROW EXECUTE FUNCTION public.rcm_resident_permanent_identity();
CREATE TABLE public.retirement_resident_output_email (
 request_key varchar(64) PRIMARY KEY,
 organisation_id integer NOT NULL REFERENCES public.retirement_organisation(id),
 user_id integer NOT NULL REFERENCES public."user"(id), report_digest varchar(64) NOT NULL,
 status varchar(16) NOT NULL, created_at timestamptz NOT NULL DEFAULT now(), finished_at timestamptz,
 CONSTRAINT ck_rcm_resident_email_status CHECK(status IN ('attempted','accepted','uncertain'))
);
"""


def upgrade():
    if not op.get_context().config.attributes.get('rcm_resident_register_approved'):
        raise RuntimeError('010 is prepared only. Verified identity, backup, exact ancestry review and separate production approval required.')
    bind=op.get_bind()
    if bind.dialect.name!='postgresql':raise RuntimeError('PostgreSQL required')
    inspector=sa.inspect(bind)
    for table in ('retirement_organisation','user'):
        if not inspector.has_table(table,schema='public'):raise RuntimeError('Existing home/user prerequisites missing')
    for table in ('retirement_resident','retirement_resident_output_email'):
        if inspector.has_table(table,schema='public'):raise RuntimeError('Existing/partial resident schema requires review; do not overwrite')
    if bind.scalar(sa.text("SELECT to_regprocedure('public.rcm_resident_permanent_identity()') IS NOT NULL")):
        raise RuntimeError('Existing resident identity function requires separate review')
    op.execute(sa.text(DDL))


def downgrade():raise RuntimeError('Forward-only: preserve permanent residents, contributions and email history')
