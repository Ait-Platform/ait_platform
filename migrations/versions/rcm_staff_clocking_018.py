"""PREPARED ONLY: server clocking, home proximity, shifts and approved corrections."""
from alembic import op
import sqlalchemy as sa
revision='rcm_staff_clocking_018'
down_revision='rcm_staff_care_017'
branch_labels=None
depends_on=None
DDL=r'''
CREATE TABLE public.retirement_clock_policy (
 organisation_id integer PRIMARY KEY REFERENCES public.retirement_organisation(id),
 time_zone varchar(80) NOT NULL, gps_required boolean NOT NULL DEFAULT false,
 latitude numeric(10,7),longitude numeric(10,7),radius_m integer NOT NULL CHECK(radius_m BETWEEN 10 AND 10000),
 max_accuracy_m integer NOT NULL CHECK(max_accuracy_m BETWEEN 1 AND 1000),
 tolerance_minutes integer NOT NULL CHECK(tolerance_minutes BETWEEN 0 AND 240),
 revision integer NOT NULL DEFAULT 1 CHECK(revision>0), updated_at timestamptz NOT NULL DEFAULT clock_timestamp(),
 updated_by_user_id integer NOT NULL REFERENCES public."user"(id),
 CHECK(latitude BETWEEN -90 AND 90),CHECK(longitude BETWEEN -180 AND 180),
 CHECK((latitude IS NULL)=(longitude IS NULL)),CHECK(NOT gps_required OR latitude IS NOT NULL)
);
CREATE TABLE public.retirement_staff_shift (
 id bigserial PRIMARY KEY,organisation_id integer NOT NULL REFERENCES public.retirement_organisation(id),
 staff_id bigint NOT NULL,source_assignment_id bigint REFERENCES public.retirement_care_assignment(id),duty varchar(200) NOT NULL CHECK(length(btrim(duty))>0),
 first_due timestamptz NOT NULL,time_zone varchar(80) NOT NULL,
 duration_minutes integer NOT NULL CHECK(duration_minutes BETWEEN 1 AND 1440),
 frequency_unit varchar(12) NOT NULL CHECK(frequency_unit IN ('once','days','weeks','months')),
 frequency_value integer NOT NULL CHECK(frequency_value BETWEEN 1 AND 3650),end_date date,
 closed_at timestamptz,closed_by_user_id integer REFERENCES public."user"(id),close_reason varchar(1000),
 created_at timestamptz NOT NULL DEFAULT clock_timestamp(),created_by_user_id integer NOT NULL REFERENCES public."user"(id),
 FOREIGN KEY(organisation_id,staff_id) REFERENCES public.retirement_staff_profile(organisation_id,staff_id),
 UNIQUE(organisation_id,staff_id,id),CHECK((closed_at IS NULL)=(closed_by_user_id IS NULL))
);
CREATE UNIQUE INDEX uq_rcm_shift_active ON public.retirement_staff_shift(organisation_id,staff_id,first_due) WHERE closed_at IS NULL;
CREATE TABLE public.retirement_staff_clock (
 id bigserial PRIMARY KEY,organisation_id integer NOT NULL REFERENCES public.retirement_organisation(id),staff_id bigint NOT NULL,
 user_id integer NOT NULL REFERENCES public."user"(id),staff_name varchar(200) NOT NULL,professional_kind varchar(24) NOT NULL,
 shift_id bigint,scheduled_at timestamptz,time_zone varchar(80) NOT NULL,
 clocked_in_at timestamptz NOT NULL DEFAULT clock_timestamp(),clocked_out_at timestamptz,finalised_at timestamptz,
 policy_revision integer NOT NULL,gps_required boolean NOT NULL,radius_m integer NOT NULL,
 in_proximity varchar(24) NOT NULL CHECK(in_proximity IN ('not_required','within_radius')),
 in_distance_m numeric,in_accuracy_m numeric,out_proximity varchar(24),out_distance_m numeric,out_accuracy_m numeric,
 capture_key uuid NOT NULL UNIQUE,
 FOREIGN KEY(organisation_id,staff_id) REFERENCES public.retirement_staff_profile(organisation_id,staff_id),
 FOREIGN KEY(organisation_id,staff_id,shift_id) REFERENCES public.retirement_staff_shift(organisation_id,staff_id,id),
 UNIQUE(organisation_id,staff_id,id),CHECK((shift_id IS NULL)=(scheduled_at IS NULL)),
 CHECK(clocked_out_at IS NULL OR (clocked_out_at>clocked_in_at AND finalised_at IS NOT NULL)),
 CHECK(out_proximity IS NULL OR out_proximity IN ('not_required','within_radius')),
 CHECK(NOT gps_required OR (in_proximity='within_radius' AND in_distance_m IS NOT NULL AND in_accuracy_m IS NOT NULL AND in_distance_m>=0 AND in_accuracy_m>=0 AND in_distance_m+in_accuracy_m<=radius_m))
);
CREATE UNIQUE INDEX uq_rcm_clock_open_user ON public.retirement_staff_clock(user_id) WHERE finalised_at IS NULL;
CREATE UNIQUE INDEX uq_rcm_clock_shift ON public.retirement_staff_clock(shift_id,scheduled_at) WHERE shift_id IS NOT NULL;
CREATE INDEX ix_rcm_clock_home_time ON public.retirement_staff_clock(organisation_id,clocked_in_at);
CREATE TABLE public.retirement_clock_correction (
 id bigserial PRIMARY KEY,organisation_id integer NOT NULL,staff_id bigint NOT NULL,clock_id bigint,shift_id bigint,scheduled_at timestamptz,
 user_id integer NOT NULL REFERENCES public."user"(id),staff_name varchar(200) NOT NULL,professional_kind varchar(24) NOT NULL,
 effective_in timestamptz NOT NULL,effective_out timestamptz NOT NULL CHECK(effective_out>effective_in),
 reason varchar(1000) NOT NULL CHECK(length(btrim(reason))>0),approved_by_user_id integer NOT NULL REFERENCES public."user"(id),
 approved_at timestamptz NOT NULL DEFAULT clock_timestamp(),capture_key uuid NOT NULL UNIQUE,
 FOREIGN KEY(organisation_id,staff_id,clock_id) REFERENCES public.retirement_staff_clock(organisation_id,staff_id,id),
 FOREIGN KEY(organisation_id,staff_id,shift_id) REFERENCES public.retirement_staff_shift(organisation_id,staff_id,id),
 CHECK(clock_id IS NOT NULL OR shift_id IS NOT NULL),CHECK((shift_id IS NULL)=(scheduled_at IS NULL))
);
CREATE INDEX ix_rcm_clock_manual_occurrence ON public.retirement_clock_correction(organisation_id,shift_id,scheduled_at,id) WHERE clock_id IS NULL;
CREATE INDEX ix_rcm_clock_correction ON public.retirement_clock_correction(organisation_id,clock_id,id);
CREATE FUNCTION public.rcm_clock_policy_guard() RETURNS trigger LANGUAGE plpgsql AS $$
BEGIN
 IF TG_OP='DELETE' THEN RAISE EXCEPTION 'Preserve clock policy history'; END IF;
 IF TG_OP='UPDATE' AND (NEW.organisation_id<>OLD.organisation_id OR NEW.revision<>OLD.revision+1) THEN RAISE EXCEPTION 'Policy scope/revision changed'; END IF;
 NEW.updated_at=clock_timestamp();RETURN NEW;
END $$;
CREATE TRIGGER rcm_clock_policy_guard BEFORE INSERT OR UPDATE OR DELETE ON public.retirement_clock_policy FOR EACH ROW EXECUTE FUNCTION public.rcm_clock_policy_guard();
CREATE FUNCTION public.rcm_staff_shift_guard() RETURNS trigger LANGUAGE plpgsql AS $$
BEGIN
 IF TG_OP='DELETE' THEN RAISE EXCEPTION 'Preserve shifts; close explicitly'; END IF;
 IF NEW.source_assignment_id IS NOT NULL AND NOT EXISTS(SELECT 1 FROM public.retirement_care_assignment WHERE id=NEW.source_assignment_id AND organisation_id=NEW.organisation_id AND staff_id=NEW.staff_id) THEN RAISE EXCEPTION 'Source duty belongs to another staff member or home'; END IF;
 IF TG_OP='UPDATE' THEN
  IF (to_jsonb(NEW)-ARRAY['closed_at','closed_by_user_id','close_reason']) IS DISTINCT FROM (to_jsonb(OLD)-ARRAY['closed_at','closed_by_user_id','close_reason'])
   OR OLD.closed_at IS NOT NULL OR NEW.closed_at IS NULL OR NULLIF(btrim(NEW.close_reason),'') IS NULL THEN RAISE EXCEPTION 'Close and replace shifts; retain historical schedules'; END IF;
 ELSIF NOT EXISTS(SELECT 1 FROM public.retirement_staff WHERE organisation_id=NEW.organisation_id AND id=NEW.staff_id AND status='Active') THEN RAISE EXCEPTION 'Active staff required'; END IF;
 RETURN NEW;
END $$;
CREATE TRIGGER rcm_staff_shift_guard BEFORE INSERT OR UPDATE OR DELETE ON public.retirement_staff_shift FOR EACH ROW EXECUTE FUNCTION public.rcm_staff_shift_guard();
CREATE FUNCTION public.rcm_staff_clock_guard() RETURNS trigger LANGUAGE plpgsql AS $$
DECLARE linked integer;
BEGIN
 IF TG_OP='DELETE' THEN RAISE EXCEPTION 'Preserve original clocking'; END IF;
 IF TG_OP='INSERT' THEN
  SELECT ait_user_id INTO linked FROM public.retirement_staff WHERE id=NEW.staff_id AND organisation_id=NEW.organisation_id AND status='Active';
  IF linked IS DISTINCT FROM NEW.user_id THEN RAISE EXCEPTION 'Clocking requires the active linked Staff account'; END IF;
  IF NOT EXISTS(SELECT 1 FROM public.retirement_membership m JOIN public.retirement_relationship rel ON rel.membership_id=m.id
   JOIN public.retirement_staff_role_assignment d ON d.relationship_id=rel.id JOIN public.retirement_role r ON r.id=d.role_id
   WHERE m.organisation_id=NEW.organisation_id AND m.user_id=NEW.user_id AND m.association_approved_at IS NOT NULL
    AND (m.status IS NULL OR m.status='active') AND rel.kind='staff' AND rel.withdrawn_at IS NULL AND d.withdrawn_at IS NULL
    AND r.code IN ('facility_manager','care_staff','administration_reception','finance','kitchen_catering')) THEN RAISE EXCEPTION 'Current home-specific Staff duties required'; END IF;
  IF NEW.shift_id IS NOT NULL AND EXISTS(SELECT 1 FROM public.retirement_clock_correction WHERE organisation_id=NEW.organisation_id AND shift_id=NEW.shift_id AND scheduled_at=NEW.scheduled_at AND clock_id IS NULL) THEN RAISE EXCEPTION 'Attendance already attested for this occurrence'; END IF;
  NEW.clocked_in_at=clock_timestamp();NEW.clocked_out_at=NULL;NEW.finalised_at=NULL;RETURN NEW;
 END IF;
 IF (to_jsonb(NEW)-ARRAY['clocked_out_at','finalised_at','out_proximity','out_distance_m','out_accuracy_m'])
  IS DISTINCT FROM (to_jsonb(OLD)-ARRAY['clocked_out_at','finalised_at','out_proximity','out_distance_m','out_accuracy_m']) OR OLD.finalised_at IS NOT NULL THEN
  RAISE EXCEPTION 'Original clock-in and finalised punches are immutable'; END IF;
 IF NEW.clocked_out_at IS NOT NULL THEN
  IF NEW.out_proximity IS NULL THEN RAISE EXCEPTION 'Clock-out proximity result required'; END IF;
  NEW.clocked_out_at=clock_timestamp();NEW.finalised_at=NEW.clocked_out_at;
 ELSIF EXISTS(SELECT 1 FROM public.retirement_clock_correction WHERE clock_id=OLD.id AND organisation_id=OLD.organisation_id) THEN
  NEW.finalised_at=clock_timestamp();
 ELSE RAISE EXCEPTION 'Missing operator-approved correction'; END IF;RETURN NEW;
END $$;
CREATE TRIGGER rcm_staff_clock_guard BEFORE INSERT OR UPDATE OR DELETE ON public.retirement_staff_clock FOR EACH ROW EXECUTE FUNCTION public.rcm_staff_clock_guard();
CREATE FUNCTION public.rcm_clock_correction_scope_guard() RETURNS trigger LANGUAGE plpgsql AS $$
DECLARE linked integer;
BEGIN
 IF NEW.clock_id IS NOT NULL THEN
  SELECT user_id INTO linked FROM public.retirement_staff_clock WHERE organisation_id=NEW.organisation_id AND id=NEW.clock_id AND staff_id=NEW.staff_id;
  IF NEW.shift_id IS NOT NULL OR NEW.scheduled_at IS NOT NULL THEN RAISE EXCEPTION 'A correction cannot reassociate an original punch'; END IF;
 ELSE
  SELECT ait_user_id INTO linked FROM public.retirement_staff WHERE organisation_id=NEW.organisation_id AND id=NEW.staff_id;
  IF EXISTS(SELECT 1 FROM public.retirement_staff_clock WHERE organisation_id=NEW.organisation_id AND shift_id=NEW.shift_id AND scheduled_at=NEW.scheduled_at) THEN RAISE EXCEPTION 'Correct the existing original punch'; END IF;
 END IF;
 IF linked IS NULL OR linked IS DISTINCT FROM NEW.user_id THEN RAISE EXCEPTION 'Correction attending identity does not match'; END IF;
 IF NEW.effective_out>clock_timestamp() THEN RAISE EXCEPTION 'Future attendance cannot be approved'; END IF;
 NEW.approved_at=clock_timestamp();RETURN NEW;
END $$;
CREATE TRIGGER rcm_clock_correction_scope_guard BEFORE INSERT ON public.retirement_clock_correction FOR EACH ROW EXECUTE FUNCTION public.rcm_clock_correction_scope_guard();
CREATE TRIGGER rcm_clock_correction_history BEFORE UPDATE OR DELETE ON public.retirement_clock_correction FOR EACH ROW EXECUTE FUNCTION public.rcm_care_immutable_guard();
'''
def upgrade():
    context=op.get_context();bind=op.get_bind()
    if context.config.attributes.get('rcm_staff_clocking_approved') is not True:raise RuntimeError('018 prepared only; separate reviewed guarded execution approval required.')
    if context.as_sql or bind.dialect.name!='postgresql' or not bind.in_transaction():raise RuntimeError('Use the approved online external PostgreSQL transaction.')
    heads=set(bind.scalars(sa.text('SELECT version_num FROM public.alembic_version')))
    if down_revision not in heads or revision in heads:raise RuntimeError('018 requires active 017; no other branch is authorised.')
    bind.exec_driver_sql("SET LOCAL lock_timeout='5s'");bind.exec_driver_sql("SET LOCAL statement_timeout='60s'")
    bind.exec_driver_sql(DDL,execution_options={"no_parameters":True})
def downgrade():raise RuntimeError('Preserve clocking originals and audit; prepare a forward correction.')
