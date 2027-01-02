"""PREPARED ONLY: staff profiles, resident duties and confidential professional visits."""
from alembic import op
import sqlalchemy as sa

revision='rcm_staff_care_017'
down_revision='rcm_accounts_016'
branch_labels=None
depends_on=None

DDL=r'''
CREATE TABLE public.retirement_staff_profile (
 staff_id bigint PRIMARY KEY REFERENCES public.retirement_staff(id),
 organisation_id integer NOT NULL REFERENCES public.retirement_organisation(id),
 employment_type varchar(24) NOT NULL CHECK(employment_type IN ('full_time','part_time','contracted')),
 professional_kind varchar(24) NOT NULL CHECK(professional_kind IN ('none','nurse','social_worker','other')),
 professional_capacity varchar(150),registration_number varchar(100),
 verified_at timestamptz,verified_by_user_id integer REFERENCES public."user"(id),
 revision integer NOT NULL DEFAULT 1 CHECK(revision>0),
 UNIQUE(organisation_id,staff_id),CHECK((verified_at IS NULL)=(verified_by_user_id IS NULL)),
 CHECK(verified_at IS NULL OR professional_kind<>'none')
);
CREATE TABLE public.retirement_care_assignment (
 id bigserial PRIMARY KEY,organisation_id integer NOT NULL REFERENCES public.retirement_organisation(id),
 staff_id bigint NOT NULL,resident_id bigint NOT NULL,duty varchar(200) NOT NULL CHECK(length(btrim(duty))>0),
 service_kind varchar(24) NOT NULL CHECK(service_kind IN ('general','nursing','social_work','professional')),
 can_document boolean NOT NULL DEFAULT false,
 first_due timestamptz NOT NULL,time_zone varchar(80) NOT NULL,
 frequency_unit varchar(12) NOT NULL CHECK(frequency_unit IN ('once','days','weeks','months')),
 frequency_value integer NOT NULL CHECK(frequency_value BETWEEN 1 AND 3650),end_date date,
 closed_at timestamptz,closed_by_user_id integer REFERENCES public."user"(id),close_reason varchar(1000),
 created_at timestamptz NOT NULL DEFAULT now(),created_by_user_id integer NOT NULL REFERENCES public."user"(id),
 UNIQUE(organisation_id,resident_id,staff_id,id),
 FOREIGN KEY(organisation_id,staff_id) REFERENCES public.retirement_staff_profile(organisation_id,staff_id),
 FOREIGN KEY(organisation_id,resident_id) REFERENCES public.retirement_resident(organisation_id,id),
 CHECK((closed_at IS NULL)=(closed_by_user_id IS NULL)),CHECK(NOT can_document OR service_kind<>'general')
);
CREATE INDEX ix_rcm_care_assignment_home ON public.retirement_care_assignment(organisation_id,staff_id,resident_id);
CREATE TABLE public.retirement_care_visit (
 id bigserial PRIMARY KEY,organisation_id integer NOT NULL,resident_id bigint NOT NULL,staff_id bigint NOT NULL,
 assignment_id bigint NOT NULL,scheduled_at timestamptz NOT NULL,actual_at timestamptz NOT NULL,
 professional_user_id integer NOT NULL REFERENCES public."user"(id),professional_name varchar(200) NOT NULL,
 professional_capacity varchar(150),registration_number varchar(100),service_kind varchar(24) NOT NULL,
 clinical boolean NOT NULL,private_payload text,operator_recommendation text,follow_up_due date,
 recorded_at timestamptz NOT NULL DEFAULT now(),capture_key uuid NOT NULL UNIQUE,
 UNIQUE(assignment_id,scheduled_at),UNIQUE(organisation_id,resident_id,staff_id,id),
 FOREIGN KEY(organisation_id,resident_id,staff_id,assignment_id) REFERENCES public.retirement_care_assignment(organisation_id,resident_id,staff_id,id),
 CHECK((clinical AND private_payload IS NOT NULL AND private_payload LIKE 'ait-shared-v1:%') OR (NOT clinical AND private_payload IS NULL)),
 CHECK(clinical OR (operator_recommendation IS NULL AND follow_up_due IS NULL))
);
CREATE INDEX ix_rcm_care_visit_home ON public.retirement_care_visit(organisation_id,actual_at,staff_id);
CREATE TABLE public.retirement_care_addendum (
 id bigserial PRIMARY KEY,organisation_id integer NOT NULL,resident_id bigint NOT NULL,staff_id bigint NOT NULL,visit_id bigint NOT NULL,
 author_user_id integer NOT NULL REFERENCES public."user"(id),private_payload text NOT NULL CHECK(private_payload LIKE 'ait-shared-v1:%'),
 follow_up_closed boolean,recorded_at timestamptz NOT NULL DEFAULT now(),capture_key uuid NOT NULL UNIQUE,
 FOREIGN KEY(organisation_id,resident_id,staff_id,visit_id) REFERENCES public.retirement_care_visit(organisation_id,resident_id,staff_id,id)
);
CREATE INDEX ix_rcm_care_addendum_visit ON public.retirement_care_addendum(organisation_id,visit_id,id);
CREATE TABLE public.retirement_care_action (
 id bigserial PRIMARY KEY,organisation_id integer NOT NULL,resident_id bigint NOT NULL,staff_id bigint NOT NULL,visit_id bigint,assignment_id bigint NOT NULL,scheduled_at timestamptz NOT NULL,
 action_text varchar(4000) NOT NULL CHECK(length(btrim(action_text))>0),
 status varchar(16) NOT NULL CHECK(status IN ('open','in_progress','resolved')),next_action_date date,
 actor_user_id integer NOT NULL REFERENCES public."user"(id),recorded_at timestamptz NOT NULL DEFAULT now(),capture_key uuid NOT NULL UNIQUE,
 FOREIGN KEY(organisation_id,resident_id,staff_id,visit_id) REFERENCES public.retirement_care_visit(organisation_id,resident_id,staff_id,id),
 FOREIGN KEY(organisation_id,resident_id,staff_id,assignment_id) REFERENCES public.retirement_care_assignment(organisation_id,resident_id,staff_id,id)
);
CREATE INDEX ix_rcm_care_action_occurrence ON public.retirement_care_action(organisation_id,assignment_id,scheduled_at,id);
CREATE TABLE public.retirement_care_audit (
 id bigserial PRIMARY KEY,organisation_id integer NOT NULL REFERENCES public.retirement_organisation(id),
 actor_user_id integer NOT NULL REFERENCES public."user"(id),action varchar(40) NOT NULL,object_key varchar(100) NOT NULL,
 details jsonb NOT NULL,recorded_at timestamptz NOT NULL DEFAULT now(),capture_key uuid NOT NULL UNIQUE
);
CREATE TABLE public.retirement_care_output_email (
 request_key varchar(64) PRIMARY KEY,organisation_id integer NOT NULL REFERENCES public.retirement_organisation(id),
 user_id integer NOT NULL REFERENCES public."user"(id),report_digest varchar(64) NOT NULL,
 status varchar(16) NOT NULL CHECK(status IN ('attempted','accepted','uncertain')),
 created_at timestamptz NOT NULL DEFAULT now(),finished_at timestamptz
);
CREATE FUNCTION public.rcm_care_immutable_guard() RETURNS trigger LANGUAGE plpgsql AS $$
BEGIN RAISE EXCEPTION 'Preserve professional originals and audit; add a separate correction/action'; END $$;
CREATE TRIGGER rcm_care_visit_history BEFORE UPDATE OR DELETE ON public.retirement_care_visit FOR EACH ROW EXECUTE FUNCTION public.rcm_care_immutable_guard();
CREATE TRIGGER rcm_care_addendum_history BEFORE UPDATE OR DELETE ON public.retirement_care_addendum FOR EACH ROW EXECUTE FUNCTION public.rcm_care_immutable_guard();
CREATE TRIGGER rcm_care_action_history BEFORE UPDATE OR DELETE ON public.retirement_care_action FOR EACH ROW EXECUTE FUNCTION public.rcm_care_immutable_guard();
CREATE TRIGGER rcm_care_audit_history BEFORE UPDATE OR DELETE ON public.retirement_care_audit FOR EACH ROW EXECUTE FUNCTION public.rcm_care_immutable_guard();
CREATE FUNCTION public.rcm_staff_profile_scope_guard() RETURNS trigger LANGUAGE plpgsql AS $$
DECLARE staff_home integer;
BEGIN
 IF TG_OP='DELETE' THEN RAISE EXCEPTION 'Preserve staff profile history'; END IF;
 SELECT organisation_id INTO staff_home FROM public.retirement_staff WHERE id=NEW.staff_id;
 IF staff_home IS DISTINCT FROM NEW.organisation_id THEN RAISE EXCEPTION 'Staff profile must use the same home'; END IF;
 IF TG_OP='UPDATE' THEN
  IF ROW(NEW.staff_id,NEW.organisation_id) IS DISTINCT FROM ROW(OLD.staff_id,OLD.organisation_id)
   OR NEW.revision<>OLD.revision+1 THEN RAISE EXCEPTION 'Staff profile identity/revision is protected'; END IF;
 END IF;RETURN NEW;
END $$;
CREATE TRIGGER rcm_staff_profile_scope_guard BEFORE INSERT OR UPDATE OR DELETE ON public.retirement_staff_profile FOR EACH ROW EXECUTE FUNCTION public.rcm_staff_profile_scope_guard();
CREATE FUNCTION public.rcm_care_assignment_guard() RETURNS trigger LANGUAGE plpgsql AS $$
DECLARE p public.retirement_staff_profile%ROWTYPE;staff_status text;
BEGIN
 IF TG_OP='DELETE' THEN RAISE EXCEPTION 'Preserve assigned duties; close explicitly'; END IF;
 IF TG_OP='UPDATE' THEN
  IF ROW(NEW.id,NEW.organisation_id,NEW.staff_id,NEW.resident_id,NEW.duty,NEW.service_kind,NEW.can_document,NEW.first_due,NEW.time_zone,NEW.frequency_unit,NEW.frequency_value,NEW.end_date,NEW.created_at,NEW.created_by_user_id)
   IS DISTINCT FROM ROW(OLD.id,OLD.organisation_id,OLD.staff_id,OLD.resident_id,OLD.duty,OLD.service_kind,OLD.can_document,OLD.first_due,OLD.time_zone,OLD.frequency_unit,OLD.frequency_value,OLD.end_date,OLD.created_at,OLD.created_by_user_id)
   OR OLD.closed_at IS NOT NULL OR NEW.closed_at IS NULL OR NULLIF(btrim(NEW.close_reason),'') IS NULL THEN
   RAISE EXCEPTION 'Amend duties by closing and creating a new assignment'; END IF;RETURN NEW;
 END IF;
 SELECT * INTO p FROM public.retirement_staff_profile WHERE organisation_id=NEW.organisation_id AND staff_id=NEW.staff_id;
 SELECT status INTO staff_status FROM public.retirement_staff WHERE id=NEW.staff_id AND organisation_id=NEW.organisation_id;
 IF staff_status IS DISTINCT FROM 'Active' THEN RAISE EXCEPTION 'An active staff record is required'; END IF;
 IF NEW.can_document AND (p.verified_at IS NULL OR NOT
  ((p.professional_kind='nurse' AND NEW.service_kind='nursing') OR (p.professional_kind='social_worker' AND NEW.service_kind='social_work')
   OR (p.professional_kind='other' AND NEW.service_kind='professional'))) THEN
  RAISE EXCEPTION 'Clinical documentation requires explicitly verified professional capacity'; END IF;
 RETURN NEW;
END $$;
CREATE TRIGGER rcm_care_assignment_guard BEFORE INSERT OR UPDATE OR DELETE ON public.retirement_care_assignment FOR EACH ROW EXECUTE FUNCTION public.rcm_care_assignment_guard();
CREATE FUNCTION public.rcm_care_visit_scope_guard() RETURNS trigger LANGUAGE plpgsql AS $$
DECLARE a public.retirement_care_assignment%ROWTYPE;p public.retirement_staff_profile%ROWTYPE;linked_uid integer;staff_status text;eligible boolean;
BEGIN
 SELECT * INTO a FROM public.retirement_care_assignment WHERE id=NEW.assignment_id AND organisation_id=NEW.organisation_id FOR UPDATE;
 IF NOT FOUND OR a.closed_at IS NOT NULL OR ROW(a.resident_id,a.staff_id,a.can_document,a.service_kind)
  IS DISTINCT FROM ROW(NEW.resident_id,NEW.staff_id,NEW.clinical,NEW.service_kind) THEN RAISE EXCEPTION 'Visit assignment scope differs'; END IF;
 SELECT ait_user_id,status INTO linked_uid,staff_status FROM public.retirement_staff WHERE id=a.staff_id AND organisation_id=a.organisation_id;
 IF linked_uid IS DISTINCT FROM NEW.professional_user_id OR staff_status IS DISTINCT FROM 'Active' THEN RAISE EXCEPTION 'The attending account must be the active linked staff member'; END IF;
 SELECT EXISTS(SELECT 1 FROM public.retirement_membership m JOIN public.retirement_relationship rel ON rel.membership_id=m.id
  JOIN public.retirement_staff_role_assignment duties ON duties.relationship_id=rel.id JOIN public.retirement_role role ON role.id=duties.role_id
  WHERE m.organisation_id=NEW.organisation_id AND m.user_id=NEW.professional_user_id AND m.association_approved_at IS NOT NULL
   AND (m.status IS NULL OR m.status='active') AND rel.kind='staff' AND rel.withdrawn_at IS NULL AND duties.withdrawn_at IS NULL
   AND role.code IN ('facility_manager','care_staff','administration_reception','finance','kitchen_catering')
   AND (NOT NEW.clinical OR role.code='care_staff')) INTO eligible;
 IF NOT eligible THEN RAISE EXCEPTION 'Current home-specific Staff duties are required'; END IF;
 IF NEW.clinical THEN
  SELECT * INTO p FROM public.retirement_staff_profile WHERE staff_id=a.staff_id AND organisation_id=a.organisation_id;
  IF p.verified_at IS NULL OR NOT ((p.professional_kind='nurse' AND a.service_kind='nursing') OR
   (p.professional_kind='social_worker' AND a.service_kind='social_work') OR (p.professional_kind='other' AND a.service_kind='professional')) THEN
   RAISE EXCEPTION 'Professional verification is required'; END IF;
 END IF;RETURN NEW;
END $$;
CREATE TRIGGER rcm_care_visit_scope_guard BEFORE INSERT ON public.retirement_care_visit FOR EACH ROW EXECUTE FUNCTION public.rcm_care_visit_scope_guard();
CREATE FUNCTION public.rcm_care_addendum_author_guard() RETURNS trigger LANGUAGE plpgsql AS $$
DECLARE author integer;
BEGIN
 SELECT professional_user_id INTO author FROM public.retirement_care_visit WHERE id=NEW.visit_id AND organisation_id=NEW.organisation_id AND clinical;
 IF author IS DISTINCT FROM NEW.author_user_id THEN RAISE EXCEPTION 'Only the original professional may append a private correction'; END IF;RETURN NEW;
END $$;
CREATE TRIGGER rcm_care_addendum_author_guard BEFORE INSERT ON public.retirement_care_addendum FOR EACH ROW EXECUTE FUNCTION public.rcm_care_addendum_author_guard();
CREATE FUNCTION public.rcm_care_action_scope_guard() RETURNS trigger LANGUAGE plpgsql AS $$
BEGIN
 IF NEW.visit_id IS NOT NULL AND NOT EXISTS(SELECT 1 FROM public.retirement_care_visit WHERE id=NEW.visit_id
  AND organisation_id=NEW.organisation_id AND assignment_id=NEW.assignment_id AND scheduled_at=NEW.scheduled_at) THEN
  RAISE EXCEPTION 'Operator action must refer to the same duty occurrence'; END IF;RETURN NEW;
END $$;
CREATE TRIGGER rcm_care_action_scope_guard BEFORE INSERT ON public.retirement_care_action FOR EACH ROW EXECUTE FUNCTION public.rcm_care_action_scope_guard();
'''


def upgrade():
    context=op.get_context()
    if context.config.attributes.get('rcm_staff_care_approved') is not True:
        raise RuntimeError('017 prepared only: verified backup, exact preservation preflight, guarded wrapper and separate approval required.')
    bind=op.get_bind()
    if context.as_sql or bind.dialect.name!='postgresql' or not bind.in_transaction():raise RuntimeError('Use an approved online PostgreSQL transaction.')
    heads=set(bind.scalars(sa.text('SELECT version_num FROM public.alembic_version')))
    if down_revision not in heads or revision in heads:raise RuntimeError('017 requires active 016 only.')
    if bind.scalar(sa.text("SELECT to_regclass('public.retirement_staff_profile') IS NOT NULL OR to_regclass('public.retirement_care_visit') IS NOT NULL")):raise RuntimeError('Unexpected existing care schema; stop for review.')
    bind.exec_driver_sql("SET LOCAL lock_timeout='5s'");bind.exec_driver_sql("SET LOCAL statement_timeout='60s'")
    bind.exec_driver_sql(DDL,execution_options={"no_parameters":True})


def downgrade():raise RuntimeError('Preserve professional originals and audit history; prepare a forward correction.')
