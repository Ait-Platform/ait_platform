"""PREPARED ONLY: RCM scoped access decisions, resident links and staff capture."""
import hashlib
from alembic import op
import sqlalchemy as sa

revision='rcm_role_workspaces_014'
down_revision='rcm_home_administration_013'
branch_labels=None
depends_on=None

DDL=r'''
ALTER TABLE public.retirement_relationship DROP CONSTRAINT ck_retirement_relationship_kind;
ALTER TABLE public.retirement_relationship ADD CONSTRAINT ck_retirement_relationship_kind
 CHECK(kind IN ('staff','resident','family_representative','prospective_resident','visitor'));
ALTER TABLE public.retirement_join_request DROP CONSTRAINT retirement_join_request_relationship_kind_check;
ALTER TABLE public.retirement_join_request ADD CONSTRAINT retirement_join_request_relationship_kind_check
 CHECK(relationship_kind IN ('staff','resident','family_representative','prospective_resident','visitor'));
ALTER TABLE public.retirement_join_request
 ADD COLUMN decision varchar(16), ADD COLUMN reviewed_at timestamptz,
 ADD COLUMN reviewed_by_user_id integer REFERENCES public."user"(id),
 ADD COLUMN review_history jsonb NOT NULL DEFAULT '[]'::jsonb,
 ADD COLUMN revision integer NOT NULL DEFAULT 0,
 ADD CONSTRAINT ck_rcm_request_decision CHECK(decision IN ('approve','decline')),
 ADD CONSTRAINT ck_rcm_request_history CHECK(jsonb_typeof(review_history)='array' AND revision>=0 AND jsonb_array_length(review_history)=revision),
 ADD CONSTRAINT ck_rcm_request_review_pair CHECK
  ((decision IS NULL AND reviewed_at IS NULL AND reviewed_by_user_id IS NULL AND revision=0)
   OR (decision IS NOT NULL AND reviewed_at IS NOT NULL AND reviewed_by_user_id IS NOT NULL AND revision>0));
CREATE TABLE public.retirement_staff (
 id bigserial PRIMARY KEY, organisation_id integer NOT NULL REFERENCES public.retirement_organisation(id),
 name varchar(200) NOT NULL CHECK(length(btrim(name))>0),job_title varchar(150),telephone varchar(50),email varchar(254),
 ait_user_id integer REFERENCES public."user"(id),status varchar(16) NOT NULL DEFAULT 'Active' CHECK(status IN ('Active','Inactive')),
 capture_key uuid NOT NULL UNIQUE,revision integer NOT NULL DEFAULT 1 CHECK(revision>0),
 created_at timestamptz NOT NULL DEFAULT now(),updated_at timestamptz NOT NULL DEFAULT now(),
 created_by_user_id integer NOT NULL REFERENCES public."user"(id),updated_by_user_id integer NOT NULL REFERENCES public."user"(id)
);
CREATE INDEX ix_rcm_staff_home ON public.retirement_staff(organisation_id,name);
CREATE UNIQUE INDEX uq_rcm_staff_home_user ON public.retirement_staff(organisation_id,ait_user_id) WHERE ait_user_id IS NOT NULL;
CREATE TABLE public.retirement_resident_access_link (
 id bigserial PRIMARY KEY,organisation_id integer NOT NULL REFERENCES public.retirement_organisation(id),
 resident_id bigint NOT NULL,relationship_id integer NOT NULL REFERENCES public.retirement_relationship(id),
 granted_at timestamptz NOT NULL DEFAULT now(),granted_by_user_id integer NOT NULL REFERENCES public."user"(id),
 revoked_at timestamptz,revoked_by_user_id integer REFERENCES public."user"(id),
 CONSTRAINT fk_rcm_access_resident_home FOREIGN KEY(organisation_id,resident_id) REFERENCES public.retirement_resident(organisation_id,id),
 CONSTRAINT ck_rcm_access_revocation CHECK((revoked_at IS NULL)=(revoked_by_user_id IS NULL) AND (revoked_at IS NULL OR revoked_at>=granted_at))
);
CREATE UNIQUE INDEX uq_rcm_resident_access_active ON public.retirement_resident_access_link(relationship_id,resident_id) WHERE revoked_at IS NULL;
CREATE INDEX ix_rcm_resident_access_home ON public.retirement_resident_access_link(organisation_id,resident_id);
CREATE FUNCTION public.rcm_request_review_history_guard() RETURNS trigger LANGUAGE plpgsql AS $$
BEGIN
 IF TG_OP='DELETE' THEN RAISE EXCEPTION 'Preserve access requests and decision history'; END IF;
 IF TG_OP='INSERT' THEN
  IF NEW.decision IS NOT NULL OR NEW.revision<>0 OR NEW.review_history<>'[]'::jsonb THEN
   RAISE EXCEPTION 'New access requests cannot carry prior approval'; END IF;
  RETURN NEW;
 END IF;
 IF ROW(NEW.waiting_user_id,NEW.organisation_id,NEW.relationship_kind,NEW.requested_at)
  IS DISTINCT FROM ROW(OLD.waiting_user_id,OLD.organisation_id,OLD.relationship_kind,OLD.requested_at)
  OR NEW.revision<>OLD.revision+1 OR jsonb_array_length(NEW.review_history)<>jsonb_array_length(OLD.review_history)+1
  OR (NEW.review_history-(jsonb_array_length(NEW.review_history)-1)) IS DISTINCT FROM OLD.review_history THEN
  RAISE EXCEPTION 'Request identity is permanent and review history is append-only'; END IF;
 IF (NEW.review_history -> -1 ->> 'decision') IS DISTINCT FROM NEW.decision
  OR (NEW.review_history -> -1 ->> 'actor_user_id')::integer IS DISTINCT FROM NEW.reviewed_by_user_id
  OR (NEW.review_history -> -1 ->> 'reviewed_at')::timestamptz IS DISTINCT FROM NEW.reviewed_at
  OR NULLIF(btrim(NEW.review_history -> -1 ->> 'reason'),'') IS NULL THEN
  RAISE EXCEPTION 'Review audit does not match the explicit decision'; END IF;
 RETURN NEW;
END $$;
CREATE TRIGGER rcm_request_review_history_guard BEFORE INSERT OR UPDATE OR DELETE ON public.retirement_join_request
 FOR EACH ROW EXECUTE FUNCTION public.rcm_request_review_history_guard();
CREATE FUNCTION public.rcm_staff_identity_guard() RETURNS trigger LANGUAGE plpgsql AS $$
BEGIN
 IF TG_OP='DELETE' THEN RAISE EXCEPTION 'Preserve staff history; update status instead'; END IF;
 IF ROW(NEW.id,NEW.organisation_id,NEW.capture_key,NEW.created_at,NEW.created_by_user_id)
  IS DISTINCT FROM ROW(OLD.id,OLD.organisation_id,OLD.capture_key,OLD.created_at,OLD.created_by_user_id)
  OR NEW.revision<>OLD.revision+1 THEN RAISE EXCEPTION 'Staff identity is permanent; revision must advance once'; END IF;
 RETURN NEW;
END $$;
CREATE TRIGGER rcm_staff_identity_guard BEFORE UPDATE OR DELETE ON public.retirement_staff FOR EACH ROW EXECUTE FUNCTION public.rcm_staff_identity_guard();
CREATE FUNCTION public.rcm_resident_access_link_guard() RETURNS trigger LANGUAGE plpgsql AS $$
DECLARE scope_home integer;relationship_kind text;closed_at timestamptz;member_status text;association_date timestamptz;
BEGIN
 IF TG_OP='DELETE' THEN RAISE EXCEPTION 'Preserve resident access history; revoke explicitly'; END IF;
 IF TG_OP='UPDATE' THEN
  IF ROW(NEW.id,NEW.organisation_id,NEW.resident_id,NEW.relationship_id,NEW.granted_at,NEW.granted_by_user_id)
   IS DISTINCT FROM ROW(OLD.id,OLD.organisation_id,OLD.resident_id,OLD.relationship_id,OLD.granted_at,OLD.granted_by_user_id)
   OR OLD.revoked_at IS NOT NULL OR NEW.revoked_at IS NULL THEN RAISE EXCEPTION 'Resident links are permanent; only an explicit revocation is allowed'; END IF;
  RETURN NEW;
 END IF;
 SELECT m.organisation_id,rel.kind,rel.withdrawn_at,m.status,m.association_approved_at
  INTO scope_home,relationship_kind,closed_at,member_status,association_date
  FROM public.retirement_relationship rel JOIN public.retirement_membership m ON m.id=rel.membership_id
  WHERE rel.id=NEW.relationship_id FOR UPDATE OF rel,m;
 IF NOT FOUND OR scope_home<>NEW.organisation_id OR relationship_kind NOT IN ('resident','family_representative')
  OR closed_at IS NOT NULL OR association_date IS NULL OR member_status IN ('pending','denied','disabled') OR NEW.revoked_at IS NOT NULL THEN
  RAISE EXCEPTION 'A current approved home-scoped resident/family relationship is required'; END IF;
 IF relationship_kind='resident' AND EXISTS(SELECT 1 FROM public.retirement_resident_access_link WHERE relationship_id=NEW.relationship_id AND revoked_at IS NULL) THEN
  RAISE EXCEPTION 'Resident access must identify exactly one existing resident'; END IF;
 RETURN NEW;
END $$;
CREATE TRIGGER rcm_resident_access_link_guard BEFORE INSERT OR UPDATE OR DELETE ON public.retirement_resident_access_link
 FOR EACH ROW EXECUTE FUNCTION public.rcm_resident_access_link_guard();
'''


def need(value,message):
 if not value:raise RuntimeError(message)


def fingerprints(bind,columns):
 q=bind.dialect.identifier_preparer.quote;result={}
 for table,names in columns.items():
  digest=hashlib.sha256();count=0
  query=sa.text('SELECT row_to_json(r)::text FROM (SELECT '+','.join(q(name) for name in names)+' FROM public.'+q(table)+') r ORDER BY 1').execution_options(stream_results=True)
  for value in bind.scalars(query):
   raw=value.encode();digest.update(len(raw).to_bytes(8,'big'));digest.update(raw);count+=1
  result[table]=(count,digest.hexdigest())
 return result


def upgrade():
 context=op.get_context()
 need(context.config.attributes.get('rcm_role_workspaces_approved') is True,'014 is prepared only. Fresh backup, verified identity, exact schema/preservation review and separate 014-only approval required.')
 bind=op.get_bind();need(not context.as_sql and bind.dialect.name=='postgresql' and bind.in_transaction(),'Use the separately approved online PostgreSQL transaction; no replay or stamping.')
 bind.exec_driver_sql("SET LOCAL lock_timeout='5s'");bind.exec_driver_sql("SET LOCAL statement_timeout='60s'")
 heads=set(bind.scalars(sa.text('SELECT version_num FROM public.alembic_version')))
 need(down_revision in heads and revision not in heads,'014 requires active direct parent 013.')
 inspector=sa.inspect(bind);tables=inspector.get_table_names(schema='public')
 need(not {'retirement_staff','retirement_resident_access_link'}&set(tables),'Unexpected existing 014 tables; stop for review.')
 need(not {'decision','reviewed_at','reviewed_by_user_id','review_history','revision'}&{row['name'] for row in inspector.get_columns('retirement_join_request',schema='public')},'Unexpected 014 request columns; stop for review.')
 for table,name in [('retirement_relationship','ck_retirement_relationship_kind'),('retirement_join_request','retirement_join_request_relationship_kind_check')]:
  definition=bind.scalar(sa.text('SELECT pg_get_constraintdef(oid,true) FROM pg_constraint WHERE conrelid=to_regclass(:table) AND conname=:name'),dict(table='public.'+table,name=name))
  need(definition is not None and all(kind in definition for kind in ('staff','resident','family_representative')) and 'prospective_resident' not in definition and 'visitor' not in definition,'Original relationship/request check differs; stop for review.')
 protected=sorted(table for table in tables if table.startswith('retirement_') or table=='user');q=bind.dialect.identifier_preparer.quote
 bind.exec_driver_sql('LOCK TABLE '+','.join('public.'+q(table) for table in protected)+' IN SHARE ROW EXCLUSIVE MODE')
 cols={table:[row['name'] for row in inspector.get_columns(table,schema='public')] for table in protected}
 before=fingerprints(bind,cols)
 nn=list(bind.execute(sa.text("SELECT conrelid::regclass::text,conname,convalidated,pg_get_constraintdef(oid,true) FROM pg_constraint WHERE contype='n' AND connamespace='public'::regnamespace ORDER BY 1,2")))
 bind.exec_driver_sql(DDL)
 need(fingerprints(bind,cols)==before,'014 changed original records; rollback required.')
 after_nn=list(bind.execute(sa.text("SELECT conrelid::regclass::text,conname,convalidated,pg_get_constraintdef(oid,true) FROM pg_constraint WHERE contype='n' AND connamespace='public'::regnamespace ORDER BY 1,2")))
 need(all(row in after_nn for row in nn),'An existing PostgreSQL 18 NOT NULL record changed; rollback required.')
 need(set(bind.scalars(sa.text('SELECT version_num FROM public.alembic_version')))==heads,'Unrelated tracking changed inside 014.')
 # Approved outer runner must compare full schema separately from original-column
 # fingerprints, preserve sequence state/heads and verify before one commit.


def downgrade():raise RuntimeError('Preserve staff and access decision/link history. Prepare a separately approved forward correction.')
