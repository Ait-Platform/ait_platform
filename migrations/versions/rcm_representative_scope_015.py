"""PREPARED ONLY: explicit immutable resident representative capacity/permissions."""
from alembic import op
import sqlalchemy as sa

revision = 'rcm_representative_scope_015'
down_revision = 'rcm_role_workspaces_014'
branch_labels = None
depends_on = None

DDL = r'''
CREATE TABLE public.retirement_representative_scope (
 link_id bigint PRIMARY KEY REFERENCES public.retirement_resident_access_link(id),
 capacity varchar(200) NOT NULL CHECK(length(btrim(capacity))>0),
 permissions text[] NOT NULL,
 recorded_at timestamptz NOT NULL DEFAULT now(),
 recorded_by_user_id integer NOT NULL REFERENCES public."user"(id),
 CONSTRAINT ck_rcm_representative_permissions CHECK(
  array_ndims(permissions)=1 AND cardinality(permissions) BETWEEN 1 AND 4
  AND array_position(permissions,NULL) IS NULL
  AND permissions <@ ARRAY['financial_information','care_information','activities_information','communication']::text[])
);
CREATE FUNCTION public.rcm_representative_scope_guard() RETURNS trigger LANGUAGE plpgsql AS $$
DECLARE relation_kind text;closed_at timestamptz;withdrawn_at timestamptz;
 member_status text;associated_at timestamptz;link_home integer;member_home integer;
BEGIN
 IF TG_OP<>'INSERT' THEN
  RAISE EXCEPTION 'Representative scope history is immutable; revoke its link and grant explicitly';
 END IF;
 SELECT rel.kind,link.revoked_at,rel.withdrawn_at,m.status,m.association_approved_at,
  link.organisation_id,m.organisation_id
 INTO relation_kind,closed_at,withdrawn_at,member_status,associated_at,link_home,member_home
 FROM public.retirement_resident_access_link link
 JOIN public.retirement_relationship rel ON rel.id=link.relationship_id
 JOIN public.retirement_membership m ON m.id=rel.membership_id
 WHERE link.id=NEW.link_id FOR UPDATE OF link,rel,m;
 IF NOT FOUND OR relation_kind<>'family_representative' OR closed_at IS NOT NULL
  OR withdrawn_at IS NOT NULL OR associated_at IS NULL OR link_home<>member_home
  OR (member_status IS NOT NULL AND member_status<>'active') THEN
  RAISE EXCEPTION 'A current approved resident-scoped representative link is required';
 END IF;
 RETURN NEW;
END $$;
CREATE TRIGGER rcm_representative_scope_guard BEFORE INSERT OR UPDATE OR DELETE
 ON public.retirement_representative_scope FOR EACH ROW
 EXECUTE FUNCTION public.rcm_representative_scope_guard();
'''


def upgrade():
    context = op.get_context()
    if context.config.attributes.get('rcm_representative_scope_approved') is not True:
        raise RuntimeError('015 prepared only. Separate backup, identity, guarded review and explicit approval required.')
    bind = op.get_bind()
    if context.as_sql or bind.dialect.name != 'postgresql' or not bind.in_transaction():
        raise RuntimeError('Use a separately approved online PostgreSQL transaction; no replay or stamping.')
    heads = set(bind.scalars(sa.text('SELECT version_num FROM public.alembic_version')))
    if down_revision not in heads or revision in heads:
        raise RuntimeError('015 requires active direct parent 014; stop without applying other branches.')
    if bind.scalar(sa.text("SELECT to_regclass('public.retirement_representative_scope') IS NOT NULL")):
        raise RuntimeError('Unexpected existing scope table; stop for review.')
    bind.exec_driver_sql("SET LOCAL lock_timeout='5s'")
    bind.exec_driver_sql("SET LOCAL statement_timeout='60s'")
    bind.exec_driver_sql(DDL)


def downgrade():
    raise RuntimeError('Preserve representative grant history; prepare a separately approved forward correction.')
