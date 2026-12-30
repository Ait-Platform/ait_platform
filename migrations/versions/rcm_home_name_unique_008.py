"""Prepared only: race-safe canonical home-name claims; preserve legacy duplicates."""
from alembic import op
import sqlalchemy as sa
revision='rcm_home_name_unique_008'
down_revision='rcm_home_subscription_007'
branch_labels=None
depends_on=None
DDL=r"""
-- PREPARED ONLY, requires verified identity, backup and explicit execution approval.
-- All original homes, names, users, wallets, payments and grants remain unchanged.
CREATE FUNCTION public.rcm_home_name_key(value text) RETURNS text
 LANGUAGE sql IMMUTABLE STRICT PARALLEL SAFE AS $$
 SELECT pg_catalog.casefold(btrim(regexp_replace(value,
 U&'[\0009-\000D\001C-\0020\0085\00A0\1680\2000-\200A\2028\2029\202F\205F\3000]+',
 ' ', 'g')) COLLATE pg_catalog."pg_unicode_fast")
$$;
LOCK TABLE public.retirement_organisation IN SHARE ROW EXCLUSIVE MODE;
DO $$ BEGIN
 IF EXISTS(SELECT 1 FROM public.retirement_organisation WHERE public.rcm_home_name_key(name)='') THEN
  RAISE EXCEPTION 'Blank normalised legacy home name requires review; no names changed';
 END IF;
END $$;
CREATE TABLE public.retirement_home_name_claim (
 name_key text COLLATE "C" PRIMARY KEY CHECK(length(name_key)>0),
 organisation_id integer UNIQUE REFERENCES public.retirement_organisation(id) ON DELETE CASCADE,
 legacy_conflict boolean NOT NULL DEFAULT false,
 CHECK((legacy_conflict AND organisation_id IS NULL) OR (NOT legacy_conflict AND organisation_id IS NOT NULL))
);
-- Duplicate legacy groups reserve the name without choosing either record as canonical.
INSERT INTO public.retirement_home_name_claim(name_key,organisation_id,legacy_conflict)
 SELECT key_value,CASE WHEN count(*)=1 THEN min(id) ELSE NULL END,count(*)>1
 FROM (SELECT id,public.rcm_home_name_key(name) COLLATE "C" AS key_value FROM public.retirement_organisation) names GROUP BY key_value;
CREATE FUNCTION public.rcm_guard_home_name() RETURNS trigger LANGUAGE plpgsql AS $$
DECLARE key_value text;
BEGIN
 key_value:=public.rcm_home_name_key(NEW.name);
 IF key_value IS NULL OR key_value='' THEN
  RAISE EXCEPTION 'Retirement home name is required' USING ERRCODE='23514';
 END IF;
 IF TG_OP='UPDATE' THEN
  IF key_value COLLATE "C"=public.rcm_home_name_key(OLD.name) COLLATE "C" THEN RETURN NEW; END IF;
  UPDATE public.retirement_home_name_claim SET name_key=key_value WHERE organisation_id=NEW.id;
  IF FOUND THEN RETURN NEW; END IF;
 END IF;
 INSERT INTO public.retirement_home_name_claim(name_key,organisation_id,legacy_conflict) VALUES(key_value,NEW.id,false);
 RETURN NEW;
END $$;
CREATE TRIGGER rcm_home_name_unique AFTER INSERT OR UPDATE OF name ON public.retirement_organisation
 FOR EACH ROW EXECUTE FUNCTION public.rcm_guard_home_name();
"""


def upgrade():
    if not op.get_context().config.attributes.get('rcm_home_name_unique_approved'):
        raise RuntimeError('008 requires verified identity, backup, catalog/duplicate review and explicit approval')
    bind=op.get_bind()
    if bind.dialect.name!='postgresql' or bind.dialect.server_version_info<(18,0):
        raise RuntimeError('Reviewed Unicode casefold implementation requires PostgreSQL18+')
    if bind.scalar(sa.text("SHOW server_encoding"))!='UTF8':raise RuntimeError('UTF8 required')
    if not bind.scalar(sa.text("""SELECT EXISTS(SELECT 1 FROM pg_catalog.pg_collation c
        JOIN pg_catalog.pg_namespace n ON n.oid=c.collnamespace
        WHERE n.nspname='pg_catalog' AND c.collname='pg_unicode_fast'
        AND c.collprovider='b' AND c.collencoding=pg_catalog.pg_char_to_encoding('UTF8')
        AND c.colllocale='PG_UNICODE_FAST' AND c.collisdeterministic)""")):
        raise RuntimeError('Required pg_catalog.pg_unicode_fast collation must be built-in, deterministic, UTF8 and use locale PG_UNICODE_FAST; stop for catalogue review')
    inspector=sa.inspect(bind)
    if not inspector.has_table('retirement_organisation',schema='public'):raise RuntimeError('Verified home identity prerequisite missing')
    if inspector.has_table('retirement_home_name_claim',schema='public') or bind.scalar(sa.text("SELECT to_regprocedure('public.rcm_home_name_key(text)') IS NOT NULL")):
        raise RuntimeError('Unexpected pre-existing/partial008 state; review without resetting')
    op.execute(sa.text(DDL))


def downgrade():raise RuntimeError('Forward-only: preserve canonical name reservations and legacy conflict evidence')
