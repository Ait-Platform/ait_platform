"""PREPARED ONLY: reusable RCM operating entities and progressive home details."""
import hashlib
from alembic import op
import sqlalchemy as sa

revision = 'rcm_home_administration_013'
down_revision = 'rcm_resident_reference_012'
branch_labels = None
depends_on = None

HOME_COLUMNS = ('operating_entity_id','property_tenure','property_owners','property_ownership_details')
NEW_TABLES = ('retirement_operating_entity','retirement_entity_director')

DDL = r'''
CREATE TABLE public.retirement_operating_entity (
 id bigserial PRIMARY KEY,
 managed_by_user_id integer NOT NULL REFERENCES public."user"(id),
 name varchar(200), entity_type varchar(40), registration_number varchar(100),
 country_code varchar(2) NOT NULL,
 registration_key text GENERATED ALWAYS AS
  (NULLIF(regexp_replace(upper(registration_number),'[^A-Z0-9]','','g'),'')) STORED,
 revision integer NOT NULL DEFAULT 1,
 created_at timestamptz NOT NULL DEFAULT now(), updated_at timestamptz NOT NULL DEFAULT now(),
 created_by_user_id integer NOT NULL REFERENCES public."user"(id),
 updated_by_user_id integer NOT NULL REFERENCES public."user"(id),
 CONSTRAINT ck_rcm_entity_content CHECK
  (NULLIF(btrim(name),'') IS NOT NULL OR NULLIF(btrim(entity_type),'') IS NOT NULL OR NULLIF(btrim(registration_number),'') IS NOT NULL),
 CONSTRAINT ck_rcm_entity_type CHECK
  (entity_type IS NULL OR entity_type IN ('NPC','Private Company','Sole Proprietor','Partnership','Trust','Other')),
 CONSTRAINT ck_rcm_entity_country CHECK (country_code ~ '^[A-Z]{2}$'),
 CONSTRAINT ck_rcm_entity_revision CHECK (revision>0)
);
CREATE INDEX ix_rcm_entity_manager ON public.retirement_operating_entity(managed_by_user_id);
CREATE UNIQUE INDEX uq_rcm_entity_registration ON public.retirement_operating_entity
 (managed_by_user_id,country_code,registration_key) WHERE registration_key IS NOT NULL;
CREATE TABLE public.retirement_entity_director (
 id bigserial PRIMARY KEY,
 entity_id bigint NOT NULL REFERENCES public.retirement_operating_entity(id),
 full_name varchar(200) NOT NULL,
 name_key text COLLATE "C" GENERATED ALWAYS AS (public.rcm_home_name_key(full_name)) STORED NOT NULL,
 capacity varchar(40) NOT NULL DEFAULT 'Director', telephone varchar(50), email varchar(254),
 revision integer NOT NULL DEFAULT 1,
 created_at timestamptz NOT NULL DEFAULT now(), updated_at timestamptz NOT NULL DEFAULT now(),
 created_by_user_id integer NOT NULL REFERENCES public."user"(id),
 updated_by_user_id integer NOT NULL REFERENCES public."user"(id),
 removed_at timestamptz, removed_by_user_id integer REFERENCES public."user"(id),
 CONSTRAINT ck_rcm_director_name CHECK (length(name_key)>0),
 CONSTRAINT ck_rcm_director_capacity CHECK (capacity IN ('Director','Proprietor','Trustee','Member','Other')),
 CONSTRAINT ck_rcm_director_revision CHECK (revision>0),
 CONSTRAINT ck_rcm_director_removal CHECK ((removed_at IS NULL)=(removed_by_user_id IS NULL))
);
CREATE UNIQUE INDEX uq_rcm_entity_director_active ON public.retirement_entity_director
 (entity_id,name_key,capacity) WHERE removed_at IS NULL;
ALTER TABLE public.retirement_organisation
 ADD COLUMN operating_entity_id bigint,
 ADD COLUMN property_tenure varchar(32),
 ADD COLUMN property_owners text,
 ADD COLUMN property_ownership_details text,
 ADD CONSTRAINT fk_rcm_home_operating_entity FOREIGN KEY (operating_entity_id) REFERENCES public.retirement_operating_entity(id),
 ADD CONSTRAINT ck_rcm_home_property_tenure CHECK (property_tenure IS NULL OR property_tenure IN ('Owned','Leased','Other')),
 ADD CONSTRAINT ck_rcm_home_property_owners CHECK (length(property_owners)<=2000),
 ADD CONSTRAINT ck_rcm_home_property_details CHECK (length(property_ownership_details)<=4000);
CREATE INDEX ix_rcm_home_operating_entity ON public.retirement_organisation(operating_entity_id) WHERE operating_entity_id IS NOT NULL;
CREATE FUNCTION public.rcm_entity_permanent_identity()
RETURNS trigger LANGUAGE plpgsql AS $$
BEGIN
 IF TG_OP='DELETE' THEN RAISE EXCEPTION 'Preserve operating entity history'; END IF;
 IF NEW.id IS DISTINCT FROM OLD.id OR NEW.managed_by_user_id IS DISTINCT FROM OLD.managed_by_user_id
  OR NEW.created_at IS DISTINCT FROM OLD.created_at OR NEW.created_by_user_id IS DISTINCT FROM OLD.created_by_user_id THEN
  RAISE EXCEPTION 'Operating entity identity and registry authority are permanent';
 END IF;
 RETURN NEW;
END $$;
CREATE TRIGGER rcm_entity_permanent_identity BEFORE UPDATE OR DELETE ON public.retirement_operating_entity
 FOR EACH ROW EXECUTE FUNCTION public.rcm_entity_permanent_identity();
CREATE FUNCTION public.rcm_director_permanent_identity()
RETURNS trigger LANGUAGE plpgsql AS $$
BEGIN
 IF TG_OP='DELETE' THEN RAISE EXCEPTION 'Remove from the current register without deleting history'; END IF;
 IF NEW.id IS DISTINCT FROM OLD.id OR NEW.entity_id IS DISTINCT FROM OLD.entity_id
  OR NEW.created_at IS DISTINCT FROM OLD.created_at OR NEW.created_by_user_id IS DISTINCT FROM OLD.created_by_user_id THEN
  RAISE EXCEPTION 'Director identity and entity association are permanent';
 END IF;
 IF OLD.removed_at IS NOT NULL THEN RAISE EXCEPTION 'Preserve removed director history'; END IF;
 RETURN NEW;
END $$;
CREATE TRIGGER rcm_director_permanent_identity BEFORE UPDATE OR DELETE ON public.retirement_entity_director
 FOR EACH ROW EXECUTE FUNCTION public.rcm_director_permanent_identity();
'''


def need(condition, message):
    if not condition:
        raise RuntimeError(message)


def fingerprints(bind, columns):
    """Hash original columns only; schema comparison is a separate approval check."""
    quote = bind.dialect.identifier_preparer.quote
    result = {}
    for table, names in columns.items():
        selected = ','.join(quote(name) for name in names)
        query = sa.text('SELECT row_to_json(r)::text FROM (SELECT '+selected+' FROM public.'+quote(table)+') r ORDER BY 1').execution_options(stream_results=True)
        digest, count = hashlib.sha256(), 0
        for row in bind.scalars(query):
            value = row.encode('utf-8')
            digest.update(len(value).to_bytes(8,'big')); digest.update(value); count += 1
        result[table] = (count,digest.hexdigest())
    return result


def upgrade():
    context = op.get_context()
    need(context.config.attributes.get('rcm_home_administration_approved') is True,
         '013 is prepared only. Verified identity, fresh backup, read-only preflight and separate 013-only execution approval required.')
    bind = op.get_bind()
    need(not context.as_sql and bind.dialect.name=='postgresql' and bind.in_transaction(),
         'Use the separately reviewed online PostgreSQL transaction; no offline replay or stamping.')
    bind.exec_driver_sql("SET LOCAL lock_timeout='5s'")
    bind.exec_driver_sql("SET LOCAL statement_timeout='60s'")
    heads = set(bind.scalars(sa.text('SELECT version_num FROM public.alembic_version')))
    need(down_revision in heads and revision not in heads, '013 requires active direct parent 012, without prior 013.')
    inspector = sa.inspect(bind)
    tables = inspector.get_table_names(schema='public')
    need(not set(NEW_TABLES)&set(tables),'Unexpected existing 013 tables; stop for review.')
    need(not set(HOME_COLUMNS)&{row['name'] for row in inspector.get_columns('retirement_organisation',schema='public')},
         'Unexpected existing 013 home columns; stop for review.')
    need(bind.scalar(sa.text("SELECT provolatile='i' FROM pg_proc WHERE oid=to_regprocedure('public.rcm_home_name_key(text)')")) is True,
         'Reviewed 008 immutable name normalisation function required.')
    for name in ('rcm_entity_permanent_identity','rcm_director_permanent_identity'):
        need(bind.scalar(sa.text('SELECT to_regprocedure(:name) IS NULL'),dict(name='public.'+name+'()')) is True,
             'Unexpected existing 013 function; stop for review.')
    protected = sorted(table for table in tables if table.startswith('retirement_') or table=='user')
    # Lock protected records while taking and verifying the original-value snapshot.
    # No DML/backfill is part of 013; any original record difference is forbidden.
    quote = bind.dialect.identifier_preparer.quote
    bind.exec_driver_sql('LOCK TABLE '+','.join('public.'+quote(table) for table in protected)+' IN SHARE ROW EXCLUSIVE MODE')
    columns = {table:[row['name'] for row in inspector.get_columns(table,schema='public')] for table in protected}
    before = fingerprints(bind,columns)
    bind.exec_driver_sql(DDL)
    need(fingerprints(bind,columns)==before, '013 changed original records; rollback required.')
    for table in NEW_TABLES:
        need(bind.scalar(sa.text('SELECT count(*) FROM public.'+quote(table)))==0,'Unexpected new registry records during activation.')
    need(bind.scalar(sa.text('SELECT count(*) FROM public.retirement_organisation WHERE '+ ' OR '.join(quote(name)+' IS NOT NULL' for name in HOME_COLUMNS)))==0,
         'New home details must remain uncaptured during activation.')
    need(set(bind.scalars(sa.text('SELECT version_num FROM public.alembic_version')))==heads,
         'Unexpected revision changes within 013; rollback required.')
    # The approved outer runner verifies exact catalogue deltas (including PG18
    # NOT NULL constraints), sequence state and 013-only tracking before commit.


def downgrade():
    raise RuntimeError('013 preserves shared legal and director history. No destructive downgrade; prepare a separately approved forward correction.')
