"""PREPARED ONLY: freeze a first-name prefix plus the permanent internal resident ID."""
import hashlib

from alembic import op
import sqlalchemy as sa

revision = 'rcm_resident_reference_012'
down_revision = 'rcm_resident_optional_011'
branch_labels = None
depends_on = None

REFERENCE_FUNCTION = r"""
CREATE FUNCTION public.rcm_resident_reference(first_names text,resident_id bigint)
RETURNS text LANGUAGE sql IMMUTABLE STRICT PARALLEL SAFE AS $$
 SELECT COALESCE(NULLIF(upper(left(regexp_replace(
   (regexp_split_to_array(btrim(first_names),'[[:space:]]+'))[1],
   '[^[:alpha:]]','','g'),3)),''),'RES')
   || lpad(resident_id::text,greatest(3,length(resident_id::text)),'0')
$$;
"""

BACKFILL = "UPDATE public.retirement_resident SET reference=public.rcm_resident_reference(first_names,id)"

PERMANENT_FUNCTION = """
CREATE OR REPLACE FUNCTION public.rcm_resident_permanent_identity()
RETURNS trigger LANGUAGE plpgsql AS $$
BEGIN
 IF TG_OP='DELETE' THEN RAISE EXCEPTION 'Retain permanent resident records; update status instead'; END IF;
 IF NEW.id IS DISTINCT FROM OLD.id OR NEW.organisation_id IS DISTINCT FROM OLD.organisation_id
    OR NEW.reference IS DISTINCT FROM OLD.reference THEN
  RAISE EXCEPTION 'Resident reference and home identity are permanent';
 END IF;
 RETURN NEW;
END $$;
"""

INSERT_FUNCTION = """
CREATE FUNCTION public.rcm_resident_assign_reference()
RETURNS trigger LANGUAGE plpgsql AS $$
BEGIN
 IF NEW.id IS NULL THEN RAISE EXCEPTION 'A permanent internal resident ID is required'; END IF;
 NEW.reference := public.rcm_resident_reference(NEW.first_names,NEW.id);
 RETURN NEW;
END $$;
CREATE TRIGGER rcm_resident_assign_reference BEFORE INSERT ON public.retirement_resident
 FOR EACH ROW EXECUTE FUNCTION public.rcm_resident_assign_reference();
"""

OLD_PERMANENT_BODY = """
BEGIN
 IF TG_OP='DELETE' THEN RAISE EXCEPTION 'Retain permanent resident records; update status instead'; END IF;
 IF NEW.id<>OLD.id OR NEW.organisation_id<>OLD.organisation_id THEN
  RAISE EXCEPTION 'Resident reference and home identity are permanent';
 END IF;
 RETURN NEW;
END
"""


def need(condition, message):
    if not condition:
        raise RuntimeError(message)


def fingerprint(bind, table, omit_reference=False):
    quote = bind.dialect.identifier_preparer.quote
    columns = [item['name'] for item in sa.inspect(bind).get_columns(table, schema='public')]
    if omit_reference:
        columns.remove('reference')
    selected = ','.join(quote(name) for name in columns)
    statement = sa.text('SELECT row_to_json(r)::text FROM (SELECT '+selected+' FROM public.'+quote(table)+') r ORDER BY 1').execution_options(stream_results=True)
    count = 0
    digest = hashlib.sha256()
    for row in bind.scalars(statement):
        value = row.encode('utf-8')
        digest.update(len(value).to_bytes(8, 'big'))
        digest.update(value)
        count += 1
    return count, digest.hexdigest()


def upgrade():
    context = op.get_context()
    need(context.config.attributes.get('rcm_resident_reference_approved') is True,
        '012 is prepared only. Verified identity, backup, reference-change preview and separate 012 execution approval required.')
    bind = op.get_bind()
    need(not context.as_sql and bind.dialect.name == 'postgresql' and bind.in_transaction(),
        'Use a separately approved online PostgreSQL transaction; no standalone replay or stamping.')
    bind.exec_driver_sql("SET LOCAL lock_timeout='5s'")
    bind.exec_driver_sql("SET LOCAL statement_timeout='60s'")
    bind.exec_driver_sql("SET LOCAL TIME ZONE 'UTC'")
    bind.exec_driver_sql('LOCK TABLE public.retirement_resident IN ACCESS EXCLUSIVE MODE')
    inspector = sa.inspect(bind)
    need(inspector.has_table('retirement_resident_capture', schema='public'), 'Applied 011 capture prerequisites required.')
    columns = {item['name']: item for item in inspector.get_columns('retirement_resident', schema='public')}
    need({'id', 'organisation_id', 'first_names', 'reference'} <= set(columns), 'Resident identity schema differs.')
    reference = columns['reference']
    computed = reference.get('computed') or {}
    expression = computed.get('sqltext', '').lower()
    need(computed.get('persisted') is True and not reference['nullable']
        and str(reference['type']).upper() == 'VARCHAR(32)'
        and all(part in expression for part in ("'res'", 'lpad', 'greatest', 'length', '6')),
        'Existing reference is not the reviewed stored generated 010 reference. Never replay 012.')
    need(not bind.scalar(sa.text("SELECT relrowsecurity FROM pg_class WHERE oid='public.retirement_resident'::regclass")),
        'Resident row-level security needs separate full-row visibility review.')
    need(not bind.scalar(sa.text("""SELECT EXISTS(SELECT 1 FROM pg_constraint c JOIN pg_attribute a
        ON a.attrelid=c.confrelid AND a.attname='reference' WHERE c.contype='f'
        AND c.confrelid='public.retirement_resident'::regclass AND a.attnum=ANY(c.confkey))""")),
        'A foreign key uses the display reference. Review it separately; no CASCADE or reassociation is permitted.')
    triggers = bind.execute(sa.text("""SELECT tgname,tgtype,tgenabled::text AS enabled,tgfoid::regprocedure::text AS function
        FROM pg_trigger WHERE tgrelid='public.retirement_resident'::regclass AND NOT tgisinternal""")).mappings().all()
    need(len(triggers) == 1 and triggers[0]['tgname'] == 'rcm_resident_permanent_identity'
        and triggers[0]['tgtype'] == 27 and triggers[0]['enabled'] in ('O', 'A')
        and triggers[0]['function'] in ('rcm_resident_permanent_identity()', 'public.rcm_resident_permanent_identity()'),
        'Unexpected resident trigger; stop without updating references.')
    old_body = bind.scalar(sa.text("SELECT prosrc FROM pg_proc WHERE oid='public.rcm_resident_permanent_identity()'::regprocedure"))
    need(' '.join(old_body.split()) == ' '.join(OLD_PERMANENT_BODY.split()), 'Existing permanent-identity function differs from published 010.')
    for signature in ('public.rcm_resident_reference(text,bigint)', 'public.rcm_resident_assign_reference()'):
        need(not bind.scalar(sa.text('SELECT to_regprocedure(:signature) IS NOT NULL'), dict(signature=signature)),
            'Existing/partial 012 function requires separate review; never overwrite it.')
    need(not bind.scalar(sa.text("""SELECT EXISTS(SELECT 1 FROM public.retirement_resident
        WHERE reference IS DISTINCT FROM ('RES'||lpad(id::text,greatest(6,length(id::text)),'0')))""")),
        'Existing reference values differ from the reviewed legacy format; preserve and investigate.')
    before = {table: fingerprint(bind, table, table == 'retirement_resident')
        for table in ('retirement_resident', 'retirement_resident_capture', 'retirement_resident_output_email')}
    owner = bind.scalar(sa.text("SELECT relowner FROM pg_class WHERE oid='public.retirement_resident'::regclass"))
    keys = list(bind.execute(sa.text("""SELECT conname,contype::text,pg_get_constraintdef(oid,true)
        FROM pg_constraint WHERE conrelid='public.retirement_resident'::regclass ORDER BY conname""")))
    bind.execute(sa.text(REFERENCE_FUNCTION))
    # DROP EXPRESSION preserves the column, NOT NULL, unique keys and all ID-based FKs.
    bind.exec_driver_sql('ALTER TABLE public.retirement_resident ALTER COLUMN reference DROP EXPRESSION')
    bind.execute(sa.text(BACKFILL))
    bind.execute(sa.text(PERMANENT_FUNCTION))
    bind.execute(sa.text(INSERT_FUNCTION))
    after = {table: fingerprint(bind, table, table == 'retirement_resident') for table in before}
    need(before == after, 'A resident value other than reference or an existing capture/email record changed; roll back.')
    need(bind.scalar(sa.text("SELECT relowner FROM pg_class WHERE oid='public.retirement_resident'::regclass")) == owner,
        'Resident table owner changed; roll back.')
    need(list(bind.execute(sa.text("""SELECT conname,contype::text,pg_get_constraintdef(oid,true)
        FROM pg_constraint WHERE conrelid='public.retirement_resident'::regclass ORDER BY conname"""))) == keys,
        'Existing resident constraints changed; roll back.')
    need(not bind.scalar(sa.text("""SELECT EXISTS(SELECT 1 FROM public.retirement_resident
        WHERE reference IS DISTINCT FROM public.rcm_resident_reference(first_names,id))""")),
        'Reference backfill differs from the approved format; roll back.')
    reference = next(item for item in sa.inspect(bind).get_columns('retirement_resident', schema='public') if item['name'] == 'reference')
    need(not reference.get('computed') and not reference['nullable'] and reference['default'] is None,
        'Reference storage conversion differs; roll back.')


def downgrade():
    raise RuntimeError('Forward-only: preserve permanently assigned references, IDs and resident associations.')
