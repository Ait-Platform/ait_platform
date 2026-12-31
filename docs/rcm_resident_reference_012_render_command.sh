#!/usr/bin/env bash
(
set -euo pipefail
umask 077
[ -f AGENT.md ] && [ -d migrations ] || { printf '%s\n' 'STOP: use the deployed repository root.'; exit 1; }
[ "${RENDER:-}" = true ] || { printf '%s\n' 'STOP: use Render Shell with its assigned DATABASE_URL.'; exit 1; }
RCM012_MODE="${1:-preflight}"
if [ "$#" -gt 0 ]; then shift; fi
case "$RCM012_MODE" in identity|preflight|verify|rollback|execute) ;; *) printf '%s\n' 'STOP: choose identity, preflight, verify, rollback or separately approved execute.'; exit 1 ;; esac
RCM012_TASK_DIR=$(mktemp -d /tmp/rcm-resident-reference-012-XXXXXXXX)
RCM012_HELPER="$RCM012_TASK_DIR/review.py"
cat > "$RCM012_HELPER" <<'RCM012_REVIEWED_GUARD_PY'
"""012-only operational guard. Importing this module never connects or migrates."""
import argparse
import ast
import copy
from datetime import datetime, timezone, timedelta
import hashlib
import importlib.util
import io
import json
import os
from pathlib import Path
import re

import sqlalchemy as sa
from alembic import command
from alembic.runtime.migration import HeadMaintainer, MigrationContext
from alembic.script import ScriptDirectory

TARGET = 'rcm_resident_reference_012'
PARENT = 'rcm_resident_optional_011'
COMMON_SHA256 = '1dc8872c3471695ba5569956bbc97fcc33015a30be1a4b20d1f663c43c708ae1'
MIGRATION_SHA256 = '207b8534960cb4fc34d8816a404656c16abc54c5232d7eb1afa06f1dfab70130'
APPROVAL = 'APPROVED_RCM_RESIDENT_REFERENCE_012_ONLY'
KIND = 'RCM_RESIDENT_REFERENCE_012'


def need(condition, message):
    if not condition:
        raise SystemExit('STOP: '+message)


def sha(raw):
    return hashlib.sha256(raw).hexdigest()


def load_common(root):
    path = root/'scripts/rcm_resident_optional_review.py'
    need(sha(path.read_text(encoding='utf-8-sig').encode()) == COMMON_SHA256, 'Reviewed PostgreSQL 18 metadata/identity adapter changed.')
    spec = importlib.util.spec_from_file_location('rcm_reference_catalogue', path)
    module = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(module)
    return module


def reviewed_sources(root, common):
    result = common.sources(root)
    result['scripts/rcm_resident_optional_review.py'] = COMMON_SHA256
    need(result.get('migrations/versions/rcm_resident_reference_012.py') == MIGRATION_SHA256,
        '012 migration source differs from this review. Never accept it automatically.')
    return result


def declarations(root):
    tree = ast.parse((root/'migrations/versions/rcm_resident_reference_012.py').read_text(encoding='utf-8-sig'))
    names = {'revision', 'down_revision', 'depends_on', 'REFERENCE_FUNCTION', 'BACKFILL', 'PERMANENT_FUNCTION', 'INSERT_FUNCTION', 'OLD_PERMANENT_BODY'}
    return {node.targets[0].id: ast.literal_eval(node.value) for node in tree.body
        if isinstance(node, ast.Assign) and isinstance(node.targets[0], ast.Name) and node.targets[0].id in names}


def body(definition):
    found = re.search(r'AS\s+\$\$(.*?)\$\$', definition, re.I | re.S)
    need(found is not None, 'Reviewed function body could not be identified.')
    return found.group(1)


def compact(value):
    return ' '.join(value.split())


def reference_expression(declared):
    expression = re.sub(r'^\s*SELECT\s+', '', body(declared['REFERENCE_FUNCTION']), count=1, flags=re.I)
    need(expression and 'greatest(3,length(resident_id::text))' in compact(expression), 'Reviewed non-truncating ID format differs.')
    return expression.strip().rstrip(';')


def configuration(root, guard, conn=None, approved=False):
    cfg = guard.config(root, conn)
    if approved:
        cfg.attributes['rcm_resident_reference_approved'] = True
    return cfg


def migration_plan(conn, root, common, guard):
    scripts = ScriptDirectory.from_config(configuration(root, guard))
    target = scripts.get_revision(TARGET)
    need(target.down_revision == PARENT and not target.dependencies, '012 must directly follow 011 without other dependencies.')
    current = common.heads(conn)
    expected = sorted((set(common.EXPECTED_BEFORE_HEADS)-{common.PARENT}) | {PARENT})
    need(current == expected, 'Current heads differ from the verified 011 result. No stamping, unrelated upgrades or new baseline acceptance.')
    applied = common.applied_revisions(scripts, current)
    need(PARENT in applied and 'rcm_owner_cardinality_004' in applied and 'rcm_token_precision_005' not in applied,
        '011/owner-cardinality ancestry or unrelated precision branch differs.')
    steps = scripts._upgrade_revs(TARGET, tuple(current))
    need([step.revision.revision for step in steps] == [TARGET], 'Pending plan is not exactly 012.')
    preview = HeadMaintainer(MigrationContext.configure(dialect_name='postgresql', opts={'as_sql': True, 'output_buffer': io.StringIO()}), set(current))
    for step in steps:
        preview.update_to_step(step)
    return dict(before_heads=current, after_heads=sorted(preview.heads), pending=[TARGET], direct_parent=PARENT)


def function_catalogue(conn):
    rows = conn.execute(sa.text("""SELECT p.oid::regprocedure::text AS signature,p.proname AS name,
        l.lanname AS language,pg_get_userbyid(p.proowner) AS owner,p.prorettype::regtype::text AS returns,
        p.provolatile::text AS volatility,p.proisstrict AS strict,p.prosecdef AS security_definer,
        p.proparallel::text AS parallel,p.proconfig AS config,p.proacl::text AS acl,p.prosrc AS source
        FROM pg_proc p JOIN pg_namespace n ON n.oid=p.pronamespace JOIN pg_language l ON l.oid=p.prolang
        WHERE n.nspname='public' AND p.proname ~ '^rcm_resident_' ORDER BY p.proname,p.oid""")).mappings()
    return {row['signature']: dict(row) for row in rows}


def sequence_state(conn):
    need(conn.scalar(sa.text("SELECT pg_get_serial_sequence('public.retirement_resident','id')")) == 'public.retirement_resident_id_seq', 'Resident ID sequence association changed.')
    attributes = dict(conn.execute(sa.text("""SELECT s.seqtypid::regtype::text AS type,s.seqstart,s.seqincrement,s.seqmax,
        s.seqmin,s.seqcache,s.seqcycle,pg_get_userbyid(c.relowner) AS owner,c.relacl::text AS acl
        FROM pg_sequence s JOIN pg_class c ON c.oid=s.seqrelid WHERE s.seqrelid='public.retirement_resident_id_seq'::regclass""")).mappings().one())
    return dict(attributes=attributes, state=dict(conn.execute(sa.text('SELECT last_value,is_called FROM public.retirement_resident_id_seq')).mappings().one()))


def incoming_keys(conn):
    return [dict(row) for row in conn.execute(sa.text("""SELECT c.conrelid::regclass::text AS table_name,c.conname,c.convalidated,
        pg_get_constraintdef(c.oid,true) AS definition,
        ARRAY(SELECT a.attname::text FROM unnest(c.confkey) WITH ORDINALITY k(attnum,position)
            JOIN pg_attribute a ON a.attrelid=c.confrelid AND a.attnum=k.attnum ORDER BY k.position) AS referenced_columns
        FROM pg_constraint c WHERE c.confrelid='public.retirement_resident'::regclass AND c.contype='f'
        ORDER BY c.conrelid::regclass::text,c.conname""")).mappings()]


def prerequisites(conn, common, declared):
    need(180000 <= int(conn.scalar(sa.text('SHOW server_version_num'))) < 190000, 'This review targets PostgreSQL 18 catalogue behaviour.')
    resident = common.metadata(conn, 'retirement_resident')
    columns = {column['name']: column for column in resident['schema_columns']}
    reference = columns.get('reference', {})
    need(reference.get('type') == 'character varying(32)' and reference.get('generated') == 's' and reference.get('nullable') is False,
        'Reference must be the original stored generated varchar(32) NOT NULL column; no partial 012 adoption.')
    need(all(part in (reference.get('default') or '').lower() for part in ("'res'", 'lpad', 'greatest', 'length', '6')), 'Legacy reference generation differs.')
    need(all(columns[name]['nullable'] for name in common.NULLABLE_FIELDS), 'Applied optional-resident 011 columns differ.')
    checks = {item['conname']: item for item in resident['constraints'] if item['contype'] == 'c'}
    need('ck_rcm_resident_contribution_currency' in checks and 'surname is null' in checks.get('ck_rcm_resident_name', {}).get('definition', '').lower(), 'Applied 011 checks differ.')
    ref_not_null = [item for item in resident['constraints'] if item['contype'] == 'n' and item['columns'] == ['reference']]
    need(len(ref_not_null) == 1 and ref_not_null[0]['convalidated'], 'PostgreSQL 18 reference NOT NULL record must exist and be preserved exactly.')
    need(any(item['contype'] == 'p' and item['columns'] == ['id'] for item in resident['constraints']), 'Resident ID primary key differs.')
    need(any(item['conname'] == 'uq_rcm_resident_reference' and item['contype'] == 'u' and item['columns'] == ['organisation_id', 'reference'] and item['convalidated'] for item in resident['constraints']), 'Validated home/reference uniqueness is missing.')
    need(not conn.scalar(sa.text("SELECT EXISTS(SELECT 1 FROM public.retirement_resident WHERE reference IS DISTINCT FROM ('RES'||lpad(id::text,greatest(6,length(id::text)),'0')))")), 'Existing references differ from the reviewed legacy format.')
    keys = incoming_keys(conn)
    need(all(item['convalidated'] and 'reference' not in item['referenced_columns'] for item in keys), 'A reference-based or unvalidated FK requires separate review. No CASCADE allowed.')
    functions = function_catalogue(conn)
    need(set(functions) == {'rcm_resident_permanent_identity()'}, 'Unexpected/partial resident formatting or assignment function exists.')
    need(compact(functions['rcm_resident_permanent_identity()']['source']) == compact(declared['OLD_PERMANENT_BODY']), 'Existing permanent ID/home/deletion function differs from the approved source.')
    triggers = resident['triggers']
    need(len(triggers) == 1 and triggers[0]['tgname'] == 'rcm_resident_permanent_identity' and triggers[0]['enabled'] in ('O', 'A'), 'Unexpected resident trigger state.')
    need(conn.scalar(sa.text("SELECT count(*)=1 FROM pg_trigger WHERE tgrelid='public.retirement_resident'::regclass AND tgname='rcm_resident_permanent_identity' AND tgtype=27 AND tgfoid='public.rcm_resident_permanent_identity()'::regprocedure AND NOT tgisinternal")), 'Resident update/deletion guard attachment differs.')
    need(conn.scalar(sa.text("SELECT pg_has_role(current_user,relowner,'USAGE') FROM pg_class WHERE oid='public.retirement_resident'::regclass")), 'Resident ALTER ownership is missing. Never SET ROLE or grant permissions.')
    need(conn.scalar(sa.text("SELECT has_schema_privilege(current_user,'public','CREATE')")), 'Function/trigger schema CREATE privilege is missing.')
    need(conn.scalar(sa.text("SELECT bool_and(has_table_privilege(current_user,'public.alembic_version',privilege)) FROM unnest(ARRAY['SELECT','INSERT','UPDATE','DELETE']) p(privilege)")), 'Alembic tracking privilege is missing.')
    # 011's initial activation verifier required this table empty. By 012 there
    # may be genuine Add/Quick Entry receipts; preserve them, never require zero.
    capture = common.metadata(conn, 'retirement_resident_capture')
    need({column['name'] for column in capture['schema_columns']} == {'request_key','organisation_id','resident_id','user_id','created_at'}
        and all(not column['nullable'] for column in capture['schema_columns']), 'Existing 011 capture receipt columns differ.')
    need(any(item['contype'] == 'p' and item['columns'] == ['request_key'] and item['convalidated'] for item in capture['constraints']), 'Existing capture receipt primary key differs.')
    return dict(reference_not_null=ref_not_null[0], functions=functions, incoming_keys=keys, sequence=sequence_state(conn))


def references(conn, expression):
    query = 'SELECT id,organisation_id,reference AS old_reference,('+expression+') AS proposed_reference FROM (SELECT r.*,r.id AS resident_id FROM public.retirement_resident r) source ORDER BY id'
    rows = [dict(row) for row in conn.execute(sa.text(query)).mappings()]
    seen = set()
    for row in rows:
        value = row['proposed_reference']
        need(value and len(value) <= 32 and value.endswith(str(row['id']).zfill(3)), 'Proposed reference is invalid or truncates its internal ID.')
        key = row['organisation_id'], value
        need(key not in seen, 'Proposed references are not unique within a home. Stop for review.')
        seen.add(key)
    return rows


def resident_digest(conn, common, expression=None, omit_reference=False):
    quote = conn.dialect.identifier_preparer.quote
    columns = [column['name'] for column in common.metadata(conn, 'retirement_resident')['schema_columns']]
    selected = [quote(name) if name != 'reference' or not expression else '('+expression+') AS reference'
        for name in columns if not (omit_reference and name == 'reference')]
    statement = 'SELECT row_to_json(r)::text FROM (SELECT '+','.join(selected)+' FROM (SELECT t.*,t.id AS resident_id FROM public.retirement_resident t) source) r ORDER BY 1'
    digest = hashlib.sha256()
    count = 0
    for value in conn.scalars(sa.text(statement).execution_options(stream_results=True)):
        raw = value.encode(); digest.update(len(raw).to_bytes(8, 'big')); digest.update(raw); count += 1
    return dict(count=count, sha256=digest.hexdigest())


def backup_evidence(args, expected):
    raw = Path(args.backup_report).read_bytes()
    need(sha(raw) == args.backup_report_sha256, 'Fresh local backup report SHA256 differs.')
    report = json.loads(raw)
    need(report.get('status') == 'VERIFIED_ARCHIVE_NOT_RESTORE_TESTED' and report.get('migration_heads_verified') is True, 'Backup report does not confirm full archive/head verification.')
    need(re.fullmatch('[0-9a-f]{64}', args.dump_sha256 or '') and report.get('sha256') == args.dump_sha256 and report.get('size_bytes', 0) > 0, 'Local archive checksum or size verification evidence differs.')
    completed = datetime.fromisoformat(report['completed_utc'])
    now = datetime.now(timezone.utc)
    need(completed.tzinfo is not None and -timedelta(minutes=5) <= now-completed <= timedelta(hours=24), 'A fresh completed local backup within 24 hours is required.')
    identity = report.get('identity', {})
    need(all(identity.get(key) == expected[label] for key, label in (('database','Database name'),('login','Session/login user'),('effective_role','Effective database role'),('active_role','Active role'),('schema','Schema')))
        and identity.get('port') == int(expected['Port']) and identity.get('tls') is True and identity.get('read_only') == 'on', 'Fresh backup identity/TLS/read-only evidence differs from canonical production identity.')
    return dict(reference=str(report['filename']).replace('\\','/').rsplit('/',1)[-1], completed_utc=report['completed_utc'],
        size_bytes=report['size_bytes'], sha256=args.dump_sha256, report_sha256=args.backup_report_sha256,
        status=report['status'], restoration_tested=False, archived_heads=report['archived_alembic_heads'])


def exact(expected, actual, label):
    if expected != actual:
        print(json.dumps(dict(unexpected_difference=label, expected=expected, actual=actual), default=str, sort_keys=True), flush=True)
        need(False, label+'. No unexpected change may be accepted automatically.')


def verify(conn, baseline, common, declared):
    exact(baseline['plan']['after_heads'], common.heads(conn), 'Final migration heads differ')
    current = common.snapshot(conn)
    exact(sorted(baseline['snapshot']), sorted(current), 'Protected table set differs')
    expected = copy.deepcopy(baseline['snapshot']['retirement_resident']['schema'])
    for column in expected['schema_columns']:
        if column['name'] == 'reference':
            column['generated'] = ''; column['default'] = None
    actual = copy.deepcopy(current['retirement_resident']['schema'])
    added = [item for item in actual['triggers'] if item['tgname'] == 'rcm_resident_assign_reference']
    need(len(added) == 1 and added[0]['enabled'] == 'O', 'Exactly one enabled new INSERT reference trigger is required.')
    need(conn.scalar(sa.text("SELECT count(*)=1 FROM pg_trigger WHERE tgrelid='public.retirement_resident'::regclass AND tgname='rcm_resident_assign_reference' AND tgtype=7 AND tgfoid='public.rcm_resident_assign_reference()'::regprocedure AND NOT tgisinternal")), 'New INSERT trigger attachment differs.')
    actual['triggers'] = [item for item in actual['triggers'] if item['tgname'] != 'rcm_resident_assign_reference']
    # No NOT NULL filtering: every PostgreSQL 18 contype n record remains exact.
    exact(expected, actual, 'Resident schema/owner/key/index/trigger change exceeds the approved storage conversion')
    for table, record in baseline['snapshot'].items():
        if table == 'retirement_resident':
            exact(baseline['resident_after_reference_hash'], current[table]['data'], 'Resident changes exceed the approved reference-only mapping')
        else:
            exact(record, current[table], 'Original protected schema/data changed: '+table)
    exact(baseline['resident_nonreference_hash'], resident_digest(conn, common, omit_reference=True), 'Original non-reference resident values changed')
    exact(baseline['sequence'], sequence_state(conn), 'Resident sequence changed')
    exact(baseline['incoming_keys'], incoming_keys(conn), 'Resident associations changed')
    functions = function_catalogue(conn)
    need(set(functions) == set(baseline['functions']) | {'rcm_resident_reference(text,bigint)', 'rcm_resident_assign_reference()'}, 'Unexpected function set after 012.')
    permanent = copy.deepcopy(functions['rcm_resident_permanent_identity()'])
    need(compact(permanent.pop('source')) == compact(body(declared['PERMANENT_FUNCTION'])), 'Permanent reference/ID/home/deletion function body differs.')
    prior = copy.deepcopy(baseline['functions']['rcm_resident_permanent_identity()']); prior.pop('source')
    exact(prior, permanent, 'Existing permanent function owner/security/signature changed')
    for signature, source, language, returns, strict, volatility, parallel in (
        ('rcm_resident_reference(text,bigint)', declared['REFERENCE_FUNCTION'], 'sql', 'text', True, 'i', 's'),
        ('rcm_resident_assign_reference()', declared['INSERT_FUNCTION'], 'plpgsql', 'trigger', False, 'v', 'u')):
        item = functions[signature]
        need(compact(item['source']) == compact(body(source)) and item['language'] == language and item['returns'] == returns
            and item['strict'] == strict and item['volatility'] == volatility and item['parallel'] == parallel
            and not item['security_definer'] and item['config'] is None and item['owner'] == baseline['identity']['effective'], 'New reference function body/security differs: '+signature)
    return dict(result='VERIFIED_012_ONLY', heads=common.heads(conn), parent_011_remains_applied=True, reference_uniqueness_preserved=True,
        reference_permanence='Verified exact INSERT and immutable-reference UPDATE/DELETE trigger attachments and function bodies; no probe rows inserted.',
        original_nonreference_fingerprints_match=True, all_original_associations_and_other_fingerprints_match=True,
        sequence_unchanged=True, postgres18_not_null_constraints_preserved=True,
        resident_count=current['retirement_resident']['data']['count'], changed_reference_count=baseline['reference_change_count'])


def main():
    parser = argparse.ArgumentParser(description='Prepared 012-only guard; default operation is read-only preflight. Execution requires separate explicit approval.')
    parser.add_argument('mode', choices=('identity','preflight','execute','verify','rollback'))
    parser.add_argument('--backup-report')
    parser.add_argument('--backup-report-sha256')
    parser.add_argument('--dump-sha256')
    parser.add_argument('--manifest')
    parser.add_argument('--manifest-sha256')
    parser.add_argument('--execution-approval', default='NOT_APPROVED')
    args = parser.parse_args()
    if args.mode == 'execute':
        need(args.execution_approval == APPROVAL, '012 execution is on HOLD unless separately explicitly authorised.')
    root = Path.cwd(); need((root/'AGENT.md').is_file() and os.environ.get('RENDER_GIT_COMMIT'), 'Use the deployed Render repository root.')
    common = load_common(root); sources = reviewed_sources(root, common); guard = common.guard_module(root)
    declared = declarations(root)
    need(declared['revision'] == TARGET and declared['down_revision'] == PARENT and declared['depends_on'] is None, 'Reviewed ancestry declaration differs.')
    engine, expected = guard.connect(root)
    try:
        evidence = None; baseline = None
        if args.mode != 'identity':
            need(all((args.backup_report,args.backup_report_sha256,args.dump_sha256,args.manifest)), 'Verified backup report, checksums and private manifest path required.')
            evidence = backup_evidence(args, expected)
        if args.mode in ('execute','verify','rollback'):
            raw = Path(args.manifest).read_bytes(); need(sha(raw) == args.manifest_sha256, 'Reviewed 012 manifest SHA256 differs.')
            baseline = json.loads(raw)
            need(baseline.get('kind') == KIND and baseline.get('format_version') == 1, 'Use the original fresh 012-specific manifest.')
            exact(baseline['backup_evidence'], evidence, 'Backup evidence changed')
            exact(baseline['sources'], sources, 'Reviewed sources changed')
            need(baseline['deployment'] == os.environ['RENDER_GIT_COMMIT'] and baseline['runner_sha256'] == sha(Path(__file__).read_text(encoding='utf-8-sig').encode()), 'Deployment or guard changed; stop for fresh review.')
        with engine.connect() as conn:
            tx = conn.begin(); commit_started = False
            try:
                conn.exec_driver_sql('SET TRANSACTION ISOLATION LEVEL '+('READ COMMITTED READ WRITE' if args.mode == 'execute' else 'REPEATABLE READ READ ONLY'))
                conn.exec_driver_sql("SET LOCAL lock_timeout='5s'"); conn.exec_driver_sql("SET LOCAL statement_timeout='60s'"); conn.exec_driver_sql("SET LOCAL TIME ZONE 'UTC'")
                identity = guard.identity(conn, expected, args.mode != 'execute')
                if args.mode == 'identity':
                    print(json.dumps(dict(identity=identity,heads=common.heads(conn)),sort_keys=True,indent=2)); tx.rollback(); return
                if args.mode == 'preflight':
                    plan = migration_plan(conn,root,common,guard); facts = prerequisites(conn,common,declared)
                    exact(evidence['archived_heads'], plan['before_heads'], 'Backup migration heads differ from the live preflight')
                    snapshot = common.snapshot(conn); expression = reference_expression(declared); preview = references(conn,expression)
                    manifest = dict(kind=KIND,format_version=1,identity=identity,backup_evidence=evidence,plan=plan,sources=sources,
                        deployment=os.environ['RENDER_GIT_COMMIT'],runner_sha256=sha(Path(__file__).read_text(encoding='utf-8-sig').encode()),
                        snapshot=snapshot,functions=facts['functions'],incoming_keys=facts['incoming_keys'],sequence=facts['sequence'],
                        reference_preview=preview,reference_change_count=sum(row['old_reference'] != row['proposed_reference'] for row in preview),
                        resident_nonreference_hash=resident_digest(conn,common,omit_reference=True),resident_after_reference_hash=resident_digest(conn,common,expression=expression),
                        reviewed_sql={key:declared[key] for key in ('REFERENCE_FUNCTION','BACKFILL','PERMANENT_FUNCTION','INSERT_FUNCTION')},
                        reviewed_storage_sql='ALTER TABLE public.retirement_resident ALTER COLUMN reference DROP EXPRESSION',
                        reference_not_null_preserved=facts['reference_not_null'])
                    guard.write_manifest(args.manifest,manifest)
                    print(json.dumps(dict(result='PREFLIGHT_012_ONLY_PASSED_EXECUTION_NOT_APPROVED',identity=identity,plan=plan,backup_evidence=evidence,
                        resident_count=len(preview),reference_change_count=manifest['reference_change_count'],reference_uniqueness=True,
                        permanence='Reviewed exact ID/home/reference/deletion guards; no INSERT/UPDATE/DDL probes performed.',
                        postgres18_reference_not_null_preserved=facts['reference_not_null'],
                        preserved_counts={name:item['data']['count'] for name,item in snapshot.items()},preview_location='Private reference_preview inside the manifest; never commit it.'),sort_keys=True,indent=2))
                    tx.rollback(); return
                if args.mode == 'rollback':
                    exact(baseline['plan']['before_heads'],common.heads(conn),'Rollback heads differ')
                    exact(baseline['snapshot'],common.snapshot(conn),'Rollback schema/data differs')
                    exact(baseline['functions'],function_catalogue(conn),'Rollback functions differ')
                    exact(baseline['sequence'],sequence_state(conn),'Rollback sequence differs')
                    exact(baseline['incoming_keys'],incoming_keys(conn),'Rollback associations differ')
                    tx.rollback(); print('READ-ONLY ORIGINAL 012 PREFLIGHT STATE VERIFIED. No automatic retry.'); return
                if args.mode == 'verify':
                    result = verify(conn,baseline,common,declared); tx.rollback(); print(json.dumps(result,sort_keys=True,indent=2)); return
                need(conn.scalar(sa.text("SELECT pg_try_advisory_xact_lock(hashtextextended('rcm_resident_reference_012',0))")), 'Another 012 activation is running.')
                conn.exec_driver_sql('LOCK TABLE public.retirement_resident IN ACCESS EXCLUSIVE MODE')
                tables = sorted((set(baseline['snapshot'])-{'retirement_resident'}) | {'alembic_version'})
                conn.exec_driver_sql('LOCK TABLE '+','.join(common.relation(conn,name) for name in tables)+' IN SHARE ROW EXCLUSIVE MODE')
                exact(baseline['sources'],reviewed_sources(root,common),'Sources changed under execution locks')
                exact(baseline['plan'],migration_plan(conn,root,common,guard),'Exact 012 plan changed')
                facts = prerequisites(conn,common,declared)
                for key in ('functions','incoming_keys','sequence'): exact(baseline[key],facts[key],'Original '+key+' changed')
                exact(baseline['snapshot'],common.snapshot(conn),'Original full protected snapshot changed')
                exact(baseline['reference_preview'],references(conn,reference_expression(declared)),'Approved reference mapping changed')
                command.upgrade(configuration(root,guard,conn,approved=True),TARGET)
                need(conn.in_transaction(),'Unexpected early migration commit.')
                conn.exec_driver_sql('SET CONSTRAINTS ALL IMMEDIATE'); verify(conn,baseline,common,declared)
                commit_started=True; tx.commit(); print('COMMITTED: 012 only. Independent read-only post-verification required.')
            except BaseException:
                if tx.is_active: tx.rollback()
                if args.mode == 'execute': print('COMMIT OUTCOME UNCERTAIN: stop for read-only investigation.' if commit_started else 'ROLLED BACK: 012 did not commit. Stop; never retry automatically.')
                raise
    finally:
        engine.dispose()


if __name__ == '__main__':
    try:
        main()
    except Exception as error:
        raise SystemExit('STOP: '+type(error).__name__+'. Raw credentials/SQL parameters suppressed. Preserve evidence; no automatic retry.') from None
RCM012_REVIEWED_GUARD_PY
if [ "$RCM012_MODE" = execute ]; then
  printf '%s\n' '012 execution is on HOLD unless separately explicitly authorised after reviewing the fresh preflight and reference mapping.'
  printf 'Only after that approval, type APPLY_RCM_RESIDENT_REFERENCE_012_ONLY: '
  IFS= read -r RCM012_APPROVAL </dev/tty
  [ "$RCM012_APPROVAL" = APPLY_RCM_RESIDENT_REFERENCE_012_ONLY ] || { printf '%s\n' 'STOP: no migration executed.'; exit 1; }
  PYTHONDONTWRITEBYTECODE=1 python "$RCM012_HELPER" execute "$@" --execution-approval APPROVED_RCM_RESIDENT_REFERENCE_012_ONLY
else
  PYTHONDONTWRITEBYTECODE=1 python "$RCM012_HELPER" "$RCM012_MODE" "$@"
fi
)
