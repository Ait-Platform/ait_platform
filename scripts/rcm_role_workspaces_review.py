"""014-only read-only preparation. No application imports, migrations or DDL probes.
Execution deliberately has no CLI path: separate approval and a reviewed execution
wrapper are required. The pinned migration itself also refuses unapproved use.
"""
import argparse
import ast
from datetime import datetime, timezone
import hashlib
import importlib.util
import io
import json
import os
from pathlib import Path
import stat
print('014 read-only stage: dependency.import.begin',flush=True)
import sqlalchemy as sa
from alembic.script import ScriptDirectory
from alembic.runtime.migration import HeadMaintainer, MigrationContext

TARGET = 'rcm_role_workspaces_014'
PARENT = 'rcm_home_administration_013'
KIND = 'RCM_ROLE_WORKSPACES_014_PREFLIGHT'
COMMON_SHA256 = '1dc8872c3471695ba5569956bbc97fcc33015a30be1a4b20d1f663c43c708ae1'
REFERENCE_HELPER_SHA256 = 'ab99e417dc5e0a317072d049fa40544e144fff4eb0bb526b8ca8a8b45622f370'
MIGRATION_SHA256 = '28380c926a38db2a25e8fdb5cd9a333a6231f5a8238ea0faefd25a9080790c97'
NEW_TABLES = ('retirement_staff','retirement_resident_access_link')
REQUEST_COLUMNS = ('decision','reviewed_at','reviewed_by_user_id','review_history','revision')
NEW_FUNCTIONS = ('rcm_request_review_history_guard','rcm_staff_identity_guard','rcm_resident_access_link_guard')
NEW_SEQUENCES = tuple(table+'_id_seq' for table in NEW_TABLES)


def need(value, message):
    if not value:
        raise SystemExit('STOP: '+message)


def sha(raw):
    return hashlib.sha256(raw).hexdigest()


def load(root, name, pin):
    path = root/name
    need(sha(path.read_text(encoding='utf-8-sig').encode()) == pin, 'Reviewed dependency source differs: '+name)
    spec = importlib.util.spec_from_file_location('rcm013_'+path.stem,path)
    module = importlib.util.module_from_spec(spec); spec.loader.exec_module(module)
    return module


def declarations(root):
    path=root/'migrations/versions/rcm_role_workspaces_014.py'
    source=path.read_text(encoding='utf-8-sig')
    need(sha(source.encode())==MIGRATION_SHA256,'Reviewed 014 source changed. Stop for review.')
    names={'revision','down_revision','branch_labels','depends_on','DDL'}
    result={node.targets[0].id:ast.literal_eval(node.value) for node in ast.parse(source).body
        if isinstance(node,ast.Assign) and isinstance(node.targets[0],ast.Name) and node.targets[0].id in names}
    need(result['revision']==TARGET and result['down_revision']==PARENT and result['branch_labels'] is None and result['depends_on'] is None,
        '014 must directly follow 013 without extra dependencies.')
    return result


def migration_plan(conn, root, common, guard):
    scripts = ScriptDirectory.from_config(guard.config(root))
    target = scripts.get_revision(TARGET)
    need(target.down_revision==PARENT and not target.dependencies,'014 ancestry differs.')
    heads = common.heads(conn)
    expected = sorted((set(common.EXPECTED_BEFORE_HEADS)-{common.PARENT})|{PARENT})
    need(heads==expected,'Unexpected migration heads since verified 013. No stamping or automatic baseline acceptance.')
    applied = common.applied_revisions(scripts,heads)
    need(PARENT in applied and 'rcm_resident_optional_011' in applied and 'rcm_owner_cardinality_004' in applied
         and 'rcm_token_precision_005' not in applied,'Applied 013 ancestry/precision branch differs.')
    steps = scripts._upgrade_revs(TARGET,tuple(heads))
    need([step.revision.revision for step in steps]==[TARGET],'Pending plan is not exactly 014.')
    preview = HeadMaintainer(MigrationContext.configure(dialect_name='postgresql',opts={'as_sql':True,'output_buffer':io.StringIO()}),set(heads))
    for step in steps:
        preview.update_to_step(step)
    return dict(before_heads=heads,after_heads=sorted(preview.heads),pending=[TARGET],direct_parent=PARENT,
        parent_013_applied=True,precision_005_applied=False)


def functions(conn):
    return [dict(row) for row in conn.execute(sa.text("""SELECT p.oid::regprocedure::text AS signature,
        p.proname,l.lanname,pg_get_userbyid(p.proowner) AS owner,p.prorettype::regtype::text AS returns,
        p.provolatile::text AS volatility,p.proisstrict,p.prosecdef,p.proparallel::text AS parallel,
        p.proconfig,p.proacl::text AS acl,p.prosrc
        FROM pg_proc p JOIN pg_namespace n ON n.oid=p.pronamespace JOIN pg_language l ON l.oid=p.prolang
        WHERE n.nspname='public' AND p.proname LIKE 'rcm\\_%' ESCAPE '\\' ORDER BY p.oid::regprocedure::text""")).mappings()]


def sequences(conn):
    result = {}
    for row in conn.execute(sa.text("""SELECT c.relname,s.seqtypid::regtype::text AS type,s.seqstart,s.seqincrement,
        s.seqmax,s.seqmin,s.seqcache,s.seqcycle,pg_get_userbyid(c.relowner) AS owner,c.relacl::text AS acl,
        ARRAY(SELECT a.attrelid::regclass::text||'.'||a.attname FROM pg_depend d
          JOIN pg_attribute a ON a.attrelid=d.refobjid AND a.attnum=d.refobjsubid
          WHERE d.objid=c.oid AND d.classid='pg_class'::regclass AND d.refclassid='pg_class'::regclass
          AND d.deptype IN ('a','i') ORDER BY 1) AS owned_columns
        FROM pg_sequence s JOIN pg_class c ON c.oid=s.seqrelid JOIN pg_namespace n ON n.oid=c.relnamespace
        WHERE n.nspname='public' AND c.relname LIKE 'retirement\\_%' ESCAPE '\\' ORDER BY c.relname""")).mappings():
        attrs = dict(row);name=attrs.pop('relname')
        attrs['state'] = dict(conn.execute(sa.text('SELECT last_value,is_called FROM public.'+conn.dialect.identifier_preparer.quote(name))).mappings().one())
        result[name]=attrs
    return result


def catalogue_extra(conn, table):
    relation = 'public.'+conn.dialect.identifier_preparer.quote(table)
    row = dict(conn.execute(sa.text("""SELECT c.relkind::text,c.relpersistence::text,c.relrowsecurity,c.relforcerowsecurity,
        c.relreplident::text,c.relacl::text AS acl,c.reloptions,c.relispartition
        FROM pg_class c WHERE c.oid=to_regclass(:table)"""),dict(table=relation)).mappings().one())
    row['columns'] = [dict(item) for item in conn.execute(sa.text("""SELECT a.attname,
        CASE WHEN a.attcollation<>0 THEN a.attcollation::regcollation::text END AS collation,
        a.attacl::text AS acl,a.attstorage::text,a.attcompression::text
        FROM pg_attribute a WHERE a.attrelid=to_regclass(:table) AND a.attnum>0 AND NOT a.attisdropped ORDER BY a.attnum"""),dict(table=relation)).mappings()]
    row['keys'] = [dict(item) for item in conn.execute(sa.text("""SELECT c.conname,c.contype::text,c.condeferrable,c.condeferred,
        c.convalidated,c.connoinherit,c.conislocal,c.coninhcount,c.conparentid,
        CASE WHEN c.confrelid<>0 THEN c.confrelid::regclass::text END AS referenced_table,
        c.confupdtype::text,c.confdeltype::text,c.confmatchtype::text,
        ARRAY(SELECT a.attname FROM unnest(c.confkey) WITH ORDINALITY k(attnum,pos)
          JOIN pg_attribute a ON a.attrelid=c.confrelid AND a.attnum=k.attnum ORDER BY k.pos) AS referenced_columns
        FROM pg_constraint c WHERE c.conrelid=to_regclass(:table) ORDER BY c.conname"""),dict(table=relation)).mappings()]
    return row


def snapshot(conn, common):
    result = common.snapshot(conn)
    # All user values are hashed, never printed or stored individually. Full
    # catalogue remains separate from the exact selected fingerprint columns.
    user = result['user']
    user['fingerprint_columns'] = [column['name'] for column in user['schema']['schema_columns']]
    user['data'] = common.digest_rows(conn,'user',user['fingerprint_columns'])
    for table, item in result.items():
        item['catalogue_extra'] = catalogue_extra(conn,table)
    return result


def not_null_catalogue(conn):
    return [dict(row) for row in conn.execute(sa.text("""SELECT c.oid,c.conrelid::regclass::text AS table_name,c.conname,
        c.convalidated,c.connoinherit,c.conislocal,c.coninhcount,c.conparentid,pg_get_constraintdef(c.oid,true) AS definition,
        ARRAY(SELECT a.attname FROM unnest(c.conkey) WITH ORDINALITY k(attnum,pos)
         JOIN pg_attribute a ON a.attrelid=c.conrelid AND a.attnum=k.attnum ORDER BY k.pos) AS columns
        FROM pg_constraint c WHERE c.contype='n' AND c.connamespace='public'::regnamespace ORDER BY 2,3""")).mappings()]


def prerequisites(conn,common):
    need(180000<=int(conn.scalar(sa.text('SHOW server_version_num')))<190000,'Review targets PostgreSQL 18 constraints.')
    tables=set(sa.inspect(conn).get_table_names(schema='public'))
    need(not set(NEW_TABLES)&tables,'Unexpected/partial 014 tables. Stop for review.')
    columns={row['name'] for row in common.metadata(conn,'retirement_join_request')['schema_columns']}
    need(columns=={'waiting_user_id','organisation_id','relationship_kind','requested_at'},'Original request schema differs; do not infer partial migration success.')
    checks={}
    for table,name in [('retirement_relationship','ck_retirement_relationship_kind'),('retirement_join_request','retirement_join_request_relationship_kind_check')]:
        rows=[row for row in common.metadata(conn,table)['constraints'] if row['conname']==name]
        need(len(rows)==1 and rows[0]['contype']=='c' and rows[0]['convalidated'],'Original kind check missing or unvalidated.')
        need(set(__import__('re').findall(r"'([^']*)'",rows[0]['definition']))=={'staff','resident','family_representative'},'Original kind check scope differs.')
        checks[table]=rows[0]
    for name in NEW_FUNCTIONS:
        need(conn.scalar(sa.text('SELECT to_regprocedure(:name) IS NULL'),dict(name='public.'+name+'()')) is True,'Unexpected 014 history/scope function.')
    for name in NEW_SEQUENCES+('ix_rcm_staff_home','uq_rcm_staff_home_user','uq_rcm_resident_access_active','ix_rcm_resident_access_home'):
        need(conn.scalar(sa.text('SELECT to_regclass(:name) IS NULL'),dict(name='public.'+name)) is True,'Unexpected 014 sequence/index.')
    expected={'retirement_operating_entity':{'id','managed_by_user_id','name','registration_key','revision'},
        'retirement_entity_director':{'id','entity_id','full_name','name_key','removed_at'},
        'retirement_organisation':{'operating_entity_id','property_tenure','property_owners','property_ownership_details'},
        'retirement_resident':{'id','organisation_id','reference','monthly_contribution','contribution_currency'},
        'retirement_waiting_user':{'id','user_id','discovery_consent'}}
    for table,names in expected.items():
        need(table in tables and names<={row['name'] for row in common.metadata(conn,table)['schema_columns']},'013/foundation prerequisite missing: '+table)
    need(conn.scalar(sa.text("SELECT has_schema_privilege(current_user,'public','CREATE') AND pg_has_role(current_user,relowner,'USAGE') FROM pg_class WHERE oid='public.retirement_join_request'::regclass")) is True,'Schema/request owner authority is missing. Never SET ROLE or change grants.')
    need(conn.scalar(sa.text("SELECT pg_has_role(current_user,relowner,'USAGE') FROM pg_class WHERE oid='public.retirement_relationship'::regclass")) is True,'Relationship owner authority missing.')
    return dict(postgresql_version=conn.scalar(sa.text('SHOW server_version')),original_kind_checks=checks,
        original_data_updates=0,existing_requests_preserved=True,planned_new_tables=list(NEW_TABLES),new_request_columns=list(REQUEST_COLUMNS))


def save_manifest(path, data):
    target = Path(path)
    need(target.is_absolute() and str(target).startswith('/tmp/'),'Use a new private /tmp working directory, then retrieve evidence securely.')
    directory = target.parent
    need(directory.is_dir() and not directory.is_symlink() and stat.S_IMODE(directory.stat().st_mode)==0o700,'Manifest directory must be private mode0700 and not a link.')
    raw = (json.dumps(data,sort_keys=True,indent=2,default=str)+'\n').encode()
    fd = os.open(str(target),os.O_WRONLY|os.O_CREAT|os.O_EXCL|getattr(os,'O_NOFOLLOW',0),0o600)
    with os.fdopen(fd,'wb') as stream:
        stream.write(raw);stream.flush();os.fsync(stream.fileno())
    return sha(raw)


def main():
    parser = argparse.ArgumentParser(description='014-only read-only preflight. Execution is separately gated in the transaction wrapper.')
    parser.add_argument('mode',choices=('preflight','verify-preflight'))
    parser.add_argument('--backup-report',required=True);parser.add_argument('--backup-report-sha256',required=True)
    parser.add_argument('--dump-sha256',required=True);parser.add_argument('--manifest',required=True)
    parser.add_argument('--manifest-sha256');parser.add_argument('--expected-deployment',required=True)
    args = parser.parse_args()
    root = Path.cwd()
    need(os.environ.get('RENDER')=='true' and os.environ.get('RENDER_GIT_COMMIT')==args.expected_deployment,'Wrong Render deployment; no database records accessed.')
    print('014 read-only stage: source.verify.begin',flush=True)
    common = load(root,'scripts/rcm_resident_optional_review.py',COMMON_SHA256)
    reference = load(root,'scripts/rcm_resident_reference_review.py',REFERENCE_HELPER_SHA256)
    guard = common.guard_module(root);declared=declarations(root)
    sources = common.sources(root)
    sources['scripts/rcm_resident_optional_review.py']=COMMON_SHA256
    sources['scripts/rcm_resident_reference_review.py']=REFERENCE_HELPER_SHA256
    need(sources.get('migrations/versions/rcm_role_workspaces_014.py')==MIGRATION_SHA256,'014 source pin differs.')
    print('014 read-only stage: database.configuration.begin',flush=True)
    engine, expected = guard.connect(root)
    try:
        backup = reference.backup_evidence(args,expected)
        print('014 read-only stage: database.connect.begin',flush=True)
        with engine.connect() as conn:
            tx=conn.begin()
            try:
                conn.exec_driver_sql('SET TRANSACTION ISOLATION LEVEL REPEATABLE READ READ ONLY')
                conn.exec_driver_sql("SET LOCAL lock_timeout='5s'")
                conn.exec_driver_sql("SET LOCAL statement_timeout='60s'")
                conn.exec_driver_sql("SET LOCAL TIME ZONE 'UTC'")
                conn.exec_driver_sql('SET LOCAL row_security=off')
                print('014 read-only stage: identity.verify.begin',flush=True)
                identity=guard.identity(conn,expected,True)
                identity['tls']=conn.scalar(sa.text('SELECT ssl FROM pg_stat_ssl WHERE pid=pg_backend_pid()'))
                need(identity['tls'] is True,'SSH database session TLS is required; do not relax it.')
                print('014 read-only stage: ancestry.verify.begin',flush=True)
                plan=migration_plan(conn,root,common,guard)
                need(backup['archived_heads']==plan['before_heads'],'Fresh backup heads differ from live preflight.')
                print('014 read-only stage: prerequisites.verify.begin',flush=True)
                facts=prerequisites(conn,common)
                print('014 read-only stage: preservation.snapshot.begin',flush=True)
                protected=snapshot(conn,common)
                state=dict(kind=KIND,format_version=1,deployment=args.expected_deployment,identity=identity,plan=plan,
                    sources=sources,runner_sha256=sha(Path(__file__).read_text(encoding='utf-8-sig').encode()),
                    backup_evidence=backup,snapshot=protected,functions=functions(conn),sequences=sequences(conn),
                    public_tables=sorted(sa.inspect(conn).get_table_names(schema='public')),facts=facts,reviewed_sql=declared['DDL'],not_null_catalogue=not_null_catalogue(conn))
                print('014 read-only stage: manifest.verify.begin',flush=True)
                if args.mode=='preflight':
                    manifest_sha=save_manifest(args.manifest,{**state,'created_utc':datetime.now(timezone.utc).isoformat()})
                else:
                    raw=Path(args.manifest).read_bytes();need(sha(raw)==args.manifest_sha256,'Original manifest hash differs.')
                    baseline=json.loads(raw);baseline.pop('created_utc',None)
                    need(baseline==state,'Original read-only preflight differs. Stop; no repair or baseline replacement.')
                    manifest_sha=args.manifest_sha256
                tx.rollback()
                print(json.dumps(dict(result='READ_ONLY_014_PREFLIGHT_PASSED_EXECUTION_NOT_APPROVED',
                    identity=identity,plan=plan,manifest_sha256=manifest_sha,backup_evidence=backup,
                    protected_counts={name:item['data']['count'] for name,item in protected.items()},
                    postgres18_not_null_records=sum(item['contype']=='n' for value in protected.values() for item in value['schema']['constraints']),
                    whole_public_not_null_records=len(state['not_null_catalogue']),
                    schema_data_separated=True,sequence_count=len(state['sequences']),
                    migration_executed=False,records_modified=False),sort_keys=True,indent=2),flush=True)
            except BaseException:
                if tx.is_active:tx.rollback()
                raise
    finally:
        engine.dispose()


if __name__=='__main__':
    try:
        main()
    except Exception as error:
        raise SystemExit('STOP: '+type(error).__name__+'. Credential/SQL parameter details suppressed. Preserve evidence; no automatic retry.') from None
