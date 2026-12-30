# Paste this ENTIRE block into the deployed Render Shell from the repository root.
# Backup completion is user-confirmed. No database operation occurs until prompts below.
(
set -euo pipefail
umask 077
[ -f AGENT.md ] && [ -d migrations ] || { echo 'STOP: change to the deployed repository root first.'; exit 1; }
[ "${RENDER:-}" = true ] || { echo 'STOP: use Render Shell with its assigned DATABASE_URL.'; exit 1; }
TASK_DIR=$(mktemp -d /tmp/rcm-activation-XXXXXXXX)
HELPER="$TASK_DIR/rcm_activation_review.py"
MANIFEST="$TASK_DIR/preflight.json"
cat > "$HELPER" <<'RCM_GUARDED_ACTIVATION_PY'
"""PREPARATION ONLY. Default mode is read-only; no import connects to any database.
Run from the deployed repository root only AFTER confirmed successful backup.
"""
import argparse
import hashlib
import io
import json
import os
from datetime import datetime,timezone
from pathlib import Path
import sqlalchemy as sa
from sqlalchemy.engine import make_url
from sqlalchemy.pool import NullPool
from alembic import command
from alembic.config import Config
from alembic.script import ScriptDirectory
from alembic.runtime.migration import MigrationContext,HeadMaintainer

TARGETS=['rcm_free_access_006','rcm_home_subscription_007','rcm_home_name_unique_008']
OLD={2:('WBH NPC',634),3:('WBH NPC',659)}
NEW_NAME='RCM Test Home'
SOURCES=['AGENT.md','migrations/env.py']+['migrations/versions/'+r+'.py' for r in TARGETS]
REVIEWED_SQL_SOURCES={'migrations/env.py': '4cb6af519e85872b9ac38576f18a8ca5ad06264435e45e54b9438e034625dea9', 'migrations/versions/rcm_free_access_006.py': '19a1c18272c62a7d3afdc6b5ad377c2386b72ef8395a4e71410c75644cfbfbc8', 'migrations/versions/rcm_home_subscription_007.py': '7146c686b0dcaac062dfbc11928c978712cdb0faaf77bb4e8240ce632aca1920', 'migrations/versions/rcm_home_name_unique_008.py': 'ff426f38dda77f2721ceb61a1472a6e931c1f448b6e74b4567c03356a99c96cb'}


def need(condition,message):
    if not condition:raise SystemExit('STOP: '+message)


def normal(value):return ' '.join(value.split()).casefold()


def digest(value):return hashlib.sha256(value).hexdigest()


def source_hashes(root):
    values={name:digest((root/name).read_text(encoding='utf-8-sig').encode()) for name in SOURCES}
    need(all(values[name]==expected for name,expected in REVIEWED_SQL_SOURCES.items()),'Migration/environment source differs from this prepared review. Stop for review.')
    return values


def connect(root):
    need(os.environ.get('RENDER')=='true','Use the deployed Render Shell and its assigned DATABASE_URL.')
    source=(root/'AGENT.md').read_text(encoding='utf-8-sig');source=source[source.index('## AIT Production Database'):]
    expected={}
    for line in source.splitlines():
        if line.startswith('|'):
            pair=[v.strip().strip('`') for v in line.strip('|').split('|')]
            if len(pair)==2:expected.setdefault(*pair)
    raw=os.environ.get('DATABASE_URL');need(raw,'Assigned DATABASE_URL missing.')
    url=make_url(raw.replace('postgres://','postgresql://',1))
    need((url.host,url.database,url.username,url.port or 5432)==(expected['Database hostname'],expected['Database name'],expected['Session/login user'],int(expected['Port'])),'Configured identity mismatch; no records accessed.')
    return sa.create_engine(url,poolclass=NullPool),expected


def identity(conn,expected,read_only):
    driver=conn.connection.driver_connection
    if hasattr(driver,'get_dsn_parameters'):p=driver.get_dsn_parameters()
    else:p={k:getattr(driver.info,k) for k in ('host','dbname','user','port')}
    need((p['host'],p['dbname'],p['user'],int(p['port']))==(expected['Database hostname'],expected['Database name'],expected['Session/login user'],int(expected['Port'])),'Actual driver identity mismatch.')
    row=dict(conn.execute(sa.text("SELECT current_database() AS database,session_user AS login,current_user AS effective,current_setting('role') AS active_role,current_schema() AS schema,inet_server_port() AS port,current_setting('transaction_read_only') AS read_only,current_setting('session_replication_role') AS replication_role")).mappings().one())
    want=dict(database=expected['Database name'],login=expected['Session/login user'],effective=expected['Effective database role'],active_role=expected['Active role'],schema=expected['Schema'],port=int(expected['Port']),read_only='on' if read_only else 'off',replication_role='origin')
    need(row==want,'Runtime identity/role/read-only mismatch. Never SET ROLE to bypass.')
    return row


def config(root,conn=None,approved=False):
    cfg=Config();cfg.set_main_option('script_location',str(root/'migrations'))
    cfg.attributes.update(skip_app_metadata=True)
    if conn is not None:cfg.attributes['connection']=conn
    if approved:cfg.attributes.update(rcm_free_access_approved=True,rcm_home_subscription_approved=True,rcm_home_name_unique_approved=True)
    return cfg


def plan(conn,root):
    source_hashes(root)
    heads=tuple(conn.scalars(sa.text('SELECT version_num FROM public.alembic_version ORDER BY version_num')))
    scripts=ScriptDirectory.from_config(config(root))
    for head in heads:need(scripts.get_revision(head) is not None,'Unresolved recorded Alembic head: '+head)
    steps=scripts._upgrade_revs(TARGETS[-1],heads)
    pending=[step.revision.revision for step in steps]
    result={'before_heads':list(heads),'pending':pending}
    need(pending==TARGETS,'Reviewed sequence is not exactly006/007/008. Actual pending plan: '+str(pending)+'. Review prerequisites/tracking; do not replay003 over payment tables.')
    preview=HeadMaintainer(MigrationContext.configure(dialect_name='postgresql',opts={'as_sql':True,'output_buffer':io.StringIO()}),set(heads))
    for step in steps:preview.update_to_step(step)
    result['after_heads']=sorted(preview.heads)
    result['prerequisite']='rcm_commercial_payment_003 already applied as an ancestor; rcm_join_requests_005 is not required'
    return result


def prerequisites(conn):
    ins=sa.inspect(conn)
    need(conn.dialect.server_version_info>=(18,0) and conn.scalar(sa.text('SHOW server_encoding'))=='UTF8','008 requires PostgreSQL18+/UTF8.')
    compatible=conn.scalar(sa.text("""SELECT EXISTS(SELECT 1 FROM pg_catalog.pg_collation c
        JOIN pg_catalog.pg_namespace n ON n.oid=c.collnamespace
        WHERE n.nspname='pg_catalog' AND c.collname='pg_unicode_fast'
        AND c.collprovider='b' AND c.collencoding=pg_catalog.pg_char_to_encoding('UTF8')
        AND c.colllocale='PG_UNICODE_FAST' AND c.collisdeterministic)"""))
    if not compatible:
        candidates=[dict(row) for row in conn.execute(sa.text("""SELECT n.nspname AS schema,c.collname,c.collprovider,c.collencoding,c.colllocale,c.collisdeterministic
            FROM pg_catalog.pg_collation c JOIN pg_catalog.pg_namespace n ON n.oid=c.collnamespace
            WHERE n.nspname='pg_catalog' AND (c.collname ILIKE '%unicode%fast%' OR c.colllocale='PG_UNICODE_FAST') ORDER BY c.collname""")).mappings()]
        print('008 collation catalogue diagnostics:',json.dumps(candidates,default=str,sort_keys=True))
    need(compatible,'008 requires exact pg_catalog.pg_unicode_fast: built-in provider, deterministic UTF8 and locale PG_UNICODE_FAST. No fallback or schema change performed.')
    need(conn.scalar(sa.text("SELECT has_schema_privilege(current_user,'public','CREATE')")),'Schema CREATE privilege missing; do not change grants automatically.')
    required={
      'user':{'id'},'retirement_organisation':{'id','name','owner_user_id'},
      'retirement_home_wallet':{'organisation_id','balance','activated_at','activation_reference','accepts_members'},
      'retirement_home_credit':{'reference','organisation_id','tokens','amount_cents','currency'},
      'retirement_registration_order':{'id','owner_user_id','home_name','pricing_values','reference','organisation_id','status','tokens','paid_at','amount_cents','settlement_currency'}}
    optional={
      'retirement_role':{'id','code','name'},
      'retirement_membership':{'id','organisation_id','user_id','status','requested_role_id','approved_role_id','requested_at','reviewed_at','reviewed_by_user_id','review_reason'},
      'retirement_waiting_user':{'id','user_id','preferred_name','home_name_clue','discovery_consent','consent_updated_at','created_at','updated_at'},
      'retirement_association_review':{'id','organisation_id','waiting_user_id','decision','reviewed_by_user_id','reviewed_at','version'},
      'retirement_join_request':{'waiting_user_id','organisation_id','relationship_kind','requested_at'}}
    tables=set(ins.get_table_names(schema='public'))
    for table,columns in dict(required,**{k:v for k,v in optional.items() if k in tables}).items():
        need(table in tables and columns<={c['name'] for c in ins.get_columns(table,schema='public')},'Physical prerequisite/partial table needs separate review: '+table)
    unique=ins.get_unique_constraints('retirement_organisation',schema='public')+[i for i in ins.get_indexes('retirement_organisation',schema='public') if i.get('unique')]
    need(not any(set(c.get('column_names') or [])=={'owner_user_id'} for c in unique),'Obsolete owner cardinality remains. Review004 separately; do not add it to this plan automatically.')
    for table in ('retirement_home_subscription','retirement_home_token_event','retirement_home_name_claim'):
        need(table not in tables,'Unexpected partial/already applied007/008 schema: '+table)
    need(not conn.scalar(sa.text("SELECT to_regprocedure('public.rcm_home_name_key(text)') IS NOT NULL")),'Unexpected008 function exists; review tracking/schema.')
    permissions=conn.execute(sa.text("""SELECT c.relname,pg_has_role(current_user,c.relowner,'USAGE') OR r.rolsuper AS may_alter
        FROM pg_class c JOIN pg_namespace n ON n.oid=c.relnamespace CROSS JOIN pg_roles r
        WHERE n.nspname='public' AND r.rolname=current_user AND c.relkind IN ('r','p')
        AND c.relname IN ('retirement_organisation','retirement_home_wallet','retirement_registration_order','retirement_membership')""")).all()
    need(all(row.may_alter for row in permissions),'Required ALTER/table-owner authority missing; do not SET ROLE or GRANT.')
    return {'owner_cardinality_clear':True,'foundation':sorted(required),'existing_association_tables':sorted(set(optional)&tables)}


def homes(conn,renamed=False):
    rows=[dict(row) for row in conn.execute(sa.text('SELECT h.id,h.name,h.owner_user_id,w.balance,w.activation_reference FROM public.retirement_organisation h JOIN public.retirement_home_wallet w ON w.organisation_id=h.id WHERE h.id IN (2,3) ORDER BY h.id')).mappings()]
    need(len(rows)==2,'Exactly homes2 and3 and both wallets must exist.')
    for row in rows:
        name,owner=OLD[row['id']]
        if renamed and row['id']==3:name=NEW_NAME
        need(row['name']==name and row['owner_user_id']==owner and row['balance']==100,'Home name/administrator/100-token guard failed for ID '+str(row['id']))
        proof=conn.scalar(sa.text("""SELECT EXISTS(SELECT 1 FROM public.retirement_registration_order o JOIN public.retirement_home_credit c ON c.reference=o.reference AND c.organisation_id=o.organisation_id
            WHERE o.organisation_id=:home AND o.reference=:ref AND o.owner_user_id=:owner AND o.status='paid' AND o.paid_at IS NOT NULL AND c.tokens=o.tokens AND c.amount_cents=o.amount_cents AND c.currency=o.settlement_currency)"""),dict(home=row['id'],ref=row['activation_reference'],owner=owner))
        need(proof,'Original paid wallet/order/credit proof mismatch for home '+str(row['id']))
    if not renamed:
        named=[(r.id,normal(r.name)) for r in conn.execute(sa.text('SELECT id,name FROM public.retirement_organisation'))]
        need({r[0] for r in named if r[1]=='wbh npc'}=={2,3},'Unexpected WBH NPC identity group; review before rename.')
        need(not any(r[1]==normal(NEW_NAME) for r in named),'Target home name already exists.')
        inflight=conn.scalar(sa.text("""SELECT count(*) FROM public.retirement_registration_order WHERE status!='paid' AND
            (organisation_id=3 OR pricing_values->>'_setup_home_id'='3' OR
            (owner_user_id=659 AND lower(regexp_replace(trim(home_name),'[[:space:]]+',' ','g'))='wbh npc'))"""))
        need(inflight==0,'Home3 has an unpaid/in-flight order; review it first without changing historical names.')
    return rows


def relation(conn,name):return 'public.'+conn.dialect.identifier_preparer.quote(name)


def table_digest(conn,name,columns,rename=False,role_ids=None):
    q=conn.dialect.identifier_preparer.quote
    args=','.join("'"+c.replace("'","''")+"',"+('CASE WHEN t.id=3 THEN CAST(:name AS text) ELSE t.name END' if rename and c=='name' else 't.'+q(c)) for c in columns)
    where=' WHERE t.id=ANY(:ids)' if role_ids is not None else ' WHERE t.id IN (634,659)' if name=='user' else " WHERE t.subject_slug='retire'" if name=='Paystack_payment' else " WHERE t.key='rcm_token_pricing_v1' OR t.key LIKE 'rcm_monthly_subscription%'" if name=='system_settings' else " WHERE lower(t.program_slug)='retire'" if name=='universal_signup_bonus' else " WHERE t.subject_id=46" if name=='subject_country_price' else ''
    query='SELECT jsonb_build_object('+args+')::text FROM '+relation(conn,name)+' t'+where+' ORDER BY 1'
    hashed=hashlib.sha256();count=0
    for value in conn.scalars(sa.text(query),dict(name=NEW_NAME,ids=role_ids or [])):
        raw=value.encode();hashed.update(len(raw).to_bytes(8,'big'));hashed.update(raw);count+=1
    return {'count':count,'sha256':hashed.hexdigest()}


def column_definitions(conn,table):
    # Catalogue metadata only, including all user-column names; never their data.
    return {column['name']:{'type':column['type'].compile(dialect=conn.dialect),'nullable':bool(column['nullable'])}
            for column in sa.inspect(conn).get_columns(table,schema='public')}


def snapshot(conn):
    ins=sa.inspect(conn);tables=ins.get_table_names(schema='public');names=[n for n in tables if n.startswith('retirement_')]+['user','Paystack_payment']+[n for n in ('system_settings','universal_signup_bonus','subject_country_price') if n in tables]
    result={}
    for name in sorted(names):
        definitions=column_definitions(conn,name)
        schema_columns=list(definitions)
        fingerprint_columns=[c for c in schema_columns if c in ('id','name','email','is_active')] if name=='user' else list(schema_columns)
        ids=list(conn.scalars(sa.text('SELECT id FROM public.retirement_role ORDER BY id'))) if name=='retirement_role' else None
        result[name]={'schema_columns':schema_columns,'column_definitions':definitions,'fingerprint_columns':fingerprint_columns,
            'role_ids':ids,'foreign_keys':ins.get_foreign_keys(name,schema='public'),
            'before':table_digest(conn,name,fingerprint_columns,role_ids=ids),
            'after':table_digest(conn,name,fingerprint_columns,rename=name=='retirement_organisation',role_ids=ids)}
    return result


def verify(conn,baseline):
    need(list(conn.scalars(sa.text('SELECT version_num FROM public.alembic_version ORDER BY version_num')))==baseline['plan']['after_heads'],'Final heads differ; never stamp or rerun.')
    homes(conn,renamed=True)
    ins=sa.inspect(conn)
    additions={'retirement_organisation':{'home_country_code'},'retirement_membership':{'association_approved_at','association_approved_by_user_id'}}
    for table,record in baseline['snapshot'].items():
        definitions=column_definitions(conn,table)
        columns=set(definitions);original=set(record['schema_columns'])
        need(original<=columns and columns-original<=additions.get(table,set()),'Unexpected columns: '+table)
        nullable_changes={'retirement_home_wallet':{'activated_at','activation_reference'},'retirement_membership':{'status'}}
        for column,prior in record['column_definitions'].items():
            expected=dict(prior)
            if column in nullable_changes.get(table,set()):expected['nullable']=True
            need(definitions[column]==expected,'Unexpected column definition: '+table+'.'+column)
        current_fks=ins.get_foreign_keys(table,schema='public')
        need(all(fk in current_fks for fk in record['foreign_keys']),'An original foreign key changed: '+table)
        for column in columns-original:
            need(conn.scalar(sa.text('SELECT count(*) FROM '+relation(conn,table)+' WHERE '+conn.dialect.identifier_preparer.quote(column)+' IS NOT NULL'))==0,'Historical column unexpectedly backfilled: '+table+'.'+column)
        need(table_digest(conn,table,record['fingerprint_columns'],role_ids=record['role_ids'])==record['after'],'Preservation fingerprint mismatch: '+table)
        if table=='retirement_role':
            extra=conn.execute(sa.text('SELECT code FROM public.retirement_role WHERE NOT(id=ANY(:ids))'),dict(ids=record['role_ids'])).scalars().all()
            need(extra in ([],['organisation_owner']),'Unexpected role catalogue rows.')
    for table in ('retirement_home_subscription','retirement_home_token_event'):
        need(conn.scalar(sa.text('SELECT count(*) FROM '+relation(conn,table)))==0,'Unexpected grant/deduction/enrolment rows. Do not rerun; inspect live activity.')
    claims=conn.execute(sa.text('SELECT organisation_id,legacy_conflict FROM public.retirement_home_name_claim WHERE organisation_id IN (2,3) ORDER BY organisation_id')).all()
    need(claims==[(2,False),(3,False)],'Renamed home identity claims do not resolve to distinct IDs.')
    need(conn.scalar(sa.text("SELECT count(*) FROM public.retirement_home_name_claim WHERE (organisation_id=2 AND name_key=public.rcm_home_name_key('WBH NPC')) OR (organisation_id=3 AND name_key=public.rcm_home_name_key('RCM Test Home'))"))==2,'Canonical names mismatch.')
    # No insert/update probes: verification is SELECT/catalog only.
    return dict(homes=homes(conn,renamed=True),heads=baseline['plan']['after_heads'],
        original_tables_verified=sorted(baseline['snapshot']),
        historical_orders=[dict(row) for row in conn.execute(sa.text('SELECT id,organisation_id,home_name,reference,status FROM public.retirement_registration_order WHERE organisation_id IN (2,3) ORDER BY id')).mappings()],
        new_subscriptions=0,new_grant_or_deduction_events=0)


def verify_rollback(conn,baseline):
    """Read-only only. Legacy manifests are never accepted for activation."""
    heads=list(conn.scalars(sa.text('SELECT version_num FROM public.alembic_version ORDER BY version_num')))
    need(heads==baseline['plan']['before_heads'],'Rollback heads do not match the failed-run preflight. Do not stamp or retry.')
    original_homes=homes(conn,renamed=False)
    ins=sa.inspect(conn)
    original_tables={name for name in baseline['snapshot'] if name.startswith('retirement_')}
    current_tables={name for name in ins.get_table_names(schema='public') if name.startswith('retirement_')}
    need(current_tables==original_tables,'Retirement table set differs from before migration. Review rollback state.')
    limitations=[]
    for table,record in baseline['snapshot'].items():
        definitions=column_definitions(conn,table)
        if 'schema_columns' in record:
            need(set(definitions)==set(record['schema_columns']),'Rollback schema-column mismatch: '+table)
            need(definitions==record['column_definitions'],'Rollback column-definition mismatch: '+table)
        elif table=='user':
            # Old manifest captured only selected data columns, not a complete schema.
            need(set(record['columns'])<=set(definitions),'Original selected user columns missing.')
            limitations.append('Legacy user manifest contains no full user-schema baseline; its selected-column data fingerprint is verified, full schema is reported for review only.')
        else:
            need(set(definitions)==set(record['columns']),'Rollback legacy schema-column mismatch: '+table)
        columns=record.get('fingerprint_columns',record.get('columns'))
        need(table_digest(conn,table,columns,role_ids=record['role_ids'])==record['before'],'Rollback original-data fingerprint mismatch: '+table)
        if table=='retirement_role':
            need(list(conn.scalars(sa.text('SELECT id FROM public.retirement_role ORDER BY id')))==record['role_ids'],'Unexpected role rows after rollback.')
        need(ins.get_foreign_keys(table,schema='public')==record['foreign_keys'],'Rollback foreign-key mismatch: '+table)
    for function in ('public.rcm_home_name_key(text)','public.rcm_guard_home_name()','public.rcm_home_event_immutable()'):
        need(not conn.scalar(sa.text('SELECT to_regprocedure(:name) IS NOT NULL'),dict(name=function)),'Unexpected post-migration function remains: '+function)
    if baseline.get('format_version')!=2:
        limitations.append('Legacy manifests do not contain type/nullability baselines; those attributes cannot be retrospectively compared.')
    return dict(result='ROLLBACK_VERIFIED_FOR_RECORDED_BASELINE',heads=heads,homes=original_homes,
        original_fingerprints_verified=sorted(baseline['snapshot']),subscription_or_claim_tables_absent=True,
        verification_limitations=limitations,user_schema_metadata=column_definitions(conn,'user'))


def write_manifest(path,value):
    raw=json.dumps(value,default=str,sort_keys=True,indent=2).encode()
    fd=os.open(path,os.O_WRONLY|os.O_CREAT|os.O_EXCL,0o600)
    with os.fdopen(fd,'wb') as out:out.write(raw)
    print('Review manifest:',path,'SHA256:',digest(raw))


def main():
    parser=argparse.ArgumentParser(description='PREPARED ONLY. Never run before successful backup and review.')
    parser.add_argument('mode',choices=('preflight','execute','verify','verify-rollback'))
    parser.add_argument('--backup-success-confirmed',action='store_true')
    parser.add_argument('--backup-reference',required=True)
    parser.add_argument('--backup-completed-at',required=True,help='Actual successful completion timestamp, with timezone; not06:22 start time')
    parser.add_argument('--manifest',required=True)
    parser.add_argument('--reviewed-manifest-sha256')
    parser.add_argument('--execution-approval',default='NOT_APPROVED')
    args=parser.parse_args()
    need(args.backup_success_confirmed,'Backup started is not backup completed. Confirm successful recoverable backup first.')
    need(len(args.backup_reference)>=8 and not args.backup_reference.upper().startswith(('TODO','REPLACE','EXAMPLE')),'Supply actual completed recoverable backup reference.')
    completed=datetime.fromisoformat(args.backup_completed_at)
    need(completed.tzinfo is not None and completed<=datetime.now(timezone.utc),'Actual completed backup timestamp with timezone required.')
    root=Path.cwd();need((root/'AGENT.md').is_file() and (root/'migrations').is_dir(),'Run from deployed repository root.')
    baseline=None
    if args.mode!='preflight':
        raw=Path(args.manifest).read_bytes();need(digest(raw)==args.reviewed_manifest_sha256,'Reviewed manifest SHA256 mismatch.')
        baseline=json.loads(raw)
        need(baseline['backup_reference']==args.backup_reference and baseline['backup_completed_at']==args.backup_completed_at,'Backup evidence differs from reviewed preflight.')
        if args.mode!='verify-rollback':
            need(baseline.get('format_version')==2,'A new format2 preflight manifest is required. Old manifests are read-only rollback evidence only.')
            need(baseline['runner_sha256']==digest(Path(__file__).read_text(encoding='utf-8-sig').encode()),'Prepared runner changed since preflight review.')
            need(baseline['sources']==source_hashes(root),'Reviewed source changed; repeat preflight/review, not execution.')
            need(baseline['deployment']==os.environ.get('RENDER_GIT_COMMIT'),'Deployed revision changed since review.')
    if args.mode=='execute':need(args.execution_approval=='APPROVED_RENAME_HOME_3_AND_RCM_006_007_008','Separate reviewed migration execution approval required; current approval is preparation/rename only.')
    engine,expected=connect(root);commit_started=False
    try:
        with engine.connect() as conn:
            tx=conn.begin()
            try:
                conn.exec_driver_sql('SET TRANSACTION ISOLATION LEVEL '+('READ COMMITTED READ WRITE' if args.mode=='execute' else 'REPEATABLE READ READ ONLY'))
                conn.exec_driver_sql("SET LOCAL lock_timeout='5s'");conn.exec_driver_sql("SET LOCAL statement_timeout='60s'")
                ident=identity(conn,expected,args.mode!='execute')
                if args.mode=='preflight':
                    proposed=plan(conn,root);foundation=prerequisites(conn);observed=homes(conn)
                    value=dict(format_version=2,identity=ident,runner_sha256=digest(Path(__file__).read_text(encoding='utf-8-sig').encode()),backup_reference=args.backup_reference,backup_completed_at=args.backup_completed_at,
                        deployment=os.environ.get('RENDER_GIT_COMMIT'),sources=source_hashes(root),plan=proposed,physical_prerequisites=foundation,homes=observed,snapshot=snapshot(conn))
                    write_manifest(args.manifest,value);print(json.dumps({'plan':proposed,'homes':observed},default=str,indent=2));tx.rollback()
                elif args.mode=='verify-rollback':
                    verified=verify_rollback(conn,baseline);tx.rollback();print(json.dumps(verified,default=str,indent=2));print('READ-ONLY ROLLBACK CHECK PASSED for the recorded baseline; review any legacy-schema limitations above.')
                elif args.mode=='verify':
                    verified=verify(conn,baseline);tx.rollback();print(json.dumps(verified,default=str,indent=2));print('READ-ONLY VERIFIED: preservation fingerprints and expected migration heads match.')
                else:
                    need(conn.scalar(sa.text("SELECT pg_try_advisory_xact_lock(hashtextextended('rcm_activation_006_007_008',0))")),'Another activation is running.')
                    tables=[n for n in sa.inspect(conn).get_table_names(schema='public') if n.startswith('retirement_')]
                    conn.exec_driver_sql('LOCK TABLE '+','.join(relation(conn,n) for n in sorted(tables)+['alembic_version'])+' IN SHARE ROW EXCLUSIVE MODE')
                    conn.exec_driver_sql('SELECT id FROM public."user" WHERE id IN (634,659) FOR SHARE')
                    need(plan(conn,root)==baseline['plan'],'Live plan changed; review again.')
                    prerequisites(conn);homes(conn)
                    need(snapshot(conn)==baseline['snapshot'],'Preflight data changed; do not overwrite or reset records.')
                    updated=conn.execute(sa.text("UPDATE public.retirement_organisation SET name=:name WHERE id=3 AND owner_user_id=659 AND name='WBH NPC' RETURNING id"),dict(name=NEW_NAME)).scalars().all()
                    need(updated==[3],'Rename must affect exactly home3.')
                    cfg=config(root,conn,approved=True)
                    # Exact ordered steps; one caller-owned transaction, no app metadata/startup.
                    for target in TARGETS:command.upgrade(cfg,target)
                    need(conn.in_transaction(),'Unexpected early migration commit.')
                    conn.exec_driver_sql('SET CONSTRAINTS ALL IMMEDIATE')
                    verify(conn,baseline)
                    commit_started=True;tx.commit()
                    print('COMMITTED: home3 name only, then006→007→008; owners,100-token balances and histories preserved. Run separate verify now.')
            except BaseException:
                try:
                    if tx.is_active:tx.rollback()
                finally:
                    if args.mode=='execute':print('COMMIT OUTCOME UNCERTAIN: verify before any retry.' if commit_started else 'ROLLED BACK: migration transaction was not committed.')
                raise
    finally:engine.dispose()


if __name__=='__main__':
    try:main()
    except Exception as error:raise SystemExit('STOP: '+type(error).__name__+'. No credentials or SQL parameters logged; inspect the reviewed preflight/catalog securely.') from None
RCM_GUARDED_ACTIVATION_PY
printf '\nCompleted recoverable backup ID/reference: '
IFS= read -r BACKUP_REF </dev/tty
printf 'Actual successful backup completion (ISO timestamp with timezone, e.g. YYYY-MM-DDTHH:MM:SS+02:00): '
IFS= read -r BACKUP_COMPLETED_AT </dev/tty
python "$HELPER" preflight \
  --backup-success-confirmed \
  --backup-reference "$BACKUP_REF" \
  --backup-completed-at "$BACKUP_COMPLETED_AT" \
  --manifest "$MANIFEST"
REVIEWED_SHA256=$(python -c 'import hashlib,pathlib,sys; print(hashlib.sha256(pathlib.Path(sys.argv[1]).read_bytes()).hexdigest())' "$MANIFEST")
printf '\nReview the preflight above: only home 3 (owner 659) is renamed; both wallets must remain 100.\n'
printf 'Only rcm_free_access_006 -> rcm_home_subscription_007 -> rcm_home_name_unique_008 may run.\n'
printf 'Type APPLY_RENAME_3_006_007_008 to approve this displayed transaction, or anything else to stop: '
IFS= read -r CONFIRM </dev/tty
[ "$CONFIRM" = APPLY_RENAME_3_006_007_008 ] || { echo "STOPPED: no rename or migration executed. Read-only manifest retained at $MANIFEST"; exit 1; }
EXECUTION_STATUS=0
python "$HELPER" execute \
  --backup-success-confirmed \
  --backup-reference "$BACKUP_REF" \
  --backup-completed-at "$BACKUP_COMPLETED_AT" \
  --manifest "$MANIFEST" \
  --reviewed-manifest-sha256 "$REVIEWED_SHA256" \
  --execution-approval APPROVED_RENAME_HOME_3_AND_RCM_006_007_008 || EXECUTION_STATUS=$?
printf '\nFresh READ-ONLY post-migration verification (no replay):\n'
if python "$HELPER" verify \
  --backup-success-confirmed \
  --backup-reference "$BACKUP_REF" \
  --backup-completed-at "$BACKUP_COMPLETED_AT" \
  --manifest "$MANIFEST" \
  --reviewed-manifest-sha256 "$REVIEWED_SHA256"; then
  echo 'Verified: Home 2 /634 /WBH NPC /100; Home 3 /659 /RCM Test Home /100; original financial fingerprints and expected heads.'
else
  echo 'STOP: verification did not pass. Do NOT rerun migration commands or stamp tracking. Preserve the output and manifest for review.'
  printf 'Helper: %s\nManifest: %s\nReviewed SHA256: %s\n' "$HELPER" "$MANIFEST" "$REVIEWED_SHA256"
  exit 1
fi
printf 'Preservation manifest retained: %s\n' "$MANIFEST"
if [ "$EXECUTION_STATUS" -ne 0 ]; then
  echo 'Execution returned an error although the fresh verification passed. Retain both outputs for review; do NOT repeat execution.'
  exit 1
fi
)
