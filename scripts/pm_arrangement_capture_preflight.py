"""Read-only Render identity, ancestry and preservation inventory. No app factory/DDL."""
import argparse,ast,hashlib,json,os,re
from pathlib import Path
from sqlalchemy import create_engine,text
from sqlalchemy.engine import make_url
from sqlalchemy.pool import NullPool
ROOT=Path(__file__).resolve().parents[1]
TARGET='pm_arrangement_capture_002'
TABLES=('bil_municipal_arrangement','bil_municipal_arrangement_payment','bil_municipal_arrangement_event')
# Protocol identities belong in AGENT.md; these are fail-closed runtime guard constants.
HOST='dpg-d4bkqsf5r7bs73989ia0-a'


def require(condition,message):
    if not condition:raise RuntimeError(message)


def revision_graph():
    graph={}
    for path in sorted((ROOT/'migrations/versions').glob('*.py')):
        values={}
        for node in ast.parse(path.read_text(encoding='utf-8-sig')).body:
            targets=node.targets if isinstance(node,ast.Assign) else [node.target] if isinstance(node,ast.AnnAssign) else []
            for target in targets:
                if isinstance(target,ast.Name) and target.id in ('revision','down_revision','depends_on'):
                    try:values[target.id]=ast.literal_eval(node.value)
                    except (ValueError,TypeError):raise RuntimeError('Nonliteral migration metadata: '+path.name) from None
        if 'revision' not in values:continue
        revision=values['revision'];require(revision not in graph,'Duplicate revision in source')
        parents=[]
        for key in ('down_revision','depends_on'):
            raw=values.get(key)
            if raw:parents.extend([raw] if isinstance(raw,str) else raw)
        graph[revision]=dict(parents=parents,file=path.name)
    return graph


def ancestry(graph,heads):
    visited=set();ordered=[];active=set()
    def visit(revision):
        require(revision in graph,'Unresolved migration revision: '+revision)
        require(revision not in active,'Cyclic migration metadata')
        if revision in visited:return
        active.add(revision)
        for parent in graph[revision]['parents']:visit(parent)
        active.remove(revision);visited.add(revision);ordered.append(revision)
    for head in heads:visit(head)
    return ordered


def preservation(conn):
    result={}
    for table in TABLES:
        require(conn.execute(text('SELECT to_regclass(:table)'),dict(table='public.'+table)).scalar(), 'Missing required table: '+table)
        digest=hashlib.sha256();count=0
        # No raw record data or personal fields leave the deployed process.
        projection="(to_jsonb(t)-'capture_terms')" if table==TABLES[0] else 'to_jsonb(t)'
        rows=conn.execution_options(stream_results=True).execute(text('SELECT id,md5('+projection+'::text) AS row_hash FROM public.'+table+' t ORDER BY id'))
        for row in rows:
            digest.update((str(row.id)+':'+row.row_hash+'\n').encode());count+=1
        rows.close();result[table]=dict(rows=count,ordered_row_fingerprint=digest.hexdigest())
    return result


def main():
    parser=argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--expected-commit',required=True)
    parser.add_argument('--output',help='Optional non-secret JSON report file')
    args=parser.parse_args()
    require(re.fullmatch('[0-9a-f]{40}',args.expected_commit),'Supply full deployed commit SHA')
    require(os.environ.get('RENDER')=='true' and os.environ.get('RENDER_GIT_COMMIT')==args.expected_commit,'Run in the deployed Render service at the reviewed commit')
    raw=os.environ.get('DATABASE_URL','');require(raw,'Assigned DATABASE_URL missing')
    url=make_url(re.sub(r'^postgres:', 'postgresql:',raw))
    require(url.get_backend_name()=='postgresql' and (url.host,url.database,url.port or 5432)==(HOST,'ait_platform_db',5432),'Configured identity mismatch; no connection attempted')
    graph=revision_graph();target_order=ancestry(graph,[TARGET])
    engine=create_engine(url,poolclass=NullPool,connect_args={'connect_timeout':10})
    try:
        with engine.connect() as conn:
            tx=conn.begin()
            try:
                conn.exec_driver_sql('SET TRANSACTION ISOLATION LEVEL REPEATABLE READ READ ONLY')
                conn.exec_driver_sql("SET LOCAL lock_timeout='5s'")
                conn.exec_driver_sql("SET LOCAL statement_timeout='30s'")
                conn.exec_driver_sql("SET LOCAL TIME ZONE 'UTC'")
                conn.exec_driver_sql("SET LOCAL DateStyle='ISO, YMD'")
                driver=conn.connection.driver_connection
                driver_host=getattr(getattr(driver,'info',None),'host',None)
                if driver_host is None and hasattr(driver,'get_dsn_parameters'):driver_host=driver.get_dsn_parameters().get('host')
                require(driver_host==HOST,'Actual driver hostname mismatch')
                identity=dict(conn.execute(text("""SELECT current_database() AS database,session_user AS login,
                    current_user AS effective_role,current_setting('role') AS active_role,current_schema() AS schema,
                    inet_server_port() AS port,inet_server_addr()::text AS backend_address,current_setting('transaction_read_only') AS read_only,
                    current_setting('server_version') AS server_version,transaction_timestamp() AS verified_at""")).mappings().one())
                print(json.dumps(dict(phase='read_only_identity',configured_host=url.host,driver_host=driver_host,runtime=identity),indent=2,default=str))
                require((identity['database'],identity['login'],identity['effective_role'],identity['active_role'],identity['schema'],identity['port'],identity['read_only'])==
                    ('ait_platform_db','aitplatformdb_retirement','ait_platform_db_user','ait_platform_db_user','public',5432,'on'),'Runtime production identity mismatch; no records inspected')
                heads=list(conn.execute(text('SELECT version_num FROM public.alembic_version ORDER BY version_num')).scalars())
                applied=set(ancestry(graph,heads));pending=[r for r in target_order if r not in applied]
                columns=[dict(row) for row in conn.execute(text("SELECT column_name,data_type,is_nullable,column_default FROM information_schema.columns WHERE table_schema='public' AND table_name='bil_municipal_arrangement' ORDER BY ordinal_position")).mappings()]
                constraints=[dict(row) for row in conn.execute(text("SELECT conname,pg_get_constraintdef(oid) AS definition,convalidated FROM pg_constraint WHERE conrelid='public.bil_municipal_arrangement'::regclass ORDER BY conname")).mappings()]
                rights=dict(conn.execute(text("SELECT pg_get_userbyid(c.relowner) AS table_owner,pg_has_role(current_user,c.relowner,'USAGE') AS inherits_owner,has_schema_privilege(current_user,'public','USAGE') AS schema_usage FROM pg_class c WHERE c.oid='public.bil_municipal_arrangement'::regclass")).mappings().one())
                report=dict(read_only=True,migration_executed=False,deployed_commit=args.expected_commit,
                    configured_host=url.host,configured_login=url.username,driver_host=driver_host,identity=identity,
                    current_revisions=heads,target=TARGET,target_dependency_order=target_order,
                    pending_target_plan=pending,unapproved_prerequisites=[r for r in pending if r!=TARGET],
                    target_already_applied=TARGET in applied,columns=columns,constraints=constraints,ddl_rights=rights,
                    preservation=preservation(conn),backup_verified=False,
                    execution_hold='Review identity, prerequisites, physical schema, backup and explicit migration approval. No DDL or revision tracking was changed.')
                output=json.dumps(report,indent=2,default=str)
                if args.output:Path(args.output).write_text(output+'\n',encoding='utf-8')
                print(output)
            finally:tx.rollback()
    finally:engine.dispose()


if __name__=='__main__':
    try:main()
    except Exception as error:
        # Never print SQLAlchemy/driver exceptions, which may include credentials.
        if isinstance(error,RuntimeError):raise SystemExit('STOP: '+str(error)) from None
        raise SystemExit('STOP: read-only preflight failed ('+type(error).__name__+'); inspect securely') from None
