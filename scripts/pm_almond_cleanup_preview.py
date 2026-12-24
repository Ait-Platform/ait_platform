"""Read-only, identity-verified Almond backup and MAR012/MAR014 cleanup preview. No repair/delete mode."""
import argparse,hashlib,json,os,re
from collections import defaultdict
from datetime import datetime,timezone
from pathlib import Path
import sqlalchemy as sa
from sqlalchemy.engine import make_url

ROOT=Path(__file__).resolve().parents[1]
PROPERTY_ID=26
LIMIT=50000


def need(ok,message):
    if not ok:raise SystemExit('STOP: '+message)


def quoted(name):return '"'+str(name).replace('"','""')+'"'


def protocol():
    body=(ROOT/'AGENT.md').read_text(encoding='utf-8-sig').split('## AIT Production Database',1)[1]
    return {key:value for key,value in re.findall(r'^\| ([^|]+?) \| `([^`]+)` \|',body,re.M)}


def exclusive(path,data):
    payload=json.dumps(data,default=str,ensure_ascii=False,sort_keys=True,indent=2).encode('utf-8')
    fd=os.open(path,os.O_WRONLY|os.O_CREAT|os.O_EXCL,0o600)
    with os.fdopen(fd,'wb') as stream:stream.write(payload);stream.flush();os.fsync(stream.fileno())
    return hashlib.sha256(payload).hexdigest()


def preview(conn):
    def query(sql,params=None):return [dict(row) for row in conn.execute(sa.text(sql),params or {}).mappings()]
    columns=defaultdict(set)
    for row in query("SELECT table_name,column_name FROM information_schema.columns WHERE table_schema='public'"):columns[row['table_name']].add(row['column_name'])
    prop=query('SELECT * FROM bil_property WHERE id=26')
    need(len(prop)==1 and ' '.join(str(prop[0]['name']).casefold().split()) in ('almond','almond house'),'Almond property identity mismatch')
    manager=prop[0]['manager_id'];need(manager is not None,'Property manager is missing')
    scope=dict(p=PROPERTY_ID,u=manager)
    tenants=query("SELECT * FROM bil_tenant t WHERE manager_id=:u AND to_jsonb(t)->>'customer_code' IN ('MAR012','MAR014')",scope)
    accounts={code:[row for row in tenants if row.get('customer_code')==code] for code in ('MAR012','MAR014')}
    need(all(len(rows)==1 for rows in accounts.values()),'Expected one saved MAR012 and one saved MAR014 for the property manager')
    need(all('marelise' in str(rows[0].get('name','')).casefold() for rows in accounts.values()),'Debtor names do not match Marelise; review without guessing')
    assignments=query('SELECT * FROM bil_property_ownership WHERE property_id=26')
    owner_ids=list({row['owner_id'] for row in assignments})
    owners=query('SELECT * FROM bil_owner_identity WHERE id=ANY(:ids)',dict(ids=owner_ids)) if owner_ids else []
    fks=query("""SELECT c.relname AS child,p.relname AS parent,con.conname,con.confdeltype,
        ARRAY(SELECT a.attname FROM unnest(con.conkey) WITH ORDINALITY k(attnum,n) JOIN pg_attribute a ON a.attrelid=con.conrelid AND a.attnum=k.attnum ORDER BY k.n) AS child_columns,
        ARRAY(SELECT a.attname FROM unnest(con.confkey) WITH ORDINALITY k(attnum,n) JOIN pg_attribute a ON a.attrelid=con.confrelid AND a.attnum=k.attnum ORDER BY k.n) AS parent_columns
        FROM pg_constraint con JOIN pg_class c ON c.oid=con.conrelid JOIN pg_namespace cn ON cn.oid=c.relnamespace
        JOIN pg_class p ON p.oid=con.confrelid JOIN pg_namespace pn ON pn.oid=p.relnamespace
        WHERE con.contype='f' AND cn.nspname='public' AND pn.nspname='public'""")
    snapshot={};seen=defaultdict(set);outside=[]
    def add(table,rows):
        changed=False;target=snapshot.setdefault(table,[])
        for row in rows:
            key=json.dumps(row,default=str,sort_keys=True)
            if key not in seen[table]:target.append(row);seen[table].add(key);changed=True
        need(len(target)<=LIMIT,'Scoped backup row limit reached; no complete preview produced')
        return changed
    add('bil_property',prop);add('bil_tenant',tenants);add('bil_property_ownership',assignments);add('bil_owner_identity',owners)
    # Capture property-scoped JSON/audit stores even where no FK was declared.
    for table,fields in columns.items():
        if table.startswith('bil_') and 'property_id' in fields:
            where='property_id=:p'+(' AND (manager_id=:u OR manager_id IS NULL)' if 'manager_id' in fields else '')
            add(table,query('SELECT * FROM public.'+quoted(table)+' WHERE '+where+' LIMIT '+str(LIMIT+1),scope))
    for iteration in range(40):
        changed=False
        for fk in fks:
            parent=fk['parent'];child=fk['child']
            if parent not in snapshot:continue
            # Shared owner identities must never sweep other properties into this backup.
            if parent=='bil_owner_identity' and child!='bil_property_ownership':continue
            values={tuple(row.get(field) for field in fk['parent_columns']) for row in snapshot[parent]}
            values=[row for row in values if all(value is not None for value in row)]
            for offset in range(0,len(values),100):
                params=dict(scope);clauses=[]
                for index,valueset in enumerate(values[offset:offset+100]):
                    terms=[]
                    for n,(field,value) in enumerate(zip(fk['child_columns'],valueset)):
                        parameter='v'+str(index)+'_'+str(n);params[parameter]=value;terms.append(quoted(field)+'=:'+parameter)
                    clauses.append('('+' AND '.join(terms)+')')
                relation='('+' OR '.join(clauses)+')';guards=[]
                if 'property_id' in columns[child]:guards.append('(property_id=:p OR property_id IS NULL)')
                if 'manager_id' in columns[child]:guards.append('(manager_id=:u OR manager_id IS NULL)')
                allowed=' AND '.join(guards)
                if allowed and child!='bil_property_ownership':
                    count=conn.scalar(sa.text('SELECT count(*) FROM public.'+quoted(child)+' WHERE '+relation+' AND NOT ('+allowed+')'),params)
                    if count:outside.append(dict(table=child,foreign_key=fk['conname'],outside_scope_count=count))
                where=relation+(' AND '+allowed if allowed else '')
                changed=add(child,query('SELECT * FROM public.'+quoted(child)+' WHERE '+where+' LIMIT '+str(LIMIT+1),params)) or changed
        if not changed:break
    else:need(False,'Dependency graph did not reach a stable snapshot; deletion remains blocked')
    # Confirm that each requested debtor is actually associated with Almond.
    def references(value,tenant_id,code):
        if isinstance(value,dict):return any((key in ('tenant_id','debtor_id') and str(item)==str(tenant_id)) or references(item,tenant_id,code) for key,item in value.items())
        if isinstance(value,list):return any(references(item,tenant_id,code) for item in value)
        return isinstance(value,str) and value==code
    candidates={};blockers=[];dependency_review=[]
    for code,rows in accounts.items():
        tenant=rows[0];tid=tenant['id'];leases=[row for row in snapshot.get('bil_lease',[]) if row.get('tenant_id')==tid]
        drafts=[row for row in snapshot.get('bil_lease_draft',[]) if references(row.get('items'),tid,code)]
        linked=tenant.get('property_id')==PROPERTY_ID or bool(leases or drafts)
        need(linked,code+' has no verified Almond association; no preview produced')
        dependencies={table:[row.get('id') for row in records if any(str(row.get(field,''))==str(tid) for field in ('tenant_id','debtor_id'))] for table,records in snapshot.items() if table not in ('bil_tenant',)}
        related={table:[row for row in records if references(row,tid,code)] for table,records in snapshot.items()}
        related['bil_tenant']=[tenant]
        related['bil_lease']=leases;related['bil_lease_draft']=drafts
        for _ in range(40):
            changed=False
            for fk in fks:
                parents=related.get(fk['parent'],[])
                targets={tuple(row.get(field) for field in fk['parent_columns']) for row in parents}
                known={json.dumps(row,default=str,sort_keys=True) for row in related.get(fk['child'],[])}
                for row in snapshot.get(fk['child'],[]):
                    values=tuple(row.get(field) for field in fk['child_columns'])
                    marker=json.dumps(row,default=str,sort_keys=True)
                    if all(value is not None for value in values) and values in targets and marker not in known:
                        related.setdefault(fk['child'],[]).append(row);known.add(marker);changed=True
            if not changed:break
        candidates[code]=dict(tenant_id=tid,lease_ids=[row['id'] for row in leases],draft_ids=[row['id'] for row in drafts],direct_dependency_ids={table:ids for table,ids in dependencies.items() if ids},transitive_dependencies={table:dict(count=len(rows),ids=[row.get('id') for row in rows]) for table,rows in related.items() if rows})
    for table,entry in candidates['MAR012']['transitive_dependencies'].items():
        if table not in ('bil_tenant','bil_lease','bil_tenant_identity','bil_lease_draft'):dependency_review.append(dict(table=table,record_count=entry['count'],reason='Verify genuine MAR014 ownership and duplicate-charge references before any reassociation. Ambiguity stops deletion.'))
    if outside:blockers.append(dict(reason='Dependencies outside property/manager scope require review',details=outside))
    today=conn.scalar(sa.text('SELECT CURRENT_DATE'))
    active_owner_ids={row['owner_id'] for row in assignments if (row.get('effective_from') is None or row['effective_from']<=today) and (row.get('effective_to') is None or row['effective_to']>today) and not any(other.get('supersedes_id')==row['id'] for other in assignments)}
    if len(active_owner_ids)!=3:blockers.append(dict(reason='Registered owner count differs from the expected three; no ownership repair authorised',count=len(active_owner_ids)))
    observations={}
    for owner in owners:
        values=[dict(source='bil_owner_identity',value=owner.get('identity_number'),type=owner.get('identity_type'))]
        for assignment in assignments:
            if assignment['owner_id']==owner['id']:values.append(dict(source='bil_property_ownership:'+str(assignment['id']),snapshot=assignment.get('owner_identity_snapshot')))
        for draft in snapshot.get('bil_lease_draft',[]):
            items=draft.get('items') or {}
            for party in items.get('_contracting_lessors',{}).get('identities',[]):
                if str(party.get('owner_id'))==str(owner['id']):values.append(dict(source='bil_lease_draft:'+str(draft['id']),value=party.get('identity_number'),name=party.get('name')))
        observations[str(owner['id'])]=values
    report=dict(owner_identity_observations=observations,property_id=PROPERTY_ID,property_name=prop[0]['name'],manager_id=manager,accounts=candidates,active_owner_count=len(active_owner_ids),owners=[dict(owner_id=row['id'],type=row.get('identity_type'),name=row.get('display_name'),identity_number=row.get('identity_number'),created_by=row.get('created_by')) for row in owners],row_counts={table:len(rows) for table,rows in snapshot.items()},foreign_keys=fks,blockers=blockers,dependency_review=dependency_review,deletion_status='CONDITIONALLY AUTHORISED - identity, backup and unambiguous financial review required; this tool never deletes',proposed_action='Scoped MAR012 removal is authorised only after verified identity, completed backup and dependency review. Retain MAR014; preserve and reassociate genuine records only where verified, preventing duplicate charges. Stop on ambiguity. This preview executes no moves or deletion.',limitations='Scoped relational/database snapshot; original PDF/R2 bytes are not fetched or altered. JSON references and undeclared financial links require review before any cleanup.')
    return dict(identity_scope=scope,property=prop[0],tables=snapshot),report


def main():
    parser=argparse.ArgumentParser(description=__doc__);parser.add_argument('--output-dir',required=True);parser.add_argument('--expected-commit',required=True);args=parser.parse_args()
    need(re.fullmatch(r'[0-9a-f]{40}',args.expected_commit) is not None,'Supply the approved full deployed commit')
    need(os.environ.get('RENDER')=='true' and os.environ.get('RENDER_GIT_COMMIT')==args.expected_commit,'Run only in the approved authenticated Render service shell')
    destination=Path(args.output_dir).resolve();need(destination!=ROOT and ROOT not in destination.parents and not destination.exists(),'Choose a new private backup directory outside the repository/web roots')
    expected=protocol();raw=os.environ.get('DATABASE_URL','');need(bool(raw),'Assigned DATABASE_URL missing')
    url=make_url(raw.replace('postgres://','postgresql://',1))
    need(url.get_backend_name()=='postgresql' and (url.host,url.database,url.username,url.port or 5432)==(expected['Database hostname'],expected['Database name'],expected['Session/login user'],int(expected['Port'])),'Configured production identity mismatch; no application records queried')
    engine=sa.create_engine(url,poolclass=sa.pool.NullPool,isolation_level='REPEATABLE READ',connect_args={'connect_timeout':10,'options':'-c default_transaction_read_only=on -c statement_timeout=30000'})
    try:
        with engine.connect() as conn:
            try:
                driver=conn.connection.driver_connection;info=driver.get_dsn_parameters() if hasattr(driver,'get_dsn_parameters') else dict(host=driver.info.host,port=driver.info.port)
                need(info['host']==expected['Database hostname'] and int(info['port'])==int(expected['Port']),'Actual driver identity mismatch')
                identity=dict(conn.execute(sa.text("SELECT current_database() AS db,session_user AS login,current_user AS effective,current_setting('role') AS role,current_schema() AS schema,inet_server_port() AS port,current_setting('transaction_read_only') AS readonly")).mappings().one())
                need(tuple(identity[key] for key in ('db','login','effective','role','schema','port','readonly'))==(expected['Database name'],expected['Session/login user'],expected['Effective database role'],expected['Active role'],expected['Schema'],int(expected['Port']),'on'),'Runtime production identity mismatch; no application records queried')
                backup,report=preview(conn)
            finally:conn.rollback()
    finally:engine.dispose()
    destination.mkdir(parents=True,exist_ok=False,mode=0o700)
    stamp=datetime.now(timezone.utc).isoformat();backup.update(verified_identity=identity,commit=args.expected_commit,captured_at=stamp)
    digest=exclusive(destination/'almond-scoped-backup.json',backup)
    report.update(backup_sha256=digest,backup_file='almond-scoped-backup.json',verified_identity=identity,commit=args.expected_commit,captured_at=stamp)
    report_digest=exclusive(destination/'cleanup-preview.json',report)
    exclusive(destination/'manifest.json',dict(files={'almond-scoped-backup.json':digest,'cleanup-preview.json':report_digest},deletion_executed=False))
    print('PRODUCTION_IDENTITY_VERIFIED; READ_ONLY_SNAPSHOT_COMPLETE')
    print('PRIVATE_PREVIEW_DIRECTORY='+str(destination));print('BACKUP_SHA256='+digest);print('DELETION_STATUS=PENDING_VERIFIED_DEPENDENCY_REVIEW; NO PRODUCTION WRITES OR AUTOMATED TESTS')


if __name__=='__main__':
    try:main()
    except SystemExit:raise
    except Exception as error:raise SystemExit('STOP: preview not confirmed ('+type(error).__name__+'); review securely; no deletion was executed') from None
