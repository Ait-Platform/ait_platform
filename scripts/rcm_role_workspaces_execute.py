"""014-only transaction guard. Review/verify are read-only; execute requires separate approval."""
import argparse,copy,hashlib,importlib.util,json,os,re
from pathlib import Path
import sqlalchemy as sa
from alembic import command
TARGET='rcm_role_workspaces_014'
APPROVAL='APPROVED_RCM_ROLE_WORKSPACES_014_ONLY'
STAFF='retirement_staff'
LINK='retirement_resident_access_link'
REQUEST='retirement_join_request'
RELATION='retirement_relationship'
CHANGED={REQUEST:'retirement_join_request_relationship_kind_check',RELATION:'ck_retirement_relationship_kind'}
KINDS="'staff','resident','family_representative','prospective_resident','visitor'"


def need(value,message):
 if not value:raise SystemExit('STOP: '+message)


def same(expected,actual,label):need(expected==actual,label+' differs; preserve evidence and stop.')


def sha(raw):return hashlib.sha256(raw).hexdigest()


def module(path,pin):
 same(pin,sha(path.read_bytes()),'Original reviewed helper hash')
 spec=importlib.util.spec_from_file_location('rcm014_original_review',path)
 obj=importlib.util.module_from_spec(spec);spec.loader.exec_module(obj);return obj


def contract():
 audit=[('revision','integer',False,'1',''),('created_at','timestamp with time zone',False,'now()',''),('updated_at','timestamp with time zone',False,'now()',''),('created_by_user_id','integer',False,None,''),('updated_by_user_id','integer',False,None,'')]
 return {STAFF:[('id','bigint',False,"nextval('retirement_staff_id_seq'::regclass)",''),('organisation_id','integer',False,None,''),('name','character varying(200)',False,None,''),('job_title','character varying(150)',True,None,''),('telephone','character varying(50)',True,None,''),('email','character varying(254)',True,None,''),('ait_user_id','integer',True,None,''),('status','character varying(16)',False,"'Active'::character varying",''),('capture_key','uuid',False,None,'')]+audit,
 LINK:[('id','bigint',False,"nextval('retirement_resident_access_link_id_seq'::regclass)",''),('organisation_id','integer',False,None,''),('resident_id','bigint',False,None,''),('relationship_id','integer',False,None,''),('granted_at','timestamp with time zone',False,'now()',''),('granted_by_user_id','integer',False,None,''),('revoked_at','timestamp with time zone',True,None,''),('revoked_by_user_id','integer',True,None,'')],
 REQUEST:[('decision','character varying(16)',True,None,''),('reviewed_at','timestamp with time zone',True,None,''),('reviewed_by_user_id','integer',True,None,''),('review_history','jsonb',False,"'[]'::jsonb",''),('revision','integer',False,'0','')]}


def specs():
 result={STAFF:{},LINK:{},REQUEST:{},RELATION:{}}
 for table in (STAFF,LINK):
  result[table][table+'_pkey']=('p','PRIMARY KEY (id)')
  for name,kind,nullable,default,generated in contract()[table]:
   if not nullable:result[table][table+'_'+name+'_not_null']=('n','NOT NULL '+name)
 result[STAFF].update({
  'retirement_staff_name_check':('c','length(btrim(name))>0'),'retirement_staff_status_check':('c',"status IN ('Active','Inactive')"),
  'retirement_staff_revision_check':('c','revision>0'),'retirement_staff_capture_key_key':('u','UNIQUE (capture_key)')})
 for field,target in {'organisation_id':'retirement_organisation','ait_user_id':'"user"','created_by_user_id':'"user"','updated_by_user_id':'"user"'}.items():result[STAFF][STAFF+'_'+field+'_fkey']=('f','FOREIGN KEY ('+field+') REFERENCES '+target+'(id)')
 for field,target in {'organisation_id':'retirement_organisation','relationship_id':'retirement_relationship','granted_by_user_id':'"user"','revoked_by_user_id':'"user"'}.items():result[LINK][LINK+'_'+field+'_fkey']=('f','FOREIGN KEY ('+field+') REFERENCES '+target+'(id)')
 result[LINK]['fk_rcm_access_resident_home']=('f','FOREIGN KEY (organisation_id, resident_id) REFERENCES retirement_resident(organisation_id, id)')
 result[LINK]['ck_rcm_access_revocation']=('c','(revoked_at IS NULL)=(revoked_by_user_id IS NULL) AND (revoked_at IS NULL OR revoked_at>=granted_at)')
 result[REQUEST].update({
  'retirement_join_request_reviewed_by_user_id_fkey':('f','FOREIGN KEY (reviewed_by_user_id) REFERENCES "user"(id)'),
  'retirement_join_request_review_history_not_null':('n','NOT NULL review_history'),'retirement_join_request_revision_not_null':('n','NOT NULL revision'),
  'ck_rcm_request_decision':('c',"decision IN ('approve','decline')"),
  'ck_rcm_request_history':('c',"jsonb_typeof(review_history)='array' AND revision>=0 AND jsonb_array_length(review_history)=revision"),
  'ck_rcm_request_review_pair':('c','(decision IS NULL AND reviewed_at IS NULL AND reviewed_by_user_id IS NULL AND revision=0) OR (decision IS NOT NULL AND reviewed_at IS NOT NULL AND reviewed_by_user_id IS NOT NULL AND revision>0)'),
  CHANGED[REQUEST]:('c','relationship_kind IN ('+KINDS+')')})
 result[RELATION][CHANGED[RELATION]]=('c','kind IN ('+KINDS+')')
 return result


def index_contract(table):
 if table==STAFF:return ['CREATE UNIQUE INDEX retirement_staff_pkey ON public.retirement_staff USING btree (id)',
  'CREATE UNIQUE INDEX retirement_staff_capture_key_key ON public.retirement_staff USING btree (capture_key)',
  'CREATE INDEX ix_rcm_staff_home ON public.retirement_staff USING btree (organisation_id, name)',
  'CREATE UNIQUE INDEX uq_rcm_staff_home_user ON public.retirement_staff USING btree (organisation_id, ait_user_id) WHERE (ait_user_id IS NOT NULL)']
 return ['CREATE UNIQUE INDEX retirement_resident_access_link_pkey ON public.retirement_resident_access_link USING btree (id)',
  'CREATE UNIQUE INDEX uq_rcm_resident_access_active ON public.retirement_resident_access_link USING btree (relationship_id, resident_id) WHERE (revoked_at IS NULL)',
  'CREATE INDEX ix_rcm_resident_access_home ON public.retirement_resident_access_link USING btree (organisation_id, resident_id)']


def parsed_expression(conn,table,expression,check=False):
 # EXPLAIN without ANALYZE parses/deparses reviewed catalogue expressions only;
 # it never executes a plan, invokes nextval, reads rows or creates probe records.
 q=conn.dialect.identifier_preparer.quote
 statement=('SELECT id FROM ONLY public.'+q(table)+' WHERE ('+expression+') IS NOT FALSE') if check else ('SELECT '+expression+' AS verification_value FROM ONLY public.'+q(table))
 return conn.scalar(sa.text('EXPLAIN (FORMAT JSON,VERBOSE TRUE,COSTS FALSE) '+statement))[0]['Plan']


def verify_columns(conn,table,actual,expected):
 same([row[0] for row in expected],[row['name'] for row in actual],table+' exact column order')
 for item,(name,kind,nullable,default,generated) in zip(actual,expected):
  same((kind,nullable,'',generated),(item['type'],item['nullable'],item['identity'],item['generated']),table+'.'+name+' type/nullability/identity/generation')
  if default is None:same(None,item['default'],table+'.'+name+' default')
  else:same(parsed_expression(conn,table,default),parsed_expression(conn,table,item['default']),table+'.'+name+' parsed default/expression')


def schema_checks(conn,original,common,baseline):
 for name in ('enable_indexscan','enable_indexonlyscan','enable_bitmapscan'):conn.exec_driver_sql('SET LOCAL '+name+'=off')
 conn.exec_driver_sql('SET LOCAL constraint_exclusion=off')
 definitions=specs();columns=contract();owner=baseline['identity']['effective']
 trigger_names={STAFF:('rcm_staff_identity_guard',27),LINK:('rcm_resident_access_link_guard',31),REQUEST:('rcm_request_review_history_guard',31)}
 for table in (STAFF,LINK,REQUEST,RELATION):
  metadata=common.metadata(conn,table);extra=original.catalogue_extra(conn,table)
  if table in columns:
   selected=[item for item in metadata['schema_columns'] if table in (STAFF,LINK) or item['name'] in original.REQUEST_COLUMNS]
   verify_columns(conn,table,selected,columns[table])
   for item in extra['columns']:
    if table==REQUEST and item['attname'] not in original.REQUEST_COLUMNS:continue
    kind=next(row[1] for row in columns[table] if row[0]==item['attname']);text=kind=='text' or kind.startswith('character varying');storage='x' if text or kind=='jsonb' else 'p'
    same((None,'',storage,'"default"' if text else None),(item['acl'],item['attcompression'],item['attstorage'],item['collation']),table+'.'+item['attname']+' attributes/ACL/collation')
  selected=[item for item in metadata['constraints'] if item['conname'] in definitions[table]]
  same(set(definitions[table]),{item['conname'] for item in selected},table+' exact reviewed constraints')
  if table in (STAFF,LINK):same(len(definitions[table]),len(metadata['constraints']),table+' no extra constraints')
  for item in selected:
   kind,expression=definitions[table][item['conname']];same((kind,True),(item['contype'],item['convalidated']),table+' constraint type/validation')
   if kind=='c':
    actual=conn.scalar(sa.text('SELECT pg_get_expr(conbin,conrelid,true) FROM pg_constraint WHERE conrelid=to_regclass(:table) AND conname=:name'),dict(table='public.'+table,name=item['conname']))
    same(parsed_expression(conn,table,expression,True),parsed_expression(conn,table,actual,True),table+'.'+item['conname']+' parsed check')
   else:same(expression,item['definition'],table+'.'+item['conname']+' definition')
  for key in extra['keys']:
   if key['conname'] not in definitions[table]:continue
   same((False,False,True,True,0,0,key['contype'] in ('p','f','u')),
    (key['condeferrable'],key['condeferred'],key['convalidated'],key['conislocal'],key['coninhcount'],key['conparentid'],key['connoinherit']),table+' key properties')
   if key['contype']=='f':same(('a','a','s'),(key['confupdtype'],key['confdeltype'],key['confmatchtype']),table+' FK action')
  if table in trigger_names:
   name,event_type=trigger_names[table]
   trigger=conn.execute(sa.text('''SELECT tgname,tgenabled::text AS enabled,tgtype,tgnargs,tgattr::text AS attributes,tgqual::text AS qualifier,
    tgfoid::regprocedure::text AS function,tgconstraint FROM pg_trigger WHERE tgrelid=to_regclass(:table) AND tgname=:name AND NOT tgisinternal'''),dict(table='public.'+table,name=name)).mappings().one_or_none()
   same(dict(tgname=name,enabled='O',tgtype=event_type,tgnargs=0,attributes='',qualifier=None,function=name+'()',tgconstraint=0),dict(trigger) if trigger else None,table+' exact history/scope trigger')
  if table in (STAFF,LINK):
   same(owner,metadata['owner'],table+' owner');same(sorted(index_contract(table)),sorted(metadata['indexes']),table+' indexes/predicates')
   same(1,len(metadata['triggers']),table+' trigger count')
   same(dict(relkind='r',relpersistence='p',relrowsecurity=False,relforcerowsecurity=False,relreplident='d',acl=None,reloptions=None,relispartition=False),{k:v for k,v in extra.items() if k not in ('columns','keys')},table+' relation/ACL properties')
   same(0,conn.scalar(sa.text('SELECT count(*) FROM public.'+table)),table+' activation row count')
 return definitions


def verify(conn,original,common,baseline):
 same(baseline['plan']['after_heads'],common.heads(conn),'Post-migration heads')
 same(sorted(baseline['public_tables']+[STAFF,LINK]),sorted(sa.inspect(conn).get_table_names(schema='public')),'Public table set')
 definitions=schema_checks(conn,original,common,baseline);current=original.snapshot(conn,common)
 for table in (STAFF,LINK):current.pop(table)
 for table in (REQUEST,RELATION):
  item=current[table];old=baseline['snapshot'][table]
  for constraint in item['schema']['constraints']:
   if constraint['conname']==CHANGED[table]:constraint['definition']=baseline['facts']['original_kind_checks'][table]['definition']
  if table==REQUEST:
   added=set(definitions[table])-{CHANGED[table]}
   item['schema']['schema_columns']=[row for row in item['schema']['schema_columns'] if row['name'] not in original.REQUEST_COLUMNS]
   item['schema']['constraints']=[row for row in item['schema']['constraints'] if row['conname'] not in added]
   item['schema']['triggers']=[row for row in item['schema']['triggers'] if row['tgname']!='rcm_request_review_history_guard']
   item['catalogue_extra']['columns']=[row for row in item['catalogue_extra']['columns'] if row['attname'] not in original.REQUEST_COLUMNS]
   item['catalogue_extra']['keys']=[row for row in item['catalogue_extra']['keys'] if row['conname'] not in added]
   item['fingerprint_columns']=old['fingerprint_columns'];item['data']=common.digest_rows(conn,table,old['fingerprint_columns'])
 same(baseline['snapshot'],current,'All original schema/selected-column data including pending requests, Waiting Room, permissions and financial history')
 same(0,conn.scalar(sa.text("SELECT count(*) FROM public.retirement_join_request WHERE decision IS NOT NULL OR reviewed_at IS NOT NULL OR reviewed_by_user_id IS NOT NULL OR revision<>0 OR review_history<>'[]'::jsonb")),'No automatic decisions or history backfill')
 actual_nn=original.not_null_catalogue(conn);old_ids={row['oid'] for row in baseline['not_null_catalogue']}
 same(baseline['not_null_catalogue'],[row for row in actual_nn if row['oid'] in old_ids],'All original PostgreSQL 18 NOT NULL OIDs/metadata')
 added_nn={(row['table_name'],row['conname']) for row in actual_nn if row['oid'] not in old_ids}
 expected_nn={(table,name) for table,values in definitions.items() for name,(kind,expression) in values.items() if kind=='n'}
 same(expected_nn,added_nn,'Only reviewed new NOT NULL records')
 funcs=original.functions(conn);new_signatures=set()
 for name in original.NEW_FUNCTIONS:
  signature=name+'()';rows=[row for row in funcs if row['signature']==signature];same(1,len(rows),'New function exact overload')
  match=re.search(r'CREATE FUNCTION public\.'+name+r'\(\) RETURNS trigger LANGUAGE plpgsql AS \$\$(.*?)\$\$;',baseline['reviewed_sql'],re.S)
  need(match,'Reviewed new function body missing.')
  expected=dict(signature=signature,proname=name,lanname='plpgsql',owner=baseline['identity']['effective'],returns='trigger',volatility='v',proisstrict=False,prosecdef=False,parallel='u',proconfig=None,acl=None,prosrc=match.group(1))
  same(expected,rows[0],'New history/scope function exact body/security');new_signatures.add(signature)
 same(baseline['functions'],[row for row in funcs if row['signature'] not in new_signatures],'All original RCM functions')
 seq=original.sequences(conn)
 for table in (STAFF,LINK):
  name=table+'_id_seq';need(name in seq,'New serial sequence missing.')
  same(dict(type='bigint',seqstart=1,seqincrement=1,seqmax=9223372036854775807,seqmin=1,seqcache=1,seqcycle=False,owner=baseline['identity']['effective'],acl=None,owned_columns=[table+'.id'],state=dict(last_value=1,is_called=False)),seq.pop(name),'New sequence ownership/unadvanced state')
 same(baseline['sequences'],seq,'All original sequence state')
 return dict(result='VERIFIED_014_ONLY',original_not_null_records=len(baseline['not_null_catalogue']),original_fingerprints_match=True,unrelated_heads_preserved=True,preserved_counts={name:item['data']['count'] for name,item in current.items()})


def main():
 parser=argparse.ArgumentParser(description='014-only wrapper. Default modes review/verify are read-only; execute requires separate explicit approval.')
 parser.add_argument('mode',choices=('review','execute','verify'))
 for key in ('manifest','manifest-sha256','original-helper','backup-report','backup-report-sha256','dump-sha256','expected-deployment'):parser.add_argument('--'+key,required=True)
 parser.add_argument('--execution-approval',default='NOT_APPROVED');args=parser.parse_args()
 if args.mode=='execute':need(args.execution_approval==APPROVAL,'014 execution is on HOLD pending separate explicit approval.')
 raw=Path(args.manifest).read_bytes();same(args.manifest_sha256,sha(raw),'Original reviewed 014 manifest')
 baseline=json.loads(raw);same('RCM_ROLE_WORKSPACES_014_PREFLIGHT',baseline.get('kind'),'014 manifest kind')
 same(baseline['deployment'],args.expected_deployment,'Reviewed deployment');same(baseline['deployment'],os.environ.get('RENDER_GIT_COMMIT'),'Current deployed source')
 original=module(Path(args.original_helper),baseline['runner_sha256']);root=Path.cwd()
 common=original.load(root,'scripts/rcm_resident_optional_review.py',original.COMMON_SHA256)
 reference=original.load(root,'scripts/rcm_resident_reference_review.py',original.REFERENCE_HELPER_SHA256)
 guard=common.guard_module(root);declared=original.declarations(root);same(baseline['reviewed_sql'],declared['DDL'],'Exact reviewed 014 SQL')
 sources=common.sources(root);sources['scripts/rcm_resident_optional_review.py']=original.COMMON_SHA256;sources['scripts/rcm_resident_reference_review.py']=original.REFERENCE_HELPER_SHA256
 same(baseline['sources'],sources,'All original reviewed sources')
 engine,expected=guard.connect(root)
 try:
  same(baseline['backup_evidence'],reference.backup_evidence(args,expected),'Fresh independently verified backup evidence')
  with engine.connect() as conn:
   tx=conn.begin();commit_started=False
   try:
    conn.exec_driver_sql('SET TRANSACTION ISOLATION LEVEL '+('READ COMMITTED READ WRITE' if args.mode=='execute' else 'REPEATABLE READ READ ONLY'))
    for statement in ("SET LOCAL lock_timeout='5s'","SET LOCAL statement_timeout='60s'","SET LOCAL TIME ZONE 'UTC'",'SET LOCAL row_security=off'):conn.exec_driver_sql(statement)
    identity=guard.identity(conn,expected,args.mode!='execute');identity['tls']=conn.scalar(sa.text('SELECT ssl FROM pg_stat_ssl WHERE pid=pg_backend_pid()'))
    wanted=dict(baseline['identity']);wanted['read_only']='off' if args.mode=='execute' else 'on';same(wanted,identity,'Canonical runtime identity/TLS')
    if args.mode=='verify':
     result=verify(conn,original,common,baseline);tx.rollback();print(json.dumps(result,sort_keys=True,indent=2),flush=True);return
    if args.mode=='execute':
     need(conn.scalar(sa.text("SELECT pg_try_advisory_xact_lock(hashtextextended('rcm_role_workspaces_014',0))")),'Another 014 activation is running.')
     conn.exec_driver_sql('LOCK TABLE '+','.join(common.relation(conn,name) for name in sorted(set(baseline['snapshot'])|{'alembic_version'}))+' IN SHARE ROW EXCLUSIVE MODE')
    same(baseline['plan'],original.migration_plan(conn,root,common,guard),'Exact 013-to-014 plan')
    same(baseline['facts'],original.prerequisites(conn,common),'Reviewed prerequisites')
    same(baseline['snapshot'],original.snapshot(conn,common),'Original schema/data fingerprints')
    same(baseline['functions'],original.functions(conn),'Original function bodies/security')
    same(baseline['sequences'],original.sequences(conn),'Original sequence state')
    same(baseline['not_null_catalogue'],original.not_null_catalogue(conn),'Original PostgreSQL 18 NOT NULL catalogue')
    same(baseline['public_tables'],sorted(sa.inspect(conn).get_table_names(schema='public')),'Original public tables')
    need(conn.scalar(sa.text("SELECT count(*) FROM pg_default_acl WHERE defaclrole=(SELECT oid FROM pg_roles WHERE rolname=current_user) AND defaclnamespace IN (0,'public'::regnamespace)"))==0,'Unexpected default ACL requires separate review.')
    print('REVIEWED: 013 -> 014 only; original records, pending requests, permissions, financial history, NOT NULL records and backup match.',flush=True)
    if args.mode=='review':tx.rollback();return
    cfg=guard.config(root,conn);cfg.attributes['rcm_role_workspaces_approved']=True
    command.upgrade(cfg,TARGET);need(conn.in_transaction(),'Unexpected early transaction commit.')
    conn.exec_driver_sql('SET CONSTRAINTS ALL IMMEDIATE');result=verify(conn,original,common,baseline);print(json.dumps(result,sort_keys=True,indent=2),flush=True)
    commit_started=True;tx.commit();print('COMMITTED: 014 only. Independent read-only post-verification required.',flush=True)
   except BaseException:
    if tx.is_active:tx.rollback()
    if args.mode=='execute':print('COMMIT OUTCOME UNCERTAIN: stop for read-only investigation.' if commit_started else 'ROLLED BACK: 014 did not commit. Stop without retry.',flush=True)
    raise
 finally:engine.dispose()


if __name__=='__main__':
 try:main()
 except Exception as error:raise SystemExit('STOP: '+type(error).__name__+'. Credential/SQL parameter details suppressed; retain evidence.') from None
