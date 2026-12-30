"""Scoped Render-only READ ONLY report. No app imports, schema or record changes.
Usage in the deployed Render Shell: python scripts/rcm_live_review_readonly.py
Identity source of truth is AGENT.md; no credentials are read from files.
"""
import json
import os
import re
from pathlib import Path
from sqlalchemy import create_engine,text
from sqlalchemy.engine import make_url
from sqlalchemy.pool import NullPool


def main():
    if os.environ.get('RENDER')!='true':raise SystemExit('Run only in the deployed Render Shell using its assigned DATABASE_URL.')
    rules=(Path(__file__).resolve().parents[1]/'AGENT.md').read_text(encoding='utf-8-sig')
    section=rules[rules.index('## AIT Production Database'):]
    expected={}
    for line in section.splitlines():
        if line.startswith('|'):
            parts=[value.strip().strip('`') for value in line.strip('|').split('|')]
            if len(parts)==2:expected.setdefault(parts[0],parts[1])
    raw=os.environ.get('DATABASE_URL')
    if not raw:raise SystemExit('Assigned DATABASE_URL is missing.')
    url=make_url(raw.replace('postgres://','postgresql://',1))
    if (url.host!=expected['Database hostname'] or url.database!=expected['Database name'] or
        url.username!=expected['Session/login user'] or (url.port or 5432)!=int(expected['Port'])):
        raise SystemExit('Configured production identity differs from AGENT.md. No records read.')
    engine=create_engine(url,poolclass=NullPool)
    try:
        with engine.connect().execution_options(isolation_level='REPEATABLE READ') as conn:
            with conn.begin():
                conn.exec_driver_sql('SET TRANSACTION READ ONLY')
                conn.exec_driver_sql("SET LOCAL statement_timeout='15s'")
                driver=conn.connection.driver_connection
                if hasattr(driver,'get_dsn_parameters'):params=driver.get_dsn_parameters()
                else:params={key:getattr(driver.info,key) for key in ('host','user','dbname','port')}
                if any(str(params[key])!=str(value) for key,value in dict(host=url.host,user=url.username,dbname=url.database,port=url.port or 5432).items()):
                    raise SystemExit('Actual driver identity differs. No records read.')
                identity=dict(conn.execute(text("SELECT current_database() AS database,session_user AS login,current_user AS effective,current_setting('role') AS active_role,current_schema() AS schema,inet_server_port() AS port,current_setting('transaction_read_only') AS read_only,version() AS version")).mappings().one())
                checks={'database':expected['Database name'],'login':expected['Session/login user'],'effective':expected['Effective database role'],'active_role':expected['Active role'],'schema':expected['Schema'],'port':int(expected['Port']),'read_only':'on'}
                if any(identity[key]!=value for key,value in checks.items()):raise SystemExit('Runtime production identity mismatch. No business records read.')
                report={'identity':identity,'scope':{'home_ids':[2,3],'joining_user_id':661},'tables':{}}
                catalog={}
                for table,column in conn.execute(text("SELECT table_name,column_name FROM information_schema.columns WHERE table_schema='public'")):
                    catalog.setdefault(table,set()).add(column)
                quote=conn.dialect.identifier_preparer.quote
                def rows(table,columns,where,values):
                    if table not in catalog:return {'unavailable':'table absent'}
                    required_scope=('id','organisation_id','pricing_values','home_name','membership_id','relationship_id','user_id','email','subject_id','gateway_reference','checkout_id')
                    missing=[name for name in required_scope if re.search(r'\b'+name+r'\b',where) and name not in catalog[table]]
                    if missing:return {'unavailable':'scope columns absent','columns':missing}
                    selected=[name for name in columns.split() if name in catalog[table]]
                    if not selected:return {'unavailable':'expected columns absent'}
                    query='SELECT '+','.join(quote(name) for name in selected)+' FROM public.'+quote(table)+' WHERE '+where
                    return [dict(row) for row in conn.execute(text(query),values).mappings()]
                def collect(table,columns,where,values):
                    value=rows(table,columns,where,values);report['tables'][table]=value
                    return value if isinstance(value,list) else []
                home_ids=[2,3];params={'ids':home_ids}
                homes=collect('retirement_organisation','id name owner_user_id home_country_code','id=ANY(:ids)',params)
                owners={row['owner_user_id'] for row in homes}
                members=collect('retirement_membership','id organisation_id user_id status requested_role_id approved_role_id requested_at reviewed_at reviewed_by_user_id association_approved_at association_approved_by_user_id','organisation_id=ANY(:ids)',params) if 'retirement_membership' in catalog else []
                collect('retirement_home_wallet','organisation_id balance activated_at activation_reference accepts_members','organisation_id=ANY(:ids)',params)
                credits=collect('retirement_home_credit','reference organisation_id tokens amount_cents currency created_at','organisation_id=ANY(:ids)',params)
                normal=lambda value:' '.join(value.split()).casefold()
                names=list({normal(row['name']) for row in homes})
                orders=collect('retirement_registration_order','id owner_user_id home_name name_key tokens policy_version status reference country_code local_currency local_cents settlement_currency amount_cents organisation_id created_at paid_at',
                    "organisation_id=ANY(:ids) OR pricing_values->>'_setup_home_id'=ANY(:text_ids) OR lower(regexp_replace(trim(home_name),'[[:space:]]+',' ','g'))=ANY(:names)",
                    dict(ids=home_ids,text_ids=['2','3'],names=names))
                requests=collect('retirement_join_request','waiting_user_id organisation_id relationship_kind requested_at','organisation_id=ANY(:ids)',params) if 'retirement_join_request' in catalog else []
                collect('retirement_association_review','id organisation_id waiting_user_id decision reviewed_by_user_id reviewed_at version','organisation_id=ANY(:ids)',params) if 'retirement_association_review' in catalog else None
                member_ids=[row['id'] for row in members]
                relationships=collect('retirement_relationship','id membership_id kind origin granted_at granted_by_user_id withdrawn_at withdrawn_by_user_id','membership_id=ANY(:ids)',dict(ids=member_ids)) if 'retirement_relationship' in catalog else []
                collect('retirement_staff_role_assignment','id relationship_id role_id origin granted_at granted_by_user_id withdrawn_at withdrawn_by_user_id','relationship_id=ANY(:ids)',dict(ids=[r['id'] for r in relationships])) if 'retirement_staff_role_assignment' in catalog else None
                collect('retirement_authority_event','id membership_id relationship_id assignment_id action actor_user_id recorded_at version','membership_id=ANY(:ids)',dict(ids=member_ids)) if 'retirement_authority_event' in catalog else None
                for table,columns in [('retirement_home_subscription','organisation_id commenced_on anniversary_day next_due_on monthly_tokens policy_version'),('retirement_home_token_event','id organisation_id kind period_start tokens balance_after policy_version created_at')]:
                    if table in catalog:collect(table,columns,'organisation_id=ANY(:ids)',params)
                waiting_ids=[r['waiting_user_id'] for r in requests]
                waiting=collect('retirement_waiting_user','id user_id preferred_name home_name_clue discovery_consent created_at updated_at','id=ANY(:ids) OR user_id=:uid',dict(ids=waiting_ids,uid=661)) if 'retirement_waiting_user' in catalog else []
                references=sorted({r['reference'] for r in credits+orders})
                if 'Paystack_payment' in catalog:
                    collect('Paystack_payment','id user_id email subject_slug amount_cents currency status checkout_id gateway_reference paid_at created_at','gateway_reference=ANY(:refs) OR checkout_id=ANY(:checkouts)',dict(refs=references,checkouts=['paystack:'+ref for ref in references]))
                user_ids=set(owners)|{661}
                role_ids=set()
                for values in report['tables'].values():
                    if not isinstance(values,list):continue
                    for row in values:
                        for key,value in row.items():
                            if key in ('user_id','owner_user_id','actor_user_id','reviewed_by_user_id','granted_by_user_id','withdrawn_by_user_id','association_approved_by_user_id') and value is not None:user_ids.add(value)
                            if key in ('role_id','requested_role_id','approved_role_id') and value is not None:role_ids.add(value)
                if 'retirement_role' in catalog:collect('retirement_role','id code name','id=ANY(:ids)',dict(ids=sorted(role_ids)))
                users=collect('user','id name email is_active','id=ANY(:ids)',dict(ids=sorted(user_ids)))
                if 'user_enrollment' in catalog:
                    if 'user_id' in catalog['user_enrollment']:
                        collect('user_enrollment','id user_id subject_id status country_code local_currency','user_id=:uid AND subject_id=46',dict(uid=661))
                    else:
                        email=next((u['email'] for u in users if u['id']==661),None)
                        collect('user_enrollment','id email subject_id status country_code local_currency','email=:email AND subject_id=46',dict(email=email))
                report['schema']={table:sorted(columns) for table,columns in catalog.items() if table.startswith('retirement_')}
                report['foreign_keys']=[dict(row) for row in conn.execute(text("""SELECT c.conname,c.conrelid::regclass::text AS dependent_table,c.confrelid::regclass::text AS referenced_table,pg_get_constraintdef(c.oid) AS definition
                    FROM pg_constraint c WHERE c.contype='f' AND c.connamespace='public'::regnamespace
                    AND (c.confrelid::regclass::text LIKE 'retirement_%' OR c.conrelid::regclass::text LIKE 'retirement_%') ORDER BY c.conrelid,c.conname""")).mappings()]
                report['dependent_record_counts']=[]
                dependent_keys=conn.execute(text("""SELECT c.conname,t.relname AS table_name,a.attname AS column_name
                    FROM pg_constraint c JOIN pg_class t ON t.oid=c.conrelid
                    JOIN pg_namespace n ON n.oid=t.relnamespace AND n.nspname='public'
                    JOIN pg_attribute a ON a.attrelid=c.conrelid AND a.attnum=c.conkey[1]
                    WHERE c.contype='f' AND array_length(c.conkey,1)=1 AND c.confrelid IN
                    (to_regclass('public.retirement_organisation'),to_regclass('public.retirement_home_wallet'),to_regclass('public.retirement_home_subscription'))
                    ORDER BY t.relname,c.conname""")).mappings().all()
                for key in dependent_keys:
                    table=quote(key['table_name']);column=quote(key['column_name'])
                    counts=[dict(row) for row in conn.execute(text('SELECT '+column+' AS home_id,count(*) AS records FROM public.'+table+' WHERE '+column+'=ANY(:ids) GROUP BY '+column),params).mappings()]
                    report['dependent_record_counts'].append(dict(key,counts=counts))
                report['missing_tables']=[table for table in ('retirement_membership','retirement_waiting_user','retirement_association_review','retirement_join_request','retirement_home_subscription','retirement_home_token_event','retirement_home_name_claim') if table not in catalog]
                report['alembic_revisions']=list(conn.scalars(text('SELECT version_num FROM public.alembic_version ORDER BY version_num')))
                report['notes']=['Name-only order matches are candidates, not verified home associations.','No cookies, sessions, CSRF tokens, passwords, payment authorization URLs or provider payloads read.','The HTTP400 access log alone cannot identify CSRF versus selected-home rejection.','Missing schema is reported; no DDL, migrations, role changes, credits or repairs executed.']
                print(json.dumps(report,default=str,indent=2,sort_keys=True))
                # READ ONLY transaction ends with no writes; no financial routines are imported.
    finally:engine.dispose()


if __name__=='__main__':
    try:main()
    except Exception as error:
        raise SystemExit('Read-only report stopped: '+type(error).__name__+'. No credentials or SQL parameters logged.') from None
