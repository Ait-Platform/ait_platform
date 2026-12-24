"""Identity-verified, read-only MAR014 SC provenance trace; no app startup or repair mode."""
import argparse,hashlib,json,os,re,uuid
import sqlalchemy as sa
from sqlalchemy.engine import make_url
from pm_almond_cleanup_preview import protocol,need


def digest(value):
    return hashlib.sha256(json.dumps(value,ensure_ascii=False,sort_keys=True,default=str).encode()).hexdigest()


def parties(items):
    saved=items.get('_parties',{})
    return saved.get('lessees',[]) if 'lessees' in saved else [saved.get('lessee',{})]


def trace(conn,identifier):
    prop=conn.execute(sa.text('SELECT id,name,manager_id FROM bil_property WHERE id=26 AND is_archived=false')).mappings().one()
    need(' '.join(str(prop['name']).casefold().split()) in ('almond','almond house'),'Almond identity mismatch')
    tenant=conn.execute(sa.text("SELECT id,name FROM bil_tenant t WHERE manager_id=:u AND to_jsonb(t)->>'customer_code'='MAR014'"),dict(u=prop['manager_id'])).mappings().all()
    need(len(tenant)==1 and 'marelise' in str(tenant[0]['name']).casefold(),'MAR014 identity is ambiguous')
    drafts=conn.execute(sa.text('SELECT id,status,version,updated_at,items FROM bil_lease_draft WHERE property_id=26 AND manager_id=:u ORDER BY updated_at DESC,id DESC LIMIT 201'),dict(u=prop['manager_id'])).mappings().all()
    need(len(drafts)<=200,'More than 200 drafts require a narrower reviewed query')
    selected=next((row for row in drafts if str(row['id'])==str(identifier)),None)
    need(selected is not None and any(str(p.get('tenant_id'))==str(tenant[0]['id']) for p in parties(selected['items'])),'Selected draft is not the verified MAR014 lease')
    summaries=[]
    for row in drafts:
        items=row['items']
        if not any(str(p.get('tenant_id'))==str(tenant[0]['id']) for p in parties(items)):continue
        sc=items.get('_supplementary_conditions',{});clauses=sc.get('clauses',[])
        imported=items.get('_sc_import_current');old=items.get('_sc_import',{})
        filed=items.get('_sc_pdf_current')
        docs=conn.execute(sa.text("SELECT id,item_key,sha256,state,created_at FROM bil_lease_document WHERE draft_id=:d AND property_id=26 AND manager_id=:u AND item_key IN ('history-special_conditions_import','special-conditions-pdf') ORDER BY created_at,id"),dict(d=row['id'],u=prop['manager_id'])).mappings().all()
        flags=[]
        if old.get('source_draft_id'):flags.append('LEGACY_IMPORT_CREATED_CONTINUATION')
        if old and filed and not imported:flags.append('LEGACY_IMPORTED_CLAUSES_MASKED_BY_FILED_PDF')
        if imported and str(imported.get('document_id')) not in {str(d['id']) for d in docs}:flags.append('ACTIVE_IMPORT_ATTACHMENT_MISSING')
        duplicates=sum(bool(c.get('blocks') and c['blocks'][0].get('kind')=='paragraph' and c['blocks'][0].get('text','').strip()==str(c.get('heading','')).strip()) for c in clauses)
        summaries.append(dict(draft_id=str(row['id']),selected=row['id']==selected['id'],status=row['status'],version=row['version'],updated_at=str(row['updated_at']),mode=sc.get('mode'),clause_count=len(clauses),numbers=[c.get('number') for c in clauses],saved_conditions_sha256=digest(sc),proposal_sha256=digest(clauses),active_import=imported,legacy_source_draft_id=old.get('source_draft_id'),filed_pdf_id=filed,retrieval_source='imported_clauses' if imported else 'filed_pdf' if filed else 'captured_clauses',duplicate_first_heading_blocks=duplicates,source_documents=[dict(d) for d in docs],findings=flags))
    return dict(property_id=26,selected_draft_id=str(identifier),default_draft_id=next((d['draft_id'] for d in summaries if d['status']=='draft'),None),drafts=summaries,read_only=True,records_changed=0)


def main():
    parser=argparse.ArgumentParser(description=__doc__);parser.add_argument('--draft-id',required=True,type=uuid.UUID);parser.add_argument('--expected-commit',required=True);args=parser.parse_args()
    need(re.fullmatch('[0-9a-f]{40}',args.expected_commit) is not None,'Supply the full deployed commit')
    need(os.environ.get('RENDER')=='true' and os.environ.get('RENDER_GIT_COMMIT')==args.expected_commit,'Run in the approved authenticated Render service shell at the expected commit')
    expected=protocol();raw=os.environ.get('DATABASE_URL','');need(bool(raw),'Assigned DATABASE_URL missing')
    url=make_url(raw.replace('postgres://','postgresql://',1))
    need(url.get_backend_name()=='postgresql' and (url.host,url.database,url.username,url.port or 5432)==(expected['Database hostname'],expected['Database name'],expected['Session/login user'],int(expected['Port'])),'Configured production identity mismatch; no records queried')
    engine=sa.create_engine(url,poolclass=sa.pool.NullPool,isolation_level='REPEATABLE READ',connect_args={'connect_timeout':10,'options':'-c default_transaction_read_only=on -c statement_timeout=30000'})
    try:
        with engine.connect() as conn:
            try:
                driver=conn.connection.driver_connection;info=driver.get_dsn_parameters() if hasattr(driver,'get_dsn_parameters') else dict(host=driver.info.host,port=driver.info.port)
                need(info['host']==expected['Database hostname'] and int(info['port'])==int(expected['Port']),'Actual driver identity mismatch')
                identity=dict(conn.execute(sa.text("SELECT current_database() AS db,session_user AS login,current_user AS effective,current_setting('role') AS role,current_schema() AS schema,inet_server_port() AS port,current_setting('transaction_read_only') AS readonly")).mappings().one())
                need(tuple(identity[k] for k in ('db','login','effective','role','schema','port','readonly'))==(expected['Database name'],expected['Session/login user'],expected['Effective database role'],expected['Active role'],expected['Schema'],int(expected['Port']),'on'),'Runtime production identity mismatch; no application records queried')
                report=trace(conn,args.draft_id);report.update(verified_identity=identity,commit=args.expected_commit)
            finally:conn.rollback()
    finally:engine.dispose()
    print(json.dumps(report,ensure_ascii=False,indent=2,default=str))


if __name__=='__main__':
    try:main()
    except SystemExit:raise
    except Exception as error:raise SystemExit('STOP: SC trace not confirmed ('+type(error).__name__+'); no writes executed') from None
