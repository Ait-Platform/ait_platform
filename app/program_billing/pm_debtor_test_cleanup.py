"""Fail-closed Admin cleanup for provably simulated PM accounts, never live data."""
import hashlib,json,uuid
from flask import abort,current_app
from flask_login import current_user
from itsdangerous import URLSafeTimedSerializer,BadData
from sqlalchemy import inspect,text
from app.extensions import db
from .pm_debtor_lifecycle import is_admin,require_schema


def fingerprint(value):return hashlib.sha256(json.dumps(value,sort_keys=True,default=str,separators=(',',':')).encode()).hexdigest()


def signer():return URLSafeTimedSerializer(current_app.secret_key,salt='pm-test-deletion-v1')


def mentions(value,identifier):
    if isinstance(value,dict):
        for key,item in value.items():
            if key in ('tenant_id','tenant_ids'):
                values=item if isinstance(item,list) else [item]
                if any((type(v) in (int,float) and v==identifier) or (isinstance(v,str) and v.isdecimal() and int(v)==identifier) for v in values):return True
            if mentions(item,identifier):return True
    elif isinstance(value,list):return any(mentions(v,identifier) for v in value)
    return False


def tables():
    schema=db.session.scalar(text('SELECT current_schema()'))
    return schema,db.session.scalars(text("SELECT c.relname FROM pg_class c JOIN pg_namespace n ON n.oid=c.relnamespace WHERE n.nspname=:schema AND c.relkind IN ('r','p') ORDER BY c.relname"),{'schema':schema}).all()


def review(property_id,identifier):
    if not is_admin():abort(403)
    require_schema()
    from .lease_soa_debtors import account
    account(property_id,identifier)
    schema,names=tables();catalog=inspect(db.session.connection());q=db.session.connection().dialect.identifier_preparer.quote
    tenant=dict(db.session.execute(text('SELECT * FROM bil_tenant WHERE id=:t AND manager_id=:u'),dict(t=identifier,u=current_user.id)).mappings().one())
    origin=tenant.get('pm_test_origin');blockers=[];records={'bil_tenant':[tenant]}
    if not isinstance(origin,dict) or origin.get('kind')!='admin-created-test-v1' or origin.get('manager_id')!=current_user.id or origin.get('property_id')!=property_id:
        blockers.append('No immutable Admin-created test provenance exists. Live or legacy unverified debtors cannot be reclassified as tests.')
    ledger_rows=[dict(r) for r in db.session.execute(text('SELECT * FROM bil_tenant_ledger WHERE tenant_id=:t'),{'t':identifier}).mappings()]
    ledger_ids=[r['id'] for r in ledger_rows]
    aliases=[tenant['customer_code']]
    from .tenant_reference import read
    if read(tenant.get('notes')):aliases.append(read(tenant['notes']))
    for table in names:
        if table in ('bil_tenant','bil_pm_test_cleanup'):continue
        cols={c['name']:c for c in catalog.get_columns(table,schema=schema)}
        predicates=[];params=dict(t=identifier,aliases=aliases,ledger_ids=ledger_ids)
        if 'tenant_id' in cols:predicates.append('tenant_id=:t')
        for key in ('ledger_id','tenant_ledger_id','ledger_entry_id'):
            if key in cols:predicates.append(q(key)+'=ANY(:ledger_ids)')
        for key in ('customer_code','debtor_code','tenant_reference','account_number'):
            if key in cols:predicates.append(q(key)+'::text=ANY(:aliases)')
        if predicates:
            found=[dict(r) for r in db.session.execute(text('SELECT * FROM '+q(schema)+'.'+q(table)+' WHERE '+' OR '.join(predicates)),params).mappings()]
            if found:records[table]=found
        # Preserve all selected or historical draft references, including no-FK JSON snapshots.
        if table=='bil_lease_draft' and 'items' in cols:
            found=[dict(r) for r in db.session.execute(text('SELECT * FROM '+q(schema)+'.'+q(table))).mappings() if mentions(r['items'],identifier)]
            if found:records[table]=found
    allowed={'bil_tenant','bil_tenant_identity','bil_tenant_ledger','bil_pm_test_record'}
    for table in records:
        if table not in allowed:blockers.append('Protected or unrecognised dependency: '+table+'. No shared, lease, statutory, document, schedule or bank records may be removed.')
    for row in records.get('bil_tenant_identity',[]):
        if row['manager_id']!=current_user.id:blockers.append('A representative belongs to another manager.')
    tags={(r['table_name'],r['record_id']):r['fingerprint'] for r in records.get('bil_pm_test_record',[])}
    for row in records.get('bil_tenant_ledger',[]):
        if tags.get(('bil_tenant_ledger',row['id']))!=fingerprint(row):
            blockers.append('Ledger entry '+str(row['id'])+' is not a verified unchanged Admin simulation. Genuine or imported financial records are protected.')
        # Automatic/utility/lease-generated rows are deliberately outside this cleanup.
        if row.get('rent_schedule_id') or (row.get('posting_notes') or '').startswith('PMMETSOA:'):
            blockers.append('An automatic or metered financial record is protected.')
    # Exhaustive incoming-FK guard, arbitrary/composite keys and all schemas.
    # Only child rows already included in the exact eligible inventory are allowed.
    for parent,scope in (('bil_tenant','id'),('bil_tenant_identity','tenant_id'),('bil_tenant_ledger','tenant_id'),('bil_pm_test_record','tenant_id')):
        if parent not in names:continue
        refs=db.session.execute(text("""SELECT n.nspname,t.relname,
          array_agg(a.attname ORDER BY k.ord) AS locals,array_agg(b.attname ORDER BY k.ord) AS remotes
          FROM pg_constraint c JOIN pg_class t ON t.oid=c.conrelid JOIN pg_namespace n ON n.oid=t.relnamespace
          JOIN LATERAL unnest(c.conkey,c.confkey) WITH ORDINALITY k(l,r,ord) ON true
          JOIN pg_attribute a ON a.attrelid=c.conrelid AND a.attnum=k.l
          JOIN pg_attribute b ON b.attrelid=c.confrelid AND b.attnum=k.r
          WHERE c.contype='f' AND c.confrelid=to_regclass(:parent) GROUP BY c.oid,n.nspname,t.relname"""),{'parent':schema+'.'+parent}).all()
        for namespace,table,locals_,remotes in refs:
            join=' AND '.join('child.'+q(a)+'=parent.'+q(b) for a,b in zip(locals_,remotes))
            children=[dict(r) for r in db.session.execute(text('SELECT child.* FROM '+q(namespace)+'.'+q(table)+' child JOIN '+q(schema)+'.'+q(parent)+' parent ON '+join+' WHERE parent.'+q(scope)+'=:t'),{'t':identifier}).mappings()]
            existing={fingerprint(r) for r in records.get(table,[])} if namespace==schema else set()
            if any(fingerprint(r) not in existing or table not in allowed for r in children):
                blockers.append('Protected incoming relationship: '+namespace+'.'+table+' -> '+parent)
                records.setdefault(namespace+'.'+table,children)
    inventory=[dict(table=table,id=row.get('id',row.get('record_id','')),fingerprint=fingerprint(row),
        description=str(row.get('description',row.get('name',row.get('legal_name','')))) if table in allowed and row.get('manager_id',current_user.id)==current_user.id else 'Protected dependency',
        amount=str(row.get('amount','')) if table in allowed else '',date=str(row.get('txn_date','')) if table in allowed else '') for table,rows in sorted(records.items()) for row in rows]
    digest=fingerprint(inventory)
    return dict(identifier=identifier,code=tenant['customer_code'],inventory=inventory,blockers=sorted(set(blockers)),
        token=signer().dumps([current_user.id,property_id,identifier,digest]),digest=digest)


def delete(property_id,identifier,form):
    if not is_admin():abort(403)
    require_schema()
    for table in ('bil_tenant_identity','bil_tenant_ledger','bil_pm_test_record'):
        db.session.execute(text('SELECT * FROM '+table+' WHERE tenant_id=:t FOR UPDATE'),{'t':identifier}).all()
    # Lock all current application tables containing possible no-FK debtor links,
    # plus document snapshots. FK writers also serialize on the locked debtor row.
    schema,names=tables();catalog=inspect(db.session.connection());q=db.session.connection().dialect.identifier_preparer.quote
    lock=[]
    for table in names:
        cols={c['name'] for c in catalog.get_columns(table,schema=schema)}
        if table.startswith('bil_pm_test_') or {'tenant_id','ledger_id','tenant_ledger_id','ledger_entry_id','customer_code','debtor_code','tenant_reference','account_number','items'} & cols or table=='bil_tenant':lock.append(table)
    for table in sorted(lock):db.session.execute(text('LOCK TABLE '+q(schema)+'.'+q(table)+' IN SHARE ROW EXCLUSIVE MODE'))
    view=review(property_id,identifier)
    try:expected=signer().loads(form.get('review_token',''),max_age=900)
    except BadData:abort(409,description='Test deletion review expired or is invalid. Review every dependency again.')
    if expected!=[current_user.id,property_id,identifier,view['digest']]:abort(409,description='Associated records changed after review. Review again; no records were deleted.')
    if view['blockers']:abort(409,description='Test deletion blocked: '+' '.join(view['blockers']))
    if form.get('typed_code')!=view['code']:abort(400,description='Type the exact debtor code to confirm permanent test deletion.')
    reason=form.get('reason','').strip()
    if not reason or len(reason)>1000 or '\x00' in reason:abort(400,description='Record the test-deletion reason (at most 1000 characters).')
    db.session.execute(text('INSERT INTO bil_pm_test_cleanup(id,tenant_id,manager_id,admin_id,customer_code,inventory,reason) VALUES(:id,:t,:u,:u,:code,CAST(:inventory AS json),:reason)'),dict(id=str(uuid.uuid4()),t=identifier,u=current_user.id,code=view['code'],inventory=json.dumps(view['inventory']),reason=reason))
    # No CASCADE, shared deletion, file removal, balance write-off or sequence reset.
    for table in ('bil_pm_test_record','bil_tenant_ledger','bil_tenant_identity'):
        db.session.execute(text('DELETE FROM '+table+' WHERE tenant_id=:t'),{'t':identifier})
    db.session.execute(text('DELETE FROM bil_tenant WHERE id=:t AND manager_id=:u'),dict(t=identifier,u=current_user.id))
    return 'Verified test debtor and reviewed simulation records deleted. Cleanup audit retained.'
