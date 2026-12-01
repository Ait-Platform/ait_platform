"""Property-scoped debtor details using bil_tenant; no financial posting."""
from decimal import Decimal
from flask import abort,render_template,request,current_app
from flask_login import current_user
from sqlalchemy import text
from app.extensions import db


def account(property_id,identifier):
    from .lease_soa_posting import authorise
    from .tenant_register import selected
    authorise(property_id,identifier)
    record=selected(identifier,allow_incomplete=True)
    from .tenant_reference import customer_code,account_number
    meta=db.session.execute(text("SELECT to_jsonb(t)->>'customer_code' AS customer_code,to_jsonb(t)->>'bank_detail_id' AS bank_detail_id FROM bil_tenant t WHERE id=:t AND manager_id=:u"),{'t':identifier,'u':current_user.id}).mappings().first() or {}
    assigned=meta.get('customer_code')
    record['account_number']=customer_code(identifier,record['legal_name'],assigned) if assigned else account_number(identifier)
    raw_bank=meta.get('bank_detail_id')
    record['bank_detail_id']=int(raw_bank) if raw_bank and str(raw_bank).isdigit() else None
    record['representative_name']=record.get('signatory_name') or ''
    record['representative_identity_number']=record.get('signatory_identity_number') or ''
    return record


def workspace(prop,tenant,*,data=None,errors=None,status=200):
    from sqlalchemy import inspect
    from .tenant_register import readiness,FIELDS
    from .lease_soa import tenants_for
    from .lease_soa_ledger import transactions
    from .lease_soa_banking import manager_bank_accounts
    problem=readiness()
    detail_post=request.method=='POST' and request.form.get('action') not in ('delete','archive','restore','test_delete')
    identifier=(request.form.get('debtor_id',type=int) if detail_post else None) if request.method=='POST' else request.args.get('debtor_edit',type=int)
    if request.values.get('debtor_edit') and identifier is None:abort(400)
    record=account(prop.id,identifier) if identifier is not None else None
    rows=[]
    for row in tenants_for(prop.id):
        ledger=transactions(row['id'])
        rows.append(dict(row,outstanding=ledger[-1]['balance'] if ledger else Decimal('0.00')))
    from .pm_debtor_lifecycle import ready,is_admin
    archived_view=request.args.get('archived_debtors')=='1' or request.form.get('action')=='restore'
    review=None
    if request.args.get('test_delete'):
        from .pm_debtor_test_cleanup import review as review_test
        review=review_test(prop.id,request.args.get('test_delete',type=int))
    bank_accounts=manager_bank_accounts(prop.id)
    bank_selector_ready='bank_detail_id' in {c['name'] for c in inspect(db.session.connection()).get_columns('bil_tenant')}
    prop_bank=db.session.scalar(text("SELECT to_jsonb(p)->>'bank_detail_id' FROM bil_property p WHERE id=:p AND manager_id=:u"),{'p':prop.id,'u':current_user.id})
    property_bank_id=int(prop_bank) if prop_bank and str(prop_bank).isdigit() else None
    response=current_app.make_response((render_template('program_billing/pm_soa_ledger.html',property=prop,tenant=tenant,
        debtor_workspace=True,debtors=[r for r in rows if r['archived']==archived_view],debtor_record=record,
        archived_debtors=archived_view,lifecycle_ready=ready(),debtor_admin=is_admin(),test_deletion_review=review,
        debtor_form=bool(record or request.args.get('debtor_add')=='1' or detail_post),
        debtor_data=data if data is not None else record or {},debtor_fields=FIELDS,
        debtor_bank_accounts=bank_accounts,debtor_bank_ready=bank_selector_ready,property_bank_id=property_bank_id,
        debtor_errors=errors or [],debtor_problem=problem),status))
    response.headers['Cache-Control']='private, no-store'
    return response


def save(property_id,form):
    from sqlalchemy import inspect
    from . import tenant_register as register
    from .lease_soa import tenants_for
    from .lease_soa_banking import manager_bank_accounts
    from .tenant_reference import ensure
    problem=register.readiness()
    if problem:abort(503,description=problem)
    if form.get('property_id') not in (None,'',str(property_id)):
        abort(400,description='Debtor must remain in the selected property.')
    data,errors=register.validate(form)
    bank_submitted='bank_detail_id' in form
    raw_bank=(form.get('bank_detail_id') or '').strip() if bank_submitted else ''
    bank_id=None
    if bank_submitted:
        if raw_bank:
            try:bank_id=int(raw_bank)
            except ValueError:abort(400,description='Select a valid receiving bank account.')
            if bank_id<=0:abort(400,description='Select a valid receiving bank account.')
            allowed_banks={a['id'] for a in manager_bank_accounts(property_id)}
            if bank_id not in allowed_banks:
                abort(404,description='The selected receiving bank account is not available in your PM Banking Register.')
        data['bank_detail_id']=bank_id
    if errors:return None,data,errors
    db.session.execute(text("SET LOCAL lock_timeout='5s'"))
    db.session.execute(text("SET LOCAL statement_timeout='30s'"))
    # Same lock as shared register allocation; serialize create/reuse and edit.
    from .tenant_reference import lock_allocation
    lock_allocation(db.session)
    has_bank_col='bank_detail_id' in {c['name'] for c in inspect(db.session.connection()).get_columns('bil_tenant')}
    raw=form.get('debtor_id','').strip()
    if raw:
        if form.get('create_test'):abort(409,description='An existing debtor cannot be reclassified as test data.')
        try:identifier=int(raw)
        except ValueError:abort(400)
        account(property_id,identifier)
        db.session.execute(text('SELECT id FROM bil_tenant WHERE id=:id AND manager_id=:u FOR UPDATE'),{'id':identifier,'u':current_user.id}).one()
        db.session.execute(text("""UPDATE bil_tenant SET name=:legal_name,party_type=:party_type,
            identity_number=:identity_number,address=:address,email=:email,phone=:phone
            WHERE id=:id AND manager_id=:u"""),dict(data,id=identifier,u=current_user.id))
        if bank_submitted and has_bank_col:
            db.session.execute(text('UPDATE bil_tenant SET bank_detail_id=:b WHERE id=:id AND manager_id=:u'),
                {'b':bank_id,'id':identifier,'u':current_user.id})
        if data['party_type']=='juristic_person':
            params=dict(t=identifier,u=current_user.id,n=data['representative_name'],i=data['representative_identity_number'],p=data['representative_phone'],e=data['representative_email'])
            updated=db.session.execute(text("""UPDATE bil_tenant_identity SET legal_name=:n,
                identity_number=:i,phone=:p,email=:e WHERE tenant_id=:t AND manager_id=:u"""),params)
            if not updated.rowcount:
                db.session.execute(text('INSERT INTO bil_tenant_identity(tenant_id,manager_id,legal_name,identity_number,phone,email) VALUES (:t,:u,:n,:i,:p,:e)'),params)
        # Natural-person edits leave any former representative history intact.
        ensure(db.session,identifier,current_user.id)
    else:
        existing=db.session.scalar(text("""SELECT id FROM bil_tenant WHERE manager_id=:u
            AND party_type=:party_type AND lower(replace(identity_number,' ',''))=lower(replace(:identity_number,' ','')) FOR UPDATE"""),dict(data,u=current_user.id))
        if existing is not None and not any(t['id']==existing for t in tenants_for(property_id)):
            abort(409,description='That identity already has a registered account outside this property. No account was moved or copied.')
        from .pm_debtor_lifecycle import test_origin
        origin=test_origin(property_id,form)
        identifier=register.save(data,complete_manager_references=False,**({'test_origin':origin} if origin else {}))
        row=db.session.execute(text('SELECT property_id FROM bil_tenant WHERE id=:t AND manager_id=:u FOR UPDATE'),{'t':identifier,'u':current_user.id}).one()
        if row.property_id not in (None,property_id):
            abort(409,description='That registered debtor belongs to another property. No account was moved or copied.')
        # A legacy unassigned account may already belong to another property via
        # a lease or draft. Never merge those property ledgers by reassignment.
        for prop in db.session.execute(text('SELECT id FROM bil_property WHERE manager_id=:u AND NOT is_archived'),{'u':current_user.id}):
            if prop.id!=property_id and any(t['id']==identifier for t in tenants_for(prop.id)):
                abort(409,description='That debtor is linked to another property. No existing account or ledger was changed.')
        db.session.execute(text('UPDATE bil_tenant SET property_id=:p WHERE id=:t AND manager_id=:u AND property_id IS NULL'),{'p':property_id,'t':identifier,'u':current_user.id})
        if bank_submitted and has_bank_col:
            db.session.execute(text('UPDATE bil_tenant SET bank_detail_id=:b WHERE id=:id AND manager_id=:u'),
                {'b':bank_id,'id':identifier,'u':current_user.id})
    return identifier,data,[]


def recorded_use(identifier):
    """Conservative PM dependency scan, including legacy tables without FKs."""
    from sqlalchemy import inspect
    catalog=inspect(db.session.connection());schema=db.session.scalar(text('SELECT current_schema()'))
    quote=db.session.connection().dialect.identifier_preparer.quote
    tables=db.session.scalars(text("SELECT c.relname FROM pg_class c JOIN pg_namespace n ON n.oid=c.relnamespace WHERE n.nspname=:schema AND c.relkind IN ('r','p')"),{'schema':schema}).all()
    def mentions(value):
        if isinstance(value,dict):
            for key,item in value.items():
                if key in ('tenant_id','tenant_ids'):
                    candidates=item if isinstance(item,list) else [item]
                    if any((type(v) in (int,float) and v==identifier) or (isinstance(v,str) and v.isdecimal() and int(v)==identifier) for v in candidates):return True
                if mentions(item):return True
        elif isinstance(value,list):return any(mentions(v) for v in value)
        return False
    for table in tables:
        if table=='bil_tenant_identity':
            if db.session.scalar(text('SELECT EXISTS(SELECT 1 FROM '+quote(schema)+'.bil_tenant_identity WHERE tenant_id=:t AND manager_id IS DISTINCT FROM :u)'),{'t':identifier,'u':current_user.id}):return True
            continue
        if not table.startswith(('bil_','pm_')):continue
        columns={c['name'] for c in catalog.get_columns(table,schema=schema)}
        if 'tenant_id' in columns and db.session.scalar(text('SELECT EXISTS(SELECT 1 FROM '+quote(schema)+'.'+quote(table)+' WHERE tenant_id=:t)'),{'t':identifier}):return True
        if table=='bil_lease_draft' and 'items' in columns:
            for items in db.session.scalars(text('SELECT items FROM '+quote(schema)+'.'+quote(table))):
                if mentions(items):return True
    # Include arbitrary/composite referenced keys, not only tenant_id. Also
    # preserve records referencing a representative that would otherwise cascade.
    for parent,scope in (('bil_tenant','id'),('bil_tenant_identity','tenant_id')):
        refs=db.session.execute(text("""SELECT n.nspname,t.relname,
            array_agg(a.attname ORDER BY k.ord) AS local_columns,
            array_agg(target.attname ORDER BY k.ord) AS parent_columns
            FROM pg_constraint c JOIN pg_class t ON t.oid=c.conrelid
            JOIN pg_namespace n ON n.oid=t.relnamespace
            JOIN LATERAL unnest(c.conkey,c.confkey) WITH ORDINALITY k(local_col,foreign_col,ord) ON true
            JOIN pg_attribute a ON a.attrelid=t.oid AND a.attnum=k.local_col
            JOIN pg_attribute target ON target.attrelid=c.confrelid AND target.attnum=k.foreign_col
            WHERE c.contype='f' AND c.confrelid=to_regclass(:parent)
            GROUP BY c.oid,n.nspname,t.relname"""),{'parent':schema+'.'+parent}).all()
        for namespace,table,local_cols,parent_cols in refs:
            pairs=set(zip(local_cols,parent_cols))
            if parent=='bil_tenant' and namespace==schema and table=='bil_tenant_identity' and ('tenant_id','id') in pairs and pairs<={('tenant_id','id'),('manager_id','manager_id')}:continue
            join=' AND '.join('child.'+quote(local)+'=parent.'+quote(remote) for local,remote in zip(local_cols,parent_cols))
            query='SELECT EXISTS(SELECT 1 FROM '+quote(namespace)+'.'+quote(table)+' child JOIN '+quote(schema)+'.'+quote(parent)+' parent ON '+join+' WHERE parent.'+quote(scope)+'=:id)'
            if db.session.scalar(text(query),{'id':identifier}):return True
    return False


def remove(property_id,form):
    from .tenant_reference import lock_allocation,archived
    try:identifier=int(form.get('debtor_id',''))
    except (ValueError,TypeError):abort(400)
    action=form.get('action')
    if action not in ('delete','archive','restore','test_delete') or form.get('confirmation')!=action.upper():
        abort(400,description='Confirm the requested debtor action.')
    db.session.execute(text("SET LOCAL lock_timeout='5s'"))
    db.session.execute(text("SET LOCAL statement_timeout='30s'"))
    lock_allocation(db.session)
    account(property_id,identifier)
    row=db.session.execute(text('SELECT notes FROM bil_tenant WHERE id=:t AND manager_id=:u FOR UPDATE'),{'t':identifier,'u':current_user.id}).one()
    if action in ('archive','restore'):
        from .pm_debtor_lifecycle import change_archive
        return change_archive(identifier,action)
    if action=='test_delete':
        from .pm_debtor_test_cleanup import delete
        return delete(property_id,identifier,form)
    if recorded_use(identifier):
        abort(409,description='This debtor has financial or linked records and cannot be deleted. Use Archive instead.')
    db.session.execute(text('DELETE FROM bil_tenant_identity WHERE tenant_id=:t AND manager_id=:u'),{'t':identifier,'u':current_user.id})
    db.session.execute(text('DELETE FROM bil_tenant WHERE id=:t AND manager_id=:u'),{'t':identifier,'u':current_user.id})
    return 'Unused debtor permanently deleted.'
