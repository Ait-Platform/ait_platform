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
    record['representative_name']=record.get('signatory_name') or ''
    record['representative_identity_number']=record.get('signatory_identity_number') or ''
    return record


def workspace(prop,tenant,*,data=None,errors=None,status=200):
    from .tenant_register import readiness,FIELDS
    from .lease_soa import tenants_for
    from .lease_soa_ledger import transactions
    problem=readiness()
    identifier=request.form.get('debtor_id',type=int) if request.method=='POST' else request.args.get('debtor_edit',type=int)
    if request.values.get('debtor_edit') and identifier is None:abort(400)
    record=account(prop.id,identifier) if identifier is not None else None
    rows=[]
    for row in tenants_for(prop.id):
        ledger=transactions(row['id'])
        rows.append(dict(row,outstanding=ledger[-1]['balance'] if ledger else Decimal('0.00')))
    response=current_app.make_response((render_template('program_billing/pm_soa_ledger.html',property=prop,tenant=tenant,
        debtor_workspace=True,debtors=rows,debtor_record=record,
        debtor_form=bool(record or request.args.get('debtor_add')=='1' or request.method=='POST'),
        debtor_data=data if data is not None else record or {},debtor_fields=FIELDS,
        debtor_errors=errors or [],debtor_problem=problem),status))
    response.headers['Cache-Control']='private, no-store'
    return response


def save(property_id,form):
    from . import tenant_register as register
    from .lease_soa import tenants_for
    from .tenant_reference import ensure
    problem=register.readiness()
    if problem:abort(503,description=problem)
    if form.get('property_id') not in (None,'',str(property_id)):
        abort(400,description='Debtor must remain in the selected property.')
    data,errors=register.validate(form)
    if errors:return None,data,errors
    db.session.execute(text("SET LOCAL lock_timeout='5s'"))
    db.session.execute(text("SET LOCAL statement_timeout='30s'"))
    # Same lock as shared register allocation; serialize create/reuse and edit.
    from .tenant_reference import lock_allocation
    lock_allocation(db.session)
    raw=form.get('debtor_id','').strip()
    if raw:
        try:identifier=int(raw)
        except ValueError:abort(400)
        account(property_id,identifier)
        db.session.execute(text('SELECT id FROM bil_tenant WHERE id=:id AND manager_id=:u FOR UPDATE'),{'id':identifier,'u':current_user.id}).one()
        db.session.execute(text("""UPDATE bil_tenant SET name=:legal_name,party_type=:party_type,
            identity_number=:identity_number,address=:address,email=:email,phone=:phone
            WHERE id=:id AND manager_id=:u"""),dict(data,id=identifier,u=current_user.id))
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
        identifier=register.save(data,complete_manager_references=False)
        row=db.session.execute(text('SELECT property_id FROM bil_tenant WHERE id=:t AND manager_id=:u FOR UPDATE'),{'t':identifier,'u':current_user.id}).one()
        if row.property_id not in (None,property_id):
            abort(409,description='That registered debtor belongs to another property. No account was moved or copied.')
        # A legacy unassigned account may already belong to another property via
        # a lease or draft. Never merge those property ledgers by reassignment.
        for prop in db.session.execute(text('SELECT id FROM bil_property WHERE manager_id=:u AND NOT is_archived'),{'u':current_user.id}):
            if prop.id!=property_id and any(t['id']==identifier for t in tenants_for(prop.id)):
                abort(409,description='That debtor is linked to another property. No existing account or ledger was changed.')
        db.session.execute(text('UPDATE bil_tenant SET property_id=:p WHERE id=:t AND manager_id=:u AND property_id IS NULL'),{'p':property_id,'t':identifier,'u':current_user.id})
    return identifier,data,[]
