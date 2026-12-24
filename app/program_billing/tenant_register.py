"""bil_tenant register and its representative, saved atomically; no billing writes."""
import re,uuid
from copy import deepcopy
from flask import abort, request, redirect, url_for, flash
from flask_login import current_user
from sqlalchemy import text, inspect
from sqlalchemy.exc import SQLAlchemyError
from app.extensions import db
from app.program_billing.routes import billing_bp
from app.program_billing import lease_snapshot as snapshot
from app.program_billing.lease_management import render_pm_template

FIELDS = {'party_type':32,'legal_name':200,'identity_number':80,'address':500,'email':255,'phone':50,
          'representative_name':200,'representative_identity_number':80,'representative_phone':50,'representative_email':255}
LEASE_FIELDS = ('party_type','legal_name','identity_number','address','email','phone','signatory_name','signatory_identity_number','signatory_capacity')

def readiness():
    inspector=inspect(db.session.connection())
    required={'bil_tenant':{'id','manager_id','property_id','sectional_unit_id','party_type','name','identity_number','address','email','phone','notes'},
              'bil_tenant_identity':{'id','tenant_id','manager_id','legal_name','identity_number','email','phone'}}
    for table,columns in required.items():
        if not inspector.has_table(table) or not columns <= {c['name'] for c in inspector.get_columns(table)}:
            return 'Tenant register requires the pm_tenant_002 compatibility migration. No database changes were run automatically.'
    return None

SELECT = """SELECT t.id,t.manager_id,t.property_id,t.sectional_unit_id,t.party_type,t.name AS legal_name,t.identity_number,t.address,t.email,t.phone,t.notes,
    to_jsonb(t)->>'customer_code' AS customer_code,
    r.id AS representative_id,r.legal_name AS signatory_name,r.identity_number AS signatory_identity_number,
    '' AS signatory_capacity,r.phone AS representative_phone,r.email AS representative_email
    FROM bil_tenant t LEFT JOIN bil_tenant_identity r ON r.tenant_id=t.id AND r.manager_id=t.manager_id"""

def rows():
    if readiness():return []
    from .lease_text import party
    from .tenant_reference import read,customer_code,account_number
    result=[]
    for row in db.session.execute(text(SELECT+' WHERE t.manager_id=:u ORDER BY t.name,t.id'),{'u':current_user.id}).mappings():
        entry=party(dict(row));entry['tenant_reference']=read(entry.pop('notes',None))
        assigned=entry.get('customer_code')
        entry['debtor_code']=customer_code(entry['id'],entry['legal_name'],assigned) if assigned else account_number(entry['id'])
        result.append(entry)
    return result

def selected(identifier,assign_reference=False,*,allow_incomplete=False):
    problem=readiness()
    if problem:abort(503,description=problem)
    try:identifier=int(identifier)
    except (ValueError,TypeError):abort(400,description='Select a saved tenant.')
    if assign_reference:
        from .tenant_reference import ensure_for_manager
        ensure_for_manager(db.session,current_user.id)
    row=db.session.execute(text(SELECT+' WHERE t.id=:id AND t.manager_id=:u'+(' FOR UPDATE OF t' if assign_reference else ' FOR SHARE OF t')),{'id':identifier,'u':current_user.id}).mappings().first()
    if row is None:abort(404)
    from .lease_text import party
    from .tenant_reference import read,customer_code,account_number
    result=party(dict(row));result['tenant_reference']=read(result.pop('notes',None))
    assigned=result.get('customer_code')
    result['debtor_code']=customer_code(result['id'],result['legal_name'],assigned) if assigned else account_number(result['id'])
    if result['party_type']=='juristic_person' and not result['representative_id'] and not allow_incomplete:
        abort(409,description='The selected juristic tenant has no saved representative.')
    if result['party_type']=='natural_person':
        for key in ('signatory_name','signatory_identity_number','signatory_capacity','representative_phone','representative_email'):result[key]=''
        result['representative_id']=None
    if assign_reference:
        from .tenant_reference import ensure
        result['tenant_reference']=ensure(db.session,result['id'],current_user.id)
    return result

def validate(form):
    data={key:form.get(key,'').strip() for key in FIELDS};errors=[]
    if data['party_type'] not in ('natural_person','juristic_person'):errors.append('Choose a tenant type.')
    if data['party_type']=='natural_person':
        for key in FIELDS:
            if key.startswith('representative_'):data[key]=''
    required=['legal_name','identity_number','address']
    if data['party_type']=='juristic_person':required += [k for k in FIELDS if k.startswith('representative_')]
    for key in required:
        if not data[key]:errors.append(key.replace('_',' ').title()+' is required.')
    for key,limit in FIELDS.items():
        if len(data[key])>limit:errors.append(key.replace('_',' ').title()+' is too long.')
        if re.search(r'\[[^\[\]]+\]',data[key]):errors.append('Enter actual particulars rather than merge placeholders.')
    for key in ('email','representative_email'):
        if data[key] and not re.fullmatch(r'[^\s@<>]+@[^\s@<>]+\.[^\s@<>]+',data[key]):errors.append('Enter a valid '+key.replace('_',' ')+'.')
    from .lease_text import party
    data=party(data)
    return data,errors

def assignment(form, context_property_id):
    result={'property_id':None,'sectional_unit_id':None}
    for key in result:
        raw=form.get(key,'').strip()
        if raw:
            try:result[key]=int(raw)
            except ValueError:abort(400,description='Choose a valid property and unit.')
            if result[key]<=0:abort(400,description='Choose a valid property and unit.')
    if result['property_id'] is not None:
        snapshot.authorised_property(result['property_id'],True)
        if result['property_id']!=context_property_id:abort(400,description='Choose the selected lease property or leave the tenant unassigned.')
    if result['sectional_unit_id'] is not None:
        unit_property=db.session.execute(text('SELECT property_id FROM bil_sectional_unit WHERE id=:id FOR SHARE'),{'id':result['sectional_unit_id']}).scalar_one_or_none()
        if unit_property is None or unit_property!=result['property_id']:
            abort(400,description='The unit must belong to the selected property.')
    return result

def units(property_id):
    inspector=inspect(db.session.connection())
    if not inspector.has_table('bil_sectional_unit'):return []
    columns={c['name'] for c in inspector.get_columns('bil_sectional_unit')}
    if not {'id','name','property_id'}<=columns:return []
    return db.session.execute(text('SELECT u.id,u.name FROM bil_sectional_unit u JOIN bil_property p ON p.id=u.property_id WHERE p.id=:p AND p.manager_id=:u AND p.is_archived=false ORDER BY u.name,u.id'),{'p':property_id,'u':current_user.id}).mappings().all()

def save(data, *, complete_manager_references=True, test_origin=None):
    from .tenant_reference import lock_allocation,ensure_for_manager
    lock_allocation(db.session)
    params={k:data[k] for k in ('party_type','identity_number','address','email','phone')}
    params.update(name=data['legal_name'],manager_id=current_user.id,property_id=None,sectional_unit_id=None)
    # Explicit operational defaults only when those legacy columns exist. No units,
    # accounts, leases, meters or debtor records are created.
    columns={c['name'] for c in inspect(db.session.connection()).get_columns('bil_tenant')}
    for key,value in {'rent_includes_metro':0,'email_statements':False,'is_active':True}.items():
        if key in columns:params[key]=value
    if test_origin is not None:
        from .pm_debtor_lifecycle import require_schema,is_admin
        if not is_admin() or test_origin.get('manager_id')!=current_user.id:abort(403)
        require_schema()
        import json
        params['pm_test_origin']=json.dumps(test_origin)
    statement='INSERT INTO bil_tenant ('+', '.join(params)+') VALUES ('+', '.join('CAST(:pm_test_origin AS json)' if k=='pm_test_origin' else ':'+k for k in params)+") ON CONFLICT (manager_id,party_type,lower(replace(identity_number,' ',''))) DO NOTHING RETURNING id"
    tenant_id=db.session.execute(text(statement),params).scalar_one_or_none()
    if tenant_id is None:
        if test_origin is not None:abort(409,description='Existing accounts cannot be adopted or reclassified as test debtors.')
        tenant_id=db.session.execute(text("SELECT id FROM bil_tenant WHERE manager_id=:manager_id AND party_type=:party_type AND lower(replace(identity_number,' ',''))=lower(replace(:identity_number,' ','')) FOR UPDATE"),params).scalar_one()
    if data['party_type']=='juristic_person':
        db.session.execute(text("""INSERT INTO bil_tenant_identity (tenant_id,manager_id,legal_name,identity_number,phone,email)
            SELECT :t,:u,:n,:i,:p,:e WHERE NOT EXISTS (SELECT 1 FROM bil_tenant_identity WHERE tenant_id=:t AND manager_id=:u)"""),{'t':tenant_id,'u':current_user.id,'n':data['representative_name'],
                'i':data['representative_identity_number'],'p':data['representative_phone'],'e':data['representative_email']})
    from .tenant_reference import ensure
    ensure(db.session,tenant_id,current_user.id)
    if complete_manager_references:ensure_for_manager(db.session,current_user.id)
    return tenant_id


def _tenant_has_external_links(tenant_id, exclude_draft_id=None):
    """Return True if a tenant has ledger entries, leases, or other drafts."""
    catalog=inspect(db.session.connection())
    if catalog.has_table('bil_tenant_ledger'):
        if db.session.scalar(text('SELECT EXISTS(SELECT 1 FROM bil_tenant_ledger WHERE tenant_id=:t)'),{'t':tenant_id}):
            return True
    if catalog.has_table('bil_lease'):
        lcols={c['name'] for c in catalog.get_columns('bil_lease')}
        if 'tenant_id' in lcols and db.session.scalar(text('SELECT EXISTS(SELECT 1 FROM bil_lease WHERE tenant_id=:t)'),{'t':tenant_id}):
            return True
    if catalog.has_table('bil_lease_draft'):
        dcols={c['name'] for c in catalog.get_columns('bil_lease_draft')}
        if {'id','items','manager_id'}<=dcols:
            rows=db.session.execute(text("SELECT id,items FROM bil_lease_draft WHERE manager_id=:u AND COALESCE(status,'draft') NOT IN ('archived','cancelled','deleted')"),{'u':current_user.id}).mappings().all()
            from .lease_certificate import selected_tenants as _selected_tenants
            for row in rows:
                if exclude_draft_id is not None and str(row['id'])==str(exclude_draft_id):
                    continue
                for party in _selected_tenants(row['items'] or {}):
                    if str(party.get('tenant_id') or '')==str(tenant_id):
                        return True
    return False


def register_or_reuse_from_lease(property_id, lessee_row, *, original_tenant_id=None, draft_id=None):
    """Create or reuse a bil_tenant record from complete saved Lease Data Capture particulars.

    Returns {'tenant_id': int, 'tenant_reference': str} when particulars are complete and
    the tenant register schema is ready; returns None for incomplete particulars so partial
    or unsaved drafts never fabricate ledger accounts.
    """
    if readiness():
        return None
    party_type=(lessee_row.get('party_type') or '').strip()
    legal_name=(lessee_row.get('legal_name') or '').strip()
    identity_number=(lessee_row.get('identity_number') or '').strip()
    address=(lessee_row.get('address') or '').strip()
    email=(lessee_row.get('email') or '').strip()
    phone=(lessee_row.get('phone') or '').strip()
    rep_name=(lessee_row.get('signatory_name') or '').strip()
    rep_id=(lessee_row.get('signatory_identity_number') or '').strip()
    rep_email=(lessee_row.get('representative_email') or '').strip()
    rep_phone=(lessee_row.get('representative_phone') or '').strip()

    if party_type not in ('natural_person','juristic_person'):
        return None
    if not (legal_name and identity_number and address):
        return None
    raw_fields={'legal_name':legal_name,'identity_number':identity_number,'address':address,'email':email,'phone':phone}
    for key,val in raw_fields.items():
        if len(val)>FIELDS[key] or re.search(r'\[[^\[\]]+\]',val):
            return None
    if email and not re.fullmatch(r'[^\s@<>]+@[^\s@<>]+\.[^\s@<>]+',email):
        return None
    if rep_email and not re.fullmatch(r'[^\s@<>]+@[^\s@<>]+\.[^\s@<>]+',rep_email):
        rep_email=''

    from .lease_text import party as format_party
    formatted=format_party({
        'party_type':party_type,
        'legal_name':legal_name,
        'identity_number':identity_number,
        'address':address,
        'email':email,
        'phone':phone,
        'representative_name':rep_name if party_type=='juristic_person' else '',
        'representative_identity_number':rep_id if party_type=='juristic_person' else '',
        'representative_email':rep_email if party_type=='juristic_person' else '',
        'representative_phone':rep_phone if party_type=='juristic_person' else '',
    })

    from .tenant_reference import lock_allocation,ensure
    lock_allocation(db.session)
    existing=db.session.execute(text("""SELECT id,property_id,email,phone FROM bil_tenant
        WHERE manager_id=:u AND party_type=:party_type
          AND lower(replace(identity_number,' ',''))=lower(replace(:identity_number,' ',''))
        FOR UPDATE"""),dict(u=current_user.id,party_type=formatted['party_type'],identity_number=formatted['identity_number'])).mappings().first()

    from .almond_context import is_almond
    almond=is_almond(db.session,property_id,current_user.id)
    if almond and draft_id is not None and original_tenant_id is None and existing is None:abort(409,description='Select the saved debtor when editing this existing lease; a new debtor code was not created.')
    if almond and original_tenant_id is not None:
        from .lease_soa import tenants_for
        if not str(original_tenant_id).isdigit() or not any(str(row['id'])==str(original_tenant_id) for row in tenants_for(property_id)):abort(409,description='The saved debtor is not linked to this property. Select the existing authorised lease; no debtor was created.')
        original=db.session.execute(text("SELECT id,property_id,email,phone,to_jsonb(t)->>'customer_code' AS customer_code FROM bil_tenant t WHERE id=:id AND manager_id=:u FOR UPDATE"),dict(id=int(original_tenant_id),u=current_user.id)).mappings().one_or_none()
        if not original or not original['customer_code']:abort(409,description='The saved permanent debtor code requires review; no new code was allocated.')
        if existing is not None and existing['id']!=original['id']:abort(409,description='These particulars match a different debtor. Existing accounts were preserved; select the correct saved debtor explicitly.')
        db.session.execute(text('UPDATE bil_tenant SET party_type=:kind,identity_number=:identity WHERE id=:id AND manager_id=:u'),dict(kind=formatted['party_type'],identity=formatted['identity_number'],id=original['id'],u=current_user.id))
        existing=original
    if existing is not None:
        tenant_id=int(existing['id'])
        db.session.execute(text("""UPDATE bil_tenant
            SET name=:name,address=:address,
                email=CASE WHEN :email<>'' THEN :email ELSE email END,
                phone=CASE WHEN :phone<>'' THEN :phone ELSE phone END
            WHERE id=:id AND manager_id=:u"""),dict(
            name=formatted['legal_name'],address=formatted['address'],
            email=formatted['email'],phone=formatted['phone'],id=tenant_id,u=current_user.id))
        if existing['property_id'] is None:
            from .lease_soa import tenants_for
            other_linked=False
            for other_prop in db.session.execute(text('SELECT id FROM bil_property WHERE manager_id=:u AND NOT is_archived AND id<>:p'),{'u':current_user.id,'p':property_id}):
                if any(t['id']==tenant_id for t in tenants_for(other_prop.id)):
                    other_linked=True
                    break
            if not other_linked:
                db.session.execute(text('UPDATE bil_tenant SET property_id=:p WHERE id=:id AND manager_id=:u AND property_id IS NULL'),
                    {'p':property_id,'id':tenant_id,'u':current_user.id})
    else:
        reusable_orig=None
        if original_tenant_id is not None and str(original_tenant_id).isdigit():
            cand=db.session.execute(text('SELECT id FROM bil_tenant WHERE id=:id AND manager_id=:u FOR UPDATE'),
                {'id':int(original_tenant_id),'u':current_user.id}).scalar_one_or_none()
            if cand is not None and not _tenant_has_external_links(int(cand),exclude_draft_id=draft_id):
                reusable_orig=int(cand)
        if reusable_orig is not None:
            tenant_id=reusable_orig
            db.session.execute(text("""UPDATE bil_tenant
                SET party_type=:party_type,name=:name,identity_number=:identity_number,
                    address=:address,email=:email,phone=:phone
                WHERE id=:id AND manager_id=:u"""),dict(
                party_type=formatted['party_type'],name=formatted['legal_name'],
                identity_number=formatted['identity_number'],address=formatted['address'],
                email=formatted['email'],phone=formatted['phone'],id=tenant_id,u=current_user.id))
            db.session.execute(text('UPDATE bil_tenant SET property_id=:p WHERE id=:id AND manager_id=:u AND property_id IS NULL'),
                {'p':property_id,'id':tenant_id,'u':current_user.id})
        else:
            params={k:formatted[k] for k in ('party_type','identity_number','address','email','phone')}
            params.update(name=formatted['legal_name'],manager_id=current_user.id,property_id=int(property_id),sectional_unit_id=None)
            columns={c['name'] for c in inspect(db.session.connection()).get_columns('bil_tenant')}
            for key,value in {'rent_includes_metro':0,'email_statements':False,'is_active':True}.items():
                if key in columns:params[key]=value
            statement='INSERT INTO bil_tenant ('+', '.join(params)+') VALUES ('+', '.join(':'+k for k in params)+") ON CONFLICT (manager_id,party_type,lower(replace(identity_number,' ',''))) DO NOTHING RETURNING id"
            tenant_id=db.session.execute(text(statement),params).scalar_one_or_none()
            if tenant_id is None:
                tenant_id=db.session.execute(text("""SELECT id FROM bil_tenant WHERE manager_id=:manager_id
                    AND party_type=:party_type AND lower(replace(identity_number,' ',''))=lower(replace(:identity_number,' ','')) FOR UPDATE"""),params).scalar_one()
            tenant_id=int(tenant_id)

    if formatted['party_type']=='juristic_person' and all(formatted.get(k) for k in ('representative_name','representative_identity_number','representative_email','representative_phone')):
        rep_params=dict(t=tenant_id,u=current_user.id,n=formatted['representative_name'],i=formatted['representative_identity_number'],p=formatted['representative_phone'],e=formatted['representative_email'])
        updated=db.session.execute(text('UPDATE bil_tenant_identity SET legal_name=:n,identity_number=:i,phone=:p,email=:e WHERE tenant_id=:t AND manager_id=:u'),rep_params)
        if not updated.rowcount:
            db.session.execute(text('INSERT INTO bil_tenant_identity (tenant_id,manager_id,legal_name,identity_number,phone,email) VALUES (:t,:u,:n,:i,:p,:e)'),rep_params)

    ref=ensure(db.session,tenant_id,current_user.id)
    assigned_code=db.session.execute(text("SELECT to_jsonb(t)->>'customer_code' FROM bil_tenant t WHERE id=:t AND manager_id=:u"),
        {'t':tenant_id,'u':current_user.id}).scalar()
    from .tenant_reference import display_debtor_code
    if almond and original_tenant_id is not None and assigned_code!=original['customer_code']:abort(409,description='The existing permanent debtor code was not preserved. No lease update was confirmed.')
    code=display_debtor_code(tenant_id,formatted['legal_name'],assigned_code)
    return {'tenant_id':tenant_id,'tenant_reference':ref,'debtor_code':code}


def debtor_codes_for(tenant_ids):
    """Read-only lookup of existing Debtor Codes for authorised manager's tenants."""
    ids=[int(i) for i in tenant_ids if str(i or '').isdigit()]
    if not ids:
        return {}
    catalog=inspect(db.session.connection())
    if not catalog.has_table('bil_tenant'):
        return {}
    cols={c['name'] for c in catalog.get_columns('bil_tenant')}
    if not {'id','name','manager_id'}<=cols:
        return {}
    from .tenant_reference import display_debtor_code
    rows_out=db.session.execute(
        text("SELECT id,name,to_jsonb(t)->>'customer_code' AS customer_code FROM bil_tenant t WHERE id=ANY(:ids) AND manager_id=:u"),
        {'ids':ids,'u':current_user.id},
    ).mappings().all()
    return {str(r['id']):display_debtor_code(int(r['id']),r['name'],r['customer_code']) for r in rows_out}

@billing_bp.route('/billing/leases/property/<int:property_id>/tenants/select',methods=['GET','POST'],endpoint='lease_select_tenants')
@billing_bp.route('/billing/leases/property/<int:property_id>/tenants',methods=['GET','POST'],endpoint='lease_tenants')
@snapshot.endpoint
def register(property_id):
    selecting=request.endpoint=='billing_bp.lease_select_tenants'
    prop=snapshot.authorised_property(property_id,request.method=='POST');draft=None
    if request.values.get('draft_id'):
        snapshot.require_particulars_schema();draft=snapshot.draft_row(property_id,request.values['draft_id'],request.method=='POST')
    problem=readiness();errors=[];data={}
    from app.program_billing import lease_workflow as workflow
    if request.method=='POST' and selecting:
        if request.form.get('action')!='select_tenants':abort(400,description='Use the tenant selection form.')
        snapshot.require_particulars_schema()
        if problem:abort(503,description=problem)
        ids=request.form.getlist('tenant_ids')
        if not ids:abort(400,description='Select at least one registered tenant.')
        records=[selected(identifier) for identifier in ids]
        if len({r['id'] for r in records})!=len(records):abort(400,description='Select each tenant only once.')
        items=deepcopy(draft['items']) if draft else {}
        workflow.set_selected_tenants(items,records)
        if draft:workflow.save_items(draft,items)
        else:draft=workflow.create_parties_draft(property_id,items)
        flash('Lease particulars saved successfully. Lease remains a draft.','success')
        return redirect(url_for('billing_bp.lease_particular_group',property_id=property_id,group='parties',draft_id=draft['id']))
    if request.method=='POST':
        if request.form.get('action')=='select_tenants':abort(400,description='Use Select Tenant to change lease selections.')
        if problem:abort(503,description=problem)
        data,errors=validate(request.form)
        if not errors:
            try:
                tenant_id=save(data);db.session.commit()
            except SQLAlchemyError:
                db.session.rollback();errors.append('Tenant and representative could not be saved. No partial save was confirmed; entered details are retained.')
            else:
                flash('Tenant saved. Use Select Tenant to add it to the lease.','success')
                return redirect(url_for('billing_bp.lease_particular_group',property_id=property_id,group='parties',draft_id=draft['id'] if draft else None))
    return render_pm_template('program_billing/lease_tenant_selection.html' if selecting else 'program_billing/lease_tenants.html',title='Select Tenant' if selecting else 'Add Tenant',property=prop,lease_draft=draft,unavailable=problem,
        back_url=url_for('billing_bp.lease_particular_group',property_id=property_id,group='parties',draft_id=draft['id'] if draft else None),
        tenants=rows(),data=data,fields=FIELDS,errors=errors,write_enabled=not problem,
        selected_tenant_ids=[str(p['tenant_id']) for p in workflow.selected_party_snapshots(draft['items'])] if draft else [],
        draft_registration_token=str(draft['registration_token']) if draft else request.values.get('registration_token') or str(uuid.uuid4()),
        first_save_available=selecting and not draft and not problem,
        first_save_message='Save selected tenants to create the lease draft, then return to Part A.'),400 if errors else 200
