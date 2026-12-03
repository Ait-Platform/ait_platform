"""Authorized reusable property accounts/utilities, with explicit draft snapshots."""
from copy import deepcopy
from datetime import datetime,timezone
import json,re,uuid
from flask import abort,request,redirect,url_for,flash,current_app
from flask_login import current_user
from sqlalchemy import text,inspect
from sqlalchemy.exc import IntegrityError
from werkzeug.exceptions import NotFound
from app.extensions import db
from app.program_billing.routes import billing_bp
from app.program_billing import lease_snapshot as snapshot,lease_workflow as workflow
from app.program_billing.lease_management import render_pm_template

REVISION='pm_lease_payments_001'
BANK_FIELDS=('bank_name','branch_name','account_holder','account_number','account_type','branch_code')


def readiness():
    inspector=inspect(db.session.connection())
    required={'bil_property_payment_account':{'id','property_id','bank_detail_id','for_rental','for_utilities','created_by','created_at'},
        'bil_property_utility_arrangement':{'id','property_id','version','details','created_by','created_at'},
        'bil_bank_detail':{'id',*BANK_FIELDS}}
    for name,columns in required.items():
        if not inspector.has_table(name) or not columns<={c['name'] for c in inspector.get_columns(name)}:
            return 'Reusable property banking and utilities require the reviewed pm_lease_payments_001 migration. No migration was run automatically.'
    if not inspector.has_table('alembic_version') or not {REVISION,'pm_bank_register_002','pm_bank_id_003'}.intersection(db.session.execute(text('SELECT version_num FROM alembic_version')).scalars()):
        return 'Property payment migration pm_lease_payments_001 is not recorded.'
    return None


def accounts(property_id):
    return [dict(r) for r in db.session.execute(text('''SELECT a.*,b.bank_name,b.branch_name,b.account_holder,b.account_number,b.account_type,b.branch_code
        FROM bil_property_payment_account a JOIN bil_bank_detail b ON b.id=a.bank_detail_id
        JOIN bil_property p ON p.id=a.property_id
        WHERE a.property_id=:p AND p.manager_id=:u ORDER BY a.created_at,a.id'''),{'p':property_id,'u':current_user.id}).mappings()]


def existing_property_accounts(property_id):
    """Only accounts already linked to this property; never a global bank search."""
    choices={row['bank_detail_id']:row for row in accounts(property_id)}
    if 'bank_detail_id' in {c['name'] for c in inspect(db.session.connection()).get_columns('bil_property')}:
        legacy=db.session.execute(text("SELECT b.* FROM bil_bank_detail b JOIN bil_property p ON p.bank_detail_id=b.id WHERE p.id=:p AND p.manager_id=:u"),{'p':property_id,'u':current_user.id}).mappings().first()
        if legacy and legacy['id'] not in choices:
            choices[legacy['id']]=dict(legacy,bank_detail_id=legacy['id'],for_rental=False,for_utilities=False)
    return list(choices.values())


def register_accounts():
    """Central bank register; property names remain scoped to the authorized manager."""
    legacy='bank_detail_id' in {c['name'] for c in inspect(db.session.connection()).get_columns('bil_property')}
    direct=' OR EXISTS (SELECT 1 FROM bil_property p WHERE p.bank_detail_id=b.id AND p.manager_id=:u)' if legacy else ''
    rows=[dict(r) for r in db.session.execute(text('''SELECT b.* FROM bil_bank_detail b WHERE
        EXISTS (SELECT 1 FROM bil_property_payment_account a JOIN bil_property p ON p.id=a.property_id
          WHERE a.bank_detail_id=b.id AND p.manager_id=:u)'''+direct+
        ' ORDER BY bank_name,account_holder,id'),{'u':current_user.id}).mappings()]
    links=db.session.execute(text("""SELECT a.bank_detail_id,p.id,p.name
        FROM bil_property_payment_account a JOIN bil_property p ON p.id=a.property_id
        WHERE p.manager_id=:u AND p.is_archived=false ORDER BY p.name,p.id"""),
        {'u':current_user.id}).mappings()
    names={}
    for link in links:names.setdefault(link['bank_detail_id'],[]).append(dict(link))
    for row in rows:row['properties']=names.get(row['id'],[])
    return rows


def editable_account(identifier,lock=False):
    try:identifier=int(identifier)
    except (ValueError,TypeError):abort(404)
    # A link in this manager's active portfolio is required. Shared accounts
    # affecting another portfolio cannot be edited through this manager's page.
    row=db.session.execute(text("""SELECT b.* FROM bil_bank_detail b
        WHERE b.id=:b AND EXISTS (
            SELECT 1 FROM bil_property_payment_account a JOIN bil_property p ON p.id=a.property_id
            WHERE a.bank_detail_id=b.id AND p.manager_id=:u AND p.is_archived=false)
        AND NOT EXISTS (
            SELECT 1 FROM bil_property_payment_account a JOIN bil_property p ON p.id=a.property_id
            WHERE a.bank_detail_id=b.id AND (p.manager_id IS DISTINCT FROM :u OR p.is_archived IS DISTINCT FROM false))
        """+(' FOR UPDATE OF b' if lock else '')),{'b':identifier,'u':current_user.id}).mappings().first()
    if row is None:abort(404)
    # Legacy direct property links must respect the same editing boundary.
    if 'bank_detail_id' in {c['name'] for c in inspect(db.session.connection()).get_columns('bil_property')}:
        if db.session.execute(text("""SELECT 1 FROM bil_property WHERE bank_detail_id=:b
            AND (manager_id IS DISTINCT FROM :u OR is_archived IS DISTINCT FROM false) LIMIT 1"""),
            {'b':identifier,'u':current_user.id}).first():abort(404)
    return dict(row)


def edit_account(form):
    # Match the register's existing addition lock, without changing creation/linking.
    db.session.execute(text("SELECT pg_advisory_xact_lock(724831902)"))
    account=editable_account(form.get('bank_detail_id'),lock=True)
    values={k:v for k,v in account_input(form,require_allocation=False).items() if k in BANK_FIELDS}
    duplicate=db.session.execute(text("""SELECT 1 FROM bil_bank_detail
        WHERE id<>:id AND account_number=:account_number AND branch_code=:branch_code
        AND lower(trim(bank_name))=lower(:bank_name) LIMIT 1"""),dict(values,id=account['id'])).first()
    if duplicate:raise ValueError('Another registered account already uses these banking details. No changes were saved.')
    db.session.execute(text("""UPDATE bil_bank_detail SET bank_name=:bank_name,branch_name=:branch_name,
        account_holder=:account_holder,account_number=:account_number,
        account_type=:account_type,branch_code=:branch_code WHERE id=:id"""),dict(values,id=account['id']))


def association_readiness():
    if any(c['name']=='ck_pm_payment_allocation' for c in inspect(db.session.connection()).get_check_constraints('bil_property_payment_account')):
        return 'Bank account changes require the reviewed pm_bank_register_002 migration. It has not been run automatically.'
    return None


def allocate_existing(property_id,form):
    try:identifier=int(form.get('bank_detail_id',''))
    except (ValueError,TypeError):abort(404)
    db.session.execute(text('SELECT pg_advisory_xact_lock(724831902)'))
    if identifier not in {a['id'] for a in register_accounts()}:abort(404)
    # Never overwrite historical allocation flags when reselecting an existing link.
    db.session.execute(text("""INSERT INTO bil_property_payment_account
        (id,property_id,bank_detail_id,for_rental,for_utilities,created_by)
        VALUES (:id,:p,:b,false,false,:u)
        ON CONFLICT (property_id,bank_detail_id) DO NOTHING"""),
        {'id':uuid.uuid4(),'p':property_id,'b':identifier,'u':int(current_user.id)})


def arrangements(property_id):
    return [dict(r) for r in db.session.execute(text('SELECT * FROM bil_property_utility_arrangement WHERE property_id=:p ORDER BY version DESC'),{'p':property_id}).mappings()]


def utility_record(property_id,identifier):
    if readiness():abort(503,description=readiness())
    try:identifier=uuid.UUID(str(identifier))
    except (ValueError,TypeError):abort(404)
    row=db.session.execute(text('SELECT * FROM bil_property_utility_arrangement WHERE property_id=:p AND id=:id'),{'p':property_id,'id':identifier}).mappings().first()
    if row is None:abort(404)
    return dict(row)


def account_input(form,require_allocation=True):
    values={k:(form.get(k) or '').strip() for k in BANK_FIELDS}
    limits={'bank_name':100,'branch_name':100,'account_holder':150,'account_number':100,'account_type':50,'branch_code':50}
    for key,value in values.items():
        if (not value and key!='branch_name') or len(value)>limits[key] or any(ord(c)<32 for c in value):raise ValueError('Enter valid '+key.replace('_',' ')+'.')
    if not re.fullmatch(r'[0-9]{6,20}',values['account_number']):raise ValueError('Account number must contain 6 to 20 digits.')
    if not re.fullmatch(r'[0-9]{6}',values['branch_code']):raise ValueError('Branch code must contain six digits.')
    if values['account_type'] not in ('current','savings','transmission','other'):raise ValueError('Select an account type.')
    values.update(for_rental=form.get('for_rental')=='on',for_utilities=form.get('for_utilities')=='on')
    if require_allocation and not (values['for_rental'] or values['for_utilities']):raise ValueError('Allocate the account to Rental, Utilities or both.')
    return values


def add_account(property_id,form):
    # Validation stays shared with historical snapshot readers; allocations are not required here.
    values=account_input(form,require_allocation=False)
    values={k:values[k] for k in BANK_FIELDS}
    # Serialize register additions across properties to avoid duplicate bank identities.
    db.session.execute(text("SELECT pg_advisory_xact_lock(724831902)"))
    # Accounts without portfolio provenance cannot be discovered or adopted by ID.
    visible=register_accounts()
    existing=[row for row in visible if row['account_number']==values['account_number']
        and row['branch_code']==values['branch_code']
        and row['bank_name'].strip().lower()==values['bank_name'].lower()]
    if existing:
        match=next((row for row in existing if all((row[k] or '').strip()==values[k] for k in BANK_FIELDS)),None)
        if match is None:raise ValueError('This account is already registered with different details. Edit the existing account instead.')
        identifier=match['id']
    else:
        identifier=db.session.execute(text("""INSERT INTO bil_bank_detail
            (bank_name,branch_name,account_holder,account_number,account_type,branch_code)
            VALUES (:bank_name,:branch_name,:account_holder,:account_number,:account_type,:branch_code)
            RETURNING id"""),values).scalar_one()
    # The property association supplies ownership provenance; no payment purpose
    # or receiving-account selection is inferred in the current register schema.
    legacy=bool(association_readiness())
    flags=account_input(form) if legacy else dict(for_rental=False,for_utilities=False)
    db.session.execute(text("""INSERT INTO bil_property_payment_account
        (id,property_id,bank_detail_id,for_rental,for_utilities,created_by)
        VALUES (:id,:p,:b,:r,:v,:u) ON CONFLICT (property_id,bank_detail_id) DO NOTHING"""),
        dict(id=uuid.uuid4(),p=property_id,b=identifier,r=flags['for_rental'],v=flags['for_utilities'],u=current_user.id))


def select_soa_account(property_id,form):
    if 'bank_detail_id' not in {c['name'] for c in inspect(db.session.connection()).get_columns('bil_property')}:
        abort(503,description='The existing property bank selection field is unavailable; no schema was changed.')
    try:identifier=int(form.get('bank_detail_id',''))
    except (ValueError,TypeError):abort(404)
    # Share the register lock with account edits/creation, then recheck association.
    db.session.execute(text('SELECT pg_advisory_xact_lock(724831902)'))
    if identifier not in {a['bank_detail_id'] for a in existing_property_accounts(property_id)}:abort(404)
    result=db.session.execute(text("""UPDATE bil_property SET bank_detail_id=:b
        WHERE id=:p AND manager_id=:u AND is_archived=false"""),dict(b=identifier,p=property_id,u=current_user.id))
    if result.rowcount!=1:abort(404)



def select_certificate_account(property_id,draft,form):
    if not draft:raise ValueError('Save lease particulars before selecting its payment account.')
    if signed(draft) or any(g.get('signature_or_issuance_approved') is True for g in
            draft['items'].get('_generations',[])+draft['items'].get('_ait_standard',{}).get('generations',[])):
        abort(409,description='Original lease banking is preserved. Use Addendum for payment changes.')
    try:identifier=int(form.get('bank_detail_id',''))
    except (ValueError,TypeError):abort(404)
    account=next((a for a in accounts(property_id) if a['bank_detail_id']==identifier),None)
    if account is None:raise ValueError('Choose an account already linked to this property.')
    items=deepcopy(draft['items'])
    items['_certificate_banking']={k:account[k] for k in BANK_FIELDS}
    items['_certificate_banking'].update(schema_version=1,bank_detail_id=identifier,property_id=property_id,
        selected_by=int(current_user.id),selected_at=datetime.now(timezone.utc).isoformat())
    workflow.save_items(draft,items)


def add_utilities(property_id,details):
    if not isinstance(details,dict) or not str(details.get('utility_allocation_method','')).strip():raise ValueError('Enter a property utility arrangement.')
    if len(json.dumps(details))>16000:raise ValueError('Utility arrangement is too long.')
    previous=arrangements(property_id)
    if previous and previous[0]['details']==details:return
    db.session.execute(text('''INSERT INTO bil_property_utility_arrangement(id,property_id,version,details,created_by)
        VALUES (:id,:p,:v,CAST(:details AS jsonb),:u)'''),{'id':uuid.uuid4(),'p':property_id,'v':previous[0]['version']+1 if previous else 1,'details':json.dumps(details),'u':current_user.id})


def signed(draft):
    docs=draft['items'].get('_lease_history',{}).get('documents',[]) if isinstance(draft.get('items'),dict) else []
    if any(e.get('kind')=='signed_original' and e.get('state','available')=='available' for e in docs):return True
    return db.session.execute(text("SELECT 1 FROM bil_lease_document WHERE draft_id=:d AND property_id=:p AND item_key='history-signed_original' AND COALESCE(state,'available')='available' LIMIT 1"),{'d':draft['id'],'p':draft['property_id']}).first() is not None


def apply_selection(property_id,draft,form):
    if not draft:abort(400,description='Select a saved lease draft first.')
    if signed(draft):abort(409,description='A signed original is recorded. Change payment instructions or utilities through Addendum; the original snapshot was preserved.')
    available={str(a['id']):a for a in accounts(property_id)}
    selected={}
    for purpose in ('rental','utilities'):
        identifier=form.get(purpose+'_account_id','')
        if not identifier:continue
        account=available.get(identifier)
        if account is None or not account['for_'+purpose]:abort(404)
        selected[purpose]={k:account[k] for k in ('id','bank_detail_id',*BANK_FIELDS)}
        selected[purpose]['id']=str(selected[purpose]['id'])
    if not selected.get('rental'):raise ValueError('Select a Rental account.')
    utility=utility_record(property_id,form.get('utility_arrangement_id'))
    items=deepcopy(draft['items']);existing=deepcopy(items.get('_banking_utilities',{}))
    state=dict(existing,**utility['details'],**{k:selected['rental'][k] for k in BANK_FIELDS})
    state.update(schema_version=2,master_sha256=workflow.PARTIES_MASTER_SHA256,property_accounts=selected,
        utility_arrangement_id=str(utility['id']),utility_arrangement_version=utility['version'],property_id=property_id,
        selected_by=int(current_user.id),selected_at=datetime.now(timezone.utc).isoformat())
    # Confirmation flags are historical only. They are not set or asserted by saving.
    items['_banking_utilities']=state
    merged=workflow.banking_utilities_placeholder_values(items)
    items['s1-36']={'value':merged['[SHARED UTILITY ALLOCATION METHOD]']}
    items['s1-38']={'value':merged[workflow.BANKING_TOKEN]}
    workflow.save_items(draft,items)


def snapshot_errors(items):
    saved=items.get('_banking_utilities',{});errors=[]
    accounts=saved.get('property_accounts',{})
    if not accounts.get('rental'):errors.append('Select a property Rental account in Banking Details.')
    for purpose,account in accounts.items():
        try:account_input(dict(account,**{'for_'+purpose:'on'}))
        except ValueError:errors.append('Review the saved '+purpose+' account details.')
    if not saved.get('utility_allocation_method'):errors.append('Select a saved property utility arrangement in Banking Details.')
    return errors


def log_banking_integrity(error,action):
    """Log PostgreSQL identifiers only, never exception text/SQL/request values."""
    allowed={'edit_account','add_account','allocate_existing','apply','save_utilities','reuse_utilities','select_soa_account'}
    action=action if action in allowed else 'unknown'
    original=error.orig
    diagnostic=getattr(original,'diag',None)
    def identifier(name):
        value=getattr(diagnostic,name,None)
        return value if isinstance(value,str) and re.fullmatch(r'[A-Za-z_][A-Za-z0-9_$]{0,62}',value) else 'unknown'
    state=getattr(original,'pgcode',None) or getattr(original,'sqlstate',None)
    state=state if isinstance(state,str) and re.fullmatch(r'[0-9A-Z]{5}',state) else 'unknown'
    current_app.logger.error('Lease banking integrity failure action=%s sqlstate=%s constraint=%s table=%s column=%s',
        action,state,identifier('constraint_name'),identifier('table_name'),identifier('column_name'))


@billing_bp.route('/billing/leases/property/<int:property_id>/banking',methods=['GET','POST'],endpoint='lease_property_banking')
@snapshot.endpoint
def workspace(property_id):
    prop,lease_reason,draft=workflow.selected_context(property_id,request.method=='POST')
    reason=readiness();errors=[]
    bank_reason=reason or association_readiness()
    editing=None
    edit_id=request.args.get('edit_bank_detail_id') if request.method=='GET' else (request.form.get('bank_detail_id') if request.form.get('action')=='edit_account' else None)
    if edit_id is not None:
        if reason:abort(503,description=reason)
        editing=editable_account(edit_id)
    if request.method=='POST':
        if reason:abort(503,description=reason)
        try:
            action=request.form.get('action')
            if action in ('add_account','allocate_existing') and bank_reason:abort(503,description=bank_reason)
            if action=='allocate_existing' and request.form.get('use_for_lease')=='1':
                if lease_reason:abort(503,description=lease_reason)
                select_certificate_account(property_id,draft,request.form)
                flash('Payment account selected for this lease. Its particulars were saved to the draft.','success')
            elif action=='add_account':add_account(property_id,request.form);db.session.commit();flash('Bank account saved and linked to this property. Select it below for tenant statements.','success')
            elif action=='select_soa_account':
                select_soa_account(property_id,request.form);db.session.commit()
                flash('Receiving account selected for new tenant statements. Saved documents are unchanged.','success')
            elif action=='edit_account':
                edit_account(request.form);db.session.commit()
                flash('Bank account updated successfully. Property associations and historical lease snapshots are unchanged.','success')
            elif action=='allocate_existing':
                allocate_existing(property_id,request.form);db.session.commit();flash('Bank account linked to this property.','success')
            elif action in ('save_utilities','reuse_utilities'):
                if action=='reuse_utilities':
                    if not draft:raise ValueError('Select a draft containing the existing utilities first.')
                    saved=draft['items'].get('_banking_utilities',{})
                    details={k:deepcopy(v) for k,v in saved.items() if k.startswith('utility_')}
                elif request.form.get('utility_mode')=='no_charge':
                    details={'utility_mode':'no_charge','utility_allocation_method':'No utilities are charged to the tenant.','utility_reference_mode':'none','utility_references':'','utility_no_references_reason':'No tenant utility charges apply.'}
                elif request.form.get('utility_mode')=='custom':
                    details={'utility_mode':'custom','utility_allocation_method':request.form.get('utility_allocation_method',''),'utility_reference_mode':'provided' if request.form.get('utility_references','').strip() else 'none','utility_references':request.form.get('utility_references',''),'utility_no_references_reason':'' if request.form.get('utility_references','').strip() else 'No separate references supplied in this arrangement.'}
                else:raise ValueError('Choose No tenant utility charges or a property-specific arrangement.')
                add_utilities(property_id,details);db.session.commit();flash('Property utility arrangement saved as a reusable version. Lease snapshots are unchanged.','success')
            elif action=='apply':
                if lease_reason:abort(503,description=lease_reason)
                apply_selection(property_id,draft,request.form);flash('Selected banking and utilities saved to this draft.','success')
            else:abort(400)
            return redirect(url_for('billing_bp.lease_property_banking',property_id=property_id,draft_id=draft['id'] if draft else None))
        except IntegrityError as error:
            log_banking_integrity(error,request.form.get('action'))
            raise  # Existing endpoint handler rolls back and returns its generic 503.
        except ValueError as error:db.session.rollback();errors.append(str(error))
    register=[] if reason else register_accounts()
    for account in register:
        # Reuse the exact server-side permission check for row actions.
        try:editable_account(account['id']);account['can_edit']=True
        except NotFound:account['can_edit']=False
    return render_pm_template('program_billing/lease_property_banking.html',title='Banking Details',property=prop,lease_draft=draft,
        unavailable=reason or lease_reason,bank_unavailable=bank_reason,errors=errors,accounts=[] if reason else existing_property_accounts(property_id),register=register,editing=editing,arrangements=[] if reason else arrangements(property_id),
        soa_bank_id=db.session.execute(text("SELECT to_jsonb(p)->>'bank_detail_id' FROM bil_property p WHERE id=:p AND manager_id=:u"),dict(p=property_id,u=current_user.id)).scalar(),
        saved_banking=draft['items'].get('_banking_utilities',{}) if draft else {},signed_lease=signed(draft) if draft else False),400 if errors else 200
