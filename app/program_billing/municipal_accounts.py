"""Independent property-scoped municipal accounts. No bulk or history mutations."""
import hashlib,json,re
from datetime import datetime
from zoneinfo import ZoneInfo
from flask import request,abort,render_template,redirect,url_for,flash,current_app
from flask_login import current_user
from sqlalchemy import text,inspect
from sqlalchemy.exc import IntegrityError
from werkzeug.exceptions import HTTPException
from app.extensions import db
from .metsoa_setup_safety import property_scope,PORTFOLIO_IDS,account_visibility

BASELINE_FIELDS=('water_opening_reading','water_opening_date','electricity_opening_reading','electricity_opening_date')
REFERENCE_FIELDS=('water_municipal_reference','electricity_municipal_reference')
FIELDS=('account_number','owner_name','water_number','electricity_number')+BASELINE_FIELDS+REFERENCE_FIELDS

def opening(meter):
    if not meter:return None
    return db.session.execute(text('SELECT id,reading_date,reading_value FROM bil_meter_reading WHERE meter_id=:m ORDER BY reading_date,id LIMIT 1'),dict(m=meter['id'])).mappings().first()

def latest(meter):
    if not meter:return None
    return db.session.execute(text('SELECT reading_date,reading_value FROM bil_meter_reading WHERE meter_id=:m ORDER BY reading_date DESC,id DESC LIMIT 1'),dict(m=meter['id'])).mappings().first()

def reading_detail(row):
    return dict(value=str(row['reading_value']),date=row['reading_date'].isoformat()) if row else None

def may_review_unassigned(account_id):
    # A shared owner name or knowledge of an account number is not proof of manager access.
    links=db.session.execute(text('SELECT m.property_id,p.manager_id FROM bil_muni_account a JOIN bil_meter m ON m.id=a.water_meter_id OR m.id=a.elec_meter_id LEFT JOIN bil_property p ON p.id=m.property_id WHERE a.id=:id'),dict(id=account_id)).mappings().all()
    known=[r for r in links if r['property_id'] is not None]
    return bool(known) and all(r['manager_id']==current_user.id for r in known)

def lookup(property_id,number):
    property_scope(property_id)
    number=str(number or '').strip()
    if not re.fullmatch(r'[A-Za-z0-9][A-Za-z0-9 ./_-]{0,49}',number):abort(400,description='Enter a valid municipal account number.')
    matches=db.session.execute(text('SELECT a.id,a.property_id,p.manager_id FROM bil_muni_account a LEFT JOIN bil_property p ON p.id=a.property_id WHERE lower(btrim(a.account_number))=lower(:n) AND '+account_visibility()+' ORDER BY a.id LIMIT 21'),dict(n=number,p=property_id)).mappings().all()
    if not matches:return dict(found=False,association='not_found',editable=True,message='No matching account found. Enter the new account and opening readings.')
    results=[]
    for match in matches:
        association='selected_property' if match['property_id']==property_id else 'unassigned' if match['property_id'] is None else 'other_property'
        allowed=match['manager_id']==current_user.id if match['property_id'] is not None else may_review_unassigned(match['id'])
        item=dict(found=True,association=association,editable=False,details_available=bool(allowed))
        if association=='unassigned':
            from .municipal_association import preview
            item.update(account_id=match['id'],**preview(property_id,match['id']))
            allowed=allowed or item['can_associate'];item['details_available']=bool(allowed)
        if not allowed:
            item['message']=('Unassigned historical account found. Details require verified manager ownership or existing administrator access. Property association must be verified before updates.' if association=='unassigned' else 'This account belongs to another property. Its details are restricted and it cannot be modified here.')
            results.append(item);continue
        account=dict(db.session.execute(text('SELECT a.*,o.name AS owner_name FROM bil_muni_account a LEFT JOIN ref_muni_owner o ON o.id=a.owner_id WHERE a.id=:id'),dict(id=match['id'])).mappings().one())
        if association!='unassigned':
            meters,issues=meters_for(account)
            groups={kind:[meter] if meter else [] for kind,meter in meters.items()}
        else:
            groups={};issues=[]
            for kind,pointer,types in [('water','water_meter_id',['water']),('electricity','elec_meter_id',['electricity','electrical'])]:
                if account[pointer]:
                    groups[kind]=[dict(r) for r in db.session.execute(text('SELECT * FROM bil_meter WHERE id=:id'),dict(id=account[pointer])).mappings()]
                elif item.get('can_associate'):
                    from .municipal_association import state
                    groups[kind]=[m for m in state(property_id,account['id'])['meters'] if (m.get('utility_type') or '').lower() in types]
                else:groups[kind]=[]
                if len(groups[kind])>1:issues.append('Multiple '+kind+' meter matches; no meter was selected automatically.')
            meters={kind:entries[0] if len(entries)==1 else None for kind,entries in groups.items()}
        values={k:'' for k in FIELDS}
        values.update(account_number=account['account_number'] or '',owner_name=account['owner_name'] or '')
        records={}
        for kind,declared in [('water','muni_water_meter_no'),('electricity','muni_elec_meter_no')]:
            records[kind]=[dict(number=m['meter_number'],opening=reading_detail(opening(m)),latest=reading_detail(latest(m))) for m in groups[kind]]
            meter=meters[kind];first=opening(meter)
            values[kind+'_municipal_reference']=(meter.get('municipal_reference') or '') if meter else ''
            values[kind+'_number']=meter['meter_number'] if meter else account[declared] or ''
            values[kind+'_opening_reading']=str(first['reading_value']) if first else ''
            values[kind+'_opening_date']=first['reading_date'].isoformat() if first else ''
        item.update(account_id=account['id'],values=values,meters=records,owner_email=account['muni_email'] or '',owner_address=account['owner_address'] or '',issues=issues,editable=(association=='selected_property' or item.get('can_associate',False)) ,version=token(account,meters) if association=='selected_property' else item.get('association_token',''))
        item['message']={'selected_property':'Account belongs to the selected property. Existing details and recorded readings have been loaded.','other_property':'Account belongs to another property you manage. Review only; it cannot be edited from this property.','unassigned':'Existing account loaded. Save will link it to this property if its relationships remain conflict-free.'}[association]
        if issues:item['message']+=' '+' '.join(issues)
        results.append(item)
    current=[r for r in results if r['association']=='selected_property']
    if len(current)==1:
        result=current[0]
        if len(results)>1:result['message']+=' Other records use this account number; only the selected property record is loaded.'
        return result
    if len(results)==1:return results[0]
    return dict(found=True,association='ambiguous',editable=False,message='Multiple existing accounts match this number. No account was selected automatically; review the matching records before proceeding.',matches=results)

def account_rows(property_id):
    return [dict(r) for r in db.session.execute(text('SELECT a.*,o.name AS owner_name FROM bil_muni_account a LEFT JOIN ref_muni_owner o ON o.id=a.owner_id WHERE a.property_id=:p ORDER BY a.id'),dict(p=property_id)).mappings()]

def meters_for(account):
    result={};issues=[]
    for kind,pointer,field in [('water','water_meter_id','muni_water_meter_no'),('electricity','elec_meter_id','muni_elec_meter_no')]:
        if account[pointer]:
            rows=db.session.execute(text('SELECT * FROM bil_meter WHERE id=:id AND property_id=:p'),dict(id=account[pointer],p=account['property_id'])).mappings().all()
            if not rows:issues.append('An existing meter pointer has no verified link to this property; this account is view-only.')
        else:
            # A saved declaration is explicit account evidence; a submitted number is not.
            declared=str(account.get(field) or '').strip()
            condition='lower(btrim(meter_number))=lower(:n)' if declared else 'lower(btrim(municipal_bill_number))=lower(btrim(:n))'
            rows=db.session.execute(text('SELECT * FROM bil_meter WHERE property_id=:p AND '+condition+' AND lower(utility_type)=ANY(:types) ORDER BY id'),dict(p=account['property_id'],n=declared or account['account_number'],types=['water'] if kind=='water' else ['electricity','electrical'])).mappings().all()
        if len(rows)>1:issues.append('Multiple '+kind+' meters are linked to this account; use the original wizard to view the complete configuration. This page cannot edit it safely.')
        result[kind]=dict(rows[0]) if len(rows)==1 else None
        if result[kind] and (result[kind]['utility_type'] or '').lower() not in (['water'] if kind=='water' else ['electricity','electrical']):
            issues.append('An existing meter type conflicts with its account pointer; this account is view-only.')
        if result[kind] and str(result[kind].get('municipal_bill_number') or '').strip().casefold() not in ('',str(account['account_number'] or '').strip().casefold()):
            issues.append('The existing meter pointer and municipal account number disagree; this account is view-only until verified.')
    return result,issues

def token(account,meters):
    return hashlib.sha256(json.dumps([account,meters],sort_keys=True,default=str).encode()).hexdigest()

def has_history(meter):
    return db.session.execute(text('SELECT EXISTS(SELECT 1 FROM bil_meter_reading WHERE meter_id=:m) OR EXISTS(SELECT 1 FROM bil_consumption WHERE meter_id=:m)'),dict(m=meter['id'])).scalar()

def registered_owners(property_id):
    catalog=inspect(db.session.connection())
    if not catalog.has_table('bil_property_ownership') or not catalog.has_table('bil_owner_identity'):return []
    return [dict(r) for r in db.session.execute(text("""SELECT DISTINCT o.id,o.display_name AS name FROM bil_property_ownership a JOIN bil_owner_identity o ON o.id=a.owner_id
        WHERE a.property_id=:p AND NOT EXISTS(SELECT 1 FROM bil_property_ownership newer WHERE newer.supersedes_id=a.id)
        AND (a.effective_to IS NULL OR a.effective_to>CURRENT_DATE) AND (a.effective_from IS NULL OR a.effective_from<=CURRENT_DATE) ORDER BY o.display_name,o.id"""),dict(p=property_id)).mappings()]

def clean(form):
    data={k:str(form.get(k) or '').strip() for k in FIELDS}
    if not re.fullmatch(r'[A-Za-z0-9][A-Za-z0-9 ./_-]{0,49}',data['account_number']):abort(400,description='Enter a municipal account number of 1–50 letters, digits, spaces, dots, slashes or hyphens.')
    if not data['owner_name'] or len(data['owner_name'])>100 or any(ord(c)<32 for c in data['owner_name']):abort(400,description='Enter an account owner name of 1–100 characters.')
    for key in ('water_number','electricity_number'):
        if data[key] and not re.fullmatch(r'[A-Za-z0-9][A-Za-z0-9./_-]{0,49}',data[key]):abort(400,description='Meter identifiers must contain 1–50 letters, digits, dots, slashes or hyphens, without spaces.')
    for key in REFERENCE_FIELDS:
        if len(data[key])>100 or any(ord(c)<32 for c in data[key]):abort(400,description='Municipal Reference must be at most 100 characters without control characters.')
    if data['water_number'] and data['water_number'].casefold()==data['electricity_number'].casefold():abort(400,description='Water and electricity meters must have different identifiers.')
    return data

def save(property_id,form):
    property_id=property_scope(property_id,lock=True)
    data=clean(form)
    raw=form.get('account_id')
    try:account_id=int(raw) if raw else None
    except (TypeError,ValueError):abort(400,description='Invalid municipal account.')
    if account_id is not None and account_id<=0:abort(400,description='Invalid municipal account.')
    # Resolve by registered identity on the server; Save is the association intent.
    candidates=db.session.execute(text('SELECT a.id,a.property_id FROM bil_muni_account a WHERE lower(btrim(a.account_number))=lower(:n) AND '+account_visibility()+' ORDER BY a.id'),dict(n=data['account_number'],p=property_id)).mappings().all()
    if len(candidates)>1:abort(409,description='Multiple existing accounts use this number; resolve duplicate records before saving.')
    if candidates and candidates[0]['property_id'] is not None and not account_id and not form.get('version'):
        abort(409,description='This municipal account number already exists for your property manager records. Open the saved account to edit it.')
    if candidates and candidates[0]['property_id'] is None:
        candidate=candidates[0]
        if account_id and account_id!=candidate['id']:abort(409,description='Account identity does not match the entered account number.')
        from .municipal_association import associate
        account_id=associate(property_id,dict(account_id=candidate['id'],association_token=form.get('version',''),association_confirmed='yes'))
        linked=next(a for a in account_rows(property_id) if a['id']==account_id)
        linked_meters,linked_issues=meters_for(linked)
        if linked_issues:abort(409,description=' '.join(linked_issues))
        form=dict(form);form['version']=token(linked,linked_meters)
    owned=account_rows(property_id)
    account=next((a for a in owned if a['id']==account_id),None) if account_id else None
    if account_id and not account:abort(404)
    if not account_id:
        matches=[a for a in owned if (a['account_number'] or '').strip().casefold()==data['account_number'].casefold()]
        if len(matches)>1:abort(409,description='Multiple saved accounts match this number. Resolve the duplicate records before saving.')
        if matches:account=matches[0];account_id=account['id']
    if account and (account['account_number'] or '').strip().casefold()==data['account_number'].casefold():
        data['account_number']=account['account_number']
    if data['owner_name'] not in {o['name'] for o in registered_owners(property_id)} and not (account and data['owner_name']==account.get('owner_name')):
        abort(400,description='Select a registered owner of this property. Register the owner in Property & Owner first.')
    meters,issues=meters_for(account) if account else ({'water':None,'electricity':None},[])
    if issues:
        # Ambiguity prevents meter mutation, not correction of independent account details.
        for kind,declared in [('water','muni_water_meter_no'),('electricity','muni_elec_meter_no')]:
            saved=meters[kind]['meter_number'] if meters[kind] else account.get(declared) or ''
            reference=(meters[kind].get('municipal_reference') or '') if meters[kind] else ''
            if (data[kind+'_number'] and data[kind+'_number']!=saved) or data[kind+'_municipal_reference']!=reference:
                abort(409,description='The meter association is unresolved. Account details may be corrected, but meter changes require a verified association.')
    if account and form.get('version')!=token(account,meters):abort(409,description='This account changed after the form was opened. Reopen Edit before saving; your entered values remain below.')
    identities=['account:'+data['account_number'].casefold()]+['meter:'+data[k].casefold() for k in ('water_number','electricity_number') if data[k]]
    for identity in sorted(identities):
        lock=int.from_bytes(hashlib.sha256(('PM_MUNICIPAL:'+str(db.session.execute(text('SELECT manager_id FROM bil_property WHERE id=:p'),dict(p=property_id)).scalar())+':'+identity).encode()).digest()[:8],'big',signed=True)
        db.session.execute(text('SELECT pg_advisory_xact_lock(:key)'),dict(key=lock))
    duplicate=db.session.execute(text('SELECT id FROM bil_muni_account WHERE property_id=:p AND lower(btrim(account_number))=lower(:n) AND (:id IS NULL OR id<>:id) LIMIT 1'),dict(p=property_id,n=data['account_number'],id=account_id)).first()
    if duplicate:abort(409,description='This municipal account number already exists for the selected property.')
    if (not account or data['account_number']!=account['account_number']) and db.session.execute(text('SELECT 1 FROM bil_muni_account WHERE property_id IN ('+PORTFOLIO_IDS+') AND lower(btrim(account_number))=lower(:n) AND (:id IS NULL OR id<>:id) LIMIT 1'),dict(n=data['account_number'],id=account_id,p=property_id)).first():
        abort(409,description='An existing account already uses this number. Review its verified property association instead of creating a duplicate or reassigning it.')
    new_meters=[];unresolved=set();corrections=[]
    for kind,key in [('water','water_number'),('electricity','electricity_number')]:
        meter=meters[kind];number=data[key]
        if issues:
            data[key]=account.get('muni_water_meter_no' if kind=='water' else 'muni_elec_meter_no') or number
            unresolved.add(kind);continue
        # Blank or unedited fields retain the saved identifier, including legacy formatting.
        if meter and (not number or str(form.get(key) or '')==str(meter['meter_number'])):
            number=data[key]=meter['meter_number']
        declared_field='muni_water_meter_no' if kind=='water' else 'muni_elec_meter_no'
        if account and not meter and account.get(declared_field):
            if number and number.casefold()!=str(account[declared_field]).strip().casefold():abort(409,description='The existing '+kind+' meter could not be verified. Its identifier and records were retained.')
            if data[kind+'_municipal_reference']:abort(409,description='The existing '+kind+' meter could not be verified. Its Municipal Reference was not changed.')
            data[key]=account[declared_field];unresolved.add(kind)
            continue
        if data[kind+'_municipal_reference'] and not number:abort(400,description='Enter a meter number before adding its Municipal Reference.')
        meter_changed=bool(meter and (number!=meter['meter_number'] or data[kind+'_municipal_reference']!=(meter.get('municipal_reference') or '') or (account and data['account_number']!=account['account_number'] and meter.get('municipal_bill_number'))))
        if meter:
            if meter_changed and db.session.execute(text('SELECT 1 FROM bil_muni_account WHERE id<>:a AND (water_meter_id=:m OR elec_meter_id=:m) LIMIT 1'),dict(a=account_id,m=meter['id'])).first():abort(409,description='This meter is referenced by another municipal account; it cannot be edited here.')
            if number!=meter['meter_number']:corrections.append((kind,meter))
        if number and (not meter or number!=meter['meter_number']):
            conflict=db.session.execute(text("SELECT m.id,m.meter_number,m.utility_type,m.property_id,p.name AS property_name,COALESCE(NULLIF(m.municipal_bill_number,''),(SELECT a.account_number FROM bil_muni_account a WHERE a.property_id=m.property_id AND (a.water_meter_id=m.id OR a.elec_meter_id=m.id) ORDER BY a.id LIMIT 1)) AS account_number FROM bil_meter m JOIN bil_property p ON p.id=m.property_id WHERE m.property_id IN ("+PORTFOLIO_IDS+") AND lower(btrim(m.meter_number))=lower(:n) AND (:id IS NULL OR m.id<>:id) ORDER BY m.id LIMIT 1"),dict(n=number.strip(),id=meter['id'] if meter else None,p=property_id)).mappings().first()
            if conflict:abort(409,description='Meter '+conflict['meter_number']+' already exists as record #'+str(conflict['id'])+' ('+conflict['utility_type']+'), property '+conflict['property_name']+' (#'+str(conflict['property_id'])+'), municipal account '+str(conflict['account_number'] or 'not linked')+'. No meters were merged or changed.')
            if not meter:new_meters.append(kind)
    if corrections:
        from .utilities_capture import available,audit
        if not available('bil_utilities_capture_audit',['property_id','kind','record_id','actor_id','before_data','after_data']):abort(503,description='Meter corrections are temporarily unavailable because the existing audit infrastructure is unavailable. No changes were saved.')
    if not account or new_meters:
        if form.get('pricing_notice_shown') == 'yes' and form.get('confirm_utilities_pricing') != 'yes':
            abort(400, description='Please acknowledge the Utilities Management pricing impact before registering this municipal account or meter.')
    if new_meters:
        for c in inspect(db.session.connection()).get_columns('bil_meter'):
            if c['name']=='sectional_unit_id' and not c['nullable']:
                abort(503,description='Cannot create this meter: legacy bil_meter.sectional_unit_id is mandatory. Apply migration metsoa_setup_002 before creating property-based meters; no account or meter changes were saved.')
    existing_meters_before=db.session.execute(text('SELECT count(*) FROM bil_meter WHERE property_id=:p'),dict(p=property_id)).scalar() or 0
    created_meter_ids=[]
    # Owner names can be shared: never rename a shared owner record.
    db.session.execute(text('INSERT INTO ref_muni_owner(name) VALUES(:n) ON CONFLICT(name) DO NOTHING'),dict(n=data['owner_name']))
    owner_id=db.session.execute(text('SELECT id FROM ref_muni_owner WHERE name=:n'),dict(n=data['owner_name'])).scalar()
    for kind,key in [('water','water_number'),('electricity','electricity_number')]:
        if not data[key] or kind in unresolved:continue
        values=dict(p=property_id,n=data[key],a=data['account_number'])
        if meters[kind]:
            values['id']=meters[kind]['id']
            if data[key]!=meters[kind]['meter_number']:
                db.session.execute(text('UPDATE bil_meter SET meter_number=:n WHERE id=:id AND property_id=:p'),values)
            # Keep missing historical links missing; only carry an existing link through a number correction.
            if account and data['account_number']!=account['account_number'] and str(meters[kind].get('municipal_bill_number') or '').strip():
                db.session.execute(text('UPDATE bil_meter SET municipal_bill_number=:a WHERE id=:id AND property_id=:p'),values)
        else:
            values['u']='Water' if kind=='water' else 'Electrical'
            identifier=db.session.execute(text("INSERT INTO bil_meter(property_id,meter_number,utility_type,municipal_bill_number,status) VALUES(:p,:n,:u,:a,'active') RETURNING id"),values).scalar()
            meters[kind]=dict(id=identifier)
            created_meter_ids.append(identifier)
    for kind in ('water','electricity'):
        key=kind+'_municipal_reference'
        meter=meters[kind]
        if kind not in unresolved and meter and key in form and (data[key] or meter.get('municipal_reference')):
            if not any(c['name']=='municipal_reference' for c in inspect(db.session.connection()).get_columns('bil_meter')):
                abort(503,description='Municipal Reference requires migration pm_meter_reference_001. No changes were saved.')
            db.session.execute(text('UPDATE bil_meter SET municipal_reference=:ref WHERE id=:id AND property_id=:p'),
                               dict(ref=data[key] or None,id=meter['id'],p=property_id))
    values=dict(p=property_id,n=data['account_number'],o=owner_id,w=meters['water']['id'] if meters['water'] else None,e=meters['electricity']['id'] if meters['electricity'] else None,wn=data['water_number'] or None,en=data['electricity_number'] or None)
    if account:
        # Resolving a missing pointer for this edit must not silently repair saved associations.
        for kind,pointer,field,pk,nk in [('water','water_meter_id','muni_water_meter_no','w','wn'),('electricity','elec_meter_id','muni_elec_meter_no','e','en')]:
            if kind not in new_meters:
                values[pk]=account[pointer]
                if not meters[kind] or data[kind+'_number']==meters[kind]['meter_number']:values[nk]=account[field]
        values['id']=account_id
        db.session.execute(text('UPDATE bil_muni_account SET account_number=:n,owner_id=:o,water_meter_id=:w,elec_meter_id=:e,muni_water_meter_no=:wn,muni_elec_meter_no=:en WHERE id=:id AND property_id=:p'),values)
    else:
        account_id=db.session.execute(text('INSERT INTO bil_muni_account(property_id,account_number,owner_id,water_meter_id,elec_meter_id,muni_water_meter_no,muni_elec_meter_no,is_bulk_account) VALUES(:p,:n,:o,:w,:e,:wn,:en,false) RETURNING id'),values).scalar()
    for kind,before in corrections:
        after=db.session.execute(text('SELECT * FROM bil_meter WHERE id=:id AND property_id=:p'),dict(id=before['id'],p=property_id)).mappings().one()
        audit(property_id,'meter_correction',before['id'],dict(before,account_id=account_id),dict(after,account_id=account_id,identifier_updated_in_place=True))
    if created_meter_ids:
        from .utilities_tokens import charge_meter_registration
        charge_meter_registration(property_id,created_meter_ids,existing_meters_before)
    return account_id

def page(property_id):
    property_scope(property_id)
    prop=db.session.execute(text('SELECT id,name,address FROM bil_property WHERE id=:p'),dict(p=property_id)).mappings().one()
    month=request.values.get('billing_month') or datetime.now().strftime('%Y-%m')
    if not re.fullmatch(r'\d{4}-(0[1-9]|1[0-2])',month):month=datetime.now().strftime('%Y-%m')
    error=None;status=200;values={k:'' for k in FIELDS};version='';account_id=None;established={'water':False,'electricity':False};current_readings={}
    if request.method=='POST':
        values={k:request.form.get(k,'') for k in FIELDS};version=request.form.get('version','');account_id=request.form.get('account_id')
        try:
            action=request.form.get('save_action','finish')
            if action not in ('add_another','finish'):abort(400,description='Choose a valid save action.')
            save(property_id,request.form);db.session.commit()
            flash('Municipal account saved.','success')
            return redirect(url_for('billing_bp.municipal_accounts',property_id=property_id,billing_month=month,**({'view':'list'} if action=='finish' else {})))
        except HTTPException as exc:
            db.session.rollback();error=exc.description;status=exc.code
        except IntegrityError as exc:
            db.session.rollback()
            constraint=getattr(getattr(exc.orig,'diag',None),'constraint_name',None)
            if getattr(exc.orig,'pgcode',None)=='23505' and constraint in ('bil_muni_account_account_number_key','uq_pm_muni_manager_account'):
                error=('This account number conflicts with the legacy global database rule. The approved manager-scoped municipal account migration is required before this independent account can be saved.'
                       if constraint=='bil_muni_account_account_number_key' else
                       'This municipal account number already exists for your property manager records. Open the saved account to edit it.')
                status=409
            else:
                current_app.logger.exception('Municipal account database constraint blocked saving')
                error='The account could not be saved. No changes were committed.';status=503
        except Exception:
            db.session.rollback();current_app.logger.exception('Independent municipal account save failed')
            error='The account could not be saved because of a database constraint or storage error. No changes were committed; check the server log for the exact constraint.';status=503
    accounts=account_rows(property_id);display=[]
    for account in accounts:
        meters,issues=meters_for(account)
        item=dict(account);item['issues']=issues
        for kind in ('water','electricity'):
            item[kind+'_municipal_reference']=(meters[kind].get('municipal_reference') or '') if meters[kind] else ''
            recorded=opening(meters[kind]);item[kind+'_opening_reading']=str(recorded['reading_value']) if recorded else ''
            item[kind+'_opening_date']=recorded['reading_date'].isoformat() if recorded else ''
            recent=latest(meters[kind]);item[kind+'_latest_reading']=str(recent['reading_value']) if recent else '';item[kind+'_latest_date']=recent['reading_date'].isoformat() if recent else ''
            if str(account_id)==str(account['id']):established[kind]=bool(recorded)
        item['water_number']=meters['water']['meter_number'] if meters['water'] else account['muni_water_meter_no'] or ''
        item['electricity_number']=meters['electricity']['meter_number'] if meters['electricity'] else account['muni_elec_meter_no'] or ''
        display.append(item)
    if request.method=='GET' and request.args.get('edit'):
        try:account_id=int(request.args['edit'])
        except ValueError:abort(400)
        account=next((a for a in accounts if a['id']==account_id),None)
        if not account:abort(404)
        meters,issues=meters_for(account);item=next(a for a in display if a['id']==account_id)
        values={k:item.get(k) or '' for k in FIELDS};version=token(account,meters)
        established={kind:bool(opening(meters[kind])) for kind in ('water','electricity')}
        current_readings={kind:reading_detail(latest(meters[kind])) for kind in ('water','electricity')}
        if issues:error=' '.join(issues)
    pricing_impact = None
    try:
        from .pm_pricing import utilities_activation_impact
        uid = getattr(current_user, 'id', None)
        if uid is not None:
            with db.session.begin_nested():
                pricing_impact = utilities_activation_impact(int(uid), property_id, session=db.session)
    except Exception:
        current_app.logger.debug('Could not compute utilities_activation_impact for property %s', property_id, exc_info=True)
        pricing_impact = None
    return render_template('program_billing/municipal_accounts.html',property=prop,accounts=display,owners=registered_owners(property_id),values=values,version=version,account_id=account_id,error=error,utility_month=month,current_readings=current_readings,established=established,pricing_impact=pricing_impact,today=datetime.now(ZoneInfo('Africa/Johannesburg')).date().isoformat(),show_form=request.method=='POST' or bool(account_id) or request.args.get('view')!='list'),status
