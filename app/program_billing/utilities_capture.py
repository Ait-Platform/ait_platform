"""Property-scoped readings, reconciliation and municipal payment capture."""
import json,hashlib,re,uuid
from datetime import date,datetime
from decimal import Decimal,InvalidOperation,ROUND_HALF_UP
from zoneinfo import ZoneInfo
from flask import abort,request,render_template,redirect,url_for,flash,current_app,get_flashed_messages,g
from flask_login import current_user
from sqlalchemy import text,inspect
from werkzeug.exceptions import HTTPException
from itsdangerous import URLSafeTimedSerializer,BadData
from app.extensions import db
from .metsoa_setup_safety import property_scope

PAYMENT_REFERENCE_SEQUENCE='bil_mar_payment_reference_seq'

def fingerprint(row):return hashlib.sha256(json.dumps(dict(row),sort_keys=True,default=str).encode()).hexdigest()
def day(value):
    try:
        if not isinstance(value,str) or not re.fullmatch(r'\d{4}-\d{2}-\d{2}',value):raise ValueError()
        parsed=date.fromisoformat(value)
        if parsed.year<1900:raise ValueError()
        return parsed
    except (ValueError,TypeError):abort(400,description='Enter a valid date from 1900 onward.')
def amount(value,currency=False):
    try:
        value=Decimal(str(value))
        if not value.is_finite() or abs(value)>Decimal('999999999999.99') or (not currency and value<0):raise ValueError()
        if currency and value!=value.quantize(Decimal('.01')):raise ValueError()
        return value
    except (InvalidOperation,ValueError,TypeError):abort(400,description='Enter a finite amount'+(' with at most two decimal places.' if currency else ' that is not negative.'))
def available(table,columns):
    catalog=inspect(db.session.connection())
    return catalog.has_table(table) and set(columns)<={c['name'] for c in catalog.get_columns(table)}
def schema_ready():
    return available('bil_municipal_statement',['id','account_id','period','statement_date','arrears','balance','due','due_date','version']) and available('bil_utilities_capture_audit',['id','property_id','kind','record_id','actor_id','before_data','after_data'])
def reading_ready():
    return available('bil_meter',['id','property_id','meter_number','utility_type']) and available('bil_meter_reading',['id','meter_id','reading_date','reading_value']) and available('bil_utilities_capture_audit',['id','property_id','kind','record_id','actor_id','before_data','after_data'])

def ready(label='Metro Reconciliation'):
    if not (reading_ready() if label=='Meter Readings' else schema_ready()):abort(503,description=label+' is temporarily unavailable. Please contact the administrator.')
def audit(p,kind,record,before,after):
    db.session.execute(text('INSERT INTO bil_utilities_capture_audit(property_id,kind,record_id,actor_id,before_data,after_data) VALUES(:p,:k,:r,:u,CAST(:b AS json),CAST(:a AS json))'),dict(p=p,k=kind,r=record,u=current_user.id,b=json.dumps(dict(before),default=str) if before else None,a=json.dumps(dict(after),default=str)))
def meters(p):
    return [dict(r) for r in db.session.execute(text('SELECT id,meter_number,utility_type FROM bil_meter WHERE property_id=:p ORDER BY meter_number,id'),dict(p=p)).mappings()]
def readings(p):
    return [dict(r) for r in db.session.execute(text('SELECT r.*,m.meter_number,m.utility_type FROM bil_meter_reading r JOIN bil_meter m ON m.id=r.meter_id WHERE m.property_id=:p ORDER BY r.reading_date DESC,r.id DESC'),dict(p=p)).mappings()]
class ReadingConfirmationRequired(Exception):
    def __init__(self,rows,token,mode='',target=None):self.rows=rows;self.token=token;self.mode=mode;self.target=target

class ReadingCaptureCancelled(Exception):pass


def confirm_additional_reading(p,meter_id,new_date,value,form):
    start=new_date.replace(day=1)
    end=date(start.year+start.month//12,start.month%12+1,1)
    rows=[dict(r) for r in db.session.execute(text("""SELECT r.id,r.reading_date,r.reading_value
        FROM bil_meter_reading r JOIN bil_meter m ON m.id=r.meter_id
        WHERE m.property_id=:p AND r.meter_id=:m AND r.reading_date>=:start AND r.reading_date<:end
        ORDER BY r.reading_date,r.id"""),dict(p=p,m=meter_id,start=start,end=end)).mappings()]
    requested=form.get('reading_duplicate_action','')
    if not rows:
        if requested in ('replace','confirm','review_replace','review_additional'):abort(409,description='The selected reading or month changed. Review the entered reading before saving.')
        return '',None
    mode='replace' if requested in ('review_replace','replace') else ('additional' if requested in ('review_additional','confirm') else '')
    try:target_id=int(form.get('reading_replace_id') or rows[-1]['id'])
    except (ValueError,TypeError):abort(400,description='Select a displayed reading to replace.')
    target=next((r for r in rows if r['id']==target_id),None)
    if not target:mode='';target=rows[-1];target_id=target['id']
    payload=dict(property_id=p,meter_id=meter_id,reading_date=new_date.isoformat(),reading_value=str(value),actor_id=current_user.id,existing=fingerprint(dict(rows=rows)),mode=mode,target_id=target_id if mode=='replace' else None)
    serializer=URLSafeTimedSerializer(current_app.secret_key,salt='pm-additional-meter-reading')
    if requested in ('replace','confirm'):
        try:
            if mode and serializer.loads(form.get('reading_duplicate_token',''),max_age=900)==payload:return mode,target
        except BadData:pass
    raise ReadingConfirmationRequired(rows,serializer.dumps(payload),mode,target_id)


def save_reading(p,form):
    property_scope(p,lock=True);ready('Meter Readings')
    g.reading_save_warnings=[]
    try:meter_id=int(form.get('meter_id',''));record_id=int(form['record_id']) if form.get('record_id') else None
    except ValueError:abort(400,description='Select a valid meter or reading.')
    meter=db.session.execute(text('SELECT * FROM bil_meter WHERE id=:m AND property_id=:p FOR UPDATE'),dict(m=meter_id,p=p)).mappings().first()
    if not meter:abort(403)
    new_date=day(form.get('reading_date'));value=amount(form.get('reading_value'))
    if new_date>datetime.now(ZoneInfo('Africa/Johannesburg')).date():abort(400,description='Reading date cannot be in the future.')
    original=None
    if record_id:
        original=db.session.execute(text('SELECT * FROM bil_meter_reading WHERE id=:r AND meter_id=:m FOR UPDATE'),dict(r=record_id,m=meter_id)).mappings().first()
        if not original:abort(404)
        if form.get('version')!=fingerprint(original):abort(409,description='Reading changed. Reopen Edit; entered values are preserved below.')
        if original['reading_date']==new_date and Decimal(str(original['reading_value']))==value:return record_id
    mode,target=confirm_additional_reading(p,meter_id,new_date,value,form) if not record_id else ('',None)
    if mode=='replace':
        original=db.session.execute(text('SELECT * FROM bil_meter_reading WHERE id=:r AND meter_id=:m FOR UPDATE'),dict(r=target['id'],m=meter_id)).mappings().one()
        record_id=original['id']
    additional=mode=='additional'
    before_rows=[dict(r) for r in db.session.execute(text('SELECT id,reading_date,reading_value FROM bil_meter_reading WHERE meter_id=:m ORDER BY reading_date,id'),dict(m=meter_id)).mappings()]
    proposed=[r for r in before_rows if r['id']!=record_id]+[dict(id=record_id or -1,reading_date=new_date,reading_value=value)]
    from .municipal_metsoa import month_context,reading_pair_from_rows
    from .reading_consumption import refresh
    periods={new_date.strftime('%Y-%m')}
    if original:periods.add(original['reading_date'].strftime('%Y-%m'))
    for period in list(periods):
        _,start,end=month_context(period)
        periods.add(date(start.year+start.month//12,start.month%12+1,1).strftime('%Y-%m'))
    warnings=[];review_periods=[]
    if original and value<Decimal(str(original['reading_value'])):
        warnings.append('The corrected reading is lower than the previously saved value.')
    preceding=max((r for r in before_rows if r['id']!=record_id and r['reading_date']<=new_date),key=lambda r:(r['reading_date'],r['id']),default=None)
    if preceding:
        prior=Decimal(str(preceding['reading_value']))
        if prior.is_finite() and value<prior:warnings.append('This reading is lower than the preceding recorded reading.')
        elif prior.is_finite() and value==prior:warnings.append('This reading is equal to the preceding recorded reading.')
    for period in sorted(periods):
        _,start,end=month_context(period);pair=reading_pair_from_rows(meter,start,end,proposed)
        if pair['error'] and pair['error'].startswith('Readings decrease'):review_periods.append(period)
    if review_periods:warnings.append('Monthly consumption is unavailable for '+', '.join(review_periods)+'. Review the surrounding saved readings.')
    data=dict(m=meter_id,d=new_date,v=value,r=record_id)
    if original:db.session.execute(text('UPDATE bil_meter_reading SET reading_date=:d,reading_value=:v WHERE id=:r'),data)
    else:record_id=db.session.execute(text('INSERT INTO bil_meter_reading(meter_id,reading_date,reading_value) VALUES(:m,:d,:v) RETURNING id'),data).scalar()
    after_rows=[dict(r) for r in db.session.execute(text('SELECT id,reading_date,reading_value FROM bil_meter_reading WHERE meter_id=:m ORDER BY reading_date,id'),dict(m=meter_id)).mappings()]
    for consumption_id,before,after in refresh(db.session,meter,before_rows,after_rows,periods):audit(p,'reading_consumption',consumption_id,before,after)
    recorded=dict(meter_id=meter_id,reading_date=new_date,reading_value=str(value))
    if additional:recorded['additional_reading_confirmed']=True
    if mode=='replace':recorded['replacement_confirmed']=True
    audit(p,'reading',record_id,original,recorded)
    g.reading_save_warnings=warnings
    return record_id

class ReadingDeleteConfirmation(Exception):
    def __init__(self,reading,token):self.reading=reading;self.token=token


def delete_reading(p,form):
    property_scope(p,lock=True);ready('Meter Readings')
    try:meter_id=int(form.get('meter_id',''));record_id=int(form.get('record_id',''))
    except (ValueError,TypeError):abort(400,description='Reopen Edit before deleting a reading.')
    meter=db.session.execute(text('SELECT * FROM bil_meter WHERE id=:m AND property_id=:p FOR UPDATE'),dict(m=meter_id,p=p)).mappings().first()
    if not meter:abort(403)
    original=db.session.execute(text('SELECT * FROM bil_meter_reading WHERE id=:r AND meter_id=:m FOR UPDATE'),dict(r=record_id,m=meter_id)).mappings().first()
    if not original:abort(404,description='This reading is no longer available.')
    if form.get('version')!=fingerprint(original):abort(409,description='Reading changed. Reopen Edit before deleting it.')
    serializer=URLSafeTimedSerializer(current_app.secret_key,salt='pm-delete-meter-reading')
    payload=dict(property_id=p,meter_id=meter_id,record_id=record_id,actor_id=current_user.id,version=fingerprint(original))
    confirmed=False
    if form.get('action')=='confirm_delete_reading':
        try:confirmed=serializer.loads(form.get('reading_delete_token',''),max_age=900)==payload
        except BadData:pass
    if not confirmed:raise ReadingDeleteConfirmation(dict(original,meter_number=meter['meter_number']),serializer.dumps(payload))
    before=[dict(r) for r in db.session.execute(text('SELECT id,reading_date,reading_value FROM bil_meter_reading WHERE meter_id=:m ORDER BY reading_date,id'),dict(m=meter_id)).mappings()]
    db.session.execute(text('DELETE FROM bil_meter_reading WHERE id=:r AND meter_id=:m'),dict(r=record_id,m=meter_id))
    after=[r for r in before if r['id']!=record_id]
    start=original['reading_date'].replace(day=1)
    periods={start.strftime('%Y-%m'),date(start.year+start.month//12,start.month%12+1,1).strftime('%Y-%m')}
    from .reading_consumption import refresh
    for consumption_id,old,new in refresh(db.session,meter,before,after,periods):audit(p,'reading_consumption',consumption_id,old,new)
    audit(p,'reading',record_id,original,dict(deleted=True,meter_id=meter_id,meter_number=meter['meter_number'],reading_date=original['reading_date'],reading_value=str(original['reading_value'])))


def paid(account,period):
    if not available('bil_muni_payment',['account_id','month','amount']):return None
    # Only explicit municipal account/period allocations qualify. Never tenant/property totals.
    return db.session.execute(text('SELECT COALESCE(SUM(CAST(amount AS numeric(18,2))),0) FROM bil_muni_payment WHERE account_id=:a AND month=:p'),dict(a=account,p=period)).scalar()
def payment_ready():
    return schema_ready() and available('bil_muni_payment',['id','account_id','month','payment_date','amount','reference']) and db.session.execute(text('SELECT to_regclass(:seq)'),dict(seq=PAYMENT_REFERENCE_SEQUENCE)).scalar() is not None


def record_payment(p,form):
    property_scope(p)
    if not payment_ready():abort(503,description='Municipal payment capture is temporarily unavailable. No changes were saved.')
    try:
        statement_id=int(form.get('statement_id',''))
        key=str(uuid.UUID(form.get('request_key','')))
        if statement_id<=0:raise ValueError()
    except (TypeError,ValueError,AttributeError):abort(400,description='Reopen Record Payment before saving.')
    payment_date=day(form.get('payment_date'))
    if payment_date>datetime.now(ZoneInfo('Africa/Johannesburg')).date():abort(400,description='Payment date cannot be in the future.')
    raw=str(form.get('payment_amount') or '')
    if not re.fullmatch(r'[0-9]+(?:\.[0-9]{1,2})?',raw):abort(400,description='Amount Paid must be a positive rand amount with at most two decimal places.')
    value=amount(raw,True)
    if value<=0:abort(400,description='Amount Paid must be greater than zero.')
    if db.session.execute(text('SHOW transaction_isolation')).scalar()!='read committed':
        abort(503,description='Municipal payment capture requires READ COMMITTED isolation.')
    db.session.execute(text("SET LOCAL lock_timeout = '5s'"))
    property_scope(p,lock=True)
    # The target record is the authority for both account and allocation period.
    statement=db.session.execute(text('''SELECT s.*,a.property_id,a.account_number FROM bil_municipal_statement s
        JOIN bil_muni_account a ON a.id=s.account_id
        WHERE s.id=:id AND a.property_id=:p FOR UPDATE OF s,a'''),dict(id=statement_id,p=p)).mappings().first()
    if not statement:abort(404)
    if form.get('account_id') and str(statement['account_id'])!=str(form['account_id']):
        abort(403,description='This payment must use the reconciliation record municipal account.')
    canonical=dict(statement_id=statement_id,account_id=statement['account_id'],period=statement['period'],
                   payment_date=payment_date.isoformat(),amount=str(value.quantize(Decimal('.01'))))
    digest=hashlib.sha256(json.dumps(canonical,sort_keys=True).encode()).hexdigest()
    db.session.execute(text('SELECT pg_advisory_xact_lock(hashtextextended(:key,0))'),dict(key='pm-reconciliation-payment:'+key))
    receipt=db.session.execute(text('''SELECT * FROM bil_utilities_capture_audit
        WHERE kind='municipal_payment' AND after_data->>'request_key'=:key ORDER BY id LIMIT 1'''),dict(key=key)).mappings().first()
    if receipt:
        # Retain replay compatibility with historical receipts which hashed an entered/account reference.
        legacy_digest=hashlib.sha256(json.dumps(dict(canonical,reference=receipt['after_data'].get('reference')),sort_keys=True).encode()).hexdigest()
        if receipt['property_id']!=p or receipt['actor_id']!=current_user.id or receipt['after_data'].get('payload_hash') not in (digest,legacy_digest):
            abort(409,description='This payment submission was already used with different information. Reopen Record Payment.')
        return receipt['record_id'],statement['account_id']
    # PostgreSQL nextval is atomic across sessions and never reuses a rolled-back allocation.
    # Skip any historical reference which already happens to use this padded numeric form.
    while True:
        number=db.session.execute(text('SELECT nextval(:seq)'),dict(seq=PAYMENT_REFERENCE_SEQUENCE)).scalar_one()
        reference=format(number,'03d')
        if not db.session.execute(text('SELECT 1 FROM bil_muni_payment WHERE reference=:ref LIMIT 1'),dict(ref=reference)).first():break
    before_paid=paid(statement['account_id'],statement['period'])
    payment_id=db.session.execute(text('''INSERT INTO bil_muni_payment(account_id,month,payment_date,amount,reference)
        VALUES(:a,:period,:d,:v,:ref) RETURNING id'''),
        dict(a=statement['account_id'],period=statement['period'],d=payment_date,v=value,ref=reference)).scalar_one()
    audit(p,'municipal_payment',payment_id,dict(paid=str(before_paid)),
          dict(canonical,reference=reference,payment_id=payment_id,request_key=key,payload_hash=digest,paid=str(before_paid+value)))
    return payment_id,statement['account_id']


def statements(p):
    if not available('bil_municipal_statement',['id','account_id','period','statement_date','arrears','balance','due','due_date','version']):return []
    rows=[dict(r) for r in db.session.execute(text('SELECT s.*,a.account_number FROM bil_municipal_statement s JOIN bil_muni_account a ON a.id=s.account_id WHERE a.property_id=:p ORDER BY s.statement_date DESC,s.id DESC'),dict(p=p)).mappings()]
    for row in rows:row['paid']=paid(row['account_id'],row['period'])
    return rows


def statement_month_options(rows):
    """Saved billing periods only; viewing never changes financial records."""
    months=sorted({str(row['period']) for row in rows if re.fullmatch(r'(?:19|[2-9]\d)\d{2}-(?:0[1-9]|1[0-2])',str(row.get('period') or ''))},reverse=True)
    return [dict(month=value,label=date.fromisoformat(value+'-01').strftime('%B %Y')) for value in months]


def select_statements(rows,account='',month=''):
    options=statement_month_options(rows)
    if month and month not in {item['month'] for item in options}:abort(400,description='Select a saved billing month or All Months.')
    return [row for row in rows if (not account or str(row['account_id'])==str(account)) and (not month or str(row['period'])==month)]


def save_statement(p,form):
    property_scope(p,lock=True);ready()
    try:account_id=int(form.get('account_id',''));record_id=int(form['record_id']) if form.get('record_id') else None
    except ValueError:abort(400,description='Select a valid account or statement.')
    account=db.session.execute(text('SELECT id,account_number FROM bil_muni_account WHERE id=:a AND property_id=:p FOR UPDATE'),dict(a=account_id,p=p)).mappings().first()
    if not account:abort(403)
    statement_date=day(form.get('statement_date'));due_date=day(form.get('due_date'))
    if due_date<statement_date:abort(400,description='Due date cannot precede the statement date.')
    values=dict(a=account_id,d=statement_date,period=statement_date.strftime('%Y-%m'),due_date=due_date,r=record_id,**{k:amount(form.get(k),True) for k in ('arrears','balance','due')})
    old=None
    if record_id:
        old=db.session.execute(text('SELECT * FROM bil_municipal_statement WHERE id=:r AND account_id=:a FOR UPDATE'),values).mappings().first()
        if not old:abort(404)
        if str(old['version'])!=form.get('version'):abort(409,description='Statement changed. Reopen Edit; entered values are preserved below.')
    duplicate=db.session.execute(text('SELECT * FROM bil_municipal_statement WHERE account_id=:a AND period=:period AND (:r IS NULL OR id<>:r)'),values).mappings().first()
    if duplicate:
        if not record_id and all(duplicate[k]==values[k] for k in ('arrears','balance','due','due_date')) and duplicate['statement_date']==statement_date:return duplicate['id']
        abort(409,description='A statement already exists for this account and billing month. Use Edit.')
    existing_statements_before=0
    if not old:
        existing_statements_before=db.session.execute(
            text('SELECT count(*) FROM bil_municipal_statement s JOIN bil_muni_account a ON a.id=s.account_id WHERE a.property_id=:p AND s.period=:period'),
            dict(p=p,period=values['period']),
        ).scalar() or 0
    if old:db.session.execute(text('UPDATE bil_municipal_statement SET statement_date=:d,period=:period,arrears=:arrears,balance=:balance,due=:due,due_date=:due_date,version=version+1 WHERE id=:r'),values)
    else:record_id=db.session.execute(text('INSERT INTO bil_municipal_statement(account_id,period,statement_date,arrears,balance,due,due_date) VALUES(:a,:period,:d,:arrears,:balance,:due,:due_date) RETURNING id'),values).scalar()
    audit(p,'statement',record_id,old,values)
    if not old:
        from .utilities_tokens import charge_municipal_reconciliation
        charge_municipal_reconciliation(p,record_id,account_id,account['account_number'],values['period'],existing_statements_before)
    return record_id


def bulk_consumption_review(p,period):
    """Read-only owner review using METSOA's existing confirmed-link arithmetic."""
    property_scope(p)
    if not reading_ready() or not available('bil_meter',['parent_meter_id']):return []
    from .municipal_metsoa import month_context,reading_pair_from_rows,bulk_consumption
    from .bulk_meter_linking import confirmed_meters
    _,start,end=month_context(period)
    selected=[dict(r) for r in db.session.execute(text('SELECT id,meter_number,utility_type,parent_meter_id FROM bil_meter WHERE property_id=:p'),dict(p=p)).mappings()]
    selected=confirmed_meters(p,selected,session=db.session)
    readings_by_meter={m['id']:[] for m in selected}
    for row in db.session.execute(text('SELECT r.id,r.meter_id,r.reading_date,r.reading_value FROM bil_meter_reading r JOIN bil_meter m ON m.id=r.meter_id WHERE m.property_id=:p AND r.reading_date<=:end'),dict(p=p,end=end)).mappings():
        readings_by_meter[row['meter_id']].append(row)
    pairs={m['id']:reading_pair_from_rows(m,start,end,readings_by_meter[m['id']]) for m in selected}
    issues=[];notes=[]
    for meter in selected:
        if not any(c.get('parent_meter_id')==meter['id'] for c in selected):continue
        if pairs[meter['id']]['error']:issues.append(meter['meter_number']+': '+pairs[meter['id']]['error'])
        else:bulk_consumption(meter,selected,pairs,issues,notes)
    return notes+issues

def _format_reading_number(value):
    parsed=Decimal(str(value))
    if not parsed.is_finite():return str(value)
    formatted=format(parsed,'f')
    if '.' in formatted:formatted=formatted.rstrip('0').rstrip('.')
    return formatted or '0'

def whole_meter_reading(value):
    """Presentation only: never feed rounded readings into capture/history calculations."""
    try:
        parsed=Decimal(str(value))
        return format(parsed.quantize(Decimal('1'),rounding=ROUND_HALF_UP),'f') if parsed.is_finite() else str(value)
    except (InvalidOperation,ValueError,TypeError):return str(value)


def _meter_unit(utility_type):
    return 'kL' if str(utility_type or '').lower()=='water' else 'kWh'

def build_reading_history(rows):
    history={}
    for row in sorted(rows,key=lambda r:(r['reading_date'],r['id'])):
        try:
            parsed=Decimal(str(row.get('reading_value')))
            if not parsed.is_finite():continue
        except (InvalidOperation,ValueError,TypeError):continue
        when=row['reading_date'].isoformat() if hasattr(row['reading_date'],'isoformat') else str(row['reading_date'])
        history.setdefault(str(row['meter_id']),[]).append(dict(id=row['id'],date=when,value=_format_reading_number(parsed)))
    return history

def build_reading_preview(meter_list,rows,values,edit_id=None):
    preview=dict(previous_date='',previous_display='',current_display='',consumption_display='',warning='')
    raw_meter_id=values.get('meter_id')
    meter=next((m for m in meter_list if str(m['id'])==str(raw_meter_id)),None) if raw_meter_id not in (None,'') else None
    unit=_meter_unit(meter['utility_type']) if meter else ''
    exclude_id=None
    if edit_id not in (None,''):
        try:exclude_id=int(edit_id)
        except (ValueError,TypeError):exclude_id=None
    target_date=None
    raw_date=values.get('reading_date')
    if raw_date:
        try:target_date=raw_date if isinstance(raw_date,date) else date.fromisoformat(str(raw_date))
        except (ValueError,TypeError):target_date=None
    previous=None
    if meter:
        candidates=[r for r in rows if r['meter_id']==meter['id'] and (exclude_id is None or r['id']!=exclude_id) and (target_date is None or r['reading_date']<=target_date)]
        if candidates:previous=max(candidates,key=lambda r:(r['reading_date'],r['id']))
    prev_val=None
    if previous:
        try:
            candidate_val=Decimal(str(previous['reading_value']))
            if candidate_val.is_finite():
                prev_val=candidate_val
                preview['previous_date']=previous['reading_date'].isoformat() if hasattr(previous['reading_date'],'isoformat') else str(previous['reading_date'])
                preview['previous_display']=f"{whole_meter_reading(prev_val)} {unit}"
        except (InvalidOperation,ValueError,TypeError):prev_val=None
    raw_curr=values.get('reading_value')
    curr_val=None
    if raw_curr not in (None,''):
        try:
            candidate_curr=Decimal(str(raw_curr).strip())
            if candidate_curr.is_finite() and candidate_curr>=0:
                curr_val=candidate_curr
                preview['current_display']=f"{whole_meter_reading(curr_val)} {unit}" if unit else whole_meter_reading(curr_val)
        except (InvalidOperation,ValueError,TypeError):curr_val=None
    if prev_val is not None and curr_val is not None:
        consumption=curr_val-prev_val
        preview['consumption_display']=f"{_format_reading_number(consumption)} {unit}"
        if curr_val<prev_val:
            preview['warning']=f"Warning: Current reading ({whole_meter_reading(curr_val)} {unit}) is lower than the previous reading ({whole_meter_reading(prev_val)} {unit}). Please verify before saving."
        elif curr_val==prev_val:
            preview['warning']=f"Warning: Current reading ({whole_meter_reading(curr_val)} {unit}) is equal to the previous reading ({whole_meter_reading(prev_val)} {unit}). Please verify before saving."
    return preview

def reading_month_register(property_id,rows,current_month):
    """Property-wide distinct meter completeness, independent of the display filter."""
    registry=[dict(row) for row in db.session.execute(text("""SELECT m.id,m.meter_number,
        to_jsonb(m)->>'status' AS status,to_jsonb(m)->>'date_stolen' AS date_stolen,
        to_jsonb(m)->>'date_replaced' AS date_replaced,
        to_jsonb(m)->>'replacement_for_meter_id' AS replacement_for_meter_id
        FROM bil_meter m WHERE m.property_id=:p ORDER BY m.meter_number,m.id"""),dict(p=property_id)).mappings()]
    def ended(meter):
        return min((date.fromisoformat(meter[key]) for key in ('date_stolen','date_replaced') if meter.get(key)),default=None)
    by_id={str(meter['id']):meter for meter in registry}
    observed={row['reading_date'].strftime('%Y-%m') for row in rows}|{current_month}
    first=date.fromisoformat(min(observed)+'-01');last=date.fromisoformat(max(observed)+'-01')
    months=[];cursor=first
    while cursor<=last:
        months.append(cursor.strftime('%Y-%m'))
        cursor=date(cursor.year+1,1,1) if cursor.month==12 else date(cursor.year,cursor.month+1,1)
    months.reverse()
    captured_by_month={}
    for row in rows:captured_by_month.setdefault(row['reading_date'].strftime('%Y-%m'),set()).add(row['meter_id'])
    summaries=[]
    for month in months:
        start=date.fromisoformat(month+'-01')
        following=date(start.year+1,1,1) if start.month==12 else date(start.year,start.month+1,1)
        applicable=[]
        for meter in registry:
            finish=ended(meter)
            if finish is not None and finish<start:continue
            if finish is None and (meter.get('status') or 'active').strip().lower()!='active':continue
            predecessor=by_id.get(str(meter.get('replacement_for_meter_id')))
            began=ended(predecessor) if predecessor else None
            if began is not None and began>=following:continue
            applicable.append(meter)
        expected={meter['id'] for meter in applicable}
        captured=captured_by_month.get(month,set())&expected
        summaries.append(dict(month=month,label=start.strftime('%B %Y'),captured=len(captured),total=len(expected),
            missing=[meter['meter_number'] for meter in applicable if meter['id'] not in captured]))
    selected=request.values.get('reading_month','')
    if selected and selected not in months:abort(400,description='Select an available reading month or All Months.')
    return dict(reading_months=summaries,reading_selected_month=selected)


def page(p,kind):
    property_scope(p)
    from .municipal_metsoa import month_context
    utility_month,period_start,period_end=month_context(request.values.get('billing_month'))
    prop=db.session.execute(text('SELECT id,name,address FROM bil_property WHERE id=:p'),dict(p=p)).mappings().one()
    error=None;status=200;values={};edit_id=request.args.get('edit');version=''
    reading_duplicates=[];reading_duplicate_token='';reading_duplicate_mode='';reading_replace_id=None;reading_delete=None;reading_delete_token=''
    payment_statement_id=request.args.get('payment') if kind=='statements' else None
    if request.method=='POST':
        values=request.form.to_dict();edit_id=values.get('record_id')
        if kind=='statements' and values.get('action')=='record_payment':payment_statement_id=values.get('statement_id')
        try:
            if kind=='readings' and values.get('action')=='cancel_delete_reading':raise ReadingCaptureCancelled()
            if kind=='readings' and values.get('action') in ('delete_reading','confirm_delete_reading'):
                delete_reading(p,values);db.session.commit()
                flash('Meter reading deleted.','success')
                return redirect(url_for('billing_bp.meter_readings',property_id=p,billing_month=utility_month,view_item=values.get('view_item',''),workspace='register'))
            if kind=='readings' and not edit_id and values.get('reading_duplicate_action')=='cancel':raise ReadingCaptureCancelled()
            if kind=='statements' and values.get('action')=='record_payment':
                _,account_id=record_payment(p,values);db.session.commit()
                flash('Municipal payment recorded. Existing payments and reconciliation amounts were preserved.','success')
                return redirect(url_for('billing_bp.metro_reconciliation',property_id=p,billing_month=utility_month,view_item=account_id,statement_month=values.get('statement_month','')))
            (save_reading if kind=='readings' else save_statement)(p,values);db.session.commit()
            flash('Meter reading saved.' if kind=='readings' else 'Municipal statement saved.','success')
            if kind=='readings':
                for warning in g.get('reading_save_warnings',[]):flash(warning,'reading_decrease')
            if kind=='readings' and not values.get('record_id'):
                return redirect(url_for('billing_bp.meter_readings',property_id=p,billing_month=utility_month,view_item=values.get('view_item',''),workspace='capture',reading_date=day(values.get('reading_date')).isoformat()))
            return redirect(url_for('billing_bp.meter_readings' if kind=='readings' else 'billing_bp.metro_reconciliation',property_id=p,billing_month=utility_month,view_item=values.get('view_item',''),statement_month=values.get('statement_month','') if kind=='statements' else None))
        except ReadingCaptureCancelled:db.session.rollback()
        except ReadingDeleteConfirmation as exc:
            db.session.rollback();reading_delete=exc.reading;reading_delete_token=exc.token
        except ReadingConfirmationRequired as exc:
            db.session.rollback();reading_duplicates=exc.rows;reading_duplicate_token=exc.token;reading_duplicate_mode=exc.mode;reading_replace_id=exc.target
        except HTTPException as exc:db.session.rollback();error=exc.description;status=exc.code
        except Exception:
            db.session.rollback();current_app.logger.exception('Utilities capture failed');error='Saving failed; no changes were committed. Check the server log.';status=503
    rows=readings(p) if kind=='readings' else statements(p)
    payment_target=None
    if kind=='statements' and payment_statement_id:
        try:payment_id=int(payment_statement_id)
        except (TypeError,ValueError):abort(400,description='Select a valid reconciliation record.')
        payment_target=next((r for r in rows if r['id']==payment_id),None)
        if not payment_target:abort(404)
    payment_history=[]
    if payment_target and available('bil_muni_payment',['id','account_id','month','payment_date','amount','reference']):
        payment_history=[dict(r) for r in db.session.execute(text('''SELECT id,payment_date,amount,reference
            FROM bil_muni_payment WHERE account_id=:account AND month=:period ORDER BY payment_date,id'''),
            dict(account=payment_target['account_id'],period=payment_target['period'])).mappings()]
    if request.method=='GET' and edit_id:
        try:row=next((r for r in rows if r['id']==int(edit_id)),None)
        except ValueError:abort(400)
        if not row:abort(404)
        values=dict(row)
        if kind=='readings':
            canonical={k:row[k] for k in ('id','meter_id','reading_date','reading_value')};version=fingerprint(canonical)
        else:version=str(row['version'])
    elif request.method=='POST':version=values.get('version','')
    if kind=='readings' and request.method=='GET' and not edit_id and request.args.get('workspace')=='capture' and request.args.get('reading_date'):
        values['reading_date']=day(request.args['reading_date']).isoformat()
    capture_ready=reading_ready() if kind=='readings' else schema_ready()
    if not capture_ready:error=error or ('Metro Reconciliation is temporarily unavailable. Please contact the administrator.' if kind=='statements' else 'Meter Readings is temporarily unavailable. Please contact the administrator.')
    accounts=[dict(r) for r in db.session.execute(text('SELECT id,account_number FROM bil_muni_account WHERE property_id=:p ORDER BY account_number,id'),dict(p=p)).mappings()]
    reading_period_summary=None
    if kind=='readings':
        counts=db.session.execute(text('''SELECT lower(m.utility_type) AS utility,count(*) AS total
            FROM bil_meter_reading r JOIN bil_meter m ON m.id=r.meter_id
            JOIN bil_property p ON p.id=m.property_id
            WHERE p.manager_id=:user AND r.reading_date BETWEEN :start AND :end
            GROUP BY lower(m.utility_type)'''),dict(user=current_user.id,start=period_start,end=period_end)).mappings()
        portfolio={r['utility']:r['total'] for r in counts}
        reading_period_summary=dict(property=sum(period_start<=r['reading_date']<=period_end for r in rows),
            electricity=portfolio.get('electricity',0)+portfolio.get('electrical',0),water=portfolio.get('water',0))
    meter_list=meters(p)
    presentation={}
    if kind=='statements':
        selected_month=request.values.get('statement_month','')
        select_statements(rows,request.values.get('view_item',''),selected_month)
        presentation=dict(statement_months=statement_month_options(rows),statement_selected_month=selected_month)
    if kind=='readings':
        messages=get_flashed_messages(with_categories=True)
        capture=not edit_id and request.args.get('workspace')=='capture'
        saved=capture and ('success','Meter reading saved.') in messages
        reading_warnings=[message for category,message in messages if category=='reading_decrease'] if capture else []
        remaining=[('warning' if category=='reading_decrease' else category,message) for category,message in messages if not (saved and (category,message)==('success','Meter reading saved.')) and not (capture and category=='reading_decrease')]
        def page_flashes(with_categories=False,category_filter=()):
            selected=[item for item in remaining if not category_filter or item[0] in category_filter]
            return selected if with_categories else [message for _,message in selected]
        presentation=dict(reading_month_register(p,rows,utility_month),reading_saved=saved,reading_warnings=reading_warnings,get_flashed_messages=page_flashes,reading_history_by_meter=build_reading_history(rows),reading_preview=build_reading_preview(meter_list,rows,values,edit_id=edit_id))
    return render_template('program_billing/utilities_capture.html',property=prop,kind=kind,whole_reading=whole_meter_reading,utility_month=utility_month,rows=rows,meters=meter_list,accounts=accounts,values=values,version=version,edit_id=edit_id,error=error,capture_ready=capture_ready,reading_delete=reading_delete,reading_delete_token=reading_delete_token,reading_duplicates=reading_duplicates,reading_duplicate_token=reading_duplicate_token,reading_duplicate_mode=reading_duplicate_mode,reading_replace_id=reading_replace_id,reading_period_summary=reading_period_summary,mar_bulk_notes=bulk_consumption_review(p,utility_month) if kind=='statements' else [],payment_target=payment_target,payment_history=payment_history,payment_capture_ready=payment_ready() if kind=='statements' else False,payment_request_key=values.get('request_key') or str(uuid.uuid4()),today=datetime.now(ZoneInfo('Africa/Johannesburg')).date().isoformat(),**presentation),status


def record_legacy_payment(p,account_id,period,form):
    """Append a legacy-form transaction; retries are identified by form identity."""
    property_scope(p,lock=True)
    if not payment_ready():abort(503,description='Municipal payment capture is temporarily unavailable. No changes were saved.')
    try:key=str(uuid.UUID(form.get('request_key','')))
    except (ValueError,TypeError,AttributeError):abort(400,description='Reopen the reconciliation form before saving.')
    when=day(form.get('date'))
    if when>datetime.now(ZoneInfo('Africa/Johannesburg')).date():abort(400,description='Payment date cannot be in the future.')
    raw=str(form.get('amount') or '')
    if not re.fullmatch(r'[0-9]+(?:\.[0-9]{1,2})?',raw):abort(400,description='Enter a positive payment with at most two decimals.')
    value=amount(raw,True)
    if value<=0:abort(400,description='Amount Paid must be greater than zero.')
    if not db.session.execute(text('SELECT 1 FROM bil_muni_account WHERE id=:a AND property_id=:p FOR UPDATE'),dict(a=account_id,p=p)).first():abort(404)
    payload=dict(account_id=account_id,period=period,payment_date=when.isoformat(),amount=str(value.quantize(Decimal('.01'))))
    digest=hashlib.sha256(json.dumps(payload,sort_keys=True).encode()).hexdigest()
    db.session.execute(text('SELECT pg_advisory_xact_lock(hashtextextended(:key,0))'),dict(key='pm-reconciliation-payment:'+key))
    old=db.session.execute(text("SELECT * FROM bil_utilities_capture_audit WHERE kind='municipal_payment' AND after_data->>'request_key'=:k ORDER BY id LIMIT 1"),dict(k=key)).mappings().first()
    if old:
        if old['property_id']!=p or old['actor_id']!=current_user.id or old['after_data'].get('payload_hash')!=digest:abort(409,description='This submission was already used with different details.')
        return old['record_id']
    while True:
        reference=format(db.session.execute(text('SELECT nextval(:seq)'),dict(seq=PAYMENT_REFERENCE_SEQUENCE)).scalar_one(),'03d')
        if not db.session.execute(text('SELECT 1 FROM bil_muni_payment WHERE reference=:r'),dict(r=reference)).first():break
    identifier=db.session.execute(text('INSERT INTO bil_muni_payment(account_id,month,payment_date,amount,reference) VALUES(:a,:m,:d,:v,:r) RETURNING id'),dict(a=account_id,m=period,d=when,v=value,r=reference)).scalar_one()
    audit(p,'municipal_payment',identifier,None,dict(payload,reference=reference,request_key=key,payload_hash=digest,source='legacy_reconciliation'))
    return identifier
