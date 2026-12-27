"""Municipal arrangement monitoring only; never posts or reprices financial records."""
import calendar,hashlib,json,re,uuid
from datetime import date,datetime,timedelta
from decimal import Decimal,InvalidOperation,ROUND_HALF_UP
from zoneinfo import ZoneInfo
from flask import abort,request,flash,redirect,url_for,current_app
from flask_login import current_user
from sqlalchemy import text
from sqlalchemy.exc import IntegrityError,SQLAlchemyError
from werkzeug.exceptions import HTTPException
from app.extensions import db
from .metsoa_setup_safety import property_scope

FREQUENCIES={'weekly':'Weekly','fortnightly':'Fortnightly','monthly':'Monthly','quarterly':'Quarterly'}
STATUSES={'active':'Active','on_hold':'On hold','cancelled':'Cancelled'}
SERVICE_TYPES=('Consolidated','Electricity','Water','Sewerage','Rates','Refuse','Other')
ARRANGEMENT_TYPES=('Standard Payment Arrangement','50% Debt Write-off','Other Conditional Debt Write-off','Other')
TABLES=('bil_municipal_arrangement','bil_municipal_arrangement_payment','bil_municipal_arrangement_event')


def today():return datetime.now(ZoneInfo('Africa/Johannesburg')).date()


def can_manage():
    """Active authenticated portfolio user; scope() checks each target property."""
    if not current_user.is_authenticated:return False
    return bool(db.session.execute(text("""SELECT EXISTS(SELECT 1 FROM "user" u
        WHERE u.id=:u AND CAST(u.is_active AS text) IN ('true','1')
          AND EXISTS(SELECT 1 FROM bil_property p WHERE p.manager_id=u.id))"""),
        dict(u=current_user.id)).scalar())


def scope(p):
    if not can_manage():abort(403)
    return property_scope(p)


def ready():
    return all(db.session.execute(text('SELECT to_regclass(:t)'),dict(t=t)).scalar() for t in TABLES)


def clean(values,key,label,maximum=150,required=True):
    value=(values.get(key) or '').strip()
    if (required and not value) or len(value)>maximum:abort(400,description=label+' is required and must contain at most '+str(maximum)+' characters.' if required else label+' is too long.')
    return value


def day(value,label):
    try:
        result=date.fromisoformat(str(value))
        if result.isoformat()!=str(value):raise ValueError()
        return result
    except (ValueError,TypeError):abort(400,description='Enter a valid '+label+'.')


def money(value,label,allow_zero=False):
    try:
        raw=str(value)
        if not re.fullmatch(r'[0-9]+(?:\.[0-9]{1,2})?',raw):raise ValueError()
        result=Decimal(raw)
        if not result.is_finite() or result<0 or (result==0 and not allow_zero) or result>Decimal('999999999999.99'):raise ValueError()
        return result.quantize(Decimal('.01'))
    except (ValueError,InvalidOperation):abort(400,description=label+' must be a '+('non-negative' if allow_zero else 'positive')+' rand amount with at most two decimal places.')


def identifier(value):
    try:
        number=int(value)
        if number<=0:raise ValueError()
        return number
    except (TypeError,ValueError):abort(400,description='Select a valid record.')


def accounts(p):
    return [dict(r) for r in db.session.execute(text('SELECT id,account_number,ca_contract_number,ca_agreement_amount,ca_installments_raised,ca_installment_amount,ca_amount_owing,ca_remaining_periods FROM bil_muni_account WHERE property_id=:p ORDER BY account_number,id'),dict(p=p)).mappings()]


def account(p,account_id):
    row=db.session.execute(text('SELECT id,account_number FROM bil_muni_account WHERE id=:a AND property_id=:p FOR SHARE'),dict(a=identifier(account_id),p=p)).mappings().first()
    if row is None:abort(403,description='Select a municipal account belonging to this property.')
    return row


def record(p,arrangement_id,lock=False):
    row=db.session.execute(text('SELECT a.* FROM bil_municipal_arrangement a JOIN bil_muni_account m ON m.id=a.account_id AND m.property_id=a.property_id WHERE a.property_id=:p AND a.id=:id'+(' FOR UPDATE OF a' if lock else '')),dict(p=p,id=identifier(arrangement_id))).mappings().first()
    if row is None:abort(404)
    return dict(row)


def payments(arrangement_id):
    return [dict(r) for r in db.session.execute(text('SELECT * FROM bil_municipal_arrangement_payment WHERE arrangement_id=:id ORDER BY payment_date,id'),dict(id=arrangement_id)).mappings()]


def capture_ready():
    return bool(db.session.execute(text("""SELECT EXISTS(SELECT 1 FROM pg_attribute
        WHERE attrelid=to_regclass('bil_municipal_arrangement') AND attname='capture_terms'
        AND NOT attisdropped)""")).scalar())


def captured(row):
    terms=row.get('capture_terms') or {}
    return terms if isinstance(terms,dict) and terms.get('schema_version')==1 else {}


def down_payment(row):return Decimal(str(captured(row).get('down_payment_amount','0.00')))


def total_payable(row):return row['original_amount']+down_payment(row)


def calendar_anniversary(anchor,months):
    year,month=divmod(anchor.year*12+anchor.month-1+months,12);month+=1
    return date(year,month,min(anchor.day,calendar.monthrange(year,month)[1]))


def reference_agreement_date(reference):
    match=re.match(r'^CA([0-9]{2})([0-9]{2})([0-9]{4})',str(reference or '').strip(),re.I)
    if not match:return None
    try:return date(int(match[3]),int(match[1]),int(match[2]))
    except ValueError:return None


def default_writeoff_percentage(kind):
    return {'Standard Payment Arrangement':'0.00','50% Debt Write-off':'50.00'}.get(kind)


def arrangement_expiry(row):
    raw=captured(row).get('arrangement_end_date')
    return date.fromisoformat(raw) if raw else instalment_due_date(row,row['instalments']-1)


def instalment_due_date(row,index):
    if captured(row).get('schedule_anchor_source')=='down_payment_anniversary':
        anchor=date.fromisoformat(captured(row).get('down_payment_date') or str(row['agreement_date']))
        return calendar_anniversary(anchor,index+1)
    first=row['first_payment_date']
    if row['frequency'] in ('weekly','fortnightly'):
        return first+timedelta(days=index*(7 if row['frequency']=='weekly' else 14))
    return calendar_anniversary(first,index*(1 if row['frequency']=='monthly' else 3))


def payment_reminders(row):
    raw=captured(row).get('down_payment_date')
    if not raw:return []  # Never substitute the due date or infer an actual payment.
    anchor=date.fromisoformat(raw);result=[]
    for index in range(row['instalments']):
        precautionary=calendar_anniversary(anchor,index+1)-timedelta(days=5)
        official=instalment_due_date(row,index)
        result.append(dict(number=index+1,reminder_date=min(precautionary,official),
            precautionary_date=precautionary,official_due_date=official))
    return result


def schedule(row,paid=Decimal('0.00'),on=None):
    on=on or today();result=[];remaining=row['original_amount'];allocated=paid
    amounts=[];down=down_payment(row)
    if down:amounts.append(('Down payment',date.fromisoformat(captured(row)['down_payment_due_date']),down))
    for i in range(row['instalments']):
        due=instalment_due_date(row,i)
        # Municipality's stated monthly amount stays intact; the last settles all principal.
        amount=remaining if i==row['instalments']-1 else min(row['instalment_amount'],remaining)
        remaining-=amount;amounts.append((i+1,due,amount))
    for number,due,amount in sorted(amounts,key=lambda item:item[1]):
        received=min(amount,allocated);allocated-=received;balance=amount-received
        result.append(dict(number=number,due_date=due,amount=amount,paid=received,outstanding=balance,status='Paid' if balance==0 else 'Overdue' if due<on else 'Due' if due==on else 'Upcoming'))
    return result


def scheduled_balance(row,billing_month):
    # Compatibility for report consumers: this is now evidence-based, never scheduled-as-paid.
    following=month_end_exclusive(billing_month)
    paid=sum((r['amount'] for r in payments(row['id']) if r['payment_date']<following),Decimal('0.00'))
    return max(Decimal('0.00'),total_payable(row)-paid)


def month_end_exclusive(month):
    selected=date.fromisoformat(month+'-01')
    return date(selected.year+1,1,1) if selected.month==12 else date(selected.year,selected.month+1,1)


def summary(row):
    paid=sum((r['amount'] for r in payments(row['id'])),Decimal('0.00'));total=total_payable(row)
    return dict(paid=paid,outstanding=max(Decimal('0.00'),total-paid),total_payable=total,
        final_instalment=row['original_amount']-row['instalment_amount']*(row['instalments']-1),
        arrangement_end_date=arrangement_expiry(row),
        status='Completed' if paid>=total else STATUSES[row['status']],schedule=schedule(row,paid))


def category(values,key,label,options,row=None):
    selected=clean(values,key,label,100)
    previous=captured(row or {})
    if selected not in options:
        # Older captured free-text values remain valid unchanged; do not silently recategorise.
        if selected==previous.get(key):return selected,previous.get(key+'_other','')
        abort(400,description='Select a listed '+label+' or Other.')
    custom=clean(values,key+'_other',label+' description',100,True) if selected=='Other' else previous.get(key+'_other','')
    return selected,custom


def agreement_values(values,row=None):
    if not capture_ready():abort(503,description='Expanded arrangement capture awaits the approved database migration. Existing records and payment evidence remain available.')
    reference=clean(values,'reference','Credit Authority Number')
    previous=captured(row or {});simple=values.get('capture_form_version')=='2'
    derived=reference_agreement_date(reference)
    raw_agreement=values.get('agreement_date') or (str(row['agreement_date']) if row else derived.isoformat() if derived else '')
    if not raw_agreement:abort(400,description='The Credit Authority Number has no valid MMDDYYYY date after CA. Use Edit in Financial Summary to enter Agreement Date.')
    agreement=day(raw_agreement,'agreement date')
    agreement_source=values.get('agreement_date_source') or ('saved' if row else 'reference' if derived and agreement==derived else 'manual')
    if agreement_source=='reference' and agreement!=derived:agreement_source='manual'
    amount=money(values.get('original_amount'),'Credit Authority Amount')
    instalment=money(values.get('instalment_amount'),'Monthly Instalment')
    try:
        if not re.fullmatch(r'[1-9][0-9]*',values.get('instalments','')):raise ValueError()
        count=int(values['instalments'])
        if not 1<=count<=600:raise ValueError()
    except (TypeError,ValueError):abort(400,description='Number of Instalments must be a whole number from 1 to 600.')
    if amount-instalment*(count-1)<=0:abort(400,description="The stated monthly instalments exceed the Credit Authority Amount before the final instalment. Confirm the municipality's stated count and amounts.")
    frequency=values.get('frequency') or (row['frequency'] if row else 'monthly')
    if frequency not in FREQUENCIES:abort(400,description='Check the saved payment frequency.')
    mandatory=values.get('mandatory_down_payment') or ('yes' if previous.get('mandatory_down_payment') else 'no')
    if mandatory not in ('yes','no'):abort(400,description='Select whether the down payment is mandatory.')
    down=money(values.get('down_payment_amount') or '0','Down Payment Amount',True)
    if mandatory=='yes' and down==0:abort(400,description='Enter the mandatory Down Payment Amount.')
    raw_due=values.get('down_payment_due_date',previous.get('down_payment_due_date'))
    due=day(raw_due,'down payment due date') if raw_due else agreement if down else None
    # Retain saved municipal deadlines even when an agreement date exception is corrected.
    if due and due<agreement and str(due)!=str(previous.get('down_payment_due_date')):abort(400,description='Check the down payment deadline exception.')
    arrangement_kind=values.get('arrangement_type','')
    raw_percentage=values.get('writeoff_percentage')
    if raw_percentage in (None,''):
        raw_percentage=previous.get('writeoff_percentage') if arrangement_kind==previous.get('arrangement_type') else None
        if raw_percentage in (None,''):raw_percentage=default_writeoff_percentage(arrangement_kind)
        if raw_percentage is None:abort(400,description='Enter the write-off percentage for this arrangement type, using 0 for no write-off.')
    percentage=money(raw_percentage,'Write-off Percentage',True)
    if percentage>=100:abort(400,description='Write-off Percentage must be at least 0 and less than 100.')
    computed_writeoff=(amount*percentage/(Decimal('100')-percentage)).quantize(Decimal('.01'),rounding=ROUND_HALF_UP)
    writeoff=money(values.get('conditional_writeoff_amount') or str(computed_writeoff),'Conditional Write-off Amount',True)
    original_debt=money(values.get('original_debt') or str(amount+writeoff+down),'Original Debt')
    raw_actual=values.get('down_payment_date',previous.get('down_payment_date') or '')
    if simple and not raw_actual:raw_actual=agreement.isoformat()
    actual=day(raw_actual,'down payment date') if raw_actual else None
    actual_source=values.get('down_payment_date_source') or ('saved' if previous.get('down_payment_date') else 'agreement_default' if actual==agreement else 'manual')
    if actual_source=='agreement_default' and actual!=agreement:actual_source='manual'
    if actual and actual>today() and actual_source!='agreement_default' and actual.isoformat()!=previous.get('down_payment_date'):
        abort(400,description='A manually entered actual Down Payment Date cannot be in the future.')
    raw_first=values.get('first_payment_date')
    saved_official=bool(row) and previous.get('schedule_anchor_source')!='down_payment_anniversary'
    if raw_first:
        first=day(raw_first,'official first instalment deadline');anchor_source='official_first_instalment'
    elif saved_official:
        first=row['first_payment_date'];anchor_source='official_first_instalment'
    else:
        if frequency!='monthly':abort(400,description='A non-monthly schedule requires its official first instalment deadline.')
        try:first=calendar_anniversary(actual or agreement,1)
        except (ValueError,OverflowError):abort(400,description='The payment schedule exceeds the supported date range.')
        anchor_source='down_payment_anniversary'
    if first<agreement:abort(400,description='Agreement Date is after the official first instalment deadline. Confirm the date exceptions before saving.')
    if anchor_source=='down_payment_anniversary' and actual is None:
        actual=agreement;actual_source='agreement_default'
    raw_end=values.get('arrangement_end_date') or previous.get('arrangement_end_date')
    if simple and not raw_end:abort(400,description='Capture the separate Arrangement End Date.')
    expiry=day(raw_end,'arrangement end date') if raw_end else None
    if expiry and expiry<agreement:abort(400,description='Arrangement End Date cannot precede Agreement Date.')
    service,service_other=category(values,'service_type','Service Type',SERVICE_TYPES,row)
    arrangement,arrangement_other=category(values,'arrangement_type','Arrangement Type',ARRANGEMENT_TYPES,row)
    terms=dict(captured(row or {}),schema_version=1,service_type=service,service_type_other=service_other,
        arrangement_type=arrangement,arrangement_type_other=arrangement_other,
        original_debt=str(original_debt),mandatory_down_payment=mandatory=='yes',
        down_payment_amount=str(down),down_payment_due_date=due.isoformat() if due else None,
        down_payment_date=actual.isoformat() if actual else None,down_payment_date_source=actual_source,
        agreement_date_source=agreement_source,schedule_anchor_source=anchor_source,
        writeoff_percentage=str(percentage),conditional_writeoff_amount=str(writeoff))
    if expiry:terms['arrangement_end_date']=expiry.isoformat()
    changes=dict(reference=reference,reference_key=reference.casefold(),agreement_date=agreement,original_amount=amount,
        instalment_amount=instalment,instalments=count,frequency=frequency,first_payment_date=first,capture_terms=terms)
    try:
        schedule(changes)
        payment_reminders(changes)
    except (ValueError,OverflowError):abort(400,description='The instalment schedule exceeds the supported date range.')
    return changes


def begin(p,values,kind,arrangement_id):
    scope(p)
    if not ready():abort(503,description='Municipal Payment Arrangements is temporarily unavailable. Please contact the administrator.')
    try:key=str(uuid.UUID(values.get('request_key','')))
    except (ValueError,TypeError,AttributeError):abort(400,description='Reopen the form before saving.')
    digest=hashlib.sha256(json.dumps(dict(property=p,kind=kind,arrangement=arrangement_id,values={k:v for k,v in values.items() if k not in ('csrf_token','request_key')}),sort_keys=True,default=str).encode()).hexdigest()
    if db.session.execute(text('SHOW transaction_isolation')).scalar()!='read committed':abort(503,description='Arrangement saving requires PostgreSQL READ COMMITTED isolation.')
    db.session.execute(text("SET LOCAL lock_timeout = '5s'"))
    db.session.execute(text('SELECT pg_advisory_xact_lock(hashtextextended(:key,0))'),dict(key='pm-municipal-arrangement:'+key))
    existing=db.session.execute(text('SELECT e.*,a.property_id FROM bil_municipal_arrangement_event e JOIN bil_municipal_arrangement a ON a.id=e.arrangement_id WHERE e.request_key=CAST(:key AS uuid)'),dict(key=key)).mappings().first()
    if existing:
        if existing['property_id']!=p or existing['actor_id']!=current_user.id or existing['payload_hash']!=digest:abort(409,description='This submission was already used with different information. Reopen the form.')
        return key,digest,existing['arrangement_id']
    return key,digest,None


def event(arrangement_id,kind,key,digest,before,after,note=''):
    db.session.execute(text('INSERT INTO bil_municipal_arrangement_event (arrangement_id,kind,actor_id,request_key,payload_hash,before_data,after_data,note) VALUES (:id,:kind,:actor,CAST(:key AS uuid),:hash,CAST(:before AS jsonb),CAST(:after AS jsonb),:note)'),dict(id=arrangement_id,kind=kind,actor=current_user.id,key=key,hash=digest,before=json.dumps(before,default=str) if before is not None else None,after=json.dumps(after,default=str),note=note))


def create(p,values):
    key,digest,replay=begin(p,values,'created',None)
    if replay:return replay
    acc=account(p,values.get('account_id'))
    data=dict(agreement_values(values),property_id=p,account_id=acc['id'],
        document_reference=clean(values,'document_reference','Supporting document reference',1000,False),actor=current_user.id)
    fields=[k for k in data if k!='actor'];bindings=[('CAST(:capture_terms AS jsonb)' if k=='capture_terms' else ':'+k) for k in fields]
    arrangement_id=db.session.execute(text('INSERT INTO bil_municipal_arrangement ('+','.join(fields)+',created_by,modified_by) VALUES ('+','.join(bindings)+',:actor,:actor) RETURNING id'),dict(data,capture_terms=json.dumps(data['capture_terms']))).scalar_one()
    event(arrangement_id,'created',key,digest,None,data)
    return arrangement_id


def record_payment(p,arrangement_id,values):
    key,digest,replay=begin(p,values,'payment',arrangement_id)
    if replay:return replay
    row=record(p,arrangement_id,True)
    if row['status']=='cancelled':abort(409,description='Payments cannot be allocated to a cancelled arrangement.')
    source=None
    if values.get('source_payment_id'):
        source=db.session.execute(text('SELECT * FROM bil_muni_payment WHERE id=:id AND account_id=:a FOR SHARE'),dict(id=identifier(values['source_payment_id']),a=row['account_id'])).mappings().first()
        if source is None:abort(403,description='This municipal payment does not belong to the arrangement account.')
    amount=money(str(source['amount']) if source else values.get('amount'),'Payment amount')
    paid_date=day(str(source['payment_date']) if source else values.get('payment_date'),'payment date')
    if not row['agreement_date']<=paid_date<=today():abort(400,description='Payment date must be on or after the agreement date and cannot be in the future.')
    ref=(source['reference'] or '').strip() if source else ''
    reference=ref or clean(values,'payment_reference','Payment reference')
    if len(reference)>150:abort(400,description='Payment reference is too long.')
    paid=sum((r['amount'] for r in payments(arrangement_id)),Decimal('0.00'))
    if amount>total_payable(row)-paid:abort(400,description='This payment exceeds the outstanding arrangement balance.')
    data=dict(arrangement=arrangement_id,account=row['account_id'],source=source['id'] if source else None,day=paid_date,amount=amount,ref=reference,key=reference.casefold(),actor=current_user.id)
    db.session.execute(text('INSERT INTO bil_municipal_arrangement_payment (arrangement_id,account_id,source_payment_id,payment_date,amount,reference,reference_key,recorded_by) VALUES (:arrangement,:account,:source,:day,:amount,:ref,:key,:actor)'),data)
    db.session.execute(text('UPDATE bil_municipal_arrangement SET version=version+1,modified_by=:actor,modified_at=statement_timestamp() WHERE id=:id'),dict(actor=current_user.id,id=arrangement_id))
    event(arrangement_id,'payment',key,digest,dict(paid=paid),dict(payment=data,source_snapshot=dict(source) if source else None,paid=paid+amount,outstanding=total_payable(row)-paid-amount))
    return arrangement_id


def update_agreement(p,arrangement_id,values):
    key,digest,replay=begin(p,values,'corrected',arrangement_id)
    if replay:return replay
    row=record(p,arrangement_id,True)
    if str(row['version'])!=values.get('version'):abort(409,description='The arrangement changed. Reopen Edit before saving; your entered values are retained.')
    if values.get('account_id') and identifier(values['account_id'])!=row['account_id']:
        abort(403,description='An agreement correction cannot change the municipal account.')
    changes=agreement_values(values,row)
    recorded=payments(arrangement_id);paid=sum((r['amount'] for r in recorded),Decimal('0.00'))
    if total_payable(changes)<paid:abort(400,description='Total Payable cannot be less than recorded payment evidence.')
    if any(r['payment_date']<changes['agreement_date'] for r in recorded):abort(400,description='Agreement date cannot be after an existing payment date. Payment history is unchanged.')
    assignments=[k+'='+('CAST(:capture_terms AS jsonb)' if k=='capture_terms' else ':'+k) for k in changes]
    db.session.execute(text('UPDATE bil_municipal_arrangement SET '+','.join(assignments)+',version=version+1,modified_by=:actor,modified_at=statement_timestamp() WHERE id=:id AND property_id=:property'),
        dict(changes,capture_terms=json.dumps(changes['capture_terms']),id=arrangement_id,property=p,actor=current_user.id))
    before={k:row.get(k) for k in changes}
    event(arrangement_id,'corrected',key,digest,dict(before,account_id=row['account_id']),
          dict(changes,account_id=row['account_id']),'Agreement terms corrected; payment evidence is unchanged.')
    return arrangement_id


def update_status(p,arrangement_id,values):
    key,digest,replay=begin(p,values,'status',arrangement_id)
    if replay:return replay
    row=record(p,arrangement_id,True)
    if str(row['version'])!=values.get('version'):abort(409,description='The arrangement changed. Review the latest details before saving; your entered values are retained.')
    status=values.get('status')
    if status not in STATUSES:abort(400,description='Select a valid status.')
    document=row['document_reference']  # Removed UI field must not erase historical evidence.
    note=clean(values,'note','History note',5000,False)
    db.session.execute(text('UPDATE bil_municipal_arrangement SET status=:status,document_reference=:doc,version=version+1,modified_by=:actor,modified_at=statement_timestamp() WHERE id=:id'),dict(status=status,doc=document,actor=current_user.id,id=arrangement_id))
    event(arrangement_id,'status',key,digest,dict(status=row['status'],document_reference=row['document_reference']),dict(status=status,document_reference=document),note)
    return arrangement_id


def pay_by_schedule(row):
    """Read-only dates/amounts from saved terms; no settlement or schedule mutation."""
    terms=captured(row);events=[]
    # Use the same provisional Agreement Date default as capture, without saving it.
    projection=dict(row,capture_terms=dict(terms,schema_version=1,down_payment_date=terms.get('down_payment_date') or str(row['agreement_date'])))
    for item in payment_reminders(projection):
        number=item['number']
        amount=row['original_amount']-row['instalment_amount']*(row['instalments']-1) if number==row['instalments'] else row['instalment_amount']
        events.append(dict(label='Instalment '+str(number),pay_by_date=item['reminder_date'],
            amount=amount,precautionary_date=item['precautionary_date'],official_due_date=item['official_due_date']))
    down=down_payment(row)
    if down:
        raw=terms.get('down_payment_date') or terms.get('down_payment_due_date') or str(row['agreement_date'])
        if raw:
            applicable=date.fromisoformat(raw)
            official=date.fromisoformat(terms['down_payment_due_date']) if terms.get('down_payment_due_date') else None
            events.append(dict(label='Down payment',pay_by_date=min(applicable,official) if official else applicable,
                amount=down,precautionary_date=applicable,official_due_date=official))
    expiry=arrangement_expiry(row)
    return sorted((event for event in events if event['pay_by_date']<=expiry),key=lambda event:event['pay_by_date'])


def register_rows(p,billing_month,account_id=None):
    scope(p)
    rows=[dict(r) for r in db.session.execute(text('SELECT a.*,m.account_number FROM bil_municipal_arrangement a JOIN bil_muni_account m ON m.id=a.account_id AND m.property_id=a.property_id WHERE a.property_id=:p AND (:account IS NULL OR a.account_id=:account) ORDER BY a.created_at DESC,a.id DESC'),dict(p=p,account=account_id)).mappings()]
    try:following=month_end_exclusive(billing_month);start=date.fromisoformat(billing_month+'-01')
    except (ValueError,OverflowError):abort(400,description='Select a valid arrangement month.')
    current=today();expiry_cutoff=current if (start.year,start.month)==(current.year,current.month) else start
    applicable=[]
    for row in rows:
        if row['status']!='active' or arrangement_expiry(row)<expiry_cutoff:continue
        events=[item for item in pay_by_schedule(row) if start<=item['pay_by_date']<following]
        if not events:continue
        row['arrangement_amount']=total_payable(row)
        row['due_this_month']=sum((item['amount'] for item in events),Decimal('0.00'))
        row['pay_by_events']=events
        row['outstanding_balance']=scheduled_balance(row,billing_month)
        row['scheduled_balance']=row['outstanding_balance']
        applicable.append(row)
    return applicable


def capture_form_values(selected,posted):
    terms=captured(selected or {});result=dict(selected or {},**terms);result.update(posted)
    parsed=reference_agreement_date(result.get('reference'))
    if not result.get('agreement_date') and parsed:result['agreement_date']=parsed.isoformat()
    default_source='saved' if selected else 'reference' if not result.get('agreement_date') or parsed and str(result['agreement_date'])==parsed.isoformat() else 'manual'
    result.setdefault('agreement_date_source',default_source)
    if not result.get('down_payment_date') and 'down_payment_date' not in posted:
        result['down_payment_date']=str(result.get('agreement_date') or '')
        result['down_payment_date_source']='agreement_default'
    else:result.setdefault('down_payment_date_source','saved' if terms.get('down_payment_date') else 'agreement_default')
    if not result.get('arrangement_end_date') and selected:result['arrangement_end_date']=arrangement_expiry(selected).isoformat()
    if result.get('writeoff_percentage') in (None,''):
        result['writeoff_percentage']=default_writeoff_percentage(result.get('arrangement_type')) or ''
    # A nominal generated date is not an official municipal deadline.
    if terms.get('schedule_anchor_source')=='down_payment_anniversary' and 'first_payment_date' not in posted:result['first_payment_date']=''
    result['frequency']=result.get('frequency') or 'monthly'
    result['agreement_auto']=not selected and result.get('agreement_date_source')!='manual'
    result['actual_auto']=not terms.get('down_payment_date') and result.get('down_payment_date_source')=='agreement_default'
    result['saved_official_first']=str(selected['first_payment_date']) if selected and terms.get('schedule_anchor_source')!='down_payment_anniversary' else ''
    return result


def page(p,arrangement_id=None):
    scope(p)
    from .lease_management import render_pm_template
    prop=db.session.execute(text('SELECT id,name,address FROM bil_property WHERE id=:p'),dict(p=p)).mappings().one()
    available=ready();error=None;status_code=200;values=request.form.to_dict() if request.method=='POST' else {}
    utility_month=request.values.get('billing_month') or today().strftime('%Y-%m')
    if not re.fullmatch(r'[0-9]{4}-(0[1-9]|1[0-2])',utility_month):abort(400,description='Select a valid billing month.')
    try:month_end_exclusive(utility_month)
    except (ValueError,OverflowError):abort(400,description='Select a valid billing month.')
    account_rows=accounts(p)
    if any(len(source.getlist('account_id'))>1 for source in (request.args,request.form)):abort(400)
    requested_account=values.get('account_id') if request.method=='POST' and arrangement_id is None else request.args.get('account_id')
    if arrangement_id is not None and available:
        selected_account_id=record(p,arrangement_id)['account_id']
    else:
        selected_account_id=account(p,requested_account)['id'] if requested_account else None
    if request.method=='POST':
        try:
            action=values.get('action')
            if arrangement_id is None and action=='create':saved=create(p,values)
            elif arrangement_id is not None and action=='payment':saved=record_payment(p,arrangement_id,values)
            elif arrangement_id is not None and action=='status':saved=update_status(p,arrangement_id,values)
            elif arrangement_id is not None and action=='edit':saved=update_agreement(p,arrangement_id,values)
            else:abort(400,description='Select a valid arrangement action.')
            db.session.commit();flash('Municipal payment arrangement saved.' if action!='payment' else 'Arrangement payment recorded. No ledger transaction was created.','success')
            if action=='edit':
                return redirect(url_for('billing_bp.municipal_payment_arrangements',property_id=p,billing_month=utility_month,account_id=selected_account_id))
            return redirect(url_for('billing_bp.municipal_arrangement_detail',property_id=p,arrangement_id=saved,billing_month=utility_month,account_id=selected_account_id))
        except HTTPException as exc:db.session.rollback();error=exc.description;status_code=exc.code
        except IntegrityError:db.session.rollback();error='This arrangement or payment reference is already recorded. Review the existing records before retrying.';status_code=409
        except SQLAlchemyError:
            db.session.rollback();current_app.logger.exception('Municipal arrangement save failed');error='Saving failed; no changes were committed. Please contact the administrator.';status_code=503
    rows=[];selected=None;details=None;history=[];sources=[]
    if available:
        rows=register_rows(p,utility_month,selected_account_id)
        if arrangement_id is not None:
            selected=record(p,arrangement_id);selected_account_id=selected['account_id'];details=summary(selected)
            history=[dict(r) for r in db.session.execute(text('SELECT * FROM bil_municipal_arrangement_event WHERE arrangement_id=:id ORDER BY recorded_at,id'),dict(id=arrangement_id)).mappings()]
            catalog_exists=db.session.execute(text("SELECT to_regclass('bil_muni_payment')")).scalar()
            if catalog_exists:
                sources=[dict(r) for r in db.session.execute(text('SELECT p.* FROM bil_muni_payment p WHERE p.account_id=:a AND NOT EXISTS(SELECT 1 FROM bil_municipal_arrangement_payment x WHERE x.source_payment_id=p.id) ORDER BY p.payment_date DESC,p.id DESC'),dict(a=selected['account_id'])).mappings()]
    form_values=capture_form_values(selected,values)
    return render_pm_template('program_billing/municipal_arrangements.html',property=prop,today=today().isoformat(),utility_month=utility_month,available=available,expanded_ready=available and capture_ready(),form_values=form_values,service_types=SERVICE_TYPES,arrangement_types=ARRANGEMENT_TYPES,error=error,rows=rows,selected=selected,details=details,history=history,sources=sources,payments=payments(arrangement_id) if selected else [],accounts=account_rows,selected_account_id=selected_account_id,values=values,show_form=request.args.get('new')=='1' or (request.method=='POST' and arrangement_id is None),editing=bool(selected) and (request.args.get('edit')=='1' or values.get('action')=='edit'),frequencies=FREQUENCIES,statuses=STATUSES,request_key=values.get('request_key') or str(uuid.uuid4())),status_code
