"""Lease-backed Monthly Rent Schedule & Rent Register using shared atomic posting."""
import calendar
import hashlib
import json
import re
from datetime import date, timedelta
from decimal import Decimal, InvalidOperation
from flask import abort
from flask_login import current_user
from sqlalchemy import inspect, text
from . import lease_soa_fixed as fixed
from . import lease_soa_posting as posting
from .lease_certificate import selected_tenants
from .lease_soa_dates import today
from .tenant_reference import account_number, customer_code, read as read_tenant_reference


def month_date(start, offset):
    year, month=divmod(start.year*12+start.month-1+offset,12)
    return date(year,month+1,min(start.day,calendar.monthrange(year,month+1)[1]))


def _norm_identity(value):
    return re.sub(r'[^a-z0-9]','',str(value or '').casefold())


def _parse_adjustments(amounts):
    adjustments=[]
    for idx in (1,2,3):
        applicability=str(amounts.get(f'adjustment_{idx}_applicability','') or '').strip().lower()
        if applicability=='after_expiry':
            continue
        raw_date=str(amounts.get(f'adjustment_{idx}_date','') or '').strip()
        raw_amount=str(amounts.get(f'adjustment_{idx}_amount','') or '').strip()
        if not raw_date or not raw_amount:
            continue
        adj_date=date.fromisoformat(raw_date)
        adj_amount=Decimal(raw_amount)
        if not adj_amount.is_finite() or not Decimal('0')<adj_amount<=Decimal('99999999.99') or adj_amount!=adj_amount.quantize(Decimal('.01')):
            raise ValueError()
        adjustments.append((adj_date,adj_amount.quantize(Decimal('0.01'))))
    adjustments.sort(key=lambda item:item[0])
    return adjustments


def _amount_for_due(base_amount, adjustments, due):
    amount=base_amount
    for adj_date,adj_amount in adjustments:
        if due>=adj_date:
            amount=adj_amount
    return amount


def _draft_matches_tenant(items, tenant_row, debtor_code, legacy_ref):
    lessees=selected_tenants(items)
    if any(str(p.get('tenant_id'))==str(tenant_row['id']) for p in lessees):
        return 1
    tenant_id_norm=_norm_identity(tenant_row.get('identity_number'))
    for party in lessees:
        if party.get('tenant_id') not in (None,''):
            continue
        party_id_norm=_norm_identity(party.get('identity_number'))
        if tenant_id_norm and party_id_norm and tenant_id_norm==party_id_norm:
            return 2
        party_ref=str(party.get('tenant_reference') or '').strip()
        if party_ref and party_ref in {v for v in (legacy_ref,debtor_code) if v}:
            return 2
    return 0


def _legacy_bil_lease(property_id, tenant_id):
    catalog=inspect(posting.db.session.connection())
    if not catalog.has_table('bil_lease'):
        return None
    lcols={c['name'] for c in catalog.get_columns('bil_lease')}
    if not {'id','tenant_id','start_date','end_date','rent_amount'}<=lcols:
        return None
    tcols={c['name'] for c in catalog.get_columns('bil_tenant')} if catalog.has_table('bil_tenant') else set()
    if 'property_id' in lcols:
        relation='JOIN bil_property p ON p.id=l.property_id'
    elif 'sectional_unit_id' in lcols and catalog.has_table('bil_sectional_unit') and {'id','property_id'}<={c['name'] for c in catalog.get_columns('bil_sectional_unit')}:
        relation='JOIN bil_sectional_unit unit ON unit.id=l.sectional_unit_id JOIN bil_property p ON p.id=unit.property_id'
    elif 'property_id' in tcols:
        relation='JOIN bil_tenant lt ON lt.id=l.tenant_id JOIN bil_property p ON p.id=lt.property_id'
    else:
        return None
    day_col='l.day_of_month' if 'day_of_month' in lcols else 'NULL AS day_of_month'
    row=posting.db.session.execute(text(f'''SELECT l.id,l.start_date,l.end_date,l.rent_amount,{day_col}
        FROM bil_lease l {relation}
        WHERE l.tenant_id=:t AND p.id=:p AND p.manager_id=:m AND p.is_archived=false
        ORDER BY l.id DESC LIMIT 1'''),dict(t=tenant_id,p=property_id,m=current_user.id)).mappings().first()
    return dict(row) if row else None


def plan(property_id,tenant_id):
    posting.authorise(property_id,tenant_id)
    tenant_row=posting.db.session.execute(text("""SELECT id,name,notes,
        to_jsonb(t)->>'identity_number' AS identity_number,
        to_jsonb(t)->>'customer_code' AS customer_code
        FROM bil_tenant t WHERE id=:t AND manager_id=:m"""),dict(t=tenant_id,m=current_user.id)).mappings().first()
    if tenant_row is None:abort(404)
    assigned_code=tenant_row.get('customer_code')
    debtor_code=customer_code(tenant_row['id'],tenant_row['name'],assigned_code) if assigned_code else account_number(tenant_row['id'])
    legacy_ref=read_tenant_reference(tenant_row.get('notes'))
    catalog=inspect(posting.db.session.connection())
    draft=None
    if catalog.has_table('bil_lease_draft'):
        drafts=posting.db.session.execute(text("""SELECT id,version,items FROM bil_lease_draft
            WHERE property_id=:p AND manager_id=:m AND COALESCE(status,'draft') NOT IN ('archived','cancelled','deleted')
            ORDER BY updated_at DESC,id DESC"""),dict(p=property_id,m=current_user.id)).mappings().all()
        exact=next((d for d in drafts if _draft_matches_tenant(d['items'],tenant_row,debtor_code,legacy_ref)==1),None)
        draft=exact or next((d for d in drafts if _draft_matches_tenant(d['items'],tenant_row,debtor_code,legacy_ref)==2),None)
    adjustments=[];source_id=None;source_version=None;due_day=None;due_dates_list=[]
    if draft is not None:
        items=draft['items'];period=items.get('_period') or {};amounts_map=items.get('_amounts') or {}
        def value(key,legacy):return period.get(key) or (items.get(legacy) or {}).get('value','')
        try:
            start=date.fromisoformat(str(value('commencement_date','s1-18')))
            match=re.fullmatch(r'(\d+)\s*(months?|years?)?',str(value('duration_months','s1-17')).strip(),re.I)
            months=int(match[1])*(12 if (match[2] or '').lower().startswith('year') else 1) if match else 0
            amount=Decimal(str(amounts_map.get('monthly_rent','')))
            if not 1<=months<=1200 or not amount.is_finite() or not Decimal('0')<amount<=Decimal('99999999.99') or amount!=amount.quantize(Decimal('.01')):raise ValueError()
            amount=amount.quantize(Decimal('0.01'))
            adjustments=_parse_adjustments(amounts_map)
            end=month_date(start,months)-timedelta(days=1)
        except (ValueError,InvalidOperation,OverflowError):
            raise ValueError('Save a valid monthly rent, commencement date and duration in Lease Kit first.')
        source_id=str(draft['id']);source_version=draft['version'];due_day=start.day
        due_dates_list=[month_date(start,offset) for offset in range(months)]
    else:
        legacy_lease=_legacy_bil_lease(property_id,tenant_id)
        if legacy_lease is None:
            raise ValueError('No saved Lease Kit draft selects this registered tenant.')
        try:
            start=date.fromisoformat(str(legacy_lease['start_date'])[:10])
            end=date.fromisoformat(str(legacy_lease['end_date'])[:10])
            amount=Decimal(str(legacy_lease['rent_amount']))
            if end<start or not amount.is_finite() or not Decimal('0')<amount<=Decimal('99999999.99') or amount!=amount.quantize(Decimal('.01')):
                raise ValueError()
            amount=amount.quantize(Decimal('0.01'))
            due_day=int(legacy_lease['day_of_month']) if legacy_lease.get('day_of_month') else start.day
            if not 1<=due_day<=31:due_day=start.day
            cursor=start.replace(day=1)
            while cursor<=end and len(due_dates_list)<1200:
                due=fixed.scheduled_date(cursor.year,cursor.month,due_day)
                if start<=due<=end:due_dates_list.append(due)
                cursor=date(cursor.year+1,1,1) if cursor.month==12 else date(cursor.year,cursor.month+1,1)
            if not due_dates_list:raise ValueError()
        except (ValueError,InvalidOperation,OverflowError,TypeError):
            raise ValueError('Save a valid monthly rent, commencement date and duration in Lease Kit first.')
        source_id='bil_lease:'+str(legacy_lease['id']);source_version=1
    schedule=fixed.for_account(property_id,tenant_id)
    assigned=bool(schedule and schedule['amount']==amount and schedule['pm_start_date']==start and
        schedule['pm_end_date']==end and schedule['day_of_month']==due_day and schedule['pm_active'])
    snapshot=hashlib.sha256(json.dumps([source_id,source_version,str(amount),str(start),str(end),
        [[str(d),str(a)] for d,a in adjustments],
        schedule['pm_version'] if schedule else None]).encode()).hexdigest()
    key=posting.token(property_id,tenant_id,'rent-plan:'+snapshot)
    utilities=fixed.require_schema()
    category=" AND COALESCE(fixed_charge_type,'rent')='rent'" if utilities else ''
    posted={r['month']:r['ref'] for r in posting.db.session.execute(text("""SELECT month,ref FROM bil_tenant_ledger
        WHERE tenant_id=:t AND rent_property_id=:p AND rent_schedule_id IS NOT NULL"""+category),dict(t=tenant_id,p=property_id)).mappings()}
    rows=[];total=Decimal('0.00')
    for due in due_dates_list:
        row_amount=_amount_for_due(amount,adjustments,due)
        total+=row_amount
        ref=posted.get(due.strftime('%Y-%m'))
        status='Posted' if ref else ('Open' if due<=today() else 'Upcoming')
        rows.append(dict(month=due.strftime('%B %Y'),period=due.strftime('%Y-%m'),due=due,
            debtor_code=debtor_code,amount=row_amount,ref=ref,status=status,
            closed=bool(ref),can_post=not ref and due<=today()))
    return dict(draft_id=source_id,version=source_version,amount=amount,start=start,end=end,
        day_of_month=due_day,debtor_code=debtor_code,has_adjustments=bool(adjustments),
        rows=rows,total=total,assigned=assigned,schedule=schedule,key=key,snapshot=snapshot)


def verify_key(result,property_id,tenant_id,form):
    from itsdangerous import BadSignature
    try:
        scope=posting.signer().loads(form.get('posting_key',''))
        if not isinstance(scope,list) or len(scope)!=5 or scope[:4]!=[current_user.id,property_id,tenant_id,'rent-plan:'+result['snapshot']]:raise BadSignature('scope')
    except (BadSignature,TypeError):
        abort(409,description='The lease or schedule changed. Reload Fixed Charges before assigning or posting.')


def act(property_id,tenant_id,form):
    posting.authorise(property_id,tenant_id)
    lock=int.from_bytes(hashlib.sha256(('PMFIXED:'+str(property_id)+':'+str(tenant_id)).encode()).digest()[:8],'big',signed=True)
    posting.db.session.execute(text('SELECT pg_advisory_xact_lock(:key)'),dict(key=lock))
    posting.db.session.execute(text('SELECT id FROM bil_tenant_recurring WHERE pm_rent_schedule AND pm_property_id=:p AND tenant_id=:t FOR UPDATE'),dict(p=property_id,t=tenant_id)).all()
    result=plan(property_id,tenant_id)
    verify_key(result,property_id,tenant_id,form)
    if form.get('rent_action')=='assign':
        if result['assigned']:posting.db.session.commit();return 'Rent schedule is already assigned.'
        fixed.save(property_id,tenant_id,dict(charge_type='rent',amount=str(result['amount']),
            start_date=str(result['start']),end_date=str(result['end']),day_of_month=str(result['day_of_month']),status='active',
            posting_key=fixed.form_token(property_id,tenant_id,result['schedule'])))
        return 'Monthly rent schedule assigned. No charges were posted.'
    if form.get('rent_action')!='post':abort(400)
    try:due=date.fromisoformat(form.get('due',''))
    except ValueError:abort(400)
    row=next((r for r in result['rows'] if r['due']==due),None)
    if row is None or due>today():
        abort(400,description='Only a due month in this lease schedule may be posted.')
    from .pm_debtor_lifecycle import recurring_allowed
    if not recurring_allowed(posting.db.session,tenant_id,due):
        abort(409,description='Restore this archived debtor before posting rent.')
    if result['schedule'] is None:
        # Store schedule metadata as inactive so background auto-posting does not
        # fire merely because a lease exists; each month is explicitly posted.
        fixed.save(property_id,tenant_id,dict(charge_type='rent',amount=str(result['amount']),
            start_date=str(result['start']),end_date=str(result['end']),day_of_month=str(result['day_of_month']),status='inactive',
            posting_key=fixed.form_token(property_id,tenant_id,None)),commit=False)
        result['schedule']=fixed.for_account(property_id,tenant_id)
    schedule=result['schedule']
    utilities=fixed.require_schema()
    period_month=due.strftime('%Y-%m')
    type_filter=" AND COALESCE(fixed_charge_type,'rent')='rent'" if utilities else ''
    already=posting.db.session.execute(text("""SELECT EXISTS(SELECT 1 FROM bil_tenant_ledger
        WHERE tenant_id=:t AND rent_property_id=:p AND month=:month AND rent_schedule_id IS NOT NULL"""+type_filter+')'),
        dict(t=tenant_id,p=property_id,month=period_month)).scalar()
    if already:
        posting.db.session.commit()
        return 'This month was already posted; no duplicate was recorded.'
    posting_key=hashlib.sha256(('PMRENT:'+str(tenant_id)+':'+str(property_id)+':'+period_month).encode()).hexdigest()[:32]
    digest=hashlib.sha256(json.dumps([schedule['id'],str(due),str(row['amount'])]).encode()).hexdigest()
    extra=dict(rent_schedule_id=schedule['id'],rent_property_id=property_id)
    if utilities:extra['fixed_charge_type']='rent'
    created,_,_=posting.post_register_charge(
        property_id,tenant_id,txn_date=due,period_month=period_month,
        description='Rent Due',amount=row['amount'],posting_key=posting_key,
        digest=digest,extra_update=extra,commit=True)
    return 'Rent posted to Tenant Ledger.' if created else 'This month was already posted; no duplicate was recorded.'
