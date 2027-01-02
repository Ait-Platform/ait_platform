"""Home-scoped financial read model. Expected income is never a cash receipt."""
from calendar import monthrange
from datetime import date
from decimal import Decimal
from copy import deepcopy
from functools import wraps
from flask import abort, g, request
from app.extensions import db
from .payment_storage import sql
from .residents import home_currency

INCOME=(('contributions','Resident contributions'),('donations','Donations'),('subsidies','Subsidies'),
        ('sundry_income','Sundry income'),('custom_income','Custom income'))
EXPENSE=(('rent','Property rent'),('utilities','Municipal utilities'),('food','Groceries and food'),
 ('wages','Staff wages and salaries'),('repairs','Repairs and maintenance'),('garden','Garden services'),
 ('cleaning','Cleaning and laundry'),('medical','Medical and care supplies'),('insurance','Insurance'),
 ('telephone','Telephone and internet'),('administration','Administration and professional fees'),
 ('transport','Transport'),('sundry_expense','Sundry expenses'),('custom_expense','Custom'))
LABELS=dict(INCOME+EXPENSE)
ZERO=Decimal('0.00')
TABLES=('retirement_account_month','retirement_account_charge','retirement_account_entry',
 'retirement_account_budget','retirement_account_rent','retirement_account_event','retirement_account_output_email')


def ready():
    cached=getattr(g,'rcm_accounts_ready',None)
    if cached is not None:return cached
    required={
      TABLES[0]:{'organisation_id','period','currency','created_at','created_by_user_id'},
      TABLES[1]:{'organisation_id','period','resident_id','reference','resident_name','amount'},
      TABLES[2]:{'id','organisation_id','period','kind','category','payment_date','resident_id','allocation_period','description','reference','amount','currency','revision','voided_at','voided_by_user_id','created_at','updated_at','created_by_user_id','updated_by_user_id'},
      TABLES[3]:{'organisation_id','period','category','amount','revision'},
      TABLES[4]:{'id','organisation_id','effective_period','amount','currency','recorded_at','recorded_by_user_id'},
      TABLES[5]:{'id','organisation_id','request_key','action','object_key','before_data','after_data','reason','recorded_at','recorded_by_user_id'},
      TABLES[6]:{'request_key','organisation_id','user_id','report_digest','status','created_at','finished_at'}}
    found={table:set() for table in required}
    for table,column in db.session.execute(sql("SELECT table_name,column_name FROM information_schema.columns WHERE table_schema='public' AND table_name=ANY(:tables)"),dict(tables=list(required))):found[table].add(column)
    result=all(names<=found[table] for table,names in required.items())
    if result:
        names=['rcm_account_month_history','rcm_account_charge_history','rcm_account_rent_history','rcm_account_event_history','rcm_account_entry_history','rcm_account_budget_history']
        result=db.session.scalar(sql("SELECT count(*) FROM pg_trigger WHERE tgname=ANY(:names) AND tgenabled='O' AND NOT tgisinternal AND tgrelid IN (SELECT c.oid FROM pg_class c JOIN pg_namespace n ON n.oid=c.relnamespace WHERE n.nspname='public' AND c.relname=ANY(:tables))"),dict(names=names,tables=list(required)))==6
    g.rcm_accounts_ready=result
    return result


def require_ready():
    if not ready():abort(503,description='Accounts storage awaits separately approved migration 016. No financial records have been changed.')


def period_value(value):
    try:
        if len(value or '')!=7:raise ValueError()
        result=date.fromisoformat(value+'-01')
        if not 2000<=result.year<=2100:raise ValueError()
        return result
    except (ValueError,TypeError):abort(400,description='Select a valid month and year.')


def end_of(period):return period.replace(day=monthrange(period.year,period.month)[1])
def next_month(period):return date(period.year+(period.month==12),period.month%12+1,1)
def cash(value):return None if value is None else format(value,'.2f')


def cached_read(function):
    @wraps(function)
    def wrapped(*args):
        if request.method!='GET':return function(*args)
        cache=getattr(g,'rcm_financial_reads',None)
        if cache is None:cache={};g.rcm_financial_reads=cache
        key=(function.__name__,tuple(getattr(arg,'id',arg) for arg in args))
        if key not in cache:cache[key]=function(*args)
        return deepcopy(cache[key])
    return wrapped


@cached_read
def month_row(home_id,period):
    row=db.session.execute(sql('SELECT * FROM {schema}.retirement_account_month WHERE organisation_id=:home AND period=:period'),dict(home=home_id,period=period)).mappings().one_or_none()
    return dict(row) if row else None


def currency_for(home,period):
    saved=month_row(home.id,period)
    if saved:return saved['currency']
    _,currency=home_currency(home)
    if not currency:abort(409,description='Confirm the home country/currency in Home Administration before capturing finances.')
    return currency


@cached_read
def expected_rows(home_id,period):
    saved=month_row(home_id,period)
    if saved:
        return [dict(r) for r in db.session.execute(sql('SELECT resident_id,reference,resident_name,amount FROM {schema}.retirement_account_charge WHERE organisation_id=:home AND period=:period ORDER BY reference'),dict(home=home_id,period=period)).mappings()]
    return [dict(r) for r in db.session.execute(sql("""SELECT id AS resident_id,reference,trim(first_names||' '||COALESCE(surname,'')) AS resident_name,
        monthly_contribution AS amount,contribution_currency FROM {schema}.retirement_resident
        WHERE organisation_id=:home AND status='Active' AND (admission_date IS NULL OR admission_date<=:end) ORDER BY reference"""),dict(home=home_id,end=end_of(period))).mappings()]


@cached_read
def rent_at(home_id,period,currency):
    row=db.session.execute(sql('SELECT amount,currency FROM {schema}.retirement_account_rent WHERE organisation_id=:home AND effective_period<=:period ORDER BY effective_period DESC,id DESC LIMIT 1'),dict(home=home_id,period=period)).mappings().one_or_none()
    if row and row['currency']!=currency:abort(409,description='The rent commitment uses a different saved currency. Review it explicitly; no conversion is assumed.')
    return row['amount'] if row else None


@cached_read
def entries(home_id,period,kind):
    return [dict(r) for r in db.session.execute(sql('SELECT * FROM {schema}.retirement_account_entry WHERE organisation_id=:home AND period=:period AND kind=:kind AND voided_at IS NULL ORDER BY payment_date,id'),dict(home=home_id,period=period,kind=kind)).mappings()]


@cached_read
def contributions(home,period):
    currency=currency_for(home,period);rows=expected_rows(home.id,period)
    payments={r['resident_id']:r['amount'] for r in db.session.execute(sql("SELECT resident_id,sum(amount) AS amount FROM {schema}.retirement_account_entry WHERE organisation_id=:home AND category='contributions' AND allocation_period=:period AND payment_date<=:end AND voided_at IS NULL GROUP BY resident_id"),dict(home=home.id,period=period,end=end_of(period))).mappings()}
    for row in rows:
        if row.get('amount') is not None and row.get('contribution_currency',currency)!=currency:
            abort(409,description='A Resident Register contribution uses a different currency. Review the saved contribution; no conversion is assumed.')
        paid=payments.get(row['resident_id'],ZERO);expected=row['amount']
        row.update(received=paid,outstanding=max(expected-paid,ZERO) if expected is not None else None,
                   credit=max(paid-expected,ZERO) if expected is not None else None)
    return rows


def prior_balances(home,period):
    """Earlier contribution balances, including inactive residents; no new charges."""
    charges=list(db.session.execute(sql("""SELECT c.resident_id,r.reference,
        trim(r.first_names||' '||COALESCE(r.surname,'')) AS resident_name,
        sum(c.amount) AS expected,count(*) FILTER(WHERE c.amount IS NULL) AS unknown,
        array_agg(DISTINCT m.currency) AS currencies
        FROM {schema}.retirement_account_charge c
        JOIN {schema}.retirement_account_month m USING(organisation_id,period)
        JOIN {schema}.retirement_resident r ON r.id=c.resident_id AND r.organisation_id=c.organisation_id
        WHERE c.organisation_id=:home AND c.period<:period GROUP BY c.resident_id,r.reference,r.first_names,r.surname ORDER BY r.reference"""),dict(home=home.id,period=period)).mappings())
    payments={r['resident_id']:r['amount'] for r in db.session.execute(sql("SELECT resident_id,sum(amount) AS amount FROM {schema}.retirement_account_entry WHERE organisation_id=:home AND category='contributions' AND allocation_period<:period AND payment_date<=:end AND voided_at IS NULL GROUP BY resident_id"),dict(home=home.id,period=period,end=end_of(period))).mappings()}
    result=[];currency=currency_for(home,period)
    for row in charges:
        if row['currencies']!=[currency]:abort(409,description='Earlier contributions use another currency. No combined arrears or conversion is assumed.')
        balance=(row['expected'] or ZERO)-payments.get(row['resident_id'],ZERO)
        if row['unknown'] or balance:
            result.append(dict(resident_id=row['resident_id'],reference=row['reference'],resident_name=row['resident_name'],balance=None if row['unknown'] else balance))
    return result


def rent_obligations(home_id,period,currency):
    schedules=[dict(r) for r in db.session.execute(sql('SELECT * FROM {schema}.retirement_account_rent WHERE organisation_id=:home AND effective_period<=:period ORDER BY effective_period,id'),dict(home=home_id,period=period)).mappings()]
    budgets={r['period']:r['amount'] for r in db.session.execute(sql("SELECT period,amount FROM {schema}.retirement_account_budget WHERE organisation_id=:home AND category='rent' AND period<=:period"),dict(home=home_id,period=period)).mappings()}
    paid={r['allocation_period']:r['amount'] for r in db.session.execute(sql("SELECT allocation_period,sum(amount) AS amount FROM {schema}.retirement_account_entry WHERE organisation_id=:home AND category='rent' AND payment_date<=:end AND allocation_period<=:period AND voided_at IS NULL GROUP BY allocation_period"),dict(home=home_id,period=period,end=end_of(period))).mappings()}
    starts=[r['effective_period'] for r in schedules]+list(budgets)
    start=min(starts) if starts else period;prior=ZERO;current=None;current_paid=paid.get(period,ZERO)
    while start<=period:
        eligible=[r for r in schedules if r['effective_period']<=start]
        row=eligible[-1] if eligible else None
        if row and row['currency']!=currency:abort(409,description='Rent history contains another currency. Separate historical currency records require review; no amounts were combined.')
        amount=budgets[start] if start in budgets else row['amount'] if row else None
        if start==period:current=amount
        elif amount is not None:prior+=max(amount-paid.get(start,ZERO),ZERO)
        start=next_month(start)
    return dict(commitment=current,paid=current_paid,current_outstanding=max(current-current_paid,ZERO) if current is not None else None,prior_arrears=prior,total_outstanding=prior+max((current or ZERO)-current_paid,ZERO))


def monthly_report(home,period):
    currency=currency_for(home,period);residents=contributions(home,period)
    budgets={r['category']:r['amount'] for r in db.session.execute(sql('SELECT category,amount FROM {schema}.retirement_account_budget WHERE organisation_id=:home AND period=:period'),dict(home=home.id,period=period)).mappings()}
    expected=sum((r['amount'] for r in residents if r['amount'] is not None),ZERO)
    budgets['contributions']=expected
    if 'rent' not in budgets:budgets['rent']=rent_at(home.id,period,currency)
    income=entries(home.id,period,'income');expense=entries(home.id,period,'expense')
    actual={}
    for entry in income+expense:
        if entry['currency']!=currency:abort(409,description='A financial entry has a different saved currency; no conversion or combined total is permitted.')
        actual[entry['category']]=actual.get(entry['category'],ZERO)+entry['amount']
    def section(options,expense=False):
        values=[]
        for key,label in options:
            b=budgets.get(key);a=actual.get(key,ZERO if key=='contributions' else None)
            variance=None if b is None or a is None else b-a if expense else a-b
            values.append(dict(category=key,label=label,budget=cash(b),actual=cash(a),variance=cash(variance)))
        return values
    bi=sum((budgets.get(k) for k,_ in INCOME if budgets.get(k) is not None),ZERO)
    be=sum((budgets.get(k) for k,_ in EXPENSE if budgets.get(k) is not None),ZERO)
    ai=sum((r['amount'] for r in income),ZERO);ae=sum((r['amount'] for r in expense),ZERO)
    rent=rent_obligations(home.id,period,currency)
    return dict(home_id=home.id,home_name=home.name,period=period.strftime('%Y-%m'),currency=currency,kind='monthly',
        title='Monthly Income & Expenditure',income=section(INCOME),expenditure=section(EXPENSE,True),
        total_income=dict(budget=cash(bi),actual=cash(ai),variance=cash(ai-bi)),
        total_expenditure=dict(budget=cash(be),actual=cash(ae),variance=cash(be-ae)),
        net=dict(budget=cash(bi-be),actual=cash(ai-ae),variance=cash((ai-ae)-(bi-be))),
        unknown_contributions=sum(r['amount'] is None for r in residents),saved_month=bool(month_row(home.id,period)),
        rent={k:cash(v) for k,v in rent.items()},budget_incomplete=any(budgets.get(k) is None for k,_ in INCOME[1:]+EXPENSE))


def resident_statement(home,period,resident_id):
    resident=db.session.execute(sql("SELECT id,reference,trim(first_names||' '||COALESCE(surname,'')) AS name FROM {schema}.retirement_resident WHERE organisation_id=:home AND id=:resident"),dict(home=home.id,resident=resident_id)).mappings().one_or_none()
    if not resident:abort(404)
    currency=currency_for(home,period)
    charges=list(db.session.execute(sql('SELECT c.*,m.currency FROM {schema}.retirement_account_charge c JOIN {schema}.retirement_account_month m USING(organisation_id,period) WHERE c.organisation_id=:home AND c.resident_id=:resident AND c.period<=:period ORDER BY c.period'),dict(home=home.id,resident=resident_id,period=period)).mappings())
    receipts=list(db.session.execute(sql("SELECT * FROM {schema}.retirement_account_entry WHERE organisation_id=:home AND resident_id=:resident AND category='contributions' AND payment_date<=:end AND voided_at IS NULL ORDER BY payment_date,id"),dict(home=home.id,resident=resident_id,end=end_of(period))).mappings())
    if any(r['currency']!=currency for r in charges+receipts):abort(409,description='This resident history contains multiple saved currencies. No conversion or combined balance is assumed.')
    if not charges:abort(409,description='No saved contribution months exist for this resident. Save expected contributions in Income first; no zero balance is assumed.')
    rows=[dict(date=r['period'],order=0,description='Expected contribution '+r['period'].strftime('%Y-%m'),reference=r['reference'],debit=r['amount'],credit=None) for r in charges]
    rows += [dict(date=r['payment_date'],order=r['id'],description='Receipt allocated to '+r['allocation_period'].strftime('%Y-%m'),reference=r['reference'] or '',debit=None,credit=r['amount']) for r in receipts]
    rows.sort(key=lambda r:(r['date'],r['order']));balance=ZERO;unknown=False
    for row in rows:
        if row['order']==0 and row['debit'] is None:unknown=True
        balance+=(row['debit'] or ZERO)-(row['credit'] or ZERO)
        row.update(date=row['date'].isoformat(),debit=cash(row['debit']),credit=cash(row['credit']),balance=None if unknown else cash(balance))
    return dict(home_id=home.id,home_name=home.name,period=period.strftime('%Y-%m'),currency=currency,kind='resident',
        title='Resident Statement',resident_reference=resident['reference'],resident_name=resident['name'],rows=rows,
        balance=None if unknown else cash(balance),unknown_contributions=unknown)
