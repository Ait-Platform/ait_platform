"""RCM token quantities only. Never quotes money, charges wallets or counts residents."""
import calendar
from copy import deepcopy
from datetime import date,datetime
from decimal import Decimal,InvalidOperation,localcontext
from fractions import Fraction
import json

KEY='rcm_token_pricing_v1'
DEFAULTS=dict(initial_tokens='100',year_one='1.0000',year_two='1.5000',annual_increase='0.05',minimum_monthly='50')
LABELS=dict(initial_tokens='Initial purchase and full wallet credit (tokens)',year_one='Year 1 tokens per resident/month',year_two='Year 2 tokens per resident/month',annual_increase='Annual increase from year 3 (fraction)',minimum_monthly='Minimum monthly tokens per home')
BLOCKER='New home purchases remain blocked until the approved home-payment schema and global pricing/Paystack configuration are available. No home, payment obligation or token credit has been created.'


def validate(values):
    if set(values)!=set(DEFAULTS):raise ValueError('Provide all RCM token parameters.')
    result={}
    for key,value in values.items():
        try:amount=Decimal(str(value))
        except InvalidOperation:raise ValueError('Enter finite decimal token parameters.') from None
        if not amount.is_finite() or amount<0 or amount>1000000 or amount.as_tuple().exponent < -8:
            raise ValueError('Use non-negative finite values with up to eight decimal places.')
        if key in ('initial_tokens','minimum_monthly') and amount<=0:raise ValueError('Purchase and minimum quantities must be positive.')
        if key=='annual_increase' and amount>1:raise ValueError('Annual increase must be between 0 and 1.')
        if key=='initial_tokens' and amount!=amount.to_integral_value():raise ValueError('Initial purchase must be a whole token quantity.')
        result[key]=str(amount)
    return result


def load_policy():
    from app.extensions import db
    import sqlalchemy as sa
    raw=db.session.execute(sa.text('SELECT value FROM system_settings WHERE key=:key'),{'key':KEY}).scalar()
    if raw is None:return dict(version=1,values=deepcopy(DEFAULTS),history=[])
    policy=json.loads(raw);validate(policy['values'])
    if type(policy['version']) is not int or policy['version']<1:raise ValueError('Invalid RCM pricing version.')
    if not isinstance(policy.get('history'),list):raise ValueError('Invalid RCM pricing history.')
    return policy


def anniversary_year(activated,asof):
    if isinstance(activated,datetime):activated=activated.date()
    if isinstance(asof,datetime):asof=asof.date()
    if not isinstance(activated,date) or not isinstance(asof,date) or asof<activated:raise ValueError('A verified activation date and later billing date are required.')
    years=asof.year-activated.year
    anniversary=date(asof.year,activated.month,min(activated.day,calendar.monthrange(asof.year,activated.month)[1]))
    return years+1-(asof<anniversary)


def resident_rate(activated,asof,values=None):
    values=validate(DEFAULTS if values is None else values)
    year=anniversary_year(activated,asof)
    rate=Fraction(Decimal(values['year_one'] if year==1 else values['year_two']))
    if year>=3:rate*=(1+Fraction(Decimal(values['annual_increase'])))**(year-2)
    return rate


def monthly_tokens(residents,activated,asof,values=None):
    # Only an authoritative operational register may provide a live count.
    # None never means zero. This pure calculator is not an automated biller.
    if isinstance(residents,bool) or not isinstance(residents,int) or residents<0:raise ValueError('An actual non-negative active-resident count is required.')
    values=validate(DEFAULTS if values is None else values)
    total=max(Fraction(Decimal(values['minimum_monthly'])),residents*resident_rate(activated,asof,values))
    with localcontext() as ctx:
        ctx.prec=len(str(total.numerator))+len(str(total.denominator))+8
        return Decimal(total.numerator)/Decimal(total.denominator)
