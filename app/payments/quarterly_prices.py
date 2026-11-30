"""Quarterly draft calculation and explicit Admin publication, never auto-publish.

An approved policy must supply PPP factors and dated FX sources. No economic
factor, programme fee or country is invented by the scheduled job.
"""
import hashlib
import json
from datetime import date
from decimal import Decimal, InvalidOperation, ROUND_HALF_UP, ROUND_CEILING
from uuid import uuid4
from sqlalchemy import text
from .country_prices import PricingError, validate_transaction, save_country_prices, AIT_MINIMUM_ZAR_CENTS

def period_for(day):
    return f"{day.year}-Q{(day.month-1)//3+1}"

def fingerprint(rows):
    return hashlib.sha256(json.dumps(rows,sort_keys=True,separators=(',',':')).encode()).hexdigest()

def current_rows(session):
    return [dict(r) for r in session.execute(text("""SELECT id,subject_id,country_code,local_currency,
        local_amount_cents,zar_amount_cents,price_version,
        COALESCE(to_jsonb(p)->>'product_code','programme') AS product
        FROM subject_country_price p WHERE is_active=true ORDER BY subject_id,country_code,id""")).mappings()]

def calculate(policy, baseline):
    """Pure proposal from an explicit Admin-approved reference/PPP/FX policy."""
    try:
        if set(policy) != {'source','as_of','products','countries'} or not policy['source']:
            raise PricingError('Provide policy source, date, products and countries.')
        date.fromisoformat(policy['as_of'])
        if not policy['products'] or not policy['countries']:
            raise PricingError('Approved PPP products and country factors are required.')
        entries=[];seen=set()
        for product in policy['products']:
            if set(product)!={'subject_id','product','base_zar_cents'}:
                raise PricingError('Provide explicit programme, product and base ZAR cents.')
            if type(product['subject_id']) is not int or product['subject_id']<=0 or product['product'] not in ('programme','wallet_topup','subscription','registration','subtopic','meter_base','meter_extra'):
                raise PricingError('Select an explicit supported programme/product.')
            if product['product'] != 'meter_extra':
                validate_transaction(product['base_zar_cents'],'ZAR')
            for cc,country in policy['countries'].items():
                if len(cc)!=2 or not cc.isalpha() or cc!=cc.upper() or set(country)!={'currency','ppp_multiplier','fx_to_zar','source','as_of'}:
                    raise PricingError('Provide explicit country PPP/FX provenance.')
                date.fromisoformat(country['as_of'])
                factor=Decimal(str(country['ppp_multiplier']));fx=Decimal(str(country['fx_to_zar']))
                if not factor.is_finite() or not fx.is_finite() or factor<=0 or fx<=0 or not country['source']:
                    raise PricingError('Positive finite PPP/FX values and sources are required.')
                # Reference ZAR price times approved relative purchasing power;
                # FX then expresses that target in the country's local currency.
                local=int((Decimal(product['base_zar_cents'])*factor/fx).quantize(Decimal(1),rounding=ROUND_HALF_UP))
                zar=int((Decimal(local)*fx).quantize(Decimal(1),rounding=ROUND_HALF_UP))
                minimum_applied = False
                if product['product'] != 'meter_extra':
                    if zar < AIT_MINIMUM_ZAR_CENTS:
                        # Proposed prices only: publish still requires explicit Admin approval.
                        local = int((Decimal(AIT_MINIMUM_ZAR_CENTS)/fx).to_integral_value(rounding=ROUND_CEILING))
                        zar = int((Decimal(local)*fx).quantize(Decimal(1),rounding=ROUND_HALF_UP))
                        minimum_applied = True
                    validate_transaction(zar,'ZAR')
                if local<=0 or len(country['currency'])!=3:
                    raise PricingError('Country currency/amount requires review.')
                key=(product['subject_id'],product['product'],cc)
                if key in seen:
                    raise PricingError('Duplicate programme/product/country in policy.')
                seen.add(key)
                entries.append(dict(subject_id=product['subject_id'],product=product['product'],country=cc,
                    currency=country['currency'],local_cents=local,zar_cents=zar,minimum_applied=minimum_applied))
        return dict(baseline=baseline,baseline_hash=fingerprint(baseline),entries=entries)
    except (InvalidOperation, KeyError, TypeError, ValueError) as exc:
        if isinstance(exc,PricingError):raise
        raise PricingError('Invalid quarterly PPP policy; no prices were changed.') from exc

def create_due_review(session, day=None):
    day=day or date.today()
    policy=session.execute(text('SELECT version,policy FROM global_pricing_policy ORDER BY version DESC LIMIT 1')).mappings().one_or_none()
    if policy is None:
        raise PricingError('Admin must approve a dated PPP/FX policy before recalculation.')
    period=period_for(day)
    session.execute(text("SELECT pg_advisory_xact_lock(hashtextextended('ait-quarterly-pricing',0))"))
    proposal=calculate(policy['policy'],current_rows(session))
    old=session.scalar(text('SELECT id FROM global_pricing_review WHERE period=:period AND policy_version=:v AND baseline_hash=:hash'),{'period':period,'v':policy['version'],'hash':proposal['baseline_hash']})
    if old:return old
    identity=str(uuid4())
    session.execute(text("""INSERT INTO global_pricing_review(id,period,policy_version,baseline_hash,policy,proposal)
        VALUES (:id,:period,:v,:hash,CAST(:policy AS json),CAST(:proposal AS json))"""),
        dict(id=identity,period=period,v=policy['version'],hash=proposal['baseline_hash'],policy=json.dumps(policy['policy']),proposal=json.dumps(proposal)))
    return identity

def publish_review(session, identity, admin_id):
    """Caller must enforce authenticated Admin, CSRF and an explicit confirmation."""
    session.execute(text("SELECT pg_advisory_xact_lock(hashtextextended('ait-quarterly-pricing',0))"))
    review=session.execute(text('SELECT * FROM global_pricing_review WHERE id=:id FOR UPDATE'),{'id':identity}).mappings().one_or_none()
    if review is None or review['status']!='draft':
        raise PricingError('Select an unpublished draft.')
    if session.scalar(text('SELECT max(version) FROM global_pricing_policy'))!=review['policy_version']:
        raise PricingError('Policy changed. Recalculate before publication.')
    # Same locks as manual writer; prevents drift between comparison and writes.
    for sid in sorted({r['subject_id'] for r in review['proposal']['entries']}):
        session.execute(text('SELECT pg_advisory_xact_lock(hashtextextended(:key,0))'),{'key':'ait-country-price:'+str(sid)})
    if fingerprint(current_rows(session))!=review['proposal']['baseline_hash']:
        raise PricingError('Current prices changed. Recalculate before publication.')
    for entry in review['proposal']['entries']:
        cc=entry['country']
        ref=session.scalar(text('SELECT currency FROM ref_country_currency WHERE alpha2=:cc AND is_active=true'),{'cc':cc})
        if ref!=entry['currency']:
            raise PricingError('Country currency changed. Review the draft.')
        save_country_prices(session,entry['subject_id'],{cc:Decimal(entry['local_cents'])/100},
            product=entry['product'],settlement_amounts={cc:entry['zar_cents']})
    session.execute(text("UPDATE global_pricing_review SET status='published',approved_by=:uid,approved_at=now() WHERE id=:id"),{'uid':admin_id,'id':identity})
