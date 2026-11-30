"""SUPERSEDED source adapter retained as historical development evidence.

World Bank PA.NUS.PRVT.PP is LCU per international dollar. ECB quotes
currency units per EUR. Adapt these to the existing global calculator contract.
"""
from datetime import date
from decimal import Decimal
import xml.etree.ElementTree as ET
from .country_prices import PricingError, AIT_MINIMUM_ZAR_CENTS
from .quarterly_prices import calculate

INDICATOR = 'PA.NUS.PRVT.PP'
WB_URL = 'https://api.worldbank.org/v2/country/all/indicator/PA.NUS.PRVT.PP?format=json&mrnev=1&per_page=20000'
ECB_URL = 'https://www.ecb.europa.eu/stats/eurofxref/eurofxref-daily.xml'


def prepare_review(ppp_data, country_data, ecb_xml, scope, *, subject_id,
                   reference_country, reference_zar_cents, policy_version,
                   policy_date, retrieval_date):
    raise PricingError('World Bank PPP proposals are superseded. Use the approved local-base/FX policy.')
    observed = date.fromisoformat(retrieval_date)
    date.fromisoformat(policy_date)
    countries = {r['alpha2']:r for r in scope if r['is_active']}
    if reference_country not in countries or countries[reference_country]['currency'] != 'ZAR':
        raise PricingError('The approved reference country must have ZAR as its reference currency.')
    iso3_to_iso2 = {r['id']:r['iso2Code'] for r in country_data[1] if r['region']['id'] != 'NA'}
    ppp = {}
    for row in ppp_data[1]:
        if row['indicator']['id'] != INDICATOR:
            raise PricingError('Unexpected World Bank indicator.')
        cc = iso3_to_iso2.get(row['countryiso3code'])
        if not cc or row['value'] is None:
            continue
        value = Decimal(str(row['value']))
        if not value.is_finite() or value <= 0 or int(row['date']) > observed.year:
            continue
        if cc not in ppp or int(row['date']) > int(ppp[cc]['year']):
            ppp[cc] = dict(value=value,year=row['date'])
    if reference_country not in ppp:
        raise PricingError('Reference-country PPP observation is unavailable.')
    root = ET.fromstring(ecb_xml)
    observations = [node for node in root.iter() if 'time' in node.attrib
                    and date.fromisoformat(node.attrib['time']) <= observed]
    if not observations:
        raise PricingError('No published ECB observation is available on the retrieval date.')
    latest = max(observations,key=lambda n:n.attrib['time'])
    fx_date = latest.attrib['time']
    per_euro = {'EUR':Decimal(1)}
    for node in latest.iter():
        if 'currency' in node.attrib and 'rate' in node.attrib:
            rate = Decimal(node.attrib['rate'])
            if rate.is_finite() and rate > 0:
                per_euro[node.attrib['currency']] = rate
    if 'ZAR' not in per_euro:
        raise PricingError('ECB ZAR settlement reference is unavailable.')
    ref = ppp[reference_country]
    rows=[];engine_countries={}
    for cc,country in sorted(countries.items()):
        currency=country['currency'];factor=ppp.get(cc)
        row=dict(country=cc,name=country['name'],currency=currency,
            status='awaiting_admin_review',flags=[],policy_version=policy_version,
            retrieval_date=retrieval_date,ppp_indicator=INDICATOR,
            ppp_observation_year=factor['year'] if factor else None,
            ppp_value=str(factor['value']) if factor else None,
            reference_ppp_year=ref['year'],reference_ppp_value=str(ref['value']),
            fx_observation_date=fx_date,fx_units_per_eur=str(per_euro[currency]) if currency in per_euro else None,
            ecb_zar_per_eur=str(per_euro['ZAR']),local_cents=None,zar_cents=None,minimum_applied=False)
        if factor is None:row['flags'].append('World Bank private-consumption PPP unavailable')
        if currency not in per_euro:row['flags'].append('ECB currency reference unavailable')
        if factor is None or currency not in per_euro:
            row['status']='requires_admin_review_missing_data';rows.append(row);continue
        fx_to_zar=per_euro['ZAR']/per_euro[currency]
        relative_ppp=factor['value']/ref['value']
        # Existing engine uses a relative ZAR target, then divides by FX.
        multiplier=relative_ppp*fx_to_zar
        source=f'Global Pricing Policy {policy_version}; World Bank {INDICATOR} {cc}:{factor["year"]}, {reference_country}:{ref["year"]}; ECB:{fx_date}; retrieved:{retrieval_date}'
        engine_countries[cc]=dict(currency=currency,ppp_multiplier=str(multiplier),
            fx_to_zar=str(fx_to_zar),source=source,as_of=fx_date)
        row['fx_to_zar']=str(fx_to_zar)
        if factor['year'] != ref['year']:
            row['flags'].append('Latest PPP observation years differ; Admin review required')
        rows.append(row)
    engine_policy=dict(source=f'Global Pricing Policy {policy_version}, proposed for Admin approval',
        as_of=policy_date,products=[dict(subject_id=subject_id,product='programme',base_zar_cents=reference_zar_cents)],
        countries=engine_countries)
    proposal=calculate(engine_policy,[])  # Offline draft is never a live current-price snapshot.
    quotes={r['country']:r for r in proposal['entries']}
    for row in rows:
        if row['country'] in quotes:
            quote=quotes[row['country']]
            row.update({k:quote[k] for k in ('local_cents','zar_cents','minimum_applied')})
    reference=quotes.get(reference_country)
    if not reference or reference['currency']!='ZAR' or reference['local_cents']!=reference_zar_cents or reference['zar_cents']!=reference_zar_cents:
        raise PricingError('Reference-country quote does not match the approved intended reference.')
    return dict(status='draft_not_published',policy_version=policy_version,policy_date=policy_date,
        retrieval_date=retrieval_date,subject_id=subject_id,reference_country=reference_country,
        reference_zar_cents=reference_zar_cents,minimum_zar_cents=AIT_MINIMUM_ZAR_CENTS,
        source_urls=dict(ppp=WB_URL,fx=ECB_URL),world_bank_last_updated=ppp_data[0].get('lastupdated'),
        ecb_observation_date=fx_date,reference_ppp_year=ref['year'],reference_ppp_value=str(ref['value']),
        engine_policy=engine_policy,publication_ready=False,
        publication_blockers=['Admin policy/price approval required','Reconcile country/currency scope and current price versions with production before publication',
                              'Missing-data countries must remain unpublished pending review','Global review schema not confirmed deployed; no migration is authorised'],
        rows=rows)
