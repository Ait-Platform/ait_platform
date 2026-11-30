"""Offline local-base FX review; no database, app factory or publication access."""
import argparse
from datetime import date
from decimal import Decimal
import hashlib
import importlib
import json
from pathlib import Path
import sys
import types
import xml.etree.ElementTree as ET


def main():
    parser=argparse.ArgumentParser()
    parser.add_argument('--sources',type=Path,required=True)
    parser.add_argument('--output',type=Path,required=True)
    parser.add_argument('--subject-id',type=int,required=True)
    parser.add_argument('--product',default='programme')
    parser.add_argument('--base-local',required=True)
    parser.add_argument('--retrieval-date',required=True)
    args=parser.parse_args()
    observed=date.fromisoformat(args.retrieval_date)
    if args.output.exists():raise SystemExit('Refusing to overwrite an existing review.')
    root=Path(__file__).resolve().parents[1]
    package=types.ModuleType('ait_local_review');package.__path__=[str(root/'app/payments')]
    sys.modules['ait_local_review']=package
    pricing=importlib.import_module('ait_local_review.quarterly_prices')
    money=importlib.import_module('ait_local_review.country_prices')
    xml=(args.sources/'ecb_daily.xml').read_bytes()
    manifest=json.loads((args.sources/'retrieval_manifest.json').read_text(encoding='utf-8'))
    entry=next(r for r in manifest if r['file']=='ecb_daily.xml')
    if entry['sha256']!=hashlib.sha256(xml).hexdigest() or entry['retrieval_date']!=args.retrieval_date:
        raise SystemExit('Retained FX provenance mismatch.')
    snapshots=[n for n in ET.fromstring(xml).iter() if 'time' in n.attrib and date.fromisoformat(n.attrib['time'])<=observed]
    latest=max(snapshots,key=lambda n:n.attrib['time'])
    rates={'EUR':Decimal(1)}
    rates.update({n.attrib['currency']:Decimal(n.attrib['rate']) for n in latest.iter() if 'currency' in n.attrib})
    zar=rates['ZAR']
    if not zar.is_finite() or zar<=0:raise SystemExit('Invalid settlement FX.')
    ref=(args.sources/'ait_country_currency_reference.json').read_bytes()
    scope=json.loads(ref)
    countries={}; flagged=[]
    for country in scope['countries']:
        if not country['is_active']:continue
        currency=country['currency'];fx=rates.get(currency)
        if fx is None or not fx.is_finite() or fx<=0:
            flagged.append(dict(country=country['alpha2'],currency=currency,status='requires_admin_fx_review'))
            continue
        countries[country['alpha2']]=dict(currency=currency,fx_to_zar=str(zar/fx),source=entry['url'],as_of=latest.attrib['time'])
    policy=dict(source='AIT definitive local-base/FX standard 2026-11-30',as_of=args.retrieval_date,
        products=[dict(subject_id=args.subject_id,product=args.product,base_local_cents=money.money_to_cents(args.base_local))],countries=countries)
    proposal=pricing.calculate(policy,[])
    review=dict(status='offline_draft_only',publication_ready=False,policy=policy,proposal=proposal,
        missing_fx=flagged,country_scope_source=scope['source'],country_scope_sha256=hashlib.sha256(ref).hexdigest(),
        fx_provenance=entry,notes=['Production country scope and current-price baseline must be reconciled before Admin publication.','No World Bank PPP factors used.'])
    args.output.parent.mkdir(parents=True,exist_ok=True)
    with args.output.open('x',encoding='utf-8') as stream:json.dump(review,stream,indent=2);stream.write('\n')
    print('Offline draft:',len(proposal['entries']),'calculated;',len(flagged),'missing FX; no publication.')


if __name__=='__main__':main()
