"""Build an OFFLINE review artifact using the existing Global Pricing Engine.
No database URL, application factory, migration, publication or payment access.
"""
import argparse
import csv
from decimal import Decimal
import hashlib
import importlib
import json
from pathlib import Path
import sys
import types


def main():
    parser=argparse.ArgumentParser()
    parser.add_argument('--sources',type=Path,required=True)
    parser.add_argument('--output',type=Path,required=True)
    parser.add_argument('--subject-id',type=int,required=True)
    parser.add_argument('--reference-country',required=True)
    parser.add_argument('--reference-zar-cents',type=int,required=True)
    parser.add_argument('--policy-version',required=True)
    parser.add_argument('--policy-date',required=True)
    parser.add_argument('--retrieval-date',required=True)
    args=parser.parse_args()
    outputs=[args.output.with_suffix(ext) for ext in ('.json','.csv')]
    if any(p.exists() for p in outputs):
        raise SystemExit('Refusing to overwrite an existing review artifact.')
    root=Path(__file__).resolve().parents[1]
    package=types.ModuleType('ait_review');package.__path__=[str(root/'app/payments')]
    sys.modules['ait_review']=package
    adapter=importlib.import_module('ait_review.ppp_policy')
    manifest=json.loads((args.sources/'retrieval_manifest.json').read_text(encoding='utf-8'))
    expected_files={'world_bank_ppp.json','world_bank_countries.json','ecb_daily.xml'}
    if {item['file'] for item in manifest} != expected_files or len(manifest)!=len(expected_files):
        raise SystemExit('Unexpected source manifest coverage.')
    for item in manifest:
        if item['retrieval_date'] != args.retrieval_date:
            raise SystemExit('Retrieval date does not match retained source provenance.')
        if hashlib.sha256((args.sources/item['file']).read_bytes()).hexdigest()!=item['sha256']:
            raise SystemExit('Source checksum mismatch: '+item['file'])
    def read(name):return json.loads((args.sources/name).read_text(encoding='utf-8'),parse_float=Decimal)
    ref=read('ait_country_currency_reference.json')
    review=adapter.prepare_review(read('world_bank_ppp.json'),read('world_bank_countries.json'),
        (args.sources/'ecb_daily.xml').read_bytes(),ref['countries'],subject_id=args.subject_id,
        reference_country=args.reference_country,reference_zar_cents=args.reference_zar_cents,
        policy_version=args.policy_version,policy_date=args.policy_date,retrieval_date=args.retrieval_date)
    review['country_scope_source']=ref['source']
    review['source_manifest']=manifest
    review['country_scope_sha256']=hashlib.sha256((args.sources/'ait_country_currency_reference.json').read_bytes()).hexdigest()
    args.output.parent.mkdir(parents=True,exist_ok=True)
    with outputs[0].open('x',encoding='utf-8') as f:json.dump(review,f,indent=2);f.write('\n')
    columns=['country','name','currency','status','local_amount','zar_amount','minimum_applied',
        'ppp_value','ppp_observation_year','reference_ppp_value','reference_ppp_year',
        'fx_units_per_eur','ecb_zar_per_eur','fx_to_zar','fx_observation_date',
        'retrieval_date','policy_version','flags']
    with outputs[1].open('x',newline='',encoding='utf-8-sig') as f:
        writer=csv.DictWriter(f,fieldnames=columns);writer.writeheader()
        for row in review['rows']:
            out={k:row.get(k) for k in columns}
            out['local_amount']='' if row['local_cents'] is None else format(Decimal(row['local_cents'])/100,'.2f')
            out['zar_amount']='' if row['zar_cents'] is None else format(Decimal(row['zar_cents'])/100,'.2f')
            out['flags']='; '.join(row['flags']);writer.writerow(out)
    calculated=sum(r['local_cents'] is not None for r in review['rows'])
    print(f'Draft only: {calculated} calculated; {len(review["rows"])-calculated} flagged for Admin review.')
    print('No current prices, token rules or production records changed.')

if __name__=='__main__':main()
