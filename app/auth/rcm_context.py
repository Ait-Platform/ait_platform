"""Canonical, same-origin continuations for RCM onboarding and home-list shared-auth paths."""
from urllib.parse import urlsplit, parse_qs, urlencode
import re
from flask import request


def rcm_auth_destination(value):
    if not isinstance(value,str) or not value or any(ord(c)<32 for c in value) or '\\' in value:return None
    if value.startswith('//'):return None
    try:target=urlsplit(value);origin=urlsplit(request.host_url)
    except ValueError:return None
    if target.scheme or target.netloc:
        if target.scheme not in ('http','https') or target.netloc!=origin.netloc:return None
    if target.path=='/retire/payments/return':
        query=parse_qs(target.query,keep_blank_values=True)
        if set(query)=={'reference'} and len(query['reference'])==1 and re.fullmatch(r'rcm-[0-9a-f]{32}',query['reference'][0]):
            return target.path+'?'+urlencode({'reference':query['reference'][0]})
        return None
    if target.path not in ('/retire/setup-country','/retire/dashboard','/retire/setup-home','/retire/my-homes','/retire/register','/retire/other','/retire/join','/retire/waiting-room','/retire/entry','/retire/commercial'):return None
    if target.path in ('/retire/setup-country','/retire/setup-home') and parse_qs(target.query,keep_blank_values=True).get('new')==['1']:
        return target.path+'?new=1'
    return target.path


def rcm_payment_snapshot(value, country):
    """Only public server-issued commercial terms may cross a fresh session.

    This is not payment authority. The order adapter revalidates current stored
    prices before accepting these terms, and verification uses durable orders.
    """
    from decimal import Decimal
    keys={'subject_id','subject','country_code','local_currency','local_cents',
          'settlement_currency','amount_cents','price_id','price_version','tokens'}
    if not isinstance(value,dict) or set(value)!=keys:return None
    if value['subject_id']!=46 or value['subject']!='retire' or value['country_code']!=country:return None
    if not isinstance(country,str) or len(country)!=2 or not country.isascii() or not country.isalpha():return None
    for key in ('local_cents','amount_cents','price_id','price_version'):
        if type(value[key]) is not int or value[key]<=0:return None
    if value['settlement_currency']!='ZAR' or value['amount_cents']<2000:return None
    currency=value['local_currency']
    if not isinstance(currency,str) or len(currency)!=3 or not currency.isascii() or not currency.isalpha():return None
    if value['tokens']!=str(Decimal(value['local_cents'])/100):return None
    return dict(value)
