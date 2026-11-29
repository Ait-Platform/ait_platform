"""Canonical, same-origin continuations for RCM onboarding and home-list shared-auth paths."""
from urllib.parse import urlsplit
from flask import request


def rcm_auth_destination(value):
    if not isinstance(value,str) or not value or any(ord(c)<32 for c in value) or '\\' in value:return None
    if value.startswith('//'):return None
    try:target=urlsplit(value);origin=urlsplit(request.host_url)
    except ValueError:return None
    if target.scheme or target.netloc:
        if target.scheme not in ('http','https') or target.netloc!=origin.netloc:return None
    if target.path not in ('/retire/register','/retire/other','/retire/entry','/retire/commercial'):return None
    return target.path
