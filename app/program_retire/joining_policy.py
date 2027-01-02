"""Temporary RCM joining HOLD; existing saved authority is never changed."""
from flask import abort

JOINING_SUSPENDED = True


def require_joining():
    if JOINING_SUSPENDED:
        abort(403, description='Join a Home is temporarily suspended. Existing requests and permissions are preserved. Setup Home remains available.')
