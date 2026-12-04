"""Property Management transaction-based token charges (DISCONTINUED under three-tier monthly pricing).

All separate per-activity token deductions for Property Management have been
discontinued:
  - Property & tenant registration
  - Lease agreements, renewals & addenda
  - Statements of Account (SOA) & METSOA
  - Rental and payment recording
  - Meter registration, meter readings & municipal bill reconciliation
  - Reports, preview, printing, downloading and emailing

All historical ``ait_token_transaction`` and ``bil_utilities_capture_audit``
records remain untouched for audit purposes. Function signatures are preserved
as zero-token no-ops (retaining manager ownership checks) so all callers
continue working without deducting tokens.
"""
import json
from flask import abort
from flask_login import current_user
from sqlalchemy import text
from werkzeug.exceptions import HTTPException
from app.extensions import db

PROGRAM_SLUG = 'billing'
PROGRAM_LABEL = 'Property Management'

METER_AUDIT_KIND = 'pm_token_meter'
RECON_AUDIT_KIND = 'pm_token_recon'
LEASE_AUDIT_KIND = 'pm_token_lease'
ADDENDUM_AUDIT_KIND = 'pm_token_addendum'
SOA_AUDIT_KIND = 'pm_token_soa'

# Legacy central action tariff names retained only for historical reference.
CENTRAL_PM_TARIFFS = (
    ('meter_registration_per_meter', 0),
    ('meter_registration_minimum', 0),
    ('municipal_reconciliation_per_bill', 0),
    ('municipal_reconciliation_minimum', 0),
    ('lease_new_agreement', 0),
    ('lease_renewal', 0),
    ('lease_addendum', 0),
    ('soa_finalisation', 0),
)
CENTRAL_UTILITIES_TARIFFS = CENTRAL_PM_TARIFFS


class InsufficientUtilitiesTokens(HTTPException):
    code = 402
    description = 'Insufficient tokens. Please top up your Wallet & Tokens before saving.'


def _table_exists(name, session=None):
    sess = session or db.session
    return sess.execute(text('SELECT to_regclass(:name)'), {'name': name}).scalar() is not None


def ensure_central_tariffs(session=None):
    """Ensure central three-tier PM pricing tariffs exist in universal_token_tariff."""
    from app.program_pricing import ensure_programme_tier_tariffs
    return ensure_programme_tier_tariffs(PROGRAM_SLUG, session=session or db.session)


def central_utilities_tariffs(session=None, lock=False):
    """Return zero for all discontinued per-activity PM charges."""
    return {action: 0 for action, _ in CENTRAL_PM_TARIFFS}


def _owned_property(property_id, session):
    prop = session.execute(
        text('SELECT id, name, manager_id FROM bil_property WHERE id = :p'),
        {'p': int(property_id)},
    ).mappings().first()
    if not prop or prop['manager_id'] != current_user.id:
        abort(403)
    return prop


def charge_meter_registration(property_id, new_meter_ids, existing_meters_before, session=None):
    """Discontinued: meter registration incurs zero separate token deduction."""
    meter_ids = sorted({int(mid) for mid in (new_meter_ids or ()) if mid is not None})
    if not meter_ids:
        return dict(tokens_charged=0, transaction_id=None, meter_ids=[])
    sess = session or db.session
    _owned_property(property_id, sess)
    return dict(tokens_charged=0, transaction_id=None, meter_ids=meter_ids)


def charge_municipal_reconciliation(
    property_id,
    statement_id,
    account_id,
    account_number,
    period,
    existing_statements_before,
    session=None,
):
    """Discontinued: municipal bill reconciliation incurs zero separate token deduction."""
    sess = session or db.session
    _owned_property(property_id, sess)
    return dict(tokens_charged=0, transaction_id=None, statement_id=int(statement_id))


def charge_lease_finalisation(property_id, draft_id, lease_kind='new_lease', session=None):
    """Discontinued: lease agreements and renewals incur zero separate token deduction."""
    kind = str(lease_kind or 'new_lease').strip().lower()
    if kind not in ('new_lease', 'renewal'):
        abort(400, description='Select New Lease Agreement or Lease Renewal.')
    draft_key = str(draft_id).strip()
    if not draft_key:
        abort(400, description='A saved lease draft is required.')
    sess = session or db.session
    _owned_property(property_id, sess)
    return dict(tokens_charged=0, transaction_id=None, draft_id=draft_key, lease_kind=kind)


def precheck_lease_addendum_balance(property_id, session=None):
    """Discontinued: lease addenda incur zero separate token deduction."""
    sess = session or db.session
    _owned_property(property_id, sess)
    return 0


def charge_lease_addendum(property_id, draft_id, addendum_id, addendum_number=None, session=None):
    """Discontinued: lease addenda incur zero separate token deduction."""
    draft_key = str(draft_id).strip()
    addendum_key = str(addendum_id).strip()
    if not draft_key or not addendum_key:
        abort(400, description='A saved lease addendum reference is required.')
    sess = session or db.session
    _owned_property(property_id, sess)
    return dict(tokens_charged=0, transaction_id=None, addendum_id=addendum_key)


def charge_soa_finalisation(property_id, tenant_id, accounting_month, tenant_label=None, session=None):
    """Discontinued: tenant Statements of Account incur zero separate token deduction."""
    month_key = str(accounting_month or '').strip()
    if not month_key:
        abort(400, description='Accounting month is required for SOA finalisation.')
    sess = session or db.session
    _owned_property(property_id, sess)
    return dict(tokens_charged=0, transaction_id=None, tenant_id=int(tenant_id), month=month_key)
