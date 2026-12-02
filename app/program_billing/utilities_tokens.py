"""Atomic Property Management token charges using global wallet & central tariffs.

Charges apply ONLY to:
  1. Utilities — New meter registrations (per meter, once-off minimum per property).
  2. Utilities — New municipal bill reconciliations (per bill, once-per-month minimum per property).
  3. Lease Hub — Finalised new lease agreements, lease renewals, and new lease addenda.
  4. Ledger Hub — Finalised Statements of Account (per debtor per accounting month).

All other activities (meter reading capture/edits, METSOA generation, drafting/editing/previewing
leases & addenda, regenerating existing finalised documents, and routine ledger activities)
are completely free.

Reuses existing tables with zero schema migrations:
  - universal_token_tariff (central Admin-managed token tariffs, program_slug='billing')
  - ait_token_wallet (manager-owned global wallet)
  - ait_token_transaction (global transaction ledger)
  - bil_utilities_capture_audit (append-only PM charge receipts & duplicate-charge guard)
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

# Initial central seed values for universal_token_tariff (1 token = R1 in South Africa).
# Admin manages live rates in Admin -> Security -> Token Tariffs (/admin/tariffs).
CENTRAL_PM_TARIFFS = (
    ('meter_registration_per_meter', 10),
    ('meter_registration_minimum', 20),
    ('municipal_reconciliation_per_bill', 10),
    ('municipal_reconciliation_minimum', 20),
    ('lease_new_agreement', 20),
    ('lease_renewal', 20),
    ('lease_addendum', 10),
    ('soa_finalisation', 10),
)
CENTRAL_UTILITIES_TARIFFS = CENTRAL_PM_TARIFFS


class InsufficientUtilitiesTokens(HTTPException):
    code = 402
    description = 'Insufficient tokens. Please top up your Wallet & Tokens before saving.'


def _table_exists(name, session=None):
    sess = session or db.session
    return sess.execute(text('SELECT to_regclass(:name)'), {'name': name}).scalar() is not None


def ensure_central_tariffs(session=None):
    """Ensure PM Utilities central tariff entries exist in universal_token_tariff."""
    sess = session or db.session
    if not _table_exists('universal_token_tariff', sess):
        return False
    for action_name, default_cost in CENTRAL_UTILITIES_TARIFFS:
        sess.execute(
            text("""
                INSERT INTO universal_token_tariff (program_slug, action_name, base_token_cost)
                VALUES (:slug, :action, :cost)
                ON CONFLICT (program_slug, action_name) DO NOTHING
            """),
            {'slug': PROGRAM_SLUG, 'action': action_name, 'cost': int(default_cost)},
        )
    return True


def central_utilities_tariffs(session=None, lock=False):
    """Read live PM Utilities tariffs from central universal_token_tariff."""
    sess = session or db.session
    if not _table_exists('universal_token_tariff', sess):
        abort(503, description='Central token tariff configuration is unavailable. No changes were saved.')
    ensure_central_tariffs(sess)
    lock_sql = ' FOR SHARE' if lock else ''
    rows = sess.execute(
        text(f"""
            SELECT action_name, base_token_cost
            FROM universal_token_tariff
            WHERE program_slug = :slug AND action_name = ANY(:actions)
            {lock_sql}
        """),
        {'slug': PROGRAM_SLUG, 'actions': [a for a, _ in CENTRAL_UTILITIES_TARIFFS]},
    ).mappings().all()
    by_action = {r['action_name']: max(0, int(r['base_token_cost'])) for r in rows}
    if len(by_action) != len(CENTRAL_UTILITIES_TARIFFS):
        abort(503, description='Central token tariff configuration is incomplete. No changes were saved.')
    return by_action


def _require_wallet_infrastructure(session):
    required = ('ait_token_wallet', 'ait_token_transaction', 'bil_utilities_capture_audit', 'universal_token_tariff')
    if not all(_table_exists(tbl, session) for tbl in required):
        abort(503, description='Token wallet service is temporarily unavailable. No changes were saved.')


def _owned_property(property_id, session):
    prop = session.execute(
        text('SELECT id, name, manager_id FROM bil_property WHERE id = :p'),
        {'p': int(property_id)},
    ).mappings().first()
    if not prop or prop['manager_id'] != current_user.id:
        abort(403)
    return prop


def _deduct_and_record(session, user_id, tokens_due, description):
    """Atomically validate balance, lock manager wallet, deduct tokens, and log global transaction."""
    wallet = session.execute(
        text('SELECT id, balance FROM ait_token_wallet WHERE user_id = :u FOR UPDATE'),
        {'u': int(user_id)},
    ).mappings().first()
    available = int(wallet['balance']) if wallet and wallet['balance'] is not None else 0
    if tokens_due <= 0:
        return None
    if not wallet or available < tokens_due:
        raise InsufficientUtilitiesTokens(
            description=(
                f'Insufficient tokens. This action requires {tokens_due} tokens '
                f'(available balance: {available} tokens). Open Wallet & Tokens to top up before saving.'
            )
        )
    remaining = session.execute(
        text("""
            UPDATE ait_token_wallet
            SET balance = balance - :cost
            WHERE id = :wid AND user_id = :u AND balance >= :cost
            RETURNING balance
        """),
        {'cost': int(tokens_due), 'wid': wallet['id'], 'u': int(user_id)},
    ).scalar()
    if remaining is None:
        raise InsufficientUtilitiesTokens(
            description=(
                f'Insufficient tokens. This action requires {tokens_due} tokens. '
                'Open Wallet & Tokens to top up before saving.'
            )
        )
    txn_id = session.execute(
        text("""
            INSERT INTO ait_token_transaction (wallet_id, amount, description)
            VALUES (:wid, :amt, :desc)
            RETURNING id
        """),
        {'wid': wallet['id'], 'amt': -int(tokens_due), 'desc': description[:255]},
    ).scalar_one()
    return txn_id


def _record_audit_receipt(session, property_id, kind, record_id, payload):
    session.execute(
        text("""
            INSERT INTO bil_utilities_capture_audit
                (property_id, kind, record_id, actor_id, after_data)
            VALUES (:p, :k, :r, :u, CAST(:a AS json))
        """),
        {
            'p': int(property_id),
            'k': kind,
            'r': int(record_id),
            'u': int(current_user.id),
            'a': json.dumps(payload, default=str),
        },
    )


def charge_meter_registration(property_id, new_meter_ids, existing_meters_before, session=None):
    """Charge manager's global wallet atomically for newly registered meters only.

    - Reads live rates from central universal_token_tariff ('billing').
    - First registration on a property with no prior meters applies the once-off minimum.
    - Existing properties with prior meters are never retrospectively charged; each new meter
      attracts only the per-meter rate (after any remaining minimum credit).
    - Editing existing meters passes no new_meter_ids and incurs zero charge.
    - Duplicate meter IDs already recorded in bil_utilities_capture_audit are never re-charged.
    """
    meter_ids = sorted({int(mid) for mid in (new_meter_ids or ()) if mid is not None})
    if not meter_ids:
        return dict(tokens_charged=0, transaction_id=None, meter_ids=[])

    sess = session or db.session
    prop = _owned_property(property_id, sess)
    _require_wallet_infrastructure(sess)

    # Serialize concurrent meter registrations for this manager/property.
    sess.execute(
        text("SELECT pg_advisory_xact_lock(hashtextextended(:lock_key, 0))"),
        {'lock_key': f'pm-token-meter:{prop["manager_id"]}:{prop["id"]}'},
    )

    prior_rows = sess.execute(
        text("""
            SELECT id, after_data
            FROM bil_utilities_capture_audit
            WHERE property_id = :p AND kind = :k
            ORDER BY id
        """),
        {'p': prop['id'], 'k': METER_AUDIT_KIND},
    ).mappings().all()

    already_charged_ids = set()
    for row in prior_rows:
        data = row['after_data'] or {}
        for mid in data.get('meter_ids') or []:
            already_charged_ids.add(int(mid))

    uncharged_ids = [mid for mid in meter_ids if mid not in already_charged_ids]
    if not uncharged_ids:
        return dict(tokens_charged=0, transaction_id=None, meter_ids=[])

    tariffs = central_utilities_tariffs(sess, lock=True)
    per_meter = tariffs['meter_registration_per_meter']
    minimum = tariffs['meter_registration_minimum']

    if prior_rows:
        minimum_applied = True
        credit_available = max(0, int((prior_rows[-1]['after_data'] or {}).get('credit_remaining', 0)))
    elif int(existing_meters_before or 0) > 0:
        # Existing property with historical meters: never retrospectively apply minimum.
        minimum_applied = True
        credit_available = 0
    else:
        minimum_applied = False
        credit_available = 0

    count = len(uncharged_ids)
    raw_cost = count * per_meter
    if not minimum_applied:
        tokens_due = max(minimum, raw_cost)
        credit_after = max(0, tokens_due - raw_cost)
    else:
        used_credit = min(credit_available, raw_cost)
        tokens_due = raw_cost - used_credit
        credit_after = credit_available - used_credit

    meter_word = 'meter' if count == 1 else 'meters'
    description = (
        f'{PROGRAM_LABEL} | {prop["name"]} (#{prop["id"]}) | '
        f'Meter Registration ({count} {meter_word}) | Once-off'
    )
    txn_id = _deduct_and_record(sess, prop['manager_id'], tokens_due, description)

    _record_audit_receipt(
        sess,
        prop['id'],
        METER_AUDIT_KIND,
        uncharged_ids[0],
        dict(
            programme=PROGRAM_SLUG,
            property_id=prop['id'],
            property_name=prop['name'],
            activity='meter_registration',
            billing_period='once-off',
            meter_ids=uncharged_ids,
            meter_count=count,
            per_meter_tariff=per_meter,
            minimum_tariff=minimum,
            tokens_charged=tokens_due,
            credit_remaining=credit_after,
            wallet_transaction_id=txn_id,
        ),
    )
    return dict(tokens_charged=tokens_due, transaction_id=txn_id, meter_ids=uncharged_ids)


def charge_municipal_reconciliation(
    property_id,
    statement_id,
    account_id,
    account_number,
    period,
    existing_statements_before,
    session=None,
):
    """Charge manager's global wallet atomically for a newly reconciled municipal bill.

    - Reads live rates from central universal_token_tariff ('billing').
    - Applies the minimum charge only once per property per billing month:
        1 bill -> 20, 2 bills -> 20, 3 bills -> 30, 8 bills -> 80 (at 10/bill, 20 min).
    - Reopening, editing/correcting, or repeating an already-charged statement incurs zero charge.
    - Existing historical statements from before Part 4A are never retrospectively charged.
    """
    sess = session or db.session
    prop = _owned_property(property_id, sess)
    _require_wallet_infrastructure(sess)

    # Serialize concurrent reconciliations for this manager/property/billing month.
    sess.execute(
        text("SELECT pg_advisory_xact_lock(hashtextextended(:lock_key, 0))"),
        {'lock_key': f'pm-token-recon:{prop["manager_id"]}:{prop["id"]}:{period}'},
    )

    # Duplicate-charge guard for this exact statement_id.
    existing_receipt = sess.execute(
        text("""
            SELECT id FROM bil_utilities_capture_audit
            WHERE property_id = :p AND kind = :k AND record_id = :r
            LIMIT 1
        """),
        {'p': prop['id'], 'k': RECON_AUDIT_KIND, 'r': int(statement_id)},
    ).first()
    if existing_receipt:
        return dict(tokens_charged=0, transaction_id=None, statement_id=int(statement_id))

    prior_rows = sess.execute(
        text("""
            SELECT id, record_id, after_data
            FROM bil_utilities_capture_audit
            WHERE property_id = :p AND kind = :k AND after_data->>'period' = :period
            ORDER BY id
        """),
        {'p': prop['id'], 'k': RECON_AUDIT_KIND, 'period': str(period)},
    ).mappings().all()

    tariffs = central_utilities_tariffs(sess, lock=True)
    per_bill = tariffs['municipal_reconciliation_per_bill']
    minimum = tariffs['municipal_reconciliation_minimum']

    if prior_rows:
        minimum_applied = True
        credit_available = max(0, int((prior_rows[-1]['after_data'] or {}).get('credit_remaining', 0)))
    elif int(existing_statements_before or 0) > 0:
        # Historical pre-4A bills in this month already satisfied the monthly minimum.
        minimum_applied = True
        credit_available = max(0, minimum - int(existing_statements_before) * per_bill)
    else:
        minimum_applied = False
        credit_available = 0

    raw_cost = per_bill
    if not minimum_applied:
        tokens_due = max(minimum, raw_cost)
        credit_after = max(0, tokens_due - raw_cost)
    else:
        used_credit = min(credit_available, raw_cost)
        tokens_due = raw_cost - used_credit
        credit_after = credit_available - used_credit

    acct_label = f'Acct {account_number}' if account_number else f'Account #{account_id}'
    description = (
        f'{PROGRAM_LABEL} | {prop["name"]} (#{prop["id"]}) | '
        f'Municipal Bill Reconciliation ({acct_label}) | {period}'
    )
    txn_id = _deduct_and_record(sess, prop['manager_id'], tokens_due, description)

    _record_audit_receipt(
        sess,
        prop['id'],
        RECON_AUDIT_KIND,
        int(statement_id),
        dict(
            programme=PROGRAM_SLUG,
            property_id=prop['id'],
            property_name=prop['name'],
            activity='municipal_bill_reconciliation',
            period=str(period),
            account_id=int(account_id),
            account_number=str(account_number or ''),
            statement_id=int(statement_id),
            per_bill_tariff=per_bill,
            minimum_tariff=minimum,
            tokens_charged=tokens_due,
            credit_remaining=credit_after,
            wallet_transaction_id=txn_id,
        ),
    )
    return dict(tokens_charged=tokens_due, transaction_id=txn_id, statement_id=int(statement_id))


def charge_lease_finalisation(property_id, draft_id, lease_kind='new_lease', session=None):
    """Charge manager's global wallet atomically upon finalising a lease agreement or renewal.

    - Reads live rate from central universal_token_tariff ('billing'):
        * lease_new_agreement (default 20)
        * lease_renewal (default 20)
    - Applies flat charge irrespective of complexity or lease duration.
    - Duplicate-charge guard keyed on draft_id ensures re-finalisation or regeneration is free.
    """
    kind = str(lease_kind or 'new_lease').strip().lower()
    if kind not in ('new_lease', 'renewal'):
        abort(400, description='Select New Lease Agreement or Lease Renewal.')
    draft_key = str(draft_id).strip()
    if not draft_key:
        abort(400, description='A saved lease draft is required.')

    sess = session or db.session
    prop = _owned_property(property_id, sess)
    _require_wallet_infrastructure(sess)

    sess.execute(
        text("SELECT pg_advisory_xact_lock(hashtextextended(:lock_key, 0))"),
        {'lock_key': f'pm-token-lease:{prop["manager_id"]}:{prop["id"]}:{draft_key}'},
    )

    existing_receipt = sess.execute(
        text("""
            SELECT id FROM bil_utilities_capture_audit
            WHERE property_id = :p AND kind = :k AND after_data->>'draft_id' = :d
            LIMIT 1
        """),
        {'p': prop['id'], 'k': LEASE_AUDIT_KIND, 'd': draft_key},
    ).first()
    if existing_receipt:
        return dict(tokens_charged=0, transaction_id=None, draft_id=draft_key, lease_kind=kind)

    tariffs = central_utilities_tariffs(sess, lock=True)
    tariff_action = 'lease_renewal' if kind == 'renewal' else 'lease_new_agreement'
    tokens_due = tariffs[tariff_action]
    activity_label = 'Lease Renewal' if kind == 'renewal' else 'New Lease Agreement'
    description = (
        f'{PROGRAM_LABEL} | {prop["name"]} (#{prop["id"]}) | '
        f'{activity_label} | Once-off'
    )
    txn_id = _deduct_and_record(sess, prop['manager_id'], tokens_due, description)

    _record_audit_receipt(
        sess,
        prop['id'],
        LEASE_AUDIT_KIND,
        prop['id'],
        dict(
            programme=PROGRAM_SLUG,
            property_id=prop['id'],
            property_name=prop['name'],
            activity=tariff_action,
            billing_period='once-off',
            draft_id=draft_key,
            lease_kind=kind,
            tariff_action=tariff_action,
            tokens_charged=tokens_due,
            wallet_transaction_id=txn_id,
        ),
    )
    return dict(tokens_charged=tokens_due, transaction_id=txn_id, draft_id=draft_key, lease_kind=kind)


def precheck_lease_addendum_balance(property_id, session=None):
    """Validate sufficient tokens before uploading/publishing a new lease addendum.

    Prevents orphaned pending documents or external object uploads when balance is insufficient.
    """
    sess = session or db.session
    prop = _owned_property(property_id, sess)
    _require_wallet_infrastructure(sess)
    tariffs = central_utilities_tariffs(sess, lock=False)
    tokens_due = tariffs['lease_addendum']
    if tokens_due <= 0:
        return 0
    wallet = sess.execute(
        text('SELECT id, balance FROM ait_token_wallet WHERE user_id = :u'),
        {'u': int(prop['manager_id'])},
    ).mappings().first()
    available = int(wallet['balance']) if wallet and wallet['balance'] is not None else 0
    if not wallet or available < tokens_due:
        raise InsufficientUtilitiesTokens(
            description=(
                f'Insufficient tokens. This action requires {tokens_due} tokens '
                f'(available balance: {available} tokens). Open Wallet & Tokens to top up before saving.'
            )
        )
    return tokens_due


def charge_lease_addendum(property_id, draft_id, addendum_id, addendum_number=None, session=None):
    """Charge manager's global wallet atomically upon successful publication of a new lease addendum.

    - Reads live rate from central universal_token_tariff ('billing' -> 'lease_addendum', default 10).
    - Duplicate-charge guard keyed on addendum_id ensures existing addenda are never re-charged.
    """
    draft_key = str(draft_id).strip()
    addendum_key = str(addendum_id).strip()
    if not draft_key or not addendum_key:
        abort(400, description='A saved lease addendum reference is required.')

    sess = session or db.session
    prop = _owned_property(property_id, sess)
    _require_wallet_infrastructure(sess)

    sess.execute(
        text("SELECT pg_advisory_xact_lock(hashtextextended(:lock_key, 0))"),
        {'lock_key': f'pm-token-addendum:{prop["manager_id"]}:{prop["id"]}:{addendum_key}'},
    )

    existing_receipt = sess.execute(
        text("""
            SELECT id FROM bil_utilities_capture_audit
            WHERE property_id = :p AND kind = :k AND after_data->>'addendum_id' = :a
            LIMIT 1
        """),
        {'p': prop['id'], 'k': ADDENDUM_AUDIT_KIND, 'a': addendum_key},
    ).first()
    if existing_receipt:
        return dict(tokens_charged=0, transaction_id=None, addendum_id=addendum_key)

    tariffs = central_utilities_tariffs(sess, lock=True)
    tokens_due = tariffs['lease_addendum']
    label = f'Lease Addendum #{addendum_number}' if addendum_number else 'Lease Addendum'
    description = (
        f'{PROGRAM_LABEL} | {prop["name"]} (#{prop["id"]}) | '
        f'{label} | Once-off'
    )
    txn_id = _deduct_and_record(sess, prop['manager_id'], tokens_due, description)

    _record_audit_receipt(
        sess,
        prop['id'],
        ADDENDUM_AUDIT_KIND,
        prop['id'],
        dict(
            programme=PROGRAM_SLUG,
            property_id=prop['id'],
            property_name=prop['name'],
            activity='lease_addendum',
            billing_period='once-off',
            draft_id=draft_key,
            addendum_id=addendum_key,
            addendum_number=addendum_number,
            tariff_action='lease_addendum',
            tokens_charged=tokens_due,
            wallet_transaction_id=txn_id,
        ),
    )
    return dict(tokens_charged=tokens_due, transaction_id=txn_id, addendum_id=addendum_key)


def charge_soa_finalisation(property_id, tenant_id, accounting_month, tenant_label=None, session=None):
    """Charge manager's global wallet atomically upon finalising a debtor's SOA for an accounting month.

    - Reads live rate from central universal_token_tariff ('billing' -> 'soa_finalisation', default 10).
    - Charges at most once per debtor per accounting month (YYYY-MM).
    - Regenerating, correcting, or re-finalising an already charged or historically finalised
      accounting month incurs zero charge.
    """
    month_key = str(accounting_month or '').strip()
    if not month_key:
        abort(400, description='Accounting month is required for SOA finalisation.')

    sess = session or db.session
    prop = _owned_property(property_id, sess)
    _require_wallet_infrastructure(sess)

    sess.execute(
        text("SELECT pg_advisory_xact_lock(hashtextextended(:lock_key, 0))"),
        {'lock_key': f'pm-token-soa:{prop["manager_id"]}:{prop["id"]}:{int(tenant_id)}:{month_key}'},
    )

    # Duplicate-charge & historical guard: if this debtor/month was already charged OR
    # already had a finalised SOA (e.g. historical pre-Part 4B or earlier slice in the month),
    # do not charge again.
    prior_charge_or_finalisation = sess.execute(
        text("""
            SELECT id FROM bil_utilities_capture_audit
            WHERE property_id = :p
              AND record_id = :t
              AND kind IN (:k_charge, 'soa_finalised')
              AND after_data->>'month' = :m
            LIMIT 1
        """),
        {'p': prop['id'], 't': int(tenant_id), 'k_charge': SOA_AUDIT_KIND, 'm': month_key},
    ).first()
    if prior_charge_or_finalisation:
        return dict(tokens_charged=0, transaction_id=None, tenant_id=int(tenant_id), month=month_key)

    tariffs = central_utilities_tariffs(sess, lock=True)
    tokens_due = tariffs['soa_finalisation']
    debtor_label = str(tenant_label or '').strip() or f'Debtor #{int(tenant_id)}'
    description = (
        f'{PROGRAM_LABEL} | {prop["name"]} (#{prop["id"]}) | '
        f'Statement of Account ({debtor_label}) | {month_key}'
    )
    txn_id = _deduct_and_record(sess, prop['manager_id'], tokens_due, description)

    _record_audit_receipt(
        sess,
        prop['id'],
        SOA_AUDIT_KIND,
        int(tenant_id),
        dict(
            programme=PROGRAM_SLUG,
            property_id=prop['id'],
            property_name=prop['name'],
            activity='soa_finalisation',
            month=month_key,
            tenant_id=int(tenant_id),
            debtor_label=debtor_label,
            tariff_action='soa_finalisation',
            tokens_charged=tokens_due,
            wallet_transaction_id=txn_id,
        ),
    )
    return dict(tokens_charged=tokens_due, transaction_id=txn_id, tenant_id=int(tenant_id), month=month_key)
