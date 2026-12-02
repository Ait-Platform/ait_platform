"""Atomic Property Management Utilities token charges using global wallet & central tariffs.

Charges apply ONLY to:
  1. New meter registrations (per meter, with a once-off minimum per property).
  2. New municipal bill reconciliations (per bill, with a once-per-month minimum per property).

All other Utilities activities (meter reading capture/edits, METSOA generation, reports,
preview, print, PDF download, email, and edits/replays of existing meters or reconciliations)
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

# Initial central seed values for universal_token_tariff (1 token = R1 in South Africa).
# Admin manages live rates in Admin -> Security -> Token Tariffs (/admin/tariffs).
CENTRAL_UTILITIES_TARIFFS = (
    ('meter_registration_per_meter', 10),
    ('meter_registration_minimum', 20),
    ('municipal_reconciliation_per_bill', 10),
    ('municipal_reconciliation_minimum', 20),
)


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
                (property_id, kind, record_id, actor_id, before_data, after_data)
            VALUES (:p, :k, :r, :u, NULL, CAST(:a AS json))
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
