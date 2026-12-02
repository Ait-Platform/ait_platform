"""Immutable PM Statement of Account finalisation and transaction locking.

Reuses the existing append-only bil_utilities_capture_audit table (kind='soa_finalised')
so no new production database migration is required.
"""
import hashlib
import json
import uuid
from datetime import date, datetime, timezone
from decimal import Decimal
from flask import abort
from flask_login import current_user
from sqlalchemy import inspect, text
from . import lease_soa_posting as posting
from .lease_soa_dates import effective_date

KIND = 'soa_finalised'
TENANT_LOCK_NS = 1836020594


def ready():
    catalog = inspect(posting.db.session.connection())
    if not catalog.has_table('bil_utilities_capture_audit'):
        return False
    required = {'id', 'property_id', 'kind', 'record_id', 'actor_id', 'after_data'}
    return required <= {c['name'] for c in catalog.get_columns('bil_utilities_capture_audit')}


def require_ready():
    if not ready():
        abort(503, description='SOA finalisation requires the PM audit table. No statement was finalised.')


def lock_tenant(tenant_id):
    posting.db.session.execute(
        text('SELECT pg_advisory_xact_lock(:ns, :tenant)'),
        dict(ns=TENANT_LOCK_NS, tenant=int(tenant_id)),
    )


def _decode_json(raw):
    if isinstance(raw, str):
        try:
            return json.loads(raw)
        except ValueError:
            return None
    return raw if isinstance(raw, dict) else None


def _parse_iso_date(value):
    try:
        return date.fromisoformat(str(value or '')[:10])
    except ValueError:
        return None


def list_finalised(property_id, tenant_id):
    """Return finalised SOA records for a property and debtor, newest first."""
    if not ready():
        return []
    rows = posting.db.session.execute(text('''SELECT id, actor_id, after_data
        FROM bil_utilities_capture_audit
        WHERE property_id=:p AND kind=:kind AND record_id=:t
        ORDER BY id DESC'''), dict(p=property_id, kind=KIND, t=tenant_id)).mappings().all()
    records = []
    for row in rows:
        data = _decode_json(row['after_data'])
        if not data or not data.get('finalisation_id'):
            continue
        records.append(dict(data, audit_id=row['id'], actor_id=row['actor_id']))
    return records


def locked_state(tenant_id):
    """Return tenant-wide finalisation lock boundary and locked entry IDs."""
    if not ready():
        return dict(locked_through=None, locked_ids=set(), count=0)
    rows = posting.db.session.execute(text('''SELECT after_data
        FROM bil_utilities_capture_audit
        WHERE kind=:kind AND record_id=:t
        ORDER BY id ASC'''), dict(kind=KIND, t=tenant_id)).scalars().all()
    locked_through = None
    locked_ids = set()
    count = 0
    for raw in rows:
        data = _decode_json(raw)
        if not data or not data.get('finalisation_id'):
            continue
        count += 1
        end_date = _parse_iso_date(data.get('locked_through_date') or data.get('end'))
        if end_date is not None and (locked_through is None or end_date > locked_through):
            locked_through = end_date
        for eid in (data.get('locked_entry_ids') or []):
            try:
                locked_ids.add(int(eid))
            except (ValueError, TypeError):
                continue
    return dict(locked_through=locked_through, locked_ids=locked_ids, count=count)


def is_locked(tenant_id, row, state=None):
    """True when a ledger row belongs to or predates any finalised SOA."""
    state = state if state is not None else locked_state(tenant_id)
    if not state['count']:
        return False
    row_id = row.get('id') if isinstance(row, dict) else None
    if row_id is not None and int(row_id) in state['locked_ids']:
        return True
    eff = effective_date(row.get('txn_date')) if isinstance(row, dict) else None
    if eff is not None and state['locked_through'] is not None and eff <= state['locked_through']:
        return True
    return False


def check_date_unlocked(tenant_id, txn_date):
    """Reject new postings or edits backdated into a finalised accounting period."""
    state = locked_state(tenant_id)
    locked_through = state['locked_through']
    if locked_through is not None and txn_date is not None and txn_date <= locked_through:
        abort(
            409,
            description=(
                f'Statements are finalised through {locked_through.isoformat()}. '
                f'Transactions dated on or before {locked_through.isoformat()} are locked; '
                f'post or date adjustments after {locked_through.isoformat()}.'
            ),
        )


def find_finalised_period(property_id, tenant_id, start, end):
    """Return the immutable finalised record for an exact period (start, end), if any."""
    start_iso = start.isoformat()
    end_iso = end.isoformat()
    for record in list_finalised(property_id, tenant_id):
        if record.get('start') == start_iso and record.get('end') == end_iso:
            return record
    return None


def hydrate_statement(record):
    """Reconstruct a read-only statement dict from an immutable finalised snapshot."""
    snap = record.get('statement_snapshot') or {}
    entries = []
    for item in (snap.get('entries') or []):
        entries.append(dict(
            date=_parse_iso_date(item.get('date')),
            description=item.get('description') or '',
            reference=item.get('reference') or '',
            debit=Decimal(str(item.get('debit', '0.00'))).quantize(Decimal('0.01')),
            credit=Decimal(str(item.get('credit', '0.00'))).quantize(Decimal('0.01')),
            balance=Decimal(str(item.get('balance', '0.00'))).quantize(Decimal('0.01')),
        ))
    return dict(
        month=snap.get('month') or record.get('month', ''),
        start=_parse_iso_date(snap.get('start') or record.get('start')),
        end=_parse_iso_date(snap.get('end') or record.get('end')),
        opening=Decimal(str(snap.get('opening', '0.00'))).quantize(Decimal('0.01')),
        opening_label=snap.get('opening_label') or 'Balance Brought Forward',
        show_opening_row=bool(snap.get('show_opening_row', True)),
        entries=entries,
        debits=Decimal(str(snap.get('debits', '0.00'))).quantize(Decimal('0.01')),
        credits=Decimal(str(snap.get('credits', '0.00'))).quantize(Decimal('0.01')),
        closing=Decimal(str(snap.get('closing', '0.00'))).quantize(Decimal('0.01')),
    )


def _serialise_statement(stmt):
    return dict(
        month=stmt['month'],
        start=stmt['start'].isoformat(),
        end=stmt['end'].isoformat(),
        opening=str(Decimal(str(stmt['opening'])).quantize(Decimal('0.01'))),
        opening_label=stmt.get('opening_label', 'Balance Brought Forward'),
        show_opening_row=bool(stmt.get('show_opening_row', True)),
        entries=[
            dict(
                date=e['date'].isoformat(),
                description=e['description'],
                reference=e['reference'],
                debit=str(Decimal(str(e['debit'])).quantize(Decimal('0.01'))),
                credit=str(Decimal(str(e['credit'])).quantize(Decimal('0.01'))),
                balance=str(Decimal(str(e['balance'])).quantize(Decimal('0.01'))),
            )
            for e in stmt['entries']
        ],
        debits=str(Decimal(str(stmt['debits'])).quantize(Decimal('0.01'))),
        credits=str(Decimal(str(stmt['credits'])).quantize(Decimal('0.01'))),
        closing=str(Decimal(str(stmt['closing'])).quantize(Decimal('0.01'))),
    )


def finalise(property_id, tenant_id, context):
    """Atomically finalise an SOA period, preserve its immutable snapshot, and lock contributing rows."""
    require_ready()
    posting.authorise(property_id, tenant_id)
    stmt = context['statement']
    start = stmt['start']
    end = stmt['end']

    # Serialise against concurrent postings, direct edits and finalisations for this debtor.
    lock_tenant(tenant_id)

    # Lock all contributing ledger rows in this transaction so nothing mutates mid-finalisation.
    ledger_rows = posting.db.session.execute(text('''SELECT id, txn_date FROM bil_tenant_ledger
        WHERE tenant_id=:t ORDER BY id ASC FOR UPDATE'''), dict(t=tenant_id)).mappings().all()

    existing = find_finalised_period(property_id, tenant_id, start, end)
    if existing is not None:
        posting.db.session.commit()
        return False, existing

    locked_entry_ids = []
    for row in ledger_rows:
        eff = effective_date(row['txn_date'])
        if eff is None:
            abort(409, description='An existing transaction has no effective date and cannot be finalised safely.')
        if eff <= end:
            locked_entry_ids.append(int(row['id']))

    stmt_snapshot = _serialise_statement(stmt)
    banking = context.get('banking')
    banking_snapshot = dict(banking) if isinstance(banking, dict) else None
    issuer = context.get('issuer')
    issuer_snapshot = dict(issuer) if isinstance(issuer, dict) else {}
    tenant = context.get('tenant') or {}
    prop = context.get('property') or {}
    tenant_snapshot = dict(
        id=tenant.get('id'),
        name=tenant.get('name', ''),
        email=tenant.get('email', ''),
        account_number=tenant.get('account_number', ''),
        customer_code=tenant.get('customer_code'),
    )
    property_snapshot = dict(
        id=prop.get('id'),
        name=prop.get('name', ''),
        address=prop.get('address', ''),
    )
    finalised_at = datetime.now(timezone.utc).isoformat()
    actor_name = (getattr(current_user, 'name', None) or getattr(current_user, 'email', None) or f'User {current_user.id}').strip()
    digest = hashlib.sha256(json.dumps(dict(
        property_id=property_id,
        tenant_id=tenant_id,
        statement=stmt_snapshot,
        locked_entry_ids=locked_entry_ids,
    ), sort_keys=True).encode()).hexdigest()

    from .utilities_tokens import charge_soa_finalisation
    accounting_month = stmt.get('month') or end.strftime('%Y-%m')
    debtor_label = (tenant.get('account_number') or tenant.get('name') or '').strip() or f'Debtor #{tenant_id}'
    charge = charge_soa_finalisation(
        property_id,
        tenant_id,
        accounting_month,
        tenant_label=debtor_label,
        session=posting.db.session,
    )

    record = dict(
        finalisation_id=str(uuid.uuid4()),
        property_id=property_id,
        tenant_id=tenant_id,
        month=stmt['month'],
        start=start.isoformat(),
        end=end.isoformat(),
        locked_through_date=end.isoformat(),
        locked_entry_ids=locked_entry_ids,
        statement_snapshot=stmt_snapshot,
        banking_snapshot=banking_snapshot,
        issuer_snapshot=issuer_snapshot,
        tenant_snapshot=tenant_snapshot,
        property_snapshot=property_snapshot,
        statement_digest=digest,
        finalised_by=current_user.id,
        finalised_by_name=actor_name,
        finalised_at=finalised_at,
        tokens_charged=charge['tokens_charged'],
        wallet_transaction_id=charge['transaction_id'],
    )
    posting.db.session.execute(text('''INSERT INTO bil_utilities_capture_audit
        (property_id, kind, record_id, actor_id, after_data)
        VALUES (:p, :kind, :t, :u, CAST(:data AS json))'''), dict(
        p=property_id,
        kind=KIND,
        t=tenant_id,
        u=current_user.id,
        data=json.dumps(record, sort_keys=True),
    ))
    posting.db.session.commit()
    return True, record
