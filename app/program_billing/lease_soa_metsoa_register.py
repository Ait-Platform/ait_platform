"""Property-scoped METSOA Register using append-only audit events and shared atomic posting.

Workflow: Generated METSOA -> METSOA Register -> Assign to Debtor -> Post to SOA -> Close.
Never alters METSOA calculations, tariffs or report layout.
"""
import calendar
import hashlib
import json
import re
import uuid
from datetime import date, datetime, timezone
from decimal import Decimal, InvalidOperation
from flask import abort, url_for
from flask_login import current_user
from itsdangerous import BadSignature
from sqlalchemy import inspect, text
from . import lease_soa_posting as posting
from .lease_soa_dates import today

KIND = 'metsoa_register'


def ready():
    catalog = inspect(posting.db.session.connection())
    if not catalog.has_table('bil_utilities_capture_audit'):
        return False
    required = {'id', 'property_id', 'kind', 'record_id', 'actor_id', 'after_data'}
    return required <= {c['name'] for c in catalog.get_columns('bil_utilities_capture_audit')}


def require_ready():
    if not ready():
        abort(503, description='METSOA Register requires the PM utilities audit table. No financial transaction was posted.')


def _authorise_property(property_id):
    row = posting.db.session.execute(text('''SELECT id, name, address, manager_id FROM bil_property
        WHERE id=:p AND manager_id=:m AND NOT is_archived FOR SHARE'''),
        dict(p=property_id, m=current_user.id)).mappings().first()
    if row is None:
        abort(404)
    return dict(row)


def _month_record_id(month):
    if not re.fullmatch(r'\d{4}-\d{2}', str(month or '')):
        abort(400, description='Select a valid YYYY-MM billing month.')
    return int(month.replace('-', ''))


def _billing_period_label(month):
    year, mon = map(int, str(month).split('-'))
    return date(year, mon, 1).strftime('%B %Y')


def _accounting_date(entry):
    raw = str(entry.get('statement_date') or '').strip()[:10]
    if re.fullmatch(r'\d{4}-\d{2}-\d{2}', raw):
        try:
            return date.fromisoformat(raw)
        except ValueError:
            pass
    year, mon = map(int, str(entry['month']).split('-'))
    return date(year, mon, calendar.monthrange(year, mon)[1])


def _lock_month(property_id, month):
    key = int.from_bytes(hashlib.sha256(f'PMMETSOAREG:{property_id}:{month}'.encode()).digest()[:8], 'big', signed=True)
    posting.db.session.execute(text('SELECT pg_advisory_xact_lock(:key)'), dict(key=key))


def _posting_key(property_id, month):
    return hashlib.sha256(f'PMMETSOAREG:{property_id}:{month}'.encode()).hexdigest()[:32]


def _active_debtors(property_id):
    from .lease_soa import tenants_for
    all_tenants = tenants_for(property_id)
    by_id = {t['id']: t for t in all_tenants}
    active = [t for t in all_tenants if not t['archived']]
    return active, by_id


def _fold_events(property_id):
    if not ready():
        return {}
    rows = posting.db.session.execute(text('''SELECT id, record_id, actor_id, after_data
        FROM bil_utilities_capture_audit
        WHERE property_id=:p AND kind=:kind
        ORDER BY id ASC'''), dict(p=property_id, kind=KIND)).mappings().all()
    by_register = {}
    for row in rows:
        payload = row['after_data']
        if isinstance(payload, str):
            try:
                payload = json.loads(payload)
            except ValueError:
                continue
        if not isinstance(payload, dict):
            continue
        reg_id = payload.get('register_id')
        event = payload.get('event')
        if not reg_id or not event:
            continue
        if event == 'saved':
            state = by_register.get(reg_id)
            if state is None:
                by_register[reg_id] = dict(
                    register_id=reg_id,
                    source_audit_id=row['id'],
                    month=payload.get('month', ''),
                    property_id=property_id,
                    property_name=payload.get('property_name', ''),
                    amount=Decimal(str(payload.get('amount', '0.00'))).quantize(Decimal('0.01')),
                    electricity_subtotal=payload.get('electricity_subtotal', '0.00'),
                    water_total=payload.get('water_total', '0.00'),
                    statement_date=payload.get('statement_date', ''),
                    recipient_id=str(payload.get('recipient_id') or ''),
                    assigned_tenant_id=payload.get('assigned_tenant_id'),
                    status='open',
                    closed=False,
                    ledger_entry_id=None,
                    ledger_ref=None,
                    snapshot_hash=payload.get('snapshot_hash', ''),
                    version=row['id'],
                )
            elif not state['closed']:
                state.update(
                    source_audit_id=row['id'],
                    amount=Decimal(str(payload.get('amount', '0.00'))).quantize(Decimal('0.01')),
                    electricity_subtotal=payload.get('electricity_subtotal', '0.00'),
                    water_total=payload.get('water_total', '0.00'),
                    statement_date=payload.get('statement_date', ''),
                    recipient_id=str(payload.get('recipient_id') or ''),
                    snapshot_hash=payload.get('snapshot_hash', ''),
                    version=row['id'],
                )
                if payload.get('assigned_tenant_id') is not None:
                    state['assigned_tenant_id'] = payload['assigned_tenant_id']
        elif event == 'assigned' and reg_id in by_register and not by_register[reg_id]['closed']:
            by_register[reg_id]['assigned_tenant_id'] = payload.get('assigned_tenant_id')
            by_register[reg_id]['version'] = row['id']
        elif event == 'posted' and reg_id in by_register:
            by_register[reg_id].update(
                assigned_tenant_id=payload.get('tenant_id', by_register[reg_id]['assigned_tenant_id']),
                status='posted',
                closed=True,
                ledger_entry_id=payload.get('ledger_entry_id'),
                ledger_ref=payload.get('ledger_ref'),
                version=row['id'],
            )
    return by_register


def list_entries(property_id):
    """List property METSOA Register entries with assigned debtor & status."""
    prop = _authorise_property(property_id)
    if not ready():
        return [], []
    active_debtors, all_by_id = _active_debtors(property_id)
    folded = _fold_events(property_id)
    entries = []
    for state in sorted(folded.values(), key=lambda r: (r['month'], r['source_audit_id']), reverse=True):
        tid = state.get('assigned_tenant_id')
        debtor = all_by_id.get(tid) if tid is not None else None
        view_recipient = state['recipient_id'] or (str(tid) if tid is not None else '')
        if not view_recipient and active_debtors:
            view_recipient = str(active_debtors[0]['id'])
        token_scope = f"metsoareg:{state['register_id']}:{state['version']}:{state['snapshot_hash']}"
        entry = dict(
            state,
            property_name=prop['name'],
            assigned_debtor_name=debtor['name'] if debtor else '',
            assigned_debtor_code=debtor['account_number'] if debtor else '',
            assigned_debtor_archived=bool(debtor['archived']) if debtor else False,
            status_label='Posted' if state['closed'] else ('Assigned' if debtor else 'Open'),
            can_assign=not state['closed'],
            can_post=not state['closed'] and bool(active_debtors),
            token=posting.token(property_id, tid or 0, token_scope),
            view_recipient_id=view_recipient,
        )
        entries.append(entry)
    return entries, active_debtors


def _verify_token(entry, property_id, form):
    expected_scope = f"metsoareg:{entry['register_id']}:{entry['version']}:{entry['snapshot_hash']}"
    try:
        scope = posting.signer().loads(form.get('posting_key', ''))
        if (not isinstance(scope, list) or len(scope) != 5 or
                scope[:2] != [current_user.id, property_id] or
                scope[3] != expected_scope or
                not re.fullmatch(r'[a-f0-9]{32}', scope[4])):
            raise BadSignature('scope')
    except (BadSignature, TypeError):
        abort(409, description='The METSOA register entry changed. Reload the METSOA Register before continuing.')


def save_generated(property_id, form):
    """Authoritatively re-evaluate completed METSOA and record it in the METSOA Register."""
    require_ready()
    prop = _authorise_property(property_id)
    month = (form.get('billing_month') or '').strip()
    recipient_id = (form.get('recipient_id') or '').strip()
    record_id = _month_record_id(month)
    active_debtors, _ = _active_debtors(property_id)
    if not recipient_id:
        if len(active_debtors) == 1:
            recipient_id = str(active_debtors[0]['id'])
        else:
            from .municipal_metsoa import recipient_choices
            choices = recipient_choices(property_id, prop['manager_id'])
            if choices:
                recipient_id = str(choices[0]['id'])
    if not recipient_id:
        abort(400, description='Select a billing month and recipient before saving to the METSOA Register.')
    from .municipal_metsoa import build
    data = build(property_id, month, recipient_id=recipient_id, test_mode=False)
    if not data.get('pm_complete'):
        abort(409, description='Only a completed final METSOA may be saved to the METSOA Register.')
    try:
        amount = Decimal(str(data['grand_total'])).quantize(Decimal('0.01'))
    except (InvalidOperation, ValueError, TypeError):
        abort(409, description='The calculated METSOA amount is invalid.')
    if not amount.is_finite() or amount <= 0 or amount > Decimal('99999999.99'):
        abort(409, description='Only a METSOA with a positive amount may be saved to the METSOA Register.')

    _lock_month(property_id, month)
    folded = _fold_events(property_id)
    existing = next((r for r in folded.values() if r['month'] == month), None)
    if existing and existing['closed']:
        abort(409, description=f'METSOA for {month} is already posted and closed. Use a controlled correction in the Tenant Ledger.')

    assigned_tenant_id = None
    if recipient_id.isdigit() and any(t['id'] == int(recipient_id) for t in active_debtors):
        assigned_tenant_id = int(recipient_id)
    elif existing and existing.get('assigned_tenant_id') is not None:
        assigned_tenant_id = existing['assigned_tenant_id']
    elif len(active_debtors) == 1:
        assigned_tenant_id = active_debtors[0]['id']

    elec_total = str(Decimal(str(data['electricity']['subtotal'])).quantize(Decimal('0.01')))
    water_total = str(Decimal(str(data['water']['total'])).quantize(Decimal('0.01')))
    stmt_date = str(data.get('pm_statement_date') or '')
    snapshot_payload = dict(
        property_id=property_id,
        month=month,
        amount=str(amount),
        electricity_subtotal=elec_total,
        water_total=water_total,
        statement_date=stmt_date,
    )
    snapshot_hash = hashlib.sha256(json.dumps(snapshot_payload, sort_keys=True).encode()).hexdigest()

    if existing and existing['snapshot_hash'] == snapshot_hash and existing.get('assigned_tenant_id') == assigned_tenant_id:
        posting.db.session.commit()
        return False, existing['register_id']

    register_id = existing['register_id'] if existing else str(uuid.uuid4())
    event_data = dict(
        event='saved',
        register_id=register_id,
        month=month,
        property_id=property_id,
        property_name=prop['name'],
        amount=str(amount),
        electricity_subtotal=elec_total,
        water_total=water_total,
        statement_date=stmt_date,
        recipient_id=recipient_id,
        assigned_tenant_id=assigned_tenant_id,
        snapshot_hash=snapshot_hash,
        recorded_at=datetime.now(timezone.utc).isoformat(),
    )
    posting.db.session.execute(text('''INSERT INTO bil_utilities_capture_audit
        (property_id, kind, record_id, actor_id, after_data)
        VALUES (:p, :kind, :rid, :u, CAST(:data AS json))'''),
        dict(p=property_id, kind=KIND, rid=record_id, u=current_user.id, data=json.dumps(event_data, sort_keys=True)))
    posting.db.session.commit()
    return True, register_id


def assign_debtor(property_id, form):
    """Assign an open METSOA Register entry to an active debtor of this property."""
    require_ready()
    _authorise_property(property_id)
    reg_id = (form.get('register_id') or '').strip()
    if not reg_id:
        abort(400, description='Select a METSOA Register entry.')
    raw_tenant = (form.get('tenant_id') or '').strip()
    try:
        tenant_id = int(raw_tenant)
    except (ValueError, TypeError):
        abort(400, description='Select an active debtor for this property.')
    active_debtors, _ = _active_debtors(property_id)
    if not any(t['id'] == tenant_id for t in active_debtors):
        abort(404, description='Select an active debtor registered to this property.')

    folded = _fold_events(property_id)
    entry = folded.get(reg_id)
    if entry is None:
        abort(404)
    _lock_month(property_id, entry['month'])
    folded = _fold_events(property_id)
    entry = folded.get(reg_id)
    if entry is None:
        abort(404)
    _verify_token(entry, property_id, form)
    if entry['closed']:
        abort(409, description='This METSOA has already been posted and closed; debtor assignment cannot be changed.')
    if entry.get('assigned_tenant_id') == tenant_id:
        posting.db.session.commit()
        return False

    event_data = dict(
        event='assigned',
        register_id=reg_id,
        month=entry['month'],
        property_id=property_id,
        assigned_tenant_id=tenant_id,
        assigned_by=current_user.id,
        assigned_at=datetime.now(timezone.utc).isoformat(),
    )
    posting.db.session.execute(text('''INSERT INTO bil_utilities_capture_audit
        (property_id, kind, record_id, actor_id, after_data)
        VALUES (:p, :kind, :rid, :u, CAST(:data AS json))'''),
        dict(p=property_id, kind=KIND, rid=_month_record_id(entry['month']),
             u=current_user.id, data=json.dumps(event_data, sort_keys=True)))
    posting.db.session.commit()
    return True


def post_to_soa(property_id, form):
    """Atomically post assigned METSOA as Metro Charges and close the METSOA Register entry."""
    require_ready()
    _authorise_property(property_id)
    reg_id = (form.get('register_id') or '').strip()
    if not reg_id:
        abort(400, description='Select a METSOA Register entry.')
    folded = _fold_events(property_id)
    entry = folded.get(reg_id)
    if entry is None:
        abort(404)
    _lock_month(property_id, entry['month'])
    folded = _fold_events(property_id)
    entry = folded.get(reg_id)
    if entry is None:
        abort(404)
    _verify_token(entry, property_id, form)
    if entry['closed']:
        posting.db.session.commit()
        return False, entry.get('ledger_ref')

    active_debtors, _ = _active_debtors(property_id)
    raw_tenant = (form.get('tenant_id') or '').strip()
    if raw_tenant:
        try:
            tenant_id = int(raw_tenant)
        except (ValueError, TypeError):
            abort(400, description='Select an active debtor for this property.')
        if not any(t['id'] == tenant_id for t in active_debtors):
            abort(404, description='Select an active debtor registered to this property.')
    else:
        tenant_id = entry.get('assigned_tenant_id')
        if tenant_id is None:
            abort(400, description='Select an active debtor before posting to SOA.')
        if not any(t['id'] == tenant_id for t in active_debtors):
            abort(409, description='The assigned debtor is archived or no longer active on this property. Select an active debtor before posting.')

    posting_key = _posting_key(property_id, entry['month'])
    accounting_date = _accounting_date(entry)
    period_label = _billing_period_label(entry['month'])
    description = f'Metro Charges — {period_label}'
    posted_at = datetime.now(timezone.utc).isoformat()
    audit = dict(
        source='metsoa_register',
        register_id=reg_id,
        source_audit_id=entry['source_audit_id'],
        property_id=property_id,
        tenant_id=tenant_id,
        month=entry['month'],
        billing_period=period_label,
        accounting_date=accounting_date.isoformat(),
        amount=str(entry['amount']),
        snapshot_hash=entry['snapshot_hash'],
        recorded_by=current_user.id,
        recorded_at=posted_at,
        posted_date=today().isoformat(),
    )
    digest = hashlib.sha256(json.dumps(dict(
        register_id=reg_id,
        property_id=property_id,
        tenant_id=tenant_id,
        month=entry['month'],
        amount=str(entry['amount']),
        snapshot_hash=entry['snapshot_hash'],
    ), sort_keys=True).encode()).hexdigest()

    def close_register(entry_id, ref):
        close_event = dict(
            event='posted',
            register_id=reg_id,
            month=entry['month'],
            billing_period=period_label,
            accounting_date=accounting_date.isoformat(),
            property_id=property_id,
            tenant_id=tenant_id,
            amount=str(entry['amount']),
            ledger_entry_id=entry_id,
            ledger_ref=ref,
            snapshot_hash=entry['snapshot_hash'],
            status='closed',
            posted_by=current_user.id,
            posted_at=posted_at,
        )
        posting.db.session.execute(text('''INSERT INTO bil_utilities_capture_audit
            (property_id, kind, record_id, actor_id, after_data)
            VALUES (:p, :kind, :rid, :u, CAST(:data AS json))'''),
            dict(p=property_id, kind=KIND, rid=_month_record_id(entry['month']),
                 u=current_user.id, data=json.dumps(close_event, sort_keys=True)))

    created, _, ref = posting.post_register_charge(
        property_id,
        tenant_id,
        txn_date=accounting_date,
        period_month=entry['month'],
        description=description,
        amount=entry['amount'],
        posting_key=posting_key,
        digest=digest,
        notes='PMMETSOAREG:' + json.dumps(audit, sort_keys=True),
        on_after_insert=close_register,
        commit=True,
    )
    return created, ref
