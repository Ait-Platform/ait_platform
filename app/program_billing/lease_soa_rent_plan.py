"""Lease-backed Monthly Rent Schedule, Deposit & Rent Register using shared atomic posting."""
import calendar
import hashlib
import json
import re
from datetime import date, datetime, timedelta, timezone
from decimal import Decimal, InvalidOperation
from flask import abort
from flask_login import current_user
from itsdangerous import BadSignature
from sqlalchemy import inspect, text
from . import lease_soa_fixed as fixed
from . import lease_soa_posting as posting
from .lease_certificate import selected_tenants
from .lease_soa_dates import today
from .tenant_reference import account_number, customer_code, read as read_tenant_reference

LEASE_LINK_KIND = 'pm_rent_lease_link'


def month_date(start, offset):
    year, month = divmod(start.year * 12 + start.month - 1 + offset, 12)
    return date(year, month + 1, min(start.day, calendar.monthrange(year, month + 1)[1]))


def _norm_identity(value):
    return re.sub(r'[^a-z0-9]', '', str(value or '').casefold())


def _norm_name(value):
    return ' '.join(str(value or '').casefold().split())


def _parse_zar(raw):
    text_val = str(raw or '').strip()
    if not text_val or re.search(r'\[[^\]]+\]', text_val):
        return None
    low = text_val.lower()
    if low in ('n/a', 'na', 'not applicable', 'none', '-', '—'):
        return None
    cleaned = re.sub(r'^[rR]\s*', '', text_val).replace(',', '').replace(' ', '')
    if not re.fullmatch(r'[0-9]{1,8}(?:\.[0-9]{1,2})?', cleaned):
        return None
    amount = Decimal(cleaned)
    if not amount.is_finite() or amount <= 0 or amount > Decimal('99999999.99'):
        return None
    return amount.quantize(Decimal('0.01'))


def _parse_date(raw):
    text_val = str(raw or '').strip()
    if not text_val or re.search(r'\[[^\]]+\]', text_val):
        return None
    cleaned = text_val.replace('/', '-')[:10]
    if not re.fullmatch(r'\d{4}-\d{2}-\d{2}', cleaned):
        return None
    try:
        return date.fromisoformat(cleaned)
    except ValueError:
        return None


def _parse_duration_months(raw_duration, start, raw_expiry):
    raw = str(raw_duration or '').strip()
    if raw:
        match = re.match(r'^(\d+)\s*(months?|years?)?\b', raw, re.I)
        if match:
            months = int(match[1]) * (12 if (match[2] or '').lower().startswith('year') else 1)
            if 1 <= months <= 1200:
                return months
    expiry = _parse_date(raw_expiry)
    if start is not None and expiry is not None and expiry >= start:
        # Derive whole months from commencement to expiry (inclusive of expiry day)
        next_day = expiry + timedelta(days=1)
        months = (next_day.year - start.year) * 12 + (next_day.month - start.month)
        if next_day.day < start.day and months > 0:
            months -= 1
        if months <= 0:
            months = max(1, (expiry.year - start.year) * 12 + (expiry.month - start.month) + 1)
        if 1 <= months <= 1200:
            return months
    return 0


def _parse_adjustments(amounts):
    adjustments = []
    for idx in (1, 2, 3):
        applicability = str(amounts.get(f'adjustment_{idx}_applicability', '') or '').strip().lower()
        if applicability in ('after_expiry', 'not_applicable', 'none'):
            continue
        raw_date = str(amounts.get(f'adjustment_{idx}_date', '') or '').strip()
        raw_amount = str(amounts.get(f'adjustment_{idx}_amount', '') or '').strip()
        if not raw_date or not raw_amount:
            continue
        adj_date = _parse_date(raw_date)
        adj_amount = _parse_zar(raw_amount)
        if adj_date is None or adj_amount is None:
            continue
        adjustments.append((adj_date, adj_amount))
    adjustments.sort(key=lambda item: item[0])
    return adjustments


def _amount_for_due(base_amount, adjustments, due):
    amount = base_amount
    for adj_date, adj_amount in adjustments:
        if due >= adj_date:
            amount = adj_amount
    return amount


def _parse_deposit(items):
    amounts_map = items.get('_amounts') or {}
    raw = amounts_map.get('deposit_amount')
    if not raw:
        raw = (items.get('s1-28') or {}).get('value')
    return _parse_zar(raw)


def _audit_available():
    catalog = inspect(posting.db.session.connection())
    if not catalog.has_table('bil_utilities_capture_audit'):
        return False
    return {'id', 'property_id', 'kind', 'record_id', 'actor_id', 'after_data'} <= {
        c['name'] for c in catalog.get_columns('bil_utilities_capture_audit')}


def _explicit_linked_draft_id(property_id, tenant_id):
    if not _audit_available():
        return None
    row = posting.db.session.execute(text('''SELECT after_data FROM bil_utilities_capture_audit
        WHERE property_id=:p AND kind=:kind AND record_id=:t
        ORDER BY id DESC LIMIT 1'''),
        dict(p=property_id, kind=LEASE_LINK_KIND, t=tenant_id)).scalar()
    if isinstance(row, str):
        try:
            row = json.loads(row)
        except ValueError:
            return None
    if isinstance(row, dict) and row.get('draft_id'):
        return str(row['draft_id'])
    return None


def _draft_claimed_by_other_active(items, tenant_id, active_ids):
    lessees = selected_tenants(items)
    for party in lessees:
        val = str(party.get('tenant_id') or '').strip()
        if val.isdigit():
            pid = int(val)
            if pid != tenant_id and pid in active_ids:
                return True
    return False


def _draft_matches_tenant(items, tenant_row, debtor_code, legacy_ref, active_ids):
    lessees = selected_tenants(items)
    if any(str(p.get('tenant_id')) == str(tenant_row['id']) for p in lessees):
        return 1
    tenant_id_norm = _norm_identity(tenant_row.get('identity_number'))
    tenant_name_norm = _norm_name(tenant_row.get('name'))
    tenant_email_norm = str(tenant_row.get('email') or '').strip().casefold()
    for party in lessees:
        val = str(party.get('tenant_id') or '').strip()
        # Never steal a draft explicitly linked to a different ACTIVE debtor on this property.
        if val.isdigit() and int(val) != tenant_row['id'] and int(val) in active_ids:
            continue
        party_id_norm = _norm_identity(party.get('identity_number'))
        if tenant_id_norm and party_id_norm and tenant_id_norm == party_id_norm:
            return 2
        party_ref = str(party.get('tenant_reference') or '').strip()
        if party_ref and party_ref in {v for v in (legacy_ref, debtor_code) if v}:
            return 2
    for party in lessees:
        val = str(party.get('tenant_id') or '').strip()
        if val.isdigit() and int(val) != tenant_row['id'] and int(val) in active_ids:
            continue
        party_name_norm = _norm_name(party.get('legal_name') or party.get('name'))
        party_email_norm = str(party.get('email') or '').strip().casefold()
        if tenant_name_norm and party_name_norm and tenant_name_norm == party_name_norm:
            return 3
        if tenant_email_norm and party_email_norm and tenant_email_norm == party_email_norm:
            return 3
    return 0


def _legacy_bil_lease(property_id, tenant_id):
    catalog = inspect(posting.db.session.connection())
    if not catalog.has_table('bil_lease'):
        return None
    lcols = {c['name'] for c in catalog.get_columns('bil_lease')}
    if not {'id', 'tenant_id', 'start_date', 'end_date', 'rent_amount'} <= lcols:
        return None
    tcols = {c['name'] for c in catalog.get_columns('bil_tenant')} if catalog.has_table('bil_tenant') else set()
    if 'property_id' in lcols:
        relation = 'JOIN bil_property p ON p.id=l.property_id'
    elif 'sectional_unit_id' in lcols and catalog.has_table('bil_sectional_unit') and {'id', 'property_id'} <= {c['name'] for c in catalog.get_columns('bil_sectional_unit')}:
        relation = 'JOIN bil_sectional_unit unit ON unit.id=l.sectional_unit_id JOIN bil_property p ON p.id=unit.property_id'
    elif 'property_id' in tcols:
        relation = 'JOIN bil_tenant lt ON lt.id=l.tenant_id JOIN bil_property p ON p.id=lt.property_id'
    else:
        return None
    day_col = 'l.day_of_month' if 'day_of_month' in lcols else 'NULL AS day_of_month'
    row = posting.db.session.execute(text(f'''SELECT l.id,l.start_date,l.end_date,l.rent_amount,{day_col}
        FROM bil_lease l {relation}
        WHERE l.tenant_id=:t AND p.id=:p AND p.manager_id=:m AND p.is_archived=false
        ORDER BY l.id DESC LIMIT 1'''), dict(t=tenant_id, p=property_id, m=current_user.id)).mappings().first()
    return dict(row) if row else None


def _property_drafts(property_id):
    catalog = inspect(posting.db.session.connection())
    if not catalog.has_table('bil_lease_draft'):
        return []
    return posting.db.session.execute(text("""SELECT id,version,items FROM bil_lease_draft
        WHERE property_id=:p AND manager_id=:m AND COALESCE(status,'draft') NOT IN ('archived','cancelled','deleted')
        ORDER BY updated_at DESC,id DESC"""), dict(p=property_id, m=current_user.id)).mappings().all()


def linkable_drafts(property_id, tenant_id):
    """Return unlinked/archived-lessee property Lease Kit drafts eligible to link to this debtor."""
    posting.authorise(property_id, tenant_id)
    if not _audit_available():
        return []
    from .lease_soa import tenants_for
    active_ids = {t['id'] for t in tenants_for(property_id) if not t['archived']}
    results = []
    for d in _property_drafts(property_id):
        items = d['items'] or {}
        if _draft_claimed_by_other_active(items, tenant_id, active_ids):
            continue
        amounts_map = items.get('_amounts') or {}
        period = items.get('_period') or {}
        rent = _parse_zar(amounts_map.get('monthly_rent') or (items.get('s1-21') or {}).get('value'))
        deposit = _parse_deposit(items)
        if rent is None and deposit is None:
            continue
        lessees = selected_tenants(items)
        lessee_names = ', '.join(filter(None, ((p.get('legal_name') or p.get('name') or '').strip() for p in lessees)))
        start = _parse_date(period.get('commencement_date') or (items.get('s1-18') or {}).get('value') or amounts_map.get('rent_effective_date'))
        months = _parse_duration_months(period.get('duration_months') or (items.get('s1-17') or {}).get('value'),
                                        start, period.get('expiry_date') or (items.get('s1-20') or {}).get('value'))
        token = posting.token(property_id, tenant_id, 'lease-link:' + str(d['id']))
        results.append(dict(
            draft_id=str(d['id']),
            lessee_names=lessee_names or 'No tenant selected in draft',
            monthly_rent=rent,
            deposit_amount=deposit,
            start=start,
            months=months,
            token=token,
        ))
    return results


def link_lease(property_id, tenant_id, form):
    """Explicitly link an existing property Lease Kit draft to this active debtor without mutating the draft."""
    posting.authorise(property_id, tenant_id)
    if not _audit_available():
        abort(503, description='Lease linking requires the PM utilities audit table.')
    draft_id = (form.get('draft_id') or '').strip()
    if not draft_id:
        abort(400, description='Select a saved lease draft to link.')
    try:
        scope = posting.signer().loads(form.get('posting_key', ''))
        if not isinstance(scope, list) or len(scope) != 5 or scope[:4] != [current_user.id, property_id, tenant_id, 'lease-link:' + draft_id]:
            raise BadSignature('scope')
    except (BadSignature, TypeError):
        abort(409, description='The lease selection expired or is invalid. Reload Rent before linking.')
    from .lease_soa import tenants_for
    active_ids = {t['id'] for t in tenants_for(property_id) if not t['archived']}
    draft = next((d for d in _property_drafts(property_id) if str(d['id']) == draft_id), None)
    if draft is None or _draft_claimed_by_other_active(draft['items'] or {}, tenant_id, active_ids):
        abort(404, description='The selected lease draft is not available for this debtor.')
    payload = dict(draft_id=draft_id, tenant_id=tenant_id, property_id=property_id,
                   linked_by=current_user.id, linked_at=datetime.now(timezone.utc).isoformat())
    posting.db.session.execute(text('''INSERT INTO bil_utilities_capture_audit
        (property_id, kind, record_id, actor_id, after_data)
        VALUES (:p, :kind, :t, :u, CAST(:data AS json))'''),
        dict(p=property_id, kind=LEASE_LINK_KIND, t=tenant_id, u=current_user.id, data=json.dumps(payload, sort_keys=True)))
    posting.db.session.commit()
    return 'Lease linked to this debtor.'


def _deposit_status(property_id, tenant_id, deposit_amount, debtor_code):
    if deposit_amount is None:
        return None
    dep_key = hashlib.sha256(f'PMDEPOSIT:{tenant_id}:{property_id}'.encode()).hexdigest()[:32]
    existing = posting.db.session.execute(text('''SELECT id, ref FROM bil_tenant_ledger
        WHERE tenant_id=:t AND (posting_key=:key OR lower(btrim(description)) IN ('security deposit','deposit'))
        ORDER BY id ASC LIMIT 1'''), dict(t=tenant_id, key=dep_key)).mappings().first()
    ref = existing['ref'] if existing else None
    return dict(
        amount=deposit_amount,
        debtor_code=debtor_code,
        ref=ref,
        status='Posted' if ref else 'Open',
        closed=bool(ref),
        can_post=not ref,
        posting_key=dep_key,
    )


def plan(property_id, tenant_id):
    posting.authorise(property_id, tenant_id)
    tenant_row = posting.db.session.execute(text("""SELECT id,name,email,notes,
        to_jsonb(t)->>'identity_number' AS identity_number,
        to_jsonb(t)->>'customer_code' AS customer_code
        FROM bil_tenant t WHERE id=:t AND manager_id=:m"""), dict(t=tenant_id, m=current_user.id)).mappings().first()
    if tenant_row is None:
        abort(404)
    assigned_code = tenant_row.get('customer_code')
    debtor_code = customer_code(tenant_row['id'], tenant_row['name'], assigned_code) if assigned_code else account_number(tenant_row['id'])
    legacy_ref = read_tenant_reference(tenant_row.get('notes'))

    from .lease_soa import tenants_for
    active_ids = {t['id'] for t in tenants_for(property_id) if not t['archived']}

    drafts = _property_drafts(property_id)
    draft = None
    linked_id = _explicit_linked_draft_id(property_id, tenant_id)
    if linked_id:
        draft = next((d for d in drafts if str(d['id']) == linked_id), None)
    if draft is None and drafts:
        for priority in (1, 2, 3):
            matches = [d for d in drafts if _draft_matches_tenant(d['items'] or {}, tenant_row, debtor_code, legacy_ref, active_ids) == priority]
            if matches:
                draft = next(
                    (d for d in matches if _parse_zar(((d['items'] or {}).get('_amounts') or {}).get('monthly_rent') or ((d['items'] or {}).get('s1-21') or {}).get('value')) is not None),
                    matches[0],
                )
                break

    adjustments = []
    source_id = None
    source_version = None
    due_day = None
    due_dates_list = []
    deposit_amount = None

    if draft is not None:
        items = draft['items'] or {}
        period = items.get('_period') or {}
        amounts_map = items.get('_amounts') or {}
        deposit_amount = _parse_deposit(items)

        def value(key, legacy):
            return period.get(key) or (items.get(legacy) or {}).get('value', '')

        start = _parse_date(value('commencement_date', 's1-18') or amounts_map.get('rent_effective_date'))
        months = _parse_duration_months(value('duration_months', 's1-17'), start, value('expiry_date', 's1-20'))
        amount = _parse_zar(amounts_map.get('monthly_rent') or (items.get('s1-21') or {}).get('value'))
        if amount is None:
            raise ValueError('Save a valid monthly rent, commencement date and duration in Lease Kit first.')
        if start is None or months <= 0:
            missing_fields = []
            if start is None:
                missing_fields.append('Commencement Date')
            if months <= 0:
                missing_fields.append('Duration / Expiry Date')
            raise ValueError(
                f"Save a valid monthly rent, commencement date and duration in Lease Kit first "
                f"(found Monthly Rent R {amount:,.2f}, missing {' and '.join(missing_fields)} in Lease Period)."
            )
        adjustments = _parse_adjustments(amounts_map)
        end = month_date(start, months) - timedelta(days=1)
        source_id = str(draft['id'])
        source_version = draft['version']
        due_day = start.day
        due_dates_list = [month_date(start, offset) for offset in range(months)]
    else:
        legacy_lease = _legacy_bil_lease(property_id, tenant_id)
        if legacy_lease is None:
            raise ValueError('No saved Lease Kit draft selects this registered tenant.')
        start = _parse_date(legacy_lease['start_date'])
        end = _parse_date(legacy_lease['end_date'])
        amount = _parse_zar(legacy_lease['rent_amount'])
        if start is None or end is None or end < start or amount is None:
            raise ValueError('Save a valid monthly rent, commencement date and duration in Lease Kit first.')
        try:
            due_day = int(legacy_lease['day_of_month']) if legacy_lease.get('day_of_month') else start.day
        except (ValueError, TypeError):
            due_day = start.day
        if not 1 <= due_day <= 31:
            due_day = start.day
        cursor = start.replace(day=1)
        while cursor <= end and len(due_dates_list) < 1200:
            due = fixed.scheduled_date(cursor.year, cursor.month, due_day)
            if start <= due <= end:
                due_dates_list.append(due)
            cursor = date(cursor.year + 1, 1, 1) if cursor.month == 12 else date(cursor.year, cursor.month + 1, 1)
        if not due_dates_list:
            raise ValueError('Save a valid monthly rent, commencement date and duration in Lease Kit first.')
        source_id = 'bil_lease:' + str(legacy_lease['id'])
        source_version = 1

    schedule = fixed.for_account(property_id, tenant_id)
    assigned = bool(schedule and schedule['amount'] == amount and schedule['pm_start_date'] == start and
                    schedule['pm_end_date'] == end and schedule['day_of_month'] == due_day and schedule['pm_active'])
    snapshot = hashlib.sha256(json.dumps([
        source_id, source_version, str(amount), str(deposit_amount) if deposit_amount else None,
        str(start), str(end), [[str(d), str(a)] for d, a in adjustments],
        schedule['pm_version'] if schedule else None
    ]).encode()).hexdigest()
    key = posting.token(property_id, tenant_id, 'rent-plan:' + snapshot)
    utilities = fixed.require_schema()
    category = " AND COALESCE(fixed_charge_type,'rent')='rent'" if utilities else ''
    posted = {r['month']: r['ref'] for r in posting.db.session.execute(text("""SELECT month,ref FROM bil_tenant_ledger
        WHERE tenant_id=:t AND rent_property_id=:p AND rent_schedule_id IS NOT NULL""" + category),
        dict(t=tenant_id, p=property_id)).mappings()}
    rows = []
    total = Decimal('0.00')
    for due in due_dates_list:
        row_amount = _amount_for_due(amount, adjustments, due)
        total += row_amount
        ref = posted.get(due.strftime('%Y-%m'))
        status = 'Posted' if ref else ('Open' if due <= today() else 'Upcoming')
        rows.append(dict(month=due.strftime('%B %Y'), period=due.strftime('%Y-%m'), due=due,
                         debtor_code=debtor_code, amount=row_amount, ref=ref, status=status,
                         closed=bool(ref), can_post=not ref and due <= today()))
    deposit = _deposit_status(property_id, tenant_id, deposit_amount, debtor_code)
    return dict(draft_id=source_id, version=source_version, amount=amount, start=start, end=end,
                day_of_month=due_day, debtor_code=debtor_code, has_adjustments=bool(adjustments),
                deposit=deposit, rows=rows, total=total, assigned=assigned, schedule=schedule,
                key=key, snapshot=snapshot)


def verify_key(result, property_id, tenant_id, form):
    try:
        scope = posting.signer().loads(form.get('posting_key', ''))
        if not isinstance(scope, list) or len(scope) != 5 or scope[:4] != [current_user.id, property_id, tenant_id, 'rent-plan:' + result['snapshot']]:
            raise BadSignature('scope')
    except (BadSignature, TypeError):
        abort(409, description='The lease or schedule changed. Reload Fixed Charges before assigning or posting.')


def act(property_id, tenant_id, form):
    posting.authorise(property_id, tenant_id)
    if form.get('rent_action') == 'link_lease':
        return link_lease(property_id, tenant_id, form)
    lock = int.from_bytes(hashlib.sha256(('PMFIXED:' + str(property_id) + ':' + str(tenant_id)).encode()).digest()[:8], 'big', signed=True)
    posting.db.session.execute(text('SELECT pg_advisory_xact_lock(:key)'), dict(key=lock))
    posting.db.session.execute(text('SELECT id FROM bil_tenant_recurring WHERE pm_rent_schedule AND pm_property_id=:p AND tenant_id=:t FOR UPDATE'),
                               dict(p=property_id, t=tenant_id)).all()
    result = plan(property_id, tenant_id)
    verify_key(result, property_id, tenant_id, form)
    action = form.get('rent_action')
    if action == 'assign':
        if result['assigned']:
            posting.db.session.commit()
            return 'Rent schedule is already assigned.'
        fixed.save(property_id, tenant_id, dict(
            charge_type='rent', amount=str(result['amount']),
            start_date=str(result['start']), end_date=str(result['end']),
            day_of_month=str(result['day_of_month']), status='active',
            posting_key=fixed.form_token(property_id, tenant_id, result['schedule'])))
        return 'Monthly rent schedule assigned. No charges were posted.'
    if action == 'post_deposit':
        deposit = result.get('deposit')
        if deposit is None:
            abort(400, description='No security deposit amount is recorded on this lease.')
        if deposit['closed']:
            posting.db.session.commit()
            return 'Security deposit was already posted; no duplicate was recorded.'
        post_date = today()
        period_month = post_date.strftime('%Y-%m')
        audit = dict(source='lease_deposit', draft_id=result['draft_id'], property_id=property_id,
                     tenant_id=tenant_id, amount=str(deposit['amount']),
                     recorded_by=current_user.id, recorded_at=datetime.now(timezone.utc).isoformat())
        digest = hashlib.sha256(json.dumps([result['draft_id'], property_id, tenant_id, str(deposit['amount'])]).encode()).hexdigest()
        created, _, ref = posting.post_register_charge(
            property_id, tenant_id, txn_date=post_date, period_month=period_month,
            description='Security Deposit', amount=deposit['amount'],
            posting_key=deposit['posting_key'], digest=digest,
            notes='PMDEPOSIT:' + json.dumps(audit, sort_keys=True), commit=True)
        return (f'Security deposit posted to Tenant Ledger ({ref}).' if ref else 'Security deposit posted to Tenant Ledger.') if created else 'Security deposit was already posted; no duplicate was recorded.'
    if action != 'post':
        abort(400)
    try:
        due = date.fromisoformat(form.get('due', ''))
    except ValueError:
        abort(400)
    row = next((r for r in result['rows'] if r['due'] == due), None)
    if row is None or due > today():
        abort(400, description='Only a due month in this lease schedule may be posted.')
    from .pm_debtor_lifecycle import recurring_allowed
    if not recurring_allowed(posting.db.session, tenant_id, due):
        abort(409, description='Restore this archived debtor before posting rent.')
    if result['schedule'] is None:
        # Store schedule metadata as inactive so background auto-posting does not
        # fire merely because a lease exists; each month is explicitly posted.
        fixed.save(property_id, tenant_id, dict(
            charge_type='rent', amount=str(result['amount']),
            start_date=str(result['start']), end_date=str(result['end']),
            day_of_month=str(result['day_of_month']), status='inactive',
            posting_key=fixed.form_token(property_id, tenant_id, None)), commit=False)
        result['schedule'] = fixed.for_account(property_id, tenant_id)
    schedule = result['schedule']
    utilities = fixed.require_schema()
    period_month = due.strftime('%Y-%m')
    type_filter = " AND COALESCE(fixed_charge_type,'rent')='rent'" if utilities else ''
    already = posting.db.session.execute(text("""SELECT EXISTS(SELECT 1 FROM bil_tenant_ledger
        WHERE tenant_id=:t AND rent_property_id=:p AND month=:month AND rent_schedule_id IS NOT NULL""" + type_filter + ')'),
        dict(t=tenant_id, p=property_id, month=period_month)).scalar()
    if already:
        posting.db.session.commit()
        return 'This month was already posted; no duplicate was recorded.'
    posting_key = hashlib.sha256(('PMRENT:' + str(tenant_id) + ':' + str(property_id) + ':' + period_month).encode()).hexdigest()[:32]
    digest = hashlib.sha256(json.dumps([schedule['id'], str(due), str(row['amount'])]).encode()).hexdigest()
    extra = dict(rent_schedule_id=schedule['id'], rent_property_id=property_id)
    if utilities:
        extra['fixed_charge_type'] = 'rent'
    created, _, _ = posting.post_register_charge(
        property_id, tenant_id, txn_date=due, period_month=period_month,
        description='Rent Due', amount=row['amount'], posting_key=posting_key,
        digest=digest, extra_update=extra, commit=True)
    return 'Rent posted to Tenant Ledger.' if created else 'This month was already posted; no duplicate was recorded.'
