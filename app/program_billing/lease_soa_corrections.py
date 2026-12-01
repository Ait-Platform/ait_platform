"""Direct editing of unfinalised PM ledger transactions (with internal audit) and
append-only reversal/replacement corrections for finalised transactions."""
import hashlib
import json
import re
from datetime import date, datetime, timezone
from decimal import Decimal, InvalidOperation
from flask import abort
from flask_login import current_user
from itsdangerous import BadSignature
from sqlalchemy import inspect, text
from app.extensions import db
from . import lease_soa_posting as posting
from .lease_soa_dates import effective_date as parse_effective_date
from .lease_soa_ledger import is_opening_entry, source_kind as detect_source_kind

AUDIT_COLUMNS = {'correction_of', 'correction_role', 'correction_group', 'correction_actor',
                 'correction_recorded_at', 'correction_reason'}
EDIT_AUDIT_KIND = 'ledger_edit'


def require_schema():
    posting.require_posting_schema()
    catalog = inspect(db.session.connection())
    if (not AUDIT_COLUMNS <= {c['name'] for c in catalog.get_columns('bil_tenant_ledger')} or
            not {'uq_pm_ledger_correction_role', 'uq_pm_ledger_correction_group'} <= {
                i['name'] for i in catalog.get_indexes('bil_tenant_ledger') if i['unique']} or
            'fk_pm_ledger_correction_tenant' not in {i['name'] for i in catalog.get_foreign_keys('bil_tenant_ledger')} or
            'ck_pm_ledger_correction_audit' not in {i['name'] for i in catalog.get_check_constraints('bil_tenant_ledger')}):
        abort(503, description='Controlled corrections require migration pm_soa_002. No transaction was changed.')


def _audit_table_columns():
    catalog = inspect(db.session.connection())
    if not catalog.has_table('bil_utilities_capture_audit'):
        return set()
    return {c['name'] for c in catalog.get_columns('bil_utilities_capture_audit')}


def target(tenant_id, row_id, lock=False):
    require_schema()
    catalog = inspect(db.session.connection())
    cols = {c['name'] for c in catalog.get_columns('bil_tenant_ledger')}
    extras = ',posting_notes' if 'posting_notes' in cols else ',NULL AS posting_notes'
    extras += ',rent_schedule_id' if 'rent_schedule_id' in cols else ',NULL AS rent_schedule_id'
    extras += ',fixed_charge_type' if 'fixed_charge_type' in cols else ',NULL AS fixed_charge_type'
    row = db.session.execute(text('''SELECT id,tenant_id,txn_date,description,kind,amount,ref,
        correction_role''' + extras + ''' FROM bil_tenant_ledger WHERE id=:id AND tenant_id=:t''' +
        (' FOR UPDATE' if lock else '')), dict(id=row_id, t=tenant_id)).mappings().first()
    if row is None:
        abort(404)
    try:
        amount = Decimal(str(row['amount']))
        if not amount.is_finite() or abs(amount) > Decimal('99999999.99'):
            raise InvalidOperation()
    except (InvalidOperation, ValueError, TypeError):
        abort(503, description='The source amount cannot be edited or reversed safely. No correction was saved.')
    data = dict(row)
    from . import lease_soa_finalisation as finalisation
    data['source_kind'] = detect_source_kind(data)
    data['locked'] = finalisation.is_locked(tenant_id, data)
    data['is_opening'] = is_opening_entry(data)
    return data


def fingerprint(row):
    return hashlib.sha256(json.dumps(
        [row['id'], row['tenant_id'], str(row['txn_date']), row['description'],
         row['kind'], str(row['amount']), row['ref']], ensure_ascii=False).encode()).hexdigest()


def form_token(property_id, tenant_id, row):
    return posting.token(property_id, tenant_id, 'correction:' + str(row['id']) + ':' + fingerprint(row))


def _direction_for_amount(amount):
    dec = Decimal(str(amount))
    if dec < 0:
        return 'credit'
    if dec > 0:
        return 'debit'
    return 'zero'


def _direct_kind(original, opening, direction, description):
    if original.get('correction_role') == 'replacement':
        return 'opening_adjustment' if opening else 'correction_replacement'
    if opening:
        return 'opening_balance'
    if direction == 'credit':
        return posting.NON_CASH_CREDIT_KINDS.get(description, 'payment')
    return 'charge'


def _record_direct_edit_audit(audit_cols, property_id, row_id, before_payload, after_payload):
    if 'before_data' in audit_cols:
        db.session.execute(text('''INSERT INTO bil_utilities_capture_audit
            (property_id, kind, record_id, actor_id, before_data, after_data)
            VALUES (:p, :kind, :rid, :u, CAST(:before AS json), CAST(:after AS json))'''),
            dict(p=property_id, kind=EDIT_AUDIT_KIND, rid=row_id, u=current_user.id,
                 before=json.dumps(before_payload, sort_keys=True),
                 after=json.dumps(after_payload, sort_keys=True)))
    else:
        db.session.execute(text('''INSERT INTO bil_utilities_capture_audit
            (property_id, kind, record_id, actor_id, after_data)
            VALUES (:p, :kind, :rid, :u, CAST(:after AS json))'''),
            dict(p=property_id, kind=EDIT_AUDIT_KIND, rid=row_id, u=current_user.id,
                 after=json.dumps(after_payload, sort_keys=True)))


def correct(property_id, tenant_id, row_id, form):
    """Edit unfinalised transactions directly (with internal audit) or record an
    audited reversal+replacement pair for finalised transactions."""
    require_schema()
    posting.authorise(property_id, tenant_id)
    try:
        scope = posting.signer().loads(form.get('posting_key', ''))
        expected = [current_user.id, property_id, tenant_id]
        if (not isinstance(scope, list) or len(scope) != 5 or scope[:3] != expected or
                not isinstance(scope[3], str) or not scope[3].startswith('correction:' + str(row_id) + ':') or
                not re.fullmatch('[a-f0-9]{32}', scope[4])):
            raise BadSignature('scope')
    except (BadSignature, TypeError):
        raise ValueError('This correction form is invalid. Open Edit again.')

    try:
        raw_date = form.get('txn_date', '').strip()
        if not re.fullmatch(r'\d{4}-\d{2}-\d{2}', raw_date):
            raise ValueError()
        effective_date = date.fromisoformat(raw_date)
    except ValueError:
        raise ValueError('Enter a valid transaction date.')

    reason = (form.get('reason') or '').strip()
    if len(reason) > 2000 or '\x00' in reason:
        raise ValueError('Notes/reason must contain at most 2000 characters.')

    # Serialise retries, finalisation boundaries, and corrections of this transaction.
    from . import lease_soa_finalisation as finalisation
    lock = int.from_bytes(hashlib.sha256(('PMCORRECT:' + scope[4]).encode()).digest()[:8], 'big', signed=True)
    db.session.execute(text('SELECT pg_advisory_xact_lock(:key)'), dict(key=lock))
    finalisation.lock_tenant(tenant_id)
    original = target(tenant_id, row_id, lock=True)
    opening = original['is_opening']
    src_kind = original['source_kind']
    lock_state = finalisation.locked_state(tenant_id)
    locked = finalisation.is_locked(tenant_id, original, state=lock_state)

    try:
        original_amount = Decimal(str(original['amount'])).quantize(Decimal('0.01'))
        if not original_amount.is_finite() or abs(original_amount) > Decimal('99999999.99'):
            raise InvalidOperation()
    except (InvalidOperation, ValueError, TypeError):
        abort(503, description='The source amount cannot be edited or reversed safely. No correction was saved.')

    # --- PATH A: Direct edit before SOA finalisation (no reversal/replacement clutter) ---
    if not locked:
        audit_cols = _audit_table_columns()
        if not {'id', 'property_id', 'kind', 'record_id', 'actor_id', 'after_data'} <= audit_cols:
            abort(503, description='Direct transaction editing requires the PM audit table. No transaction was changed.')

        orig_dir = _direction_for_amount(original_amount)
        orig_abs = abs(original_amount)
        orig_desc = (original['description'] or '').strip()

        if src_kind in ('rent', 'deposit', 'metsoa'):
            submitted_dir = (form.get('direction') or orig_dir).strip()
            submitted_raw_amt = (form.get('amount') or str(orig_abs)).strip()
            submitted_desc = (form.get('description') or orig_desc).strip()
            try:
                if not re.fullmatch(r'[0-9]{1,8}(?:\.[0-9]{1,2})?', submitted_raw_amt):
                    raise ValueError()
                submitted_amt = Decimal(submitted_raw_amt).quantize(Decimal('0.01'))
            except (InvalidOperation, ValueError):
                raise ValueError('Source-linked Rent, Deposit and METSOA amounts cannot be edited directly.')
            if submitted_dir != orig_dir or submitted_amt != orig_abs or submitted_desc != orig_desc:
                raise ValueError(
                    'Source-linked Rent, Deposit and METSOA amounts come from the Lease or METSOA and cannot be '
                    'edited directly. You may correct the accounting date before finalisation; use Rental Allowance '
                    'or a separate credit adjustment for concessions.'
                )
            direction = orig_dir
            amount = orig_abs
            description = orig_desc
            new_kind = original['kind']
            new_signed = original_amount
        else:
            direction = (form.get('direction') or '').strip()
            if direction not in ('debit', 'credit', 'zero'):
                raise ValueError('Choose a debit or credit type.')
            raw = (form.get('amount') or '').strip()
            if not re.fullmatch(r'[0-9]{1,8}(?:\.[0-9]{1,2})?', raw):
                raise ValueError('Enter an amount with at most two decimal places, up to R99,999,999.99.')
            amount = Decimal(raw).quantize(Decimal('0.01'))
            if (direction == 'zero' and amount != 0) or (direction != 'zero' and amount <= 0):
                raise ValueError('Enter a positive debit/credit amount, or zero for an opening balance.')
            if direction == 'zero' and not opening:
                raise ValueError('Only an opening balance may have a zero amount.')
            if opening:
                description = 'Opening Balance correction' if original.get('correction_role') == 'replacement' else 'Opening Balance'
            else:
                description = (form.get('description') or '').strip()
            if (not description or len(description) > 255 or '\x00' in description or
                    (not opening and description.lower() == 'opening balance')):
                raise ValueError('Enter a description of at most 255 characters; Opening Balance is reserved.')
            new_kind = _direct_kind(original, opening, direction, description)
            new_signed = Decimal('0.00') if direction == 'zero' else (-amount if direction == 'credit' else amount)

        digest = hashlib.sha256(json.dumps(
            [scope[3], raw_date, description, direction, str(amount), reason],
            ensure_ascii=False).encode()).hexdigest()

        existing_edit = db.session.execute(text('''SELECT after_data FROM bil_utilities_capture_audit
            WHERE kind=:kind AND record_id=:id AND after_data->>'edit_key'=:key
            ORDER BY id DESC LIMIT 1'''),
            dict(kind=EDIT_AUDIT_KIND, id=row_id, key=scope[4])).scalar()
        if existing_edit is not None:
            if isinstance(existing_edit, str):
                existing_edit = json.loads(existing_edit)
            if (existing_edit or {}).get('edit_digest') != digest:
                abort(409, description='This edit form was already used for different details. No transaction was changed.')
            db.session.commit()
            return ('direct', False)

        if scope[3] != 'correction:' + str(row_id) + ':' + fingerprint(original):
            abort(409, description='The transaction changed after Edit was opened. Review the current transaction before retrying.')
        if original['correction_role'] == 'reversal':
            abort(409, description='A correction reversal is an audit entry. Edit its replacement transaction instead.')
        if db.session.execute(text('SELECT EXISTS(SELECT 1 FROM bil_tenant_ledger WHERE correction_of=:id)'),
                dict(id=row_id)).scalar():
            abort(409, description='This transaction has already been corrected. Edit its replacement transaction.')

        # Do not permit backdating an unfinalised entry into an earlier finalised period.
        if lock_state['locked_through'] is not None and effective_date <= lock_state['locked_through']:
            abort(
                409,
                description=(
                    f"Statements are finalised through {lock_state['locked_through'].isoformat()}. "
                    f"Choose a date after {lock_state['locked_through'].isoformat()}."
                ),
            )

        orig_date_obj = parse_effective_date(original['txn_date'])
        before_payload = dict(
            ref=original.get('ref') or '',
            txn_date=orig_date_obj.isoformat() if orig_date_obj else '',
            description=orig_desc,
            kind=original.get('kind') or '',
            direction=orig_dir,
            amount=str(original_amount),
        )
        actor_name = (getattr(current_user, 'name', None) or getattr(current_user, 'email', None) or f'User {current_user.id}').strip()
        after_payload = dict(
            tenant_id=tenant_id,
            ref=original.get('ref') or '',
            previous=before_payload,
            corrected=dict(
                txn_date=raw_date,
                description=description,
                kind=new_kind,
                direction=direction,
                amount=str(new_signed),
            ),
            source_kind=src_kind,
            reason=reason,
            edited_by=current_user.id,
            edited_by_name=actor_name,
            edited_at=datetime.now(timezone.utc).isoformat(),
            edit_key=scope[4],
            edit_digest=digest,
        )

        # Atomic in-place update + internal audit insert; identity (id) and reference (ref) are retained.
        db.session.execute(text('''UPDATE bil_tenant_ledger
            SET txn_date=:txn_date, month=:month, description=:description, kind=:kind, amount=:amount
            WHERE id=:id AND tenant_id=:tenant_id'''), dict(
            txn_date=effective_date,
            month=raw_date[:7],
            description=description,
            kind=new_kind,
            amount=new_signed,
            id=row_id,
            tenant_id=tenant_id,
        ))
        _record_direct_edit_audit(audit_cols, property_id, row_id, before_payload, after_payload)
        db.session.commit()
        return ('direct', True)

    # --- PATH B: Audited reversal + replacement after SOA finalisation ---
    direction = (form.get('direction') or '').strip()
    if direction not in ('debit', 'credit', 'zero'):
        raise ValueError('Choose a debit or credit type.')
    raw = (form.get('amount') or '').strip()
    if not re.fullmatch(r'[0-9]{1,8}(?:\.[0-9]{1,2})?', raw):
        raise ValueError('Enter an amount with at most two decimal places, up to R99,999,999.99.')
    amount = Decimal(raw).quantize(Decimal('0.01'))
    if (direction == 'zero' and amount != 0) or (direction != 'zero' and amount <= 0):
        raise ValueError('Enter a positive debit/credit amount, or zero for an opening marker correction.')
    if not reason:
        raise ValueError('A correction reason is required (at most 2000 characters).')

    description = 'Opening Balance correction' if opening else (form.get('description') or '').strip()
    if (not description or len(description) > 255 or '\x00' in description or
            description.lower() == 'opening balance'):
        raise ValueError('Enter a description of at most 255 characters; Opening Balance is reserved.')
    if direction == 'zero' and not opening:
        raise ValueError('Only an opening-balance correction may have a zero amount.')

    digest = hashlib.sha256(json.dumps([scope[3], raw_date, description, direction, str(amount), reason],
        ensure_ascii=False).encode()).hexdigest()
    existing = db.session.execute(text('''SELECT correction_role,posting_hash FROM bil_tenant_ledger
        WHERE correction_group=:key ORDER BY correction_role'''), dict(key=scope[4])).all()
    if existing:
        if existing != [('replacement', digest), ('reversal', digest)]:
            abort(409, description='This correction form was already used for different details. No new correction was saved.')
        db.session.commit()
        return ('reversal', False)

    if scope[3] != 'correction:' + str(row_id) + ':' + fingerprint(original):
        abort(409, description='The source transaction changed after Edit was opened. Review the current transaction before retrying.')
    if original['correction_role'] == 'reversal':
        abort(409, description='A correction reversal is an audit entry. Edit its replacement transaction instead.')
    if db.session.execute(text('SELECT EXISTS(SELECT 1 FROM bil_tenant_ledger WHERE correction_of=:id)'),
            dict(id=row_id)).scalar():
        abort(409, description='This transaction has already been corrected. Edit its replacement transaction.')
    if lock_state['locked_through'] is not None and effective_date <= lock_state['locked_through']:
        abort(
            409,
            description=(
                f"Statements are finalised through {lock_state['locked_through'].isoformat()}. "
                f"Date this adjustment after {lock_state['locked_through'].isoformat()} so finalised periods remain unchanged."
            ),
        )

    # Both rows and all audit metadata commit together or are rolled back together.
    for role, signed, kind, desc, key in (
        ('reversal', -original_amount, 'correction_reversal',
         'Reversal of ' + str(original['ref'] or 'transaction ' + str(row_id))[:220],
         hashlib.sha256((scope[4] + ':reversal').encode()).hexdigest()[:32]),
        ('replacement', -amount if direction == 'credit' else amount,
         'opening_adjustment' if opening else 'correction_replacement', description, scope[4])):
        entry = posting.ledger_model()(tenant_id=tenant_id, txn_date=effective_date,
            month=raw_date[:7], description=desc, kind=kind, amount=signed,
            ref=posting.next_reference('credit' if signed < 0 else 'debit'))
        db.session.add(entry)
        db.session.flush()
        db.session.execute(text('''UPDATE bil_tenant_ledger
            SET posting_key=:key,posting_hash=:digest,correction_of=:original,
                correction_role=:role,correction_group=:group,correction_actor=:actor,
                correction_recorded_at=CURRENT_TIMESTAMP,correction_reason=:reason
            WHERE id=:id'''), dict(key=key, digest=digest, original=row_id, role=role,
                group=scope[4], actor=current_user.id, reason=reason, id=entry.id))
        from .pm_debtor_lifecycle import mark_test_record
        mark_test_record(tenant_id, entry.id)
    db.session.commit()
    return ('reversal', True)
