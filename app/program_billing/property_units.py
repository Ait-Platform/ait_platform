"""Zero-migration property-specific Unit Register backed by bil_utilities_capture_audit.

Each property maintains its own manual unit identifiers and optional descriptions
with strict per-property duplicate prevention and manager isolation.
"""
from datetime import datetime, timezone
import json
import re

from flask import abort
from sqlalchemy import inspect, text

UNIT_KIND = 'property_unit'
IDENTIFIER_MAX_LEN = 80
DESCRIPTION_MAX_LEN = 300
PLACEHOLDER_RE = re.compile(r'\[[^\[\]]+\]')


def store_ready(session):
    catalog = inspect(session.connection())
    if not catalog.has_table('bil_utilities_capture_audit'):
        return False
    required = {'id', 'property_id', 'kind', 'record_id', 'actor_id', 'after_data'}
    return required <= {c['name'] for c in catalog.get_columns('bil_utilities_capture_audit')}


def _decode_json(raw):
    if isinstance(raw, str):
        try:
            return json.loads(raw)
        except ValueError:
            return {}
    return raw if isinstance(raw, dict) else {}


def format_unit_label(identifier, description=''):
    ident = (identifier or '').strip()
    desc = (description or '').strip()
    return f'{ident} — {desc}' if (ident and desc) else ident


def clean_identifier(raw):
    if raw is None or not isinstance(raw, str):
        raise ValueError('Unit identifier is required.')
    if '\x00' in raw or PLACEHOLDER_RE.search(raw):
        raise ValueError('Enter a valid unit identifier without placeholders.')
    cleaned = ' '.join(raw.split())
    if not cleaned:
        raise ValueError('Unit identifier is required.')
    if len(cleaned) > IDENTIFIER_MAX_LEN:
        raise ValueError(f'Unit identifier must be no more than {IDENTIFIER_MAX_LEN} characters.')
    return cleaned


def clean_description(raw):
    if raw is None:
        return ''
    if not isinstance(raw, str) or '\x00' in raw or PLACEHOLDER_RE.search(raw):
        raise ValueError('Enter a valid unit description without placeholders.')
    cleaned = ' '.join(raw.split())
    if len(cleaned) > DESCRIPTION_MAX_LEN:
        raise ValueError(f'Unit description must be no more than {DESCRIPTION_MAX_LEN} characters.')
    return cleaned


def _natural_sort_key(entry):
    parts = re.split(r'(\d+)', entry['identifier'].casefold())
    return ([int(p) if p.isdigit() else p for p in parts], entry['unit_id'])


def list_units(property_id, session):
    """Return all registered units for a single authorised property."""
    if property_id is None or not store_ready(session):
        return []
    rows = session.execute(text('''SELECT DISTINCT ON (record_id) record_id, after_data
        FROM bil_utilities_capture_audit
        WHERE property_id=:p AND kind=:kind
        ORDER BY record_id, id DESC'''), dict(p=int(property_id), kind=UNIT_KIND)).mappings().all()
    units = []
    for row in rows:
        data = _decode_json(row['after_data'])
        identifier = (data.get('identifier') or '').strip()
        if not identifier:
            continue
        description = (data.get('description') or '').strip()
        unit_id = int(row['record_id'])
        units.append({
            'unit_id': unit_id,
            'property_id': int(property_id),
            'identifier': identifier,
            'description': description,
            'label': format_unit_label(identifier, description),
        })
    units.sort(key=_natural_sort_key)
    return units


def get_unit(property_id, unit_id, session):
    """Return one unit strictly scoped to property_id, or None."""
    try:
        uid = int(unit_id)
    except (ValueError, TypeError):
        return None
    if uid <= 0:
        return None
    for unit in list_units(property_id, session):
        if unit['unit_id'] == uid:
            return unit
    return None


def save_unit(property_id, raw_identifier, raw_description, session, actor_id, unit_id=None):
    """Create or edit a unit within a single authorised property.

    Prevents duplicate identifiers (case-insensitive) within the same property
    while allowing independent properties to reuse identifiers freely.
    """
    if not store_ready(session):
        abort(503, description='Unit Register storage requires the PM audit table. No changes were saved.')
    identifier = clean_identifier(raw_identifier)
    description = clean_description(raw_description)
    pid = int(property_id)

    session.execute(
        text('SELECT pg_advisory_xact_lock(hashtext(:scope))'),
        dict(scope=f'pm_property_unit:{pid}'),
    )
    existing = list_units(pid, session)
    by_id = {u['unit_id']: u for u in existing}

    target_id = None
    before_payload = None
    if unit_id not in (None, ''):
        try:
            target_id = int(unit_id)
        except (ValueError, TypeError):
            raise ValueError('Select a valid registered unit to edit.') from None
        if target_id not in by_id:
            raise LookupError('Registered unit not found for this property.')
        before_payload = dict(by_id[target_id])

    for entry in existing:
        if entry['unit_id'] != target_id and entry['identifier'].casefold() == identifier.casefold():
            raise ValueError('A unit with this identifier is already registered for this property.')

    record_id = target_id if target_id is not None else (max(by_id.keys(), default=0) + 1)
    payload = {
        'unit_id': record_id,
        'property_id': pid,
        'identifier': identifier,
        'description': description,
        'updated_by': int(actor_id),
        'updated_at': datetime.now(timezone.utc).isoformat(),
    }
    session.execute(text('''INSERT INTO bil_utilities_capture_audit
        (property_id, kind, record_id, actor_id, before_data, after_data)
        VALUES (:p, :kind, :rid, :u, CAST(:before AS json), CAST(:after AS json))'''), dict(
        p=pid,
        kind=UNIT_KIND,
        rid=record_id,
        u=int(actor_id),
        before=json.dumps(before_payload, sort_keys=True) if before_payload is not None else None,
        after=json.dumps(payload, sort_keys=True),
    ))
    return {
        'unit_id': record_id,
        'property_id': pid,
        'identifier': identifier,
        'description': description,
        'label': format_unit_label(identifier, description),
    }
