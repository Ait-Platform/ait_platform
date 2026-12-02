"""Zero-migration Owner Short Name storage and SOA issuer Short Name selection.

Reuses existing bil_utilities_capture_audit (kind='owner_short_name' and
kind='soa_short_name') without altering bil_owner_identity legal names,
ownership records, Lease details, banking details or finalised statements.
"""
import json
from datetime import datetime, timezone
from flask import abort
from sqlalchemy import inspect, text

SHORT_NAME_KIND = 'owner_short_name'
SOA_SHORT_NAME_KIND = 'soa_short_name'
COLLECTIVE_OWNER_KIND = 'collective_owner'
SHORT_NAME_MAX_LEN = 100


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


def clean_short_name(raw):
    if raw is None:
        return ''
    if not isinstance(raw, str) or len(raw) > SHORT_NAME_MAX_LEN or '\x00' in raw:
        abort(400, description=f'Short name must be text of no more than {SHORT_NAME_MAX_LEN} characters.')
    return ' '.join(raw.split())


def owner_short_names(owner_ids, session):
    """Return latest registered Short Name per owner_id."""
    ids = [int(i) for i in owner_ids if i is not None]
    if not ids or not store_ready(session):
        return {}
    rows = session.execute(text('''SELECT DISTINCT ON (record_id) record_id, after_data
        FROM bil_utilities_capture_audit
        WHERE kind=:kind AND record_id=ANY(:ids)
        ORDER BY record_id, id DESC'''), dict(kind=SHORT_NAME_KIND, ids=ids)).mappings().all()
    result = {}
    for row in rows:
        data = _decode_json(row['after_data'])
        val = (data.get('short_name') or '').strip()
        if val:
            result[int(row['record_id'])] = val
    return result


def save_owner_short_name(property_id, owner_id, short_name, session, actor_id):
    """Persist an owner's optional Short Name without altering full legal names."""
    cleaned = clean_short_name(short_name)
    if not store_ready(session):
        if cleaned:
            abort(503, description='Owner short name storage requires the PM audit table. No changes were saved.')
        return
    current = owner_short_names([owner_id], session).get(int(owner_id), '')
    if cleaned == current:
        return
    if property_id is None:
        property_id = session.execute(text('''SELECT a.property_id FROM bil_property_ownership a
            JOIN bil_property p ON p.id=a.property_id
            WHERE a.owner_id=:o AND p.manager_id=:u
            ORDER BY a.id DESC LIMIT 1'''), dict(o=owner_id, u=actor_id)).scalar_one_or_none()
    if property_id is None:
        property_id = session.execute(text('''SELECT id FROM bil_property
            WHERE manager_id=:u AND NOT is_archived ORDER BY id ASC LIMIT 1'''),
            dict(u=actor_id)).scalar_one_or_none()
    if property_id is None:
        abort(400, description='Assign the owner to a property before saving a short name.')
    payload = dict(
        owner_id=int(owner_id),
        short_name=cleaned,
        updated_by=actor_id,
        updated_at=datetime.now(timezone.utc).isoformat(),
    )
    session.execute(text('''INSERT INTO bil_utilities_capture_audit
        (property_id, kind, record_id, actor_id, after_data)
        VALUES (:p, :kind, :o, :u, CAST(:data AS json))'''),
        dict(p=int(property_id), kind=SHORT_NAME_KIND, o=int(owner_id),
             u=actor_id, data=json.dumps(payload, sort_keys=True)))


def selected_soa_short_name_owner_id(property_id, session):
    """Return owner_id currently selected for SOA Short Name on this property, or None."""
    if not store_ready(session):
        return None
    raw = session.execute(text('''SELECT after_data FROM bil_utilities_capture_audit
        WHERE property_id=:p AND kind=:kind AND record_id=:p
        ORDER BY id DESC LIMIT 1'''), dict(p=int(property_id), kind=SOA_SHORT_NAME_KIND)).scalar()
    data = _decode_json(raw)
    oid = data.get('owner_id')
    if oid is None or oid == '':
        return None
    try:
        return int(oid)
    except (ValueError, TypeError):
        return None


def save_soa_short_name_selection(property_id, owner_id, session, actor_id):
    """Select or clear the registered owner Short Name used on a property's SOA."""
    if not store_ready(session):
        abort(503, description='SOA Short Name selection requires the PM audit table. No changes were saved.')
    selected_oid = int(owner_id) if owner_id not in (None, '') else None
    if selected_oid is not None:
        short_val = owner_short_names([selected_oid], session).get(selected_oid, '')
        if not short_val:
            abort(400, description='Enter a Short Name for this owner before selecting it for the SOA.')
    payload = dict(
        property_id=int(property_id),
        owner_id=selected_oid,
        updated_by=actor_id,
        updated_at=datetime.now(timezone.utc).isoformat(),
    )
    session.execute(text('''INSERT INTO bil_utilities_capture_audit
        (property_id, kind, record_id, actor_id, after_data)
        VALUES (:p, :kind, :p, :u, CAST(:data AS json))'''),
        dict(p=int(property_id), kind=SOA_SHORT_NAME_KIND, u=actor_id,
             data=json.dumps(payload, sort_keys=True)))


def active_owner_short_name_choices(property_id, session, manager_id):
    """Return active registered owners for this property that have a saved Short Name."""
    catalog = inspect(session.connection())
    if not (catalog.has_table('bil_property_ownership') and catalog.has_table('bil_owner_identity')):
        return []
    ocols = {c['name'] for c in catalog.get_columns('bil_owner_identity')}
    acols = {c['name'] for c in catalog.get_columns('bil_property_ownership')}
    if not {'id', 'display_name'} <= ocols or not {'id', 'property_id', 'owner_id'} <= acols:
        return []
    filters = ['a.property_id=:p', 'p.manager_id=:u']
    if 'supersedes_id' in acols:
        filters.append('NOT EXISTS(SELECT 1 FROM bil_property_ownership newer WHERE newer.supersedes_id=a.id)')
    if {'effective_from', 'effective_to'} <= acols:
        filters.append('((a.effective_to IS NULL OR a.effective_to>CURRENT_DATE) AND (a.effective_from IS NULL OR a.effective_from<=CURRENT_DATE))')
    owners = session.execute(text(f'''SELECT DISTINCT o.id AS owner_id, o.display_name AS name
        FROM bil_property_ownership a
        JOIN bil_owner_identity o ON o.id=a.owner_id
        JOIN bil_property p ON p.id=a.property_id
        WHERE {' AND '.join(filters)}
        ORDER BY o.display_name, o.id'''), dict(p=int(property_id), u=manager_id)).mappings().all()
    shorts = owner_short_names([o['owner_id'] for o in owners], session)
    return [
        dict(owner_id=int(o['owner_id']), name=o['name'], short_name=shorts[int(o['owner_id'])])
        for o in owners if int(o['owner_id']) in shorts
    ]


def selected_soa_short_name(property_id, session, manager_id):
    """Resolve the active selected Owner Short Name for this property's SOA, or None."""
    oid = selected_soa_short_name_owner_id(property_id, session)
    if oid is None:
        return None
    for choice in active_owner_short_name_choices(property_id, session, manager_id):
        if choice['owner_id'] == oid:
            return choice
    return None


def collective_owner_name(property_id, session):
    """Return the manually saved Collective Owner Name for a property, or '' if unset."""
    if property_id is None or not store_ready(session):
        return ''
    raw = session.execute(text('''SELECT after_data FROM bil_utilities_capture_audit
        WHERE property_id=:p AND kind=:kind AND record_id=:p
        ORDER BY id DESC LIMIT 1'''), dict(p=int(property_id), kind=COLLECTIVE_OWNER_KIND)).scalar()
    data = _decode_json(raw)
    return (data.get('collective_owner_name') or '').strip()


def save_collective_owner_name(property_id, raw_name, session, actor_id):
    """Persist one manually entered Collective Owner Name per property for SOA display.

    Never auto-generates a name and never alters registered legal owner records or leases.
    """
    cleaned = clean_short_name(raw_name)
    if not store_ready(session):
        abort(503, description='Collective owner name storage requires the PM audit table. No changes were saved.')
    current = collective_owner_name(property_id, session)
    if cleaned == current:
        return cleaned
    payload = dict(
        property_id=int(property_id),
        collective_owner_name=cleaned,
        updated_by=int(actor_id),
        updated_at=datetime.now(timezone.utc).isoformat(),
    )
    session.execute(text('''INSERT INTO bil_utilities_capture_audit
        (property_id, kind, record_id, actor_id, after_data)
        VALUES (:p, :kind, :p, :u, CAST(:data AS json))'''),
        dict(p=int(property_id), kind=COLLECTIVE_OWNER_KIND, u=int(actor_id),
             data=json.dumps(payload, sort_keys=True)))
    return cleaned
