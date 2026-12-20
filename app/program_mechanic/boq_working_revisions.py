"""Mark retained working costs outdated after measurement edits; never recalculate."""
from copy import deepcopy
import json
from sqlalchemy import text


def refresh(session,project_id,uid):
    from .boq_basic_costing import saved_records
    records=saved_records(session,project_id,uid)
    if not records:return
    versions={str(r['id']):r['revision'] for r in session.execute(text("SELECT id,revision FROM protrade_boq_geometry WHERE project_id=:pid AND user_id=:uid AND NOT(data ? 'basic_cost')"),dict(pid=project_id,uid=uid)).mappings()}
    for record in records:
        data=deepcopy(record['data']);basic=data['basic_cost'];entries=basic.get('constituents') or {'legacy':basic}
        for entry in entries.values():
            if entry.get('source_revisions')!=versions:entry['requires_regeneration']=True
        basic['requires_regeneration']=any(e.get('requires_regeneration',False) for e in entries.values())
        if data!=record['data']:
            session.execute(text('UPDATE protrade_boq_geometry SET data=CAST(:data AS jsonb),revision=revision+1,updated_at=CURRENT_TIMESTAMP WHERE id=:gid AND project_id=:pid AND user_id=:uid'),dict(data=json.dumps(data),gid=record['id'],pid=project_id,uid=uid))


def mark_outdated(session,project_id,uid):
    """Flag saved costs in-place without reading rows, reconciliation or history."""
    session.execute(text("""UPDATE protrade_boq_geometry SET data=jsonb_set(data,'{basic_cost}',
        jsonb_set(data->'basic_cost','{requires_regeneration}','true'::jsonb) ||
        CASE WHEN jsonb_typeof(data->'basic_cost'->'constituents')='object' THEN
            jsonb_build_object('constituents',COALESCE((SELECT jsonb_object_agg(key,
                jsonb_set(value,'{requires_regeneration}','true'::jsonb))
                FROM jsonb_each(data->'basic_cost'->'constituents')),'{}'::jsonb))
        ELSE '{}'::jsonb END),revision=revision+1,updated_at=CURRENT_TIMESTAMP
        WHERE project_id=:pid AND user_id=:uid AND data ? 'basic_cost'"""),dict(pid=project_id,uid=uid))
