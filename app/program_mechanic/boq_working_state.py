"""Working selection visibility, separate from immutable reset backup payloads."""
import json
from sqlalchemy import text


def states(session,pid,uid):
    from .boq_geometry import schema_ready
    if not schema_ready(session):return []
    return [dict(row) for row in session.execute(text("SELECT id,data FROM protrade_boq_geometry WHERE project_id=:pid AND user_id=:uid AND data ? 'working_boq_state'"),dict(pid=pid,uid=uid)).mappings()]


def inactive_items(session,pid,uid):
    inactive={int(key) for row in states(session,pid,uid) for key in row['data']['working_boq_state'].get('inactive_activity_ids',[])}
    if not inactive:return set()
    # A deliberate stale-tab Save must never create an invisible financial charge.
    charged=set(session.execute(text('SELECT DISTINCT activity_id FROM protrade_project_cost_item WHERE project_id=:pid AND user_id=:uid'),dict(pid=pid,uid=uid)).scalars())
    return inactive-charged


def select_item(session,pid,uid,aid):
    for row in states(session,pid,uid):
        state=dict(row['data']['working_boq_state']);prior=state.get('inactive_activity_ids',[])
        remaining=[key for key in prior if int(key)!=aid]
        if remaining==prior:continue
        state['inactive_activity_ids']=remaining
        session.execute(text("UPDATE protrade_boq_geometry SET data=jsonb_set(data,'{working_boq_state}',CAST(:state AS jsonb)),revision=revision+1,updated_at=CURRENT_TIMESTAMP WHERE id=:id AND project_id=:pid AND user_id=:uid"),dict(state=json.dumps(state),id=row['id'],pid=pid,uid=uid))


def retire_item(session,pid,uid,aid):
    rows=states(session,pid,uid)
    if not rows:return False
    row=rows[0];state=dict(row['data']['working_boq_state']);state['inactive_activity_ids']=sorted({int(key) for key in state.get('inactive_activity_ids',[])}|{aid})
    session.execute(text("UPDATE protrade_boq_geometry SET data=jsonb_set(data,'{working_boq_state}',CAST(:state AS jsonb)),revision=revision+1,updated_at=CURRENT_TIMESTAMP WHERE id=:id AND project_id=:pid AND user_id=:uid"),dict(state=json.dumps(state),id=row['id'],pid=pid,uid=uid))
    return True
