"""Owned geometry persistence and explicit costing bindings; legacy BOQ stays usable."""
import json
import uuid
from decimal import Decimal
from flask import abort, request, redirect, url_for, flash
from flask_login import login_required, current_user
from sqlalchemy import text
from app.extensions import db
from .boq_measurement_engine import evaluate_geometry, validate_data, UNIT_METRIC, COMPONENT_SCOPE


def schema_ready(session):
    return bool(session.execute(text("SELECT to_regclass('protrade_boq_geometry') IS NOT NULL AND to_regclass('protrade_boq_geometry_cost_link') IS NOT NULL")).scalar())


def load_geometry(session, pid, uid):
    if not schema_ready(session):
        return {}
    rows = session.execute(text('SELECT * FROM protrade_boq_geometry WHERE project_id=:pid AND user_id=:uid ORDER BY lower(label),id'), dict(pid=pid, uid=uid)).mappings().all()
    return evaluate_geometry([dict(r, structural_id=str(r['structural_id'])) for r in rows])


def apply_links(session, pid, uid, costs):
    geometry = load_geometry(session, pid, uid)
    if not schema_ready(session):
        return
    links = {r['cost_item_id']: r for r in session.execute(text('SELECT * FROM protrade_boq_geometry_cost_link WHERE project_id=:pid AND user_id=:uid'), dict(pid=pid, uid=uid)).mappings()}
    for cost in costs:
        link = links.get(cost['id'])
        if link:
            record = geometry.get(link['geometry_id'])
            metric = UNIT_METRIC.get(cost['unit'])
            value = record[link['basis']][metric] if record and metric else None
            cost.update(geometry_id=link['geometry_id'], geometry_basis=link['basis'], geometry_quantity=value,
                        geometry_label=record['label'] if record else 'Missing geometry',
                        geometry_gross=record['gross'].get(metric) if record and metric else None,
                        geometry_net=record['net'].get(metric) if record and metric else None,
                        geometry_deductions=record['deductions'].get(metric) if record and metric else None,
                        geometry_overlap=record['overlap'].get(metric) if record and metric else None,
                        geometry_overlap_display=format(record['overlap'][metric], '.2f') if record and metric and record['overlap'][metric] is not None else 'incomplete',
                        geometry_warnings=[w for w in record['warnings'] if ': incomplete ' not in w or 'incomplete '+str(metric)+' dimensions' in w] if record else ['Geometry unavailable.'])


def context(session, pid, uid, component_id=None):
    ready = schema_ready(session)
    records = load_geometry(session, pid, uid) if ready else {}
    nodes = [dict(r) for r in session.execute(text('SELECT id,parent_id,name,node_type FROM protrade_project_node WHERE project_id=:pid AND user_id=:uid ORDER BY lower(name),id'), dict(pid=pid,uid=uid)).mappings()]
    allowed = {n['id'] for n in nodes}
    if component_id:
        allowed, current = set(), int(component_id)
        by_id = {n['id']: n for n in nodes}
        while current in by_id and current not in allowed:
            allowed.add(current)
            current = by_id[current]['parent_id']
    def serial(record):
        return json.loads(json.dumps(record, default=str))
    return dict(geometry_ready=ready, geometry_nodes=nodes,
                geometry_records=[serial(r) for r in records.values()],
                geometry_options=[serial(r) for r in records.values() if r['node_id'] in allowed],
                geometry_component_scope=COMPONENT_SCOPE)


def bind_cost(session, pid, uid, cid, item_id, form):
    """Run inside the existing costing transaction, after its owned item write."""
    if 'geometry_id' not in form:
        return  # Earlier clients and legacy schedules retain existing links.
    raw = (form.get('geometry_id') or '').strip()
    if not schema_ready(session):
        if raw:
            abort(409, description='Geometry migration is pending.')
        return
    owned = session.execute(text('SELECT unit FROM protrade_project_cost_item WHERE id=:iid AND project_id=:pid AND user_id=:uid AND component_id=:cid'), dict(iid=item_id,pid=pid,uid=uid,cid=cid)).scalar()
    if owned is None:
        abort(404)
    if not raw:
        session.execute(text('DELETE FROM protrade_boq_geometry_cost_link WHERE cost_item_id=:iid AND project_id=:pid AND user_id=:uid'), dict(iid=item_id,pid=pid,uid=uid))
        return
    if not raw.isdigit() or owned not in UNIT_METRIC or form.get('geometry_basis', 'gross') not in ('gross', 'net'):
        abort(400, description='Select compatible geometry and quantity basis.')
    options = context(session,pid,uid,cid)['geometry_options']
    record = next((r for r in options if r['id'] == int(raw)), None)
    if record is None:
        abort(400, description='Geometry must belong to this component, its level or block.')
    session.execute(text('''INSERT INTO protrade_boq_geometry_cost_link(cost_item_id,project_id,user_id,geometry_id,basis)
        VALUES(:iid,:pid,:uid,:gid,:basis) ON CONFLICT(cost_item_id) DO UPDATE SET geometry_id=excluded.geometry_id,basis=excluded.basis'''),
        dict(iid=item_id,pid=pid,uid=uid,gid=int(raw),basis=form.get('geometry_basis','gross')))


def register_routes(bp):
    @bp.route('/mechanic/project-boq/<int:project_id>/geometry/save', methods=['POST'], endpoint='project_boq_geometry_save')
    @login_required
    def save(project_id):
        uid = int(current_user.id)
        project = db.session.execute(text('SELECT id FROM protrade_project_boq WHERE id=:pid AND user_id=:uid FOR UPDATE'), dict(pid=project_id,uid=uid)).scalar()
        if not project:
            abort(404)
        if not schema_ready(db.session):
            abort(409, description='Apply the measurement engine migration first.')
        try:
            data = validate_data(json.loads(request.form.get('geometry_data','{}')))
            label = request.form.get('label','').strip()
            node_id = int(request.form.get('node_id','0'))
            gid = int(request.form.get('geometry_id') or 0)
            parent_id = int(request.form.get('inherits_id') or 0)
            if not label or len(label)>160:
                raise ValueError('Enter a label of up to 160 characters.')
            nodes = context(db.session,project_id,uid)['geometry_nodes']
            if node_id not in {n['id'] for n in nodes}:
                raise ValueError('Select a node in this project.')
            records = load_geometry(db.session,project_id,uid)
            old = records.get(gid)
            if gid and not old:
                abort(404)
            parent = records.get(parent_id) if parent_id else None
            if parent_id and (not parent or parent_id == gid or parent['node_id'] == node_id):
                raise ValueError('Select inherited geometry on another level or node.')
            structural_id = str(old['structural_id']) if old else str(parent['structural_id']) if parent else str(uuid.uuid4())
            if old and (node_id != old['node_id'] or (parent_id or None) != old['inherits_id']):
                raise ValueError('A saved structural identity and inheritance cannot be reassigned. Create an inherited record instead.')
            if any(key != gid and r['node_id'] == node_id and r['structural_id'] == structural_id for key,r in records.items()):
                raise ValueError('This structural element already exists at the selected node. Edit that record.')
            candidate = dict(id=gid or -1,node_id=node_id,structural_id=structural_id,inherits_id=parent_id or None,data=data,label=label)
            evaluate_geometry([dict(r) for key,r in records.items() if key != gid]+[candidate])
            params = dict(pid=project_id,uid=uid,nid=node_id,gid=gid,label=label,sid=structural_id,parent=parent_id or None,data=json.dumps(data))
            if old:
                params['revision'] = int(request.form.get('revision','0'))
                result = db.session.execute(text('''UPDATE protrade_boq_geometry SET label=:label,data=CAST(:data AS jsonb),revision=revision+1,updated_at=CURRENT_TIMESTAMP
                    WHERE id=:gid AND project_id=:pid AND user_id=:uid AND revision=:revision'''), params)
                if result.rowcount != 1:
                    abort(409, description='Geometry changed in another session. Reload before saving.')
            else:
                db.session.execute(text('''INSERT INTO protrade_boq_geometry(project_id,user_id,node_id,structural_id,inherits_id,label,data)
                    VALUES(:pid,:uid,:nid,CAST(:sid AS uuid),:parent,:label,CAST(:data AS jsonb))'''), params)
            db.session.execute(text('UPDATE protrade_project_boq SET updated_at=CURRENT_TIMESTAMP WHERE id=:pid AND user_id=:uid'),params)
            db.session.commit()
        except (ValueError, TypeError, KeyError, json.JSONDecodeError) as exc:
            db.session.rollback()
            abort(400, description=str(exc))
        flash('Geometry saved. Linked quantities and totals use the updated measurements.', 'success')
        return redirect(url_for('mechanic_bp.project_boq_hub',project_id=project_id,tab='geometry'))
