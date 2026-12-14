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
    rows = session.execute(text("SELECT * FROM protrade_boq_geometry WHERE project_id=:pid AND user_id=:uid AND NOT (data ? 'foundation_capture') AND NOT (data ? 'superstructure_capture') AND NOT (data ? 'level_heights') ORDER BY lower(label),id"), dict(pid=pid, uid=uid)).mappings().all()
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
            key=record['data'].get('cost_quantities',{}).get(str(cost['id'])) if record else None
            takeoff=(record.get('segment_activities',{}).get('quantities',{}).get(key) or record.get('foundation',{}).get('quantities',{}).get(key)) if record and key else None
            if takeoff and takeoff.get('activity_id') is not None and takeoff['activity_id']!=cost.get('activity_id'):
                takeoff=None
            compatible=takeoff and (takeoff['unit']==cost['unit'] or takeoff['unit']=='kg' and cost['unit']=='t')
            factor=Decimal('0.001') if compatible and cost['unit']=='t' else Decimal(1)
            def quantity(basis):
                raw=takeoff[basis] if compatible else record[basis].get(metric) if record and metric and not key else None
                return raw*factor if raw is not None else None
            value=quantity(link['basis'])
            overlap=quantity('overlap')
            cost.update(geometry_id=link['geometry_id'], geometry_basis=link['basis'], geometry_quantity=value,
                        geometry_quantity_key=key or '',
                        geometry_label=record['label']+(' / '+takeoff['label'] if takeoff else '') if record else 'Missing measurements',
                        geometry_gross=quantity('gross'),geometry_net=quantity('net'),geometry_deductions=quantity('deductions'),
                        geometry_overlap=overlap,geometry_overlap_display=format(overlap,'.2f') if overlap is not None else 'incomplete',
                        geometry_warnings=takeoff['warnings'] if compatible else [w for w in record['warnings'] if ': incomplete ' not in w or 'incomplete '+str(metric)+' dimensions' in w] if record else ['Measurements unavailable.'])


def context(session, pid, uid, component_id=None, workspace_node_id=None):
    ready = schema_ready(session)
    records = load_geometry(session, pid, uid) if ready else {}
    nodes = [dict(r) for r in session.execute(text('SELECT id,parent_id,name,node_type FROM protrade_project_node WHERE project_id=:pid AND user_id=:uid ORDER BY lower(name),id'), dict(pid=pid,uid=uid)).mappings()]
    from .boq_level_heights import apply_structure
    apply_structure(session,pid,uid,nodes)
    nodes=[node for node in nodes if not node.get('inactive_structure')]
    allowed = {n['id'] for n in nodes}
    if component_id:
        allowed, current = set(), int(component_id)
        by_id = {n['id']: n for n in nodes}
        while current in by_id and current not in allowed:
            allowed.add(current)
            current = by_id[current]['parent_id']
        component=by_id.get(int(component_id))
        level=by_id.get(component.get('parent_id')) if component else None
        if level and level['node_type']=='level':
            allowed.update(n['id'] for n in nodes if n['node_type']=='component' and n['parent_id']==level['id'])
    def serial(record):
        return json.loads(json.dumps(dict(record,node_name=next((n['name'] for n in nodes if n['id']==record['node_id']),'')), default=str))
    workspace=next((n for n in nodes if n['id']==workspace_node_id),None)
    from .boq_level_heights import applicable,beam_options
    vertical_node=workspace
    by_node={node['id']:node for node in nodes}
    if vertical_node and vertical_node['node_type']=='component':vertical_node=by_node.get(vertical_node.get('parent_id'))
    vertical=applicable(session,pid,uid,vertical_node['id']) if ready and vertical_node and vertical_node['node_type']=='level' else None
    return dict(geometry_level_beams=beam_options(session,pid,uid,vertical_node['id']) if vertical else [],geometry_level_heights=vertical,geometry_ready=ready, geometry_nodes=nodes,
                geometry_records=[serial(r) for r in records.values() if 'footprint' not in r['data'] and (workspace_node_id is None or r['node_id']==workspace_node_id)],
                geometry_inheritance_options=[serial(r) for r in records.values() if workspace_node_id is None or r['node_id']!=workspace_node_id],
                geometry_options=[serial(r) for r in records.values() if r['node_id'] in allowed],
                geometry_component_scope=COMPONENT_SCOPE,geometry_node=workspace)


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
    key=(form.get('geometry_quantity') or '').strip()
    if not raw.isdigit() or (owned not in UNIT_METRIC and not key) or form.get('geometry_basis', 'gross') not in ('gross', 'net'):
        abort(400, description='Select compatible geometry and quantity basis.')
    options = context(session,pid,uid,cid)['geometry_options']
    record = next((r for r in options if r['id'] == int(raw)), None)
    if record is None:
        abort(400, description='Select shared geometry from this level or its block.')
    if key:
        takeoff=record.get('segment_activities',{}).get('quantities',{}).get(key) or record.get('foundation',{}).get('quantities',{}).get(key)
        if takeoff and takeoff.get('activity_id') is not None:
            aid=session.execute(text('SELECT activity_id FROM protrade_project_cost_item WHERE id=:iid AND project_id=:pid AND user_id=:uid AND component_id=:cid'),dict(iid=item_id,pid=pid,uid=uid,cid=cid)).scalar()
            if aid!=takeoff['activity_id'] or cid!=takeoff.get('component_id'):
                abort(400,description='Select measurements for this activity.')
        if not takeoff or not (owned==takeoff['unit'] or takeoff['unit']=='kg' and owned=='t'):
            abort(400,description='Select a measurement quantity compatible with the item unit.')
    # Quantity selection fits the existing owned JSON record; migration 027 is unchanged.
    current_key=record['data'].get('cost_quantities',{}).get(str(item_id),'')
    if current_key!=key:
        session.execute(text('''UPDATE protrade_boq_geometry SET data=jsonb_set(data,'{cost_quantities}',
            COALESCE(data->'cost_quantities','{}'::jsonb)||jsonb_build_object(CAST(:iid AS text),CAST(:key AS text)),true),
            revision=revision+1,updated_at=CURRENT_TIMESTAMP WHERE id=:gid AND project_id=:pid AND user_id=:uid'''),dict(iid=item_id,key=key,gid=int(raw),pid=pid,uid=uid))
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
            if 'foundation_capture' in data or 'superstructure_capture' in data or 'level_heights' in data:
                abort(409,description='Edit shared measurement capture from its dedicated workspace.')
            label = request.form.get('label','').strip()
            node_id = int(request.form.get('node_id','0'))
            return_component=int(request.form.get('return_component_id') or 0)
            return_activity=int(request.form.get('return_activity_id') or 0)
            if return_component or return_activity:
                if not db.session.execute(text('''SELECT a.id FROM protrade_project_activity a JOIN protrade_project_node c ON c.id=a.component_id AND c.project_id=a.project_id AND c.user_id=a.user_id WHERE a.id=:aid AND a.component_id=:cid AND a.project_id=:pid AND a.user_id=:uid AND c.parent_id=:nid'''),dict(aid=return_activity,cid=return_component,pid=project_id,uid=uid,nid=node_id)).scalar():abort(404)
            gid = int(request.form.get('geometry_id') or 0)
            parent_id = int(request.form.get('inherits_id') or 0)
            if not label or len(label)>160:
                raise ValueError('Enter a label of up to 160 characters.')
            nodes = context(db.session,project_id,uid)['geometry_nodes']
            if node_id not in {n['id'] for n in nodes}:
                raise ValueError('Select a node in this project.')
            if request.form.get('level_height_revision'):
                by_node={node['id']:node for node in nodes};height_node=by_node[node_id]
                if height_node['node_type']=='component':height_node=by_node.get(height_node.get('parent_id'))
                from .boq_level_heights import applicable
                vertical=applicable(db.session,project_id,uid,height_node['id']) if height_node and height_node['node_type']=='level' else None
                if str((vertical or {}).get('revision',''))!=request.form['level_height_revision']:abort(409,description='Shared Level Heights changed. Reopen Measurements before saving.')
            records = load_geometry(db.session,project_id,uid)
            old = records.get(gid)
            if gid and not old:
                abort(404)
            if 'footprint' in data or old and 'footprint' in old['data']:
                abort(409,description='Edit this footprint from its Level.')
            data.pop('cost_quantities',None)
            if old and 'cost_quantities' in old['data']:
                data['cost_quantities']=old['data']['cost_quantities']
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
                gid=db.session.execute(text('''INSERT INTO protrade_boq_geometry(project_id,user_id,node_id,structural_id,inherits_id,label,data)
                    VALUES(:pid,:uid,:nid,CAST(:sid AS uuid),:parent,:label,CAST(:data AS jsonb)) RETURNING id'''), params).scalar_one()
            db.session.execute(text('UPDATE protrade_project_boq SET updated_at=CURRENT_TIMESTAMP WHERE id=:pid AND user_id=:uid'),params)
            db.session.commit()
        except (ValueError, TypeError, KeyError, json.JSONDecodeError) as exc:
            db.session.rollback()
            abort(400, description=str(exc))
        flash('Measurements saved. Linked quantities and totals updated.', 'success')
        if return_component and return_activity:
            return redirect(url_for('mechanic_bp.project_boq_hub',project_id=project_id,tab='activity_cost',cost_workspace='measurement',component_id=return_component,activity_id=return_activity))
        return redirect(url_for('mechanic_bp.project_boq_hub',project_id=project_id,tab='geometry',measurement_node_id=node_id,geometry_id=gid))
