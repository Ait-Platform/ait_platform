"""Owned geometry persistence and explicit costing bindings; legacy BOQ stays usable."""
import json
import uuid
from decimal import Decimal
from flask import abort, request, redirect, url_for, flash
from flask_login import login_required, current_user
from .boq_working_revisions import refresh as refresh_working_costs
from sqlalchemy import text
from app.extensions import db
from .boq_measurement_engine import evaluate_geometry, validate_data, UNIT_METRIC, COMPONENT_SCOPE


def schema_ready(session):
    return bool(session.execute(text("SELECT to_regclass('protrade_boq_geometry') IS NOT NULL AND to_regclass('protrade_boq_geometry_cost_link') IS NOT NULL")).scalar())


def selected_geometry(record,identifiers):
    """Evaluate an explicit subset through the existing geometry engine."""
    from copy import deepcopy
    wanted=set(identifiers);sections=[section for section in record['sections'] if section['id'] in wanted]
    if not wanted or wanted!={section['id'] for section in sections}:return None
    data=deepcopy(record['data']);data.pop('footprint',None);data.pop('foundation_capture',None)
    data.update(sections=sections,heights=record['heights'],measurement_type='general')
    row=dict(record,data=data,inherits_id=None)
    return evaluate_geometry([row])[record['id']]


def element_options(record):
    from .boq_measurement_engine import section_quantities
    return [dict(id=section['id'],reference=section.get('reference') or section['id'],operation=section.get('operation','add'),
        quantities=section_quantities(section,record['heights'])) for section in record['sections']]


def foundation_views(session,pid,uid):
    """Read existing capture through its hydrator; reuse rectangular geometry formulas."""
    from .boq_foundation_capture import context as capture_context
    from .boq_foundation_quantities import factor,value
    originals=[dict(row) for row in session.execute(text("SELECT * FROM protrade_boq_geometry WHERE project_id=:pid AND user_id=:uid AND data ? 'foundation_capture'"),dict(pid=pid,uid=uid)).mappings()]
    if not originals:return {}
    nodes={row['id']:dict(row) for row in session.execute(text('SELECT * FROM protrade_project_node WHERE project_id=:pid AND user_id=:uid'),dict(pid=pid,uid=uid)).mappings()};result={}
    for lid in {row['node_id'] for row in originals}:
        level=nodes.get(lid);block=nodes.get(level.get('parent_id')) if level else None
        if not level or not block or level['node_type']!='level' or block['node_type']!='block':continue
        hydrated=capture_context(session,dict(project=dict(id=pid),nodes_by_id=nodes),uid,block['id'],lid)['foundation_records']
        positions={}
        for layout in session.execute(text("SELECT data FROM protrade_boq_geometry WHERE project_id=:pid AND user_id=:uid AND node_id=:lid AND data ? 'superstructure_capture'"),dict(pid=pid,uid=uid,lid=lid)).mappings():
            for group in layout['data']['superstructure_capture'].get('columns',[]):
                key=(group.get('source_geometry_id'),group.get('source_group_id'))
                positions.setdefault(key,[]).append(group.get('positions',[]))
        for source in hydrated:
            original=next(row for row in originals if row['id']==source['id']);capture=source['data']['foundation_capture'];scale=factor(capture.get('unit'));sections=[]
            if not scale:continue
            def mm(raw):
                amount=value(raw)
                return format(amount*1000/scale,'f') if amount is not None else ''
            for run in capture.get('sides',[]):
                sections.append(dict(id='run:'+str(run['id']),reference=run['reference']+' / Strip horizontal concrete (gross)',segment_reference=run['reference'],capture_kind='foundation_run',shape='rectangle',count='1',length_mm=mm(run.get('horizontal_length',run.get('length'))),width_mm=mm(run.get('width')),height_mm=mm(run.get('thickness'))))
            for group in capture.get('columns',[]):
                matches=positions.get((source['id'],group['id']),[])
                assigned=matches[0] if len(matches)==1 and len(matches[0])==value(group.get('count')) and len(set(matches[0]))==len(matches[0]) else []
                footing_count=group.get('footing_count',group.get('count'))
                footing_refs=assigned if value(footing_count)==value(group.get('count')) else []
                if value(footing_count) is not None and value(footing_count)>0:
                    for ref in footing_refs or ['']:
                        sections.append(dict(id='footing:'+str(group['id'])+(':'+ref if ref else ''),reference=group['reference']+(' / '+ref if ref else '')+' / Footing',shape='rectangle',count='1' if ref else footing_count,length_mm=mm(group.get('length')),width_mm=mm(group.get('width')),height_mm=mm(group.get('thickness'))))
                for ref in ((assigned or ['']) if value(group.get('count')) is not None and value(group.get('count'))>0 else []):
                    sections.append(dict(id='column:'+str(group['id'])+(':'+ref if ref else ''),reference=(ref or group['reference'])+' / Column',shape='rectangle',count='1' if ref else group.get('count'),length_mm=mm(group.get('column_length')),width_mm=mm(group.get('column_width')),height_mm=mm(group.get('derived_column_height'))))
            # Retain existing element IDs/cost links while resolving individual legacy overrides.
            for section in sections:
                raw_id=section['id'].split(':')[1]
                kind='strip' if section['id'].startswith('run:') else 'footings' if section['id'].startswith('footing:') else 'foundation_columns'
                source=next((g for g in capture.get('sides' if kind=='strip' else 'columns',[]) if str(g['id'])==raw_id),None)
                patches=(source or {}).get('structural_overrides',{}).get(kind,{})
                if not patches:continue
                section.update(structural_kind=kind,work_status=source.get('work_statuses',{}).get(kind,'new'))
                if kind in ('strip','footings'):section['thickness_mm']=section.get('height_mm','')
                if kind=='strip':
                    section.update(depth_start_mm=mm(source.get('display_depth_start')),depth_end_mm=mm(source.get('display_depth_end')),legacy_transition=True);section.update(patches.get('0',{}))
                else:
                    refs=positions.get((original['id'],source['id']),[])
                    member_refs=refs[0] if len(refs)==1 else []
                    suffix=section['id'].split(':')[2:]
                    if suffix and suffix[0] in member_refs:section.update(patches.get(str(member_refs.index(suffix[0])),{}))
                    else:section['structural_members']=patches
            adapted=dict(original,structural_id=str(original['structural_id']),inherits_id=None,data=dict(sections=sections,overlap_reviewed=False))
            view=evaluate_geometry([adapted])[original['id']];view.update(data=original['data'],capture_source=True,label='Foundation elements / '+level['name'])
            result[original['id']]=view
    return result


def structural_views(session,pid,uid):
    from .boq_level_heights import column_clearances,applicable
    from .boq_superstructure import edge
    result={}
    for row in session.execute(text("SELECT * FROM protrade_boq_geometry WHERE project_id=:pid AND user_id=:uid AND data ? 'superstructure_capture'"),dict(pid=pid,uid=uid)).mappings():
        capture=row['data']['superstructure_capture']
        if capture.get('network_role')!='floor':continue  # Foundation alignment carries no beam cost quantities.
        vertical=applicable(session,pid,uid,row['node_id'])
        if not vertical or vertical['level_number']==0:continue
        clearances=column_clearances(session,pid,uid,row['node_id'],capture);sections=[]
        for group in capture.get('columns',[]):
            for ref in group.get('positions',[]):
                sections.append(dict(id='column:'+str(group['id'])+':'+ref,reference=ref+' / Column',shape='rectangle',count='1',length_mm=group.get('length_mm'),width_mm=group.get('width_mm'),height_mm=clearances.get(group['id'],{}).get(ref,'')))
        for beam in capture.get('beams',[]):
            for pair in beam.get('pairs',[]):
                connection=edge(pair['a'],pair['b']);distance=capture.get('structural_distances',{}).get(connection,{})
                sections.append(dict(id='beam:'+str(beam['id'])+':'+connection,reference=pair['a']+'-'+pair['b']+' / Beam gross',shape='rectangle',count='1',length_mm=distance.get('length_mm') or beam.get('length_mm'),width_mm=beam.get('pair_dimensions',{}).get(connection,{}).get('width_mm',beam.get('width_mm')),height_mm=beam.get('pair_dimensions',{}).get(connection,{}).get('depth_mm',beam.get('depth_mm'))))
        adapted=dict(row,structural_id=str(row['structural_id']),inherits_id=None,data=dict(sections=sections,overlap_reviewed=False))
        view=evaluate_geometry([adapted])[row['id']];view.update(data=row['data'],capture_source=True,label='Structural elements')
        result[row['id']]=view
    return result


def load_geometry(session, pid, uid, measurement_ids=None):
    if not schema_ready(session):
        return {}
    if measurement_ids is not None:
        # Resolve only requested records and their explicit inheritance ancestors.
        rows=session.execute(text("""WITH RECURSIVE owned AS (
            SELECT g.* FROM protrade_boq_geometry g WHERE g.project_id=:pid AND g.user_id=:uid AND g.id=ANY(:ids)
            UNION SELECT parent.* FROM protrade_boq_geometry parent JOIN owned child ON parent.id=child.inherits_id
            WHERE parent.project_id=:pid AND parent.user_id=:uid)
            SELECT * FROM owned"""),dict(pid=pid,uid=uid,ids=list(measurement_ids))).mappings().all()
        return evaluate_geometry([dict(r,structural_id=str(r['structural_id'])) for r in rows],measurements_only=True)

    rows = session.execute(text("SELECT * FROM protrade_boq_geometry WHERE project_id=:pid AND user_id=:uid AND NOT (data ? 'foundation_capture') AND NOT (data ? 'superstructure_capture') AND NOT (data ? 'level_heights') AND NOT (data ? 'working_boq_backup') AND NOT (data ? 'basic_cost') AND NOT (data ? 'basic_rates') ORDER BY lower(label),id"), dict(pid=pid, uid=uid)).mappings().all()
    result=evaluate_geometry([dict(r, structural_id=str(r['structural_id'])) for r in rows])
    result.update(foundation_views(session,pid,uid))
    result.update(structural_views(session,pid,uid))
    return result


def apply_links(session, pid, uid, costs):
    geometry = load_geometry(session, pid, uid)
    if not schema_ready(session):
        return
    links = {r['cost_item_id']: r for r in session.execute(text('SELECT * FROM protrade_boq_geometry_cost_link WHERE project_id=:pid AND user_id=:uid'), dict(pid=pid, uid=uid)).mappings()}
    for cost in costs:
        link = links.get(cost['id'])
        if link:
            record = geometry.get(link['geometry_id'])
            identifiers=record['data'].get('cost_selections',{}).get(str(cost['id'])) if record else None
            if identifiers is not None:record=selected_geometry(record,identifiers)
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
            if record and record.get('capture_source') and not record['data'].get('overlap_reviewed'):overlap=None
            cost.update(geometry_id=link['geometry_id'], geometry_basis=link['basis'], geometry_quantity=value,
                        geometry_quantity_key=key or '',geometry_elements=identifiers or [],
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
        return json.loads(json.dumps(dict(record,elements=element_options(record),node_name=next((n['name'] for n in nodes if n['id']==record['node_id']),'')), default=str))
    workspace=next((n for n in nodes if n['id']==workspace_node_id),None)
    from .boq_level_heights import applicable,beam_options
    vertical_node=workspace
    by_node={node['id']:node for node in nodes}
    if vertical_node and vertical_node['node_type']=='component':vertical_node=by_node.get(vertical_node.get('parent_id'))
    vertical=applicable(session,pid,uid,vertical_node['id']) if ready and vertical_node and vertical_node['node_type']=='level' else None
    workspace_ids={workspace_node_id}|{node['id'] for node in nodes if workspace and workspace['node_type']=='level' and node['node_type']=='component' and node['parent_id']==workspace_node_id}
    return dict(geometry_level_beams=beam_options(session,pid,uid,vertical_node['id']) if vertical else [],geometry_level_heights=vertical,geometry_ready=ready, geometry_nodes=nodes,
                geometry_records=[serial(r) for r in records.values() if not r.get('capture_source') and 'footprint' not in r['data'] and (workspace_node_id is None or r['node_id'] in workspace_ids)],
                geometry_inheritance_options=[serial(r) for r in records.values() if not r.get('capture_source') and (workspace_node_id is None or r['node_id']!=workspace_node_id)],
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
    identifiers=form.getlist('geometry_elements[]')
    if record.get('capture_source') and not identifiers:abort(400,description='Select the measured elements for this Item.')
    if identifiers:
        if key:abort(400,description='Select measured elements or an Item quantity, not both.')
        selected=selected_geometry(record,identifiers)
        if selected is None:abort(400,description='Selected elements changed. Reopen Cost to review them.')
        if selected[form.get('geometry_basis','gross')].get(UNIT_METRIC.get(owned)) is None:abort(400,description='Complete the selected measurements and overlap relationships in Project Setup.')
    activity=session.execute(text('SELECT activity_id FROM protrade_project_cost_item WHERE id=:iid AND project_id=:pid AND user_id=:uid'),dict(iid=item_id,pid=pid,uid=uid)).scalar()
    selected_ids=set(identifiers) if identifiers else {section['id'] for section in record['sections']}
    available_records=load_geometry(session,pid,uid)
    for other in session.execute(text('SELECT c.id,l.geometry_id FROM protrade_project_cost_item c JOIN protrade_boq_geometry_cost_link l ON l.cost_item_id=c.id AND l.project_id=c.project_id AND l.user_id=c.user_id WHERE c.project_id=:pid AND c.user_id=:uid AND c.activity_id=:aid AND c.unit=:unit AND c.id<>:iid'),dict(pid=pid,uid=uid,aid=activity,unit=owned,iid=item_id)).mappings():
        prior=available_records.get(other['geometry_id'])
        if not prior or prior['structural_id']!=record['structural_id']:continue
        prior_ids=set(prior['data'].get('cost_selections',{}).get(str(other['id'])) or [section['id'] for section in prior['sections']])
        prior_key=prior['data'].get('cost_quantities',{}).get(str(other['id']),'')
        shared=any(a==b or (a.startswith(('footing:','column:')) and b.startswith(('footing:','column:')) and (a.startswith(b+':') or b.startswith(a+':'))) for a in selected_ids for b in prior_ids)
        if shared and (not key or key==prior_key):abort(400,description='These elements are already costed for this Item. Edit the existing cost or select different elements.')
    stored=record['data'].get('cost_selections',{}).get(str(item_id))
    if identifiers or stored is not None:
        session.execute(text("UPDATE protrade_boq_geometry SET data=jsonb_set(data,'{cost_selections}',COALESCE(data->'cost_selections','{}'::jsonb)||jsonb_build_object(CAST(:iid AS text),CAST(:selection AS jsonb)),true),revision=revision+1,updated_at=CURRENT_TIMESTAMP WHERE id=:gid AND project_id=:pid AND user_id=:uid"),dict(iid=item_id,selection=json.dumps(identifiers if identifiers else None),gid=int(raw),pid=pid,uid=uid))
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
            if old and old['data'].get('structural_kind'):abort(400,description='Edit this structural schedule in its constituent workspace.')
            if old and old.get('capture_source'):abort(400,description='Edit these measurements in their Project Setup capture.')
            if gid and not old:
                abort(404)
            if 'footprint' in data or old and 'footprint' in old['data']:
                abort(409,description='Edit this footprint from its Level.')
            data.pop('cost_quantities',None);data.pop('cost_selections',None)
            if old:
                for metadata in ('cost_quantities','cost_selections'):
                    if metadata in old['data']:data[metadata]=old['data'][metadata]
            parent = records.get(parent_id) if parent_id else None
            if parent and parent.get('capture_source'):raise ValueError('Select these existing elements directly in Cost; do not duplicate their measurement capture.')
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
            refresh_working_costs(db.session,project_id,uid);db.session.commit()
        except (ValueError, TypeError, KeyError, json.JSONDecodeError) as exc:
            db.session.rollback()
            abort(400, description=str(exc))
        flash('Measurements saved. Linked quantities and totals updated.', 'success')
        if request.form.get('setup_measurements')=='1':
            node=next(row for row in nodes if row['id']==node_id);level_id=node_id if node['node_type']=='level' else node.get('parent_id')
            if not any(row['id']==level_id and row['node_type']=='level' for row in nodes):return redirect(url_for('mechanic_bp.project_boq_hub',project_id=project_id,tab='project_setup'))
            return redirect(url_for('mechanic_bp.project_boq_hub',project_id=project_id,tab='project_setup',setup_view='measurements',measurement_node_id=level_id))
        if return_component and return_activity:
            return redirect(url_for('mechanic_bp.project_boq_hub',project_id=project_id,tab='activity_cost',cost_workspace='measurement',component_id=return_component,activity_id=return_activity))
        return redirect(url_for('mechanic_bp.project_boq_hub',project_id=project_id,tab='geometry',measurement_node_id=node_id,geometry_id=gid))
