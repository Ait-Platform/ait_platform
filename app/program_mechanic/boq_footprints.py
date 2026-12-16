"""Level footprint capture using the existing owned geometry JSON and cost links."""
from copy import deepcopy
import json
import uuid
from flask import abort, request, redirect, url_for, flash
from flask_login import current_user, login_required
from .boq_working_revisions import refresh as refresh_working_costs
from sqlalchemy import text
from app.extensions import db
from .boq_geometry import load_geometry, schema_ready
from .boq_measurement_engine import footprint_references, segment_activity_profile, SEGMENT_PROFILES, validate_data


def footprint_context(session, pid, uid, state, node_id, selected_id=None, activity_id=None):
    level=state['nodes_by_id'].get(node_id)
    if not level or level['node_type']!='level':abort(404)
    ready=schema_ready(session)
    records=[r for r in load_geometry(session,pid,uid).values() if r['node_id']==node_id and 'footprint' in r['data']] if ready else []
    matches=[r for r in records if str(activity_id) in r['data']['footprint'].get('activities',{})] if activity_id else []
    selected=next((r for r in records if str(r['id'])==str(selected_id)),None) if selected_id else matches[0] if len(matches)==1 else next(iter(records),None)
    if selected_id and not selected:abort(404)
    components=[dict(c) for c in state['components'] if c.get('parent_id')==node_id]
    choices=[]
    for component in sorted(components,key=lambda c:c['name'].casefold()):
        activities=[]
        for activity in sorted(state['activities_by_component'].get(component['id'],[]),key=lambda a:a['activity_name'].casefold()):
            activities.append(dict(id=activity['id'],name=activity['activity_name'],code=activity['activity_code'],profile=segment_activity_profile(component,activity)))
        choices.append(dict(id=component['id'],name=component['name'],activities=activities))
    block=state['nodes_by_id'].get(level.get('parent_id'),{})
    serial=lambda value:json.loads(json.dumps(value,default=str))
    return dict(footprint_ready=ready,footprint_level=level,footprint_heading=' / '.join(filter(None,(block.get('name'),level['name']))),
        footprint_record=serial(selected) if selected else None,footprint_records=serial(records),
        footprint_components=choices,footprint_profiles=SEGMENT_PROFILES)


def register_footprint_routes(bp):
    @bp.route('/mechanic/project-boq/<int:project_id>/footprint/save',methods=['POST'],endpoint='project_boq_footprint_save')
    @login_required
    def save_footprint(project_id):
        uid=int(current_user.id)
        project=db.session.execute(text('SELECT id FROM protrade_project_boq WHERE id=:pid AND user_id=:uid FOR UPDATE'),dict(pid=project_id,uid=uid)).scalar()
        if not project:abort(404)
        if not schema_ready(db.session):abort(409,description='Measurements are not yet available.')
        try:
            node_id=int(request.form.get('node_id') or 0)
            level=db.session.execute(text("SELECT id FROM protrade_project_node WHERE id=:nid AND project_id=:pid AND user_id=:uid AND node_type='level'"),dict(nid=node_id,pid=project_id,uid=uid)).scalar()
            if not level:abort(404)
            gid=int(request.form.get('geometry_id') or 0)
            records=load_geometry(db.session,project_id,uid)
            old=records.get(gid)
            if gid and (not old or old['node_id']!=node_id or 'footprint' not in old['data']):abort(404)
            activity_register=request.form.get('activity_register')=='1'
            if activity_register and not old:abort(409,description='Capture the Level footprint first.')
            if not gid and any(r['node_id']==node_id and 'footprint' in r['data'] for r in records.values()):
                abort(409,description='This level already has a footprint. Reload before saving.')
            labels=request.form.get('footprint_labels','')
            points,refs=footprint_references(labels)
            data=deepcopy(old['data']) if old else dict(sections=[],measurement_type='general')
            footprint=deepcopy(data.get('footprint',{}))
            known={s['reference']:s for s in footprint.get('retired_segments',[])+footprint.get('segments',[])}
            if activity_register and refs!=[s['reference'] for s in footprint['segments']]:
                abort(400,description='Edit footprint labels from the Level.')
            submitted=json.loads(request.form.get('segments','[]'))
            if not isinstance(submitted,list) or len(submitted)>100:raise ValueError('Invalid segments.')
            incoming={s.get('reference'):s for s in submitted if isinstance(s,dict)}
            if len(incoming)!=len(submitted) or set(incoming)!=set(refs):
                raise ValueError('Generate and complete the segments for these footprint labels.')
            segments=[]
            for ref in refs:
                row=deepcopy(known.get(ref,dict(id=str(uuid.uuid4()),reference=ref)))
                if not activity_register:
                    for field in ('length_mm','x_mm','y_mm'):row[field]=incoming[ref].get(field,'')
                segments.append(row)
            footprint.update(labels=''.join(points) if all(len(p)==1 for p in points) else ', '.join(points),segments=segments,
                retired_segments=[s for ref,s in known.items() if ref not in refs])
            activities=footprint.setdefault('activities',{})
            submitted_activities=json.loads(request.form.get('activities','{}'))
            if not isinstance(submitted_activities,dict) or len(submitted_activities)>500:raise ValueError('Invalid activity measurements.')
            if activity_register:
                selected_aid=request.form.get('selected_activity','')
                if not selected_aid.isdigit() or set(submitted_activities)-{selected_aid}:
                    abort(400,description='Save measurements for the selected activity only.')
                selected=db.session.execute(text('''SELECT a.component_id FROM protrade_project_activity a
                    JOIN protrade_project_node n ON n.id=a.component_id AND n.project_id=a.project_id AND n.user_id=a.user_id
                    WHERE a.id=:aid AND a.project_id=:pid AND a.user_id=:uid AND n.parent_id=:nid'''),dict(aid=int(selected_aid),pid=project_id,uid=uid,nid=node_id)).scalar()
                if selected is None or str(selected)!=request.form.get('selected_component'):abort(404)
            for aid,dimensions in submitted_activities.items():
                if not str(aid).isdigit() or not isinstance(dimensions,dict):raise ValueError('Invalid activity dimensions.')
                owned=db.session.execute(text('''SELECT a.id,a.component_id,a.activity_name,a.unit,n.name,n.component_category
                    FROM protrade_project_activity a JOIN protrade_project_node n ON n.id=a.component_id AND n.project_id=a.project_id AND n.user_id=a.user_id
                    WHERE a.id=:aid AND a.project_id=:pid AND a.user_id=:uid AND n.parent_id=:nid'''),dict(aid=int(aid),pid=project_id,uid=uid,nid=node_id)).mappings().first()
                if not owned:abort(404)
                profile=segment_activity_profile(dict(owned),dict(owned))
                if not profile:raise ValueError('Use Item Costing for this activity; segment capture is not applicable.')
                entry=deepcopy(activities.get(str(aid),{}))
                entry.update(component_id=owned['component_id'],name=owned['activity_name'],profile=profile)
                saved=entry.setdefault('dimensions',{})
                if set(dimensions)-set(refs):raise ValueError('Activity dimensions must belong to current footprint segments.')
                for segment in segments:
                    patch=dimensions.get(segment['reference'],{})
                    if not isinstance(patch,dict):raise ValueError('Invalid segment dimensions.')
                    fields=saved.setdefault(segment['id'],{})
                    for field in ('width_mm','thickness_mm','depth_mm'):
                        if field in patch:fields[field]=patch[field]
                activities[str(aid)]=entry
            data['footprint']=footprint
            validate_data(data)  # Decimal validation, positive-required cells and signed X/Y.
            params=dict(pid=project_id,uid=uid,nid=node_id,gid=gid,label=footprint['labels'],data=json.dumps(data))
            if old:
                params['revision']=int(request.form.get('revision') or 0)
                result=db.session.execute(text('''UPDATE protrade_boq_geometry SET label=:label,data=CAST(:data AS jsonb),revision=revision+1,updated_at=CURRENT_TIMESTAMP
                    WHERE id=:gid AND project_id=:pid AND user_id=:uid AND node_id=:nid AND revision=:revision'''),params)
                if result.rowcount!=1:abort(409,description='The footprint changed in another session. Reload before saving.')
            else:
                params['sid']=str(uuid.uuid4())
                gid=db.session.execute(text('''INSERT INTO protrade_boq_geometry(project_id,user_id,node_id,structural_id,label,data)
                    VALUES(:pid,:uid,:nid,CAST(:sid AS uuid),:label,CAST(:data AS jsonb)) RETURNING id'''),params).scalar_one()
            db.session.execute(text('UPDATE protrade_project_boq SET updated_at=CURRENT_TIMESTAMP WHERE id=:pid AND user_id=:uid'),params)
            refresh_working_costs(db.session,project_id,uid);db.session.commit()
        except (ValueError,TypeError,KeyError,json.JSONDecodeError) as exc:
            db.session.rollback()
            abort(400,description=str(exc))
        flash('Footprint and segment measurements saved.','success')
        return redirect(url_for('mechanic_bp.project_boq_hub',project_id=project_id,tab='activity_measure' if activity_register else 'footprint',measurement_node_id=node_id if not activity_register else None,geometry_id=gid,
            component_id=request.form.get('selected_component') or None,activity_id=request.form.get('selected_activity') or None))
