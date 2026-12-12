"""Shared foundation capture and isolated strip concrete estimates; no costing integration."""
from copy import deepcopy
from decimal import Decimal, InvalidOperation, localcontext, ROUND_HALF_UP
import json
import re
import uuid
from flask import abort, jsonify, request, url_for
from flask_login import current_user, login_required
from sqlalchemy import text
from app.extensions import db
from .boq_geometry import schema_ready
from .boq_measurement_engine import footprint_references, validate_data

KEY = 'foundation_capture'
UNITS = ('mm', 'cm', 'm')


def number(value, label, signed=False, required=False):
    if value is None or str(value).strip() == '':
        if required: raise ValueError('Enter ' + label + '.')
        return ''
    try:
        result = Decimal(str(value))
    except (InvalidOperation, ValueError, TypeError):
        raise ValueError('Enter a valid ' + label + '.') from None
    if result.is_finite() and result.as_tuple().exponent < -18:
        raise ValueError(label + ' supports up to 18 decimal places; no value has been rounded.')
    if not result.is_finite() or abs(result) > Decimal('1000000000000') or (not signed and result < 0):
        raise ValueError('Enter a finite ' + label + (' (zero or positive).' if not signed else '.'))
    return format(result, 'f')


def integer(value, label, maximum=100, minimum=0):
    raw = number(value, label, required=True)
    result = Decimal(raw)
    if result != result.to_integral_value() or not minimum <= result <= maximum:
        raise ValueError(label + ' must be a whole number from ' + str(minimum) + ' to ' + str(maximum) + '.')
    return int(result)


def records(session, pid, uid, node_id):
    return [dict(r, structural_id=str(r['structural_id'])) for r in session.execute(text("""
        SELECT id,node_id,structural_id,revision,label,data FROM protrade_boq_geometry
         WHERE project_id=:pid AND user_id=:uid AND node_id=:nid AND data ? 'foundation_capture'
         ORDER BY id
    """), dict(pid=pid,uid=uid,nid=node_id)).mappings()]


def footprints(session,pid,uid,node_id):
    return [dict(r) for r in session.execute(text("""SELECT id,revision,data FROM protrade_boq_geometry
        WHERE project_id=:pid AND user_id=:uid AND node_id=:nid AND data ? 'footprint' ORDER BY id"""),dict(pid=pid,uid=uid,nid=node_id)).mappings()]


def reference_points(reference, footprint=''):
    reference=str(reference).strip().upper()
    if footprint:
        try:
            points,_=footprint_references(footprint)
            matches=[(a,b) for a in points for b in points if a!=b and a+b==reference]
            if len(matches)==1:return matches[0]
        except ValueError:pass
    separated=re.fullmatch(r'([A-Z][A-Z0-9]{0,7})[-/: ]([A-Z][A-Z0-9]{0,7})',reference)
    simple=re.fullmatch(r'([A-Z][0-9]*)([A-Z][0-9]*)',reference)
    match=separated or simple
    return match.groups() if match else None


def reference_key(reference, footprint=''):
    reference=str(reference).strip().upper()
    points=reference_points(reference,footprint)
    return ('points',)+tuple(sorted(points)) if points else ('reference',min(reference,reference[::-1]))


def matching_segment(source,reference):
    footprint=source['data']['footprint']
    key=reference_key(reference,footprint.get('labels',''))
    matches=[side for side in footprint['segments'] if reference_key(side['reference'],footprint.get('labels',''))==key]
    return matches[0] if len(matches)==1 else None


def source_lengths(source,unit):
    factor={'mm':Decimal(1),'cm':Decimal(10),'m':Decimal(1000)}[unit]
    return {side['reference']:dict(id=side['id'],length=format(Decimal(str(side['length_mm']))/factor,'f') if side.get('length_mm') not in (None,'') else '')
            for side in source['data']['footprint']['segments']}


def endpoint_depths(capture, side):
    start=side.get('depth_start')
    if start in (None,''):
        start=side.get('resolved_start_bottom') if side.get('continuous_start') else side.get('start_bottom')
        if start in (None,'') and side.get('continuous_start'):
            adjoining=next((row for row in capture.get('sides',[])+capture.get('retired_sides',[]) if row.get('id')==side.get('start_from_side_id')),None)
            start=adjoining.get('end_bottom') if adjoining else None
    end=side.get('depth_end',side.get('end_bottom'))
    return start,end


def concrete_estimate(side, unit, start, end):
    """Measured horizontal geometry remains separate from concrete-only transition estimates."""
    values=[side.get('horizontal_length',side.get('length',side.get('original_horizontal_length'))),side.get('width'),side.get('thickness'),start,end]
    if unit not in UNITS or any(value in (None,'') for value in values):return None
    try:
        with localcontext() as calculation:
            calculation.prec=120
            length,width,thickness,a,b=[Decimal(str(value)) for value in values]
            if any(not value.is_finite() for value in (length,width,thickness,a,b)) or min(length,width,thickness)<=0:return None
            difference=abs(b-a)
            allowance=difference+2*thickness if difference else Decimal(0)
            effective=length+allowance
            scale={'mm':Decimal(1000),'cm':Decimal(100),'m':Decimal(1)}[unit]**3
            horizontal=length*width*thickness/scale
            transition=allowance*width*thickness/scale
            quantities=dict(original_length=length,level_difference=difference,transition_allowance=allowance,
                effective_length=effective,horizontal_volume=horizontal,transition_volume=transition,total_volume=horizontal+transition)
            return {key:format(value,'f') for key,value in quantities.items()} | {
                key+'_display':format(value.quantize(Decimal('0.01'),rounding=ROUND_HALF_UP),',.2f') for key,value in quantities.items()}
    except (InvalidOperation,ValueError,TypeError):return None


def context(session, state, uid, block_id=None, node_id=None):
    nodes = state['nodes_by_id']
    blocks = sorted((n for n in nodes.values() if n['node_type']=='block'), key=lambda n:n['name'].casefold())
    level = nodes.get(node_id) if node_id else None
    if node_id and (not level or level['node_type']!='level'): abort(404)
    if block_id is not None and (block_id not in nodes or nodes[block_id]['node_type']!='block'): abort(404)
    if level:
        if block_id and level.get('parent_id')!=block_id: abort(404)
        block_id = level.get('parent_id')
    elif block_id is None and blocks:
        block_id = blocks[0]['id']
    levels = sorted((n for n in nodes.values() if n['node_type']=='level' and n.get('parent_id')==block_id), key=lambda n:n['name'].casefold())
    if not level: level = next(iter(levels), None)
    ready = schema_ready(session)
    saved = records(session,state['project']['id'],uid,level['id']) if ready and level else []
    sources = footprints(session,state['project']['id'],uid,level['id']) if ready and level else []
    by_id={source['id']:source for source in sources}
    for record in saved:
        capture=record['data'][KEY]
        root=by_id.get(capture.get('source_footprint_id'))
        if root:capture['source_footprint_revision']=root['revision']
        for side in capture.get('sides',[]):
            source=by_id.get(side.get('source_geometry_id')) or root
            segment=matching_segment(source,side['reference']) if source else None
            if segment:
                side['source_geometry_id']=source['id']
                side['source_geometry_revision']=source['revision']
                if side.get('horizontal_length') in (None,'') and side.get('length') in (None,''):
                    side['length']=side.get('original_horizontal_length',source_lengths(source,capture['unit'])[segment['reference']]['length'])
        for side in capture.get('sides',[]):
            if 'horizontal_length' in side: side['length']=side['horizontal_length']
            elif 'original_horizontal_length' in side: side['length']=side['original_horizontal_length']
            start,end=endpoint_depths(capture,side)
            side['display_depth_start']=start if start is not None else ''
            side['display_depth_end']=end if end is not None else ''
            side['concrete_estimate']=concrete_estimate(side,capture['unit'],start,end)

    return dict(foundation_ready=ready,foundation_blocks=blocks,foundation_levels=levels,
        foundation_block=nodes.get(block_id),foundation_level=level,
        foundation_records=saved,foundation_units=UNITS,foundation_footprints=sources)


def validate(payload, old, structural_id):
    if not isinstance(payload, dict): raise ValueError('Invalid measurement capture.')
    previous = old.get(KEY,{})
    result = deepcopy(previous)
    unit = payload.get('unit')
    if unit not in UNITS: raise ValueError('Select a measurement unit.')
    if previous.get('unit') and previous['unit']!=unit:
        raise ValueError('The saved measurement unit cannot be changed without converting its measurements. Keep its existing unit.')
    footprint=payload.get('footprint','')
    supplied=payload.get('sides')
    if not isinstance(supplied,list) or not 1<=len(supplied)<=100: raise ValueError('Capture a side reference.')
    incoming={row.get('reference'):row for row in supplied if isinstance(row,dict)}
    if len(incoming)!=len(supplied) or any(not isinstance(ref,str) or not re.fullmatch(r'[A-Z][A-Z0-9 ._:/-]{0,79}',ref) for ref in incoming):
        raise ValueError('Use distinct side references, for example AB.')
    if payload.get('strip_estimation'):
        points=[]
        refs=list(incoming)
    elif footprint:
        points,refs=footprint_references(footprint)
        if set(incoming)-set(refs): raise ValueError('Use references from the existing Level geometry.')
    else:
        points=[]
        refs=list(incoming)
    result.update(version=1,unit=unit,footprint=previous.get('footprint',footprint) if payload.get('strip_estimation') else ', '.join(points))
    for field, label in (('ffl','Finished Floor Level'),('slab_top','Top of Slab Level'),('slab_thickness','Slab Thickness')):
        result[field]=number(payload.get(field),label,signed=field!='slab_thickness',required=True)
    if Decimal(result['slab_thickness'])<=0: raise ValueError('Slab Thickness must be greater than zero.')
    known={row['reference']:row for row in previous.get('retired_sides',[])+previous.get('sides',[])}
    sides=[]
    for ref in refs:
        if ref not in incoming: continue
        patch=incoming[ref]
        row=deepcopy(known.get(ref,{}))
        row.update(id=row.get('id') or str(uuid.uuid5(uuid.UUID(structural_id),'foundation-side:'+ref)),reference=ref)
        if payload.get('strip_estimation'):
            if ref!=payload.get('selected_side') and ref in known:
                if 'original_horizontal_length' not in row and patch.get('length') not in (None,''):
                    row['original_horizontal_length']=number(patch['length'],ref+' original horizontal length',required=True)
                if patch.get('length') not in (None,''):
                    row['horizontal_length']=number(patch['length'],ref+' horizontal length',required=True)
                sides.append(row)
                continue
            for field in ('length','width','thickness'):
                row[field]=number(patch.get(field),ref+' '+field,required=True)
                if Decimal(row[field])<=0: raise ValueError(ref+' '+field+' must be greater than zero.')
            original=known.get(ref,{}).get('original_horizontal_length',known.get(ref,{}).get('length',payload.get('_source_horizontal_lengths',{}).get(ref,row['length'])))
            row['original_horizontal_length']=number(original,ref+' original horizontal length',required=True)
            row['horizontal_length']=row['length']
            row['depth_start']=number(patch.get('depth_start'),ref+' Depth at Start Point',signed=True,required=True)
            row['depth_end']=number(patch.get('depth_end'),ref+' Depth at End Point',signed=True,required=True)
            row['strip_estimation']=True
            sides.append(row)
            continue
        for field in ('length','width','thickness'):
            row[field]=number(patch.get(field),ref+' '+field,required=True)
            if Decimal(row[field])<=0: raise ValueError(ref+' '+field+' must be greater than zero.')
        if not isinstance(patch.get('continuous_start'),bool): raise ValueError('Specify side continuity.')
        row['continuous_start']=patch['continuous_start']
        row['start_bottom']=number(patch.get('start_bottom'),ref+' Point A Bottom Level',signed=True,required=not row['continuous_start'])
        row['end_bottom']=number(patch.get('end_bottom'),ref+' Point B Bottom Level',signed=True,required=True)
        row['step_count']=integer(patch.get('step_count'),ref+' number of steps')
        mode=patch.get('step_mode','actual')
        if mode not in ('actual','estimate'): raise ValueError('Select Actual or Editable estimates for steps.')
        row['step_mode']=mode
        steps=patch.get('steps',[])
        if not isinstance(steps,list) or len(steps)!=row['step_count']: raise ValueError('Generate '+ref+' step entries for the entered number of steps.')
        old_steps={entry.get('id'):entry for entry in row.get('steps',[])}
        schedule=[]
        last=None
        for index,step in enumerate(steps):
            if not isinstance(step,dict): raise ValueError('Invalid step entry.')
            entry=deepcopy(old_steps.get(step.get('id'),{}))
            entry['id']=entry.get('id') or str(uuid.uuid5(uuid.UUID(row['id']),'step:'+str(index)))
            entry['position']=number(step.get('position'),ref+' step position',required=True)
            entry['height']=number(step.get('height'),ref+' step height',signed=True,required=True)
            entry['estimated']=mode=='estimate'
            position=Decimal(entry['position'])
            if position>Decimal(row['length']) or last is not None and position<=last:
                raise ValueError(ref+' step positions must increase along the side and stay within its length.')
            last=position
            schedule.append(entry)
        row['steps']=schedule
        sides.append(row)
    if not payload.get('strip_estimation'):
        # Preserve the same end-to-start inheritance, resolved by adjoining reference rather than row position.
        by_ref={row['reference']:row for row in sides}
        for row in sides:
            if footprint:
                previous_ref=refs[(refs.index(row['reference'])-1)%len(refs)]
                adjoining=by_ref.get(previous_ref)
            else:
                matches=[candidate for candidate in sides if len(candidate['reference'])==2 and len(row['reference'])==2
                         and candidate['reference'][-1]==row['reference'][0] and candidate is not row]
                adjoining=matches[0] if len(matches)==1 else None
            if row['continuous_start'] and adjoining is None:
                raise ValueError(row['reference']+' has no captured adjoining point level. Enter a Point A Bottom Level override.')
            start=adjoining['end_bottom'] if row['continuous_start'] else row['start_bottom']
            row['start_from_side_id']=adjoining['id'] if row['continuous_start'] else None
            row['resolved_start_bottom']=start
            if row['step_count'] and sum((Decimal(step['height']) for step in row['steps']),Decimal(0)) != Decimal(row['end_bottom'])-Decimal(start):
                row['step_level_note']='Step heights do not match the entered start/end level change; review the schedule.'
            else:
                row['step_level_note']=''
            row['level_note']='Check level change against step schedule or slope.' if not row['step_count'] and Decimal(start)!=Decimal(row['end_bottom']) else ''
    result['sides']=sides
    result['retired_sides']=[row for ref,row in known.items() if ref not in incoming]
    for name,fields in (('columns',('length','width','thickness','bottom_level')),('piles',('diameter','depth','cutoff_level','toe_level'))):
        groups=payload.get(name,[])
        if not isinstance(groups,list) or len(groups)>200: raise ValueError('Use at most 200 '+name+' groups.')
        known_groups={row['id']:row for row in previous.get('retired_'+name,[])+previous.get(name,[])}
        clean=[]
        ids=set()
        for group in groups:
            if not isinstance(group,dict): raise ValueError('Invalid grouped measurement.')
            key=str(uuid.UUID(str(group.get('id'))))
            if key in ids: raise ValueError('Duplicate group reference.')
            ids.add(key)
            row=deepcopy(known_groups.get(key,{}))
            reference=str(group.get('reference','')).strip()
            if not reference or len(reference)>80: raise ValueError('Enter a group reference of up to 80 characters.')
            row.update(id=key,reference=reference,count=integer(group.get('count'),'Grouped count',maximum=100000,minimum=1))
            if name=='piles':
                row['kind']=group.get('kind')
                if row['kind'] not in ('piling','auger'): raise ValueError('Select piling or auger.')
            for field in fields:
                signed=field.endswith('_level')
                row[field]=number(group.get(field),reference+' '+field.replace('_',' '),signed=signed,required=not signed)
                if not signed and Decimal(row[field])<=0: raise ValueError(reference+' dimensions must be greater than zero.')
            clean.append(row)
        result[name]=clean
        result['retired_'+name]=[row for key,row in known_groups.items() if key not in ids]
    return result


def register_routes(bp):
    @bp.route('/mechanic/project-boq/<int:project_id>/foundation-capture/save',methods=['POST'],endpoint='project_boq_foundation_capture_save')
    @login_required
    def save(project_id):
        uid=int(current_user.id)
        project=db.session.execute(text('SELECT p.id,p.shop_id FROM protrade_project_boq p WHERE p.id=:pid AND p.user_id=:uid AND (p.shop_id IS NULL OR EXISTS(SELECT 1 FROM mech_shops s WHERE s.id=p.shop_id AND s.user_id=:uid)) FOR UPDATE'),dict(pid=project_id,uid=uid)).mappings().first()
        if not project: abort(404)
        if not schema_ready(db.session): abort(409,description='Measurement storage from migration 027 is unavailable. No migration was run.')
        try:
            if len(request.form.get('capture_data','').encode())>300000: raise ValueError('Measurement capture is too large.')
            nid=int(request.form.get('node_id') or 0)
            bid=int(request.form.get('block_id') or 0)
            owned=db.session.execute(text("""SELECT l.id FROM protrade_project_node l
                JOIN protrade_project_node b ON b.id=l.parent_id AND b.project_id=l.project_id AND b.user_id=l.user_id
                WHERE l.id=:nid AND b.id=:bid AND l.project_id=:pid AND l.user_id=:uid AND l.node_type='level' AND b.node_type='block'"""),dict(nid=nid,bid=bid,pid=project_id,uid=uid)).scalar()
            if not owned: abort(404)
            return_component=request.args.get('return_component_id')
            return_activity=request.args.get('return_activity_id')
            if return_component is not None or return_activity is not None:
                if not return_component or not return_activity or not return_component.isdigit() or not return_activity.isdigit():abort(404)
                navigation_owned=db.session.execute(text("""SELECT a.id FROM protrade_project_activity a
                    JOIN protrade_project_node c ON c.id=a.component_id AND c.project_id=a.project_id AND c.user_id=a.user_id
                    WHERE a.id=:aid AND c.id=:cid AND c.parent_id=:nid AND a.project_id=:pid AND a.user_id=:uid"""),dict(aid=int(return_activity),cid=int(return_component),nid=nid,pid=project_id,uid=uid)).scalar()
                if not navigation_owned:abort(404)
            saved=records(db.session,project_id,uid,nid)
            gid=int(request.form.get('geometry_id') or 0)
            old=next((r for r in saved if r['id']==gid),None)
            if gid and not old: abort(404)
            if not gid and saved: abort(409,description='This Level already has shared foundation capture. Reload and edit its register entry.')
            remove_ref=request.form.get('remove_side')
            if remove_ref is not None:
                if not old:abort(404)
                data=deepcopy(old['data'])
                capture=data[KEY]
                removed=next((row for row in capture.get('sides',[]) if row['reference']==remove_ref),None)
                if removed is None:abort(404)
                capture['sides']=[row for row in capture['sides'] if row['reference']!=remove_ref]
                capture['retired_sides']=[row for row in capture.get('retired_sides',[]) if row['reference']!=remove_ref]+[removed]
                changed=db.session.execute(text("""UPDATE protrade_boq_geometry SET data=CAST(:data AS jsonb),revision=revision+1,updated_at=CURRENT_TIMESTAMP
                    WHERE id=:gid AND project_id=:pid AND user_id=:uid AND node_id=:nid AND revision=:revision"""),dict(data=json.dumps(data),gid=gid,pid=project_id,uid=uid,nid=nid,revision=int(request.form.get('revision') or 0)))
                if changed.rowcount!=1:abort(409,description='Measurements changed in another session. Reload before removing a side.')
                db.session.commit()
                return jsonify(saved=True,redirect=url_for('mechanic_bp.project_boq_hub',project_id=project_id,shop_id=project['shop_id'],
                    tab='activity_cost' if return_activity else 'foundation_measurements',block_id=bid,measurement_node_id=nid,
                    component_id=return_component,activity_id=return_activity,cost_workspace='measurement' if return_activity else None))
            sid=old['structural_id'] if old else str(uuid.uuid4())
            data=deepcopy(old['data']) if old else {}
            payload=json.loads(request.form.get('capture_data','{}'))
            if not isinstance(payload,dict): raise ValueError('Invalid capture data.')
            payload.pop('_source_horizontal_lengths',None)
            sources=footprints(db.session,project_id,uid,nid)
            selected_ref=payload.get('selected_side')
            if not isinstance(selected_ref,str):raise ValueError('Select one side Reference.')
            selected_ref=selected_ref.strip().upper()
            if not re.fullmatch(r'[A-Z][A-Z0-9 ._:/-]{0,79}',selected_ref):raise ValueError('Enter a Reference of up to 80 characters.')
            patch=payload.get('sides')
            if not isinstance(patch,list) or len(patch)!=1 or not isinstance(patch[0],dict) or str(patch[0].get('reference','')).strip().upper()!=selected_ref:
                raise ValueError('Save one selected side at a time.')
            patch=deepcopy(patch[0]);patch['reference']=selected_ref
            previous=old['data'][KEY] if old else {}
            active=previous.get('sides',[])
            editing=payload.get('editing_side')
            if editing is not None and (editing!=selected_ref or not any(row['reference']==editing for row in active)):
                raise ValueError('Select the existing side through Edit.')
            if editing is None and any(row['reference']==selected_ref for row in active):
                raise ValueError('This Reference is already captured. Use Edit to amend it.')
            footprint=previous.get('footprint','')
            key=reference_key(selected_ref,footprint)
            if any(row['reference']!=editing and reference_key(row['reference'],footprint)==key for row in active):
                raise ValueError('This side or its reversed Reference is already captured.')
            for other in saved:
                if other['id']==gid:continue
                other_capture=other['data'][KEY]
                if any(reference_key(row['reference'],other_capture.get('footprint',''))==key for row in other_capture.get('sides',[])):
                    raise ValueError('This side or its reversed Reference is already captured for this Level.')
            saved_side=next((row for row in active+previous.get('retired_sides',[]) if row['reference']==selected_ref),{})
            bound_id=saved_side.get('source_geometry_id')
            root=next((entry for entry in sources if entry['id']==previous.get('source_footprint_id')),None)
            source=next((entry for entry in sources if entry['id']==bound_id),None) if bound_id else root
            if source and matching_segment(source,selected_ref) is None:source=None
            if not source and not bound_id:
                matches=[entry for entry in sources if matching_segment(entry,selected_ref)]
                source=matches[0] if len(matches)==1 else None
            if bound_id and not source:raise ValueError('The saved geometry source is unavailable for this side.')
            segment=matching_segment(source,selected_ref) if source else None
            if source:
                expected=patch.get('source_geometry_revision') or payload.get('source_footprint_revision')
                if int(expected or 0)!=source['revision']:abort(409,description='Shared geometry changed. Reload Measurement before saving.')
                source_value=source_lengths(source,payload['unit'])[segment['reference']]['length'] if payload.get('unit') in UNITS else ''
                payload['_source_horizontal_lengths']={selected_ref:source_value} if source_value else {}
            merged={row['reference']:deepcopy(row) for row in active}
            merged[selected_ref]=patch
            payload['selected_side']=selected_ref
            payload['sides']=list(merged.values())
            # Independent references do not alter or require a closed Level footprint.
            payload['strip_estimation']=True
            payload['footprint']=footprint
            data[KEY]=validate(payload,data,sid)
            data[KEY]['last_side_reference']=selected_ref
            selected=next(row for row in data[KEY]['sides'] if row['reference']==selected_ref)
            points=reference_points(selected_ref,footprint or (source['data']['footprint']['labels'] if source else ''))
            if points:selected['start_point'],selected['end_point']=points
            if source:
                source_data=deepcopy(source['data'])
                segment=next(row for row in source_data['footprint']['segments'] if row['id']==segment['id'])
                with localcontext() as precision:
                    precision.prec=120
                    length_mm=Decimal(selected['horizontal_length'])*{'mm':Decimal(1),'cm':Decimal(10),'m':Decimal(1000)}[payload['unit']]
                before=segment.get('length_mm')
                if before in (None,'') or Decimal(str(before))!=length_mm:
                    segment['length_mm']=format(length_mm,'f')
                    validate_data(source_data)
                    changed_source=db.session.execute(text("""UPDATE protrade_boq_geometry SET data=CAST(:data AS jsonb),revision=revision+1,updated_at=CURRENT_TIMESTAMP
                        WHERE id=:gid AND project_id=:pid AND user_id=:uid AND node_id=:nid AND revision=:revision"""),dict(data=json.dumps(source_data),gid=source['id'],pid=project_id,uid=uid,nid=nid,revision=source['revision']))
                    if changed_source.rowcount!=1:abort(409,description='Shared geometry changed in another session. Reload before saving.')
                    source['revision']+=1
                selected['source_geometry_id']=source['id']
                selected['source_geometry_revision']=source['revision']
                selected['length_source_segment_id']=segment['id']
                if not old:
                    data[KEY]['source_footprint_id']=source['id']
                    data[KEY]['footprint']=source['data']['footprint']['labels']
                if data[KEY].get('source_footprint_id')==source['id']:data[KEY]['source_footprint_revision']=source['revision']
            params=dict(pid=project_id,uid=uid,nid=nid,gid=gid,sid=sid,label='Shared foundation measurements',data=json.dumps(data))
            if old:
                params['revision']=int(request.form.get('revision') or 0)
                changed=db.session.execute(text("""UPDATE protrade_boq_geometry SET data=CAST(:data AS jsonb),revision=revision+1,updated_at=CURRENT_TIMESTAMP
                    WHERE id=:gid AND project_id=:pid AND user_id=:uid AND node_id=:nid AND revision=:revision"""),params)
                if changed.rowcount!=1: abort(409,description='Measurements changed in another session. Reload before saving.')
            else:
                db.session.execute(text("""INSERT INTO protrade_boq_geometry(project_id,user_id,node_id,structural_id,label,data)
                    VALUES(:pid,:uid,:nid,CAST(:sid AS uuid),:label,CAST(:data AS jsonb))"""),params)
            db.session.commit()
        except (ValueError,TypeError,KeyError,json.JSONDecodeError) as exc:
            db.session.rollback()
            abort(400,description=str(exc))
        return jsonify(saved=True,redirect=url_for('mechanic_bp.project_boq_hub',project_id=project_id,shop_id=project['shop_id'],
            tab='activity_cost' if return_activity else 'foundation_measurements',block_id=bid,measurement_node_id=nid,
            component_id=return_component,activity_id=return_activity,cost_workspace='measurement' if return_activity else None))
