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
        if capture.get('source_footprint_id'):
            source=by_id.get(capture['source_footprint_id'])
            if source:
                lengths=source_lengths(source,capture['unit'])
                capture['source_footprint_revision']=source['revision']
                for side in capture.get('sides',[]):
                    side['length']=lengths.get(side['reference'],{}).get('length',side.get('horizontal_length',side.get('original_horizontal_length','')))
                    side['horizontal_length']=side['length']
            else:
                capture['source_unavailable']=True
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
    if len(incoming)!=len(supplied) or any(not isinstance(ref,str) or not re.fullmatch(r'[A-Z][A-Z0-9]{1,15}',ref) for ref in incoming):
        raise ValueError('Use distinct side references, for example AB.')
    if footprint:
        points,refs=footprint_references(footprint)
        if set(incoming)-set(refs): raise ValueError('Use references from the existing Level geometry.')
    else:
        points=[]
        refs=list(incoming)
    result.update(version=1,unit=unit,footprint=', '.join(points))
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
            previous_source=old['data'][KEY].get('source_footprint_id') if old else None
            source_id=int(payload.get('source_footprint_id') or 0)
            if not old and not source_id and sources:
                matches=[entry for entry in sources if selected_ref in {side['reference'] for side in entry['data']['footprint']['segments']}]
                if len(matches)!=1:
                    raise ValueError('Existing Level geometry is ambiguous or unavailable for this Reference. Resolve its geometry before saving.')
                source_id=matches[0]['id']
            if old and (previous_source or 0)!=source_id:
                raise ValueError('A saved geometry source cannot be reassigned.')
            source=next((row for row in sources if row['id']==source_id),None)
            if selected_ref is not None:
                patch=payload.get('sides')
                if not isinstance(patch,list) or len(patch)!=1 or not isinstance(patch[0],dict) or patch[0].get('reference')!=selected_ref:
                    raise ValueError('Save one selected side at a time.')
                merged={row['reference']:deepcopy(row) for row in old['data'][KEY].get('sides',[])} if old else {}
                merged[selected_ref]=patch[0]
                payload['sides']=list(merged.values())
                if source:
                    active={side['reference'] for side in source['data']['footprint']['segments']}
                    if selected_ref not in active: raise ValueError('Use a Reference from the existing Level geometry.')
                    payload['sides']=[side for side in payload['sides'] if side['reference'] in active]
                else:
                    payload['footprint']=old['data'][KEY].get('footprint','') if old else ''
            if source_id and not source: abort(404)
            if source:
                if int(payload.get('source_footprint_revision') or 0)!=source['revision']:
                    abort(409,description='The shared footprint changed. Reload before saving foundation measurements.')
                if payload.get('unit') not in UNITS: raise ValueError('Select a measurement unit.')
                payload['footprint']=source['data']['footprint']['labels']
                lengths=source_lengths(source,payload['unit'])
                payload['_source_horizontal_lengths']={ref:entry['length'] for ref,entry in lengths.items() if entry['length']!=''}
                submitted_sides=payload.get('sides',[])
                if not isinstance(submitted_sides,list): raise ValueError('Invalid side capture.')
                for side in submitted_sides:
                    if not isinstance(side,dict) or side.get('reference') not in lengths: raise ValueError('Use the shared footprint side references.')
                    if not (payload.get('strip_estimation') and side['reference']==selected_ref):
                        side['length']=lengths[side['reference']]['length']
            data[KEY]=validate(payload,data,sid)
            data[KEY]['source_footprint_id']=source_id or None
            if selected_ref is not None: data[KEY]['last_side_reference']=selected_ref
            if source:
                if payload.get('strip_estimation') and selected_ref:
                    selected=next(row for row in data[KEY]['sides'] if row['reference']==selected_ref)
                    # Update shared physical geometry only; keep activity dimensions/overrides and every other JSON key.
                    source_data=deepcopy(source['data'])
                    segment=next(row for row in source_data['footprint']['segments'] if row['reference']==selected_ref)
                    with localcontext() as precision:
                        precision.prec=120
                        length_mm=Decimal(selected['horizontal_length'])*{'mm':Decimal(1),'cm':Decimal(10),'m':Decimal(1000)}[payload['unit']]
                    before=segment.get('length_mm')
                    if before in (None,'') or Decimal(str(before))!=length_mm:
                        segment['length_mm']=format(length_mm,'f')
                        validate_data(source_data)
                        changed_source=db.session.execute(text("""UPDATE protrade_boq_geometry SET data=CAST(:data AS jsonb),revision=revision+1,updated_at=CURRENT_TIMESTAMP
                            WHERE id=:gid AND project_id=:pid AND user_id=:uid AND node_id=:nid AND revision=:revision"""),dict(data=json.dumps(source_data),gid=source_id,pid=project_id,uid=uid,nid=nid,revision=source['revision']))
                        if changed_source.rowcount!=1:abort(409,description='Shared geometry changed in another session. Reload before saving.')
                        source['revision']+=1
                data[KEY]['source_footprint_revision']=source['revision']
                for side in data[KEY]['sides']:
                    side['length_source_segment_id']=lengths[side['reference']]['id']
                    side.pop('length',None)  # Keep the length once, in its existing Level footprint.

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
