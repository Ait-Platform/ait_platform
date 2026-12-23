"""Shared foundation capture and isolated strip concrete estimates; no costing integration."""
from copy import deepcopy
from decimal import Decimal, InvalidOperation, localcontext, ROUND_HALF_UP
import json
import re
import uuid
from datetime import datetime, timezone
from flask import abort, jsonify, request, url_for
from flask_login import current_user, login_required
from .boq_working_revisions import refresh as refresh_working_costs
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
         WHERE project_id=:pid AND user_id=:uid AND node_id=:nid AND data ? 'foundation_capture' AND COALESCE(data->'foundation_capture'->>'common_removed','false')<>'true'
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


def structural_run_source(session,pid,uid,lid):
    rows=session.execute(text("""SELECT id,revision,data->'superstructure_capture' AS capture FROM protrade_boq_geometry
        WHERE project_id=:pid AND user_id=:uid AND node_id=:lid AND data ? 'superstructure_capture' ORDER BY id"""),
        dict(pid=pid,uid=uid,lid=lid)).mappings().all()
    if len(rows)!=1:return None
    row=rows[0];capture=row['capture']
    return dict(id=row['id'],revision=row['revision'],segments=capture.get('segments',[]),distances=capture.get('distances',{}),point_sequence=capture.get('point_sequence',[]),point_sequence_conflict=capture.get('point_sequence_conflict',False))


def complete_perimeter_source(session,pid,uid,lid):
    from .boq_superstructure import footprint_sequence,inheritance
    source=structural_run_source(session,pid,uid,lid)
    try:
        rows=footprint_sequence(source if source and source.get('segments') else inheritance(session,pid,uid,lid))
        return dict(rows=rows,error='' if rows else 'Save the footprint before selecting Complete Perimeter.')
    except ValueError as exc:return dict(rows=[],error=str(exc))


def context(session, state, uid, block_id=None, node_id=None, measurements_only=False):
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
    levels = sorted((n for n in nodes.values() if n['node_type']=='level' and n.get('parent_id')==block_id and not n.get('inactive_structure')), key=lambda n:(n.get('construction_level',10000),n.get('sort_order',0),n['id']))
    if not level: level = next(iter(levels), None)
    ready = schema_ready(session)
    saved = records(session,state['project']['id'],uid,level['id']) if ready and level else []
    sources = footprints(session,state['project']['id'],uid,level['id']) if ready and level else []
    from .boq_measurement_network import hydrate
    hydrate(saved)
    from .boq_level_heights import applicable
    from .boq_foundation_quantities import factor
    vertical=applicable(session,state['project']['id'],uid,level['id']) if level else None
    if vertical and vertical.get('shared_measurements_saved'):
        thickness=number(vertical.get('slab_thickness_mm'),'Shared slab thickness')
        for record in saved:
            cap=record['data'][KEY];scale=factor(cap.get('unit'))
            if thickness and scale and not cap.get('slab_thickness_override'):cap['slab_thickness']=format(Decimal(thickness)*scale/1000,'f')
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
        for side in capture.get('sides',[])+capture.get('retired_sides',[]):
            if 'horizontal_length' in side: side['length']=side['horizontal_length']
            elif 'original_horizontal_length' in side: side['length']=side['original_horizontal_length']
            start,end=endpoint_depths(capture,side)
            from .boq_foundation_quantities import slab_depths
            start,end=slab_depths(capture,side,start,end)
            side['display_depth_start']=format(start,'f') if start is not None else ''
            side['display_depth_end']=format(end,'f') if end is not None else ''
            if not measurements_only:side['concrete_estimate']=concrete_estimate(side,capture['unit'],start,end)
        if not measurements_only:
            from .boq_foundation_quantities import footing_quantities,pile_quantities,footing_depth
            for group in capture.get('columns',[]):
                quantities=footing_quantities(group,capture)
                depth=footing_depth(group,capture);group['display_slab_depth']=format(depth,'f') if depth is not None else ''
                group['quantity_display']={key:val for key,val in quantities.items() if key.endswith('_display') or key=='height_mode'}
                group['derived_column_height']=format(quantities['column_height'],'f') if quantities['column_height'] is not None else ''
            for group in capture.get('piles',[]):
                quantities=pile_quantities(group,capture.get('unit'))
                group['quantity_display']={key:val for key,val in quantities.items() if key.endswith('_display')}


    if measurements_only:return dict(foundation_records=saved)

    from .boq_measurement_network import hydrate
    network=hydrate(saved)
    for record in saved:
        capture=record['data'][KEY]
        for side in capture.get('sides',[]):side['concrete_estimate']=concrete_estimate(side,capture['unit'],side.get('display_depth_start'),side.get('display_depth_end'))
    primary_scale={'mm':Decimal(1000),'cm':Decimal(100),'m':Decimal(1)}.get(saved[0]['data'][KEY].get('unit')) if saved else None
    with localcontext() as precision:
        precision.prec=120
        shared_points=[dict(reference=ref,depth=format(Decimal(entry['depth_mm'])*primary_scale/1000,'f') if entry['depth_mm'] is not None and primary_scale else '',depths={unit:format(Decimal(entry['depth_mm'])*scale/1000,'f') if entry['depth_mm'] is not None else '' for unit,scale in [('mm',Decimal(1000)),('cm',Decimal(100)),('m',Decimal(1))]},conflict=entry['conflict'],observations=entry['observations']) for ref,entry in network['points'].items()]

    from .boq_level_heights import context as height_context
    height_register=height_context(session,state['project']['id'],uid,block_id) if ready and block_id else dict(rows=[],versions=[],conventions=[])
    return dict(foundation_height_register=height_register,foundation_ready=ready,foundation_blocks=blocks,foundation_levels=levels,
        foundation_block=nodes.get(block_id),foundation_level=level,
        foundation_records=saved,foundation_points=shared_points,foundation_units=UNITS,foundation_footprints=sources,foundation_run_source=structural_run_source(session,state['project']['id'],uid,level['id']) if ready and level else None,foundation_perimeter=complete_perimeter_source(session,state['project']['id'],uid,level['id']) if ready and level else dict(rows=[],error='Select a Level first.'))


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
        result[field]=number(payload.get(field,previous.get(field,'0' if field=='slab_top' else '')),label,signed=field!='slab_thickness',required=False)
    if result['slab_thickness']!='' and Decimal(result['slab_thickness'])<=0: raise ValueError('Slab Thickness must be greater than zero.')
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
            if patch.get('depth_reference')=='slab_top':
                if ref in known and row.get('depth_reference')!='slab_top':row.setdefault('legacy_depths',dict(depth_start=row.get('depth_start'),depth_end=row.get('depth_end'),start_bottom=row.get('start_bottom'),end_bottom=row.get('end_bottom'),depth_basis=previous.get('depth_basis'),ffl=previous.get('ffl'),slab_top=previous.get('slab_top')))
                row['depth_reference']='slab_top'
            row['depth_start']=number(patch.get('depth_start'),ref+' depth from slab top at start',signed=row.get('depth_reference')!='slab_top',required=True)
            row['depth_end']=number(patch.get('depth_end'),ref+' depth from slab top at end',signed=row.get('depth_reference')!='slab_top',required=True)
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
    if payload.get('capture_kind')=='side':return result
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


def common_values(previous,payload,report_settings=False):
    result=deepcopy(previous)
    unit=payload.get('unit',previous.get('unit'))
    if unit not in UNITS:raise ValueError('Select a Measurement Unit.')
    if previous.get('unit') and previous['unit']!=unit:raise ValueError('Keep the saved measurement unit to preserve existing measurements.')
    result['unit']=unit
    for name in ('ffl','slab_top','slab_thickness'):
        if name in payload:result[name]=number(payload[name],name.replace('_',' '),signed=name!='slab_thickness')
        else:result.setdefault(name,'0' if name=='slab_top' else '')
    if result['slab_thickness']!='' and Decimal(result['slab_thickness'])<=0:raise ValueError('Slab Thickness must be greater than zero.')
    for name in ('sides','columns','piles'):result.setdefault(name,[])
    result.setdefault('footprint','')
    if report_settings:
        for name in ('floor_area_m2','brickwork_thickness'):result[name]=number(payload.get(name),name.replace('_',' '))
        basis=payload.get('depth_basis',previous.get('depth_basis',''))
        if basis not in ('','levels','below_ffl'):raise ValueError('Select a supported endpoint depth basis.')
        result['depth_basis']=basis
        specifications=payload.get('reinforcement',{})
        if not isinstance(specifications,dict):raise ValueError('Invalid reinforcement specifications.')
        from .boq_foundation_quantities import STEEL_SCOPES
        saved=deepcopy(result.get('reinforcement',{}))
        for key,label in STEEL_SCOPES:
            if key not in specifications:continue
            spec=specifications[key]
            if not isinstance(spec,dict):raise ValueError('Invalid reinforcement specification.')
            mode=spec.get('mode','')
            if mode not in ('','bars','allowance'):raise ValueError('Select specified bars or an estimated steel allowance.')
            entry=deepcopy(saved.get(key,{}));entry['mode']=mode
            entry['kg_per_m3']=number(spec.get('kg_per_m3'),label+' estimated kg/m3')
            groups=spec.get('groups',[])
            if not isinstance(groups,list) or len(groups)>50:raise ValueError('Use up to 50 reinforcement groups per category.')
            clean=[]
            for group in groups:
                if not isinstance(group,dict):raise ValueError('Invalid bar specification.')
                count=number(group.get('count'),'Total bar count')
                if count!='' and Decimal(count)!=Decimal(count).to_integral_value():raise ValueError('Bar counts must be whole numbers.')
                clean.append(dict(reference=str(group.get('reference',''))[:120],count=count,
                    length_m=number(group.get('length_m'),'Bar length in metres'),kg_per_m=number(group.get('kg_per_m'),'Specified kg/m')))
            entry['groups']=clean;saved[key]=entry
        allowances=payload.get('estimating_allowances',{})
        if not isinstance(allowances,dict) or set(allowances)-{'strip','footings','columns','piles'}:raise ValueError('Invalid estimating allowance.')
        for key,raw in allowances.items():
            clean=number(raw,key+' estimating allowance',required=True)
            entry=deepcopy(saved.get(key,{}));entry.update(mode='allowance',kg_per_m3=clean);saved[key]=entry
        result['reinforcement']=saved
        if 'report_inputs' in payload:
            inputs=payload['report_inputs']
            if not isinstance(inputs,dict):raise ValueError('Invalid additional report inputs.')
            prior=deepcopy(result.get('report_inputs',{}))
            prior['mesh_reference']=str(inputs.get('mesh_reference',prior.get('mesh_reference','Ref. 193'))).strip()[:400]
            prior['mesh_overlap_percent']=number(inputs.get('mesh_overlap_percent',prior.get('mesh_overlap_percent','10')),'Mesh overlap allowance')
            boundary=str(inputs.get('boundary',prior.get('boundary',''))).strip()
            if 'boundary' in inputs and boundary:footprint_references(boundary)
            prior['boundary']=boundary
            for name in ('diagonals','triangle_layout'):
                if name not in inputs:continue
                entries=inputs.get(name,{})
                if not isinstance(entries,dict) or len(entries)>500:raise ValueError('Invalid slab layout.')
                clean={}
                for key,raw in entries.items():
                    if name=='diagonals':
                        if not reference_points(key,boundary or result.get('footprint','')):raise ValueError('Invalid diagonal reference.')
                        if raw not in ('',None):clean[key]=number(raw,'Diagonal '+key)
                    else:
                        if not str(key).isdigit() or raw not in ('left','right',''):raise ValueError('Invalid triangle orientation.')
                        if raw:clean[key]=raw
                prior[name]=clean
            rates=inputs.get('rates',{})
            if not isinstance(rates,dict) or len(rates)>100:raise ValueError('Invalid report rate overrides.')
            for key,entry in prior.get('rates',{}).items():
                if key in rates:entry['override']=number(rates[key].get('override'),'Material rate override')
            result['report_inputs']=prior
    return result


def next_group_reference(captures,name):
    prefix='FT' if name=='columns' else 'PL'
    references={str(row.get('reference','')).strip().upper() for capture in captures for row in capture.get(name,[])+capture.get('retired_'+name,[])}
    largest=max((int(ref[len(prefix):]) for ref in references if re.fullmatch(prefix+r'[0-9]+',ref)),default=0)
    candidate=prefix+str(largest+1).zfill(2)
    while candidate in references:
        largest+=1;candidate=prefix+str(largest+1).zfill(2)
    return candidate


def save_group(capture,payload,name,level_captures=None,network=None):
    patch=payload.get('group')
    if not isinstance(patch,dict):raise ValueError('Enter the grouped measurement.')
    key=str(uuid.UUID(str(patch.get('id'))));editing=payload.get('editing_group_id')
    active=capture.setdefault(name,[])
    existing=next((row for row in active if row['id']==key),None)
    if editing and (editing!=key or existing is None):raise ValueError('Select the saved group through Edit.')
    if not editing and existing:raise ValueError('This group already exists. Use Edit.')
    if not existing and any(row.get('id')==key for other in (level_captures or [capture]) for row in other.get(name,[])):raise ValueError('This group already exists in this Level. Use Edit.')
    if not existing and len(active)>=200:raise ValueError('Use at most 200 groups.')
    reference=str(patch.get('reference','')).strip() or (existing.get('reference') if existing else next_group_reference(level_captures or [capture],name))
    if not reference or len(reference)>80:raise ValueError('Enter a Reference of up to 80 characters.')
    if any(row['id']!=key and row['reference'].strip().casefold()==reference.casefold() for row in active):raise ValueError('This group Reference is already captured.')
    if (not existing or reference.casefold()!=existing['reference'].casefold()) and any(row['id']!=key and str(row.get('reference','')).strip().casefold()==reference.casefold() for other in (level_captures or [capture]) for row in other.get(name,[])):
        raise ValueError('This group Reference is already captured in this Level.')
    group=deepcopy(existing or {})
    group.update(id=key,reference=reference,count=integer(patch.get('count'),'Quantity',maximum=100000,minimum=1))
    fields=('length','width','thickness','depth','column_length','column_width','column_height') if name=='columns' else ('diameter','depth')
    if name=='columns' and patch.get('depth_reference')=='slab_top':
        if existing and existing.get('depth_reference')!='slab_top':group.setdefault('legacy_depth',dict(depth=existing.get('depth'),bottom_level=existing.get('bottom_level')))
        group['depth_reference']='slab_top'
    for field in fields:group[field]=number(patch.get(field),reference+' '+field.replace('_',' '))
    if name=='columns':
        mode=patch.get('column_height_mode','derived')
        if mode not in ('derived','manual'):raise ValueError('Invalid column height mode.')
        group['column_height_mode']=mode
        if existing and group['count']!=existing['count']:raise ValueError('Keep the established column quantity; adjust Footing Quantity for shared or pile-supported columns.')
        group['footing_count']=integer(patch.get('footing_count',group['count']),'Footing quantity',maximum=100000,minimum=0)
        ref=str(patch.get('shared_depth_reference','')).strip().upper()
        if ref:
            shared=(network or {}).get('points',{}).get(ref)
            if not shared or shared.get('conflict') or shared.get('depth_mm') is None:raise ValueError('Resolve the selected Foundation Depth before linking it.')
            from .boq_foundation_quantities import factor
            with localcontext() as precision:
                precision.prec=80
                group.update(depth=format(Decimal(shared['depth_mm'])*factor(capture['unit'])/1000,'f'),depth_reference='slab_top')
        group['shared_depth_reference']=ref
        if existing:
            from .boq_foundation_quantities import footing_depth,value
            def signature(row):
                height_mode=row.get('column_height_mode') or ('manual' if row.get('column_height') not in (None,'') else 'derived')
                return (row.get('reference'),value(row.get('count')),value(row.get('footing_count',row.get('count'))),
                    *(value(row.get(field)) for field in ('length','width','thickness','column_length','column_width')),
                    footing_depth(row,capture),height_mode,
                    value(row.get('column_height')) if height_mode=='manual' else None,row.get('shared_depth_reference') or '')
            if signature(group)!=signature(existing) and payload.get('measurements_confirmed') is not True:raise ValueError('Confirm the existing footing measurement changes before saving.')
    else:
        kind=patch.get('kind','piling')
        if kind not in ('piling','auger'):raise ValueError('Select piling or auger.')
        group['kind']=kind
    capture[name]=[group if row['id']==key else row for row in active] if existing else active+[group]


def protect_removal(session,pid,uid,gid,capture,entry=None):
    linked=session.execute(text("""SELECT EXISTS(SELECT 1 FROM protrade_boq_geometry_cost_link WHERE geometry_id=:gid AND project_id=:pid AND user_id=:uid)
        OR EXISTS(SELECT 1 FROM protrade_boq_geometry WHERE inherits_id=:gid AND project_id=:pid AND user_id=:uid)"""),dict(gid=gid,pid=pid,uid=uid)).scalar()
    if linked:raise ValueError('This measurement has dependent records and cannot be removed.')
    if entry:
        identifiers={entry.get('id'),entry.get('reference')}-{None}
        for row in capture.get('sides',[])+capture.get('columns',[])+capture.get('piles',[]):
            if row is entry:continue
            if any(row.get(key) in identifiers for key in ('side_id','footing_id','pile_id','depends_on_id')):
                raise ValueError('Remove or reassign the dependent measurement first.')
            if row.get('start_from_side_id') in identifiers and row.get('depth_start') in (None,''):
                raise ValueError('An adjoining saved measurement still depends on this point level.')


def write_capture(session,pid,uid,nid,old,data,revision):
    if old:
        changed=session.execute(text("""UPDATE protrade_boq_geometry SET data=CAST(:data AS jsonb),revision=revision+1,updated_at=CURRENT_TIMESTAMP
            WHERE id=:gid AND project_id=:pid AND user_id=:uid AND node_id=:nid AND revision=:revision"""),dict(data=json.dumps(data),gid=old['id'],pid=pid,uid=uid,nid=nid,revision=revision))
        if changed.rowcount!=1:abort(409,description='Measurements changed in another session. Reload before saving.')
    else:
        session.execute(text("""INSERT INTO protrade_boq_geometry(project_id,user_id,node_id,structural_id,label,data)
            VALUES(:pid,:uid,:nid,CAST(:sid AS uuid),'Shared foundation measurements',CAST(:data AS jsonb))"""),dict(pid=pid,uid=uid,nid=nid,sid=str(uuid.uuid4()),data=json.dumps(data)))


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
            from .boq_level_heights import guard_active_level
            guard_active_level(db.session,project_id,uid,nid)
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
            remove_kind=request.form.get('remove_kind') or ('side' if remove_ref is not None else None)
            if remove_kind:
                if not old:abort(404)
                data=deepcopy(old['data']);capture=data[KEY]
                if remove_kind=='common':
                    if capture.get('report_posting'):raise ValueError('This Block/Level has a saved report included in the BOQ total; retain its common measurement record.')
                    if any(capture.get(name) for name in ('sides','columns','piles')):raise ValueError('Common information has dependent measurements. Remove those entries first.')
                    protect_removal(db.session,project_id,uid,gid,capture)
                    capture['common_removed']=True
                else:
                    name={'side':'sides','footing':'columns','pile':'piles'}.get(remove_kind)
                    if not name:raise ValueError('Invalid measurement type.')
                    target=remove_ref if remove_kind=='side' else request.form.get('remove_id')
                    field='reference' if remove_kind=='side' else 'id'
                    removed=next((row for row in capture.get(name,[]) if row.get(field)==target),None)
                    if removed is None:abort(404)
                    protect_removal(db.session,project_id,uid,gid,capture,removed)
                    capture[name]=[row for row in capture[name] if row is not removed]
                    capture['retired_'+name]=[row for row in capture.get('retired_'+name,[]) if row.get(field)!=target]+[removed]
                write_capture(db.session,project_id,uid,nid,old,data,int(request.form.get('revision') or 0));refresh_working_costs(db.session,project_id,uid);db.session.commit()
                return jsonify(saved=True,redirect=url_for('mechanic_bp.project_boq_hub',project_id=project_id,shop_id=project['shop_id'],
                    tab='activity_cost' if return_activity else 'foundation_measurements',block_id=bid,measurement_node_id=nid,
                    component_id=return_component,activity_id=return_activity,cost_workspace='measurement' if return_activity else None))
            sid=old['structural_id'] if old else str(uuid.uuid4())
            data=deepcopy(old['data']) if old else {}
            payload=json.loads(request.form.get('capture_data','{}'))
            if not isinstance(payload,dict): raise ValueError('Invalid capture data.')
            mode=payload.get('capture_kind','side')
            if mode in ('run','point'):
                expected=payload.get('structural_source')
                if mode=='run' and expected is not None:
                    current_source=structural_run_source(db.session,project_id,uid,nid)
                    if not isinstance(expected,dict) or current_source is None or expected!={key:current_source[key] for key in ('id','revision')}:
                        abort(409,description='The source footprint changed. Reopen Add Foundation Run before saving.')
                from .boq_measurement_network import save as save_network
                if mode=='run' and isinstance(payload.get('run_segments'),list):
                    from .boq_measurement_network import save_run_batch
                    if payload.get('complete_perimeter') is True:
                        perimeter=complete_perimeter_source(db.session,project_id,uid,nid)
                        if perimeter['error']:raise ValueError(perimeter['error'])
                        pairs=[(row['point'],row['next_point']) for row in perimeter['rows']]
                        if [(row.get('a'),row.get('b')) for row in payload['run_segments'] if isinstance(row,dict)]!=pairs:
                            raise ValueError('The perimeter changed. Reopen Complete Perimeter.')
                        current_source=structural_run_source(db.session,project_id,uid,nid)
                        if current_source is not None and expected is None:abort(409,description='The source footprint changed. Reopen Complete Perimeter.')
                    save_run_batch(db.session,project_id,uid,nid,saved,old,payload)
                else:save_network(db.session,project_id,uid,nid,saved,old,payload)
                refresh_working_costs(db.session,project_id,uid);db.session.commit()
                return jsonify(saved=True,redirect=url_for('mechanic_bp.project_boq_hub',project_id=project_id,shop_id=project['shop_id'],tab='activity_cost' if return_activity else 'foundation_measurements',block_id=bid,measurement_node_id=nid,component_id=return_component,activity_id=return_activity,cost_workspace='measurement' if return_activity else None))
            if mode in ('common','footing','pile'):
                data[KEY]=common_values(data.get(KEY,{}),payload,report_settings=mode=='common')
                if mode!='common':
                    from .boq_measurement_network import catalogue
                    if mode=='footing' and {str(row['id']):row['revision'] for row in payload.get('network_revisions',[])}!={str(row['id']):row['revision'] for row in saved}:raise ValueError('Shared measurements changed. Reopen Column Footings.')
                    save_group(data[KEY],payload,'columns' if mode=='footing' else 'piles',[row['data'][KEY] for row in saved],catalogue(saved))
                write_capture(db.session,project_id,uid,nid,old,data,int(request.form.get('revision') or 0));refresh_working_costs(db.session,project_id,uid);db.session.commit()
                return jsonify(saved=True,redirect=url_for('mechanic_bp.project_boq_hub',project_id=project_id,shop_id=project['shop_id'],
                    tab='activity_cost' if return_activity else 'foundation_measurements',block_id=bid,measurement_node_id=nid,
                    component_id=return_component,activity_id=return_activity,cost_workspace='measurement' if return_activity else None))
            if mode=='side':raise ValueError('Use Add Run or Edit to save shared-point segments.')
            if mode!='side':raise ValueError('Invalid measurement capture type.')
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
            refresh_working_costs(db.session,project_id,uid);db.session.commit()
        except (ValueError,TypeError,KeyError,json.JSONDecodeError) as exc:
            db.session.rollback()
            abort(400,description=str(exc))
        return jsonify(saved=True,redirect=url_for('mechanic_bp.project_boq_hub',project_id=project_id,shop_id=project['shop_id'],
            tab='activity_cost' if return_activity else 'foundation_measurements',block_id=bid,measurement_node_id=nid,
            component_id=return_component,activity_id=return_activity,cost_workspace='measurement' if return_activity else None))


    @bp.route('/mechanic/project-boq/<int:project_id>/foundation-quantity-report',methods=['GET','POST'],endpoint='project_boq_foundation_quantity_report')
    @login_required
    def report(project_id):
        uid=int(current_user.id)
        try:nid=int(request.args.get('node_id') or 0);bid=int(request.args.get('block_id') or 0)
        except ValueError:abort(404)
        owned=db.session.execute(text("""SELECT l.name AS level_name,b.name AS block_name,p.shop_id FROM protrade_project_boq p
            JOIN protrade_project_node l ON l.project_id=p.id AND l.user_id=p.user_id
            JOIN protrade_project_node b ON b.id=l.parent_id AND b.project_id=p.id AND b.user_id=p.user_id
            WHERE p.id=:pid AND p.user_id=:uid AND l.id=:nid AND b.id=:bid AND l.node_type='level' AND b.node_type='block'
            AND (p.shop_id IS NULL OR EXISTS(SELECT 1 FROM mech_shops s WHERE s.id=p.shop_id AND s.user_id=:uid))"""),dict(pid=project_id,uid=uid,nid=nid,bid=bid)).mappings().first()
        if not owned:abort(404)
        if not schema_ready(db.session):abort(409,description='Measurement storage is unavailable.')
        state=dict(project=dict(id=project_id),nodes_by_id={bid:dict(id=bid,name=owned['block_name'],node_type='block'),nid:dict(id=nid,parent_id=bid,name=owned['level_name'],node_type='level')})
        from .boq_level_heights import apply_structure
        apply_structure(db.session,project_id,uid,list(state['nodes_by_id'].values()))
        saved=context(db.session,state,uid,bid,nid)
        from .boq_foundation_report import build_report
        from .project_boq import load_shop_price_list_options
        options=load_shop_price_list_options(uid,owned['shop_id'],session=db.session) if owned['shop_id'] else []
        result=build_report(saved['foundation_records'],saved['foundation_footprints'],options)
        if request.method=='POST':
            # Serialize against the same project lock used by all measurement saves.
            db.session.execute(text('SELECT id FROM protrade_project_boq WHERE id=:pid AND user_id=:uid FOR UPDATE'),dict(pid=project_id,uid=uid))
            saved=context(db.session,state,uid,bid,nid)
            result=build_report(saved['foundation_records'],saved['foundation_footprints'],options)
            raw_records={row['id']:row for row in records(db.session,project_id,uid,nid)}
            try:
                if request.content_length and request.content_length>300000:raise ValueError('Additional measurements are too large.')
                payload=request.get_json()
                if not isinstance(payload,dict):raise ValueError('Invalid additional measurements.')
                versions={str(row['id']):row['revision'] for row in payload.get('records',[])}
                for row in saved['foundation_records']:
                    if versions.get(str(row['id']))!=row['revision']:abort(409,description='Measurements changed. Reopen Generate Report before saving.')
                source_versions={str(row['id']):row['revision'] for row in payload.get('sources',[])}
                if source_versions!={str(row['id']):row['revision'] for row in saved['foundation_footprints']}:abort(409,description='Source geometry changed. Reopen Generate Report.')
                allowed={row['key']:row for row in result.get('additional',[])}
                changes=payload.get('changes',{})
                if not isinstance(changes,dict):raise ValueError('Invalid report inputs.')
                updates={}
                if payload.get('mode')=='rates':
                    rates=payload.get('rates',{})
                    if not isinstance(rates,dict):raise ValueError('Invalid report rates.')
                    allowed_rates={row['rate_key']:row for row in result['rows']}
                    if not saved['foundation_records']:raise ValueError('Save measurements first.')
                    for key,raw in rates.items():
                        if key not in allowed_rates:raise ValueError('Report materials changed. Reopen Generate Report.')
                        clean=number(raw,'Report rate',required=True)
                        row=saved['foundation_records'][0];rid=row['id']
                        data=updates.setdefault(rid,deepcopy(raw_records[rid]['data']))
                        entries=data[KEY].setdefault('report_inputs',{}).setdefault('rates',{})
                        entry=entries.setdefault(key,dict(source=allowed_rates[key].get('price_source','')))
                        entry['override']=clean
                    if changes:raise ValueError('Save report rates separately from measurements.')
                    if saved['foundation_records']:
                        row=saved['foundation_records'][0];rid=row['id']
                        data=updates.setdefault(rid,deepcopy(raw_records[rid]['data']))
                        states=deepcopy(saved['foundation_records'])
                        states[0]['data'][KEY]['report_inputs']=deepcopy(data[KEY].get('report_inputs',{}))
                        snapshot=build_report(states,saved['foundation_footprints'],options)
                        from .boq_foundation_posting import prepare_posting
                        posting=prepare_posting(db.session,project_id,uid,nid,bid,snapshot,request.args.get('component_id'),data[KEY].get('report_posting'))
                        from .boq_output_support import measurement_rows
                        snapshot['output_measurements']=measurement_rows(states,saved['foundation_footprints'])
                        snapshot_id=str(uuid.uuid4());saved_at=datetime.now(timezone.utc).isoformat()
                        posting.update(snapshot_id=snapshot_id,saved_at=saved_at)
                        data[KEY].setdefault('report_history',[]).append(dict(id=snapshot_id,saved_at=saved_at,rows=snapshot['rows'],details=snapshot['details'],grand_total=snapshot['grand_total'],amount_exact=posting['amount_exact'],component_id=posting['component_id'],output_measurements=snapshot['output_measurements'],notes=snapshot['notes'],measurement_revisions=snapshot['records'],source_revisions=snapshot.get('sources',[])))
                        data[KEY]['report_posting']=posting
                        # Supersede a previous pointer on another retained capture, never its history.
                        for other in saved['foundation_records'][1:]:
                            if other['data'][KEY].get('report_posting'):
                                prior=updates.setdefault(other['id'],deepcopy(raw_records[other['id']]['data']))[KEY]
                                prior.setdefault('superseded_report_postings',[]).append(prior.pop('report_posting'))


                elif payload.get('mode') not in (None,'measurements'):raise ValueError('Invalid report save mode.')
                for key,raw in changes.items():
                    field=allowed.get(key)
                    if not field:raise ValueError('Report requirements changed. Reopen Generate Report.')
                    if raw in (None,''):continue
                    rid=field['record_id'];row=next(r for r in saved['foundation_records'] if r['id']==rid)
                    data=updates.setdefault(rid,deepcopy(raw_records[rid]['data']));capture=data[KEY]
                    path=field['path']
                    clean=number(raw,field['label'],required=True)
                    if Decimal(clean)<=0:raise ValueError(field['label']+' must be greater than zero.')
                    if path=='brickwork_thickness':
                        unit=capture.get('unit')
                        if unit not in UNITS:raise ValueError('Save the Measurement Unit in Common Information first.')
                        with localcontext() as precision:
                            precision.prec=120
                            clean=format(Decimal(clean)*{'mm':Decimal(1),'cm':Decimal('0.1'),'m':Decimal('0.001')}[unit],'f')
                    capture[path]=clean
                for rid,data in updates.items():
                    row=next(r for r in saved['foundation_records'] if r['id']==rid)
                    write_capture(db.session,project_id,uid,nid,row,data,row['revision'])
                if payload.get('mode')=='rates':db.session.execute(text('UPDATE protrade_project_boq SET updated_at=CURRENT_TIMESTAMP WHERE id=:pid AND user_id=:uid'),dict(pid=project_id,uid=uid))
                refresh_working_costs(db.session,project_id,uid);db.session.commit()
            except (ValueError,TypeError,KeyError,IndexError) as exc:
                db.session.rollback();abort(400,description=str(exc))
            saved=context(db.session,state,uid,bid,nid)
            result=build_report(saved['foundation_records'],saved['foundation_footprints'],options)
        entry_kind=request.args.get('entry_kind')
        if entry_kind:
            if request.method!='GET':abort(400,description='Entry reports are read-only. Edit rates in the consolidated report.')
            from .boq_foundation_report import build_entry_report
            try:result=build_entry_report(saved['foundation_records'],saved['foundation_footprints'],options,entry_kind,int(request.args.get('geometry_id') or 0),request.args.get('entry_id',''))
            except (ValueError,StopIteration):abort(404)
        if request.method=='POST' and payload.get('mode')=='rates':
            from .project_boq import compute_project_state
            totals=compute_project_state(project_id,uid,session=db.session)
            result['project_total_display']=totals['project']['currency_symbol']+totals['summaries']['project_total_cost_display']
        result.update(block=state['nodes_by_id'][bid]['name'],level=state['nodes_by_id'][nid]['name'])
        return jsonify(result)


    @bp.route('/mechanic/project-boq/<int:project_id>/foundation-saved-report/<snapshot_id>',methods=['GET'],endpoint='project_boq_foundation_saved_report')
    @login_required
    def saved_report(project_id,snapshot_id):
        from flask import render_template
        uid=int(current_user.id)
        rows=db.session.execute(text("""SELECT g.data,l.name AS level_name,b.name AS block_name,p.shop_id
            FROM protrade_boq_geometry g JOIN protrade_project_boq p ON p.id=g.project_id AND p.user_id=g.user_id
            JOIN protrade_project_node l ON l.id=g.node_id AND l.project_id=p.id AND l.user_id=p.user_id
            JOIN protrade_project_node b ON b.id=l.parent_id AND b.project_id=p.id AND b.user_id=p.user_id
            WHERE p.id=:pid AND p.user_id=:uid AND l.node_type='level' AND b.node_type='block' AND g.data ? 'foundation_capture'
            AND (p.shop_id IS NULL OR EXISTS(SELECT 1 FROM mech_shops s WHERE s.id=p.shop_id AND s.user_id=:uid))"""),dict(pid=project_id,uid=uid)).mappings()
        for row in rows:
            snapshot=next((entry for entry in row['data'][KEY].get('report_history',[]) if entry.get('id')==snapshot_id),None)
            if snapshot:return render_template('program_mechanic/project_boq/foundation_saved_report.html',snapshot=snapshot,block=row['block_name'],level=row['level_name'],project_id=project_id,shop_id=row['shop_id'])
        abort(404)
