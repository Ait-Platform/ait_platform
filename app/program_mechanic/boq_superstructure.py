"""Independent footprint and structural networks; measurement-only migration-027 JSON."""
from copy import deepcopy
from decimal import Decimal
import json
import re
import uuid
from flask import abort,jsonify,request,url_for
from flask_login import login_required,current_user
from .boq_working_revisions import refresh as refresh_working_costs
from sqlalchemy import text
from app.extensions import db
from .boq_geometry import schema_ready
from .boq_foundation_capture import records as foundation_records,footprints,number,integer
from .boq_foundation_quantities import factor,value,explicit_area,decimal_quantities
from .boq_measurement_network import catalogue,endpoints

KEY='superstructure_capture'


def is_lgf(name):
    return re.sub(r'[^a-z0-9]','',str(name).casefold()) in ('lgf','lowergroundfloor','lgflowergroundfloor','lowergroundfloorlgf')


def point(raw):
    ref=str(raw or '').strip().upper()
    if not re.fullmatch(r'[A-Z][A-Z0-9]{0,7}',ref):raise ValueError('Use a point reference of up to eight alphanumeric characters, starting with a letter.')
    return ref


def refs(raw):
    if not isinstance(raw,list):raise ValueError('Enter a list of point references.')
    result=[point(item) for item in raw]
    if len(result)>500 or len(set(result))!=len(result):raise ValueError('Use up to 500 distinct point references.')
    return result


def edge(a,b):
    if a==b:raise ValueError('A segment must connect two different points.')
    return '|'.join(sorted((a,b)))


def load(session,pid,uid,lid):
    rows=[dict(row,structural_id=str(row['structural_id'])) for row in session.execute(text("SELECT id,node_id,structural_id,revision,data FROM protrade_boq_geometry WHERE project_id=:pid AND user_id=:uid AND node_id=:lid AND data ? 'superstructure_capture' ORDER BY id"),dict(pid=pid,uid=uid,lid=lid)).mappings()]
    if len(rows)>1:abort(409,description='Multiple layout capture records require review; no record was overwritten.')
    return rows[0] if rows else None


@decimal_quantities
def inheritance(session,pid,uid,lid):
    saved=foundation_records(session,pid,uid,lid);sources=footprints(session,pid,uid,lid);network=catalogue(saved)
    points={ref:dict(foundation_depth_mm=entry['depth_mm'],foundation_depth_conflict=entry['conflict']) for ref,entry in network['points'].items()}
    distances={};segments=[];columns=[];next_column=1
    def add(a,b,length,source):
        points.setdefault(a,{});points.setdefault(b,{})
        key=edge(a,b)
        if key in distances:
            prior=distances[key]
            if prior.get('length_mm')!=length:prior['length_mm']='';prior['conflict']=True
            prior.setdefault('source_observations',[]).append(dict(length_mm=length,source=source));return
        distances[key]=dict(length_mm=length,source_observations=[dict(length_mm=length,source=source)])
        segments.append(dict(id=str(uuid.uuid5(uuid.NAMESPACE_URL,str(pid)+':'+str(lid)+':LGF:'+key)),a=a,b=b))
    for record in saved:
        capture=record['data']['foundation_capture'];scale=factor(capture.get('unit'))
        def mm(raw):
            amount=value(raw)
            return format(amount*1000/scale,'f') if amount is not None and scale else ''
        for side in capture.get('sides',[]):
            pair=endpoints(side,capture)
            if pair:add(*pair,mm(side.get('horizontal_length',side.get('length',side.get('original_horizontal_length')))),dict(geometry_id=record['id'],entry_id=side.get('id')))
        for group in capture.get('columns',[]):
            columns.append(dict(id=str(uuid.uuid5(uuid.NAMESPACE_URL,str(pid)+':'+str(lid)+':LGF:column:'+str(record['id'])+':'+str(group.get('id')))),reference=group['reference'],quantity=group['count'],length_mm=mm(group.get('column_length')),width_mm=mm(group.get('column_width')),positions=['C'+str(i) for i in range(next_column,next_column+int(group['count']))],foundation_column_height_mm=mm(group.get('column_height')),source_geometry_id=record['id'],source_group_id=group.get('id')))
            next_column+=int(group['count'])
    # Older Level footprint segments supply missing distances, never replace captured corrections.
    source_options={}
    from .boq_foundation_capture import reference_points
    for source in sources:
        footprint=source['data'].get('footprint',{})
        for segment in footprint.get('segments',[]):
            pair=reference_points(segment.get('reference',''),footprint.get('labels',''))
            if pair:
                source_options.setdefault(edge(*pair),[]).append((pair,value(segment.get('length_mm'),True),dict(geometry_id=source['id'],entry_id=segment.get('id'))))
    for key,options in source_options.items():
        existing=distances.get(key)
        if existing and (existing.get('length_mm') or existing.get('conflict')):continue
        values={entry[1] for entry in options if entry[1] is not None}
        if not existing:add(*options[0][0],format(next(iter(values)),'f') if len(values)==1 else '',options[0][2])
        elif len(values)==1:existing['length_mm']=format(next(iter(values)),'f')
        if len(values)>1:distances[key]['conflict']=True
    from .boq_measurement_engine import footprint_references
    declared=set()
    labels=[source['data'].get('footprint',{}).get('labels','') for source in sources]
    if not any(labels):labels=[row['data']['foundation_capture'].get('footprint','') for row in saved]
    for label in labels:
        if not label:continue
        try:declared.add(tuple(footprint_references(label)[0]))
        except ValueError:continue
    area=explicit_area(saved[0]['data']['foundation_capture'],sources) if saved else explicit_area({},sources)
    versions=[dict(id=row['id'],revision=row['revision']) for row in saved+sources]
    return dict(points=points,segments=segments,distances=distances,point_sequence=list(next(iter(declared))) if len(declared)==1 else [],point_sequence_conflict=len(declared)>1,columns=columns,slab_area_m2=format(area,'f') if area is not None else '',source_versions=versions,structural_points={ref:{} for group in columns for ref in group['positions']},structural_distances={},beams=[],slab_thickness_mm='170',floor_height_mm='')


def normalise(capture):
    """Keep structural identities separate even for pre-existing Stage 1 copies."""
    capture.setdefault('structural_points',{})
    capture.setdefault('structural_distances',{})
    for group in capture.get('columns',[]):
        for ref in group.get('positions',[]):
            capture['structural_points'].setdefault(ref,dict(footprint_point=ref if ref in capture.get('points',{}) else ''))
    for beam in capture.get('beams',[]):
        if 'pairs' not in beam:beam['pairs']=[dict(a=beam['a'],b=beam['b'])] if beam.get('a') and beam.get('b') else []
        for pair in beam['pairs']:
            key=edge(pair['a'],pair['b'])
            if key not in capture['structural_distances']:
                capture['structural_distances'][key]=deepcopy(capture.get('distances',{}).get(key,{}))
    return capture


def source_options(session,pid,uid,lid):
    # Explicit owned same-Block sources: no name/order guesses about the preceding floor.
    levels=session.execute(text("""SELECT other.id,other.name FROM protrade_project_node target
        JOIN protrade_project_node other ON other.parent_id=target.parent_id
        AND other.project_id=target.project_id AND other.user_id=target.user_id
        WHERE target.id=:lid AND target.project_id=:pid AND target.user_id=:uid
        AND target.node_type='level' AND other.node_type='level' ORDER BY other.id"""),
        dict(lid=lid,pid=pid,uid=uid)).mappings()
    from .boq_level_heights import structure_names
    central=structure_names(session,pid,uid)
    levels=sorted((level for level in levels if not central.get(level['id'],{}).get('inactive_structure')),key=lambda level:(central.get(level['id'],{}).get('construction_level',10000),level['id']))
    options=[]
    for level in levels:
        saved=load(session,pid,uid,level['id']) if level['id']!=lid else None
        if saved:
            seed=normalise(deepcopy(saved['data'][KEY]))
            seed.pop('foundation_snapshot',None)
            seed.pop('source_snapshot',None)
            seed['source_versions']=[dict(id=saved['id'],revision=saved['revision'])]
            options.append(dict(id=str(level['id']),name=central.get(level['id'],{}).get('name',level['name'])+' - saved layout',seed=seed))
        elif foundation_records(session,pid,uid,level['id']) or footprints(session,pid,uid,level['id']):
            seed=normalise(inheritance(session,pid,uid,level['id']))
            options.append(dict(id=str(level['id']),name=central.get(level['id'],{}).get('name',level['name'])+' - foundation measurements',seed=seed))
    from .boq_level_heights import applicable
    vertical=applicable(session,pid,uid,lid)
    if vertical and vertical.get('layout_snapshot'):
        seed=normalise(deepcopy(vertical['layout_snapshot']))
        seed.update(floor_height_mm=vertical.get('floor_height_mm',''),slab_thickness_mm=vertical.get('slab_thickness_mm',''))
        seed.setdefault('slab_area_m2','')
        seed['source_versions']=[dict(level_height_node_id=lid,revision=vertical['revision'])]
        source_id=str(vertical['layout_source_node_id'])
        options=[dict(id=source_id,name='Level Heights / inherited measurement snapshot',seed=seed,shared_height_source=True)]+[option for option in options if option['id']!=source_id]
    return options


def merge_foundation_columns(capture,seed):
    """Import each owned source group once, retaining saved measurements and identities."""
    archived={(row.get('source_geometry_id'),row.get('source_group_id')) for row in capture.get('retired_columns',[])}
    for source in seed['columns']:
        identity=(source['source_geometry_id'],source['source_group_id'])
        matches=[row for row in capture.get('columns',[]) if (row.get('source_geometry_id'),row.get('source_group_id'))==identity]
        if len(matches)>1:raise ValueError('Duplicate source column groups require review; no groups were merged.')
        if matches:
            group=matches[0]
            if not group.get('positions'):
                group['positions']=generated_references(capture,int(group['quantity']),editing_id=group['id'])
                for ref in group['positions']:capture.setdefault('structural_points',{}).setdefault(ref,{})
            continue
        if identity in archived:continue
        labels=[row for row in capture.get('columns',[]) if row['reference'].casefold()==source['reference'].casefold()]
        if labels:
            if len(labels)!=1 or labels[0].get('source_group_id') or any(value(labels[0].get(key))!=value(source.get(key)) for key in ('quantity','length_mm','width_mm')):
                raise ValueError('An existing column group conflicts with foundation group '+source['reference']+'. Review it before importing.')
            # Recognise an earlier identical manual copy without recapturing or duplicating it.
            labels[0].update(source_geometry_id=source['source_geometry_id'],source_group_id=source['source_group_id'])
            if not labels[0].get('positions'):
                labels[0]['positions']=generated_references(capture,int(labels[0]['quantity']),editing_id=labels[0]['id'])
                for ref in labels[0]['positions']:capture.setdefault('structural_points',{}).setdefault(ref,{})
            continue
        item=deepcopy(source)
        item['positions']=generated_references(capture,int(item['quantity']))
        if len(item['positions'])+sum(len(row.get('positions',[])) for row in capture.get('columns',[]))>500:raise ValueError('Use up to 500 structural column references.')
        capture.setdefault('columns',[]).append(item)
        for ref in item['positions']:capture.setdefault('structural_points',{}).setdefault(ref,{})
    return capture


def workspace_role(capture):
    return capture.get('_workspace_role',capture.get('network_role','floor'))


def resolve_workspace_role(capture,component,local=None):
    """Navigation context outranks the legacy Stage 1 floor-mode default."""
    from .project_boq_catalog import component_catalogue_category
    requested=request.values.get('layout_scope','')
    if requested not in ('','foundation','floor'):abort(400,description='Select Foundation or Floor layout.')
    if requested:return requested
    if component and component_catalogue_category(component.get('name',''),component.get('component_category'))=='foundation':
        return 'foundation'
    return capture.get('network_role') or ('foundation' if local and local.get('columns') else 'floor')


def footprint_sequence(capture,source=None):
    """Follow the saved boundary from its first segment; never sort point labels."""
    segments=capture.get('segments',[])
    declared=capture.get('point_sequence') or capture.get('footprint_alignment',{}).get('point_sequence')
    if not declared and source and source.get('point_sequence_conflict'):raise ValueError('Conflicting saved footprint sequences require review in Footprint & Heights.')
    if not declared and source and source.get('point_sequence'):
        proposal=source['point_sequence']
        active={edge(row['a'],row['b']) for row in segments}
        if all(edge(ref,proposal[(index+1)%len(proposal)]) in active for index,ref in enumerate(proposal)):declared=proposal
    if declared:
        names=refs(declared)
        if len(names)<3:raise ValueError('Use at least three saved boundary points.')
        result=[]
        for index,ref in enumerate(names):
            nxt=names[(index+1)%len(names)];key=edge(ref,nxt)
            matches=[row for row in segments if edge(row['a'],row['b'])==key]
            if len(matches)>1:raise ValueError('Duplicate saved footprint segments require review.')
            result.append(dict(point=ref,next_point=nxt,segment_id=matches[0]['id'] if matches else None,segment_key=key,
                length_mm=capture.get('distances',{}).get(key,{}).get('length_mm','') if matches else ''))
        return result
    if capture.get('point_sequence_conflict'):raise ValueError('Conflicting saved footprint sequences require review in Footprint & Heights.')
    if not segments:return []
    adjacency={}
    for row in segments:
        for ref in (row['a'],row['b']):adjacency.setdefault(ref,[]).append(row)
    if any(len(rows)>2 for rows in adjacency.values()):raise ValueError('The saved footprint branches. Define its boundary sequence in Footprint & Heights first.')
    start=segments[0]['a'];current=start;used=set();result=[]
    while True:
        candidates=[row for row in adjacency.get(current,[]) if row['id'] not in used]
        if not candidates:break
        row=segments[0] if not used else candidates[0]
        if current not in (row['a'],row['b']):raise ValueError('The footprint sequence is not continuous.')
        nxt=row['b'] if current==row['a'] else row['a']
        result.append(dict(point=current,next_point=nxt,segment_id=row['id'],segment_key=edge(current,nxt),
            length_mm=capture.get('distances',{}).get(edge(current,nxt),{}).get('length_mm','')))
        used.add(row['id']);current=nxt
        if current==start:break
    if len(used)!=len(segments):raise ValueError('The saved footprint has disconnected segments. Review its boundary sequence first.')
    if current!=start:
        result.append(dict(point=current,next_point=start,segment_id=None,segment_key=edge(current,start),length_mm=''))
    if len(result)<3:raise ValueError('Use at least three saved boundary points for a footprint alignment.')
    return result


def save_additional_connections(capture,submitted,previous,perimeter,alignment_id,assignments):
    if not isinstance(submitted,list) or len(submitted)>500:raise ValueError('Use up to 500 additional column connections.')
    columns={ref for group in capture.get('columns',[]) for ref in group.get('positions',[])}
    known={row['id']:row for row in previous.get('additional_connections',[])}
    segments={row['id']:row for row in capture.get('segments',[])}
    occupied={edge(pair['a'],pair['b']) for pair in perimeter}
    legacy={edge(pair['a'],pair['b']) for beam in capture.get('beams',[]) for pair in beam['pairs']}
    accounted={ref for beam in capture.get('beams',[]) for pair in beam['pairs'] for ref in (pair['a'],pair['b'])}
    accounted.update(ref for ref in assignments.values() if ref)
    result=[];ids=set();from_columns=set()
    for row in submitted:
        if not isinstance(row,dict):raise ValueError('Invalid additional connection.')
        key=str(uuid.UUID(str(row.get('id'))))
        if key in ids:raise ValueError('Use each additional connection once.')
        ids.add(key);a=point(row.get('a'));b=point(row.get('b'));pair=edge(a,b);old=known.get(key)
        if a not in columns or b not in columns:raise ValueError('Select registered From and To columns.')
        if a in from_columns or (a in accounted and (not old or old['a']!=a)):
            raise ValueError('From Column must be a remaining unassigned column. Use accounted columns as To Column.')
        if pair in occupied or (pair in legacy and (not old or edge(old['a'],old['b'])!=pair)):
            raise ValueError('This column connection or its reverse already exists.')
        occupied.add(pair);from_columns.add(a);accounted.update((a,b))
        sid=str(row.get('reference_segment_id') or '')
        if sid:
            segment=segments.get(sid)
            if not segment:raise ValueError('The reference segment is no longer available. Select another segment or capture a manual length.')
            inherited=positive(capture.get('distances',{}).get(edge(segment['a'],segment['b']),{}).get('length_mm'),'Reference segment length')
            manual='';label=segment['a']+'-'+segment['b']
        else:inherited='';manual=positive(row.get('manual_length_mm'),'Manual connection length');label=''
        item=deepcopy(old or {})
        same=old and (old['a'],old['b'],old.get('reference_segment_id',''),old.get('manual_length_mm',''))==(a,b,sid,manual)
        actual=old.get('actual_length_mm','') if same else ''
        item.update(id=key,a=a,b=b,reference_segment_id=sid,reference_segment=label,inherited_length_mm=inherited,
            manual_length_mm=manual,actual_length_mm=actual,length_mm=actual or inherited or manual)
        item.pop('reference_unavailable',None)
        if old and {k:v for k,v in item.items() if k!='history'}!={k:v for k,v in old.items() if k!='history'}:
            item.setdefault('history',[]).append(deepcopy({k:v for k,v in old.items() if k!='history'}))
        prior=capture.setdefault('structural_distances',{}).setdefault(pair,{})
        if prior.get('length_mm')!=item['length_mm']:
            prior.setdefault('history',[]).append(deepcopy({k:v for k,v in prior.items() if k!='history'}))
        prior.update(length_mm=item['length_mm'],inherited_length_mm=inherited,actual_length_mm=actual,
            manual_length_mm=manual,reference_segment_id=sid,additional_connection_id=key,footprint_alignment_id=alignment_id)
        result.append(item)
    return result


def footprint_columns(capture):
    alignment=capture.get('footprint_alignment',{})
    return set(alignment.get('assignments',{}).values())|{ref for row in alignment.get('additional_connections',[]) for ref in (row['a'],row['b'])}


def save_footprint_alignment(capture,payload,source=None):
    if workspace_role(capture)!='foundation':raise ValueError('Use Foundation layout for footprint alignment.')
    rows=footprint_sequence(capture,source)
    if not rows:raise ValueError('Save the footprint sequence in Footprint & Heights first.')
    if payload.get('point_sequence')!=[row['point'] for row in rows]:raise ValueError('The footprint sequence changed. Reopen Beam Alignment.')
    assignments=payload.get('assignments',{});overrides=payload.get('actual_lengths',{})
    if not isinstance(assignments,dict) or set(assignments)!={row['point'] for row in rows}:raise ValueError('Assign only saved footprint points.')
    if not isinstance(overrides,dict) or set(overrides)-{row['segment_key'] for row in rows}:raise ValueError('Enter actual lengths only for the saved footprint segments.')
    columns={ref for group in capture.get('columns',[]) for ref in group.get('positions',[])}
    assigned={ref:point(raw) if raw else '' for ref,raw in assignments.items()}
    selected=[ref for ref in assigned.values() if ref]
    if len(selected)!=len(set(selected)) or set(selected)-columns:raise ValueError('Use each registered column at most once on this footprint. Points may have no column.')
    previous=capture.get('footprint_alignment',{})
    alignment_id=previous.get('id') or str(uuid.uuid4())
    links=capture.setdefault('structural_points',{})
    for ref,metadata in links.items():
        if metadata.get('alignment_id')==alignment_id and metadata.get('footprint_point') in assigned:
            if assigned[metadata['footprint_point']]!=ref:
                metadata.setdefault('history',[]).append(dict(footprint_point=metadata.get('footprint_point','')))
                metadata['footprint_point']='';metadata.pop('alignment_id',None)
    for footprint,ref in assigned.items():
        if not ref:continue
        metadata=links.setdefault(ref,{})
        if metadata.get('footprint_point')!=footprint:metadata.setdefault('history',[]).append(dict(footprint_point=metadata.get('footprint_point','')))
        metadata.update(footprint_point=footprint,alignment_id=alignment_id)
    spans=[];connections=[]
    for row in rows:
        actual=positive(overrides.get(row['segment_key']),'Actual structural length',required=False)
        a=assigned[row['point']];b=assigned[row['next_point']]
        span=dict(row,actual_length_mm=actual,column_a=a,column_b=b)
        spans.append(span)
        if not a or not b:continue  # An unassigned footprint point is valid.
        measured=actual or row['length_mm']
        if not measured:raise ValueError('This footprint segment has no inherited length. Enter its actual structural length or leave its columns unassigned.')
        measured=positive(measured,'Structural length')
        pair=edge(a,b);prior=capture.setdefault('structural_distances',{}).setdefault(pair,{})
        if prior.get('length_mm')!=measured:
            prior.setdefault('history',[]).append(deepcopy({key:value for key,value in prior.items() if key!='history'}))
        prior.update(length_mm=measured,actual_length_mm=actual,inherited_length_mm=row['length_mm'],
            footprint_alignment_id=alignment_id,source_segment_id=row['segment_id'])
        connections.append(dict(a=a,b=b,segment_key=row['segment_key']))
    additional=save_additional_connections(capture,payload.get('additional_connections',previous.get('additional_connections',[])),previous,connections,alignment_id,assigned)
    connections.extend(dict(a=row['a'],b=row['b'],additional_connection_id=row['id']) for row in additional)
    result=dict(id=alignment_id,point_sequence=[row['point'] for row in rows],assignments=assigned,spans=spans,connections=connections,additional_connections=additional)
    result['history']=deepcopy(previous.get('history',[]))
    if previous:result['history'].append(deepcopy({key:value for key,value in previous.items() if key!='history'}))
    capture['footprint_alignment']=result


def context(session,state,uid,lid,component=None):
    node=state['nodes_by_id'].get(lid)
    if not node or node['node_type']!='level':abort(404)
    ready=schema_ready(session)
    record=load(session,state['project']['id'],uid,lid) if ready else None
    if record:normalise(record['data'][KEY])
    options=source_options(session,state['project']['id'],uid,lid) if ready and record is None else []
    local=normalise(inheritance(session,state['project']['id'],uid,lid)) if ready else None
    role=resolve_workspace_role(record['data'][KEY] if record else {},component,local)
    preview=deepcopy(record['data'][KEY]) if record else deepcopy(local)
    column_error=''
    if role=='foundation' and preview:
        try:merge_foundation_columns(preview,local)
        except ValueError as exc:column_error=str(exc)
    boundary=[];boundary_error=''
    if preview:
        try:boundary=footprint_sequence(preview,local)
        except ValueError as exc:boundary_error=str(exc)
    from .boq_level_heights import applicable,column_clearances
    vertical=applicable(session,state['project']['id'],uid,lid) if ready else None
    return dict(superstructure_clearances=column_clearances(session,state['project']['id'],uid,lid,preview or {}) if ready else {},superstructure_heights=vertical,superstructure_ready=ready,superstructure_record=record,superstructure_seed=options,superstructure_level=node,
        superstructure_foundation=dict(role=role,entry_view=request.args.get('structural_view','') if request.args.get('structural_view','') in ('common','columns','beam','connections','register') else '',parent_menu='measurement' if request.values.get('parent_menu')=='measurement' else 'footprint',columns=preview.get('columns',[]) if preview else [],source_versions=local['source_versions'] if local else [],error=column_error,distances=preview.get('distances',{}) if preview else {},structural_points=preview.get('structural_points',{}) if preview else {},boundary=boundary,boundary_error=boundary_error,reference_segments=[dict(id=row['id'],reference=row['a']+'-'+row['b'],length_mm=preview.get('distances',{}).get(edge(row['a'],row['b']),{}).get('length_mm','')) for row in preview.get('segments',[])] if preview else []))


def positive(raw,label,required=True):
    clean=number(raw,label,required=required)
    if clean!='' and Decimal(clean)<=0:raise ValueError(label+' must be greater than zero.')
    return clean


def validate_layout(capture,payload):
    supplied=payload.get('points',[])
    if not isinstance(supplied,list):raise ValueError('Enter the footprint points.')
    names=refs(supplied);old=capture.get('points',{})
    segments=payload.get('segments',[])
    if not isinstance(segments,list) or len(segments)>500:raise ValueError('Use up to 500 footprint segments.')
    active=[];seen=set();seen_ids=set();known={row['id']:row for row in capture.get('segments',[])}
    for row in segments:
        if not isinstance(row,dict):raise ValueError('Invalid footprint segment.')
        a=point(row.get('a'));b=point(row.get('b'));key=edge(a,b)
        if a not in names or b not in names:raise ValueError('Every footprint segment must use registered points.')
        if key in seen:raise ValueError('Duplicate or reversed footprint segment '+a+'-'+b+'.')
        seen.add(key);sid=str(uuid.UUID(str(row.get('id'))))
        if sid in seen_ids:raise ValueError('Use distinct permanent segment identities.')
        seen_ids.add(sid);item=deepcopy(known.get(sid,{}))
        if sid in known and (item.get('a'),item.get('b'))!=(a,b):item.setdefault('history',[]).append(dict(a=item.get('a'),b=item.get('b')))
        item.update(id=sid,a=a,b=b)
        active.append(item)
        prior=capture.setdefault('distances',{}).setdefault(key,{})
        length=positive(row.get('length_mm'),a+'-'+b+' horizontal length',required=False)
        if prior.get('length_mm')!=length:prior.setdefault('history',[]).append(dict(length_mm=prior.get('length_mm','')))
        prior['length_mm']=length;prior.pop('conflict',None)
    used={entry['footprint_point'] for entry in capture.get('structural_points',{}).values() if entry.get('footprint_point')}
    if used-set(names):raise ValueError('A column or beam depends on a removed point. Amend that entry first.')
    capture.setdefault('retired_points',{}).update({ref:row for ref,row in old.items() if ref not in names})
    capture['points']={ref:deepcopy(old.get(ref,{})) for ref in names}
    capture.setdefault('retired_segments',[]).extend(deepcopy(row) for sid,row in known.items() if sid not in {entry['id'] for entry in active})
    capture['segments']=active
    capture['point_sequence']=[ref for ref in names if any(ref in (row['a'],row['b']) for row in active)]
    capture.pop('point_sequence_conflict',None)
    if workspace_role(capture)=='foundation':return
    if capture.get('floor_height_mm'):capture.setdefault('common_history',[]).append({key:deepcopy(capture.get(key)) for key in ('floor_height_mm','slab_thickness_mm','slab_area_m2')})
    capture['slab_area_m2']=positive(payload.get('slab_area_m2'),'Slab area in m2',required=False)
    capture['floor_height_mm']=positive(payload.get('floor_height_mm'),'Floor-to-floor height')
    capture['slab_thickness_mm']=positive(payload.get('slab_thickness_mm'),'Suspended slab thickness')
    if Decimal(capture['floor_height_mm'])<=Decimal(capture['slab_thickness_mm']):raise ValueError('Floor-to-floor height must exceed slab thickness.')


def generated_references(capture,quantity,current=(),editing_id=None):
    """Keep saved references; append beyond the largest active C number."""
    result=list(current[:quantity])
    used={ref for group in capture.get('columns',[]) if group['id']!=editing_id for ref in group.get('positions',[])}
    used.update(current)
    next_number=max((int(ref[1:]) for ref in used if re.fullmatch(r'C[1-9][0-9]*',ref)),default=0)+1
    while len(result)<quantity:
        ref='C'+str(next_number);next_number+=1
        if ref not in used:result.append(ref);used.add(ref)
    return result


def rename_column_references(capture,old,new):
    """References are editable labels; move their beam/measurement associations atomically."""
    mapping=dict(zip(old,new))
    removed=set(old[len(new):])
    if removed&footprint_columns(capture):
        raise ValueError('Unassign footprint columns before reducing their quantity.')
    if any(ref in removed for beam in capture.get('beams',[]) for pair in beam['pairs'] for ref in (pair['a'],pair['b'])):
        raise ValueError('A beam uses a column being removed. Amend that beam before reducing the quantity.')
    if all(a==b for a,b in mapping.items()) and not removed:return
    points=capture.setdefault('structural_points',{})
    prior={ref:deepcopy(points.get(ref,{})) for ref in old}
    for ref in old:points.pop(ref,None)
    for ref in removed:capture.setdefault('retired_structural_points',{})[ref]=prior[ref]
    for ref,target in mapping.items():
        item=prior[ref]
        if ref!=target:item.setdefault('reference_history',[]).append(ref)
        points[target]=item
    distances={}
    for key,value in capture.get('structural_distances',{}).items():
        a,b=key.split('|')
        if a in removed or b in removed:
            capture.setdefault('retired_structural_distances',[]).append(dict(pair=key,data=deepcopy(value)))
            continue
        target=edge(mapping.get(a,a),mapping.get(b,b))
        if target in distances:raise ValueError('These column references would merge existing measured connections.')
        distances[target]=value
    capture['structural_distances']=distances
    alignment=capture.get('footprint_alignment')
    if alignment:
        alignment.setdefault('history',[]).append(deepcopy({key:value for key,value in alignment.items() if key!='history'}))
        alignment['assignments']={ref:mapping.get(column,column) for ref,column in alignment['assignments'].items()}
        for span in alignment.get('spans',[]):
            for key in ('column_a','column_b'):span[key]=mapping.get(span.get(key),span.get(key))
        for pair in alignment.get('additional_connections',[])+alignment.get('connections',[]):
            pair['a']=mapping.get(pair['a'],pair['a']);pair['b']=mapping.get(pair['b'],pair['b'])
    for beam in capture.get('beams',[]):
        if not any(ref in mapping and mapping[ref]!=ref for pair in beam['pairs'] for ref in (pair['a'],pair['b'])):continue
        beam.setdefault('history',[]).append(deepcopy({key:value for key,value in beam.items() if key!='history'}))
        for pair in beam['pairs']:
            pair['a']=mapping.get(pair['a'],pair['a']);pair['b']=mapping.get(pair['b'],pair['b'])
        beam['a']=beam['pairs'][0]['a'];beam['b']=beam['pairs'][0]['b']


def save_column(capture,payload,allow_incomplete=False):
    row=payload.get('entry',{})
    if not isinstance(row,dict):raise ValueError('Invalid measurement entry.')
    key=str(uuid.UUID(str(row.get('id'))));editing=payload.get('editing_id')
    existing=next((entry for entry in capture.get('columns',[]) if entry['id']==key),None)
    if bool(editing)!=bool(existing) or editing and editing!=key:raise ValueError('Use Edit for a saved column group.')
    if existing is None and workspace_role(capture)=='foundation':raise ValueError('Retrieve the existing foundation groups through Column References; do not recapture a group.')
    if existing is None and len(capture.get('columns',[]))>=500:raise ValueError('Use up to 500 column groups.')
    if existing and existing.get('source_group_id') and workspace_role(capture)=='foundation':
        # Reference assignment must never recapture or amend the original grouped measurements.
        row=dict(row,quantity=existing['quantity'],length_mm=existing.get('length_mm',''),width_mm=existing.get('width_mm',''),height_override_mm=existing.get('height_override_mm',''))
    quantity=integer(row.get('quantity'),'Column quantity',maximum=500,minimum=1)
    positions=refs(row.get('positions',[]))
    if not positions:positions=generated_references(capture,quantity,(existing or {}).get('positions',[]),key)
    if len(positions)!=quantity:raise ValueError('Use one unique column reference per column.')
    other={ref for group in capture.get('columns',[]) if group['id']!=key for ref in group.get('positions',[])}
    if other&set(positions):raise ValueError('A column position is already assigned to another group.')
    label=str(row.get('reference','')).strip()
    if not label or len(label)>80:raise ValueError('Enter a group reference of up to 80 characters.')
    if any(group['id']!=key and group['reference'].casefold()==label.casefold() for group in capture.get('columns',[])):raise ValueError('This column group reference already exists.')
    rename_column_references(capture,(existing or {}).get('positions',[]),positions)
    required=not allow_incomplete and not (existing and existing.get('source_group_id') and workspace_role(capture)=='foundation')
    entry=deepcopy(existing or {});entry.update(id=key,reference=label,quantity=quantity,positions=positions,length_mm=positive(row.get('length_mm'),'Column length',required=required),width_mm=positive(row.get('width_mm'),'Column width',required=required))
    if existing:entry.setdefault('history',[]).append({key:deepcopy(existing.get(key)) for key in ('reference','quantity','positions','length_mm','width_mm','height_override_mm')})
    capture['columns']=[group for group in capture.get('columns',[]) if group['id']!=key]+[entry]
    if len(other|set(positions))>500:raise ValueError('Use up to 500 distinct structural column references.')
    for ref in positions:capture.setdefault('structural_points',{}).setdefault(ref,{})


def save_beam(capture,payload,allow_incomplete=False):
    row=payload.get('entry',{})
    if not isinstance(row,dict):raise ValueError('Invalid measurement entry.')
    key=str(uuid.UUID(str(row.get('id'))));editing=payload.get('editing_id')
    existing=next((entry for entry in capture.get('beams',[]) if entry['id']==key),None)
    if bool(editing)!=bool(existing) or editing and editing!=key:raise ValueError('Use Edit for a saved beam.')
    if existing is None and len(capture.get('beams',[]))>=500:raise ValueError('Use up to 500 beams.')
    positions={ref for group in capture.get('columns',[]) for ref in group.get('positions',[])}
    pairs=row.get('pairs') or [dict(a=row.get('a'),b=row.get('b'))]
    if not isinstance(pairs,list) or not 1<=len(pairs)<=500:raise ValueError('Enter up to 500 beam connections.')
    clean=[];seen=set()
    occupied={edge(pair['a'],pair['b']) for beam in capture.get('beams',[]) if beam['id']!=key for pair in beam['pairs']}
    if workspace_role(capture)=='foundation':
        existing_pairs={edge(pair['a'],pair['b']) for pair in existing['pairs']} if existing else set()
        occupied|={edge(pair['a'],pair['b']) for pair in capture.get('footprint_alignment',{}).get('connections',[])}-existing_pairs
    for pair in pairs:
        if not isinstance(pair,dict):raise ValueError('Invalid beam connection.')
        a=point(pair.get('a'));b=point(pair.get('b'));connection=edge(a,b)
        if a not in positions or b not in positions:raise ValueError('Beams must connect existing structural column references.')
        if connection in seen or connection in occupied:raise ValueError('This beam run or its reverse already exists.')
        seen.add(connection);clean.append(dict(a=a,b=b))
    if workspace_role(capture)=='foundation':
        paired=[ref for pair in clean for ref in (pair['a'],pair['b'])]
        if len(set(paired))!=len(paired):raise ValueError('Use each column once within the current additional alignment group.')
    length=positive(row.get('length_mm'),'Common centre-to-centre beam length',required=False)
    common_lengths=set()
    for pair in clean:
        connection=edge(pair['a'],pair['b'])
        prior=capture.setdefault('structural_distances',{}).setdefault(connection,{})
        links=capture.get('structural_points',{})
        a=links.get(pair['a'],{}).get('footprint_point');b=links.get(pair['b'],{}).get('footprint_point')
        known=capture.get('distances',{}).get(edge(a,b),{}).get('length_mm') if a and b and a!=b else None
        offset=prior.get('actual_length_mm')
        referenced=prior.get('additional_connection_id')
        measured=length or offset or (prior.get('length_mm') if referenced else None) or known or prior.get('length_mm')
        measured=positive(measured,'Beam centre-to-centre length',required=not allow_incomplete)
        if measured:common_lengths.add(Decimal(measured))
        if length and known and not offset and not referenced and Decimal(length)!=Decimal(known):
            raise ValueError('Amend the linked footprint length first, or unlink the column point.')
        if prior.get('length_mm')!=measured:prior.setdefault('history',[]).append(dict(length_mm=prior.get('length_mm','')))
        prior['length_mm']=measured
        if offset or (referenced and length):
            prior['actual_length_mm']=measured
            alignment=capture.get('footprint_alignment',{})
            if alignment.get('id')==prior.get('footprint_alignment_id'):
                changed=[span for span in alignment.get('spans',[]) if span.get('column_a') and span.get('column_b') and edge(span['column_a'],span['column_b'])==connection and span.get('actual_length_mm')!=measured]
                if changed:
                    alignment.setdefault('history',[]).append(deepcopy({key:value for key,value in alignment.items() if key!='history'}))
                    for span in changed:span['actual_length_mm']=measured
                for connection_row in alignment.get('additional_connections',[]):
                    if connection_row['id']==referenced and connection_row.get('actual_length_mm')!=measured:
                        alignment.setdefault('history',[]).append(deepcopy({key:value for key,value in alignment.items() if key!='history'}))
                        connection_row.update(actual_length_mm=measured,length_mm=measured)
        prior.pop('conflict',None)
    if len(common_lengths)>1:raise ValueError('Grouped transverse beams require one common centre-to-centre length. Enter separate runs for different lengths.')
    entry=deepcopy(existing or {})
    if existing:entry.setdefault('history',[]).append(deepcopy({k:v for k,v in existing.items() if k!='history'}))
    required=workspace_role(capture)!='foundation'
    entry.update(id=key,a=clean[0]['a'],b=clean[0]['b'],pairs=clean)
    if required:entry.update(width_mm=positive(row.get('width_mm'),'Beam width',required=not allow_incomplete),depth_mm=positive(row.get('depth_mm'),'Beam depth',required=not allow_incomplete))
    capture['beams']=[beam for beam in capture.get('beams',[]) if beam['id']!=key]+[entry]


def refresh_linked_lengths(capture):
    """Reuse explicitly linked exact lengths; never infer spacing along a run."""
    links=capture.get('structural_points',{})
    alignment=capture.get('footprint_alignment')
    if alignment:
        snapshot=deepcopy({key:value for key,value in alignment.items() if key!='history'})
        changed=False
        for span in alignment.get('spans',[]):
            active=next((row for row in capture.get('segments',[]) if edge(row['a'],row['b'])==span['segment_key']),None)
            length=capture.get('distances',{}).get(span['segment_key'],{}).get('length_mm','') if active else ''
            if span.get('length_mm')!=length:changed=True;span['length_mm']=length
            source_id=active['id'] if active else None
            if span.get('segment_id')!=source_id:changed=True;span['segment_id']=source_id
            a=span.get('column_a');b=span.get('column_b')
            if not a or not b:continue
            prior=capture.setdefault('structural_distances',{}).setdefault(edge(a,b),{})
            actual=span.get('actual_length_mm','');measured=actual or length
            if measured and prior.get('length_mm')!=measured:
                prior.setdefault('history',[]).append(deepcopy({key:value for key,value in prior.items() if key!='history'}))
                prior['length_mm']=measured
            prior.update(inherited_length_mm=length,actual_length_mm=actual)
        for row in alignment.get('additional_connections',[]):
            sid=row.get('reference_segment_id')
            segment=next((item for item in capture.get('segments',[]) if item['id']==sid),None) if sid else None
            inherited=capture.get('distances',{}).get(edge(segment['a'],segment['b']),{}).get('length_mm','') if segment else ''
            if sid and not inherited:
                if not row.get('reference_unavailable'):changed=True;row['reference_unavailable']=True
                continue
            old=deepcopy(row);row.pop('reference_unavailable',None)
            row['inherited_length_mm']=inherited
            if segment:row['reference_segment']=segment['a']+'-'+segment['b']
            row['length_mm']=row.get('actual_length_mm') or inherited or row.get('manual_length_mm','')
            if old!=row:
                changed=True;row.setdefault('history',[]).append({key:value for key,value in old.items() if key!='history'})
            prior=capture.setdefault('structural_distances',{}).setdefault(edge(row['a'],row['b']),{})
            if prior.get('length_mm')!=row['length_mm']:
                prior.setdefault('history',[]).append(deepcopy({key:value for key,value in prior.items() if key!='history'}))
            prior.update(length_mm=row['length_mm'],inherited_length_mm=inherited,actual_length_mm=row.get('actual_length_mm',''),
                reference_segment_id=sid,additional_connection_id=row['id'],footprint_alignment_id=alignment['id'])
        if changed:alignment.setdefault('history',[]).append(snapshot)
    for beam in capture.get('beams',[]):
        lengths=set()
        for pair in beam['pairs']:
            a=links.get(pair['a'],{}).get('footprint_point')
            b=links.get(pair['b'],{}).get('footprint_point')
            known=capture.get('distances',{}).get(edge(a,b),{}) if a and b and a!=b else {}
            prior=capture.setdefault('structural_distances',{}).setdefault(edge(pair['a'],pair['b']),{})
            if known.get('length_mm') and not prior.get('actual_length_mm') and not prior.get('additional_connection_id'):
                measured=known['length_mm']
                if prior.get('length_mm')!=measured:
                    prior.setdefault('history',[]).append(dict(length_mm=prior.get('length_mm','')))
                    prior['length_mm']=measured
            measured=prior.get('length_mm')
            if measured:lengths.add(Decimal(measured))
        if len(lengths)>1 and workspace_role(capture)=='foundation':
            raise ValueError('Linked lengths differ within a transverse beam group. Amend or separate that group before changing its linked measurements.')


def register_routes(bp):
    @bp.route('/mechanic/project-boq/<int:project_id>/lgf-superstructure/save',methods=['POST'],endpoint='project_boq_superstructure_save')
    @login_required
    def save(project_id):
        uid=int(current_user.id)
        project=db.session.execute(text('SELECT p.id,p.shop_id FROM protrade_project_boq p WHERE p.id=:pid AND p.user_id=:uid AND (p.shop_id IS NULL OR EXISTS(SELECT 1 FROM mech_shops s WHERE s.id=p.shop_id AND s.user_id=:uid)) FOR UPDATE'),dict(pid=project_id,uid=uid)).mappings().first()
        if not project:abort(404)
        if not schema_ready(db.session):abort(409,description='Existing measurement storage is unavailable; no migration has been run.')
        try:
            lid=int(request.form.get('node_id') or 0);bid=int(request.form.get('block_id') or 0);cid=int(request.form.get('component_id') or 0);aid=int(request.form.get('activity_id') or 0)
            owned=db.session.execute(text("""SELECT l.name AS level_name,c.name,c.component_category FROM protrade_project_node l JOIN protrade_project_node b ON b.id=l.parent_id AND b.project_id=l.project_id AND b.user_id=l.user_id
                JOIN protrade_project_node c ON c.parent_id=l.id AND c.project_id=l.project_id AND c.user_id=l.user_id JOIN protrade_project_activity a ON a.component_id=c.id AND a.project_id=c.project_id AND a.user_id=c.user_id
                WHERE l.id=:lid AND b.id=:bid AND c.id=:cid AND a.id=:aid AND l.project_id=:pid AND l.user_id=:uid AND l.node_type='level' AND b.node_type='block' AND c.node_type='component'"""),dict(lid=lid,bid=bid,cid=cid,aid=aid,pid=project_id,uid=uid)).mappings().first()
            if request.form.get('setup_measurements')=='1' and not cid and not aid:
                owned=db.session.execute(text("SELECT l.name AS level_name,NULL AS name,NULL AS component_category FROM protrade_project_node l JOIN protrade_project_node b ON b.id=l.parent_id AND b.project_id=l.project_id AND b.user_id=l.user_id WHERE l.id=:lid AND b.id=:bid AND l.project_id=:pid AND l.user_id=:uid AND l.node_type='level' AND b.node_type='block'"),dict(lid=lid,bid=bid,pid=project_id,uid=uid)).mappings().first()
            if not owned:abort(404)
            from .boq_level_heights import guard_active_level
            guard_active_level(db.session,project_id,uid,lid)
            if len(request.form.get('capture_data','').encode())>300000:raise ValueError('Capture is too large.')
            payload=json.loads(request.form.get('capture_data','{}'))
            if not isinstance(payload,dict):raise ValueError('Invalid capture.')
            old=load(db.session,project_id,uid,lid);gid=int(request.form.get('geometry_id') or 0);revision=int(request.form.get('revision') or 0)
            if old and (old['id']!=gid or old['revision']!=revision):abort(409,description='Layout measurements changed. Reload before saving.')
            if not old and (gid or revision):abort(409,description='Saved capture is unavailable. Reload before saving.')
            data=deepcopy(old['data']) if old else {};capture=normalise(deepcopy(data.get(KEY,{})));mode=payload.get('mode')
            source_seed=normalise(inheritance(db.session,project_id,uid,lid)) if mode in ('columns','beam','footprint_alignment') or not old else None
            effective_role=resolve_workspace_role(capture,owned,source_seed)
            capture['_workspace_role']=effective_role
            retrieve_columns=mode=='columns' or (mode in ('beam','footprint_alignment') and effective_role=='foundation')
            if retrieve_columns:
                if source_seed['source_versions']!=payload.get('source_versions'):abort(409,description='Foundation groups changed. Reopen Column References before saving.')
                if old and workspace_role(capture)!='foundation':raise ValueError('Automatic foundation-group capture is only available in Foundation layout.')
                if not old:
                    if not source_seed['columns']:raise ValueError('Save foundation footing groups in Measurement first.')
                    capture=deepcopy(source_seed);capture.update(network_role='foundation',use_foundation='yes',source_level_id=str(lid),source_snapshot=deepcopy(source_seed))
                merge_foundation_columns(capture,source_seed)
                capture['column_source_versions']=deepcopy(source_seed['source_versions'])
            if not old and not retrieve_columns:
                if mode!='common' or payload.get('use_foundation') not in ('yes','no'):raise ValueError('Choose whether to copy an existing layout first.')
                if payload['use_foundation']=='yes':
                    options=source_options(db.session,project_id,uid,lid)
                    selected=next((option for option in options if option['id']==str(payload.get('source_level_id'))),None)
                    if not selected:raise ValueError('Select an available source Level in this Block.')
                    seed=selected['seed']
                    if seed['source_versions']!=payload.get('source_versions'):abort(409,description='Source measurements changed. Reopen capture before copying.')
                    capture=deepcopy(seed);capture['source_snapshot']=deepcopy(seed);capture['source_level_id']=selected['id']
                else:capture=dict(points={},segments=[],distances={},columns=[],beams=[],structural_points={},structural_distances={},slab_area_m2='',slab_thickness_mm='170')
                capture['use_foundation']=payload['use_foundation']
                if payload.get('network_role') not in ('foundation','floor'):raise ValueError('Select Foundation layout or Floor measurements.')
                capture['network_role']=payload['network_role']
            capture['_workspace_role']=effective_role
            normalise(capture)
            from .boq_level_heights import applicable
            vertical=applicable(db.session,project_id,uid,lid)
            if (vertical or {}).get('revision')!=payload.get('level_height_revision'):abort(409,description='Shared Level Heights changed. Reopen the workspace.')
            if mode=='common':
                if effective_role!='foundation' and vertical:
                    if vertical['level_number']==0:raise ValueError('The Foundation interval uses Foundation Depths. Review this Level association before capturing floor measurements.')
                    payload=dict(payload,floor_height_mm=vertical['floor_height_mm'],slab_thickness_mm=vertical['slab_thickness_mm'])
                    capture['level_height_source']=dict(node_id=lid,revision=vertical['revision'])
                validate_layout(capture,payload)
            elif mode=='columns':
                entries=payload.get('entries')
                if not isinstance(entries,list) or len(entries)>500:raise ValueError('Enter the saved column references.')
                if any(not isinstance(row,dict) for row in entries):raise ValueError('Invalid column group.')
                if len({row.get('id') for row in entries})!=len(entries):raise ValueError('Use each column group once.')
                if {row.get('id') for row in entries}!={row['id'] for row in capture.get('columns',[])}:raise ValueError('Column groups changed. Reopen Column References.')
                for row in entries:
                    existing=next(group for group in capture['columns'] if group['id']==row['id'])
                    save_column(capture,dict(editing_id=existing['id'],entry=dict(existing,positions=row.get('positions',[]))))
            elif mode=='column':save_column(capture,payload)
            elif mode=='footprint_alignment':save_footprint_alignment(capture,payload,source_seed)
            elif mode=='beam':save_beam(capture,payload)
            elif mode=='remove_footprint_alignment':
                removed=capture.pop('footprint_alignment',None)
                if not removed:raise ValueError('Select a saved footprint alignment.')
                capture.setdefault('retired_footprint_alignments',[]).append(removed)
                for ref,metadata in capture.get('structural_points',{}).items():
                    if metadata.get('alignment_id')==removed['id']:
                        metadata.setdefault('history',[]).append(dict(footprint_point=metadata.get('footprint_point','')))
                        metadata['footprint_point']='';metadata.pop('alignment_id',None)
            elif mode in ('remove_column','remove_beam'):
                name='columns' if mode=='remove_column' else 'beams';key=payload.get('entry_id');entry=next((row for row in capture.get(name,[]) if row['id']==key),None)
                if not entry:raise ValueError('Select a saved entry.')
                if name=='columns' and set(entry.get('positions',[]))&footprint_columns(capture):
                    raise ValueError('Unassign these footprint columns before removing the group.')
                if name=='columns' and any(pair['a'] in entry.get('positions',[]) or pair['b'] in entry.get('positions',[]) for beam in capture.get('beams',[]) for pair in beam['pairs']):raise ValueError('Remove or amend connected beams before removing this column group.')
                if name=='columns':
                    for ref in entry.get('positions',[]):
                        capture.setdefault('retired_structural_points',{})[ref]=capture.setdefault('structural_points',{}).pop(ref,{})
                capture.setdefault('retired_'+name,[]).append(entry);capture[name]=[row for row in capture[name] if row['id']!=key]
            else:raise ValueError('Select a supported capture action.')
            refresh_linked_lengths(capture)
            capture.pop('_workspace_role',None)
            data[KEY]=capture;params=dict(pid=project_id,uid=uid,lid=lid,data=json.dumps(data),sid=str(uuid.uuid4()))
            if old:
                changed=db.session.execute(text('UPDATE protrade_boq_geometry SET data=CAST(:data AS jsonb),revision=revision+1,updated_at=CURRENT_TIMESTAMP WHERE id=:gid AND project_id=:pid AND user_id=:uid AND node_id=:lid AND revision=:revision'),dict(params,gid=gid,revision=revision))
                if changed.rowcount!=1:abort(409,description='Layout capture changed. Reload before saving.')
            else:db.session.execute(text("INSERT INTO protrade_boq_geometry(project_id,user_id,node_id,structural_id,label,data) VALUES(:pid,:uid,:lid,CAST(:sid AS uuid),'Footprint and structural layout measurements',CAST(:data AS jsonb))"),params)
            refresh_working_costs(db.session,project_id,uid);db.session.commit()
        except (ValueError,TypeError,KeyError,json.JSONDecodeError) as exc:
            db.session.rollback();abort(400,description=str(exc))
        if request.form.get('setup_measurements')=='1':return jsonify(saved=True,redirect=url_for('mechanic_bp.project_boq_hub',project_id=project_id,shop_id=project['shop_id'],tab='project_setup',setup_view='measurements',block_id=bid,measurement_node_id=lid))
        return jsonify(saved=True,redirect=url_for('mechanic_bp.project_boq_hub',project_id=project_id,shop_id=project['shop_id'],tab='activity_cost',component_id=cid,activity_id=aid,cost_workspace='measurement' if request.form.get('parent_menu')=='measurement' else 'superstructure',block_id=bid,measurement_node_id=lid,layout_scope=effective_role))
