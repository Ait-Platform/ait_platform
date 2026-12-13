"""Block/Level shared points in existing migration-027 capture JSON; no schema change."""
from copy import deepcopy
from decimal import Decimal
import re
from .boq_foundation_quantities import slab_depths, factor, value, decimal_quantities


def run_points(reference):
    raw=str(reference or '').strip().upper()
    points=re.split(r'[\s,;:/-]+',raw) if re.search(r'[\s,;:/-]',raw) else list(raw)
    if not 2<=len(points)<=50 or len(set(points))!=len(points) or any(not re.fullmatch(r'[A-Z][A-Z0-9]{0,7}',p) for p in points):
        raise ValueError('Enter distinct run points, e.g. AB or ABCDEF; separate multi-character point labels with commas.')
    return points


def endpoints(side,capture):
    from .boq_foundation_capture import reference_points
    a=side.get('start_point');b=side.get('end_point')
    pair=(a,b) if a and b else reference_points(side.get('reference',''),capture.get('footprint',''))
    return tuple(str(p).upper() for p in pair) if pair else None


@decimal_quantities
def catalogue(records):
    from .boq_foundation_capture import endpoint_depths
    points={};segments={};duplicates=[]
    def observe(ref,depth):
        entry=points.setdefault(ref,dict(depths=set(),observed=set(),missing=False))
        if depth is not None:entry['observed'].add(depth)
        if depth is None or depth<0:entry['missing']=True
        else:entry['depths'].add(depth)
    for record in records:
        capture=record['data']['foundation_capture'];scale=factor(capture.get('unit'))
        for ref,entry in capture.get('measurement_points',{}).items():observe(ref.upper(),value(entry.get('depth_mm')))
        for side in capture.get('sides',[]):
            pair=endpoints(side,capture)
            if not pair:continue
            key=tuple(sorted(pair))
            if key in segments:duplicates.append((record['id'],side.get('id'),side['reference']))
            else:segments[key]=(record['id'],side.get('id'))
            depths=slab_depths(capture,side,*endpoint_depths(capture,side))
            for ref,depth in zip(pair,depths):observe(ref,depth*1000/scale if depth is not None and scale else None)
    return dict(points={ref:dict(depth_mm=format(next(iter(entry['depths'])),'f') if len(entry['depths'])==1 and not entry['missing'] else None,
        conflict=len(entry['depths'])>1 or entry['missing'],observations=[format(d,'f') for d in sorted(entry['observed'])]) for ref,entry in sorted(points.items())},segments=segments,duplicates=duplicates)


@decimal_quantities
def hydrate(records):
    network=catalogue(records)
    for record in records:
        capture=record['data']['foundation_capture'];scale=factor(capture.get('unit'))
        for side in capture.get('sides',[]):
            pair=endpoints(side,capture)
            if not pair:continue
            for field,ref in zip(('display_depth_start','display_depth_end'),pair):
                shared=network['points'][ref];depth=value(shared['depth_mm'])
                side[field]=format(depth*scale/1000,'f') if depth is not None and scale else ''
            side['point_conflict']=any(network['points'][ref]['conflict'] for ref in pair)
            side['network_duplicate']=(record['id'],side.get('id'),side['reference']) in network['duplicates']
    return network


@decimal_quantities
def save(session,pid,uid,nid,records,current,payload):
    from .boq_foundation_capture import KEY,common_values,number,validate,write_capture,footprints,matching_segment,validate_data
    from sqlalchemy import text
    import json
    versions={str(row['id']):row['revision'] for row in payload.get('network_revisions',[])}
    if versions!={str(row['id']):row['revision'] for row in records}:raise ValueError('Shared measurements changed. Reload the register before saving.')
    if current is None and records:raise ValueError('Reload the existing shared capture.')
    network=catalogue(records);updates={};primary=records[0] if records else current
    data=deepcopy(current['data']) if current else {}
    capture=common_values(data.get(KEY,{}),payload);data[KEY]=capture
    scale=factor(capture['unit']);canonical=deepcopy(primary['data'][KEY].get('measurement_points',{})) if primary else {}
    def resolve(ref,raw):
        depth=Decimal(number(raw,'Correct depth for '+ref,required=True))*1000/scale
        previous=deepcopy(canonical.get(ref,{}))
        for label,entry in canonical.items():
            if label.upper()==ref:entry['depth_mm']=format(depth,'f')
        canonical[ref]=dict(previous,depth_mm=format(depth,'f'),history=previous.get('history',[])+[dict(observations=network['points'][ref]['observations'])])
        for record in records:
            item=updates.setdefault(record['id'],deepcopy(record['data']));cap=item[KEY];unit_scale=factor(cap.get('unit'))
            for label,entry in cap.get('measurement_points',{}).items():
                if label.upper()==ref:entry['depth_mm']=format(depth,'f')
            for side in cap.get('sides',[]):
                pair=endpoints(side,cap)
                if not pair or ref not in pair:continue
                side.setdefault('point_depth_overrides',{})[ref]=format(depth*unit_scale/1000,'f')
        network['points'][ref]=dict(network['points'][ref],depth_mm=format(depth,'f'),conflict=False)
    if payload['capture_kind']=='point':
        ref=str(payload.get('point','')).strip().upper()
        if ref not in network['points']:raise ValueError('Select an existing shared point.')
        if network['points'][ref]['conflict'] and payload.get('depth_confirmed') is not True:raise ValueError('Confirm the correct depth for '+ref+' before saving.')
        resolve(ref,payload.get('depth'))
    else:
        points=run_points(payload.get('run_reference'));rows=payload.get('run_lengths',[])
        if not isinstance(rows,list) or len(rows)!=len(points)-1:raise ValueError('Enter one length for each run segment.')
        corrections=payload.get('point_corrections',{})
        if not isinstance(corrections,dict):raise ValueError('Invalid point corrections.')
        for ref,correction in corrections.items():
            if ref not in points or ref not in network['points'] or not network['points'][ref]['conflict']:raise ValueError('Point conflicts changed. Reload Measurement before saving.')
            if not isinstance(correction,dict) or correction.get('confirmed') is not True:raise ValueError('Confirm the correct depth for '+ref+' before saving.')
            resolve(ref,correction.get('depth'))
        if current and current['id'] in updates:
            data=updates[current['id']];capture=common_values(data[KEY],payload);data[KEY]=capture
        incoming=payload.get('point_depths',{})
        if not isinstance(incoming,dict):raise ValueError('Enter depths for new points.')
        for ref in points:
            known=network['points'].get(ref)
            if known:
                if known['conflict']:raise ValueError('Enter and confirm the correct depth for '+ref+' before saving.')
                canonical.setdefault(ref,dict(depth_mm=known['depth_mm']))
            else:canonical[ref]=dict(depth_mm=format(Decimal(number(incoming.get(ref),'Depth for '+ref,required=True))*1000/scale,'f'))
        editing=payload.get('editing_side');active=capture.get('sides',[])
        if editing and (len(points)!=2 or not any(s['reference']==editing for s in active)):raise ValueError('Select the existing segment through Edit.')
        sources=footprints(session,pid,uid,nid)
        expected_sources={str(row['id']):row['revision'] for row in payload.get('network_sources',[])}
        if expected_sources!={str(row['id']):row['revision'] for row in sources}:raise ValueError('Shared source geometry changed. Reload Measurement.')
        for index,(a,b) in enumerate(zip(points,points[1:])):
            key=tuple(sorted((a,b)));existing=network['segments'].get(key)
            old=next((s for s in active if s['reference']==editing),None) if editing else None
            if existing and (not old or existing!=(current['id'],old.get('id'))):raise ValueError('Segment '+a+'-'+b+' or its reverse already exists.')
            ref=editing or (a+b if len(a)==len(b)==1 else a+'-'+b)
            patch=dict(reference=ref,length=number(rows[index],ref+' length',required=True),width=payload.get('run_width'),thickness=payload.get('run_thickness'),
                depth_start=format(Decimal(canonical[a]['depth_mm'])*scale/1000,'f'),depth_end=format(Decimal(canonical[b]['depth_mm'])*scale/1000,'f'),depth_reference='slab_top')
            import uuid
            sid=current['structural_id'] if current else str(uuid.uuid4())
            merged=[deepcopy(s) for s in active if s['reference']!=ref]+[patch]
            body=dict(capture,unit=capture['unit'],sides=merged,strip_estimation=True,selected_side=ref,capture_kind='side')
            capture=validate(body,{KEY:capture},sid);data[KEY]=capture;active=capture['sides']
            side=next(s for s in active if s['reference']==ref);side.update(start_point=a,end_point=b)
            if old:side.setdefault('measurement_history',[]).append({key:deepcopy(old.get(key)) for key in ('length','horizontal_length','width','thickness','depth_start','depth_end','depth_reference','point_depth_overrides')})
            # Retire any previous endpoint resolution only after an explicit segment edit.
            side.pop('point_depth_overrides',None)
            source=next((s for s in sources if old and s['id']==old.get('source_geometry_id')),None)
            if old and old.get('source_geometry_id') and not source:raise ValueError('Saved geometry is unavailable; its length has not been changed.')
            if not source and not old:
                matches=[entry for entry in sources if matching_segment(entry,ref)]
                if len(matches)==1:source=matches[0]
            if source:
                segment=matching_segment(source,ref)
                if segment is None:raise ValueError('Saved geometry segment is unavailable.')
                if not old and value(segment.get('length_mm'),True) is not None:side['original_horizontal_length']=format(Decimal(str(segment['length_mm']))*scale/1000,'f')
                geometry=deepcopy(source['data']);part=next(s for s in geometry['footprint']['segments'] if s['id']==segment['id'])
                part['length_mm']=format(Decimal(side['horizontal_length'])*1000/scale,'f');validate_data(geometry)
                changed=session.execute(text('UPDATE protrade_boq_geometry SET data=CAST(:data AS jsonb),revision=revision+1,updated_at=CURRENT_TIMESTAMP WHERE id=:id AND project_id=:pid AND user_id=:uid AND node_id=:nid AND revision=:revision'),dict(data=json.dumps(geometry),id=source['id'],pid=pid,uid=uid,nid=nid,revision=source['revision']))
                if changed.rowcount!=1:raise ValueError('Source geometry changed. Reload Measurement.')
                side['source_geometry_id']=source['id'];side['length_source_segment_id']=segment['id'];side['source_geometry_revision']=source['revision']+1
                source.update(data=geometry,revision=source['revision']+1)
            capture['last_side_reference']=ref
        if current:updates[current['id']]=data
    if primary:
        target=updates.setdefault(primary['id'],deepcopy(primary['data']));target[KEY]['measurement_points']=canonical
    else:data[KEY]['measurement_points']=canonical
    for record in records:
        if record['id'] in updates:write_capture(session,pid,uid,nid,record,updates[record['id']],record['revision'])
    if not current and payload['capture_kind']=='run':write_capture(session,pid,uid,nid,None,data,0)
