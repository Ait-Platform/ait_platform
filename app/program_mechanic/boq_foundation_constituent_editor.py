"""Inline adapters to the existing foundation captures; dimensions keep their units/IDs."""
from copy import deepcopy
from decimal import Decimal
import json
from sqlalchemy import text
from .project_boq import parse_decimal
from .boq_foundation_quantities import factor,explicit_area,footing_quantities,footing_depth

FIELDS={
 'strip':['length_mm','width_mm','thickness_mm','depth_start_mm','depth_end_mm'],
 'footings':['quantity','column_quantity','length_mm','width_mm','thickness_mm','depth_mm'],
 'foundation_columns':['quantity','length_mm','width_mm','height_mm'],
 'foundation_brickwork':['length_mm','thickness_mm'],
 'ground_slab':['area_m2','thickness_mm'],
}


def model(session,state,uid,block,level,part):
    from .boq_foundation_capture import context,next_group_reference
    saved=context(session,state,uid,block['id'],level['id']);rows=[]
    for record in saved['foundation_records']:
        cap=record['data']['foundation_capture'];scale=factor(cap.get('unit'))
        if not scale:raise ValueError('Resolve the saved foundation measurement unit before editing.')
        def mm(raw):
            value=parse_decimal(raw);return str(value*1000/scale) if value is not None else ''
        groups=cap.get('sides',[]) if part in ('strip','foundation_brickwork') else cap.get('columns',[]) if part in ('footings','foundation_columns') else [cap] if record==saved['foundation_records'][0] else []
        for group in groups:
            key=str(record['id'])+':'+str(group.get('id','slab'))
            row=dict(key=key,geometry_id=record['id'],entry_id=group.get('id'),reference=group.get('reference','Slab'),work_status=group.get('work_statuses',{}).get(part,'new'),quantity=str(group.get('footing_count',group.get('count','1')) if part=='footings' else group.get('count','1')))
            if part=='footings':row['column_quantity']=str(group.get('count',''))
            if part in ('strip','foundation_brickwork'):
                row.update(length_mm=mm(group.get('horizontal_length',group.get('length'))),width_mm=mm(group.get('width')),thickness_mm=mm(group.get('thickness') if part=='strip' else group.get('brickwork_thickness',cap.get('brickwork_thickness'))),depth_start_mm=mm(group.get('display_depth_start')),depth_end_mm=mm(group.get('display_depth_end')),base_mm=mm(group.get('thickness')),slab_mm=mm(cap.get('slab_thickness')))
            elif part=='footings':row.update(length_mm=mm(group.get('length')),width_mm=mm(group.get('width')),thickness_mm=mm(group.get('thickness')),depth_mm=mm(footing_depth(group,cap)))
            elif part=='foundation_columns':row.update(height_mode=footing_quantities(group,cap)['height_mode'],length_mm=mm(group.get('column_length')),width_mm=mm(group.get('column_width')),height_mm=mm(footing_quantities(group,cap)['column_height']))
            else:row.update(area_m2=str(explicit_area(cap,saved['foundation_footprints']) or ''),thickness_mm=mm(cap.get('slab_thickness')))
            scope={'strip':'strip','footings':'footings','foundation_columns':'columns','ground_slab':'slab'}.get(part)
            specification=cap.get('reinforcement',{}).get(scope,{}) if scope else {}
            row.update(reinforcement_kg_per_m3=str(specification.get('kg_per_m3') or ('120' if part=='strip' else '80' if part=='footings' else '200')),reinforcement_specified=specification.get('mode')=='bars',mesh_overlap_percent=str(cap.get('report_inputs',{}).get('mesh_overlap_percent','10')))
            rows.append(row)
    if part=='ground_slab' and not rows:rows=[dict(key='slab',reference='Slab',geometry_id=None,entry_id=None,area_m2='',thickness_mm='',work_status='new')]
    return dict(kind=part,rows=rows,common_fields=[],fields=FIELDS[part],next_reference=next_group_reference([r['data']['foundation_capture'] for r in saved['foundation_records']],'columns') if part in ('footings','foundation_columns') else '')


def save(session,state,uid,block,level,part,rows):
    pid=state['project']['id'];lid=level['id'];updates={};depth_changes={};new_rows=[]
    from .boq_foundation_capture import records,write_capture,common_values
    initial=records(session,pid,uid,lid)
    for row in rows:
        if row['key'].startswith('new:'):new_rows.append(row)
    rows=[row for row in rows if not row['key'].startswith('new:')]
    for row in rows:
        gid=row['geometry_id']
        if gid is None:
            updates.setdefault(None,dict(foundation_capture=common_values({},dict(unit='mm'))))
        elif gid not in updates:
            record=session.execute(text("SELECT * FROM protrade_boq_geometry WHERE id=:gid AND project_id=:pid AND user_id=:uid AND node_id=:lid AND data ? 'foundation_capture'"),dict(gid=gid,pid=pid,uid=uid,lid=lid)).mappings().one()
            updates[gid]=deepcopy(record['data'])
        cap=updates[gid]['foundation_capture'];scale=factor(cap['unit'])
        group=cap if part=='ground_slab' else next(g for g in cap['sides' if part in ('strip','foundation_brickwork') else 'columns'] if g['id']==row['entry_id'])
        group.setdefault('measurement_history',[]).append(deepcopy({k:v for k,v in group.items() if k!='measurement_history'}))
        group.setdefault('work_statuses',{})[part]=row['work_status']
        if part in ('footings','foundation_columns'):
            if any(g.get('id')!=group['id'] and str(g.get('reference','')).casefold()==row['reference'].casefold() for r in initial for g in r['data']['foundation_capture'].get('columns',[])):raise ValueError('This footing group reference already exists.')
            group['reference']=row['reference']
        mappings={'strip':{'length_mm':'horizontal_length','width_mm':'width','thickness_mm':'thickness'},'foundation_brickwork':{'length_mm':'horizontal_length','thickness_mm':'brickwork_thickness'},'footings':{'length_mm':'length','width_mm':'width','thickness_mm':'thickness','depth_mm':'depth'},'foundation_columns':{'length_mm':'column_length','width_mm':'column_width','height_mm':'column_height'},'ground_slab':{'thickness_mm':'slab_thickness'}}[part]
        for source,target in mappings.items():
            raw=row.get(source,'');group[target]=str(Decimal(raw)*scale/1000) if raw not in ('',None) else ''
        if part in ('strip','foundation_brickwork'):group['length']=group.get('horizontal_length','')
        if part=='strip':
            from .boq_measurement_network import endpoints
            pair=endpoints(group,cap)
            for field,ref in zip(('depth_start_mm','depth_end_mm'),pair or ()):
                original=next(r for r in model(session,state,uid,block,level,part)['rows'] if r['key']==row['key'])
                if row.get(field)!=original.get(field):
                    if row.get(field) in (None,''):raise ValueError('Foundation Depths cannot be cleared while shared foundations depend on them.')
                    if ref in depth_changes and depth_changes[ref]!=row[field]:raise ValueError('Use one shared depth for '+ref+'.')
                    depth_changes[ref]=row[field]
        if part=='footings':
            count=parse_decimal(row.get('quantity'))
            if count is None or count!=count.to_integral_value() or count<0 or count>100000:raise ValueError('Use a whole footing quantity between 0 and 100000.')
            revise_column_count(session,pid,uid,lid,gid,group,row.get('column_quantity'))
            group.update(footing_count=row.get('quantity',''),depth_reference='slab_top')
            # A changed independent depth stops reusing a shared-point depth; unrelated links stay intact.
            from .boq_constituent_measurements import model as current_model
            original=next(r for r in current_model(session,state,uid,block,level,part)['rows'] if r['key']==row['key'])
            if row.get('depth_mm')!=original.get('depth_mm'):group['shared_depth_reference']=''
        if part=='foundation_columns':
            count=parse_decimal(row.get('quantity'))
            if count is None or count<1 or count>500 or count!=count.to_integral_value():raise ValueError('Use a whole column quantity between 1 and 500.')
            revise_column_count(session,pid,uid,lid,gid,group,row.get('quantity'))
            original=next(r for r in model(session,state,uid,block,level,part)['rows'] if r['key']==row['key'])
            group['column_height_mode']=('manual' if row.get('height_mm') else 'derived') if row.get('height_mm')!=original.get('height_mm') else original.get('height_mode','derived')
        if part=='ground_slab':cap['floor_area_m2']=row.get('area_m2','')
    for gid,data in updates.items():
        if gid is None:
            write_capture(session,pid,uid,lid,None,data,0);continue
        session.execute(text('UPDATE protrade_boq_geometry SET data=CAST(:data AS jsonb),revision=revision+1,updated_at=CURRENT_TIMESTAMP WHERE id=:gid AND project_id=:pid AND user_id=:uid'),dict(gid=gid,pid=pid,uid=uid,data=json.dumps(data)))

    # Reuse the existing foundation point/run/group workflows, including duplicate protection.
    from .boq_foundation_capture import footprints,save_group
    from .boq_measurement_network import save as save_network
    for ref,depth in depth_changes.items():
        current=records(session,pid,uid,lid);primary=current[0];cap=primary['data']['foundation_capture']
        save_network(session,pid,uid,lid,current,primary,dict(unit=cap['unit'],capture_kind='point',point=ref,depth=str(Decimal(depth)*factor(cap['unit'])/1000),depth_confirmed=True,network_revisions=[dict(id=r['id'],revision=r['revision']) for r in current]))
    for row in new_rows:
        current=records(session,pid,uid,lid);primary=current[0] if current else None
        if part=='strip':
            scale=factor(primary['data']['foundation_capture']['unit']) if primary else Decimal(1000)
            def unit(value):return str(Decimal(value)*scale/1000) if value not in ('',None) else ''
            from .boq_measurement_network import run_points
            points=run_points(row['reference'])
            if len(points)!=2:raise ValueError('Add one foundation segment at a time with its two point references.')
            source=footprints(session,pid,uid,lid)
            save_network(session,pid,uid,lid,current,primary,dict(unit=primary['data']['foundation_capture']['unit'] if primary else 'mm',capture_kind='run',run_reference=row['reference'],run_lengths=[unit(row.get('length_mm'))],run_width=unit(row.get('width_mm')),run_thickness=unit(row.get('thickness_mm')),point_depths={points[0]:unit(row.get('depth_start_mm')),points[1]:unit(row.get('depth_end_mm'))},network_revisions=[dict(id=r['id'],revision=r['revision']) for r in current],network_sources=[dict(id=r['id'],revision=r['revision']) for r in source]))
            saved=records(session,pid,uid,lid)
            owner=next(r for r in saved if any(s['reference']==(points[0]+points[1] if all(len(p)==1 for p in points) else '-'.join(points)) for s in r['data']['foundation_capture'].get('sides',[])))
            data=deepcopy(owner['data']);side=next(s for s in data['foundation_capture']['sides'] if s.get('start_point')==points[0] and s.get('end_point')==points[1])
            side.setdefault('work_statuses',{})['strip']=row['work_status']
            write_capture(session,pid,uid,lid,owner,data,owner['revision'])
        elif part in ('footings','foundation_columns'):
            data=deepcopy(primary['data']) if primary else dict(foundation_capture=common_values({},dict(unit='mm')))
            cap=data['foundation_capture'];scale=factor(cap['unit'])
            def unit(value):return str(Decimal(value)*scale/1000) if value not in ('',None) else ''
            group=dict(id=row['key'][4:],reference=row['reference'],count=row.get('column_quantity') if part=='footings' else row.get('quantity'),footing_count=row.get('quantity') if part=='footings' else '0',length=unit(row.get('length_mm')) if part=='footings' else '',width=unit(row.get('width_mm')) if part=='footings' else '',thickness=unit(row.get('thickness_mm')),depth=unit(row.get('depth_mm')),depth_reference='slab_top',column_length=unit(row.get('length_mm')) if part=='foundation_columns' else '',column_width=unit(row.get('width_mm')) if part=='foundation_columns' else '',column_height=unit(row.get('height_mm')),column_height_mode='manual' if part=='foundation_columns' else 'derived')
            # A new footing group initially has its explicitly captured column quantity;
            # the existing reference workflow supplies missing column dimensions later.
            save_group(cap,dict(group=group),'columns',[r['data']['foundation_capture'] for r in current])
            group=next(g for g in cap['columns'] if g['id']==group['id']);group['work_statuses']={part:row['work_status']}
            write_capture(session,pid,uid,lid,primary,data,primary['revision'] if primary else 0)


def revise_column_count(session,pid,uid,lid,gid,group,raw):
    """Change the group and its local reference association together, never orphan a beam."""
    count=parse_decimal(raw)
    if count is None or count<1 or count>500 or count!=count.to_integral_value():raise ValueError('Use a whole column quantity between 1 and 500.')
    if count==parse_decimal(group.get('count')):return
    from .boq_superstructure import load,generated_references,rename_column_references
    record=load(session,pid,uid,lid)
    if record:
        data=deepcopy(record['data']);layout=data['superstructure_capture']
        matches=[g for g in layout.get('columns',[]) if g.get('source_geometry_id')==gid and g.get('source_group_id')==group['id']]
        if len(matches)>1:raise ValueError('Multiple column reference associations require review before changing quantity.')
        if matches:
            linked=matches[0];refs=generated_references(layout,int(count),linked.get('positions',[]),linked['id'])
            rename_column_references(layout,linked.get('positions',[]),refs)
            linked.setdefault('history',[]).append(deepcopy({k:v for k,v in linked.items() if k!='history'}))
            linked.update(quantity=int(count),positions=refs)
            for ref in refs:layout.setdefault('structural_points',{}).setdefault(ref,{})
            session.execute(text('UPDATE protrade_boq_geometry SET data=CAST(:data AS jsonb),revision=revision+1,updated_at=CURRENT_TIMESTAMP WHERE id=:id AND project_id=:pid AND user_id=:uid'),dict(data=json.dumps(data),id=record['id'],pid=pid,uid=uid))
    group.setdefault('footing_count',group.get('count'))
    group['count']=int(count)
