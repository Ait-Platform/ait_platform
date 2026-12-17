"""Constituent adapters over the existing layout and geometry measurement records."""
from copy import deepcopy
from decimal import Decimal
import json,uuid
from sqlalchemy import text
from .project_boq import parse_decimal
from .boq_floor_retrieval import retrieve
from .boq_superstructure import edge,load,save_beam,save_column,generated_references
from .boq_level_heights import applicable,column_clearances
from .boq_measurement_engine import section_quantities,validate_data


def number(raw):
    if raw in (None,''):return ''
    value=parse_decimal(raw)
    if value is None or value<=0 or value>Decimal('1e12'):raise ValueError('Use positive measurement values within 1e12 mm.')
    return str(value)


def perimeter(capture):
    points=capture.get('point_sequence') or capture.get('footprint_alignment',{}).get('point_sequence') or []
    result=[]
    for i,a in enumerate(points):
        b=points[(i+1)%len(points)];pair=edge(a,b)
        segment=next((s for s in capture.get('segments',[]) if edge(s['a'],s['b'])==pair),None)
        value=capture.get('distances',{}).get(pair,{}).get('length_mm','')
        result.append(dict(key='perimeter:'+pair,reference=a+b,length_mm=str(value or ''),length_mode='perimeter',height_mode='level',perimeter_reference=pair,source_segment_id=segment['id'] if segment else None))
    return result


STATUSES=('new','retained','altered','removed','existing')


def chargeable(row):
    return row.get('work_status','new') not in ('retained','existing','removed')


def fields_for(kind):
    from .boq_foundation_constituent_editor import FIELDS
    if kind in FIELDS:return FIELDS[kind]
    return {'beams':['length_mm','width_mm','depth_mm'], 'columns':['quantity','length_mm','width_mm','height_mm'], 'suspended_slab':['area_m2','thickness_mm']}.get(kind,['length_mm','height_mm','thickness_mm'])


def model(session,state,uid,block,level,part,include_openings=True):
    if part in ('strip','footings','foundation_columns','foundation_brickwork','ground_slab'):
        from .boq_foundation_constituent_editor import model as foundation_model
        return foundation_model(session,state,uid,block,level,part)
    pid=state['project']['id'];lid=level['id'];floor=retrieve(session,pid,uid,lid)
    if part=='beams':return dict(kind='beams',rows=floor['beam_register'],slab_thickness_mm=str(floor['thickness']) if floor['thickness'] is not None else '',common_fields=['width_mm','depth_mm'],columns=[ref for g in floor['capture'].get('columns',[]) for ref in g.get('positions',[])])
    if part=='columns':
        clearances=column_clearances(session,pid,uid,lid,floor['capture'])
        vertical=applicable(session,pid,uid,lid) or {};default=vertical.get('wall_height_mm','')
        rows=[]
        for group in floor['capture'].get('columns',[]):
            heights=set(clearances.get(group['id'],{}).values());height=group.get('height_override_mm') or (next(iter(heights)) if len(heights)==1 else default if not heights else '')
            rows.append(dict(key=group['id'],reference=group['reference'],quantity=str(group['quantity']),length_mm=group.get('length_mm',''),width_mm=group.get('width_mm',''),height_mm=height,work_status=group.get('work_status','new'),positions=group.get('positions',[])))
        return dict(kind=part,rows=rows,common_fields=['length_mm','width_mm','height_mm'])
    if part=='suspended_slab':
        capture=floor['capture']
        from .boq_geometry import context
        from .boq_floor_retrieval import slab_area
        area,issue=slab_area(floor,[r for r in context(session,pid,uid,workspace_node_id=lid)['geometry_options'] if r['node_id']==lid])
        return dict(kind=part,rows=[dict(key='slab',reference='Slab',area_m2=str(area) if area is not None else '',thickness_mm=str(floor['thickness']) if floor['thickness'] is not None else '',work_status=capture.get('slab_work_status','new'))],common_fields=[])

    vertical=applicable(session,pid,uid,lid) or {};height=vertical.get('wall_height_mm','');role='External walls' if part=='external_walls' else 'Internal walls'
    boundaries=perimeter(floor['capture'])
    # Prefer the current owned footprint over a cached layout perimeter.
    candidates=[lid]
    source=vertical.get('layout_source_node_id')
    if not floor['capture'].get('inheritance_disabled') and source is not None and session.execute(text("SELECT id FROM protrade_project_node WHERE id=:source AND project_id=:pid AND user_id=:uid AND parent_id=:bid AND node_type='level'"),dict(source=source,pid=pid,uid=uid,bid=block['id'])).scalar():candidates.append(source)
    from .boq_measurement_engine import footprint_references
    for owner in candidates:
        saved=list(session.execute(text("SELECT id,data FROM protrade_boq_geometry WHERE project_id=:pid AND user_id=:uid AND node_id=:nid AND data ? 'footprint' ORDER BY id"),dict(pid=pid,uid=uid,nid=owner)).mappings())
        if len(saved)>1:raise ValueError('Multiple perimeter sources require review.')
        if saved:
            boundaries=[]
            footprint=saved[0]['data']['footprint'];points,refs=footprint_references(footprint['labels'])
            for i,ref in enumerate(refs):
                segment=next((r for r in footprint['segments'] if r['reference']==ref),None)
                if segment:boundaries.append(dict(key='perimeter:'+edge(points[i],points[(i+1)%len(points)]),reference=ref,length_mm=str(segment.get('length_mm') or ''),perimeter_reference=edge(points[i],points[(i+1)%len(points)]),source_segment_id=segment['id'],length_mode='perimeter',height_mode='level'))
            break
    for boundary in boundaries:boundary['source_length_mm']=boundary['length_mm']
    boundary_by_ref={r['perimeter_reference']:r for r in boundaries}
    rows=[];sources=[];declared_deductions=False;missing_deductions=[];resolved=None
    for record in session.execute(text("SELECT g.*,n.name FROM protrade_boq_geometry g JOIN protrade_project_node n ON n.id=g.node_id AND n.project_id=g.project_id AND n.user_id=g.user_id WHERE g.project_id=:pid AND g.user_id=:uid AND n.parent_id=:lid AND n.node_type='component' AND lower(trim(n.name))=:role AND g.data ? 'sections' ORDER BY g.id"),dict(pid=pid,uid=uid,lid=lid,role=role.lower())).mappings():
        record=dict(record)
        if record.get('inherits_id'):
            if resolved is None:
                from .boq_geometry import load_geometry
                resolved=load_geometry(session,pid,uid)
            view=resolved.get(record['id'])
            if view is None:raise ValueError('An inherited wall measurement source is unavailable.')
            record['data']=dict(record['data'],sections=view['sections'],heights=view['heights'])
        sources.append(record);sections=[]
        for section in record['data'].get('sections',[]):
            if section.get('opening_kind'):continue  # Linked openings are deducted once below.
            s=deepcopy(section)
            if s.get('operation','add')!='add':declared_deductions=True
            if s.get('length_mode')=='perimeter' and s.get('perimeter_reference') in boundary_by_ref:s['length_mm']=boundary_by_ref[s['perimeter_reference']]['length_mm']
            if s.get('height_mode')=='level':s['height_mm']=height
            if s.get('height_reference'):s['height_mm']=record['data'].get('heights',{}).get(s['height_reference'],s.get('height_mm',''))
            elif not s.get('height_mm'):s['height_mm']=height
            rows.append(dict(key=str(record['id'])+':'+s['id'],reference=s.get('reference') or s['id'],length_mm=str(s.get('length_mm') or ''),height_mm=str(s.get('height_mm') or ''),thickness_mm=str(s.get('width_mm') or ''),source_length_mm=boundary_by_ref.get(s.get('perimeter_reference'),{}).get('length_mm',''),geometry_id=record['id'],section_id=s['id'],perimeter_reference=s.get('perimeter_reference'),count=str(s.get('count',1)),operation=s.get('operation','add'),work_status=s.get('work_status','new'),plaster_faces=str(s.get('plaster_faces','0')),paint_faces=str(s.get('paint_faces','0')),wall_area_mode=s.get('wall_area_mode','calculated'),net_area_m2=str(s['net_area_m2']) if s.get('net_area_m2') is not None else '',wall_key=s.get('wall_key'),wall_reference=s.get('wall_reference'),shape=s.get('shape','rectangle'),length_mode=s.get('length_mode','actual'),height_mode=s.get('height_mode','level' if not section.get('height_mm') and not section.get('height_reference') else 'actual'),inherited=bool(record.get('inherits_id'))))
            sections.append(s)
    if part=='external_walls':
        existing={r.get('perimeter_reference') or r['reference'] for r in rows if r.get('operation','add')=='add'}
        for row in boundaries:
            if row['perimeter_reference'] not in existing and row['reference'] not in existing:rows.append(dict(row,height_mm=height,thickness_mm='',count='1',wall_area_mode='direct',net_area_m2=''))
    quantity,missing_deductions=recalculate_walls(session,state,uid,block,level,rows,include_openings)
    return dict(kind=part,rows=rows,height_mm=height,common_fields=['thickness_mm'],quantity_raw=str(quantity) if quantity is not None else None,deduction_volume='0',declared_deductions=declared_deductions,issues=missing_deductions)


def wall_section(row):
    return dict(shape=row.get('shape','rectangle'),count=row.get('count','1'),length_mm=row.get('length_mm'),width_mm=row.get('thickness_mm'),height_mm=row.get('height_mm'),wall_area_mode=row.get('wall_area_mode','calculated'),net_area_m2=row.get('net_area_m2'))


def recalculate_walls(session,state,uid,block,level,rows,include_openings=True,partial=False):
    issues=[];adds=[r for r in rows if chargeable(r) and r.get('operation','add')=='add']
    direct=any(r.get('wall_area_mode')=='direct' for r in adds)
    included=list(adds)
    for row in rows:
        if row.get('operation','add')=='add' or row.get('work_status')=='removed' or not adds:continue
        if direct:
            # Unassociated old deductions cannot be charged against supplied net areas.
            target=next((r for r in adds if row.get('wall_key')==r['key'] or row.get('wall_reference')==r['reference']),None)
            if target is None or target.get('wall_area_mode')=='direct':
                issues.append(row['reference']+': legacy deduction retained but not reapplied to supplied net areas; verify its calculated-wall association.');continue
        included.append(row)
    values=[section_quantities(wall_section(r),{})['volume'] for r in included]
    known=[(r,v) for r,v in zip(included,values) if v is not None]
    quantity=sum((v*(-1 if r.get('operation','add')!='add' else 1) for r,v in known),Decimal(0)) if rows and (all(v is not None for v in values) or partial and known) else None
    if include_openings:
        from .boq_opening_schedules import deductions
        opening_volume,notes=deductions(session,state,uid,block,level,rows)
        issues.extend(notes)
        if quantity is not None:quantity-=opening_volume
    if quantity is not None and quantity<0:quantity=None;issues.append('Deductions exceed measured wall volume.')
    return quantity,issues



def wall_decimal(raw):
    """Wall capture accepts one decimal point or comma, never ambiguous grouping."""
    if isinstance(raw,str):
        raw=raw.strip()
        if ',' in raw:
            if '.' in raw or raw.count(',')!=1:raise ValueError('Use a decimal comma or decimal point, without thousands separators.')
            raw=raw.replace(',','.')
    return raw


def merge_values(editor,capture):
    if not isinstance(capture,dict):raise ValueError('Invalid measurement controls.')
    common=capture.get('common',{});entries=capture.get('rows',{})
    if not isinstance(common,dict) or not isinstance(entries,dict):raise ValueError('Invalid measurement rows.')
    if len(entries)>500:raise ValueError('Use up to 500 measurement rows.')
    known={r['key']:r for r in editor['rows']};result=deepcopy(editor['rows']);by_key={r['key']:r for r in result};changed=False
    fields=fields_for(editor['kind'])
    for key,entry in entries.items():
        if not isinstance(entry,dict):raise ValueError('Invalid measurement entry.')
        if key not in known:
            if editor['kind'] not in ('internal_walls','external_walls','columns','beams','strip','footings','foundation_columns') or not key.startswith('new:'):raise ValueError('Measurement references changed. Reopen the constituent.')
            uuid.UUID(key[4:]);row=dict(key=key,reference=str(entry.get('reference','')).strip(),length_mm='',height_mm=editor.get('height_mm',''),thickness_mm='',count='1',height_mode='level');result.append(row);by_key[key]=row;changed=True
        if not isinstance(entry,dict):raise ValueError('Invalid measurement entry.')
    for row in result:
        entry=entries.get(row['key'],{});original=deepcopy(row)
        if editor['kind'] in ('external_walls','internal_walls'):
            entry=dict(entry)
            for field in ('net_area_m2','thickness_mm'):
                if field in entry:entry[field]=wall_decimal(entry[field])
            supplied=entry.get('net_area_m2') not in ('',None)
            mode=entry.get('wall_area_mode','direct' if supplied else row.get('wall_area_mode','direct' if row['key'].startswith('new:') else 'calculated'))
            if mode not in ('direct','calculated'):raise ValueError('Select Direct Net Area or Calculated Area.')
            row['wall_area_mode']=mode
            for field in ('plaster_faces','paint_faces'):
                value=str(entry.get(field,row.get(field,'0')))
                if value not in ('0','1','2'):raise ValueError('Select Neither, One Face or Both Faces.')
                row[field]=value
            if 'net_area_m2' in entry and (supplied or mode=='direct'):
                from .boq_measurement_engine import number as finite_number
                value=finite_number(entry['net_area_m2']);row['net_area_m2']=str(value) if value is not None else ''
        for field in fields:
            raw=entry.get(field)
            if raw in (None,'') and not row.get(field):raw=common.get(field)
            if raw=='' and field in entry and original.get(field) not in (None,''):row[field]='';continue
            if raw not in (None,''):
                # A local actual length overrides the inherited length; its source remains intact.
                if original.get(field) not in ('',None) and parse_decimal(raw)==parse_decimal(original[field]):row[field]=str(original[field]);continue
                row[field]='0' if parse_decimal(raw)==0 and (field.startswith('depth_') or field=='quantity' and editor['kind']=='footings') else number(raw)
                if row[field]!=str(original.get(field) or '') and field=='length_mm':row['length_mode']='actual'
                if row[field]!=str(original.get(field) or '') and field=='height_mm':row['height_mode']='actual'
        for mode,allowed in (('length_mode',('actual','perimeter')),('height_mode',('actual','level'))):
            if mode in entry:
                if entry[mode] not in allowed:raise ValueError('Select a valid measurement source.')
                row[mode]=entry[mode]
                if mode=='length_mode' and entry[mode]=='perimeter':row['length_mm']=row.get('source_length_mm','')
                if mode=='height_mode' and entry[mode]=='level':row['height_mm']=editor.get('height_mm','')
        if entry.get('reference') is not None:row['reference']=str(entry['reference']).strip()
        if not row.get('reference') or len(row['reference'])>(80 if editor['kind'] in ('columns','strip','footings','foundation_columns','foundation_brickwork') else 40):raise ValueError('Enter a reference of up to 40 characters.')
        status=entry.get('work_status',original.get('work_status','new'))
        if status not in STATUSES:raise ValueError('Select a valid construction status.')
        row['work_status']=status
        row['operation']=entry.get('operation',row.get('operation','add'))
        if row['operation'] not in ('add','deduct','overlap'):raise ValueError('Invalid measurement operation.')
        if editor['kind']=='beams' and row['key'].startswith('new:'):
            row['a']=str(entry.get('a','')).strip().upper();row['b']=str(entry.get('b','')).strip().upper()
            if row['a'] not in editor['columns'] or row['b'] not in editor['columns'] or row['a']==row['b']:raise ValueError('Select two different registered columns for the new beam.')
            row['reference']=row['a']+'-'+row['b']
        changed|=any(str(row.get(f) or '')!=str(original.get(f) or '') for f in (*fields,'reference','work_status','operation','length_mode','height_mode','wall_area_mode','net_area_m2','plaster_faces','paint_faces'))
    refs=[r['reference'].casefold() for r in result]
    for row in result:
        original=known.get(row['key'])
        if (not original or row['reference'].casefold()!=original['reference'].casefold()) and refs.count(row['reference'].casefold())>1:raise ValueError('Use unique new or revised references.')
    return result,changed


def save(session,state,uid,block,level,part,capture,confirmed):
    pid=state['project']['id'];lid=level['id'];editor=model(session,state,uid,block,level,part);rows,changed=merge_values(editor,capture)
    if part in ('beams','columns','suspended_slab'):
        local=load(session,pid,uid,lid)
        independent=bool((local or {}).get('data',{}).get('superstructure_capture',{}).get('inheritance_disabled'))
        changed|=(capture.get('independent') is True)!=independent
    if not changed:return False
    if confirmed is not True:raise ValueError('Confirm shared measurement changes before saving.')
    if part in ('strip','footings','foundation_columns','foundation_brickwork','ground_slab'):
        from .boq_foundation_constituent_editor import save as save_foundation
        save_foundation(session,state,uid,block,level,part,rows)
        return True
    if part in ('beams','columns','suspended_slab'):
        old=load(session,pid,uid,lid);data=deepcopy(old['data']) if old else {};layout=retrieve(session,pid,uid,lid)['capture'];layout['network_role']='floor';layout['_workspace_role']='floor'
        vertical=applicable(session,pid,uid,lid) or {}
        if not old and vertical.get('layout_source_node_id') is not None:
            layout['source_level_id']=str(vertical['layout_source_node_id']);layout['source_snapshot']=deepcopy(vertical.get('layout_snapshot') or {})
        for field in ('floor_height_mm','slab_thickness_mm'):
            if vertical.get(field) not in (None,'') and not (field=='slab_thickness_mm' and layout.get('slab_thickness_override')):layout[field]=vertical[field]
        if part=='columns':
            for row in rows:
                gid=row['key'][4:] if row['key'].startswith('new:') else row['key']
                group=next((g for g in layout.get('columns',[]) if g['id']==gid),None)
                positions=row.get('positions',[])
                count=parse_decimal(row.get('quantity'))
                if count is not None and count==count.to_integral_value() and 1<=count<=500 and len(positions)!=count:positions=generated_references(layout,int(count),positions,gid)
                entry=dict(id=gid,reference=row['reference'],quantity=row['quantity'],positions=positions,length_mm=row.get('length_mm',''),width_mm=row.get('width_mm',''))
                save_column(layout,dict(entry=entry,editing_id=gid if group else None),allow_incomplete=True)
                saved=next(g for g in layout['columns'] if g['id']==gid)
                original=next((r for r in editor['rows'] if r['key']==row['key']),{})
                saved['work_status']=row['work_status']
                if row.get('height_mm','')!=original.get('height_mm',''):saved['height_override_mm']=row.get('height_mm','')
                saved['cleared_fields']=[field for field in ('length_mm','width_mm') if row.get(field) in ('',None)]
        elif part=='suspended_slab':
            row=rows[0];layout.update(slab_area_m2=row.get('area_m2',''),slab_thickness_mm=row.get('thickness_mm',''),slab_work_status=row['work_status'],slab_thickness_override=True,slab_area_override=True)
        else:
            for row in rows:
                pair=edge(row['a'],row['b']) if row['key'].startswith('new:') else row['key'];a,b=pair.split('|')
                group=next((g for g in layout.get('beams',[]) if any(edge(p['a'],p['b'])==pair for p in g.get('pairs',[]))),None)
                if row['key'].startswith('new:') and (group or any(r['key']==pair for r in editor['rows'])):raise ValueError('This beam connection or its reverse already exists.')
                if group:
                    before=deepcopy({k:v for k,v in group.items() if k!='history'})
                    target=group.setdefault('pair_dimensions',{}).setdefault(pair,{})
                    target.update(width_mm=row.get('width_mm',''),depth_mm=row.get('depth_mm',''),work_status=row['work_status'])
                    if before!={k:v for k,v in group.items() if k!='history'}:group.setdefault('history',[]).append(before)
                else:
                    key=str(uuid.uuid5(uuid.NAMESPACE_URL,str(pid)+':'+str(lid)+':beam:'+pair))
                    save_beam(layout,dict(entry=dict(id=key,pairs=[dict(a=a,b=b)],width_mm=row.get('width_mm',''),depth_mm=row.get('depth_mm',''))),allow_incomplete=True)
                    group=next(g for g in layout['beams'] if g['id']==key);group['work_status']=row['work_status']
                distance=layout.setdefault('structural_distances',{}).setdefault(pair,{})
                if row.get('length_mm')!=distance.get('length_mm'):distance.update(length_mm=row.get('length_mm',''),actual_length_mm=row.get('length_mm',''))
                alignment=layout.get('footprint_alignment',{})
                for span in alignment.get('spans',[]):
                    if span.get('column_a') and span.get('column_b') and edge(span['column_a'],span['column_b'])==pair:span['actual_length_mm']=row.get('length_mm','')
                for connection in alignment.get('additional_connections',[]):
                    if edge(connection['a'],connection['b'])==pair:connection['actual_length_mm']=row.get('length_mm','')
        layout['inheritance_disabled']=capture.get('independent') is True;layout.pop('_workspace_role',None);data['superstructure_capture']=layout
        params=dict(pid=pid,uid=uid,lid=lid,data=json.dumps(data),sid=str(uuid.uuid4()))
        if old:session.execute(text('UPDATE protrade_boq_geometry SET data=CAST(:data AS jsonb),revision=revision+1,updated_at=CURRENT_TIMESTAMP WHERE id=:gid AND project_id=:pid AND user_id=:uid'),dict(params,gid=old['id']))
        else:session.execute(text("INSERT INTO protrade_boq_geometry(project_id,user_id,node_id,structural_id,label,data) VALUES(:pid,:uid,:lid,CAST(:sid AS uuid),'Footprint and structural layout measurements',CAST(:data AS jsonb))"),params)
    else:
        role='External walls' if part=='external_walls' else 'Internal walls'
        components=session.execute(text("SELECT id FROM protrade_project_node WHERE project_id=:pid AND user_id=:uid AND parent_id=:lid AND node_type='component' AND lower(trim(name))=:role ORDER BY id"),dict(pid=pid,uid=uid,lid=lid,role=role.lower())).scalars().all()
        if len(components)>1:raise ValueError('Multiple wall component associations require review.')
        cid=components[0] if components else session.execute(text("INSERT INTO protrade_project_node(project_id,user_id,parent_id,node_type,name,component_category,sort_order) VALUES(:pid,:uid,:lid,'component',:name,'masonry',10) RETURNING id"),dict(pid=pid,uid=uid,lid=lid,name=role)).scalar_one()
        records={r['id']:dict(r) for r in session.execute(text("SELECT * FROM protrade_boq_geometry WHERE project_id=:pid AND user_id=:uid AND node_id=:cid AND data ? 'sections' ORDER BY id"),dict(pid=pid,uid=uid,cid=cid)).mappings()};updates={};default=next(iter(records),None)
        for row in rows:
            gid=row.get('geometry_id') or default
            if gid and records[gid].get('inherits_id'):
                # Materialise this owned child's resolved view, never mutate its parent.
                if gid not in updates:
                    from .boq_geometry import load_geometry
                    resolved=load_geometry(session,pid,uid)[gid]
                    updates[gid]=dict(deepcopy(records[gid]['data']),sections=deepcopy(resolved['sections']),heights=deepcopy(resolved['heights']))
            data=updates.setdefault(gid,deepcopy(records[gid]['data']) if gid else dict(sections=[],heights={},overlap_reviewed=False))
            sid=row.get('section_id') or str(uuid.uuid5(uuid.NAMESPACE_URL,str(pid)+':'+str(lid)+':'+part+':'+row['key']))
            section=next((s for s in data['sections'] if s['id']==sid),None)
            if section is None:section=dict(id=sid,shape='rectangle',operation='add');data['sections'].append(section)
            before=deepcopy({k:v for k,v in section.items() if k!='history'})
            section.update(operation=row.get('operation','add'),work_status=row['work_status'],reference=row['reference'],count=row.get('count','1'),length_mm=row['length_mm'],width_mm=row['thickness_mm'],height_mm=row['height_mm'])
            if part in ('external_walls','internal_walls'):section.update(wall_area_mode=row.get('wall_area_mode','calculated'),net_area_m2=row.get('net_area_m2',''),plaster_faces=row.get('plaster_faces','0'),paint_faces=row.get('paint_faces','0'))
            if row.get('perimeter_reference'):section['perimeter_reference']=row['perimeter_reference']
            section['length_mode']=row.get('length_mode','actual');section['height_mode']=row.get('height_mode','actual')
            section.pop('height_reference',None)  # The explicit actual/level mode now owns this association.
            if before!={k:v for k,v in section.items() if k!='history'}:section.setdefault('history',[]).append(before)
        for gid,data in updates.items():
            validate_data(data)
            params=dict(pid=pid,uid=uid,cid=cid,gid=gid,data=json.dumps(data),sid=str(uuid.uuid4()))
            if gid:session.execute(text('UPDATE protrade_boq_geometry SET data=CAST(:data AS jsonb),inherits_id=NULL,revision=revision+1,updated_at=CURRENT_TIMESTAMP WHERE id=:gid AND project_id=:pid AND user_id=:uid'),params)
            else:session.execute(text("INSERT INTO protrade_boq_geometry(project_id,user_id,node_id,structural_id,label,data) VALUES(:pid,:uid,:cid,CAST(:sid AS uuid),'Wall measurements',CAST(:data AS jsonb))"),params)
    return True
