"""Constituent adapters over the existing layout and geometry measurement records."""
from copy import deepcopy
from decimal import Decimal
import json,uuid
from sqlalchemy import text
from .project_boq import parse_decimal
from .boq_floor_retrieval import retrieve
from .boq_superstructure import edge,load,save_beam
from .boq_level_heights import applicable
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


def model(session,state,uid,block,level,part):
    pid=state['project']['id'];lid=level['id'];floor=retrieve(session,pid,uid,lid)
    if part=='beams':return dict(kind='beams',rows=floor['beam_register'],slab_thickness_mm=str(floor['thickness']) if floor['thickness'] is not None else '',common_fields=['width_mm','depth_mm'])
    vertical=applicable(session,pid,uid,lid) or {};height=vertical.get('wall_height_mm','');role='External walls' if part=='external_walls' else 'Internal walls'
    boundaries=perimeter(floor['capture'])
    if not boundaries:
        candidates=[lid]
        source=vertical.get('layout_source_node_id')
        if source is not None and session.execute(text("SELECT id FROM protrade_project_node WHERE id=:source AND project_id=:pid AND user_id=:uid AND parent_id=:bid AND node_type='level'"),dict(source=source,pid=pid,uid=uid,bid=block['id'])).scalar():candidates.append(source)
        from .boq_measurement_engine import footprint_references
        for owner in candidates:
            saved=list(session.execute(text("SELECT id,data FROM protrade_boq_geometry WHERE project_id=:pid AND user_id=:uid AND node_id=:nid AND data ? 'footprint' ORDER BY id"),dict(pid=pid,uid=uid,nid=owner)).mappings())
            if len(saved)>1:raise ValueError('Multiple perimeter sources require review.')
            if saved:
                footprint=saved[0]['data']['footprint'];points,refs=footprint_references(footprint['labels'])
                for i,ref in enumerate(refs):
                    segment=next((r for r in footprint['segments'] if r['reference']==ref),None)
                    if segment:boundaries.append(dict(key='perimeter:'+edge(points[i],points[(i+1)%len(points)]),reference=ref,length_mm=str(segment.get('length_mm') or ''),perimeter_reference=edge(points[i],points[(i+1)%len(points)]),source_segment_id=segment['id'],length_mode='perimeter',height_mode='level'))
                break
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
            s=deepcopy(section)
            if s.get('operation','add')!='add':
                if section_quantities(s,record['data'].get('heights',{}))['volume'] is not None:sections.append(s);declared_deductions=True
                else:missing_deductions.append('Declared deduction '+str(s.get('reference') or s['id'])+' has incomplete dimensions; it remains unresolved.')
                continue
            if s.get('length_mode')=='perimeter' and s.get('perimeter_reference') in boundary_by_ref:s['length_mm']=boundary_by_ref[s['perimeter_reference']]['length_mm']
            if s.get('height_mode')=='level':s['height_mm']=height
            if s.get('height_reference'):s['height_mm']=record['data'].get('heights',{}).get(s['height_reference'],s.get('height_mm',''))
            elif not s.get('height_mm'):s['height_mm']=height
            rows.append(dict(key=str(record['id'])+':'+s['id'],reference=s.get('reference') or s['id'],length_mm=str(s.get('length_mm') or ''),height_mm=str(s.get('height_mm') or ''),thickness_mm=str(s.get('width_mm') or ''),geometry_id=record['id'],section_id=s['id'],perimeter_reference=s.get('perimeter_reference'),count=str(s.get('count',1)),shape=s.get('shape','rectangle'),length_mode=s.get('length_mode','actual'),height_mode=s.get('height_mode','level' if not section.get('height_mm') and not section.get('height_reference') else 'actual'),inherited=bool(record.get('inherits_id'))))
            sections.append(s)
    if part=='external_walls':
        existing={r.get('perimeter_reference') or r['reference'] for r in rows}
        for row in boundaries:
            if row['perimeter_reference'] not in existing and row['reference'] not in existing:rows.append(dict(row,height_mm=height,thickness_mm='',count='1'))
    complete=bool(rows) and all(all(r.get(k) not in (None,'') for k in ('length_mm','height_mm','thickness_mm')) for r in rows)
    quantity=sum((section_quantities(dict(shape=r.get('shape','rectangle'),count=r.get('count','1'),length_mm=r['length_mm'],width_mm=r['thickness_mm'],height_mm=r['height_mm']),{})['volume'] for r in rows),Decimal(0)) if complete else None
    # Keep known deductions available even while thickness/other dimensions await capture.
    gross=sum((section_quantities(s,rec['data'].get('heights',{}))['volume'] or Decimal(0) for rec in sources for s in rec['data'].get('sections',[]) if s.get('operation','add')!='add'),Decimal(0))
    if quantity is not None:quantity=quantity-gross if quantity>=gross else None
    return dict(kind=part,rows=rows,height_mm=height,common_fields=['thickness_mm'],quantity_raw=str(quantity) if quantity is not None else None,deduction_volume=str(gross),declared_deductions=declared_deductions,issues=missing_deductions)


def merge_values(editor,capture):
    if not isinstance(capture,dict):raise ValueError('Invalid measurement controls.')
    common=capture.get('common',{});entries=capture.get('rows',{})
    if not isinstance(common,dict) or not isinstance(entries,dict):raise ValueError('Invalid measurement rows.')
    if len(entries)>500:raise ValueError('Use up to 500 measurement rows.')
    known={r['key']:r for r in editor['rows']};result=deepcopy(editor['rows']);by_key={r['key']:r for r in result};changed=False
    fields=('length_mm','width_mm','depth_mm') if editor['kind']=='beams' else ('length_mm','height_mm','thickness_mm')
    for key,entry in entries.items():
        if not isinstance(entry,dict):raise ValueError('Invalid measurement entry.')
        if key not in known:
            if editor['kind']!='internal_walls' or not key.startswith('new:'):raise ValueError('Measurement references changed. Reopen the constituent.')
            uuid.UUID(key[4:]);row=dict(key=key,reference=str(entry.get('reference','')).strip(),length_mm='',height_mm=editor.get('height_mm',''),thickness_mm='',count='1',height_mode='level');result.append(row);by_key[key]=row;changed=True
        if not isinstance(entry,dict):raise ValueError('Invalid measurement entry.')
    for row in result:
        entry=entries.get(row['key'],{});original=deepcopy(row)
        for field in fields:
            raw=entry.get(field)
            if raw in (None,'') and not row.get(field):raw=common.get(field)
            if raw not in (None,''):
                if field=='length_mm' and original.get(field) not in (None,'') and (editor['kind']=='beams' or original.get('length_mode')=='perimeter') and parse_decimal(raw)!=parse_decimal(original[field]):raise ValueError('Use Project Setup to change a retrieved beam/perimeter length.')
                if original.get(field) not in ('',None) and parse_decimal(raw)==parse_decimal(original[field]):row[field]=str(original[field]);continue
                row[field]=number(raw)
                if row[field]!=str(original.get(field) or '') and field=='length_mm':row['length_mode']='actual'
                if row[field]!=str(original.get(field) or '') and field=='height_mm':row['height_mode']='actual'
        if editor['kind']=='internal_walls' and entry.get('reference') is not None:row['reference']=str(entry['reference']).strip()
        if not row.get('reference') or len(row['reference'])>40:raise ValueError('Enter a reference of up to 40 characters.')
        changed|=any(str(row.get(f) or '')!=str(original.get(f) or '') for f in (*fields,'reference'))
    refs=[r['reference'].casefold() for r in result]
    if len(set(refs))!=len(refs):raise ValueError('Use unique wall/beam references.')
    return result,changed


def save(session,state,uid,block,level,part,capture,confirmed):
    pid=state['project']['id'];lid=level['id'];editor=model(session,state,uid,block,level,part);rows,changed=merge_values(editor,capture)
    if not changed:return False
    if confirmed is not True:raise ValueError('Confirm shared measurement changes before saving.')
    if part=='beams':
        old=load(session,pid,uid,lid);data=deepcopy(old['data']) if old else {};layout=retrieve(session,pid,uid,lid)['capture'];layout['network_role']='floor';layout['_workspace_role']='floor'
        vertical=applicable(session,pid,uid,lid) or {}
        if not old and vertical.get('layout_source_node_id') is not None:
            layout['source_level_id']=str(vertical['layout_source_node_id']);layout['source_snapshot']=deepcopy(vertical.get('layout_snapshot') or {})
        for field in ('floor_height_mm','slab_thickness_mm'):
            if vertical.get(field) not in (None,''):layout[field]=vertical[field]
        for row in rows:
            pair=row['key'];a,b=pair.split('|');group=next((g for g in layout.get('beams',[]) if any(edge(p['a'],p['b'])==pair for p in g.get('pairs',[]))),None)
            if group:
                before=deepcopy({k:v for k,v in group.items() if k!='history'})
                target=group.setdefault('pair_dimensions',{}).setdefault(pair,{}) if len(group['pairs'])>1 else group
                target.update(width_mm=row['width_mm'],depth_mm=row['depth_mm'])
                if before!={k:v for k,v in group.items() if k!='history'}:group.setdefault('history',[]).append(before)
                layout.setdefault('structural_distances',{}).setdefault(pair,{})['length_mm']=row['length_mm']
            else:
                key=str(uuid.uuid5(uuid.NAMESPACE_URL,str(pid)+':'+str(lid)+':beam:'+pair))
                save_beam(layout,dict(entry=dict(id=key,pairs=[dict(a=a,b=b)],length_mm=row['length_mm'],width_mm=row['width_mm'],depth_mm=row['depth_mm'])),allow_incomplete=True)
        layout.pop('_workspace_role',None);data['superstructure_capture']=layout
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
            if gid and records[gid].get('inherits_id'):raise ValueError('Edit inherited wall source measurements in Project Setup to preserve their links.')
            data=updates.setdefault(gid,deepcopy(records[gid]['data']) if gid else dict(sections=[],heights={},overlap_reviewed=False))
            sid=row.get('section_id') or str(uuid.uuid5(uuid.NAMESPACE_URL,str(pid)+':'+str(lid)+':'+part+':'+row['key']))
            section=next((s for s in data['sections'] if s['id']==sid),None)
            if section is None:section=dict(id=sid,shape='rectangle',operation='add');data['sections'].append(section)
            before=deepcopy({k:v for k,v in section.items() if k!='history'})
            section.update(reference=row['reference'],count=row.get('count','1'),length_mm=row['length_mm'],width_mm=row['thickness_mm'],height_mm=row['height_mm'])
            if row.get('perimeter_reference'):section['perimeter_reference']=row['perimeter_reference']
            section['length_mode']=row.get('length_mode','actual');section['height_mode']=row.get('height_mode','actual')
            if section['height_mode']=='actual' and row['height_mm']!=str(before.get('height_mm') or ''):section.pop('height_reference',None)
            if before!={k:v for k,v in section.items() if k!='history'}:section.setdefault('history',[]).append(before)
        for gid,data in updates.items():
            validate_data(data)
            params=dict(pid=pid,uid=uid,cid=cid,gid=gid,data=json.dumps(data),sid=str(uuid.uuid4()))
            if gid:session.execute(text('UPDATE protrade_boq_geometry SET data=CAST(:data AS jsonb),revision=revision+1,updated_at=CURRENT_TIMESTAMP WHERE id=:gid AND project_id=:pid AND user_id=:uid'),params)
            else:session.execute(text("INSERT INTO protrade_boq_geometry(project_id,user_id,node_id,structural_id,label,data) VALUES(:pid,:uid,:cid,CAST(:sid AS uuid),'Wall measurements',CAST(:data AS jsonb))"),params)
    return True
