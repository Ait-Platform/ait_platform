"""Explicit independent copies through existing schedule adapters; no inherited charges."""
from copy import deepcopy
from decimal import Decimal
import json,uuid
from sqlalchemy import text
from .project_boq import compute_project_state

PARTS=('columns','beams','external_walls','internal_walls','suspended_slab','windows','doors','stairs','electrical','plumbing','finishes')

def adapter(kind):
    if kind in ('electrical','plumbing','finishes'):
        from . import boq_service_schedules as module
    elif kind in ('windows','doors'):
        from . import boq_opening_schedules as module
    elif kind in ('external_walls','internal_walls'):
        from . import boq_wall_schedules as module
    elif kind=='stairs':
        from . import boq_staircase_schedules as module
    else:
        from . import boq_structural_schedules as module
    return module

def preceding(block,level):
    n=level.get('construction_level')
    if n is None:raise ValueError('Destination construction-level association is unresolved.')
    return [l for l in block['levels'] if l.get('construction_level') is not None and l['construction_level']<n]

def inherit(session,state,uid,block,source,destination,kinds):
    from .boq_level_heights import applicable
    from .boq_basic_costing import retain_calculated,recalculate_dependents,saved_records
    from .boq_measurement_engine import STRUCTURAL_PROFILES,STRUCTURAL_EXTRA_FIELDS
    pid=state['project']['id'];lid=destination['id']
    if source['id'] not in {l['id'] for l in preceding(block,destination)}:raise ValueError('Select a preceding Level in this Block.')
    if not kinds or set(kinds)-set(PARTS):raise ValueError('Select applicable schedules.')
    vertical=applicable(session,pid,uid,lid) or {};source_vertical=applicable(session,pid,uid,source['id']) or {}
    source_editors={kind:adapter(kind).model(session,state,uid,block,source,kind) for kind in kinds}
    before={r['id']:r['revision'] for r in session.execute(text('SELECT g.id,g.revision FROM protrade_boq_geometry g JOIN protrade_project_node n ON n.id=g.node_id WHERE g.project_id=:pid AND g.user_id=:uid AND (n.id=:lid OR n.parent_id=:lid)'),dict(pid=pid,uid=uid,lid=lid)).mappings()}
    from .boq_superstructure import load
    local_layout=load(session,pid,uid,lid)
    for kind in kinds:
        target=adapter(kind).model(session,state,uid,block,destination,kind)
        # Perimeter placeholders have no saved geometry; permit filling those once.
        occupied=[r for r in target['rows'] if r.get('geometry_id') in before or r.get('section_id') or local_layout and r.get('source') in ('layout','beam','layout_slab')]
        if occupied:raise ValueError(kind.replace('_',' ')+': destination already has measurements. Edit those records instead of duplicating them.')
    if not local_layout and any(k in kinds and source_editors[k]['rows'] for k in ('columns','beams','suspended_slab')):
        from .boq_floor_retrieval import retrieve
        capture=deepcopy(retrieve(session,pid,uid,lid,include_foundation=True)['capture'])
        capture.update(inheritance_disabled=True,network_role='floor')
        session.execute(text("INSERT INTO protrade_boq_geometry(project_id,user_id,node_id,structural_id,label,data) VALUES(:pid,:uid,:lid,CAST(:sid AS uuid),'Independent level measurements',CAST(:data AS jsonb))"),dict(pid=pid,uid=uid,lid=lid,sid=str(uuid.uuid4()),data=json.dumps(dict(superstructure_capture=capture))))
    source_basic=next((r['data']['basic_cost'] for r in saved_records(session,pid,uid) if r['node_id']==source['id']),{})
    wall_links={};slab_links={};copied=[]
    for kind in PARTS:
        if kind not in kinds:continue
        module=adapter(kind);editor=source_editors[kind];target=module.model(session,state,uid,block,destination,kind);entries={}
        for old in editor['rows']:
            if old.get('work_status')=='removed':continue
            patch=deepcopy(old);existing=next((r for r in target['rows'] if r['reference']==old['reference']),None);key=existing['key'] if existing else 'new:'+str(uuid.uuid4())
            if kind in STRUCTURAL_PROFILES:
                fields=set(STRUCTURAL_PROFILES[kind]['fields'])|set(STRUCTURAL_EXTRA_FIELDS)|{'reference','work_status','operation','formwork_mode','mesh_enabled','excavation_enabled','a','b','pair','deduction_reference','shape','beam_depth_basis','height_mode','staircase'}
                patch={k:v for k,v in old.items() if k in fields}
                if kind=='columns' and old.get('height_mode')=='level':patch.update(height_mode='level',height_mm=vertical.get('column_height_mm',''))
                if kind=='beams':
                    pair=old.get('pair') or old.get('key','').removeprefix('beam:')
                    a,b=(pair.split('|') if '|' in pair else (old.get('a'),old.get('b')))
                    if not a or not b:raise ValueError('Beam endpoint association is unresolved for '+old['reference']+'.')
                    patch.update(slab_thickness_mm=vertical.get('slab_thickness_mm',''))
                    if key.startswith('new:'):patch.update(a=a,b=b)
                    else:patch.pop('a',None);patch.pop('b',None)
                if kind=='suspended_slab':
                    patch['thickness_mm']=vertical.get('slab_thickness_mm') or patch.get('thickness_mm','')
                    own_outline=session.execute(text("SELECT id FROM protrade_boq_geometry WHERE project_id=:pid AND user_id=:uid AND node_id=:lid AND data ? 'footprint'"),dict(pid=pid,uid=uid,lid=lid)).first()
                    if own_outline and existing and existing.get('area_m2') not in ('',None):patch['area_m2']=existing['area_m2']
                if kind=='stairs' and patch.get('staircase'):
                    if vertical.get('floor_height_mm') not in ('',None):patch['staircase']['floor_height_mm']=str(vertical['floor_height_mm']);patch['staircase']['height_override_mm']=''
                    source_key=patch['staircase'].get('opening_slab_key')
                    linked=slab_links.get(source_key)
                    if not linked:
                        source_slab=next((s for s in editor.get('slab_sources',[]) if s['key']==source_key),None)
                        matches=[s for s in target.get('slab_sources',[]) if source_slab and s['reference']==source_slab['reference']]
                        if len(matches)==1:linked=matches[0]['key']
                    patch['staircase']['opening_slab_key']=linked or ''
                    if patch['staircase'].get('opening_mode')=='deduct' and not patch['staircase']['opening_slab_key']:patch['staircase']['opening_mode']='unresolved'
            elif kind in ('external_walls','internal_walls'):
                patch={k:v for k,v in old.items() if k in ('reference','length_mm','height_mm','thickness_mm','net_area_m2','wall_area_mode','count','operation','work_status','height_mode','shape','plaster_faces','paint_faces')}
                if patch.get('height_mode')=='level':patch['height_mm']=vertical.get('wall_height_mm','')
            elif kind in ('windows','doors'):
                from .boq_opening_schedules import walls
                targets=walls(session,state,uid,block,destination)
                old_key=old.get('wall_key');new_key=wall_links.get(old_key)
                if new_key is None and old_key in {r['key'] for r in targets}:new_key=old_key
                if not new_key:raise ValueError(old['reference']+': destination wall association is missing; inherit/capture its wall first.')
                patch={k:v for k,v in old.items() if k in ('reference','width_mm','height_mm','specification','rate','work_status')};patch['wall_key']=new_key
                count=int(Decimal(str(old.get('count',1))))
                for index in range(count):entries['new:'+str(uuid.uuid4())]=dict(patch,reference=patch['reference']+('-'+str(index+1).zfill(2) if count>1 else ''))
                continue
            else:
                patch={k:v for k,v in old.items() if k in ('reference','description','unit','quantity','rate','quantity_source','work_status','price_source','rate_override')}
                source_quantity=editor['quantity_sources'].get(patch.get('quantity_source','manual'),{})
                if patch.get('quantity_source','manual').startswith('measurement:'):
                    matches=[k for k,v in target['quantity_sources'].items() if v['label']==source_quantity.get('label') and v['unit']==source_quantity.get('unit')]
                    if len(matches)==1:patch['quantity_source']=matches[0]
                    else:patch.update(quantity_source='manual',quantity=source_quantity.get('quantity') or '')
            entries[key]=patch
        if not entries:continue
        # Preserve existing wall placeholders not represented by the source without inventing quantities.
        if kind in ('external_walls','internal_walls','columns','beams','suspended_slab'):
            for row in target['rows']:
                if row.get('reference') not in {r['reference'] for r in entries.values()}:
                    entries[row['key']]={k:v for k,v in row.items() if k in ('reference','net_area_m2','wall_area_mode','plaster_faces','paint_faces','length_mm','width_mm','height_mm','thickness_mm','depth_mm','work_status','height_mode')}
                    if kind=='suspended_slab' and row.get('area_m2') in ('',None):entries[row['key']]['work_status']='removed'
        if kind in ('electrical','plumbing','finishes'):
            for row in target['rows']:
                if row['reference'] not in {r['reference'] for r in entries.values()}:entries[row['key']]=deepcopy(row)
        capture=dict(rows=entries,inherits_id=target.get('inherits_id'))
        module.save(session,state,uid,block,destination,kind,capture,True)
        fresh=module.model(session,state,uid,block,destination,kind)
        for old in editor['rows']:
            matches=[r for r in fresh['rows'] if r['reference']==old['reference']]
            if len(matches)==1:
                if kind in ('external_walls','internal_walls'):
                    wall_links[old['key']]=matches[0]['key']
                    if old.get('perimeter_reference'):wall_links['perimeter:'+old['perimeter_reference']]=matches[0]['key']
                if kind=='suspended_slab':slab_links[old['key']]=matches[0]['key']
        copied.append(kind)
    # Retain provenance on the owned copies. No live parent link: later edits are independent.
    for record in session.execute(text("SELECT id,data,revision FROM protrade_boq_geometry WHERE project_id=:pid AND user_id=:uid AND node_id=:lid AND NOT(data ? 'basic_cost')"),dict(pid=pid,uid=uid,lid=lid)).mappings():
        if record['id'] in before and record['revision']==before[record['id']]:continue
        data=deepcopy(record['data']);data.setdefault('inheritance_copies',[]).append(dict(source_level_id=source['id'],schedules=copied,independent=True,source_height=str(source_vertical.get('floor_height_mm') or '')))
        session.execute(text('UPDATE protrade_boq_geometry SET data=CAST(:data AS jsonb),revision=revision+1 WHERE id=:gid AND project_id=:pid AND user_id=:uid'),dict(gid=record['id'],pid=pid,uid=uid,data=json.dumps(data)))
    for kind in copied:
        current=compute_project_state(pid,uid,session=session)
        source_entry=source_basic.get('constituents',{}).get(kind,{})
        rates={key:dict(rate=value['rate']) for key,value in source_entry.get('overrides',{}).items() if value.get('rate') not in ('',None)}
        retain_calculated(session,current,uid,block,destination,kind,rates)
    current=compute_project_state(pid,uid,session=session);recalculate_dependents(session,current,uid,exclude=(lid,None))
    return copied
