"""Master capture views over existing masonry sources; quantities use the wall engine."""
from copy import deepcopy
from sqlalchemy import text
from .boq_master_hierarchy import MASTER_PROFILES
from .boq_measurement_engine import number


def model(session,state,uid,block,level,kind,include_master=True):
    pid=state['project']['id'];lid=level['id'];rows=[];issues=[]
    from .boq_level_heights import applicable
    vertical=applicable(session,pid,uid,lid) or {}
    if kind=='foundation_brickwork':
        from .boq_foundation_capture import context
        from .boq_foundation_quantities import factor
        records=context(session,state,uid,block['id'],lid,measurements_only=True)['foundation_records']
        primary=records[0]['data']['foundation_capture'] if records else {}
        primary_scale=factor(primary.get('unit'))
        for record in records:
            capture=record['data']['foundation_capture'];scale=factor(capture.get('unit'))
            if not scale:issues.append('Foundation measurement unit requires confirmation.');continue
            def mm(raw):
                value=number(raw);return str(value*1000/scale) if value is not None else ''
            for side in capture.get('sides',[]):
                start=number(side.get('display_depth_start'));end=number(side.get('display_depth_end'))
                base=number(side.get('thickness'));slab=number(capture.get('slab_thickness'))
                height=(start+end)/2-base-slab if all(value is not None for value in (start,end,base,slab)) and min(start,end)>=base+slab else None
                wall=mm(side.get('brickwork_thickness',capture.get('brickwork_thickness')))
                if not wall and primary_scale and number(primary.get('brickwork_thickness')) is not None:wall=str(number(primary['brickwork_thickness'])*1000/primary_scale)
                rows.append(dict(key='foundation-brickwork:'+str(record['id'])+':'+str(side['id']),source='masonry',geometry_id=record['id'],source_revision=str(record['revision']),reference=side['reference'],length_mm=mm(side.get('horizontal_length',side.get('length'))),height_mm=mm(height),thickness_mm=wall,wall_area_mode='calculated',work_status=side.get('work_statuses',{}).get(kind,'new'),operation='add'))
    else:
        records=[dict(row) for row in session.execute(text("""SELECT g.* FROM protrade_boq_geometry g
            JOIN protrade_project_node n ON n.id=g.node_id AND n.project_id=g.project_id AND n.user_id=g.user_id
            WHERE g.project_id=:pid AND g.user_id=:uid AND n.parent_id=:lid AND n.node_type='component'
            AND lower(trim(n.name))=:name AND g.data ? 'sections' ORDER BY g.id"""),dict(pid=pid,uid=uid,lid=lid,name=MASTER_PROFILES[kind]['name'].lower())).mappings()]
        if records:
            from .boq_geometry import load_geometry
            resolved=load_geometry(session,pid,uid,measurement_ids=[row['id'] for row in records])
            for record in records:
                geometry=resolved[record['id']]
                for section in geometry['sections']:
                    if section.get('opening_kind'):continue
                    height=geometry['heights'].get(section.get('height_reference')) if section.get('height_reference') else vertical.get('wall_height_mm','') if section.get('height_mode')=='level' else section.get('height_mm',vertical.get('wall_height_mm',''))
                    row=deepcopy(section);row.update(key=str(record['id'])+':'+section['id'],source='masonry',geometry_id=record['id'],source_revision=str(record['revision']),section_id=section['id'],reference=section.get('reference') or section['id'],height_mm=height,thickness_mm=section.get('width_mm',section.get('thickness_mm','')),wall_area_mode=section.get('wall_area_mode','calculated'),net_area_m2=section.get('net_area_m2',''))
                    rows.append(row)
    defaults=dict(shape='rectangle',operation='add',work_status='new',wall_area_mode='calculated' if kind=='foundation_brickwork' else 'direct',net_area_m2='',height_mm='' if kind=='foundation_brickwork' else vertical.get('wall_height_mm',''))
    editor=dict(kind=kind,rows=rows,fields=MASTER_PROFILES[kind]['fields'],defaults=defaults,issues=issues,specified_steel=[],columns=[],wall_schedule=True,schedule=True)
    if include_master:
        from .boq_master_register import apply
        editor=apply(session,state,uid,block,level,kind,editor)
    return editor


def calculate(session,state,uid,block,level,kind):
    from .boq_wall_schedules import calculate as wall_calculate
    editor=model(session,state,uid,block,level,kind)
    rows,issues,details=wall_calculate(session,state,uid,block,level,kind,editor=editor)
    issues=list(dict.fromkeys(editor['issues']+issues))
    if kind=='foundation_brickwork':
        rows[0].update(key='foundation:Foundation brickwork|m3',description='Foundation brickwork')
    return rows,issues,details
