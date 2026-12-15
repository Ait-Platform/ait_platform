"""Read explicit structural inheritance; fill missing fields, never overwrite capture."""
from copy import deepcopy
from decimal import Decimal
from sqlalchemy import text
from .boq_superstructure import load,normalise,refresh_linked_lengths,edge
from .boq_level_heights import applicable,column_clearances
from .boq_measurement_engine import section_quantities
from .project_boq import parse_decimal


def retrieve(session,pid,uid,lid):
    vertical=applicable(session,pid,uid,lid);local=load(session,pid,uid,lid);issues=[];details=[]
    snapshot=(vertical or {}).get('layout_snapshot') or {}
    raw=local['data']['superstructure_capture'] if local else {}
    if raw.get('network_role')=='foundation':raw={}
    capture=normalise(deepcopy(raw or snapshot or {}))
    source=capture.get('source_snapshot') or snapshot
    for kind in ('columns','beams'):
        if not capture.get(kind) and source.get(kind) and not capture.get('retired_'+kind):capture[kind]=deepcopy(source[kind])
    for field in ('slab_area_m2','slab_thickness_mm','floor_height_mm'):
        if capture.get(field) in (None,'') and source.get(field) not in (None,''):capture[field]=source[field]
    for network in ('distances','structural_distances'):
        for pair,distance in source.get(network,{}).items():capture.setdefault(network,{}).setdefault(pair,deepcopy(distance))
    # Recover only missing column fields through their saved footing-group identity.
    from .boq_foundation_quantities import factor
    for group in capture.get('columns',[]):
        gid=group.get('source_geometry_id');group_id=group.get('source_group_id')
        if gid is None or group_id is None:continue
        owned=session.execute(text("SELECT data FROM protrade_boq_geometry WHERE id=:gid AND project_id=:pid AND user_id=:uid AND data ? 'foundation_capture'"),dict(gid=gid,pid=pid,uid=uid)).mappings().first()
        if not owned:issues.append('Column source footing group is unavailable: '+str(group.get('reference','')));continue
        footing=owned['data']['foundation_capture'];matches=[g for g in footing.get('columns',[]) if g.get('id')==group_id];scale=factor(footing.get('unit'))
        if len(matches)==1 and scale:
            for target,origin in (('length_mm','column_length'),('width_mm','column_width')):
                value=parse_decimal(matches[0].get(origin))
                if group.get(target) in (None,'') and value is not None:group[target]=str(value*1000/scale)
            if group.get('quantity') in (None,''):group['quantity']=matches[0].get('count','')
    # Only explicit source identities are eligible for missing-field reuse.
    for kind,fields in (('columns',('quantity','length_mm','width_mm','positions')),('beams',('length_mm','width_mm','depth_mm','pairs'))):
        for group in capture.get(kind,[]):
            matches=[s for s in source.get(kind,[]) if s.get('id')==group.get('id') or group.get('source_geometry_id') is not None and (s.get('source_geometry_id'),s.get('source_group_id'))==(group.get('source_geometry_id'),group.get('source_group_id'))]
            if len(matches)==1:
                for field in fields:
                    if group.get(field) in (None,'',[]):group[field]=deepcopy(matches[0].get(field,''))
    refresh_linked_lengths(capture)
    # Saved floor measurements remain usable when central height capture is incomplete.
    clearances=column_clearances(session,pid,uid,lid,capture)
    formwork=[];column_sections=[]
    quantities={};area=parse_decimal(capture.get('slab_area_m2'))
    thickness=parse_decimal((vertical or {}).get('slab_thickness_mm')) or parse_decimal(capture.get('slab_thickness_mm'))
    for kind in ('columns','beams'):
        values=[]
        for group in capture.get(kind,[]):
            if kind=='columns':
                refs=group.get('positions',[]);count=parse_decimal(group.get('quantity'))
                if refs and count is not None and len(refs)!=count:issues.append('Column count/reference mismatch: '+str(group.get('reference','')));values.append(None);formwork.append(None);continue
                if not refs and count==0:values.append(Decimal(0));formwork.append(Decimal(0));continue
                members=refs or [None]
                for ref in members:
                    height=clearances.get(group['id'],{}).get(ref) if ref else None
                    if not height:
                        height=group.get('height_override_mm')
                        if not height and not capture.get('beams'):
                            floor=parse_decimal((vertical or {}).get('floor_height_mm')) or parse_decimal(capture.get('floor_height_mm'))
                            height=str(floor-thickness) if floor is not None and thickness is not None and floor>=thickness else ''
                    section=dict(shape='rectangle',count='1' if ref else str(count) if count is not None else '',length_mm=group.get('length_mm'),width_mm=group.get('width_mm'),height_mm=height)
                    quantity=section_quantities(section,{})['volume'] if ref or count is not None and count>0 else None
                    perimeter=section_quantities(section,{})['linear'];height_m=parse_decimal(height)
                    face_area=perimeter*height_m/1000 if quantity is not None and perimeter is not None and height_m is not None else None
                    formwork.append(face_area);column_sections.append(section)
                    values.append(quantity);details.append(dict(description=str(ref or group.get('reference','Column group')),quantity=str(quantity) if quantity is not None else 'Missing dimensions/height',unit='m3',estimated=False))
            else:
                pairs=group.get('pairs') or ([dict(a=group['a'],b=group['b'])] if group.get('a') and group.get('b') else [])
                for pair in pairs:
                    distance=capture.get('structural_distances',{}).get(edge(pair['a'],pair['b']),{})
                    section=dict(shape='rectangle',count='1',length_mm=distance.get('length_mm') or group.get('length_mm'),width_mm=group.get('width_mm'),height_mm=group.get('depth_mm'))
                    quantity=section_quantities(section,{})['volume'];values.append(quantity);details.append(dict(description=pair['a']+'-'+pair['b'],quantity=str(quantity) if quantity is not None else 'Missing length/dimensions',unit='m3',estimated=False))
                if not pairs:values.append(None)
        quantities[kind]=sum(values,Decimal(0)) if values and all(v is not None for v in values) else None
    measurements={}
    if column_sections and all(all(s.get(k) not in ('',None) for k in ('length_mm','width_mm','height_mm','count')) for s in column_sections):
        shapes={(Decimal(s['length_mm']),Decimal(s['width_mm']),Decimal(s['height_mm'])) for s in column_sections}
        if len(shapes)==1:
            length,width,height=next(iter(shapes));measurements=dict(count=str(sum((Decimal(s['count']) for s in column_sections),Decimal(0))),length_mm=str(length),width_mm=str(width),height_mm=str(height))
    faces=sum(formwork,Decimal(0)) if formwork and all(v is not None for v in formwork) else None
    return dict(column_formwork=faces,column_measurements=measurements,quantities=quantities,area=area,thickness=thickness,details=details,issues=issues,capture=capture)
