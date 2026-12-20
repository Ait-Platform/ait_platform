"""Read explicit structural inheritance; fill missing fields, never overwrite capture."""
from copy import deepcopy
from decimal import Decimal
from sqlalchemy import text
from .boq_superstructure import load,normalise,refresh_linked_lengths,edge
from .boq_level_heights import applicable,column_clearances
from .boq_measurement_engine import section_quantities
from .project_boq import parse_decimal


def retrieve(session,pid,uid,lid,include_foundation=False,measurements_only=False):
    vertical=applicable(session,pid,uid,lid);local=load(session,pid,uid,lid);issues=[];details=[]
    snapshot=(vertical or {}).get('layout_snapshot') or {}
    raw=local['data']['superstructure_capture'] if local else {}
    if raw.get('network_role')=='foundation' and not include_foundation:raw={}
    capture=normalise(deepcopy(raw or snapshot or {}))
    source={} if capture.get('inheritance_disabled') or capture.get('use_foundation')=='no' else capture.get('source_snapshot') or snapshot
    if not capture.get('footprint_alignment') and source.get('footprint_alignment'):capture['footprint_alignment']=deepcopy(source['footprint_alignment'])
    for kind in ('columns','beams'):
        if not capture.get(kind) and source.get(kind) and not capture.get('retired_'+kind):capture[kind]=deepcopy(source[kind])
    for field in ('slab_area_m2','slab_thickness_mm','floor_height_mm'):
        if not capture.get(field.replace('_m2','').replace('_mm','')+'_override') and capture.get(field) in (None,'') and source.get(field) not in (None,''):capture[field]=source[field]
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
                if target not in group.get('cleared_fields',[]) and group.get(target) in (None,'') and value is not None:group[target]=str(value*1000/scale)
            if group.get('quantity') in (None,''):group['quantity']=matches[0].get('count','')
    # Only explicit source identities are eligible for missing-field reuse.
    for kind,fields in (('columns',('quantity','length_mm','width_mm','positions')),('beams',('length_mm','width_mm','depth_mm','pairs'))):
        for group in capture.get(kind,[]):
            matches=[s for s in source.get(kind,[]) if s.get('id')==group.get('id') or group.get('source_geometry_id') is not None and (s.get('source_geometry_id'),s.get('source_group_id'))==(group.get('source_geometry_id'),group.get('source_group_id'))]
            if len(matches)==1:
                for field in fields:
                    if field not in group.get('cleared_fields',[]) and group.get(field) in (None,'',[]):group[field]=deepcopy(matches[0].get(field,''))
    refresh_linked_lengths(capture)
    if measurements_only:
        thickness=parse_decimal(capture.get('slab_thickness_mm')) if capture.get('slab_thickness_override') else parse_decimal((vertical or {}).get('slab_thickness_mm')) or parse_decimal(capture.get('slab_thickness_mm'))
        register={}
        for group in capture.get('beams',[]):
            pairs=group.get('pairs') or ([dict(a=group['a'],b=group['b'])] if group.get('a') and group.get('b') else [])
            for pair in pairs:
                key=edge(pair['a'],pair['b']);distance=capture.get('structural_distances',{}).get(key,{})
                row=dict(key=key,reference=key.replace('|','-'),group_id=group['id'],a=pair['a'],b=pair['b'],length_mm=distance.get('length_mm') or group.get('length_mm',''),width_mm=group.get('width_mm',''),depth_mm=group.get('depth_mm',''),work_status=group.get('work_status','new'))
                row.update(deepcopy(group.get('pair_dimensions',{}).get(key,{})))
                if key in register and register[key]!=row:raise ValueError('Conflicting beam connection '+key+' requires review.')
                register[key]=row
        alignment=capture.get('footprint_alignment') or source.get('footprint_alignment') or {}
        for pair in list(alignment.get('connections',[]))+list(alignment.get('additional_connections',[])):
            if not pair.get('a') or not pair.get('b'):continue
            key=edge(pair['a'],pair['b'])
            if key in register or key in capture.get('excluded_alignments',[]):continue
            register[key]=dict(key=key,reference=key.replace('|','-'),a=pair['a'],b=pair['b'],length_mm=capture.get('structural_distances',{}).get(key,{}).get('length_mm') or pair.get('length_mm',''),width_mm='',depth_mm='')
        return dict(capture=capture,beam_register=list(register.values()),thickness=thickness,area=parse_decimal(capture.get('slab_area_m2')),issues=issues)
    # Saved floor measurements remain usable when central height capture is incomplete.
    clearances=column_clearances(session,pid,uid,lid,capture)
    formwork=[];column_sections=[];beam_runs={};beam_pending=False
    quantities={};area=parse_decimal(capture.get('slab_area_m2'))
    thickness=parse_decimal(capture.get('slab_thickness_mm')) if capture.get('slab_thickness_override') else parse_decimal((vertical or {}).get('slab_thickness_mm')) or parse_decimal(capture.get('slab_thickness_mm'))
    for kind in ('columns','beams'):
        values=[]
        for group in capture.get(kind,[]):
            if kind=='columns':
                if group.get('work_status') in ('retained','existing','removed') and not group.get('member_dimensions'):values.append(Decimal(0));formwork.append(Decimal(0));continue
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
                    member=group.get('member_dimensions',{}).get(ref,{}) if ref else {}
                    if member.get('work_status',group.get('work_status','new')) in ('retained','existing','removed'):values.append(Decimal(0));formwork.append(Decimal(0));continue
                    section=dict(shape='rectangle',count='1' if ref else str(count) if count is not None else '',length_mm=group.get('length_mm'),width_mm=group.get('width_mm'),height_mm=height)
                    section.update({k:v for k,v in member.items() if k in ('length_mm','width_mm','height_mm') and not (k=='height_mm' and member.get('height_mode')=='level')})
                    quantity=section_quantities(section,{})['volume'] if ref or count is not None and count>0 else None
                    perimeter=section_quantities(section,{})['linear'];height_m=parse_decimal(section['height_mm'])
                    face_area=perimeter*height_m/1000 if quantity is not None and perimeter is not None and height_m is not None else None
                    formwork.append(face_area);column_sections.append(section)
                    values.append(quantity);details.append(dict(description=str(ref or group.get('reference','Column group')),quantity=str(quantity) if quantity is not None else 'Missing dimensions/height',unit='m3',estimated=False))
            else:
                pairs=group.get('pairs') or ([dict(a=group['a'],b=group['b'])] if group.get('a') and group.get('b') else [])
                for pair in pairs:
                    distance=capture.get('structural_distances',{}).get(edge(pair['a'],pair['b']),{})
                    section=dict(shape='rectangle',count='1',length_mm=distance.get('length_mm') or group.get('length_mm'),width_mm=group.get('width_mm'),height_mm=group.get('depth_mm'))
                    section.update({k:v for k,v in member.items() if k in ('length_mm','width_mm','height_mm') and not (k=='height_mm' and member.get('height_mode')=='level')})
                    quantity=section_quantities(section,{})['volume'];values.append(quantity)
                    total_depth=parse_decimal(group.get('depth_mm'));width=parse_decimal(group.get('width_mm'));length=parse_decimal(section['length_mm'])
                    below=max(total_depth-thickness,Decimal(0)) if total_depth is not None and thickness is not None else None
                    key=edge(pair['a'],pair['b']);specific=group.get('pair_dimensions',{}).get(key,{})
                    width=parse_decimal(specific.get('width_mm',group.get('width_mm')));total_depth=parse_decimal(specific.get('depth_mm',group.get('depth_mm')))
                    below=max(total_depth-thickness,Decimal(0)) if total_depth is not None and thickness is not None else None
                    status=specific.get('work_status',group.get('work_status','new'));signature=(length,width,total_depth,status)
                    if key in beam_runs:
                        if beam_runs[key]['signature']!=signature:beam_pending=True;issues.append('Conflicting duplicate beam connection '+key+' requires review.')
                        else:issues.append('Duplicate beam connection '+key+' is counted once.')
                        continue
                    concrete=length*width*below/Decimal('1000000000') if all(v is not None for v in (length,width,below)) else None
                    faces=length*(width+2*below)/Decimal('1000000') if all(v is not None for v in (length,width,below)) else None
                    beam_runs[key]=dict(work_status=status,group_id=group['id'],signature=signature,length_mm=length,width_mm=width,height_mm=below,concrete=concrete,formwork=faces)
                    if thickness is None:issues.append('Slab thickness is missing; beam depth below slab cannot be established for '+key+'.')
                    if below==0:issues.append(key+': no downstand concrete; beam soffit/slab formwork overlap needs review.')
                    missing=[name for name,value in (('length',length),('width',width),('overall depth',total_depth),('slab thickness',thickness)) if value is None]
                    note='Missing '+', '.join(missing) if missing else 'Length '+str(length)+' mm / width '+str(width)+' mm / overall depth '+str(total_depth)+' mm / below slab '+str(below)+' mm'
                    details.append(dict(description='Beam '+key+' / '+note,quantity=str(concrete) if concrete is not None else 'Pending',unit='m3',estimated=bool(missing)))
                if not pairs:values.append(None);beam_pending=True;issues.append('A beam group has no established column connections.')
        quantities[kind]=sum(values,Decimal(0)) if values and all(v is not None for v in values) else None
    # Unmeasured explicit alignment connections retain their known lengths, never assumed dimensions.
    alignment=capture.get('footprint_alignment') or source.get('footprint_alignment') or {}
    connections=list(alignment.get('connections',[]))+list(alignment.get('additional_connections',[]))
    for pair in connections:
        if not pair.get('a') or not pair.get('b'):continue
        key=edge(pair['a'],pair['b'])
        if key in beam_runs or key in capture.get('excluded_alignments',[]):continue
        length=parse_decimal(capture.get('structural_distances',{}).get(key,{}).get('length_mm') or pair.get('length_mm'))
        beam_runs[key]=dict(signature=None,length_mm=length,width_mm=None,height_mm=None,concrete=None,formwork=None)
        issues.append('Alignment '+key+' has no saved beam section dimensions.')
        details.append(dict(description='Alignment '+key+' / length '+(str(length)+' mm' if length is not None else 'required')+'; beam width/depth required',quantity='Pending',unit='m3',estimated=True))
    priced=[r for r in beam_runs.values() if r.get('work_status','new') not in ('retained','existing','removed')]
    beam_volume=sum((r['concrete'] for r in priced),Decimal(0)) if beam_runs and not beam_pending and all(r['concrete'] is not None for r in priced) else None
    beam_faces=sum((r['formwork'] for r in priced),Decimal(0)) if beam_runs and not beam_pending and all(r['formwork'] is not None for r in priced) else None
    beam_measurements={}
    if beam_runs and not beam_pending and all(r['length_mm'] is not None for r in priced) and priced:
        shapes={(r['width_mm'],r['height_mm']) for r in priced}
        if len(shapes)==1:
            width,depth=next(iter(shapes));beam_measurements=dict(count='1',length_mm=str(sum((r['length_mm'] for r in priced),Decimal(0))),width_mm=str(width) if width is not None else '',height_mm=str(depth) if depth is not None else '')
    measurements={}
    if column_sections and all(all(s.get(k) not in ('',None) for k in ('length_mm','width_mm','height_mm','count')) for s in column_sections):
        shapes={(Decimal(s['length_mm']),Decimal(s['width_mm']),Decimal(s['height_mm'])) for s in column_sections}
        if len(shapes)==1:
            length,width,height=next(iter(shapes));measurements=dict(count=str(sum((Decimal(s['count']) for s in column_sections),Decimal(0))),length_mm=str(length),width_mm=str(width),height_mm=str(height))
    faces=sum(formwork,Decimal(0)) if formwork and all(v is not None for v in formwork) else None
    beam_register=[dict(key=key,work_status=r.get('work_status','new'),reference=key.replace('|','-'),group_id=r.get('group_id'),length_mm=str(r['length_mm']) if r['length_mm'] is not None else '',width_mm=str(r['width_mm']) if r['width_mm'] is not None else '',depth_mm=str(r['signature'][2]) if r['signature'] and r['signature'][2] is not None else '') for key,r in beam_runs.items()]
    return dict(beam_register=beam_register,beam_concrete=beam_volume,beam_formwork=beam_faces,beam_measurements=beam_measurements,column_formwork=faces,column_measurements=measurements,quantities=quantities,area=area,thickness=thickness,details=details,issues=issues,capture=capture)


def slab_area(floor,local_geometry):
    """One precedence rule for both the measurement controls and costing."""
    capture=floor['capture']
    if capture.get('slab_area_override'):return floor['area'],None
    local={parse_decimal(r['data'].get('superstructure_capture',{}).get('slab_area_m2')) for r in local_geometry if r['data'].get('superstructure_capture')}
    local.discard(None)
    if len(local)>1:return None,'Conflicting saved slab areas require reconciliation in Project Setup.'
    if local:return next(iter(local)),None
    from .boq_foundation_quantities import explicit_area
    area=explicit_area({},local_geometry)
    return (area if area is not None else floor['area']),None
