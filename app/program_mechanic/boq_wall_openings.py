"""Wall-local capture over existing opening geometry, never a second schedule store."""
from copy import deepcopy
from decimal import Decimal
import json,uuid
from sqlalchemy import text
from .boq_measurement_engine import number,validate_data

TYPES=('Window','Door','Arch','Ventilation Opening','Other')

def area(section):
    if section.get('opening_area_m2') not in ('',None):return number(section['opening_area_m2'])
    width=number(section.get('length_mm',section.get('width_mm')));height=number(section.get('height_mm'));qty=number(section.get('count',1))
    return width*height*qty/1000000 if all(v is not None for v in (width,height,qty)) else None

def linked(section,wall):
    return bool(section.get('wall_key') and section['wall_key'] in {wall.get('key'),wall.get('geometry_key')}) if section.get('wall_key') else bool(section.get('wall_reference') and section['wall_reference']==wall.get('reference'))

def sections(session,state,uid,level):
    from .boq_opening_schedules import records,ALIASES
    result=[]
    for record in records(session,state,uid,level):
        for section in record['data']['sections']:
            kind=section.get('opening_kind') or ALIASES.get(record['component_name'].strip().casefold())
            if not kind:continue
            row=deepcopy(section);row.update(key=str(record['id'])+':'+section['id'],geometry_id=record['id'],section_id=section['id'],opening_kind=kind)
            result.append(row)
    return result

def summary(session,state,uid,block,level,kind):
    from .boq_master_masonry import model
    editor=model(session,state,uid,block,level,kind);openings=sections(session,state,uid,level);result={}
    adds=[r for r in editor['rows'] if r.get('operation','add')=='add']
    for wall in adds:
        known=[];seen=set();duplicate=False
        for row in openings:
            if not linked(row,wall):continue
            if row['section_id'] in seen:duplicate=True;continue
            seen.add(row['section_id']);known.append(dict(key=row['key'],reference=row.get('reference',''),type=row.get('opening_type') or {'windows':'Window','doors':'Door'}.get(row['opening_kind'],'Other'),width_mm=row.get('length_mm',''),height_mm=row.get('height_mm',''),qty=row.get('count','1'),area_m2=row.get('opening_area_m2',''),removed=row.get('work_status')=='removed'))
        legacy=Decimal(0);ambiguous=duplicate
        for deduction in editor['rows']:
            if deduction.get('operation','add') not in ('deduct','overlap') or deduction.get('work_status')=='removed' or deduction.get('opening_kind') or deduction.get('section_id') in seen:continue
            same_record=deduction.get('geometry_id') and deduction.get('geometry_id')==wall.get('geometry_id') and sum(r.get('geometry_id')==wall.get('geometry_id') for r in adds)==1
            if linked(deduction,wall) or same_record:
                from .boq_constituent_measurements import wall_section
                from .boq_measurement_engine import section_quantities
                value=section_quantities(dict(wall_section(deduction),width_mm='1000'),{})['volume']
                if value is None:ambiguous=True
                else:legacy+=value
            elif not deduction.get('wall_key') and not deduction.get('wall_reference'):ambiguous=True
        result[wall['key']]=dict(rows=known,legacy_area=str(legacy),ambiguous=ambiguous)
    result['__references__']=[dict(key=row['key'],reference=row.get('reference','')) for row in openings]
    return result

def save(session,state,uid,block,level,kind,master,entries,prior):
    """Called inside the existing Master Save transaction, after its registry write."""
    from .boq_master_masonry import model
    key=master.get('members',{}).get(str(level['id'])) or 'master:'+master['id']
    editor=model(session,state,uid,block,level,kind)
    wall=next((r for r in editor['rows'] if r['key']==key),None)
    if wall and wall.get('work_status')=='removed':raise ValueError('Removed walls cannot receive new opening edits.')
    if not wall:raise ValueError('Saved wall identity is unavailable; no opening was changed.')
    if not isinstance(entries,list) or len(entries)>200:raise ValueError('Use up to 200 openings per wall.')
    view=summary(session,state,uid,block,level,kind).get(key,{})
    if view.get('ambiguous'):raise ValueError('Existing structural deductions need wall association review before changing openings.')
    existing=sections(session,state,uid,level);known={r['key']:r for r in existing if linked(r,wall)}
    if set(known)-{r.get('key') for r in entries if isinstance(r,dict)}:raise ValueError('Use confirmed Remove; existing opening history must be retained.')
    length,height=number(wall.get('length_mm')),number(wall.get('height_mm'))
    if length is None or height is None:raise ValueError('Save complete wall Length and Height with the openings.')
    gross=length*height/1000000;total=Decimal(view.get('legacy_area','0'));clean=[];refs=set()
    previous_net=number((prior or {}).get('net_area_m2'))
    if (prior or {}).get('wall_area_mode')=='direct' and previous_net is not None:
        old_length,old_height=number(prior.get('length_mm')),number(prior.get('height_mm'))
        captured=sum((area(r) or Decimal(0) for r in known.values() if r.get('work_status')!='removed'),Decimal(0))
        if old_length is None or old_height is None or abs(old_length*old_height/1000000-captured-Decimal(view.get('legacy_area','0'))-previous_net)>Decimal('0.000001'):
            raise ValueError('This historical supplied net area contains unverified deductions. Confirm its wall measurements/deduction associations before adding openings.')
    for entry in entries:
        if not isinstance(entry,dict):raise ValueError('Invalid opening row.')
        identity=str(entry.get('key',''));old=known.get(identity)
        if old is None:
            if not identity.startswith('new:'):raise ValueError('Opening does not belong to the selected wall.')
            uuid.UUID(identity[4:])
        if old and old.get('work_status')=='removed':
            if entry.get('removed') is not True:raise ValueError('Removed opening history cannot be reactivated through ordinary Save.')
            continue
        ref=str(entry.get('reference','')).strip();typ=entry.get('type');qty=number(entry.get('qty'))
        if not ref or len(ref)>40 or ref.casefold() in refs:raise ValueError('Use unique opening references of up to 40 characters, including removed rows.')
        refs.add(ref.casefold())
        if (old is None or ref.casefold()!=str(old.get('reference','')).strip().casefold()) and any(r['key']!=identity and str(r.get('reference','')).strip().casefold()==ref.casefold() for r in existing):raise ValueError(ref+': this opening reference already exists in the selected Block and Level.')
        if old is None and any(r['section_id']==identity[4:] for r in existing):raise ValueError('Opening identity already exists; reopen the wall instead of capturing it again.')
        if typ not in TYPES or qty is None or qty<=0 or qty!=qty.to_integral_value():raise ValueError(ref+': select a type and a positive whole quantity.')
        width,height=number(entry.get('width_mm')),number(entry.get('height_mm'));direct=number(entry.get('area_m2')) if typ in ('Arch','Other') else None
        if direct is None and (width is None or height is None or width<=0 or height<=0):raise ValueError(ref+': supply positive width and height, or a direct total area for an irregular opening.')
        removed=entry.get('removed') is True;value=direct if direct is not None else width*height*qty/1000000
        if value<=0:raise ValueError(ref+': opening area must be positive.')
        if not removed:total+=value
        if old is None and not removed:
            # A dimensional match is a review warning, never assumed spatial overlap.
            for row in editor['rows']:
                if row.get('operation') in ('deduct','overlap') and not row.get('opening_kind') and number(row.get('length_mm'))==width and number(row.get('height_mm'))==height:
                    raise ValueError(ref+': a similar structural deduction exists. Verify association before capturing it again.')
        clean.append((identity,old,dict(reference=ref,opening_kind={'Window':'windows','Door':'doors'}.get(typ,'wall_opening'),opening_type=typ,wall_key=key,wall_reference=wall['reference'],length_mm=str(width) if width is not None else '',height_mm=str(height) if height is not None else '',count=str(qty),opening_area_m2=str(direct) if direct is not None else '',work_status='removed' if removed else (old or {}).get('work_status','new'))))
    if total>gross:raise ValueError(wall['reference']+': openings and retained structural deductions exceed gross wall area.')
    from .boq_opening_schedules import records
    owned={r['id']:r for r in records(session,state,uid,level)};updates={}
    for identity,old,values in clean:
        gid=old.get('geometry_id') if old else None
        if gid:
            record=owned[gid]
            if record.get('inherits_id'):
                expected_type=old.get('opening_type') or {'windows':'Window','doors':'Door'}.get(old['opening_kind'],'Other')
                same=values['reference']==old.get('reference') and values['opening_type']==expected_type and linked(old,wall) and values['work_status']==old.get('work_status','new') and all(number(values[field])==number(old.get(field,1 if field=='count' else None)) for field in ('length_mm','height_mm','count','opening_area_m2'))
                if same:continue
                raise ValueError('Inherited openings require explicit source-association review before editing.')
            data=updates.setdefault(('existing',gid),deepcopy(record['data']))
            section=next(s for s in data['sections'] if s['id']==old['section_id'])
        else:
            if values['work_status']=='removed':continue
            bucket=values['opening_kind'];data=updates.setdefault(('new',bucket),dict(sections=[],heights={},overlap_reviewed=False))
            section=dict(id=identity[4:],shape='rectangle',operation='deduct');data['sections'].append(section)
        before=deepcopy({k:v for k,v in section.items() if k!='history'});section.update(values)
        if before!={k:v for k,v in section.items() if k!='history'}:section.setdefault('history',[]).append(before)
    for (mode,target),data in updates.items():
        validate_data(data)
        params=dict(pid=state['project']['id'],uid=uid,data=json.dumps(data),lid=level['id'])
        if mode=='existing':
            session.execute(text('UPDATE protrade_boq_geometry SET data=CAST(:data AS jsonb),revision=revision+1,updated_at=CURRENT_TIMESTAMP WHERE id=:gid AND project_id=:pid AND user_id=:uid'),dict(params,gid=target))
        else:
            name={'windows':'Windows','doors':'Doors'}.get(target,'Wall Openings')
            cids=session.execute(text("SELECT id FROM protrade_project_node WHERE project_id=:pid AND user_id=:uid AND parent_id=:lid AND node_type='component' AND name=:name"),dict(params,name=name)).scalars().all()
            if len(cids)>1:raise ValueError('Duplicate linked schedule components require review.')
            cid=cids[0] if cids else session.execute(text("INSERT INTO protrade_project_node(project_id,user_id,parent_id,node_type,name,component_category,sort_order) VALUES(:pid,:uid,:lid,'component',:name,'general',10) RETURNING id"),dict(params,name=name)).scalar_one()
            session.execute(text("INSERT INTO protrade_boq_geometry(project_id,user_id,node_id,structural_id,label,data) VALUES(:pid,:uid,:cid,CAST(:sid AS uuid),'Opening measurements',CAST(:data AS jsonb))"),dict(params,cid=cid,sid=str(uuid.uuid4())))
