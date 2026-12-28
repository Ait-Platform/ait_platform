"""Simplified staircase capture over existing structural schedule sections."""
from copy import deepcopy
from decimal import Decimal
from . import boq_structural_schedules as schedules
from .boq_level_heights import applicable
from .boq_staircase_quantities import normalise, calculate as arrangements
from .project_boq import fmt_money


def hydrate(session,state,uid,level,editor):
    vertical=applicable(session,state['project']['id'],uid,level['id']) or {};height=vertical.get('floor_height_mm')
    editor.update(staircase_schedule=True,level_height_mm=str(height) if height not in ('',None) else '',fields=[],inherit_sources=editor.get('inherit_sources',[]))
    defaults=normalise(dict(reinforcement_kg_m3='200',floor_height_mm=height))
    editor['defaults']['staircase']=defaults
    for row in editor['rows']:
        if row.get('staircase'):
            row['staircase']=normalise(row['staircase'])
            row['staircase']['floor_height_mm']=str(height) if height not in ('',None) else row['staircase'].get('floor_height_mm','')
    return editor


def model(session,state,uid,block,level,kind='stairs'):
    editor=hydrate(session,state,uid,level,schedules.model(session,state,uid,block,level,'stairs'))
    slabs=schedules.model(session,state,uid,block,level,'suspended_slab')
    editor['slab_sources']=[dict(key=row['key'],reference=row['reference']) for row in slabs['rows'] if row.get('operation','add')=='add' and row.get('work_status')!='removed']
    return editor


def calculate(session,state,uid,block,level,kind='stairs',editor=None):
    editor=editor or model(session,state,uid,block,level)
    rows,issues,details=schedules.calculate(session,state,uid,block,level,'stairs',editor)
    rows=[r for r in rows if r['common_material'] in ('concrete','steel','formwork') or r.get('quantity_raw') not in ('0',None)]
    # Preserve any nonzero legacy work; new staircases show only the three structural materials.
    for row in rows:
        row['basis']='Stair flights and intermediate landings only; provisional engineering allowances.'
    for entry in editor['rows']:
        if entry.get('staircase'):
            quantities,notes,arrangement=arrangements(entry)
            entry['arrangement']={key:[{k:fmt_money(Decimal(v)) if k not in ('reference','coverage','slab_key') and v not in ('','Review') else v for k,v in item.items()} for item in value] if isinstance(value,list) else fmt_money(Decimal(str(value))) if key not in ('uniform_riser_mm',) or value!='Review' else value for key,value in arrangement.items()}
            issues.extend(notes)
    issues=[note for note in issues if not note.startswith(('Verify spatial junction','Straight constant-section','Slab edge formwork'))]
    return rows,list(dict.fromkeys(issues)),details


def preview(session,state,uid,block,level,kind,capture):
    editor=model(session,state,uid,block,level);rows,parent,changed=schedules.merge(editor,capture,'stairs');editor['rows']=rows
    hydrate(session,state,uid,level,editor)
    return calculate(session,state,uid,block,level,editor=editor)


def save(session,state,uid,block,level,kind,capture,confirmed):
    editor=model(session,state,uid,block,level);clean=deepcopy(capture)
    allowed={s['key'] for s in editor['slab_sources']}
    for key,patch in clean.get('rows',{}).items():
        if patch.get('staircase'):
            data=normalise(patch['staircase'])
            data['floor_height_mm']=editor['level_height_mm'] or data['floor_height_mm']
            if data['opening_mode']=='deduct' and (not data['opening_slab_key'] or data['opening_slab_key'] not in allowed):raise ValueError('Select the measured slab containing this stairwell opening.')
            if data['opening_mode']=='deduct' and (not data['opening_area_m2'] or Decimal(data['opening_area_m2'])<=0):raise ValueError('Enter the measured stairwell opening area.')
            from .boq_master_stairs import validate_links
            prior=next((row.get('staircase') for row in editor['rows'] if row['key']==key),None)
            patch['staircase']=validate_links(session,state,uid,block,level,data,prior)
    return schedules.save(session,state,uid,block,level,'stairs',clean,confirmed)


def slab_openings(session,state,uid,block,level,key,element=None):
    """Each permanent staircase section contributes to one explicitly selected slab."""
    from .boq_measurement_engine import number
    area=Decimal(0);perimeter=Decimal(0);issues=[];seen={}
    for row in schedules.model(session,state,uid,block,level,'stairs')['rows']:
        data=row.get('staircase')
        if not data or row.get('work_status')=='removed' or row.get('operation','add')!='add':continue
        data=normalise(data)
        if data['opening_mode']!='deduct' or data['opening_slab_key']!=key:continue
        identity=data['opening_reference'].casefold() or (str(row['section_id'])+':'+str(row.get('member','0')) if row.get('section_id') else row['key'])
        value=number(data['opening_area_m2'])
        if value is None:issues.append(row['reference']+': stairwell opening area required.');continue
        if identity in seen:
            if seen[identity]!=value:raise ValueError('The shared stairwell opening has conflicting areas.')
            continue
        seen[identity]=value
        declared=str((element or {}).get('deduction_reference','')).casefold()
        if declared and declared in (identity,'stairwell:'+identity):
            issues.append(row['reference']+': existing tagged slab deduction retained; stairwell is not deducted twice.');continue
        area+=value;edge=number(data['opening_perimeter_mm'])
        if edge is None:issues.append(row['reference']+': inner stairwell edge formwork is provisional; perimeter is not specified.')
        else:perimeter+=edge
    return area,perimeter,issues
