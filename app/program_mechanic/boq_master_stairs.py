"""Selected-height staircase capture context over existing schedules and JSON arrangements."""
from copy import deepcopy
from .boq_level_heights import applicable
from .boq_staircase_quantities import normalise
from .boq_measurement_engine import number
from . import boq_structural_schedules as schedules


def slab_sources(session,state,uid,block,level):
    result=[]
    for row in schedules.model(session,state,uid,block,level,'suspended_slab')['rows']:
        face=number(row.get('area_m2'));length,width=number(row.get('length_mm')),number(row.get('width_mm'));thickness=number(row.get('thickness_mm'))
        measured=face is not None and face>0 or length is not None and width is not None and length>0 and width>0
        if row.get('operation','add')=='add' and row.get('work_status')!='removed' and row.get('calc_enabled',True) and measured and thickness is not None and thickness>0:result.append(dict(key=row['key'],reference=row['reference']))
    return result


def context(session,state,uid,block,level):
    height=(applicable(session,state['project']['id'],uid,level['id']) or {}).get('floor_height_mm','')
    defaults=normalise(dict(floor_height_mm=height,flight_count='1',intermediate_landings='0',reinforcement_kg_m3='200',riser_mode='automatic'))
    previous=[];ordered=block['levels'];position=next(i for i,l in enumerate(ordered) if l['id']==level['id'])
    if position:
        prior=ordered[position-1]
        for row in schedules.model(session,state,uid,block,prior,'stairs')['rows']:
            if not row.get('staircase') or row.get('work_status')=='removed':continue
            data=normalise(row['staircase']);data['floor_height_mm']=height;data['height_override_mm']=''
            data.update(opening_mode='unresolved',opening_reference='',opening_slab_key='',opening_area_m2='',opening_perimeter_mm='')
            data['riser_mode']='automatic'
            if not data['flight_count'] and data['intermediate_landings']!='':data['flight_count']=str(int(data['intermediate_landings'])+1)
            for flight in data['flights']:flight.update(sloping_length_mm='',risers='')
            for landing in data['landings']:
                landing['height_mm']=''
                landing.update(coverage='unconfirmed',slab_key='')
            previous.append(dict(reference=row['reference'],level=prior['name'],staircase=data))
    if len(previous)==1:defaults=deepcopy(previous[0]['staircase'])
    return dict(height_mm=height,defaults=defaults,previous=previous,slabs=slab_sources(session,state,uid,block,level))


def validate_links(session,state,uid,block,level,data,prior=None):
    allowed={r['key'] for r in slab_sources(session,state,uid,block,level)}
    prior_landings=(prior or {}).get('landings',[])
    for i,landing in enumerate(data['landings']):
        previous=prior_landings[i] if i<len(prior_landings) else None
        if landing.get('coverage')=='legacy' and (previous is None or any(number(landing.get(key))!=number(previous.get(key)) for key in ('length_mm','width_mm','thickness_mm'))):raise ValueError('Confirm staircase-only or measured-slab coverage for every new or revised landing in the Master Landings modal.')
        if landing.get('coverage')=='slab' and landing.get('slab_key') not in allowed:raise ValueError('Landing slab association must belong to the selected Block and Level.')
    if data['opening_mode']=='deduct' and (data.get('opening_slab_key') not in allowed or number(data.get('opening_area_m2')) in (None,0)):raise ValueError('A stairwell deduction requires an explicitly measured opening area and a slab in this Block and Level.')
    height=(applicable(session,state['project']['id'],uid,level['id']) or {}).get('floor_height_mm','')
    if height not in ('',None):data['floor_height_mm']=str(height)
    return data
