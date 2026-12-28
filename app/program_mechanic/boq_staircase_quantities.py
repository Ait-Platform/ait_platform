"""Straight staircase arrangements using the existing structural section primitives."""
from copy import deepcopy
from decimal import Decimal, ROUND_CEILING
import json

FIELDS=('flight_count','floor_height_mm','height_override_mm','intermediate_landings','tread_depth_mm','preferred_riser_mm','width_mm','waist_thickness_mm','reinforcement_kg_m3','specified_steel_kg','concrete_deduction_m3','formwork_deduction_m2','formwork_m2','opening_area_m2','opening_perimeter_mm')
LANDING=('height_mm','length_mm','width_mm','thickness_mm','formwork_deduction_m2')
FLIGHT=('risers','tread_depth_mm','width_mm','waist_thickness_mm','run_mm','sloping_length_mm','formwork_deduction_m2')

def normalise(raw):
    from .boq_measurement_engine import number
    from .boq_constituent_measurements import wall_decimal
    if isinstance(raw,str):
        try:raw=json.loads(raw)
        except (ValueError,TypeError):raise ValueError('Invalid staircase measurements.')
    if not isinstance(raw,dict):raise ValueError('Invalid staircase measurements.')
    result={}
    for field in FIELDS:
        value=number(wall_decimal(raw.get(field)));result[field]=str(value) if value is not None else ''
    for group,fields in (('landings',LANDING),('flights',FLIGHT)):
        entries=raw.get(group,[])
        if not isinstance(entries,list) or len(entries)>30:raise ValueError('Use up to 20 intermediate landings.')
        result[group]=[]
        for entry in entries:
            if not isinstance(entry,dict):raise ValueError('Invalid staircase arrangement.')
            row={}
            for field in fields:
                value=number(wall_decimal(entry.get(field)));row[field]=str(value) if value is not None else ''
            if group=='landings':
                row['coverage']=entry.get('coverage','legacy')
                if row['coverage'] not in ('legacy','unconfirmed','stairs','slab'):raise ValueError('Confirm whether the landing is counted in stairs or a slab.')
                row['slab_key']=str(entry.get('slab_key',''))[:200]
                if row['coverage']=='slab' and not row['slab_key']:raise ValueError('Select the measured slab containing the landing.')
            result[group].append(row)
    result['riser_mode']=raw.get('riser_mode','legacy')
    if result['riser_mode'] not in ('legacy','automatic','manual'):raise ValueError('Select automatic or manual riser distribution.')
    result['opening_mode']=raw.get('opening_mode','unresolved')
    if result['opening_mode'] not in ('unresolved','already_net','deduct'):raise ValueError('Select how the stairwell opening relates to the slab.')
    result['opening_reference']=str(raw.get('opening_reference','')).strip()[:80]
    result['opening_slab_key']=str(raw.get('opening_slab_key',''))[:200]
    count=number(result['intermediate_landings'])
    if count is not None and (count!=count.to_integral_value() or count>20):raise ValueError('Intermediate landings must be a whole number from 0 to 20.')
    flights=number(result['flight_count'])
    if flights is not None and (flights!=flights.to_integral_value() or not 1<=flights<=21):raise ValueError('Use a whole flight count from 1 to 21.')
    return result


def calculate(element):
    from .boq_measurement_engine import number, structural_quantities
    data=normalise(element['staircase']);missing=[field for field in ('floor_height_mm','intermediate_landings','tread_depth_mm','preferred_riser_mm','width_mm','waist_thickness_mm') if number(data[field]) is None]
    height=number(data['height_override_mm']) or number(data['floor_height_mm'])
    if height is not None and 'floor_height_mm' in missing:missing.remove('floor_height_mm')
    zero=dict.fromkeys(('concrete','steel','formwork','mesh','excavation','demolition','removal'),Decimal(0));arrangement=dict(flights=[],landings=[])
    if number(data['flight_count']) is not None and 'intermediate_landings' in missing:missing.remove('intermediate_landings')
    if missing:return dict(zero,concrete=None,steel=None,formwork=None),['Enter '+', '.join(field.replace('_mm','').replace('_',' ') for field in missing)+'.'],arrangement
    simplified=number(data['flight_count']) is not None
    flights=int(Decimal(data['flight_count'])) if simplified else int(Decimal(data['intermediate_landings']))+1
    count=flights-1
    tread=number(data['tread_depth_mm']);preferred=number(data['preferred_riser_mm']);width=number(data['width_mm']);waist=number(data['waist_thickness_mm'])
    if not all(v>0 for v in (height,tread,preferred,width,waist)):raise ValueError('Staircase height, tread, riser, width and waist thickness must be greater than zero.')
    per_flight=max(2,int((height/flights/preferred).to_integral_value(rounding=ROUND_CEILING)))
    if per_flight>10000:raise ValueError('Review the preferred riser height.')
    target=int((height/preferred).to_integral_value(rounding=ROUND_CEILING))
    distribution=[int(target//flights)+(1 if i<target%flights else 0) for i in range(flights)] if simplified else [per_flight]*flights
    for i,entry in enumerate(data['flights'][:flights]):
        if data['riser_mode']!='automatic' and number(entry.get('risers')) is not None:distribution[i]=int(Decimal(entry['risers']))
    if any(not 2<=r<=10000 for r in distribution):raise ValueError('Each flight needs between 2 and 10000 risers.')
    elevations=[Decimal(0)];issues=[];totals=deepcopy(zero);actual=[];total_risers=0;total_treads=0
    def add(values):
        for key,value in values.items():totals[key]=None if value is None or totals[key] is None else totals[key]+value
    def override(entry,field,default):
        value=number(entry.get(field));return default if value is None else value
    for i in range(max(count,len(data['landings'])) if simplified else count):
        entry=data['landings'][i] if i<len(data['landings']) else {}
        elevation=number(entry.get('height_mm'))
        intermediate=i<count
        if intermediate:
            if elevation is None:elevation=height*Decimal(sum(distribution[:i+1]))/sum(distribution) if simplified else height*Decimal(i+1)/flights
            if elevation<=elevations[-1] or elevation>=height:raise ValueError('Landing heights must increase between the two slab-top levels.')
            elevations.append(elevation)
        length=number(entry.get('length_mm'));lw=number(entry.get('width_mm'));thickness=number(entry.get('thickness_mm'))
        if any(v is not None and v<=0 for v in (length,lw,thickness)):raise ValueError('Landing length, width and thickness must be greater than zero.')
        values,notes=structural_quantities(dict(length_mm=length,width_mm=lw,thickness_mm=thickness,steps='0',reinforcement_kg_m3=data['reinforcement_kg_m3'],formwork_mode='soffit_edges',formwork_deduction_m2=entry.get('formwork_deduction_m2')), 'stairs')
        coverage=entry.get('coverage','unconfirmed' if simplified else 'legacy')
        if coverage=='slab':values=deepcopy(zero)
        elif coverage=='unconfirmed':
            values=dict(zero,concrete=None,steel=None,formwork=None);issues.append('Landing '+str(i+1)+': confirm staircase-only or measured-slab coverage before pricing.')
        add(values)
        if any(v is None for v in (length,lw,thickness)):issues.append('Landing '+str(i+1)+': length, width and thickness required.')
        arrangement['landings'].append(dict(reference='L'+str(i+1).zfill(2),height_mm=str(elevation) if elevation is not None else '',coverage=coverage,slab_key=entry.get('slab_key',''),length_mm=str(length) if length is not None else '',width_mm=str(lw) if lw is not None else '',thickness_mm=str(thickness) if thickness is not None else ''))
    elevations.append(height)
    for i in range(flights):
        entry=data['flights'][i] if i<len(data['flights']) else {};rise=elevations[i+1]-elevations[i]
        risers=Decimal(distribution[i]) if data['riser_mode']=='automatic' else override(entry,'risers',Decimal(distribution[i]))
        if risers!=risers.to_integral_value() or not 2<=risers<=10000:raise ValueError('Each flight needs a whole riser count between 2 and 10000.')
        riser=rise/risers;steps=risers-1;actual.append(riser);total_risers+=int(risers);total_treads+=int(steps)
        going=override(entry,'tread_depth_mm',tread);fw=override(entry,'width_mm',width);ft=override(entry,'waist_thickness_mm',waist)
        if any(v<=0 for v in (going,fw,ft)):raise ValueError('Flight tread, width and waist thickness must be greater than zero.')
        run=number(entry.get('run_mm'))
        if run is None:run=steps*going
        else:
            if run<=0:raise ValueError('Flight horizontal run must be greater than zero.')
            going=run/steps
        slope=number(entry.get('sloping_length_mm'))
        geometric=(rise*rise+run*run).sqrt()
        if slope is None:slope=geometric
        elif slope<rise:raise ValueError('Sloping length cannot be less than flight height.')
        elif abs(slope-geometric)>Decimal('0.01'):issues.append('Flight '+str(i+1)+': architectural slope differs from the calculated rise/run.')
        formed=slope*fw/1000000+risers*riser*fw/1000000
        values,notes=structural_quantities(dict(length_mm=slope,width_mm=fw,thickness_mm=ft,steps=str(steps),step_rise_mm=riser,step_going_mm=going,reinforcement_kg_m3=data['reinforcement_kg_m3'],formwork_mode='manual',formwork_m2=formed,formwork_deduction_m2=entry.get('formwork_deduction_m2')), 'stairs')
        add(values)
        arrangement['flights'].append(dict(reference='F'+str(i+1).zfill(2),risers=str(risers),riser_mm=str(riser),treads=str(steps),run_mm=str(run),sloping_length_mm=str(slope),width_mm=str(fw),waist_thickness_mm=str(ft)))
    uniform=max(actual)-min(actual)<=Decimal('0.01')
    if not uniform:issues.append('Landing heights and flight riser counts do not give a uniform riser; review the architectural arrangement.')
    specified_formwork=number(data['formwork_m2'])
    if specified_formwork is not None:totals['formwork']=specified_formwork
    for metric,field in (('concrete','concrete_deduction_m3'),('formwork','formwork_deduction_m2')):
        deduction=number(data[field]) or Decimal(0)
        if totals[metric] is not None:
            if deduction>totals[metric]:raise ValueError('Staircase '+metric+' deduction exceeds its quantity.')
            totals[metric]-=deduction
    specified=number(data['specified_steel_kg']);allowance=number(data['reinforcement_kg_m3'])
    totals['steel']=specified if specified is not None else totals['concrete']*allowance if totals['concrete'] is not None and allowance is not None else None
    arrangement.update(flight_count=flights,riser_count=total_risers,tread_count=total_treads,uniform_riser_mm=str(height/total_risers) if uniform else 'Review',floor_height_mm=str(height))
    issues.append('Flight side/contact faces and landing junction deductions remain provisional pending verified specifications.')
    if data['opening_mode']=='unresolved':issues.append('Stairwell/slab opening association remains unresolved.')
    return totals,issues,arrangement
