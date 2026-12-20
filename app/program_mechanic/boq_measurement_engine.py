"""Shared millimetre geometry. No structural specifications or rates are inferred."""
from decimal import Decimal, InvalidOperation
from copy import deepcopy
import re

METRICS = ('linear', 'area', 'volume')
UNIT_METRIC = {'m': 'linear', 'm²': 'area', 'm³': 'volume'}
FOUNDATION_FIELDS = ('concrete_length_mm','concrete_width_mm','concrete_depth_mm',
                     'bar_count','bar_length_mm','bar_mass_kg_m','formed_length_mm',
                     'formed_height_mm','formed_faces','other_displacement_m3')
HEIGHTS = ('floor_to_floor', 'underside_slab', 'underside_beam', 'finished_ceiling')
COMPONENT_SCOPE = {
    'Earthworks': 'Excavation, filling, compaction and soil removal',
    'Foundations': 'Trenches, bases, concrete, steel and formwork',
    'Columns': 'Dimensions, heights, concrete, steel and formwork',
    'Beams': 'Dimensions, concrete, steel and formwork',
    'Floor slabs': 'Concrete, reinforcement, formwork and damp-proofing',
    'Retaining walls': 'Concrete, reinforcement, waterproofing, drainage and backfilling',
    'Roof level': 'Slab, falls, screed, waterproofing, insulation, parapets and drainage',
}
# Extensions receive resolved geometry and explicit specifications; no engineering defaults.
COMPONENT_CALCULATORS = {}
SEGMENT_PROFILES = {
    'strip_concrete': dict(unit='m³',fields=('length_mm','width_mm','thickness_mm'),labels=('Length (mm)','Width (mm)','Thickness (mm)'),result='Volume (m³)'),
    'volume_depth': dict(unit='m³',fields=('length_mm','width_mm','depth_mm'),labels=('Length (mm)','Width (mm)','Depth (mm)'),result='Volume (m³)'),
    'area': dict(unit='m²',fields=('length_mm','width_mm'),labels=('Length (mm)','Width (mm)'),result='Area (m²)'),
    'linear': dict(unit='m',fields=('length_mm',),labels=('Length (mm)',),result='Length (m)'),
}


def footprint_references(labels):
    if not isinstance(labels,str) or len(labels)>400:
        raise ValueError('Enter footprint point labels, for example ABCDE.')
    text=labels.strip().upper()
    points=re.split(r'[\s,;]+',text) if re.search(r'[\s,;]',text) else list(text)
    if not 3<=len(points)<=100 or len(set(points))!=len(points) or any(not re.fullmatch(r'[A-Z][A-Z0-9]{0,7}',p) for p in points):
        raise ValueError('Use 3 to 100 distinct point labels, without repeating the first point.')
    refs=[points[i]+points[(i+1)%len(points)] for i in range(len(points))]
    if len(set(refs))!=len(refs):
        raise ValueError('These point labels produce ambiguous segment references.')
    return points,refs


def segment_activity_profile(component,activity):
    category=component.get('component_category') or ''
    name=(component.get('name') or '').lower()
    if category!='foundation' and 'foundation' not in name and 'footing' not in name:
        return None
    title=(activity.get('activity_name') or '').lower()
    if re.search(r'\b(column|bases?)\b',title):
        return None  # Point bases are not perimeter segments.
    unit=activity.get('unit')
    if re.search(r'formwork|shutter',title):return None  # Faces/contact heights remain in the existing foundation calculator.
    if unit=='m³':return 'strip_concrete' if 'concrete' in title else 'volume_depth'
    return {'m²':'area','m':'linear'}.get(unit)


def evaluate_footprint(footprint):
    """Shared segment lengths, signed direction capture and activity-owned dimensions."""
    if not isinstance(footprint,dict):raise ValueError('Invalid footprint.')
    points,refs=footprint_references(footprint.get('labels',''))
    segments=footprint.get('segments',[])
    if not isinstance(segments,list) or [s.get('reference') for s in segments if isinstance(s,dict)]!=refs:
        raise ValueError('Footprint segments must follow the point labels and include the closing segment.')
    ids=[s.get('id') for s in segments]
    if any(not isinstance(key,str) or not key or len(key)>80 for key in ids) or len(set(ids))!=len(ids):
        raise ValueError('Footprint segments need permanent distinct identities.')
    lengths={}
    for s in segments:
        lengths[s['id']]=number(s.get('length_mm'))
        for key in ('x_mm','y_mm'):
            raw=s.get(key)
            if raw not in ('',None):
                try:value=Decimal(str(raw))
                except InvalidOperation as exc:raise ValueError('Enter valid signed X/Y dimensions.') from exc
                if not value.is_finite() or abs(value)>Decimal('1e12'):
                    raise ValueError('Enter finite signed X/Y dimensions within 1e12 mm.')
    activities=footprint.get('activities',{})
    if not isinstance(activities,dict) or len(activities)>500:raise ValueError('Invalid activity measurements.')
    quantities={}
    for aid,activity in activities.items():
        if not str(aid).isdigit() or not isinstance(activity,dict) or activity.get('profile') not in SEGMENT_PROFILES:
            raise ValueError('Invalid segment activity.')
        profile=SEGMENT_PROFILES[activity['profile']]
        dims=activity.get('dimensions',{})
        if not isinstance(dims,dict):raise ValueError('Invalid segment dimensions.')
        rows=[]
        for segment in segments:
            dimensions=dims.get(segment['id'],{})
            if not isinstance(dimensions,dict):raise ValueError('Invalid segment dimensions.')
            for field in ('width_mm','thickness_mm','depth_mm'):number(dimensions.get(field))
            values={field:lengths[segment['id']] if field=='length_mm' else number(dimensions.get(field)) for field in profile['fields']}
            missing=[field for field,value in values.items() if value is None or value<=0]
            quantity=None
            if not missing:
                quantity=Decimal(1)
                for value in values.values():quantity*=value/1000
            rows.append(dict(reference=segment['reference'],id=segment['id'],quantity=quantity,missing=missing,**values))
        complete=all(row['quantity'] is not None for row in rows)
        total=sum((row['quantity'] for row in rows),Decimal(0)) if complete else None
        quantities['activity_'+str(aid)]=dict(label=activity.get('name','Activity'),unit=profile['unit'],activity_id=int(aid),
            component_id=activity.get('component_id'),profile=activity['profile'],rows=rows,gross=total,
            overlap=None,deductions=None,net=None,warnings=[row['reference']+': enter '+', '.join(k.replace('_',' ') for k in row['missing']) for row in rows if row['missing']])
    total_length=sum(lengths.values(),Decimal(0))/1000 if all(v is not None and v>0 for v in lengths.values()) else None
    return dict(points=points,references=refs,quantities=quantities,total_length=total_length)


def register_component_calculator(component, calculator, required_specifications=()):
    if component not in COMPONENT_SCOPE or component in COMPONENT_CALCULATORS or not callable(calculator):
        raise ValueError('Register a unique supported component calculator.')
    COMPONENT_CALCULATORS[component] = (calculator, tuple(required_specifications))


def calculate_component(component, geometry, specifications=None):
    plugin = COMPONENT_CALCULATORS.get(component)
    if not plugin:
        return dict(quantities={}, warnings=['Component calculation pending actual BOQ specifications.'])
    calculator, required = plugin
    specifications = specifications or {}
    missing = [key for key in required if specifications.get(key) in (None, '')]
    if missing:
        return dict(quantities={}, warnings=['Missing specifications: '+', '.join(missing)])
    return calculator(geometry, specifications)


def number(value):
    if value is None or value == '':
        return None
    try:
        value = Decimal(str(value))
        if not value.is_finite() or value < 0 or value > Decimal('1e12'):
            raise ValueError('Dimensions must be finite, non-negative and at most 1e12 mm.')
        return value
    except InvalidOperation as exc:
        raise ValueError('Enter a valid dimension.') from exc


def validate_data(data):
    if not isinstance(data, dict) or not isinstance(data.get('sections', []), list):
        raise ValueError('Invalid geometry data.')
    if len(data.get('sections', [])) > 200:
        raise ValueError('Use at most 200 sections per structural element.')
    if data.get('measurement_type','general') not in ('general','foundations'):
        raise ValueError('Select a supported measurement type.')
    if 'footprint' in data:evaluate_footprint(data['footprint'])
    ids = set()
    for section in data.get('sections', []):
        if not isinstance(section, dict):
            raise ValueError('Invalid section.')
        key = section.get('id')
        if not isinstance(key, str) or not key or len(key) > 80 or key in ids:
            raise ValueError('Every section needs a distinct permanent identifier.')
        ids.add(key)
        if section.get('operation', 'add') not in ('add', 'modify', 'deduct', 'overlap'):
            raise ValueError('Invalid section operation.')
        if section.get('shape', 'rectangle') not in ('rectangle', 'triangle', 'circle', 'line'):
            raise ValueError('Select a supported shape; divide other geometry into sections.')
        if section.get('wall_area_mode') not in (None,'direct','calculated'):raise ValueError('Invalid wall area basis.')
        number(section.get('net_area_m2'))
        for name in ('length_mm', 'width_mm', 'height_mm', 'count'):
            number(section.get(name))
        for name in FOUNDATION_FIELDS:
            numeric=number(section.get(name))
            if name in ('bar_count','formed_faces') and numeric is not None and numeric!=numeric.to_integral_value():
                raise ValueError('Bar counts and formed faces must be whole numbers.')
        bars=section.get('bars',[])
        if not isinstance(bars,list) or len(bars)>100:
            raise ValueError('Use at most 100 reinforcement groups per section.')
        for bar in bars:
            if not isinstance(bar,dict):raise ValueError('Invalid reinforcement group.')
            for key in ('bar_count','bar_length_mm','bar_mass_kg_m'):number(bar.get(key))
            count=number(bar.get('bar_count'))
            if count is not None and count!=count.to_integral_value():
                raise ValueError('Bar counts must be whole numbers.')
        if section.get('purpose','trench') not in ('trench','base'):
            raise ValueError('Select a trench or column base.')
        if not isinstance(section.get('reference',''),str) or len(section.get('reference',''))>40:
            raise ValueError('Use a section reference of up to 40 characters.')
        if number(section.get('count', 1)) == 0:
            raise ValueError('Section count must be greater than zero.')
        if section.get('height_reference', '') not in ('',) + HEIGHTS:
            raise ValueError('Invalid height reference.')
        if not isinstance(section.get('classification', ''), str) or len(section.get('classification', '')) > 80:
            raise ValueError('Area classifications must be at most 80 characters.')
    heights = data.get('heights', {})
    if not isinstance(heights, dict):
        raise ValueError('Invalid heights.')
    for key in HEIGHTS:
        number(heights.get(key))
    exclusions = data.get('far_exclusions', [])
    if not isinstance(exclusions, list) or len(exclusions) > 100 or any(not isinstance(x, str) or len(x) > 80 for x in exclusions):
        raise ValueError('Invalid FAR classifications.')
    return data


def section_reference(section, index=0):
    return section.get('reference') or chr(65+(index%26))+chr(65+((index+1)%26))


def calculate_foundations(geometry, specifications=None):
    """Explicit take-off, not structural design. Overlaps are declared sections."""
    definitions={'excavation':('Excavation','m³'),'concrete':('Concrete','m³'),
                 'reinforcement':('Reinforcement','kg'),'formwork':('Formwork','m²'),
                 'backfill':('Backfilling','m³'),'bases':('Column bases','Each')}
    quantities={key:dict(label=label,unit=unit,gross=Decimal(0),overlap=Decimal(0),deductions=Decimal(0),net=None,warnings=[])
                for key,(label,unit) in definitions.items()}
    sections=geometry.get('sections',[])
    for index,s in enumerate(sections):
        if s.get('structural_kind') in STRUCTURAL_PROFILES:
            count=number(s.get('count',1)) or Decimal(1);bucket={'deduct':'deductions','overlap':'overlap'}.get(s.get('operation'),'gross')
            members=[];costed_count=Decimal(0);member_totals={}
            for member_index in range(int(count)):
                member=dict(s,count='1');member.pop('structural_members',None);member.update(s.get('structural_members',{}).get(str(member_index),{}));members.append(structural_quantities(member,s['structural_kind'])[0])
                if member.get('work_status') not in ('retained','removed'):costed_count+=1
            for metric,key in (('concrete','concrete'),('reinforcement','steel'),('formwork','formwork'),('excavation','excavation')):
                values=[m[key] for m in members];total=sum(values,Decimal(0)) if all(v is not None for v in values) else None
                member_totals[metric]=total;q=quantities[metric]
                if total is None:q[bucket]=None;q['warnings'].append(str(s.get('reference','Section'))+': incomplete '+metric+' specifications.')
                elif q[bucket] is not None:q[bucket]+=total
            displacement=number(s.get('other_displacement_m3'));excavation=member_totals['excavation'];concrete=member_totals['concrete']
            backfill=excavation-concrete-displacement*costed_count if all(v is not None for v in (excavation,concrete,displacement)) and excavation>=concrete+displacement*costed_count else None
            if backfill is None:quantities['backfill'][bucket]=None
            elif quantities['backfill'][bucket] is not None:quantities['backfill'][bucket]+=backfill
            if quantities['bases'][bucket] is not None:quantities['bases'][bucket]+=costed_count if s.get('purpose')=='base' else Decimal(0)
            continue
        ref=section_reference(s,index)
        def value(key):return number(s.get(key))
        def product(keys, scale, label):
            values=[value(k) for k in keys]
            if any(v is None for v in values):
                missing=', '.join(k.replace('_',' ') for k,v in zip(keys,values) if v is None)
                return None,ref+': enter '+label+' ('+missing+').'
            result=Decimal(1)
            for v in values:result*=v
            return result/Decimal(scale),None
        count=value('count') or Decimal(1)
        excavation,exc_warning=product(('length_mm','width_mm','height_mm'),'1000000000','trench / base excavation dimensions')
        concrete_keys=('length_mm' if s.get('concrete_follows_segment') is True else 'concrete_length_mm','concrete_width_mm','concrete_depth_mm')
        concrete,con_warning=product(concrete_keys,'1000000000','concrete dimensions')
        reinforcement,bar_warning=product(('bar_count','bar_length_mm','bar_mass_kg_m'),'1000','bar count, length and specified kg/m')
        if s.get('bars'):
            reinforcement=Decimal(0)
            bar_warning=None
            for bar in s['bars']:
                dims=[number(bar.get(k)) for k in ('bar_count','bar_length_mm','bar_mass_kg_m')]
                if any(v is None for v in dims):
                    reinforcement=None
                    bar_warning=ref+': complete each reinforcement group (count, length and specified kg/m).'
                    break
                reinforcement+=dims[0]*dims[1]*dims[2]/1000
        formwork,form_warning=product(('formed_length_mm','formed_height_mm','formed_faces'),'1000000','formed length, height and number of faces')
        displacement=value('other_displacement_m3')
        backfill=None
        back_warning=None
        if excavation is None or concrete is None or displacement is None:
            back_warning=ref+': backfill needs excavation, concrete and other displaced volume (enter 0 if none).'
        elif concrete+displacement>excavation:
            back_warning=ref+': concrete and other displaced volume exceed excavation.'
        else:backfill=excavation-concrete-displacement
        # A non-rectangular legacy shape is never silently treated as a foundation prism.
        if s.get('shape','rectangle')!='rectangle':
            excavation=concrete=backfill=None
            exc_warning=con_warning=back_warning=ref+': divide foundation geometry into rectangular segments.'
        values={'excavation':(excavation,exc_warning),'concrete':(concrete,con_warning),
                'reinforcement':(reinforcement,bar_warning),'formwork':(formwork,form_warning),
                'backfill':(backfill,back_warning),'bases':(Decimal(1) if s.get('purpose')=='base' else Decimal(0),None)}
        bucket={'deduct':'deductions','overlap':'overlap'}.get(s.get('operation'),'gross')
        for key,(v,warning) in values.items():
            q=quantities[key]
            if v is None:q[bucket]=None
            elif q[bucket] is not None:q[bucket]+=v*count
            if warning:q['warnings'].append(warning)
        if concrete is not None and excavation is not None and concrete>excavation:
            quantities['concrete']['warnings'].append(ref+': concrete volume exceeds excavation; check dimensions.')
    for q in quantities.values():
        if not sections or not any(s.get('operation','add')=='add' for s in sections) or geometry.get('invalid_modification'):
            q['gross']=None
            q['warnings'].append('Add complete measured foundation sections.')
        if geometry.get('data',{}).get('overlap_reviewed') is True and all(q[b] is not None for b in ('gross','overlap','deductions')):
            net=q['gross']-q['overlap']-q['deductions']
            if net>=0:q['net']=net
            else:q['warnings'].append('Overlap and deductions exceed gross '+q['label'].lower()+'.')
        else:q['warnings'].append('Net is unavailable until dimensions and overlap review are complete.')
        q['warnings']=list(dict.fromkeys(q['warnings']))
    if not (specifications or {}).get('_subset'):
        for purpose,label in (('trench','Trenches'),('base','Column bases')):
            subset=[s for s in sections if s.get('purpose','trench')==purpose]
            if not subset:continue
            grouped=calculate_foundations(dict(geometry,sections=subset),{'_subset':True})['quantities']
            for key,q in grouped.items():
                if key=='bases':continue
                quantities[purpose+'_'+key]=dict(q,label=label+' / '+q['label'],scope=purpose)
    return dict(quantities=quantities,warnings=[])


def section_quantities(section, heights):
    """Line length or shape boundary; triangle is an explicitly right triangle."""
    if section.get('item_schedule'):
        return dict.fromkeys(('linear','area','volume'),Decimal(0))  # Non-geometric trade quantities use the existing costing evaluator.
    if section.get('structural_kind') in STRUCTURAL_PROFILES:
        plain=dict(section);plain.pop('structural_kind',None)
        values=section_quantities(plain,heights)
        if section.get('area_m2') not in ('',None):values['area']=number(section['area_m2'])
        count=number(section.get('count',1)) or Decimal(1)
        members=[]
        for index in range(int(count)):
            member=dict(section,count='1');member.pop('structural_members',None);member.update(section.get('structural_members',{}).get(str(index),{}))
            members.append(structural_quantities(member,section['structural_kind'])[0]['concrete'])
        values['volume']=sum(members,Decimal(0)) if all(v is not None for v in members) else None
        return values
    if section.get('wall_area_mode')=='direct':
        net=number(section.get('net_area_m2'));thickness=number(section.get('width_mm'))
        return dict(linear=None,area=net,volume=net*thickness/1000 if net is not None and thickness is not None else None)
    l, w, h = (number(section.get(k)) for k in ('length_mm', 'width_mm', 'height_mm'))
    ref = section.get('height_reference')
    if ref:
        h = number(heights.get(ref))
    count = number(section.get('count', 1)) or Decimal(1)
    shape = section.get('shape', 'rectangle')
    area = perimeter = None
    if shape == 'line':
        perimeter = l
    elif shape == 'circle' and l is not None:
        pi = Decimal('3.141592653589793238462643383279502884')
        area, perimeter = pi*l*l/4, pi*l
    elif l is not None and w is not None:
        area = l*w
        perimeter = 2*(l+w)
        if shape == 'triangle':
            area /= 2
            perimeter = l+w+(l*l+w*w).sqrt()
    return {'linear': None if perimeter is None else perimeter*count/1000,
            'area': None if area is None else area*count/1000000,
            'volume': None if area is None or h is None else area*h*count/1000000000}


def evaluate_geometry(records, measurements_only=False):
    """Resolve live inheritance; modifications replace permanent section IDs."""
    by_id = {int(r['id']): r for r in records}
    results, visiting = {}, set()

    def resolve(key):
        if key in results:
            return results[key]
        if key in visiting or key not in by_id:
            raise ValueError('Missing or cyclic geometry inheritance.')
        if len(visiting) >= 64:
            raise ValueError('Geometry inheritance exceeds 64 generations.')
        visiting.add(key)
        row = by_id[key]
        data = validate_data(row['data'])
        parent = resolve(int(row['inherits_id'])) if row.get('inherits_id') else None
        if parent and row['structural_id'] != by_id[int(row['inherits_id'])]['structural_id']:
            raise ValueError('Inherited structural identity differs.')
        sections = deepcopy(parent['sections']) if parent else []
        heights = dict(parent['heights']) if parent else {}
        heights.update({k: v for k, v in data.get('heights', {}).items() if v not in ('', None)})
        warnings = [w for w in parent['warnings'] if w.startswith('Modification target is missing:')] if parent else []
        invalid_modification = parent.get('invalid_modification', False) if parent else False
        patches=data.get('sections', [])
        if 'footprint' in data:
            patches=[dict(id=s['id'],reference=s['reference'],length_mm=s.get('length_mm'),shape='line') for s in data['footprint']['segments']]
        for patch in patches:
            patch = deepcopy(patch)
            if patch.get('operation') == 'modify':
                target = patch.get('target')
                index = next((i for i, s in enumerate(sections) if s['id'] == target), None)
                if index is None:
                    warnings.append('Modification target is missing: select an inherited section.')
                    invalid_modification = True
                    continue
                patch['id'] = target
                patch['operation'] = sections[index].get('operation', 'add')
                sections[index] = patch
            else:
                if any(s['id'] == patch['id'] for s in sections):
                    raise ValueError('Section identifier already exists in inherited geometry.')
                sections.append(patch)
        if measurements_only:
            results[key]=dict(row, sections=sections, heights=heights, warnings=warnings, invalid_modification=invalid_modification)
            visiting.remove(key)
            return results[key]
        buckets = {name: {m: Decimal(0) for m in METRICS} for name in ('gross', 'overlap', 'deductions')}
        exclusions = set(data.get('far_exclusions', parent['far_exclusions'] if parent else []))
        far = Decimal(0)
        if not sections:
            warnings.append('Incomplete geometry: add measured sections.')
            buckets['gross'] = dict.fromkeys(METRICS)
        supplied_walls=[s for s in sections if s.get('operation','add')=='add' and s.get('wall_area_mode')=='direct']
        for index,section in enumerate(sections):
            if supplied_walls and section.get('operation','add') in ('deduct','overlap'):
                target=next((s for s in sections if s.get('operation','add')=='add' and (section.get('wall_reference')==s.get('reference') and section.get('wall_reference') or section.get('wall_key')==s.get('id'))),None)
                if target is None or target.get('wall_area_mode')=='direct':
                    warnings.append('Saved deduction retained but not reapplied to supplied net wall area; verify calculated-wall association.');continue
            values = section_quantities(section, heights)
            op = section.get('operation', 'add')
            bucket = 'gross' if op == 'add' else 'deductions' if op == 'deduct' else 'overlap'
            for metric, value in values.items():
                if value is None:
                    buckets[bucket][metric] = None
                    warnings.append(f"{section_reference(section,index)}: incomplete {metric} dimensions.")
                elif buckets[bucket][metric] is not None:
                    buckets[bucket][metric] += value
            if op == 'add' and section.get('classification', '') not in exclusions:
                far = None if values['area'] is None or far is None else far+values['area']
        if invalid_modification:
            buckets['gross'] = dict.fromkeys(METRICS)
            far = None
        reviewed = data.get('overlap_reviewed') is True
        if not reviewed:
            warnings.append('Overlap review incomplete; net quantity is unavailable. Gross remains the quotation default.')
        net = {}
        for metric in METRICS:
            values = [buckets[b][metric] for b in ('gross', 'overlap', 'deductions')]
            net[metric] = values[0]-values[1]-values[2] if reviewed and all(v is not None for v in values) else None
            if net[metric] is not None and net[metric] < 0:
                warnings.append('Overlaps and deductions exceed gross '+metric+'.')
                net[metric] = None
        top = number(heights.get('floor_to_floor'))
        for name in HEIGHTS[1:]:
            value = number(heights.get(name))
            if top is not None and value is not None and value > top:
                warnings.append(name.replace('_', ' ')+' exceeds floor-to-floor height.')
        if len([s for s in sections if s.get('operation', 'add') == 'add']) > 1:
            warnings.append('Sections are stitched by declared quantities. Check shared boundaries, alignment and overlaps; no spatial intersection is inferred.')
        result = dict(row, sections=sections, heights=heights, **buckets, net=net,
                      far_area=far, far_exclusions=sorted(exclusions), invalid_modification=invalid_modification,
                      warnings=list(dict.fromkeys(warnings)))
        result['measurement_type']=data.get('measurement_type',parent.get('measurement_type','general') if parent else 'general')
        result['foundation']=calculate_foundations(result) if result['measurement_type']=='foundations' else {}
        result['segment_activities']=evaluate_footprint(data['footprint']) if 'footprint' in data else {}
        results[key] = result
        visiting.remove(key)
        return result
    for key in by_id:
        resolve(key)
    return results


register_component_calculator('Foundations',calculate_foundations)


# Structural schedules use these same shape primitives, not another quantity engine.
STRUCTURAL_PROFILES={
 'strip':dict(name='Strip foundations',prefix='SF',fields=['length_mm','width_mm','thickness_mm'],form='auto'),
 'piles':dict(name='Piles',prefix='PL',fields=['diameter_mm','depth_mm'],form='none'),
 'auger_piles':dict(name='Augered piles',prefix='AP',fields=['diameter_mm','depth_mm'],form='none'),
 'footings':dict(name='Column footings',prefix='FT',fields=['length_mm','width_mm','thickness_mm'],form='auto'),
 'raft':dict(name='Raft foundations',prefix='RF',fields=['length_mm','width_mm','thickness_mm'],form=''),
 'columns':dict(name='Columns',prefix='C',fields=['length_mm','width_mm','height_mm'],form='column'),
 'foundation_columns':dict(name='Foundation columns',prefix='C',fields=['length_mm','width_mm','height_mm'],form='column'),
 'beams':dict(name='Beams',prefix='BM',fields=['length_mm','width_mm','depth_mm','slab_thickness_mm'],form='beam'),
 'ground_slab':dict(name='Ground-bearing slab',prefix='GS',fields=['area_m2','thickness_mm'],form='none'),
 'suspended_slab':dict(name='Suspended slab',prefix='SL',fields=['area_m2','thickness_mm'],form='auto'),
 'cantilevers':dict(name='Cantilevers',prefix='CT',fields=['length_mm','width_mm','thickness_mm'],form='auto'),
 'retaining_walls':dict(name='Retaining walls',prefix='RW',fields=['length_mm','width_mm','height_mm'],form='wall'),
 'stairs':dict(name='Concrete stair flights / landings',prefix='ST',fields=['length_mm','width_mm','thickness_mm','step_rise_mm','step_going_mm','steps'],form='stairs'),
}
STRUCTURAL_EXTRA_FIELDS=('schedule_quantity','reinforcement_kg_m3','specified_steel_kg','formed_faces','shuttered_sides','exposed_ends','exposed_edge_length_mm','formwork_m2','mesh_area_m2','mesh_overlap_percent','excavation_length_mm','excavation_width_mm','excavation_depth_mm','concrete_deduction_m3','formwork_deduction_m2','mesh_deduction_m2','excavation_deduction_m3','alteration_concrete_m3','alteration_steel_kg','alteration_formwork_m2','alteration_mesh_m2','alteration_excavation_m3','demolition_quantity_m3','removal_quantity_m3','depth_start_mm','depth_end_mm','slab_thickness_mm')


CONSTRUCTION_CLASSES=('new','existing','alteration','demolition')
ALTERATION_QUANTITIES={'concrete':'alteration_concrete_m3','steel':'alteration_steel_kg','formwork':'alteration_formwork_m2','mesh':'alteration_mesh_m2','excavation':'alteration_excavation_m3'}
DEMOLITION_QUANTITIES={'demolition':'demolition_quantity_m3','removal':'removal_quantity_m3'}


def construction_classification(element):
    """Read older classifications without migrating or changing their saved measurements."""
    value=element.get('work_status','new')
    return {'retained':'existing','altered':'alteration'}.get(value,value)


def structural_quantities(element,kind):
    """A schedule entry may describe an explicit group of identical elements."""
    count=number(element.get('schedule_quantity',1))
    if count is None or count!=count.to_integral_value() or not 1<=count<=1000:
        raise ValueError('Quantity must be a whole number from 1 to 1000.')
    values,issues=_structural_element_quantities(element,kind)
    return {key:value*count if value is not None else None for key,value in values.items()},issues


def _structural_element_quantities(element,kind):
    """Measured straight sections; no spatial intersection or engineering specification inferred."""
    if kind not in STRUCTURAL_PROFILES:raise ValueError('Unknown structural schedule.')
    values={key:number(element.get(key)) for key in set(STRUCTURAL_PROFILES[kind]['fields'])|set(STRUCTURAL_EXTRA_FIELDS)}
    result=dict(concrete=None,steel=None,formwork=None,mesh=None,excavation=None,demolition=Decimal(0),removal=Decimal(0));issues=[]
    classification=construction_classification(element)
    if classification in ('existing','removed'):return dict.fromkeys(result,Decimal(0)),[]
    if classification in ('alteration','demolition'):
        fields=ALTERATION_QUANTITIES if classification=='alteration' else DEMOLITION_QUANTITIES
        specified={metric:number(element.get(field)) for metric,field in fields.items()}
        # Blank unrelated work is excluded; an entirely unspecified scope remains visibly pending.
        has_scope=any(value is not None for value in specified.values())
        scoped=dict.fromkeys(result,Decimal(0))
        for metric,value in specified.items():scoped[metric]=value if value is not None else Decimal(0) if has_scope else None
        if not has_scope:issues.append(str(element.get('reference','Element'))+': specify the '+classification+' work quantities; full element measurements are not charged.')
        return scoped,issues
    if classification!='new':raise ValueError('Select New, Existing, Alteration or Demolition.')
    if kind=='stairs' and element.get('staircase'):
        from .boq_staircase_quantities import calculate as staircase_quantities
        quantities,notes,arrangement=staircase_quantities(element)
        return quantities,notes
    def volume(l,w,h,shape='rectangle',count=1):return section_quantities(dict(shape=shape,length_mm=l,width_mm=w,height_mm=h,count=count),{})['volume']
    l=values.get('length_mm');w=values.get('width_mm');h=values.get('height_mm');t=values.get('thickness_mm');area=values.get('area_m2')
    if kind in ('piles','auger_piles'):result['concrete']=volume(values['diameter_mm'],None,values['depth_mm'],'circle')
    elif kind in ('columns','foundation_columns','retaining_walls'):result['concrete']=volume(l,w,h,element.get('shape','rectangle'))
    elif kind=='beams':
        depth=values['depth_mm'];slab=values['slab_thickness_mm'];basis=element.get('beam_depth_basis','')
        h=depth if basis in ('net','overall_no_slab') else max(depth-slab,Decimal(0)) if basis=='overall_with_slab' and depth is not None and slab is not None else None
        if basis not in ('net','overall_no_slab','overall_with_slab'):issues.append(str(element.get('reference','Beam'))+': specify whether depth includes a coincident slab, excludes the slab, or belongs to a separate beam.')
        result['concrete']=volume(l,w,h)
    elif kind in ('ground_slab','suspended_slab'):result['concrete']=area*t/1000 if area is not None and t is not None else None
    elif kind=='stairs':
        steps=values['steps'];rise=values['step_rise_mm'];going=values['step_going_mm']
        if steps is not None and steps!=steps.to_integral_value():raise ValueError('Use a whole step count; zero represents a landing.')
        waist=volume(l,w,t);wedges=Decimal(0) if steps==0 else volume(going,rise,w,'triangle',steps) if steps is not None else None
        result['concrete']=waist+wedges if waist is not None and wedges is not None else None
        issues.append('Straight constant-section flights/right-angle steps only; curved stairs, winders and flight/landing junctions require measured sections and verified deductions.')
    else:result['concrete']=volume(l,w,t,element.get('shape','rectangle'))
    if kind=='strip' and element.get('legacy_transition'):
        a=values['depth_start_mm'];b=values['depth_end_mm']
        transition=volume(abs(a-b)+2*t,w,t) if a is not None and b is not None and t is not None and a!=b else Decimal(0) if a is not None and b is not None and t is not None else None
        result['concrete']=result['concrete']+transition if result['concrete'] is not None and transition is not None else None
    form=element.get('formwork_mode') or STRUCTURAL_PROFILES[kind]['form']
    if form=='auto':form={'columns':'column','foundation_columns':'column','beams':'beam','suspended_slab':'soffit_edges','cantilevers':'cantilever_beam','footings':'edges','strip':'strip'}.get(kind,STRUCTURAL_PROFILES[kind]['form'])
    if form=='none':result['formwork']=Decimal(0)
    elif form=='column':
        perimeter=section_quantities(dict(shape=element.get('shape','rectangle'),length_mm=l,width_mm=w,count='1'),{})['linear']
        result['formwork']=perimeter*h/1000 if perimeter is not None and h is not None else None
    elif form=='beam':result['formwork']=l*(w+2*h)/1000000 if all(v is not None for v in (l,w,h)) else None
    elif form=='cantilever_beam':
        # Cantilever schedule thickness is its exposed depth; Beam schedule uses its resolved depth basis.
        exposed=h if kind=='beams' else number(element.get('depth_mm')) if element.get('depth_mm') not in ('',None) else t
        ends=values['exposed_ends'] if values['exposed_ends'] is not None else Decimal(1)
        if ends!=ends.to_integral_value() or ends>2:raise ValueError('Use zero, one or two exposed beam ends.')
        result['formwork']=l*(2*exposed+w)/1000000+ends*w*exposed/1000000 if all(v is not None for v in (l,w,exposed)) else None
        if values['exposed_ends'] is None:issues.append('Cantilever formwork includes one provisional exposed end; deduct verified support/junction contact areas.')
    elif form=='strip':
        sides=values['shuttered_sides'] if values['shuttered_sides'] is not None else values['formed_faces'] if values['formed_faces'] is not None else Decimal(0)
        if sides!=sides.to_integral_value() or sides>2:raise ValueError('Use zero, one or two shuttered strip sides.')
        result['formwork']=Decimal(0) if sides==0 else l*t*sides/1000000 if l is not None and t is not None else None
        if values['shuttered_sides'] is None and values['formed_faces'] is None:issues.append('Strip formwork defaults to zero for casting against excavated ground; specify shuttered sides where required.')
    elif form=='soffit_edges':
        soffit=area if area is not None else section_quantities(dict(shape=element.get('shape','rectangle'),length_mm=number(element.get('length_mm')),width_mm=number(element.get('width_mm')),count='1'),{})['area']
        edge=values['exposed_edge_length_mm']
        if edge is None:
            edge=number(element.get('source_perimeter_mm'))
            if edge is None:
                perimeter=section_quantities(dict(shape=element.get('shape','rectangle'),length_mm=number(element.get('length_mm')),width_mm=number(element.get('width_mm')),count='1'),{})['linear']
                edge=perimeter*1000 if perimeter is not None else None
            issues.append('Slab edge formwork uses the measured gross perimeter provisionally; verify exposed edges and junction deductions.')
        if soffit is not None:
            result['formwork']=soffit+(edge*t/1000000 if edge is not None and t is not None else Decimal(0))
            if edge is None or t is None:issues.append('Slab exposed edge length/thickness is unresolved; only measured soffit area is included provisionally.')
    elif form=='soffit':result['formwork']=area if area is not None else l*w/1000000 if l is not None and w is not None else None
    elif form=='edges':
        perimeter=section_quantities(dict(shape=element.get('shape','rectangle'),length_mm=l,width_mm=w,count='1'),{})['linear']
        result['formwork']=perimeter*t/1000 if perimeter is not None and t is not None else None
    elif form=='wall':result['formwork']=l*h*values['formed_faces']/1000000 if all(v is not None for v in (l,h,values['formed_faces'])) else None
    elif form=='stairs':
        steps=values['steps'];rise=values['step_rise_mm']
        result['formwork']=l*w/1000000+(steps*rise*w/1000000 if steps else Decimal(0)) if l is not None and w is not None and steps is not None and (steps==0 or rise is not None) else None
        issues.append('Stair formwork covers soffit and risers; side/landing contact faces require explicit net formwork or deductions.')
    elif form not in ('','manual'):raise ValueError('Select a valid formwork method.')
    if kind=='footings' and form=='edges':issues.append('Footing edge shuttering is provisional where required; select no formwork for unshuttered faces or apply verified contact deductions.')
    if values['formwork_m2'] is not None and form!='none':result['formwork']=values['formwork_m2']
    if element.get('mesh_enabled'):
        mesh=values['mesh_area_m2'] if values['mesh_area_m2'] is not None else area if area is not None else l*w/1000000 if l is not None and w is not None else None
        overlap=values['mesh_overlap_percent']
        result['mesh']=mesh*(1+(overlap or Decimal(0))/100) if mesh is not None else None
    else:result['mesh']=Decimal(0)
    if element.get('excavation_enabled'):
        if kind in ('piles','auger_piles'):result['excavation']=volume(values['diameter_mm'],None,values['depth_mm'],'circle')
        else:result['excavation']=volume(values['excavation_length_mm'] if values['excavation_length_mm'] is not None else l if kind=='strip' else None,values['excavation_width_mm'],values['excavation_depth_mm'])
    else:result['excavation']=Decimal(0)
    for metric,field in (('concrete','concrete_deduction_m3'),('formwork','formwork_deduction_m2'),('mesh','mesh_deduction_m2'),('excavation','excavation_deduction_m3')):
        deduction=Decimal(0) if metric=='formwork' and form=='none' else values[field] or Decimal(0)
        if result[metric] is not None:
            if deduction>result[metric]:raise ValueError('The '+metric+' deduction exceeds its gross quantity.')
            result[metric]-=deduction
    allowance=values['reinforcement_kg_m3']
    result['steel']=values['specified_steel_kg'] if values['specified_steel_kg'] is not None else result['concrete']*allowance if result['concrete'] is not None and allowance is not None else None
    if result['formwork'] is None and not form:issues.append(str(element.get('reference','Element'))+': select a formwork method or enter measured formed area.')
    if form=='wall' and values['formed_faces'] is None and values['formwork_m2'] is None:issues.append(str(element.get('reference','Wall'))+': formed wall faces or measured formed area is missing.')
    for metric,value in result.items():
        if value is None:issues.append(metric.capitalize()+': missing dimensions or specifications for '+str(element.get('reference','element'))+'.')
    return result,issues
