"""Shared millimetre geometry. No structural specifications or rates are inferred."""
from decimal import Decimal, InvalidOperation
from copy import deepcopy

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


def evaluate_geometry(records):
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
        for patch in data.get('sections', []):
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
        buckets = {name: {m: Decimal(0) for m in METRICS} for name in ('gross', 'overlap', 'deductions')}
        exclusions = set(data.get('far_exclusions', parent['far_exclusions'] if parent else []))
        far = Decimal(0)
        if not sections:
            warnings.append('Incomplete geometry: add measured sections.')
            buckets['gross'] = dict.fromkeys(METRICS)
        for index,section in enumerate(sections):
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
        results[key] = result
        visiting.remove(key)
        return result
    for key in by_id:
        resolve(key)
    return results


register_component_calculator('Foundations',calculate_foundations)
