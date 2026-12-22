"""One schedule adapter over existing layout, foundation and section records."""
from copy import deepcopy
from decimal import Decimal
import json,uuid
from sqlalchemy import text
from .boq_measurement_engine import STRUCTURAL_PROFILES,STRUCTURAL_EXTRA_FIELDS,structural_quantities,validate_data,number,construction_classification,CONSTRUCTION_CLASSES
from .boq_superstructure import load,edge


def records(session,pid,uid,lid,kind):
    aliases={'stairs':['Concrete staircases','Staircases','Stairs'],'auger_piles':['Augered piles','Auger piles'],'ground_slab':['Ground-bearing slab','Ground slab'],'suspended_slab':['Suspended slab'],'foundation_columns':['Foundation columns']}
    names=[name.casefold() for name in aliases.get(kind,[STRUCTURAL_PROFILES[kind]['name']])]
    return [dict(r) for r in session.execute(text("SELECT g.* FROM protrade_boq_geometry g JOIN protrade_project_node n ON n.id=g.node_id AND n.project_id=g.project_id AND n.user_id=g.user_id WHERE g.project_id=:pid AND g.user_id=:uid AND (n.id=:lid OR n.parent_id=:lid) AND (g.data->>'structural_kind'=:kind OR (NOT(g.data ? 'structural_kind') AND g.data ? 'sections' AND n.node_type='component' AND lower(trim(n.name))=ANY(:names))) AND NOT(g.data ? 'foundation_capture') AND NOT(g.data ? 'superstructure_capture') AND NOT(g.data ? 'basic_cost') ORDER BY g.id"),dict(pid=pid,uid=uid,lid=lid,kind=kind,names=names)).mappings()]


def capture_floor(session,state,uid,lid):
    """Reuse the resolved measurement snapshot within a Master request only."""
    from .boq_floor_retrieval import retrieve
    if not state.get('_capture_only'):return retrieve(session,state['project']['id'],uid,lid,include_foundation=True)
    cache=state.setdefault('_master_floors',{})
    if lid not in cache:cache[lid]=retrieve(session,state['project']['id'],uid,lid,include_foundation=True,measurements_only=True)
    return deepcopy(cache[lid])


def legacy_rows(session,state,uid,block,level,kind,height_context=None):
    from .boq_constituent_measurements import model as legacy
    pid=state['project']['id'];lid=level['id'];rows=[];specified=[];issues=[];capture_only=state.get('_capture_only',False)
    height_context=height_context if height_context is not None else {'measurements_only':capture_only}
    foundation=kind in ('strip','footings','foundation_columns','ground_slab','piles','auger_piles')
    if foundation:
        from .boq_foundation_capture import context
        from .boq_foundation_quantities import factor,footing_quantities,member_column_height
        saved=context(session,state,uid,block['id'],lid,measurements_only=capture_only)['foundation_records']
        for record in saved:
            source_layout=load(session,pid,uid,lid)
            cap=record['data']['foundation_capture'];scale=factor(cap.get('unit'))
            if not scale:issues.append('Foundation unit is unresolved.');continue
            def mm(raw):
                value=number(raw);return str(value*1000/scale) if value is not None else ''
            groups=cap.get('sides',[]) if kind=='strip' else cap.get('columns',[]) if kind in ('footings','foundation_columns') else cap.get('piles',[]) if kind in ('piles','auger_piles') else [cap] if record==saved[0] else []
            scope={'strip':'strip','footings':'footings','foundation_columns':'columns','ground_slab':'slab','piles':'piles','auger_piles':'piles'}[kind]
            spec=cap.get('reinforcement',{}).get(scope,{})
            if not capture_only and spec.get('mode')=='bars':
                values=[]
                for bar in spec.get('groups',[]):
                    values.append([number(bar.get(k)) for k in ('count','length_m','kg_per_m')])
                specified.append(sum((a*b*c for a,b,c in values),Decimal(0)) if values and all(all(v is not None for v in row) for row in values) else None)
            for group in groups:
                if kind in ('piles','auger_piles') and (group.get('kind')=='auger')!=(kind=='auger_piles'):continue
                count=group.get('footing_count',group.get('count',1)) if kind=='footings' else group.get('count',1) if kind in ('foundation_columns','piles','auger_piles') else 1
                if count in ('',None):issues.append('Missing saved element count for '+str(group.get('reference','group')));continue
                try:count=int(count)
                except (ValueError,TypeError):raise ValueError('Resolve the legacy element count before using its schedule.')
                if count<0 or count>100000:raise ValueError('Legacy element count is outside supported limits.')
                for index in range(count):
                    member=str(index);gid=group.get('id','slab');key='foundation:'+str(record['id'])+':'+str(gid)+':'+member
                    ref=group.get('reference','Slab')+('-'+str(index+1).zfill(2) if count>1 else '')
                    if kind=='foundation_columns' and source_layout:
                        matches=[g for g in source_layout['data']['superstructure_capture'].get('columns',[]) if g.get('source_geometry_id')==record['id'] and g.get('source_group_id')==gid]
                        if len(matches)==1 and len(matches[0].get('positions',[]))==count:ref=matches[0]['positions'][index]
                    row=dict(key=key,reference=ref,source='foundation',geometry_id=record['id'],source_revision=str(record['revision']),group_id=gid,member=member,height_mode='level',work_status=group.get('work_statuses',{}).get(kind,group.get('work_status','new')),reinforcement_kg_m3=str(spec.get('kg_per_m3') if spec.get('kg_per_m3') not in (None,'') else 120 if kind=='strip' else 80 if kind in ('footings','piles','auger_piles') else 0 if kind=='ground_slab' else 200),formwork_mode=STRUCTURAL_PROFILES[kind]['form'],operation='add')
                    if kind=='strip':row.update(length_mm=mm(group.get('horizontal_length',group.get('length'))),width_mm=mm(group.get('width')),thickness_mm=mm(group.get('thickness')),depth_start_mm=mm(group.get('display_depth_start')),depth_end_mm=mm(group.get('display_depth_end')),legacy_transition=True)
                    elif kind=='footings':row.update(length_mm=mm(group.get('length')),width_mm=mm(group.get('width')),thickness_mm=mm(group.get('thickness')))
                    elif kind=='foundation_columns':
                        if capture_only:
                            from .boq_foundation_quantities import footing_depth,value as foundation_value
                            h=foundation_value(group.get('column_height')) if group.get('column_height_mode')=='manual' or group.get('column_height_mode') is None and group.get('column_height') not in ('',None) else None
                            if h is None and group.get('column_height_mode')!='manual':
                                dims=[footing_depth(group,cap),foundation_value(cap.get('slab_thickness')),foundation_value(group.get('thickness'))]
                                h=dims[0]-dims[1]-dims[2] if all(v is not None for v in dims) else None
                            if h is not None and h<0:h=None
                            h=member_column_height(group,cap,index,h)
                        else:h=member_column_height(group,cap,index,footing_quantities(group,cap)['column_height'])
                        row.update(length_mm=mm(group.get('column_length')),width_mm=mm(group.get('column_width')),height_mm=mm(h))
                    elif kind in ('piles','auger_piles'):row.update(diameter_mm=mm(group.get('diameter')),depth_mm=mm(group.get('depth')),excavation_enabled=True)
                    else:
                        from .boq_foundation_quantities import explicit_area
                        from .boq_foundation_capture import footprints
                        area=explicit_area(cap,footprints(session,pid,uid,lid))
                        row.update(area_m2=str(area) if area is not None else '',thickness_mm=mm(cap.get('slab_thickness')),mesh_enabled=True,mesh_overlap_percent=str(cap.get('report_inputs',{}).get('mesh_overlap_percent','10')))
                    patch=deepcopy(group.get('structural_overrides',{}).get(kind,{}).get(member,{}))
                    if kind=='foundation_columns' and patch.get('height_mode')=='level':patch.pop('height_mm',None)
                    row.update(patch);rows.append(row)
        return rows,specified,issues
    if kind not in ('columns','beams','suspended_slab'):return rows,specified,issues
    floor=capture_floor(session,state,uid,lid);capture=floor['capture'];old=load(session,pid,uid,lid)
    if capture_only:height_context['capture']=capture
    if kind=='columns':
        from .boq_level_heights import column_clearances
        heights=column_clearances(session,pid,uid,lid,capture)
        for group in capture.get('columns',[]):
            members=group.get('positions') or [str(i) for i in range(int(group['quantity']))]
            for member in members:
                row=dict(key='layout:'+group['id']+':'+member,source='layout',group_id=group['id'],member=member,reference=member if group.get('positions') else group['reference']+'-'+member,length_mm=group.get('length_mm',''),width_mm=group.get('width_mm',''),height_mm=heights.get(group['id'],{}).get(member) or group.get('height_override_mm',''),height_mode='actual' if group.get('height_override_mm') else 'level',reinforcement_kg_m3='200',formwork_mode='column',work_status=group.get('work_status','new'),operation='add')
                member_patch=deepcopy(group.get('member_dimensions',{}).get(member,{}));row.update(member_patch)
                if 'height_mm' in member_patch and member_patch.get('height_mode')!='level':row['height_mode']='actual'
                if row.get('height_mode')=='level':
                    row['height_mm'],height_issue=column_height(session,pid,uid,lid,member,height_context)
                    if height_issue:issues.append(height_issue)
                rows.append(row)
    elif kind=='beams':
        for entry in floor['beam_register']:
            row=dict(entry,beam_depth_basis='overall_with_slab' if level.get('construction_level')!=0 else '',source='beam',key='beam:'+entry['key'],pair=entry['key'],slab_thickness_mm=str(floor['thickness']) if floor['thickness'] is not None else '',reinforcement_kg_m3='200',formwork_mode='beam',operation='add')
            group=next((g for g in capture.get('beams',[]) if g['id']==entry.get('group_id')),None)
            if group:row.update(deepcopy(group.get('pair_dimensions',{}).get(entry['key'],{})))
            rows.append(row)
    else:
        if capture_only:
            from .boq_foundation_capture import footprints
            from .boq_floor_retrieval import slab_area
            area,_=slab_area(floor,footprints(session,pid,uid,lid))
            base=dict(reference='Slab',area_m2=str(area) if area is not None else '',thickness_mm=str(floor['thickness']) if floor['thickness'] is not None else '',work_status=capture.get('slab_work_status','new'))
        else:base=legacy(session,state,uid,block,level,kind)['rows'][0]
        if old or base.get('area_m2') or base.get('thickness_mm'):rows.append(dict(dict(base,key='layout:slab',source='layout_slab',reinforcement_kg_m3='200',formwork_mode='auto',operation='add'),**deepcopy(capture.get('slab_schedule',{}))))
    return rows,specified,issues


def model(session,state,uid,block,level,kind,include_master=True):
    cache=state.setdefault('_master_models',{}) if state.get('_capture_only') else None
    cache_key=(level['id'],kind)
    if cache is not None and not include_master and cache_key in cache:return deepcopy(cache[cache_key])
    capture_only=state.get('_capture_only',False)
    pid=state['project']['id'];lid=level['id'];height_context={'measurements_only':capture_only};rows,specified,issues=legacy_rows(session,state,uid,block,level,kind,height_context)
    owned=records(session,pid,uid,lid,kind)
    resolved_geometry=None;identities=set()
    if owned:
        from .boq_geometry import load_geometry
        resolved_geometry=load_geometry(session,pid,uid,measurement_ids=[r['id'] for r in owned] if capture_only else None)
        for record in owned:
            resolved=resolved_geometry[record['id']]
            for section in resolved['sections']:
                identity=(str(record['structural_id']),section['id'])
                if identity in identities:issues.append('Duplicate structural identity '+section['id']+' is counted once; review its association.');continue
                identities.add(identity)
                count=number(section.get('count',1))
                if count is None or count!=count.to_integral_value() or count<1 or count>1000:raise ValueError('Resolve the legacy section count before using this schedule.')
                for index in range(int(count)):
                    row=deepcopy(section);row.update(key='section:'+str(record['id'])+':'+section['id']+':'+str(index),source='section',geometry_id=record['id'],source_revision=str(record['revision']),section_id=section['id'],member=str(index),original_count=int(count),reference=section.get('reference',STRUCTURAL_PROFILES[kind]['prefix'])+('-'+str(index+1).zfill(2) if count>1 else ''),reinforcement_kg_m3=section.get('reinforcement_kg_m3','0' if kind=='ground_slab' else '200'),work_status=section.get('work_status','new'),operation=section.get('operation','add'),formwork_mode=section.get('formwork_mode',STRUCTURAL_PROFILES[kind]['form']))
                    if resolved['data'].get('measurement_type')=='foundations' and not section.get('structural_kind') and kind in ('strip','footings'):
                        from .boq_measurement_engine import calculate_foundations
                        takeoff=calculate_foundations(dict(sections=[dict(section,count='1')],data=resolved['data']),{'_subset':True})['quantities'] if not capture_only else {}
                        bucket='deductions' if section.get('operation')=='deduct' else 'overlap' if section.get('operation')=='overlap' else 'gross'
                        row.update(excavation_enabled=True,excavation_length_mm=section.get('length_mm',''),excavation_width_mm=section.get('width_mm',''),excavation_depth_mm=section.get('height_mm',''),length_mm=section.get('length_mm','') if section.get('concrete_follows_segment') is True else section.get('concrete_length_mm',''),width_mm=section.get('concrete_width_mm',''),thickness_mm=section.get('concrete_depth_mm',''))
                        if not capture_only and takeoff['reinforcement'][bucket] is not None:row['specified_steel_kg']=str(takeoff['reinforcement'][bucket])
                        if not capture_only and takeoff['formwork'][bucket] is not None:row.update(formwork_mode='manual',formwork_m2=str(takeoff['formwork'][bucket]))
                    if section.get('height_reference'):row['height_mm']=resolved['heights'].get(section['height_reference'],row.get('height_mm',''))
                    if kind=='beams' and not row.get('depth_mm'):
                        if section.get('height_reference'):issues.append(row['reference']+': saved height is a level datum; beam section depth is missing.')
                        else:row['depth_mm']=section.get('height_mm','')
                    if 'thickness_mm' not in row and kind not in ('columns','foundation_columns','retaining_walls','beams','piles','auger_piles'):row['thickness_mm']=row.get('height_mm','')
                    if kind in ('piles','auger_piles'):row.update(diameter_mm=row.get('diameter_mm',row.get('length_mm','')),depth_mm=row.get('depth_mm',row.get('height_mm','')))
                    if kind in ('ground_slab','suspended_slab') and row.get('area_m2') in (None,''):
                        from .boq_measurement_engine import section_quantities
                        area=section_quantities(dict(section,count='1'),{})['area'];row['area_m2']=str(area) if area is not None else ''
                    row.update(deepcopy(section.get('structural_members',{}).get(str(index),{})))
                    if kind in ('columns','foundation_columns') and row.get('height_mode')=='level':row['height_mm'],height_issue=column_height(session,pid,uid,lid,row['reference'],height_context);issues.extend([height_issue] if height_issue else [])
                    rows.append(row)
    for row in rows:
        row.setdefault('shape','circle' if kind in ('piles','auger_piles') else 'rectangle')
        row['work_status']=construction_classification(row)
        if not row.get('formwork_mode'):row['formwork_mode']=STRUCTURAL_PROFILES[kind]['form']
    floor=None
    if kind=='beams':
        floor=capture_floor(session,state,uid,lid)
    if kind=='suspended_slab' and not capture_only:
        for row in rows:
            if row.get('source')=='layout_slab':
                perimeter,edge_issue=slab_perimeter(session,state,uid,block,level)
                if perimeter is not None:row['source_perimeter_mm']=str(perimeter)
                if edge_issue:issues.append(edge_issue)
    column_refs=set()
    if kind=='beams' and not capture_only:
        column_kind='foundation_columns' if level.get('construction_level')==0 else 'columns'
        measured,_,_=legacy_rows(session,state,uid,block,level,column_kind)
        column_refs.update(r['reference'] for r in measured if r.get('work_status')!='removed')
    from .boq_geometry import load_geometry
    for column_kind in (() if capture_only else ('columns','foundation_columns')):
        for record in records(session,pid,uid,lid,column_kind):
            if resolved_geometry is None:resolved_geometry=load_geometry(session,pid,uid)
            for section in resolved_geometry[record['id']]['sections']:
                if section.get('operation','add')!='add':continue
                count=int(number(section.get('count',1)) or 1)
                for index in range(count):
                    member=section.get('structural_members',{}).get(str(index),{})
                    if member.get('work_status',section.get('work_status'))!='removed':column_refs.add(member.get('reference') or section.get('reference','')+('-'+str(index+1).zfill(2) if count>1 else ''))
    sources=[] if capture_only else [dict(id=r['id'],name=r['name']) for r in session.execute(text("SELECT g.id,l.name FROM protrade_boq_geometry g JOIN protrade_project_node n ON n.id=g.node_id AND n.project_id=g.project_id AND n.user_id=g.user_id JOIN protrade_project_node l ON l.id=CASE WHEN n.node_type='level' THEN n.id ELSE n.parent_id END AND l.project_id=g.project_id AND l.user_id=g.user_id WHERE g.project_id=:pid AND g.user_id=:uid AND l.parent_id=:bid AND l.id<>:lid AND g.data->>'structural_kind'=:kind ORDER BY l.sort_order,g.id"),dict(pid=pid,uid=uid,bid=block['id'],lid=lid,kind=kind)).mappings()]
    from .boq_level_heights import applicable
    vertical=applicable(session,pid,uid,lid) or {}
    if kind=='beams':
        for row in rows:row.setdefault('slab_thickness_mm',vertical.get('slab_thickness_mm',''))
    defaults=dict(shape='circle' if kind in ('piles','auger_piles') else 'rectangle',reinforcement_kg_m3='120' if kind=='strip' else '80' if kind=='footings' else '0' if kind=='ground_slab' else '200',formwork_mode=STRUCTURAL_PROFILES[kind]['form'],height_mm=vertical.get('wall_height_mm',''),height_mode='level',slab_thickness_mm=vertical.get('slab_thickness_mm',''),work_status='new',operation='add',beam_depth_basis='overall_with_slab' if kind=='beams' and vertical.get('slab_thickness_mm') not in ('',None) else '',schedule_quantity='1')
    if kind=='suspended_slab' and level.get('construction_level',0)>0:defaults['thickness_mm']=vertical.get('slab_thickness_mm','')
    if kind=='ground_slab' and level.get('construction_level')==0:defaults['thickness_mm']=vertical.get('slab_thickness_mm','')
    if kind=='auger_piles':defaults['excavation_enabled']=True
    if kind=='ground_slab':defaults.update(mesh_enabled=True,mesh_overlap_percent='10')
    fields=list(STRUCTURAL_PROFILES[kind]['fields'])
    if kind in ('columns','foundation_columns'):fields=['width_mm','length_mm','height_mm']
    if kind=='beams':fields=['length_mm','width_mm','depth_mm']
    known_lengths={key:str(value.get('length_mm') or '') for key,value in (floor['capture'] if floor else {}).get('structural_distances',{}).items()}
    editor=dict(known_lengths=known_lengths,defaults=defaults,kind=kind,schedule=True,local_structural=True,fields=fields,rows=rows,common_fields=[],labels={'length_mm':'Centre-to-centre length (mm)' if kind=='beams' else 'Sloping flight / landing length (mm)' if kind=='stairs' else 'Depth (mm)' if kind in ('columns','foundation_columns') else 'Length (mm)','schedule_quantity':'Quantity','steps':'Steps (0 = landing)','width_mm':'Width (mm)'},issues=issues,specified_steel=[str(v) if v is not None else None for v in specified],inherit_sources=sources,inherits_id=owned[0].get('inherits_id') if len(owned)==1 else None,columns=sorted(column_refs),prefix=STRUCTURAL_PROFILES[kind]['prefix'])
    if cache is not None and not include_master:cache[cache_key]=deepcopy(editor)
    if include_master:
        from .boq_master_register import apply
        editor=apply(session,state,uid,block,level,kind,editor)
    return editor



def calculate(session,state,uid,block,level,kind,editor=None):
    from .boq_common_rates import resolve
    editor=editor if editor is not None else model(session,state,uid,block,level,kind);totals=dict.fromkeys(('concrete','steel','formwork','mesh','excavation','demolition','removal'),Decimal(0));issues=list(editor['issues']);details=[];complete={key:0 for key in totals};missing=set();junctions={};intersection_sources=None
    cost_elements=[row for row in editor['rows'] if row.get('calc_enabled',True)]
    calc_bound=len(cost_elements)!=len(editor['rows'])
    for element in cost_elements:
        if kind=='suspended_slab':
            from .boq_staircase_schedules import slab_openings
            opening_area,opening_edge,opening_issues=slab_openings(session,state,uid,block,level,element['key'],element);issues.extend(opening_issues)
            element['linked_opening_area_m2']=str(opening_area);element['linked_opening_edge_mm']=str(opening_edge)
            if opening_area:
                element=deepcopy(element);area=number(element.get('area_m2'))
                if area is not None:
                    if opening_area>area:raise ValueError('Stairwell openings exceed the selected slab area.')
                    element['area_m2']=str(area-opening_area)
                if opening_edge:element['source_perimeter_mm']=str((number(element.get('source_perimeter_mm')) or Decimal(0))+opening_edge)
        if kind=='strip' and element.get('footing_intersections'):
            if intersection_sources is None:
                intersection_sources={row['key']:row for row in model(session,state,uid,block,level,'footings')['rows']}
                from .boq_strip_intersections import legacy_refs
                junctions=legacy_refs(session,state['project']['id'],uid,level['id'],editor['rows'])
            from .boq_strip_intersections import apply as apply_intersections
            element,intersection_notes=apply_intersections(element,junctions,intersection_sources);issues.extend(intersection_notes)
        values,notes=structural_quantities(element,kind);issues.extend(notes)
        sign=-1 if element.get('operation') in ('deduct','overlap') else 1
        for key,value in values.items():
            if value is None:missing.add(key);issues.append(element['reference']+': '+key+' measurements incomplete; excluded from partial total.')
            else:totals[key]+=sign*value;complete[key]+=1
        details.append(dict(description=element['reference'],quantity=str(values['concrete']) if values['concrete'] is not None else 'Missing dimensions',unit='m3',estimated=True))
        details.append(dict(description=element['reference']+' / Formwork',quantity=str(sign*values['formwork']) if values['formwork'] is not None else 'Unresolved formed faces',unit='m2',estimated=True))
    for key in missing:
        if not complete[key]:totals[key]=None
    if not editor['rows']:totals=dict.fromkeys(totals)
    scope_bound=any(construction_classification(r)!='new' for r in cost_elements)
    if editor['specified_steel'] and not scope_bound:
        active=[r for r in cost_elements if r.get('work_status') not in ('retained','removed')]
        if not active:totals['steel']=Decimal(0)
        elif len(active)!=len(editor['rows']) or any(r['source']!='foundation' for r in active):totals['steel']=None;issues.append('Engineer schedule requires allocation to the revised/new elements; enter the verified net steel quantity.')
        else:totals['steel']=sum((Decimal(v) for v in editor['specified_steel']),Decimal(0)) if all(v is not None for v in editor['specified_steel']) else None
    if editor['specified_steel'] and scope_bound and any(construction_classification(r)=='new' and number(r.get('specified_steel_kg')) is None for r in cost_elements):
        totals['steel']=None;issues.append('Allocate the engineer-specified steel schedule to the remaining New elements; no full-schedule or proportional quantity is assumed.')
    common=resolve(session,state['project']['id'],uid,state['project']['shop_id']);rows=[]
    concrete_key={'columns':'column','beams':'beam','suspended_slab':'slab'}.get(kind,'foundation:Concrete|m3' if kind in ('strip','footings','foundation_columns','ground_slab') else 'concrete')
    for material,name,unit in (('concrete','Concrete','m3'),('steel','Reinforcement steel','kg'),('formwork','Formwork','m2'),('mesh','BRC mesh','m2'),('excavation','Excavation','m3'),('demolition','Demolition','m3'),('removal','Removal','m3')):
        quantity=totals[material]
        if quantity is not None and quantity<0:raise ValueError('Schedule deductions exceed the '+material+' quantity.')
        key=concrete_key if material=='concrete' else 'foundation:Reinforcement steel|kg' if material=='steel' and kind in ('strip','footings','foundation_columns','ground_slab') else 'column_formwork' if material=='formwork' and kind=='foundation_columns' else 'foundation:BRC mesh|m2' if material=='mesh' and kind=='ground_slab' else material
        price=common[material]
        if price['ambiguous']:issues.append(name+': select the applicable common Unified Price List source; multiple rates are available.')
        if price['rate'] is None and quantity not in (None,Decimal(0)):issues.append(name+': rate is missing from the common price source; capture it once in Common rates or enter an individual override.')
        row=dict(key=key,description=name,unit=unit,quantity_raw=str(quantity) if quantity is not None else None,rate_raw=price['rate'] or '',common_material=material,project_common_rate=price.get('project_rate',False),basis='Measured structural schedule; provisional engineering allowances and unresolved spatial overlaps',provisional=True,partial_quantity=material in missing)
        if material=='steel' and editor['specified_steel'] and not scope_bound:row['specified_source']=True
        if material=='steel' and (kind!='ground_slab' or totals['steel'] not in (None,Decimal(0))) and cost_elements and not editor['specified_steel'] and all(construction_classification(element)=='new' and number(element.get('specified_steel_kg')) is None for element in cost_elements):
            allowances={number(element.get('reinforcement_kg_m3')) for element in cost_elements}
            row.update(allowance_editable=True,allowance_concrete_key=concrete_key,allowance_volume=str(totals['concrete']) if totals['concrete'] is not None else None,steel_allowance=str(next(iter(allowances))) if len(allowances)==1 and None not in allowances else None)
        if scope_bound or calc_bound or material in ('demolition','removal'):row['classification_bound']=True
        if scope_bound:row['scoped_construction']=True
        row['schedule_quantities']=True
        if material=='concrete':row['measurement_editor']=editor
        if editor['rows'] and (not cost_elements or all(construction_classification(r) in ('existing','removed') for r in cost_elements)):row['excluded_work']=True
        rows.append(row)
    if kind=='strip':issues.append('Declared footing intersections are deducted only after confirmation; unverified intersections and other end/junction allowances remain provisional.')
    issues.append('Verify spatial junction/overlap deductions and excavation coverage against existing earthworks costs. No spatial union, support specification or missing rate is inferred.')
    return rows,list(dict.fromkeys(issues)),details


def merge(editor,capture,kind):
    if not isinstance(capture,dict):raise ValueError('Invalid schedule data.')
    known={r['key']:r for r in editor['rows']};entries=capture.get('rows')
    if not isinstance(entries,dict) or len(entries)>1000:raise ValueError('Use up to 1000 schedule elements per save.')
    incoming=[];changed=False;references=set();allowed=set(editor['fields'])|set(STRUCTURAL_EXTRA_FIELDS)
    for key,patch in entries.items():
        if not isinstance(patch,dict):raise ValueError('Invalid schedule element.')
        base=deepcopy(known.get(key,{}))
        if not base:
            if not key.startswith('new:'):raise ValueError('Schedule source changed. Reopen the constituent.')
            uuid.UUID(key[4:]);base=dict(editor['defaults'],key=key,source='new',reference='')
        before=deepcopy(base)
        if base.get('master_id'):
            for field,val in patch.items():
                if field not in allowed|{'reference','work_status','operation','formwork_mode','mesh_enabled','excavation_enabled','deduction_reference','beam_depth_basis','shape','height_mode','a','b','staircase'}:continue
                old=base.get(field)
                if val==old or val in ('',None) and old in ('',None):continue
                if field in allowed and number(val)==number(old):continue
                raise ValueError('Edit this element or its level override in the Master Register.')
            incoming.append(base);continue
        if kind=='stairs' and patch.get('staircase'):
            from .boq_staircase_quantities import normalise
            base['staircase']=normalise(patch['staircase'])
        for field in allowed:
            if field in patch:
                value=number(patch[field]);base[field]=str(value) if value is not None else ''
        for field in ('reference','work_status','operation','formwork_mode','deduction_reference','beam_depth_basis','shape','height_mode'):
            if field in patch:base[field]=str(patch[field]).strip()
        if base.get('deduction_reference'):
            parts=base['deduction_reference'].upper().split('|');base['deduction_reference']='|'.join(sorted(part.strip() for part in parts))
            if len(base['deduction_reference'])>80:raise ValueError('Use a junction reference of up to 80 characters.')
        if base.get('height_mode','level') not in ('level','actual'):raise ValueError('Select a valid height source.')
        if base.get('shape','rectangle') not in ('rectangle','circle','triangle'):raise ValueError('Select a supported measured section shape.')
        base['work_status']=construction_classification(base)
        if base.get('work_status') not in (*CONSTRUCTION_CLASSES,'removed'):raise ValueError('Select a valid construction status.')
        if base.get('operation') not in ('add','deduct','overlap'):raise ValueError('Select a valid deduction operation.')
        for field in ('mesh_enabled','excavation_enabled'):
            if field in patch:base[field]=patch[field] is True
        ref=base.get('reference','')
        if key in known and ref!=known[key].get('reference'):raise ValueError('Keep the permanent element reference; edit its dimensions or relationships instead.')
        if not ref or len(ref)>(80 if key in known else 40) or ref.casefold() in references:raise ValueError('Use distinct references of up to 40 characters.')
        references.add(ref.casefold())
        if kind=='beams':
            a=str(patch.get('a',base.get('a',''))).strip();b=str(patch.get('b',base.get('b',''))).strip()
            if a or b:
                aliases=editor.get('column_aliases',{ref:ref for ref in editor['columns']})
                if a not in aliases or b not in aliases or aliases[a]==aliases[b]:raise ValueError('Select registered From and To columns, or leave both blank for a measured beam.')
                a,b=aliases[a],aliases[b]
                if base.get('pair') and edge(a,b)!=base['pair']:raise ValueError('Keep the saved beam endpoints; remove and add a different connection.')
                base.update(a=a,b=b,pair=edge(a,b))
                if not base.get('length_mm') and editor['known_lengths'].get(base['pair']):base['length_mm']=editor['known_lengths'][base['pair']]
        if kind in ('columns','foundation_columns') and base.get('height_mode')=='level':base['height_mm']=known[key].get('height_mm','') if key in known else editor['defaults'].get('height_mm','')
        structural_quantities(base,kind)
        if number(base.get('concrete_deduction_m3')) and not base.get('deduction_reference'):raise ValueError('Identify the shared junction reference for a concrete deduction.')
        if before.get('master_id') and base!=before:raise ValueError('Edit this element or its level override in the Master Register.')
        changed|=base!=before;incoming.append(base)
    if set(known)-set(entries):raise ValueError('Keep existing elements and use Remove to retain their source identities.')
    deductions=[r['deduction_reference'].strip().casefold() for r in incoming if r.get('deduction_reference') and number(r.get('concrete_deduction_m3')) and r.get('work_status') not in ('retained','removed')]
    if len(deductions)!=len(set(deductions)):raise ValueError('Deduct a shared junction once only.')
    requested=capture.get('inherits_id') or None
    try:requested=int(requested) if requested else None
    except (ValueError,TypeError):raise ValueError('Select an owned inheritance source.')
    changed|=requested!=editor['inherits_id']
    return incoming,requested,changed


def save(session,state,uid,block,level,kind,capture,confirmed):
    editor=model(session,state,uid,block,level,kind);known={r['key']:r for r in editor['rows']}
    incoming,requested,changed=merge(editor,capture,kind)
    allowed=set(editor['fields'])|set(STRUCTURAL_EXTRA_FIELDS)
    if not changed:return False
    if confirmed is not True:raise ValueError('Confirm changes affecting shared measurements.')
    pid=state['project']['id'];lid=level['id'];layout_record=load(session,pid,uid,lid);layout_data=deepcopy(layout_record['data']) if layout_record else {};layout=None;updates={}
    from .boq_floor_retrieval import retrieve
    for row in incoming:
        if row['key'] in known and row==known[row['key']]:continue
        if row['source']=='foundation':
            gid=row['geometry_id']
            if gid not in updates:updates[gid]=deepcopy(session.execute(text('SELECT data FROM protrade_boq_geometry WHERE id=:gid AND project_id=:pid AND user_id=:uid'),dict(gid=gid,pid=pid,uid=uid)).scalar_one())
            cap=updates[gid]['foundation_capture'];name='sides' if kind=='strip' else 'columns' if kind in ('footings','foundation_columns') else 'piles' if kind in ('piles','auger_piles') else None
            group=next(g for g in cap[name] if g['id']==row['group_id']) if name else cap
            target=group.setdefault('structural_overrides',{}).setdefault(kind,{})
            fields=allowed|{'reference','work_status','operation','formwork_mode','mesh_enabled','excavation_enabled','legacy_transition','deduction_reference','beam_depth_basis','shape','height_mode'}
            patch=target.setdefault(row['member'],{})
            patch.update({k:v for k,v in row.items() if k in fields and v!=known[row['key']].get(k)})
            if kind=='foundation_columns' and row.get('height_mode')=='level':patch.pop('height_mm',None)
            # Single-element legacy sources keep their original authoritative dimensions.
            mapping={'strip':{'length_mm':'horizontal_length','width_mm':'width','thickness_mm':'thickness'},'ground_slab':{'area_m2':'floor_area_m2','thickness_mm':'slab_thickness'}}.get(kind,{})
            from .boq_foundation_quantities import factor
            for source,destination in mapping.items():
                if row.get(source)!=known[row['key']].get(source):
                    raw=row.get(source,'');group[destination]=str(Decimal(raw)*factor(cap['unit'])/1000) if raw not in ('',None) and source!='area_m2' else raw
                    patch.pop(source,None)
            if kind in ('strip','ground_slab') and row.get('work_status')!=known[row['key']].get('work_status'):group.setdefault('work_statuses',{})[kind]=row['work_status']
            if kind=='strip' and row.get('length_mm')!=known[row['key']].get('length_mm'):group['length']=group['horizontal_length']
        elif row['source'] in ('layout','beam','layout_slab'):
            if layout is None:layout=retrieve(session,pid,uid,lid,include_foundation=True)['capture']
            fields=allowed|{'reference','work_status','operation','formwork_mode','mesh_enabled','excavation_enabled','deduction_reference','beam_depth_basis','shape','height_mode'};patch={k:v for k,v in row.items() if k in fields}
            if row['source']=='layout':
                group=next(g for g in layout['columns'] if g['id']==row['group_id']);target=group.setdefault('member_dimensions',{}).setdefault(row['member'],{});target.update({k:v for k,v in patch.items() if v!=known[row['key']].get(k)})
                if row.get('height_mode')=='level':target.pop('height_mm',None)
            elif row['source']=='layout_slab':
                original=known[row['key']]
                if number(row.get('area_m2'))==number(original.get('area_m2')) and original.get('source_perimeter_mm') not in ('',None):layout['slab_outline_area_m2']=row.get('area_m2','')
                elif number(row.get('area_m2'))!=number(original.get('area_m2')):layout.pop('slab_outline_area_m2',None)
                layout.update(slab_area_m2=row.get('area_m2',''),slab_thickness_mm=row.get('thickness_mm',''),slab_work_status=row['work_status'],slab_area_override=True,slab_thickness_override=True,slab_schedule=patch)
            else:
                from .boq_superstructure import save_beam
                pair=row['pair'];a,b=pair.split('|');layout['_workspace_role']='floor'
                group=next((g for g in layout.get('beams',[]) if any(edge(p['a'],p['b'])==pair for p in g.get('pairs',[]))),None)
                if group is None:
                    gid=str(uuid.uuid5(uuid.NAMESPACE_URL,str(pid)+':'+str(lid)+':beam:'+pair))
                    save_beam(layout,dict(entry=dict(id=gid,pairs=[dict(a=a,b=b)],width_mm=row.get('width_mm',''),depth_mm=row.get('depth_mm',''))),allow_incomplete=True)
                    group=next(g for g in layout['beams'] if g['id']==gid)
                group.setdefault('pair_dimensions',{}).setdefault(pair,{}).update(patch)
                distance=layout.setdefault('structural_distances',{}).setdefault(pair,{})
                if row.get('length_mm')!=distance.get('length_mm'):
                    distance.update(length_mm=row.get('length_mm',''),actual_length_mm=row.get('length_mm',''))
                    alignment=layout.get('footprint_alignment',{})
                    for span in alignment.get('spans',[]):
                        if span.get('column_a') and span.get('column_b') and edge(span['column_a'],span['column_b'])==pair:span['actual_length_mm']=row.get('length_mm','')
                    for connection in alignment.get('additional_connections',[]):
                        if edge(connection['a'],connection['b'])==pair:connection['actual_length_mm']=row.get('length_mm','')
                layout.pop('_workspace_role',None)
    for gid,data in updates.items():
        previous=session.execute(text('SELECT data FROM protrade_boq_geometry WHERE id=:gid AND project_id=:pid AND user_id=:uid'),dict(gid=gid,pid=pid,uid=uid)).scalar_one()
        data.setdefault('measurement_history',[]).append(deepcopy({k:v for k,v in previous.items() if k!='measurement_history'}))
        session.execute(text('UPDATE protrade_boq_geometry SET data=CAST(:data AS jsonb),revision=revision+1,updated_at=CURRENT_TIMESTAMP WHERE id=:gid AND project_id=:pid AND user_id=:uid'),dict(data=json.dumps(data),gid=gid,pid=pid,uid=uid))
    if layout is not None:
        layout.setdefault('network_role','floor');layout_data['superstructure_capture']=layout
        params=dict(pid=pid,uid=uid,lid=lid,data=json.dumps(layout_data),sid=str(uuid.uuid4()))
        if layout_record:session.execute(text('UPDATE protrade_boq_geometry SET data=CAST(:data AS jsonb),revision=revision+1,updated_at=CURRENT_TIMESTAMP WHERE id=:gid AND project_id=:pid AND user_id=:uid'),dict(params,gid=layout_record['id']))
        else:session.execute(text("INSERT INTO protrade_boq_geometry(project_id,user_id,node_id,structural_id,label,data) VALUES(:pid,:uid,:lid,CAST(:sid AS uuid),'Structural layout measurements',CAST(:data AS jsonb))"),params)
    save_sections(session,state,uid,block,level,kind,editor,incoming,requested)
    validate_deductions(session,pid,uid,lid)
    return True


def save_sections(session,state,uid,block,level,kind,editor,rows,parent):
    pid=state['project']['id'];lid=level['id'];existing=records(session,pid,uid,lid,kind)
    if parent!=editor['inherits_id']:
        if parent and parent not in {r['id'] for r in editor['inherit_sources']}:raise ValueError('Select a schedule in this Block.')
        if parent and rows:raise ValueError('Start inheritance on an empty schedule to avoid duplicated measurements.')
    new_rows=[r for r in rows if r['source']=='new']
    from .boq_geometry import load_geometry
    resolved=load_geometry(session,pid,uid) if existing else {}
    targets=existing or [None]
    beam_pairs=set()
    for row in rows:
        if kind=='beams' and row.get('pair'):
            if row['pair'] in beam_pairs:raise ValueError('This beam connection or its reverse already exists.')
            beam_pairs.add(row['pair'])
    for record in targets:
        entries=[r for r in rows if r['source']=='section' and record and r['geometry_id']==record['id']]
        if record==targets[0]:entries+=new_rows
        if not entries and not parent and record is None:continue
        data=deepcopy(record['data']) if record else dict(sections=[],heights={},overlap_reviewed=False,structural_kind=kind)
        detached=bool(record and record.get('inherits_id'))
        if detached:data.update(sections=deepcopy(resolved[record['id']]['sections']),heights=deepcopy(resolved[record['id']]['heights']))
        sections={s['id']:s for s in data['sections']}
        for row in entries:
            sid=row.get('section_id') or row['key'][4:]
            section=sections.setdefault(sid,dict(id=sid,count='1',shape='circle' if kind in ('piles','auger_piles') else 'rectangle',operation='add'))
            before=deepcopy({k:v for k,v in section.items() if k!='history'})
            fields=set(STRUCTURAL_PROFILES[kind]['fields'])|set(STRUCTURAL_EXTRA_FIELDS)|{'reference','work_status','operation','formwork_mode','mesh_enabled','excavation_enabled','a','b','pair','deduction_reference','shape','beam_depth_basis','height_mode','staircase'}
            patch={k:v for k,v in row.items() if k in fields}
            if row.get('original_count',1)>1:section.setdefault('structural_members',{})[row['member']]=patch
            else:section.update(patch)
            section['structural_kind']=kind
            if row['source']=='new':section['classification']='structure'
            if row['source']=='new':
                if kind in ('piles','auger_piles'):section.update(length_mm=row.get('diameter_mm',''),height_mm=row.get('depth_mm',''))
                elif kind not in ('columns','foundation_columns','retaining_walls'):section['height_mm']=row.get('depth_mm',row.get('thickness_mm',''))
            if before!=section:section.setdefault('history',[]).append(before)
        data.update(sections=list(sections.values()),structural_kind=kind,far_exclusions=list(set(data.get('far_exclusions',[]))|{'structure'}))
        validate_data(data)
        parent_id=None if detached or len(targets)>1 else parent
        sid=str(record['structural_id']) if record else str(uuid.uuid4())
        if parent_id:
            source=session.execute(text('SELECT structural_id FROM protrade_boq_geometry WHERE id=:parent AND project_id=:pid AND user_id=:uid'),dict(parent=parent_id,pid=pid,uid=uid)).scalar_one()
            if record and str(source)!=sid:raise ValueError('This saved structural identity cannot be reassigned to a different source.')
            sid=str(source)
        # Reuse the standard inheritance cycle/identity checks before writing.
        from .boq_measurement_engine import evaluate_geometry
        inherited=[dict(r,structural_id=str(r['structural_id'])) for r in session.execute(text("SELECT * FROM protrade_boq_geometry WHERE project_id=:pid AND user_id=:uid AND NOT(data ? 'foundation_capture') AND NOT(data ? 'superstructure_capture') AND NOT(data ? 'basic_cost') AND NOT(data ? 'level_heights') AND NOT(data ? 'basic_rates') AND NOT(data ? 'working_boq_backup')"),dict(pid=pid,uid=uid)).mappings() if not record or r['id']!=record['id']]
        inherited.append(dict(id=record['id'] if record else -1,node_id=lid,structural_id=sid,inherits_id=parent_id,data=data,label=STRUCTURAL_PROFILES[kind]['name']))
        evaluate_geometry(inherited)
        params=dict(pid=pid,uid=uid,lid=lid,parent=parent_id,data=json.dumps(data),sid=sid,label=STRUCTURAL_PROFILES[kind]['name'])
        if record:
            data.setdefault('measurement_history',[]).append(deepcopy({k:v for k,v in record['data'].items() if k!='measurement_history'}));params['data']=json.dumps(data)
            session.execute(text('UPDATE protrade_boq_geometry SET data=CAST(:data AS jsonb),inherits_id=:parent,revision=revision+1,updated_at=CURRENT_TIMESTAMP WHERE id=:gid AND project_id=:pid AND user_id=:uid'),dict(params,gid=record['id']))
        else:session.execute(text("INSERT INTO protrade_boq_geometry(project_id,user_id,node_id,structural_id,inherits_id,label,data) VALUES(:pid,:uid,:lid,CAST(:sid AS uuid),:parent,:label,CAST(:data AS jsonb))"),params)


def preview(session,state,uid,block,level,kind,capture):
    editor=model(session,state,uid,block,level,kind);rows,parent,changed=merge(editor,capture,kind)
    if parent!=editor['inherits_id'] and parent:
        if rows:raise ValueError('Start inheritance on an empty schedule to avoid duplicate elements.')
        if parent not in {r['id'] for r in editor['inherit_sources']}:raise ValueError('Select an owned same-Block schedule.')
        from .boq_geometry import load_geometry
        source=load_geometry(session,state['project']['id'],uid)[parent]
        rows=[dict(section,key='section:'+section['id'],source='section') for section in source['sections']]
    editor['rows']=rows
    return calculate(session,state,uid,block,level,kind,editor=editor)


def validate_deductions(session,pid,uid,lid):
    """A named junction is deducted once within a level, including across schedules."""
    seen=set()
    def visit(value):
        if isinstance(value,list):
            for child in value:visit(child)
        elif isinstance(value,dict):
            ref=str(value.get('deduction_reference') or '').strip().casefold()
            if ref and number(value.get('concrete_deduction_m3')) and value.get('work_status') not in ('retained','removed'):
                if ref in seen:raise ValueError('Shared junction '+ref+' is already deducted in this Level.')
                seen.add(ref)
            for key,child in value.items():
                if key not in ('history','measurement_history','basic_cost_history','source_snapshot','layout_snapshot','retired_columns','retired_beams'):visit(child)
    for record in session.execute(text("SELECT g.data FROM protrade_boq_geometry g JOIN protrade_project_node n ON n.id=g.node_id AND n.project_id=g.project_id AND n.user_id=g.user_id WHERE g.project_id=:pid AND g.user_id=:uid AND (n.id=:lid OR n.parent_id=:lid) AND NOT(g.data ? 'basic_cost') AND NOT(g.data ? 'basic_rates')"),dict(pid=pid,uid=uid,lid=lid)).mappings():visit(record['data'])


def column_height(session,pid,uid,lid,reference,cache=None):
    """Only declared beam endpoints and coincident slab depths affect automatic clear height."""
    from .boq_level_heights import applicable
    from .boq_floor_retrieval import retrieve
    from .boq_geometry import load_geometry
    cache=cache if cache is not None else {}
    if 'vertical' not in cache:cache['vertical']=applicable(session,pid,uid,lid) or {}
    vertical=cache['vertical'];floor=number(vertical.get('floor_height_mm'));slab=number(vertical.get('slab_thickness_mm'))
    if floor is None or slab is None:return '',reference+': source level height/slab thickness is missing; capture the actual column height.'
    if 'capture' not in cache:cache['capture']=retrieve(session,pid,uid,lid,include_foundation=True,measurements_only=cache.get('measurements_only',False))['capture']
    projection=number(vertical.get('beam_projection_mm'));depths=[slab+(projection or Decimal(0))];capture=cache['capture']
    for beam in capture.get('beams',[]):
        for pair in beam.get('pairs',[]):
            if reference not in (pair['a'],pair['b']):continue
            measured=dict(beam,**beam.get('pair_dimensions',{}).get(edge(pair['a'],pair['b']),{}))
            if measured.get('work_status')=='removed':continue
            depth=number(measured.get('depth_mm'))
            if depth is None:return '',reference+': connected beam depth is missing.'
            depths.append(depth)
    if 'beams' not in cache:cache['beams']=records(session,pid,uid,lid,'beams')
    if 'geometry' not in cache:cache['geometry']=load_geometry(session,pid,uid,measurement_ids=[r['id'] for r in cache['beams']] if cache.get('measurements_only') else None)
    geometry=cache['geometry']
    for record in cache['beams']:
        for beam in geometry[record['id']]['sections']:
            if reference not in (beam.get('a'),beam.get('b')) or beam.get('work_status')=='removed':continue
            depth=number(beam.get('depth_mm'));basis=beam.get('beam_depth_basis')
            if depth is None or basis not in ('overall_with_slab','net'):return '',reference+': verify the connected beam level/depth basis or enter actual clear height.'
            depths.append(depth+slab if basis=='net' else depth)
    value=floor-max(depths)
    return (str(value),None) if value>=0 else ('',reference+': beam depth exceeds the applicable level height.')


def slab_perimeter(session,state,uid,block,level):
    """Read the declared local footprint, or its explicit owned layout source, never infer from area."""
    from .boq_floor_retrieval import retrieve
    from .boq_level_heights import applicable
    from .boq_constituent_measurements import perimeter
    pid=state['project']['id'];lid=level['id'];floor=retrieve(session,pid,uid,lid,include_foundation=True);capture=floor['capture']
    if capture.get('slab_area_override') and number(capture.get('slab_outline_area_m2'))!=floor['area']:return None,'Independent slab area has no verified edge outline; existing area/thickness are retained.'
    owners=[lid];vertical=applicable(session,pid,uid,lid) or {};source=vertical.get('layout_source_node_id')
    if source and not capture.get('inheritance_disabled') and session.execute(text("SELECT id FROM protrade_project_node WHERE id=:source AND project_id=:pid AND user_id=:uid AND parent_id=:bid AND node_type='level'"),dict(source=source,pid=pid,uid=uid,bid=block['id'])).scalar():owners.append(source)
    for owner in owners:
        footprints=list(session.execute(text("SELECT data FROM protrade_boq_geometry WHERE project_id=:pid AND user_id=:uid AND node_id=:nid AND data ? 'footprint'"),dict(pid=pid,uid=uid,nid=owner)).mappings())
        if len(footprints)>1:return None,'Multiple saved slab footprint outlines require association review.'
        if footprints:
            values=[number(s.get('length_mm')) for s in footprints[0]['data']['footprint']['segments']]
            return (sum(values,Decimal(0)),None) if values and all(v is not None for v in values) else (None,'Saved slab footprint has missing edge lengths.')
    edges=perimeter(capture);values=[number(row.get('length_mm')) for row in edges]
    return (sum(values,Decimal(0)),None) if values and all(v is not None for v in values) else (None,'Slab edge outline is not associated; no perimeter is inferred from area.')
