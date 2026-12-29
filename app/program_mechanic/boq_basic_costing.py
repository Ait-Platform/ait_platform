"""Editable preliminary structural estimates over the existing quantity/cost engines."""
from decimal import Decimal,InvalidOperation
from copy import deepcopy
from datetime import datetime,timezone
import json,re,uuid,hashlib
from flask import abort,render_template,request,url_for,jsonify,flash,current_app
from functools import wraps
from sqlalchemy.exc import SQLAlchemyError
from flask_login import current_user,login_required
from sqlalchemy import text
from app.extensions import db
from .project_boq import compute_project_state,load_shop_price_list_options,fmt_money,parse_decimal
from .boq_foundation_report import build_report,PROVISIONAL_CONCRETE_RATE,PROVISIONAL_BRICKWORK_RATE,PROVISIONAL_STEEL_RATE
from .project_boq_catalog import component_catalogue_category

FOUNDATION_TEMPLATE=('Strip foundations','Column footings','Column concrete','Foundation brickwork','Ground-bearing slab','Reinforcement steel','BRC mesh')
PARTS={0:{'strip':'Strip foundations','footings':'Column footings','foundation_columns':'Foundation columns','foundation_brickwork':'Foundation brickwork','ground_slab':'Ground-bearing slab'},1:{'columns':'Columns','beams':'Beams','external_walls':'External walls','internal_walls':'Internal walls','suspended_slab':'Suspended slab','windows':'Windows','doors':'Doors','stairs':'Concrete stair flights / landings','electrical':'Electrical','plumbing':'Plumbing','finishes':'Finishes'}}

from .boq_measurement_engine import STRUCTURAL_PROFILES
# Specialised schedules remain addressable without cluttering the level register.
SCHEDULE_PARTS={key:profile['name'] for key,profile in STRUCTURAL_PROFILES.items()}
for _key in ('piles','auger_piles','raft'):PARTS[0][_key]=SCHEDULE_PARTS[_key]

STOREY_TEMPLATE=('Column concrete','Beam concrete','Suspended slab concrete','Brickwork','Reinforcement steel','Formwork')


def saved_records(session,pid,uid):
    return [dict(r) for r in session.execute(text("SELECT * FROM protrade_boq_geometry WHERE project_id=:pid AND user_id=:uid AND data ? 'basic_cost' ORDER BY id"),dict(pid=pid,uid=uid)).mappings()]


def structural(cost,nodes):
    if cost.get('basic_cost') or cost.get('foundation_report'):return True
    node=nodes.get(cost['component_id'],{})
    if node.get('name')=='Level Additional Costs' and node.get('component_category')=='general':return False
    kind=component_catalogue_category(node.get('name',''),node.get('component_category'))
    name=' '.join(str(cost.get(k) or '') for k in ('description','activity_name','material_spec')).lower()
    if node.get('name','').strip().casefold() in ('windows','doors','windows & glazing','doors & frames','concrete staircases','staircases','stairs','concrete stair flights / landings'):return True
    if re.search(r'\b(tlb|labou?r|excavation|plant|windows?|doors?|plumbing|electrical|finishes)\b',name):return False
    if cost.get('rate_mode')=='split' and not cost.get('material_rate'):return False
    return kind in ('column','beam','slab','masonry') or bool(re.search(r'\b(concrete|brickwork|reinforcement|steel|mesh|formwork|shuttering)\b',name))


def state_lines(session,pid,uid,nodes,costs,evaluate):
    lines={};seen=set()
    for record in saved_records(session,pid,uid):
        lid=record['node_id'];saved=record['data']['basic_cost'];cid=saved.get('component_id');node=nodes.get(cid)
        if lid in seen or not node or node.get('level_id')!=lid:raise ValueError('Basic Cost has an unresolved or duplicate Level association.')
        seen.add(lid)
        covered=[c for c in costs if c.get('level_id')==lid and structural(c,nodes)]
        existing=sum((Decimal(str(c.get('amount_exact') or 0)) for c in covered),Decimal(0))
        amount=Decimal(saved['amount_exact'])-existing
        raw=dict(id=-1000000000-record['id'],component_id=cid,activity_id=0,measurement_id=None,description='Basic Cost reconciliation / '+saved.get('saved_at',''),unit='Sum',quantity_mode='manual',manual_quantity='1',rate_mode='combined',combined_rate=str(amount),material_rate=None,labour_rate=None,material_spec='Provisional structural estimate',price_list_source=None)
        line=evaluate(raw,[],{},dict(activity_name='Basic structural cost',activity_code='BASIC-COST',category=node.get('component_category') or 'general',unit='Sum',material_group='Basic Cost'))
        for key in ('block_id','block_name','level_id','level_name'):line[key]=node.get(key)
        line.update(component_name=node['name'],component_breadcrumb=node['breadcrumb'],basic_cost=True,basic_saved_rows=saved['rows'],basic_constituents=saved.get('constituents',{}))
        lines.setdefault(cid,[]).append(line)
    return lines


def register_summary(state):
    result=[];known=set()
    # Project/Block totals already use these component lines. Reuse exactly the
    # same ledger for Level subtotals; orphan/legacy lines remain in state for
    # internal reconciliation rather than becoming extra quotation charges.
    summary_components=state.get('summaries',{}).get('components',[])
    costs_source=([line for component in summary_components for line in component['cost_lines']]
                  if 'components' in state.get('summaries',{}) and all('cost_lines' in component for component in summary_components)
                  else state['cost_items'])
    for block in state['blocks']:
        for level in block['levels']:
            known.add(level['id']);costs=[c for c in costs_source if c.get('level_id')==level['id']]
            basic=sum((Decimal(str(c.get('amount_exact') or 0)) for c in costs if structural(c,state['nodes_by_id'])),Decimal(0))
            additional=sum((Decimal(str(c.get('amount_exact') or 0)) for c in costs if not structural(c,state['nodes_by_id'])),Decimal(0))
            allocation=next((c.get('basic_constituents',{}) for c in costs if c.get('basic_cost')), {})
            assigned=sum((Decimal(p['amount_exact']) for p in allocation.values()),Decimal(0))
            result.append(dict(block=block,level=level,basic=fmt_money(basic),additional=fmt_money(additional),total=fmt_money(basic+additional),outdated=[key for key,value in allocation.items() if value.get('requires_regeneration')],constituents={key:fmt_money(Decimal(p['amount_exact'])) for key,p in allocation.items()},unallocated=fmt_money(basic-assigned) if basic!=assigned else None))
    legacy=[c for c in state['cost_items'] if c.get('level_id') not in known]
    if legacy:
        amount=sum((Decimal(str(c.get('amount_exact') or 0)) for c in legacy),Decimal(0));result.append(dict(block=dict(name='Unresolved association'),level=dict(name='Review existing costing'),basic='0.00',additional=fmt_money(amount),total=fmt_money(amount),unresolved=True))
    return result


def calculate(session,state,uid,block,level,constituent=None):
    if constituent=='foundation_brickwork':
        from .boq_master_register import stored
        _,index=stored(session,state['project']['id'],uid,block['id'])
        if any(item['kind']==constituent for item in index['items']):
            from .boq_master_masonry import calculate as masonry_calculate
            return masonry_calculate(session,state,uid,block,level,constituent)
    if constituent in ('electrical','plumbing','finishes'):
        from .boq_service_schedules import calculate as service_calculate
        return service_calculate(session,state,uid,block,level,constituent)
    if constituent=='stairs':
        from .boq_staircase_schedules import calculate as stair_calculate
        return stair_calculate(session,state,uid,block,level)
    if constituent in ('external_walls','internal_walls'):
        from .boq_wall_schedules import calculate as wall_calculate
        return wall_calculate(session,state,uid,block,level,constituent)
    if constituent in ('windows','doors'):
        from .boq_opening_schedules import calculate as opening_calculate
        return opening_calculate(session,state,uid,block,level,constituent)
    if constituent in STRUCTURAL_PROFILES:
        from .boq_structural_schedules import calculate as schedule_calculate
        return schedule_calculate(session,state,uid,block,level,constituent)
    from .boq_geometry import context
    from .boq_measurement_engine import section_quantities
    from .boq_level_heights import applicable
    pid=state['project']['id'];lid=level['id'];number=level.get('construction_level');rows=[];issues=[];details=[]
    def add(key,name,unit,quantity=None,rate=None,basis='Measured quantity',provisional=False):
        rows.append(dict(key=key,description=name,unit=unit,quantity_raw=str(quantity) if quantity is not None else None,rate_raw=str(rate) if rate is not None else '',basis=basis,provisional=provisional))
    if number==0:
        from .boq_foundation_capture import context as foundation_context
        saved=foundation_context(session,state,uid,block['id'],lid)
        options=load_shop_price_list_options(uid,state['project']['shop_id'],session=session)
        report=build_report(saved['foundation_records'],saved['foundation_footprints'],options,constituent=constituent)
        issues.extend(report.get('warnings',[]));details=report['details']
        for i,row in enumerate(report['rows']):add('foundation:'+row['rate_key'],row['description'],row['unit'],row['quantity_raw'],row['rate_raw'],row['rate_basis'],row['provisional'] or any(d.get('estimated') for d in report['details']))
        if not rows:
            names=[PARTS[0][constituent]] if constituent else FOUNDATION_TEMPLATE
            for i,name in enumerate(names):add('missing:'+str(i),name,'kg' if name=='Reinforcement steel' else 'm2' if name=='BRC mesh' else 'm3')
        if constituent=='foundation_columns':
            from .boq_foundation_quantities import factor,footing_quantities
            faces=[];sections=[];modes=[];allowances=set()
            for record in saved['foundation_records']:
                capture=record['data']['foundation_capture'];scale=factor(capture.get('unit'));spec=capture.get('reinforcement',{}).get('columns',{})
                if capture.get('columns'):modes.append(spec.get('mode'));allowances.add(str(spec['kg_per_m3']) if spec.get('kg_per_m3') not in (None,'') else '200')
                for group in capture.get('columns',[]):
                    if group.get('work_statuses',{}).get('foundation_columns') in ('retained','removed'):faces.append(Decimal(0));continue
                    height=footing_quantities(group,capture)['column_height']
                    def mm(value):
                        number=parse_decimal(value);return str(number*1000/scale) if number is not None and scale else ''
                    section=dict(shape='rectangle',count=group.get('count'),length_mm=mm(group.get('column_length')),width_mm=mm(group.get('column_width')),height_mm=mm(height))
                    perimeter=section_quantities(section,{})['linear'];h=parse_decimal(section['height_mm']);count=parse_decimal(section['count'])
                    faces.append(Decimal(0) if count==0 else perimeter*h/1000 if count is not None and perimeter is not None and h is not None else None);sections.append(section)
            measurements={}
            if sections and all(all(s.get(k) not in (None,'') for k in ('count','length_mm','width_mm','height_mm')) for s in sections):
                shapes={(Decimal(s['length_mm']),Decimal(s['width_mm']),Decimal(s['height_mm'])) for s in sections}
                if len(shapes)==1:
                    length,width,height=next(iter(shapes));measurements=dict(count=str(sum((Decimal(s['count']) for s in sections),Decimal(0))),length_mm=str(length),width_mm=str(width),height_mm=str(height))
            concrete=next((r for r in rows if 'concrete' in r['description'].lower() or r['description']=='Foundation columns'),None);steel=next((r for r in rows if 'reinforcement' in r['description'].lower()),None)
            if steel is None:add('column_steel','Reinforcement steel','kg',rate=PROVISIONAL_STEEL_RATE,provisional=True);steel=rows[-1]
            if concrete:concrete['measurements']=measurements
            if concrete and steel and 'bars' not in modes and len(allowances)<=1:steel.update(depends_on=concrete['key'],steel_allowance=next(iter(allowances),'200'),basis='Provisional column reinforcement allowance',provisional=True)
            elif steel:
                if modes and all(mode=='bars' for mode in modes):steel.update(specified_source=True,basis='Specified source bar schedule')
                issues.append('Specified/mixed column bar schedules are retained. Enter an engineer-specified quantity to override the combined steel total.')
            add('column_formwork','Formwork','m2',sum(faces,Decimal(0)) if faces and all(v is not None for v in faces) else None,basis='Column count x 2 x (width + depth) x height',provisional=True)
            rows[-1].update(formwork_formula=True,formwork_from=concrete['key'] if concrete else '',measurements=measurements)
        issues.append('Gross foundation quantities: footing deductions and end allowances remain unresolved. Existing engine reinforcement/mesh allowances are provisional.')
    else:
        if number is None:issues.append('Legacy construction-level association is unresolved; this is a temporary upper-level template, not a Level identity change.')
        geometry=context(session,pid,uid,workspace_node_id=lid)['geometry_options'];vertical=applicable(session,pid,uid,lid)
        from .boq_floor_retrieval import retrieve
        floor_data=retrieve(session,pid,uid,lid);issues.extend(floor_data['issues']);details.extend(floor_data['details'])
        for key,name,kind in (('column','Column concrete','columns'),('beam','Beam concrete','beams')):
            add(key,name,'m3',floor_data['beam_concrete'] if kind=='beams' else floor_data['quantities'][kind],PROVISIONAL_CONCRETE_RATE,'Beam depth below slab / junction deductions pending' if kind=='beams' else 'Retrieved structural measurements / gross volume',True)
        from .boq_floor_retrieval import slab_area
        local=[r for r in geometry if r['node_id']==lid]
        area,area_issue=slab_area(floor_data,local)
        if area_issue:issues.append(area_issue)
        slab=floor_data['thickness']
        slab_retained=floor_data['capture'].get('slab_work_status') in ('retained','removed')
        add('slab','Suspended slab concrete','m3',Decimal(0) if slab_retained else area*slab/1000 if area is not None and slab is not None else None,PROVISIONAL_CONCRETE_RATE,'Footprint area x slab thickness / provisional concrete rate',True)
        wall_values=[]
        for record in geometry:
            node=state['nodes_by_id'].get(record['node_id'],{})
            if node.get('parent_id')!=lid or component_catalogue_category(node.get('name',''),node.get('component_category'))!='masonry' or record.get('capture_source'):continue
            if constituent in ('external_walls','internal_walls') and node.get('name','').strip().casefold()!=PARTS[1][constituent].casefold():continue
            volume=record['net']['volume'] if record['data'].get('overlap_reviewed') else record['gross']['volume']
            if volume is None and vertical and vertical.get('wall_height_mm'):
                from .boq_measurement_engine import evaluate_geometry
                data=deepcopy(record['data']);sections=deepcopy(record['sections'])
                for section in sections:
                    if section.get('height_mm') in (None,'') and not section.get('height_reference'):section['height_mm']=vertical['wall_height_mm']
                data.update(sections=sections,heights=record['heights'])
                hydrated=evaluate_geometry([dict(record,data=data,inherits_id=None)])[record['id']]
                volume=hydrated['net']['volume'] if data.get('overlap_reviewed') else hydrated['gross']['volume']
            wall_values.append(volume)
        # Reuse established legacy measurement rows only where geometry is absent.
        geometry_nodes={r['node_id'] for r in geometry if not r.get('capture_source') and r.get('sections')}
        for component in state['components']:
            if component.get('parent_id')!=lid or component['id'] in geometry_nodes:continue
            if component_catalogue_category(component['name'],component.get('component_category'))!='masonry':continue
            if constituent in ('external_walls','internal_walls') and component['name'].strip().casefold()!=PARTS[1][constituent].casefold():continue
            for measured in state['measurements_by_component'].get(component['id'],[]):
                volume=measured.get('volume_m3')
                if volume is None and measured.get('height_depth_m') is None and vertical and vertical.get('wall_height_mm'):
                    from .project_boq import evaluate_measurement_row
                    volume=evaluate_measurement_row(dict(measured,height_depth_m=Decimal(vertical['wall_height_mm'])/1000))['volume_m3']
                wall_values.append(volume)
        wall=sum(wall_values,Decimal(0)) if wall_values and all(v is not None for v in wall_values) else None
        add('wall','Brickwork','m3',wall,PROVISIONAL_BRICKWORK_RATE,'Established provisional brickwork rate',True);add('steel','Reinforcement steel','kg',rate=PROVISIONAL_STEEL_RATE,basis='Established provisional steel rate',provisional=True);add('formwork','Formwork','m2')
        if constituent in ('external_walls','internal_walls'):
            from .boq_constituent_measurements import model
            editor=model(session,state,uid,block,level,constituent)
            primary=next(r for r in rows if r['key']=='wall');primary.update(quantity_raw=editor['quantity_raw'],measurement_editor=editor,basis='Retrieved perimeter / level height / wall section measurements; declared deductions applied')
            missing={field for entry in editor['rows'] for field in ('length_mm','height_mm','thickness_mm') if entry.get(field) in ('',None)}
            issues.extend(editor.get('issues',[]))
            if any(e.get('work_status')=='altered' for e in editor['rows']):issues.append('Altered construction: review chargeable scope and deductions; quantities remain provisional.')
            if not editor['rows']:issues.append('No internal wall measurements have been captured. Add wall lengths and thicknesses in Edit.' if constituent=='internal_walls' else 'The perimeter source association is unresolved; existing records are retained.')
            for field in sorted(missing):issues.append('Wall '+field.replace('_mm','').replace('_',' ')+': not yet captured or associated.')
            issues.append('Existing declared wall deductions are applied; unmeasured openings and structural intersections remain unresolved.')
        if constituent in ('beams','columns','suspended_slab'):
            from .boq_constituent_measurements import model
            primary={'beams':'beam','columns':'column','suspended_slab':'slab'}[constituent]
            next(r for r in rows if r['key']==primary)['measurement_editor']=model(session,state,uid,block,level,constituent)
        if constituent=='suspended_slab':
            concrete=next(r for r in rows if r['key']=='slab');steel=next(r for r in rows if r['key']=='steel');volume=parse_decimal(concrete['quantity_raw'])
            steel.update(quantity_raw=str(volume*200) if volume is not None else None,depends_on='slab',steel_allowance='200',allowance_label='slab',basis='Provisional structural allowance: 200 kg/m3; engineer quantity takes precedence',provisional=True)
            formwork=next(r for r in rows if r['key']=='formwork');formwork.update(quantity_raw='0' if slab_retained else str(area) if area is not None else None,basis='Retrieved slab soffit area; edge and beam/junction deductions pending',provisional=True)
            issues.append('Suspended slab reinforcement uses an editable provisional 200 kg/m3 structural allowance, not an engineered bar schedule. Deduct verified openings and overlapping beam soffits where applicable.')
        if constituent in (None,'columns'):
            concrete=next(r for r in rows if r['key']=='column');concrete['measurements']=floor_data['column_measurements']
            steel=next(r for r in rows if r['key']=='steel');volume=parse_decimal(concrete['quantity_raw'])
            steel.update(quantity_raw=str(volume*200) if volume is not None else None,depends_on='column',steel_allowance='200',basis='Provisional column reinforcement allowance: 200 kg/m3',provisional=True)
            formwork=next(r for r in rows if r['key']=='formwork')
            formwork.update(quantity_raw=str(floor_data['column_formwork']) if floor_data['column_formwork'] is not None else None,formwork_from='column',formwork_formula=True,measurements=floor_data['column_measurements'],basis='Column count x 2 x (width + depth) x height; deductions pending',provisional=True)
            issues.append('Column steel allowance is provisional; an engineer-specified quantity takes precedence. Formwork uses column dimensions, not concrete volume alone.')
        if constituent=='beams':
            concrete=next(r for r in rows if r['key']=='beam');concrete.update(measurements=floor_data['beam_measurements'],beam_below_slab=True)
            steel=next(r for r in rows if r['key']=='steel');volume=parse_decimal(concrete['quantity_raw'])
            steel.update(quantity_raw=str(volume*200) if volume is not None else None,depends_on='beam',steel_allowance='200',allowance_label='beam',basis='Provisional beam reinforcement allowance: 200 kg/m3',provisional=True)
            formwork=next(r for r in rows if r['key']=='formwork')
            formwork.update(quantity_raw=str(floor_data['beam_formwork']) if floor_data['beam_formwork'] is not None else None,formwork_from='beam',formwork_formula=True,beam_formwork=True,beam_below_slab=True,measurements=floor_data['beam_measurements'],basis='Length x (width + 2 x depth below slab); contact/junction deductions pending',provisional=True)
            issues.append('Saved overall beam depth has slab thickness deducted once. Temporary beam height inputs mean depth below slab; no further slab deduction is applied to those inputs.')
        issues.append('Beam/slab, column/slab and wall/opening overlaps require verified deductions; enter only applicable net deductions. Column allowances and perimeter formwork are provisional; other reinforcement schedules and contact faces remain unspecified.')
    if constituent and number!=0:
        keys={'columns':('column','steel','formwork'),'beams':('beam','steel','formwork'),'external_walls':('wall',),'internal_walls':('wall',),'suspended_slab':('slab','steel','formwork')}[constituent]
        rows=[r for r in rows if r['key'] in keys]

    if number==0 and constituent:
        from .boq_constituent_measurements import model
        rows[0]['measurement_editor']=model(session,state,uid,block,level,constituent)
    for row in rows:
        editor=row.get('measurement_editor')
        if editor and editor['rows']:
            from .boq_constituent_measurements import chargeable
            if not any(chargeable(e) and e.get('operation','add')=='add' for e in editor['rows']):
                for line in rows:line.update(excluded_work=True,quantity_raw='0')
            if any(e.get('work_status')=='altered' for e in editor['rows']):issues.append('Altered work remains provisional: review net scope, structural/opening deductions and any manual quantity overrides.')
    from .boq_common_rates import resolve,material
    common=resolve(session,pid,uid,state['project']['shop_id'])
    for row in rows:
        key=material(row['description']) or ('concrete' if row['description'] in ('Strip foundations','Column footings','Foundation columns','Ground-bearing slab') else None)
        if key:
            price=common[key];row.update(rate_raw=price['rate'] or '',common_material=key,project_common_rate=price.get('project_rate',False))
            row['basis']+=' / '+('established provisional rate' if price['provisional'] else 'common Unified Price List rate')
            row['provisional']=row['provisional'] or price['provisional']
            if price['ambiguous']:issues.append(price['name']+': select an applicable common Price List source; the established provisional rate is shown where available.')
    return rows,issues,details


def apply_quantity_inheritance(rows,records,block,level,part,overrides,enabled):
    ordered=block['levels'];position=next(i for i,l in enumerate(ordered) if l['id']==level['id'])
    preceding=next((r for r in records if position>0 and r['node_id']==ordered[position-1]['id']),None)
    for row in rows:row['local_quantity']=row['quantity_raw']
    if preceding:
        parent_basic=preceding['data']['basic_cost']
        parent_rows=parent_basic.get('constituents',{}).get(part,{}).get('rows',[]) if part else parent_basic['rows']
        inherited={r['key']:r for r in parent_rows}
        for row in rows:
            parent=inherited.get(row['key'])
            local=overrides.get(row['key'],{})
            row['inherited_quantity']=parent.get('quantity_raw') if parent else None
            if enabled and parent and not row.get('classification_bound') and not row.get('excluded_work') and row['quantity_raw'] is None and parent.get('quantity_raw') is not None and not any(local.get(k) not in ('',None) for k in ('quantity','count','length_mm','width_mm','height_mm')):
                row['quantity_raw']=parent['quantity_raw']
                if parent.get('rate_raw') not in ('',None) and not row['rate_raw']:row['rate_raw']=parent['rate_raw']
                row['basis']='Inherited preliminary net quantity from '+ordered[position-1]['name'];row['provisional']=True


def display_decimal(raw):
    try:
        value=Decimal(str(raw))
        return fmt_money(value) if value.is_finite() else raw
    except (InvalidOperation,ValueError,TypeError):return raw


def incomplete_row(row):
    return not row.get('excluded_work') and (row.get('quantity_raw') is None or row.get('rate_raw') in ('',None) and parse_decimal(row.get('quantity_raw'))!=0)


def evaluate_rows(rows,overrides,issues):
    """Use one evaluator for individual saves and dependent working revisions."""
    from .boq_measurement_engine import section_quantities
    clean={};total=Decimal(0);evaluated_quantities={};evaluated_dimensions={}
    for row in rows:
        entry=overrides.get(row['key'],{});override={};inactive={}
        if not isinstance(entry,dict):raise ValueError('Invalid temporary inputs.')
        if row.get('measurement_editor',{}).get('wall_schedule'):
            from .boq_constituent_measurements import wall_decimal
            entry={key:wall_decimal(value) for key,value in entry.items()}
        if row.get('schedule_total'):entry={}  # Individual opening schedule rates own this sum.
        # Slab quantities belong to individual elements, not an old aggregate snapshot.
        # Keep legacy overrides archived in settings; retain applicable rate overrides.
        if row.get('schedule_quantities'):entry={key:value for key,value in entry.items() if key in ('rate','deduction','specified_quantity') or key=='net_quantity' and row.get('individual_costing') or key=='steel_allowance' and row.get('allowance_editable')}
        if row.get('project_common_rate') and not row.get('individual_costing'):entry={key:value for key,value in entry.items() if key!='rate'}
        if row.get('classification_bound'):
            for key,raw in entry.items():
                if key=='rate' or key=='net_quantity' and row.get('individual_costing') or key=='steel_allowance' and row.get('allowance_editable') or key=='deduction' and row.get('individual_costing') and inline_deduction_editable(row) or key not in ('quantity','deduction','count','length_mm','width_mm','height_mm','steel_allowance','specified_quantity') or raw in ('',None):continue
                value=parse_decimal(raw)
                if value is None or value>Decimal('1e12'):raise ValueError('Use finite non-negative inputs within 1e12.')
                inactive[key]=str(value)
            if not row.get('measurement_editor',{}).get('wall_schedule') and any(value not in ('',None) for key,value in entry.items() if key!='rate' and not (key=='net_quantity' and row.get('individual_costing')) and not (key=='steel_allowance' and row.get('allowance_editable')) and not (key=='deduction' and row.get('individual_costing') and inline_deduction_editable(row))):issues.append('Construction classification uses the specified element work scope; previous full-construction quantity overrides are inactive. Rates are retained.')
            entry={key:value for key,value in entry.items() if key=='rate' or key=='net_quantity' and row.get('individual_costing') or key=='steel_allowance' and row.get('allowance_editable') or key=='deduction' and row.get('individual_costing') and inline_deduction_editable(row)}
        for field in ('quantity','net_quantity','rate','deduction','count','length_mm','width_mm','height_mm','steel_allowance','specified_quantity'):
            raw=entry.get(field,'')
            if raw in ('',None):continue
            value=parse_decimal(raw)
            if value is None or value>Decimal('1e12'):raise ValueError('Use finite non-negative inputs within 1e12.')
            override[field]=str(value)
        row.update(source_quantity=row['quantity_raw'],source_rate=row['rate_raw'])
        quantity=parse_decimal(override.get('quantity',row['quantity_raw']));rate=parse_decimal(override.get('rate',row['rate_raw']))
        dims={k:override[k] for k in ('count','length_mm','width_mm','height_mm') if k in override}
        if dims:dims=dict(row.get('measurements',{}),**dims)
        dependency=row.get('depends_on')
        if dependency and 'quantity' not in override:
            volume=evaluated_quantities.get(dependency);allowance=parse_decimal(override.get('steel_allowance',row.get('steel_allowance')))
            quantity=volume*allowance if volume is not None and allowance is not None else None
            row['basis']='Provisional '+row.get('allowance_label','column')+' reinforcement allowance: '+str(allowance)+' kg/m3'
        if row.get('formwork_from') and not dims and 'quantity' not in override:dims=evaluated_dimensions.get(row['formwork_from'],{})
        if dims and 'quantity' not in override and not dependency:
            metric='linear' if row.get('formwork_formula') else 'volume' if row['unit']=='m3' else 'area' if row['unit']=='m2' else 'linear' if row['unit']=='m' else ''
            quantity=Decimal(0) if parse_decimal(dims.get('count'))==0 else section_quantities(dict(shape='rectangle',**dims),{}).get(metric)
            if row.get('beam_formwork'):
                length=parse_decimal(dims.get('length_mm'));width=parse_decimal(dims.get('width_mm'));depth=parse_decimal(dims.get('height_mm'));count=parse_decimal(dims.get('count',1))
                quantity=length*(width+2*depth)*count/Decimal('1000000') if all(v is not None for v in (length,width,depth,count)) else None
            elif row.get('formwork_formula'):
                height=parse_decimal(dims.get('height_mm'));quantity=quantity*height/1000 if quantity is not None and height is not None else None
        concrete_row=next((candidate for candidate in rows if candidate['key']==row.get('allowance_concrete_key')),{})
        concrete_edited='net_quantity' in concrete_row.get('overrides',{})
        if row.get('allowance_editable') and ('steel_allowance' in override or concrete_edited):
            volume=evaluated_quantities.get(row['allowance_concrete_key']);allowance=parse_decimal(override.get('steel_allowance',row.get('steel_allowance')))
            quantity=volume*allowance if volume is not None and allowance is not None else None
            row.update(partial_quantity=bool(concrete_row.get('partial_quantity') or volume is None),steel_allowance=str(allowance) if allowance is not None else None,allowance_volume=str(volume) if volume is not None else None,basis='Provisional reinforcement allowance; subject to engineering specifications',provisional=True)
        if row.get('specified_source'):quantity=parse_decimal(row['source_quantity']);row['basis']='Specified source bar schedule'
        if dependency and 'quantity' in override:row['basis']='Revised reinforcement quantity (overrides allowance)'
        if 'specified_quantity' in override:
            quantity=parse_decimal(override['specified_quantity']);row['basis']='Engineer-specified reinforcement quantity'
        if row.get('excluded_work'):quantity=Decimal(0);dims={}
        evaluated_dimensions[row['key']]=dims
        deduction=parse_decimal(override.get('deduction')) or Decimal(0)
        if row.get('excluded_work'):deduction=Decimal(0)
        if quantity is not None and deduction>quantity and not (row.get('individual_costing') and 'net_quantity' in override):raise ValueError('A deduction cannot exceed its gross quantity.')
        calculated=quantity-deduction if quantity is not None else None
        net=parse_decimal(override['net_quantity']) if row.get('individual_costing') and 'net_quantity' in override else calculated
        row['calculated_quantity_raw']=str(calculated) if calculated is not None else None
        amount=net*rate if net is not None and rate is not None else Decimal(0)
        if row.get('schedule_total') and row.get('schedule_amount') is not None:amount=Decimal(row['schedule_amount'])
        if abs(amount)>Decimal('1e18'):raise ValueError('Calculated amount exceeds the estimate limit.')
        row.update(quantity_raw=str(net) if net is not None else None,rate_raw=str(rate) if rate is not None else '',amount=str(amount),overrides=override,provisional=row['provisional'] or bool(override) or net is None or rate is None)
        if incomplete_row(row):issues.append(row['description']+': incomplete; excluded from preliminary subtotal.')
        evaluated_quantities[row['key']]=net
        total+=amount;clean[row['key']]=dict(inactive,**override)
    return clean,total


def cost_part(cost,nodes):
    from .boq_activity_codes import foundation_activity_code
    if cost.get('foundation_report') or cost.get('basic_cost'):return None
    node=nodes.get(cost['component_id'],{});kind=component_catalogue_category(node.get('name',''),node.get('component_category'))
    code=foundation_activity_code(cost.get('activity_name',''))
    if code=='FND-F02':return 'strip'
    if code=='FND-F03':return 'footings'
    if kind=='column':return 'columns'
    if kind=='beam':return 'beams'
    name=node.get('name','').strip().casefold()
    if name in ('concrete staircases','staircases','stairs','concrete stair flights / landings'):return 'stairs'
    if name in ('windows','windows & glazing'):return 'windows'
    if name in ('doors','doors & frames'):return 'doors'
    if name=='external walls':return 'external_walls'
    if name=='internal walls':return 'internal_walls'
    return None


def recalculate_dependents(session,state,uid,exclude,parts_only=None):
    """Refresh saved working allocations only; never issue or rewrite a report."""
    pid=state['project']['id']
    for record in saved_records(session,pid,uid):
        if parts_only is not None and record['node_id']!=exclude[0]:continue
        level=next((l for b in state['blocks'] for l in b['levels'] if l['id']==record['node_id']),None)
        if level is None:raise ValueError('A saved constituent has an unresolved level association; shared changes were not saved.')
        block=next(b for b in state['blocks'] if any(l['id']==level['id'] for l in b['levels']))
        data=deepcopy(record['data']);prior=deepcopy(data['basic_cost']);basic=data['basic_cost'];allocations=basic.get('constituents')
        if not allocations:continue  # Preserve legacy unallocated charges until their associations are reviewed.
        entries=allocations;changed=False
        for part,entry in entries.items():
            if (level['id'],part)==exclude or parts_only is not None and part not in parts_only:continue
            rows,issues,details=calculate(session,state,uid,block,level,part)
            if entry.get('inherit_previous'):
                prior_rows={r['key']:r for r in entry['rows']}
                for row in rows:
                    if not row.get('classification_bound') and row['quantity_raw'] is None and row['key'] in prior_rows:row['quantity_raw']=prior_rows[row['key']].get('source_quantity')
            clean,total=evaluate_rows(rows,entry.get('overrides',{}),issues)
            # A missing association cannot silently erase already retained costing.
            if any(r.get('opening_incomplete') or r.get('service_incomplete') for r in rows) or any(incomplete_row(r) for r in rows) and not any(r.get('scoped_construction') for r in rows):total=max(total,Decimal(entry['amount_exact']))
            rows=[{k:v for k,v in r.items() if k!='measurement_editor'} for r in rows]
            signature=lambda values:[(r['key'],r.get('quantity_raw'),r.get('rate_raw'),r.get('amount'),r.get('classification_bound'),r.get('scoped_construction'),r.get('partial_quantity')) for r in values]
            if signature(rows)==signature(entry['rows']) and total==Decimal(entry['amount_exact']):continue
            entry.update(rows=rows,overrides=clean,amount_exact=str(total),issues=issues,saved_at=datetime.now(timezone.utc).isoformat());changed=True
        if not changed:continue
        if allocations:
            total=sum((Decimal(e['amount_exact']) for e in allocations.values()),Decimal(0))
            basic.update(rows=[r for e in allocations.values() for r in e['rows']],amount_exact=str(total+Decimal(basic.get('unallocated_amount','0'))))
        data.setdefault('basic_cost_history',[]).append(prior)
        session.execute(text('UPDATE protrade_boq_geometry SET data=CAST(:data AS jsonb),revision=revision+1,updated_at=CURRENT_TIMESTAMP WHERE id=:gid AND project_id=:pid AND user_id=:uid'),dict(data=json.dumps(data),gid=record['id'],pid=pid,uid=uid))


def allocate_entry(prior,part,entry,known,part_names,covered=Decimal(0)):
    allocations=deepcopy(prior.get('constituents',{}));allocations[part]=entry
    legacy=Decimal(prior.get('legacy_base_amount',prior.get('amount_exact',str(known))))
    if not prior.get('constituents') and any(r.get('scoped_construction') for r in entry['rows']):legacy=max(legacy-covered,Decimal(0))
    assigned=sum((Decimal(e['amount_exact']) for e in allocations.values()),Decimal(0))
    pending=set(allocations)!=set(part_names) or any(incomplete_row(r) for e in allocations.values() for r in e['rows'])
    balance=(Decimal(prior.get('unallocated_amount','0')) if prior.get('constituents') else max(legacy-assigned,Decimal(0))) if pending else Decimal(0)
    entry=dict(entry,amount_exact=str(assigned+balance),rows=[r for e in allocations.values() for r in e['rows']],overrides={},constituents=allocations,legacy_base_amount=str(legacy),unallocated_amount=str(balance))
    return entry


def preview_rollups(state,block,level,part,total,rows,prior):
    costs=state['cost_items'];lid=level['id'];bid=block['id']
    known=sum((Decimal(str(c.get('amount_exact') or 0)) for c in costs if c.get('level_id')==lid and not c.get('basic_cost') and structural(c,state['nodes_by_id'])),Decimal(0))
    covered=sum((Decimal(str(c.get('amount_exact') or 0)) for c in costs if c.get('level_id')==lid and not c.get('basic_cost') and structural(c,state['nodes_by_id']) and (cost_part(c,state['nodes_by_id'])==part or part=='foundation_columns' and cost_part(c,state['nodes_by_id'])=='columns')),Decimal(0))
    entry=allocate_entry(prior,part,dict(amount_exact=str(total),rows=rows),known,PARTS[0 if level.get('construction_level')==0 else 1],covered=covered)
    additional=sum((Decimal(str(c.get('amount_exact') or 0)) for c in costs if c.get('level_id')==lid and not structural(c,state['nodes_by_id'])),Decimal(0))
    before=sum((Decimal(str(c.get('amount_exact') or 0)) for c in costs if c.get('level_id')==lid),Decimal(0))
    after=Decimal(entry['amount_exact'])+additional;delta=after-before
    block_total=sum((Decimal(str(c.get('amount_exact') or 0)) for c in costs if c.get('block_id')==bid),Decimal(0))+delta
    project_total=sum((Decimal(str(c.get('amount_exact') or 0)) for c in costs),Decimal(0))+delta
    return dict(constituent=fmt_money(total),level=fmt_money(after),block=fmt_money(block_total),project=fmt_money(project_total))


def retain_calculated(session,state,uid,block,level,part,rate_overrides=None):
    """Use the existing calculator/allocation for an explicitly inherited working schedule."""
    pid=state['project']['id'];lid=level['id'];matches=[r for r in saved_records(session,pid,uid) if r['node_id']==lid]
    if len(matches)>1:raise ValueError('Duplicate Basic Cost level association requires review.')
    old=matches[0] if matches else None;data=deepcopy(old['data']) if old else {};prior=data.get('basic_cost',{})
    rows,issues,details=calculate(session,state,uid,block,level,part);clean,total=evaluate_rows(rows,rate_overrides or {},issues)
    cid=prior.get('component_id')
    if cid is None:cid=session.execute(text("INSERT INTO protrade_project_node(project_id,user_id,parent_id,node_type,name,component_category,sort_order) VALUES(:pid,:uid,:lid,'component','Structural Basic Cost','general',10) RETURNING id"),dict(pid=pid,uid=uid,lid=lid)).scalar_one()
    known=sum((Decimal(str(c.get('amount_exact') or 0)) for c in state['cost_items'] if c.get('level_id')==lid and not c.get('basic_cost') and structural(c,state['nodes_by_id'])),Decimal(0))
    covered=sum((Decimal(str(c.get('amount_exact') or 0)) for c in state['cost_items'] if c.get('level_id')==lid and not c.get('basic_cost') and structural(c,state['nodes_by_id']) and cost_part(c,state['nodes_by_id'])==part),Decimal(0))
    if any(incomplete_row(r) for r in rows):total=max(total,covered)
    entry=dict(component_id=cid,block_id=block['id'],amount_exact=str(total),rows=[{k:v for k,v in r.items() if k!='measurement_editor'} for r in rows],overrides=clean,saved_at=datetime.now(timezone.utc).isoformat(),issues=issues,inherit_previous=False)
    if prior:data.setdefault('basic_cost_history',[]).append(deepcopy(prior))
    data['basic_cost']=allocate_entry(prior,part,entry,known,PARTS[1],covered)
    params=dict(pid=pid,uid=uid,lid=lid,gid=old['id'] if old else None,data=json.dumps(data),sid=str(uuid.uuid4()))
    if old:session.execute(text('UPDATE protrade_boq_geometry SET data=CAST(:data AS jsonb),revision=revision+1,updated_at=CURRENT_TIMESTAMP WHERE id=:gid AND project_id=:pid AND user_id=:uid'),params)
    else:session.execute(text("INSERT INTO protrade_boq_geometry(project_id,user_id,node_id,structural_id,label,data) VALUES(:pid,:uid,:lid,CAST(:sid AS uuid),'Basic Cost',CAST(:data AS jsonb))"),params)


def log_service_rejection(exc):
    if request.args.get('part') not in ('electrical','plumbing','finishes'):return
    payload=request.get_json(silent=True) or {}
    if not isinstance(payload,dict):payload={}
    current_app.logger.warning('BOQ service request rejected: %s',json.dumps(dict(project_id=(request.view_args or {}).get('project_id'),part=request.args.get('part'),preview=payload.get('preview') is True,error=str(exc)),sort_keys=True))


def service_errors(view):
    """Return actionable errors without losing submitted constituent values."""
    @wraps(view)
    def guarded(*args,**kwargs):
        if request.method!='POST':return view(*args,**kwargs)
        try:return view(*args,**kwargs)
        except (ValueError,TypeError) as exc:
            log_service_rejection(exc)
            db.session.rollback();return jsonify(error=str(exc)),400
        except SQLAlchemyError as exc:
            db.session.rollback();reference=uuid.uuid4().hex[:12]
            code=str(getattr(getattr(exc,'orig',None),'pgcode','') or '')
            current_app.logger.exception('BOQ constituent Save/calculation failed; reference %s',reference)
            reason={'23505':'A duplicate record prevented saving.','23503':'A referenced record is no longer available.','40001':'Another revision changed this schedule. Reopen before retrying.','40P01':'Concurrent changes interrupted saving. Retry your retained rows.'}.get(code,'The database could not complete this request.')
            return jsonify(error=reason+' Your entered rows are retained. Error reference: '+reference),409 if code in ('23505','40001') else 500
    return guarded


def retrieve_rows(session,state,uid,block,level,part,settings):
    """Load retained results; legacy opening summaries disclose captured individual source rates."""
    from .boq_level_inheritance import adapter
    from .boq_common_rates import resolve
    if part in STRUCTURAL_PROFILES or part in ('external_walls','internal_walls','windows','doors','electrical','plumbing','finishes'):
        editor=adapter(part).model(session,state,uid,block,level,part)
    else:
        from .boq_constituent_measurements import model
        editor=model(session,state,uid,block,level,part) if part else None
    rows=deepcopy(settings.get('rows',[]));prices=resolve(session,state['project']['id'],uid,state['project']['shop_id']);state['_boq_common_prices']=prices
    if part in ('windows','doors') and not all(row.get('opening_price') for row in rows):
        from .boq_opening_schedules import calculate as opening_lines
        rows,opening_issues,_=opening_lines(session,state,uid,block,level,part,editor)
        settings=dict(settings,issues=list(settings.get('issues',[]))+opening_issues)
    if not rows and part not in ('windows','doors'):
        if part in ('electrical','plumbing','finishes'):specs=[(part,part.replace('_',' ').title(),'No',None)]
        elif part in ('external_walls','internal_walls','foundation_brickwork'):specs=[('foundation:Foundation brickwork|m3' if part=='foundation_brickwork' else 'wall','Brickwork','m3','brickwork')]
        else:
            concrete={'columns':'column','beams':'beam','suspended_slab':'slab'}.get(part,'foundation:Concrete|m3' if part in ('strip','footings','foundation_columns','ground_slab') else 'concrete')
            specs=[(concrete,'Concrete','m3','concrete'),('foundation:Reinforcement steel|kg' if part in ('strip','footings','foundation_columns','ground_slab') else 'steel','Reinforcement steel','kg','steel'),('column_formwork' if part=='foundation_columns' else 'formwork','Formwork','m2','formwork')]
            if part!='stairs':specs += [('foundation:BRC mesh|m2' if part=='ground_slab' else 'mesh','BRC mesh','m2','mesh'),('excavation','Excavation','m3','excavation'),('demolition','Demolition','m3','demolition'),('removal','Removal','m3','removal')]
        rows=[dict(key=key,description=name,unit=unit,common_material=material,quantity_raw=None,rate_raw=(prices.get(material) or {}).get('rate') or '',amount='0',basis='Not yet generated',provisional=True,overrides={}) for key,name,unit,material in specs]
    for row in rows:
        row.setdefault('source_quantity',row.get('quantity_raw'));row.setdefault('source_rate',row.get('rate_raw',''));row.setdefault('local_quantity',row.get('quantity_raw'));row.setdefault('overrides',{});row.setdefault('amount','0')
    if editor and rows:rows[0]['measurement_editor']=editor
    return rows,list(dict.fromkeys(list(settings.get('issues',[]))+list((editor or {}).get('issues',[])))),[]


def inline_deduction_editable(row,overrides=None):
    protected=overrides if overrides is not None else row.get('overrides',{})
    return bool(not any(protected.get(key) not in ('',None) for key in ('quantity','specified_quantity')) and row.get('common_material') in ('concrete','steel','formwork','brickwork','mesh') and not any(row.get(key) for key in ('excluded_work','specified_source','schedule_total','scoped_construction')) and row.get('quantity_raw') is not None)


def individual_overrides(settings):
    """Actual saved prices belong to this costing, including legacy non-override prices."""
    overrides=deepcopy(settings.get('overrides',{}))
    for row in settings.get('rows',[]):
        if row.get('rate_raw') not in ('',None):overrides.setdefault(row['key'],{})['rate']=str(row['rate_raw'])
    return overrides


def inline_snapshot(rows,total,issues=()):
    """Format retained rows and their saved allowance without invoking takeoff engines."""
    visible=[r for r in rows if parse_decimal(r.get('quantity_raw'))!=0 or r.get('partial_quantity') or r.get('excluded_work') or r.get('allowance_editable') or r.get('overrides')]
    result=[]
    for row in visible:
        override=row.get('overrides',{})
        editable=bool(row.get('allowance_editable') and not row.get('specified_source') and not any(override.get(key) not in ('',None) for key in ('quantity','specified_quantity')))
        allowance=override.get('steel_allowance',row.get('steel_allowance'))
        result.append(dict(key=row['key'],description=row['description'],unit=row['unit'],quantity=display_decimal(row.get('quantity_raw')) if row.get('quantity_raw') is not None else 'Missing measurements',quantity_raw=row.get('quantity_raw'),rate=display_decimal(row.get('rate_raw')) if row.get('rate_raw') not in ('',None) else 'Missing rate',rate_raw=row.get('rate_raw',''),total=display_decimal(row.get('amount')),common_material=row.get('common_material'),allowance_editable=editable,steel_allowance=allowance,allowance_volume=row.get('allowance_volume'),depends_on=row.get('depends_on'),excluded_work=bool(row.get('excluded_work')),quantity_editable=inline_deduction_editable(row),calculated_quantity_raw=row.get('calculated_quantity_raw',row.get('quantity_raw')),opening_price=bool(row.get('opening_price')),opening_reference=row.get('opening_reference'),wall_reference=row.get('wall_reference'),width_mm=row.get('width_mm'),height_mm=row.get('height_mm'),rate_editable=bool((row.get('common_material') or row.get('opening_price')) and not row.get('schedule_total') and not row.get('excluded_work'))))
    return dict(rows=result,total=fmt_money(Decimal(str(total))),measurements_incomplete=not visible or any(r.get('quantity_raw') is None or r.get('partial_quantity') or r.get('opening_incomplete') or r.get('service_incomplete') for r in visible),incomplete=not visible or any(incomplete_row(r) or r.get('partial_quantity') or r.get('opening_incomplete') or r.get('service_incomplete') for r in visible),issues=list(dict.fromkeys(issues)))


def common_rate_versions(session,pid,uid,sid):
    from .boq_common_rates import resolve
    return {key:dict(rate=price['rate'],source=price['source'],ambiguous=price['ambiguous'],project_rate=price.get('project_rate',False)) for key,price in resolve(session,pid,uid,sid).items()}


def register_routes(bp):
    from .boq_common_rate_routes import register_routes as register_common_rates
    register_common_rates(bp)
    @bp.route('/mechanic/project-boq/<int:project_id>/basic-cost',methods=['GET','POST'],endpoint='project_boq_basic_cost')
    @login_required
    @service_errors
    def review(project_id):
        uid=int(current_user.id)
        if not db.session.execute(text('SELECT p.id FROM protrade_project_boq p JOIN mech_shops s ON s.id=p.shop_id AND s.user_id=p.user_id WHERE p.id=:pid AND p.user_id=:uid'),dict(pid=project_id,uid=uid)).scalar():abort(404)
        preview_request=request.get_json(silent=True) if request.method=='POST' else None
        if request.method=='POST' and not (isinstance(preview_request,dict) and (preview_request.get('preview') is True or preview_request.get('preview_generate') is True or preview_request.get('inline_preview') is True)):db.session.execute(text('SELECT id FROM protrade_project_boq WHERE id=:pid AND user_id=:uid FOR UPDATE'),dict(pid=project_id,uid=uid)).one()
        inline_costing=request.args.get('workspace')=='master'
        state=compute_project_state(project_id,uid,session=db.session,include_output_support=False,measurements_only=inline_costing and request.method=='GET')
        try:bid=int(request.args.get('block_id',''));lid=int(request.args.get('level_id',''))
        except ValueError:abort(404)
        block=next((b for b in state['blocks'] if b['id']==bid),None);level=next((l for l in block['levels'] if l['id']==lid),None) if block else None
        if not level:abort(404)
        from .boq_level_heights import guard_active_level
        guard_active_level(db.session,project_id,uid,lid)
        part=request.args.get('part')
        part_names=dict(SCHEDULE_PARTS,**PARTS[0 if level.get('construction_level')==0 else 1])
        if part and part not in part_names:abort(404)
        capture_return=None
        if request.args.get('capture_return')=='pricing' and request.args.get('from_level_costing')=='1':
            from .boq_level_costing import pricing_context
            pricing_context(project_id,state,part,lid)
            capture_return=url_for('mechanic_bp.project_boq_master_register',project_id=project_id,shop_id=state['project']['shop_id'],
                block_id=bid,level_id=lid,kind=part,from_level_costing='1',master_block_id=request.args.get('master_block_id'))
        if inline_costing:
            from .boq_master_hierarchy import capture_levels
            if lid not in {node['id'] for node in capture_levels(block,part)}:abort(400,description='Select an applicable registered construction level for this constituent.')
            if isinstance(preview_request,dict) and (preview_request.get('measurements_only') or preview_request.get('measurement_capture') is not None):raise ValueError('Costing Save accepts cost edits only. Save measurements in the Master Register.')
        records=saved_records(db.session,project_id,uid);matches=[r for r in records if r['node_id']==lid]
        if len(matches)>1:abort(409,description='Duplicate Basic Cost association requires review.')
        old=matches[0] if matches else None;prior_basic=(old or {}).get('data',{}).get('basic_cost',{})
        settings=prior_basic.get('constituents',{}).get(part,{}) if part else prior_basic
        measurement_save=isinstance(preview_request,dict) and preview_request.get('measurements_only') is True
        rows,issues,details=([],[],[]) if measurement_save else ([],[],[]) if inline_costing and request.method=='GET' else retrieve_rows(db.session,state,uid,block,level,part,settings) if request.method=='GET' else calculate(db.session,state,uid,block,level,part)
        # Custom descriptions update the price catalogue, not measurement revisions.
        # Service capture is guarded by the existing geometry/revision checks below.
        token_basis=dict(project_id=project_id,user_id=uid,block_id=bid,level_id=lid,part=part)
        calculation_token=hashlib.sha256(json.dumps(token_basis,sort_keys=True).encode()).hexdigest()
        if not part and prior_basic.get('constituents'):
            if request.method=='POST':abort(400,description='Edit the individual constituent to preserve its allocation.')
            return render_template('program_mechanic/project_boq/constituent_summary.html',state=state,block=block,level=level,parts=part_names,saved=prior_basic,back_url=url_for('mechanic_bp.project_boq_hub',project_id=project_id,shop_id=state['project']['shop_id'],tab='boq_register',block_id=bid,parent_id=lid))
        settings=prior_basic.get('constituents',{}).get(part,{}) if part else prior_basic
        overrides=settings.get('overrides',{})
        if part=='beams' and settings and settings.get('beam_depth_basis')!='below_slab' and settings.get('overrides',{}).get('beam',{}).get('height_mm') not in ('',None):issues.append('The saved temporary beam depth has no verified slab basis. Review it in Edit as depth below slab before saving.')
        if part and not settings:
            # Retain applicable old rate overrides; never apportion whole-level quantities.
            overrides={key:dict(rate=value['rate']) for key,value in prior_basic.get('overrides',{}).items() if value.get('rate') not in ('',None) and key in {r['key'] for r in rows}}
            direct_key={'columns':'column','beams':'beam','suspended_slab':'slab'}.get(part)
            if direct_key and prior_basic.get('overrides',{}).get(direct_key):overrides[direct_key]=deepcopy(prior_basic['overrides'][direct_key])
        source_versions={str(r['id']):r['revision'] for r in db.session.execute(text("SELECT id,revision FROM protrade_boq_geometry WHERE project_id=:pid AND user_id=:uid AND NOT(data ? 'basic_cost') AND NOT(data ? 'basic_rates') ORDER BY id"),dict(pid=project_id,uid=uid,lid=lid)).mappings()}
        rate_versions=common_rate_versions(db.session,project_id,uid,state['project']['shop_id'])
        if inline_costing:overrides=individual_overrides(settings) if settings else overrides
        if inline_costing and request.method=='GET':
            from .boq_common_rates import records as rate_records
            rate_ids={str(record['id']) for record in rate_records(db.session,project_id,uid)}
            saved_sources={key:value for key,value in settings.get('source_revisions',{}).items() if key not in rate_ids}
            stale=bool(settings and (settings.get('requires_regeneration') or saved_sources!=source_versions))
            individual_openings=part not in ('windows','doors') or all(row.get('opening_price') for row in settings.get('rows',[]))
            if not individual_openings:stale=True
            snapshot=inline_snapshot(settings['rows'],settings['amount_exact'],settings.get('issues',[])) if settings.get('rows') and individual_openings else None
            retained_cost=inline_snapshot(settings['rows'],settings['amount_exact'],settings.get('issues',[])) if settings.get('rows') and not individual_openings else None
            return jsonify(calculation_token=calculation_token,sources=source_versions,revision=old['revision'] if old else 0,rate_versions=rate_versions,overrides=overrides,saved_cost=snapshot,retained_cost=retained_cost,requires_recosting=stale)
        measurements_changed=False
        if request.method=='POST':
            try:
                if request.content_length and request.content_length>200000:raise ValueError('Estimate is too large.')
                payload=request.get_json()
                if not isinstance(payload,dict) or payload.get('calculation_token')!=calculation_token or payload.get('sources')!=source_versions or payload.get('revision')!=(old['revision'] if old else 0):raise ValueError('Measurements or costing changed. Reopen Basic Cost before saving.')
                if inline_costing and payload.get('inline_preview') is not True and payload.get('save_costing') is not True:raise ValueError('Use the Costing Save button to persist the edited costing.')
                overrides=payload.get('overrides',{})
                if not isinstance(overrides,dict):raise ValueError('Invalid estimate rows.')
                if inline_costing:
                    unknown=set(overrides)-{row['key'] for row in rows}
                    if any(value!=individual_overrides(settings).get(key) for key,value in overrides.items() if key in unknown):raise ValueError('Invalid estimate rows.')
                    overrides={key:value for key,value in overrides.items() if key not in unknown}
                elif not measurement_save and set(overrides)-{row['key'] for row in rows}:raise ValueError('Invalid estimate rows.')
                if inline_costing:
                    calculated={row['key']:row for row in rows};saved_overrides=individual_overrides(settings)
                    for key,value in overrides.items():
                        if not isinstance(value,dict):raise ValueError('Invalid costing edits.')
                        prior=saved_overrides.get(key,{})
                        if any(raw!=prior.get(field) for field,raw in value.items() if field not in ('rate','steel_allowance','net_quantity')):raise ValueError('Edit measurements in the Master Register. Costing accepts individual rates and applicable quantity parameters only.')
                        row=calculated[key]
                        if value.get('rate')!=prior.get('rate') and (not (row.get('common_material') or row.get('opening_price')) or row.get('schedule_total')):raise ValueError('This rate belongs to its existing schedule.')
                        if value.get('net_quantity')!=prior.get('net_quantity') and value.get('net_quantity') is not None and not inline_deduction_editable(row,prior):raise ValueError('This costing quantity is protected by its source scope or engineering specification.')
                        for field in ('rate','net_quantity'):
                            if field in value and value[field] is not None and value[field]!=prior.get(field) and (parse_decimal(value[field]) is None or parse_decimal(value[field])>Decimal('1e12')):raise ValueError('Enter finite non-negative costing values within 1e12.')
                        if value.get('steel_allowance')!=prior.get('steel_allowance') and (not calculated[key].get('allowance_editable') or any(prior.get(field) not in ('',None) for field in ('quantity','specified_quantity'))):raise ValueError('Engineering quantities must be preserved. This reinforcement allowance cannot be edited.')
                        if 'steel_allowance' in value and value['steel_allowance']!=prior.get('steel_allowance') and (parse_decimal(value['steel_allowance']) is None or parse_decimal(value['steel_allowance'])>Decimal('1e12')):raise ValueError('Enter a finite non-negative reinforcement allowance within 1e12.')
                        if 'net_quantity' in value and value['net_quantity'] is None and prior.get('net_quantity') is not None and (not row.get('allowance_editable') or value.get('steel_allowance') in ('',None)):raise ValueError('Enter a direct net quantity, including zero, or edit the reinforcement allowance.')
                    # Preserve legacy inputs unless an allowed field was deliberately changed.
                    overrides={key:dict(saved_overrides.get(key,{}),**overrides.get(key,{})) for key in calculated}

                capture=payload.get('measurement_capture')
                if inline_costing and capture is not None:raise ValueError('Save measurements in the Master Register before costing.')
                if capture is not None and not isinstance(capture,dict):raise ValueError('Invalid capture data. Your entered values are retained.')
                if part in ('electrical','plumbing','finishes') and (measurement_save or capture is not None):
                    if not isinstance(capture,dict) or capture.get('operation') not in ('upsert','remove'):raise ValueError('Reopen this workspace before saving. Select Add, Edit or Remove for one item.')
                    submitted=({capture.get('item_key'):capture.get('item')} if capture.get('operation')=='upsert' else capture.get('rows',{})) if isinstance(capture,dict) else {}
                    summary=[dict(key=str(key),reference=str(value.get('reference',''))[:40],description_length=len(str(value.get('description',''))),unit_length=len(str(value.get('unit',''))),has_description=bool(str(value.get('description','')).strip()),has_unit=bool(str(value.get('unit','')).strip())) for key,value in submitted.items() if isinstance(value,dict)] if isinstance(submitted,dict) else []
                    current_app.logger.info('BOQ service submitted capture: %s',json.dumps(dict(project_id=project_id,block_id=bid,level_id=lid,part=part,operation=capture.get('operation') if isinstance(capture,dict) else None,preview=payload.get('preview') is True,active_key=capture.get('active_key') if isinstance(capture,dict) else None,row_count=len(summary),rows=summary),sort_keys=True))
                if payload.get('preview') is True:
                    if part in ('electrical','plumbing','finishes'):
                        from .boq_service_schedules import preview
                    elif part=='stairs':
                        from .boq_staircase_schedules import preview
                    elif part in ('external_walls','internal_walls'):
                        from .boq_wall_schedules import preview
                    elif part in ('windows','doors'):
                        from .boq_opening_schedules import preview
                    elif part in STRUCTURAL_PROFILES:
                        from .boq_structural_schedules import preview
                    else:raise ValueError('This constituent has no structural schedule.')
                    preview_rows,preview_issues,preview_details=preview(db.session,state,uid,block,level,part,capture)
                    apply_quantity_inheritance(preview_rows,records,block,level,part,overrides,payload.get('inherit_previous',settings.get('inherit_previous',False)) is True)
                    clean,preview_total=evaluate_rows(preview_rows,overrides,preview_issues)
                    rollups=preview_rollups(state,block,level,part,preview_total,preview_rows,prior_basic)
                    if part in ('windows','doors'):
                        from .boq_opening_schedules import preview_wall_delta
                        delta=preview_wall_delta(db.session,state,uid,block,level,part,preview_rows[0]['measurement_editor'],prior_basic)
                        for scope in ('level','block','project'):rollups[scope]=fmt_money(Decimal(rollups[scope].replace(',',''))+delta)
                    db.session.rollback()
                    return jsonify(preview=True,services=[dict(key=r['key'],quantity_display=r.get('quantity_display','Required'),quantity_raw=(r.get('quantity') if r.get('quantity_source','manual')=='manual' else preview_rows[0]['measurement_editor']['quantity_sources'].get(r.get('quantity_source'),{}).get('quantity')),rate=r.get('rate',''),unit=r.get('unit',''),price_source=r.get('price_source',''),rate_override=r.get('rate_override',False)) for r in preview_rows[0].get('measurement_editor',{}).get('rows',[])] if part in ('electrical','plumbing','finishes') else [],staircases=[dict(key=r['key'],arrangement=r.get('arrangement',{})) for r in preview_rows[0].get('measurement_editor',{}).get('rows',[])] if part=='stairs' else [],walls=[dict(key=r['key'],area_display=r.get('area_display','Required')) for r in preview_rows[0].get('measurement_editor',{}).get('rows',[])] if part in ('external_walls','internal_walls') else [],openings=[dict(key=r['key'],rate=r.get('rate',''),total_display=display_decimal(r.get('total','0'))) for r in preview_rows[0].get('measurement_editor',{}).get('rows',[])] if part in ('windows','doors') else [],rows=[dict({k:r.get(k) for k in ('key','quantity_raw','rate_raw','amount','excluded_work','classification_bound','specified_source','schedule_total')},quantity_display=display_decimal(r.get('quantity_raw')),rate_display=display_decimal(r.get('rate_raw')),amount_display=display_decimal(r.get('amount')),zero_quantity=parse_decimal(r.get('quantity_raw'))==0) for r in preview_rows],total=str(preview_total),total_display=fmt_money(preview_total),adjustment_display=fmt_money(preview_total-sum((Decimal(str(c.get('amount_exact') or 0)) for c in state['cost_items'] if c.get('level_id')==lid and not c.get('basic_cost') and structural(c,state['nodes_by_id']) and (cost_part(c,state['nodes_by_id'])==part or part=='foundation_columns' and cost_part(c,state['nodes_by_id'])=='columns')),Decimal(0))),issues=list(dict.fromkeys(preview_issues)),rollups=rollups)
                if capture is not None:
                    if part not in part_names:raise ValueError('No measurement register applies to this constituent.')
                    if part in ('electrical','plumbing','finishes'):
                        from .boq_service_schedules import save as save_measurements
                    elif part=='stairs':
                        from .boq_staircase_schedules import save as save_measurements
                    elif part in ('external_walls','internal_walls'):
                        from .boq_wall_schedules import save as save_measurements
                    elif part in ('windows','doors'):
                        from .boq_opening_schedules import save as save_measurements
                    elif part in STRUCTURAL_PROFILES:
                        from .boq_structural_schedules import save as save_measurements
                    else:
                        from .boq_constituent_measurements import save as save_measurements
                    if save_measurements(db.session,state,uid,block,level,part,capture,payload.get('measurements_confirmed')):
                        measurements_changed=True
                        if payload.get('measurements_only') is True:
                            from .boq_working_revisions import refresh as mark_outdated
                            mark_outdated(db.session,project_id,uid)
                            db.session.commit();flash('Saved successfully','boq_saved')
                            return jsonify(saved=True,redirect=capture_return or request.url)
                        state=compute_project_state(project_id,uid,session=db.session,include_output_support=False)
                        rows,issues,details=calculate(db.session,state,uid,block,level,part)
                        source_versions={str(r['id']):r['revision'] for r in db.session.execute(text("SELECT id,revision FROM protrade_boq_geometry WHERE project_id=:pid AND user_id=:uid AND NOT(data ? 'basic_cost') AND NOT(data ? 'basic_rates') ORDER BY id"),dict(pid=project_id,uid=uid,lid=lid)).mappings()}

            except (ValueError,TypeError) as exc:log_service_rejection(exc);db.session.rollback();return jsonify(error=str(exc)),400
        if request.method=='POST' and payload.get('measurements_only') is True:
            db.session.commit();flash('Saved successfully','boq_saved')
            return jsonify(saved=True,redirect=capture_return or request.url)
        if request.method=='POST':
            saved_scope_rows={r['key']:r for r in settings.get('rows',[])}
            for row in rows:
                if row.get('classification_bound') and saved_scope_rows.get(row['key'],{}).get('classification_bound'):
                    inactive={key:value for key,value in settings.get('overrides',{}).get(row['key'],{}).items() if key!='rate'}
                    overrides[row['key']]=dict(inactive,**overrides.get(row['key'],{}))
        inherit_previous=settings.get('inherit_previous',False) if request.method!='POST' or inline_costing else payload.get('inherit_previous') is True
        if request.method=='POST':apply_quantity_inheritance(rows,records,block,level,part,overrides,inherit_previous)
        if request.method=='POST':
            for row in rows:
                price=rate_versions.get(row.get('common_material'),{})
                if inline_costing:row['individual_costing']=True
                elif price.get('project_rate'):row.update(rate_raw=price['rate'],project_common_rate=True)
        try:
            clean,total=evaluate_rows(rows,overrides,issues) if request.method=='POST' else (overrides,Decimal(settings.get('amount_exact') or 0))
        except (ValueError,TypeError) as exc:
            if request.method=='POST':log_service_rejection(exc);db.session.rollback();return jsonify(error=str(exc)),400
            raise
        if inline_costing and request.method=='POST':
            rows=[row for row in rows if parse_decimal(row.get('quantity_raw'))!=0 or row.get('partial_quantity') or row.get('excluded_work') and row.get('measurement_editor') or row.get('allowance_editable') or clean.get(row['key'])]
            # Retain archived/unchanged overrides, including zero or obsolete row keys.
            clean=dict(deepcopy(settings.get('overrides',{})),**{key:dict(settings.get('overrides',{}).get(key,{}),**value) for key,value in clean.items()})
            for key,value in overrides.items():
                if 'net_quantity' in value and value['net_quantity'] is None:clean.setdefault(key,{})['net_quantity']=None
            incomplete=not rows or any(incomplete_row(row) or row.get('partial_quantity') or row.get('opening_incomplete') or row.get('service_incomplete') for row in rows)
            if payload.get('inline_preview') is True:
                db.session.rollback()
                return jsonify(inline_snapshot(rows,total,issues))
            if incomplete:
                db.session.rollback()
                return jsonify(error='Complete the saved measurements and rates before saving costing. Existing costs have been retained.'),400
        if request.method=='POST' and part=='strip' and payload.get('preview_generate') is True:
            incomplete=any(incomplete_row(row) for row in rows)
            pending=any('unconfirmed' in note or 'cannot be deducted' in note for note in issues)
            report_rows=[dict(description=row['description']+(' (gross where intersections are unconfirmed)' if row.get('common_material')=='concrete' and pending else ''),unit=row['unit'],quantity=display_decimal(row['quantity_raw']) if row['quantity_raw'] is not None else 'Missing measurements',rate=display_decimal(row['rate_raw']) if row['rate_raw'] not in ('',None) else 'Missing rate',total=display_decimal(row['amount'])) for row in rows if Decimal(row['amount'])!=0 or incomplete_row(row)]
            db.session.rollback()
            return jsonify(generated=True,rows=report_rows,total=fmt_money(total),incomplete=incomplete)
        if request.method=='POST' and (not rows or any(incomplete_row(row) or row.get('partial_quantity') or row.get('opening_incomplete') or row.get('service_incomplete') for row in rows)):
            db.session.rollback()
            return jsonify(error='Complete the saved measurements and rates before replacing costing. Existing saved costs are unchanged.'),400
        existing=sum((Decimal(str(c.get('amount_exact') or 0)) for c in state['cost_items'] if c.get('level_id')==lid and not c.get('basic_cost') and structural(c,state['nodes_by_id']) and (not part or cost_part(c,state['nodes_by_id'])==part or part=='foundation_columns' and cost_part(c,state['nodes_by_id'])=='columns')),Decimal(0))
        if any(r.get('opening_incomplete') or r.get('service_incomplete') for r in rows):
            total=max(total,existing)
            if existing:issues.append('Legacy opening costs are retained until missing schedule rates/associations are reconciled.')
        incomplete=any(incomplete_row(r) for r in rows)
        if incomplete and not any(r.get('scoped_construction') for r in rows):
            total=max(total,existing)
            issues.append('Incomplete estimate: existing structural charges are retained as the minimum Basic Cost. Coverage remains provisional until quantities and relationships are reconciled.')
        if part not in ('external_walls','internal_walls','electrical','plumbing','finishes'):issues.append('Existing structural charges are credited against the Basic Cost total; additional DC costs are not credited or removed.')
        back=capture_return or url_for('mechanic_bp.project_boq_hub',project_id=project_id,shop_id=state['project']['shop_id'],tab='boq_register',block_id=bid,parent_id=lid)
        if request.method=='POST':
            candidates=[c for c in state['components'] if c.get('parent_id')==lid]
            cid=(old or {}).get('data',{}).get('basic_cost',{}).get('component_id')
            if cid not in {c['id'] for c in candidates}:cid=next((c['id'] for c in candidates if c['name']=='Structural Basic Cost'),None)
            if cid is None:cid= db.session.execute(text("INSERT INTO protrade_project_node(project_id,user_id,parent_id,node_type,name,component_category,sort_order) VALUES(:pid,:uid,:lid,'component','Structural Basic Cost','general',10) RETURNING id"),dict(pid=project_id,uid=uid,lid=lid)).scalar_one()
            data=deepcopy(old['data']) if old else {};prior=data.get('basic_cost')
            if prior:data.setdefault('basic_cost_history',[]).append(prior)
            entry=dict(inherit_previous=inherit_previous,component_id=cid,block_id=bid,amount_exact=str(total),rows=[{k:v for k,v in r.items() if k!='measurement_editor'} for r in rows],overrides=clean,saved_at=datetime.now(timezone.utc).isoformat(),issues=issues,source_revisions=source_versions)
            if inline_costing:entry['individual_rates']=True;entry['common_rate_versions']={key:value for key,value in rate_versions.items() if key in {row.get('common_material') for row in rows}}
            if part=='beams':entry['beam_depth_basis']='below_slab'
            if part:
                known=sum((Decimal(str(c.get('amount_exact') or 0)) for c in state['cost_items'] if c.get('level_id')==lid and not c.get('basic_cost') and structural(c,state['nodes_by_id'])),Decimal(0))
                entry=allocate_entry(prior_basic,part,entry,known,part_names,covered=existing)
            entry['requires_regeneration']=any(value.get('requires_regeneration',False) for value in entry.get('constituents',{}).values())
            data['basic_cost']=entry
            params=dict(pid=project_id,uid=uid,lid=lid,data=json.dumps(data),gid=old['id'] if old else None)
            if old:db.session.execute(text('UPDATE protrade_boq_geometry SET data=CAST(:data AS jsonb),revision=revision+1,updated_at=CURRENT_TIMESTAMP WHERE id=:gid AND project_id=:pid AND user_id=:uid'),params)
            else:db.session.execute(text("INSERT INTO protrade_boq_geometry(project_id,user_id,node_id,structural_id,label,data) VALUES(:pid,:uid,:lid,CAST(:sid AS uuid),'Basic Cost',CAST(:data AS jsonb))"),dict(params,sid=str(uuid.uuid4())))
            if measurements_changed and part not in ('electrical','plumbing','finishes'):
                # Independent item quantities do not alter other structural measurement schedules.
                try:
                    wall_change=part in ('external_walls','internal_walls')
                    if wall_change and level.get('construction_level',0)>0:
                        from .boq_service_schedules import model as finish_model,save as save_finishes
                        current=compute_project_state(project_id,uid,session=db.session,include_output_support=False)
                        finish_editor=finish_model(db.session,current,uid,block,level,'finishes',include_derived=True)
                        if any(r.get('finish_kind') for r in finish_editor['rows']):
                            # Retain owned source links even after both faces are later deselected.
                            save_finishes(db.session,current,uid,block,level,'finishes',dict(rows={r['key']:r for r in finish_editor['rows']}),True)
                    recalculate_dependents(db.session,state,uid,exclude=(lid,part),parts_only=('finishes',) if wall_change else None)
                    if wall_change and level.get('construction_level',0)>0 and not prior_basic.get('constituents',{}).get('finishes'):
                        current=compute_project_state(project_id,uid,session=db.session,include_output_support=False)
                        finish_editor=finish_model(db.session,current,uid,block,level,'finishes',include_derived=True)
                        if any(r.get('finish_kind') for r in finish_editor['rows']):retain_calculated(db.session,current,uid,block,level,'finishes')
                except (ValueError,TypeError) as exc:log_service_rejection(exc);db.session.rollback();return jsonify(error=str(exc)),400
            db.session.execute(text('UPDATE protrade_project_boq SET updated_at=CURRENT_TIMESTAMP WHERE id=:pid AND user_id=:uid'),params);db.session.commit();
            if not inline_costing:flash('Saved successfully','boq_saved')
            return jsonify(saved=True,redirect=capture_return or request.url,saved_cost=inline_snapshot(rows,total,issues) if inline_costing else None)
        from .boq_common_rates import resolve
        common_rates=state.get('_boq_common_prices') or resolve(db.session,project_id,uid,state['project']['shop_id'])
        editor=next((r.get('measurement_editor') for r in rows if r.get('measurement_editor')),None)
        if editor is None and part in ('windows','doors'):
            from .boq_opening_schedules import model as opening_editor
            editor=opening_editor(db.session,state,uid,block,level,part)
        if editor:
            from .boq_constituent_measurements import fields_for
            from .boq_superstructure import load
            local=load(db.session,project_id,uid,lid)
            sources_by_key={r['key']:r.get('geometry_id') or (local['id'] if local and r.get('source') in ('layout','layout_beam','layout_slab') else None) for r in editor['rows']}
            source_ids=list({gid for gid in sources_by_key.values() if gid is not None})
            dependents=set(db.session.execute(text('SELECT DISTINCT inherits_id FROM protrade_boq_geometry WHERE project_id=:pid AND user_id=:uid AND inherits_id=ANY(:ids) AND node_id<>:lid'),dict(pid=project_id,uid=uid,ids=source_ids,lid=lid)).scalars()) if source_ids else set()
            editor['dependent_keys']=[key for key,gid in sources_by_key.items() if gid in dependents]
            editor.update(cost_rows=[dict(key=r['key'],material=r.get('common_material'),specified_source=bool(r.get('specified_source'))) for r in rows],fields=editor['fields'] if editor.get('schedule') else fields_for(editor['kind']),labels=dict(editor.get('labels',{}),**{'area_m2':'Area (m2)','quantity':'Quantity','depth_mm':'Overall depth (mm)' if editor['kind']=='beams' else 'Depth below slab top (mm)','depth_start_mm':'Start depth (mm)','depth_end_mm':'End depth (mm)','column_quantity':'Columns'}),independent=bool((local or {}).get('data',{}).get('superstructure_capture',{}).get('inheritance_disabled')))
        return render_template('program_mechanic/project_boq/basic_cost.html',display_decimal=display_decimal,state=state,block=block,level=level,rows=rows,details=details,issues=list(dict.fromkeys(issues)),existing_total=str(existing),calculated_total=str(total),calculation_token=calculation_token,sources=source_versions,revision=old['revision'] if old else 0,measurement_editor=editor,regeneration_required=bool(settings.get('requires_regeneration') or settings.get('source_revisions')!=source_versions and (settings or editor and editor.get('rows'))),inherit_previous=inherit_previous,common_expected={key:dict(rate=p['rate'],source=p['source']) for key,p in common_rates.items()},common_rates=common_rates,constituent_name=part_names.get(part),back_url=back,save_url=request.url,template=FOUNDATION_TEMPLATE if level.get('construction_level')==0 else STOREY_TEMPLATE,setup_url=url_for('mechanic_bp.project_boq_hub',project_id=project_id,shop_id=state['project']['shop_id'],tab='project_setup',setup_view='measurements',block_id=bid,measurement_node_id=lid))
