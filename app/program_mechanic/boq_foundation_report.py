"""Saved, scoped Foundation-to-Slab report; never posts financial records."""
import re
from copy import deepcopy
from decimal import Decimal
from .boq_foundation_quantities import value, display, factor, product, footing_quantities, pile_quantities, decimal_quantities, explicit_area, REQUIRED


PROVISIONAL_CONCRETE_RATE = Decimal(1800)
PROVISIONAL_BRICKWORK_RATE = Decimal(2500)
PROVISIONAL_STEEL_RATE = Decimal(22)

def normalized_unit(unit):
    return str(unit or '').replace('\u00b3','3').replace('\u00b2','2').lower().strip()


def rate_options(options,unit):
    result=[]
    for option in options:
        if normalized_unit(option.get('unit'))!=unit:continue
        raw=option.get('material_rate')
        if raw is None and option.get('rate_mode')=='combined':raw=option.get('combined_rate')
        rate=value(raw)
        if rate is not None and rate>=0:
            result.append(dict(source=option['source_key'],label=option['label'],rate=str(rate)))
    return result


@decimal_quantities
def build_report(records,sources,options,include_slab=True,constituent=None):
    requirements=[];details=[];materials={};saved=[];warnings=[]
    def add(description,material,unit,quantity,estimated=False,billable=True):
        title=description.lower()
        matches={
            'strip':any(t in title for t in ('horizontal foundation concrete','transition concrete','strip reinforcement')) or 'strip specified reinforcement' in title,
            'footings':any(t in title for t in ('grouped footing concrete','footings reinforcement')) or 'footings specified reinforcement' in title,
            'foundation_columns':any(t in title for t in ('grouped column concrete','columns reinforcement')) or 'columns specified reinforcement' in title,
            'foundation_brickwork':'foundation brickwork to slab underside' in title,
            'ground_slab':title=='ground slab concrete' or title.startswith('brc mesh') or 'slab reinforcement' in title or 'slab specified reinforcement' in title,
        }
        if constituent and not matches.get(constituent,False):return
        details.append(dict(description=description,material=material,unit=unit,quantity=display(quantity),estimated=estimated))
        if not billable:return
        entry=materials.setdefault((material,unit),dict(quantity=Decimal(0),complete=True,estimated=False))
        if quantity is None:entry['complete']=False
        else:entry['quantity']+=quantity
        entry['estimated']|=estimated
    for record in records:
        capture=record['data']['foundation_capture'];settings=capture.get('report_inputs',{});scale=factor(capture.get('unit'));rid=record['id']
        saved.append(dict(id=rid,revision=record['revision']))
        def need(path,label,kind='number',options=None):
            message=label+': '+REQUIRED+' (edit saved measurements)'
            if message not in warnings:warnings.append(message)
        def number(path,label,positive=True):
            obj=capture
            for part in path.split('.'):obj=obj[int(part)] if isinstance(obj,list) else obj.get(part,{})
            result=value(obj,positive)
            if result is None:need(path,label)
            return result
        if not scale:need('unit','Measurement unit',kind='select',options=[['mm','mm'],['cm','cm'],['m','m']])
        scope={key:[] for key in ('strip','footings','columns','piles','slab')}
        if capture.get('sides'):
            number('slab_thickness','Slab thickness')
        for i,side in enumerate(capture.get('sides',[])):
            if side.get('network_duplicate'):
                warnings.append('Duplicate segment '+side['reference']+' is excluded; correct the saved duplicate.');continue
            if side.get('point_conflict'):warnings.append('Conflicting shared point at '+side['reference']+'. Resolve in Shared Points.')
            prefix='sides.'+str(i)+'.';ref=side['reference']
            length=value(side.get('horizontal_length',side.get('length',side.get('original_horizontal_length'))),True)
            if length is None:need(prefix+'horizontal_length',ref+' horizontal length')
            width=number(prefix+'width',ref+' foundation width');thickness=number(prefix+'thickness',ref+' foundation thickness')
            a=value(side.get('display_depth_start'));b=value(side.get('display_depth_end'))
            if a is None:need(prefix+'depth_start',ref+' depth from slab top at start')
            if b is None:need(prefix+'depth_end',ref+' depth from slab top at end')
            horizontal=product([length,width,thickness]);horizontal=horizontal/scale**3 if horizontal is not None and scale else None
            allowance=abs(a-b)+2*thickness if a is not None and b is not None and thickness is not None and a!=b else Decimal(0) if a is not None and b is not None and thickness is not None else None
            transition=product([allowance,width,thickness]);transition=transition/scale**3 if transition is not None and scale else None
            if side.get('work_statuses',{}).get('strip') in ('retained','existing','removed'):horizontal=transition=Decimal(0)
            patches=side.get('structural_overrides',{}).get('strip',{})
            if patches and scale:
                from .boq_measurement_engine import structural_quantities
                measured=dict(length_mm=str(length*1000/scale) if length is not None else '',width_mm=str(width*1000/scale) if width is not None else '',thickness_mm=str(thickness*1000/scale) if thickness is not None else '',depth_start_mm=str(a*1000/scale) if a is not None else '',depth_end_mm=str(b*1000/scale) if b is not None else '',legacy_transition=True,work_status=side.get('work_statuses',{}).get('strip','new'))
                measured.update(patches.get('0',{}));horizontal=structural_quantities(measured,'strip')[0]['concrete'];transition=Decimal(0)
            total=horizontal+transition if horizontal is not None and transition is not None else None
            add(ref+' horizontal foundation concrete','Concrete','m3',horizontal);add(ref+' Estimated transition concrete','Concrete','m3',transition,True);scope['strip'].append((ref,total))
            slab=value(capture.get('slab_thickness'),True)
            wall=value(side.get('brickwork_thickness',capture.get('brickwork_thickness')),True)
            if wall is None and scale:
                primary_capture=records[0]['data']['foundation_capture'];primary_scale=factor(primary_capture.get('unit'))
                shared_wall=value(primary_capture.get('brickwork_thickness'),True)
                if shared_wall is not None and primary_scale:wall=shared_wall*scale/primary_scale
            masonry=None
            if all(v is not None for v in (length,thickness,a,b,slab,wall,scale)):
                heights=(a-slab-thickness,b-slab-thickness)
                if min(heights)>=0:masonry=length*sum(heights)*wall/(2*scale**3)
                else:
                    need(prefix+'depth_start',ref+' invalid brickwork height: correct start depth');need(prefix+'depth_end',ref+' invalid brickwork height: correct end depth')
            if side.get('work_statuses',{}).get('foundation_brickwork') in ('retained','existing','removed'):masonry=Decimal(0)
            add(ref+' foundation brickwork to slab underside','Foundation brickwork','m3',masonry)
        for i,group in enumerate(capture.get('columns',[])):
            prefix='columns.'+str(i)+'.';ref=group['reference']
            for key in ('count','length','width','thickness','column_length','column_width'):number(prefix+key,ref+' '+key.replace('_',' '))
            q=footing_quantities(group,capture)
            if group.get('work_statuses',{}).get('footings') in ('retained','existing','removed') and not group.get('structural_overrides',{}).get('footings'):q['footing_volume']=Decimal(0)
            if group.get('work_statuses',{}).get('foundation_columns') in ('retained','existing','removed') and not group.get('structural_overrides',{}).get('foundation_columns'):q['column_volume']=Decimal(0)
            if q['column_height'] is None:need(prefix+'column_height',ref+' column height to slab underside (override)')
            add(ref+' grouped footing concrete','Concrete','m3',q['footing_volume']);add(ref+' grouped column concrete','Concrete','m3',q['column_volume'])
            scope['footings'].append((ref,q['footing_volume']));scope['columns'].append((ref,q['column_volume']))
        for i,group in enumerate(capture.get('piles',[])):
            for key in ('count','diameter','depth'):number('piles.'+str(i)+'.'+key,group['reference']+' '+key)
            q=pile_quantities(group,capture.get('unit'));add(group['reference']+' nominal piling concrete','Concrete','m3',q['concrete_volume']);scope['piles'].append((group['reference'],q['concrete_volume']))
            add(group['reference']+' drilling length (covered by TLB hire; not charged)','Drilling','m',q['drilling_length'],billable=False)
        if include_slab and record['id']==records[0]['id']:
            area=explicit_area(capture,sources)
            slab=number('slab_thickness','Slab thickness');slab_volume=area*slab/scale if area is not None and slab is not None and scale else None
            if capture.get('work_statuses',{}).get('ground_slab') in ('retained','existing','removed'):slab_volume=Decimal(0)
            add('Ground slab concrete','Concrete','m3',slab_volume);scope['slab'].append(('Ground slab',slab_volume))
            mesh=str(settings.get('mesh_reference') or 'Ref. 193').strip()
            overlap=value(settings.get('mesh_overlap_percent')) if settings.get('mesh_overlap_percent') not in (None,'') else Decimal(10)
            if overlap is not None and overlap<0:overlap=None
            mesh_area=area*(1+overlap/100) if area is not None and overlap is not None else None
            if capture.get('work_statuses',{}).get('ground_slab') in ('retained','existing','removed'):mesh_area=Decimal(0)
            add('BRC mesh '+mesh,'BRC mesh','m2',mesh_area,True)
        for key,entries in scope.items():
            if not entries:continue
            spec=capture.get('reinforcement',{}).get(key,{})
            if key=='slab' and not spec.get('mode') and spec.get('kg_per_m3') in (None,''):continue  # Default slab reinforcement is BRC mesh only.
            allowance=value(spec.get('kg_per_m3'))
            if key!='slab' and spec.get('mode')!='bars' and spec.get('kg_per_m3') in (None,''):allowance=Decimal(120 if key=='strip' else 200 if key=='columns' else 80)
            if spec.get('mode')=='bars':
                weights=[]
                for bar in spec.get('groups',[]):
                    count=value(bar.get('count'))
                    weights.append(product([count,value(bar.get('length_m'),True),value(bar.get('kg_per_m'),True)]) if count is not None and count>=0 and count==count.to_integral_value() else None)
                steel=sum(weights) if weights and all(w is not None for w in weights) else None
                if all(volume==0 for ref,volume in entries):steel=Decimal(0)
                elif any(volume==0 for ref,volume in entries):
                    steel=None;warnings.append('Specified '+key+' steel schedule has mixed retained/removed and chargeable elements; supply the engineer-specified net quantity for the revised scope.')
                if steel is None:need('reinforcement.'+key+'.kg_per_m3',key+' Estimated reinforcement allowance (kg/m3)'+(' excluding BRC mesh' if key=='slab' else ''))
                add(key+' specified reinforcement','Reinforcement steel','kg',steel)
            else:
                if allowance is None or allowance<0:need('reinforcement.'+key+'.kg_per_m3',key+' Estimated reinforcement allowance (kg/m3)'+(' excluding BRC mesh' if key=='slab' else ''));allowance=None
                for ref,volume in entries:add(ref+' Estimated '+key+' reinforcement','Reinforcement steel','kg',product([volume,allowance]),True)
    if not records:return dict(requirements=[],rows=[],details=[],grand_total=REQUIRED,notes=['Measurement Required: capture common information and measurements first.'],records=[])
    rows=[];grand=Decimal(0);complete=bool(materials)
    primary=records[0]['data']['foundation_capture'];rate_settings=primary.get('report_inputs',{}).get('rates',{})
    for (material,unit),entry in materials.items():
        key=material+'|'+unit;choices=rate_options(options,unit);choice=rate_settings.get(key,{})
        selected=next((o for o in choices if o['source']==choice.get('source')),None);exact=[]
        if not selected:
            mesh_reference=str(primary.get('report_inputs',{}).get('mesh_reference') or 'Ref. 193')
            mesh_tokens=re.findall(r'\d+',mesh_reference)
            def matches(option):
                description=str(option.get('description','')).strip().casefold()
                if material=='BRC mesh':
                    return ('brc' in description or 'mesh' in description) and bool(mesh_tokens) and re.findall(r'\d+',description)==mesh_tokens
                return description==material.casefold()
            exact=list({option['source_key']:option for option in options if normalized_unit(option.get('unit'))==unit and matches(option)}.values())
            if len(exact)==1:selected=next((o for o in choices if o['source']==exact[0]['source_key']),None)
        rate=value(choice.get('override')) if choice.get('override') not in (None,'') else value(selected['rate']) if selected else None
        rate_status='Contractor override' if choice.get('override') not in (None,'') and rate is not None else 'Unified Price List'
        provisional=False
        if rate is None or rate<0:
            provisional_rates={('Concrete','m3'):PROVISIONAL_CONCRETE_RATE,('Foundation brickwork','m3'):PROVISIONAL_BRICKWORK_RATE,('Reinforcement steel','kg'):PROVISIONAL_STEEL_RATE}
            mesh_numbers=re.findall(r'\d+',str(primary.get('report_inputs',{}).get('mesh_reference') or 'Ref. 193'))
            if mesh_numbers==['193']:provisional_rates[('BRC mesh','m2')]=Decimal(65)
            rate=provisional_rates.get((material,unit));provisional=rate is not None
            rate_status='Provisional estimate' if provisional else 'Rate Required'
        quantity=entry['quantity'] if entry['complete'] else None;total=product([quantity,rate])
        if total is None:complete=False
        else:grand+=total
        rows.append(dict(description=material+(' '+str(primary.get('report_inputs',{}).get('mesh_reference') or 'Ref. 193') if material=='BRC mesh' else ''),unit=unit,quantity=display(quantity),quantity_raw=format(quantity,'f') if quantity is not None else None,rate_raw=format(rate,'f') if rate is not None else '',rate_key=key,rate=display(rate) if rate is not None else rate_status,total=display(total),rate_basis=rate_status,provisional=provisional,price_source=selected['source'] if selected else choice.get('source','')))
    rid=records[0]['id'];scale=factor(primary.get('unit'))
    area=explicit_area(primary,sources);wall=value(primary.get('brickwork_thickness'),True)
    additional=[dict(key=str(rid)+':floor_area_m2',record_id=rid,path='floor_area_m2',label='Slab area (m2) - supplied from drawing',kind='number',value=str(area) if area is not None else ''),
        dict(key=str(rid)+':brickwork_thickness',record_id=rid,path='brickwork_thickness',label='Foundation brickwork thickness (mm)',kind='number',value=str(wall*1000/scale) if wall is not None and scale else '',input_unit='mm')]
    if include_slab and (area is None or wall is None):requirements=additional
    return dict(requirements=requirements,rows=rows,details=details,grand_total=display(grand) if complete else REQUIRED,known_subtotal=display(grand),records=saved,additional=additional,warnings=warnings,sources=[dict(id=source['id'],revision=source['revision']) for source in sources],notes=['Conservative reinforcement allowances have been included for budgeting purposes to minimise the risk of underestimating material costs. Actual reinforcement requirements shall comply with the structural engineer’s specifications. Any reduction in material requirements may result in a saving to the contractor.'])


@decimal_quantities
def build_entry_report(records,sources,options,kind,gid,entry_id):
    name={'side':'sides','footing':'columns','pile':'piles'}.get(kind)
    if not name:raise ValueError('Invalid entry type.')
    record=deepcopy(next(row for row in records if row['id']==gid));capture=record['data']['foundation_capture']
    entry=next(row for row in capture.get(name,[]) if str(row.get('id'))==entry_id)
    for key in ('sides','columns','piles'):capture[key]=[entry] if key==name else []
    capture.setdefault('report_inputs',{})['rates']=deepcopy(records[0]['data']['foundation_capture'].get('report_inputs',{}).get('rates',{}))
    if not value(capture.get('brickwork_thickness'),True):
        primary=records[0]['data']['foundation_capture'];wall=value(primary.get('brickwork_thickness'),True);source_scale=factor(primary.get('unit'));target_scale=factor(capture.get('unit'))
        if wall is not None and source_scale and target_scale:capture['brickwork_thickness']=format(wall*target_scale/source_scale,'f')
    scopes=['strip'] if kind=='side' else ['footings','columns'] if kind=='footing' else ['piles']
    for key in scopes:
        spec=capture.get('reinforcement',{}).get(key,{})
        if spec.get('mode')=='bars':spec['groups']=[bar for bar in spec.get('groups',[]) if str(bar.get('reference','')).strip().upper()==entry['reference'].upper()]
    result=build_report([record],sources,options,include_slab=False);result.update(entry_report=True,entry_reference=entry['reference'])
    if kind=='side':
        estimate=entry.get('concrete_estimate') or {};scale=factor(capture.get('unit'))
        for key,label in [('original_length','Horizontal length'),('level_difference','Endpoint depth difference'),('transition_allowance','Estimated transition allowance'),('effective_length','Estimated effective foundation length')]:
            amount=value(estimate.get(key));result['details'].insert(0,dict(description=label,unit='m',quantity=display(amount/scale) if amount is not None and scale else REQUIRED))
    return result
