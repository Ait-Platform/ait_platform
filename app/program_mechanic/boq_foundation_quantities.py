"""Foundation-to-slab quantities from saved measurements only; no rates or deductions."""
from decimal import Decimal, InvalidOperation, localcontext, ROUND_HALF_UP
from functools import wraps

REQUIRED='Measurement Required'
PI=Decimal('3.14159265358979323846264338327950288419716939937510')
STEEL_SCOPES=(('strip','Strip foundations'),('footings','Column footings'),('columns','Columns'),('piles','Piling / augering'),('slab','Ground slab'))


def decimal_quantities(function):
    @wraps(function)
    def calculate(*args,**kwargs):
        with localcontext() as precision:
            precision.prec=120
            return function(*args,**kwargs)
    return calculate


def value(raw, positive=False):
    if raw is None or str(raw).strip()=='':return None
    try:result=Decimal(str(raw))
    except (InvalidOperation,TypeError,ValueError):return None
    return result if result.is_finite() and (not positive or result>0) else None


def display(raw):
    if raw is None:return REQUIRED
    with localcontext() as precision:
        precision.prec=120
        return format(raw.quantize(Decimal('0.01'),rounding=ROUND_HALF_UP),',.2f')


def factor(unit):return {'mm':Decimal(1000),'cm':Decimal(100),'m':Decimal(1)}.get(unit)


def product(items):
    if any(item is None for item in items):return None
    with localcontext() as precision:
        precision.prec=120
        result=Decimal(1)
        for item in items:result*=item
        return result


@decimal_quantities
def slab_depths(capture,side,start,end):
    """Adapt old absolute levels / FFL depths without changing their stored meaning."""
    top=value(capture.get('slab_top'))
    if top is None:top=Decimal(0)
    def depth(raw,ref):
        override=value(side.get('point_depth_overrides',{}).get(str(ref).upper()))
        if override is not None:return override
        shared=value(side.get('shared_point_depths',{}).get(str(ref).upper()))
        if shared is not None:return shared
        amount=value(raw)
        if amount is None:return None
        if side.get('depth_reference')=='slab_top':return amount
        if capture.get('depth_basis')=='below_ffl':
            ffl=value(capture.get('ffl'))
            return top-ffl+amount if ffl is not None else None
        return top-amount
    from .boq_foundation_capture import reference_points
    pair=(side.get('start_point'),side.get('end_point'))
    if not all(pair):pair=reference_points(side.get('reference',''),capture.get('footprint','')) or (None,None)
    return depth(start,pair[0]),depth(end,pair[1])


@decimal_quantities
def footing_depth(group,capture):
    if group.get('depth_reference')=='slab_top':return value(group.get('depth'))
    top=value(capture.get('slab_top'))
    if top is None:top=Decimal(0)
    depth=value(group.get('depth'))
    if depth is not None:
        ffl=value(capture.get('ffl'))
        return top-ffl+depth if ffl is not None else None
    bottom=value(group.get('bottom_level'))
    return top-bottom if bottom is not None else None


@decimal_quantities
def footing_quantities(group,capture):
    scale=factor(capture.get('unit'))
    count=value(group.get('count'),True)
    dims=[value(group.get(key),True) for key in ('length','width','thickness')]
    footing_count=value(group.get('footing_count',group.get('count')))
    footing=Decimal(0) if footing_count==0 else product([footing_count,*dims])
    footing=footing/scale**3 if footing is not None and scale else None
    height=None
    mode=group.get('column_height_mode') or ('manual' if group.get('column_height') not in (None,'') else 'derived')
    if mode=='manual':height=value(group.get('column_height'))
    else:
        slab=value(capture.get('slab_thickness'),True);depth=footing_depth(group,capture)
        if slab is not None and depth is not None and dims[2] is not None:height=depth-slab-dims[2]
    if height is not None and height<0:height=None
    column=product([count,value(group.get('column_length'),True),value(group.get('column_width'),True),height])
    column=column/scale**3 if column is not None and scale else None
    # Individual schedule overrides stay on the original footing group identity.
    from .boq_measurement_engine import structural_quantities
    for kind,quantity,base in (('footings',footing_count,dict(length_mm=value(group.get('length')),width_mm=value(group.get('width')),thickness_mm=value(group.get('thickness')))),('foundation_columns',count,dict(length_mm=value(group.get('column_length')),width_mm=value(group.get('column_width')),height_mm=height))):
        patches=group.get('structural_overrides',{}).get(kind,{})
        if not patches and not (kind=='foundation_columns' and group.get('structural_overrides',{}).get('footings')):continue
        if quantity is None or scale is None:continue
        measured=[]
        for index in range(int(quantity)):
            row={k:str(v*1000/scale) if v is not None else '' for k,v in base.items()}
            if kind=='foundation_columns':
                member_height=member_column_height(group,capture,index,height)
                row['height_mm']=str(member_height*1000/scale) if member_height is not None else ''
            row.update(work_status=group.get('work_statuses',{}).get(kind,'new'));patch=dict(patches.get(str(index),{}))
            if kind=='foundation_columns' and patch.get('height_mode')=='level':patch.pop('height_mm',None)
            row.update(patch)
            measured.append(structural_quantities(row,kind)[0]['concrete'])
        total=sum(measured,Decimal(0)) if all(v is not None for v in measured) else None
        if kind=='footings':footing=total
        else:column=total
    return dict(footing_volume=footing,column_volume=column,column_height=height,
        footing_display=display(footing),column_display=display(column),height_display=display(height),height_mode=mode)


@decimal_quantities
def pile_quantities(group,unit):
    scale=factor(unit);count=value(group.get('count'),True);diameter=value(group.get('diameter'),True);depth=value(group.get('depth'),True)
    drilling=product([count,depth]);drilling=drilling/scale if drilling is not None and scale else None
    concrete=product([count,PI,diameter,diameter,depth]);concrete=concrete/(4*scale**3) if concrete is not None and scale else None
    kind='auger_piles' if group.get('kind')=='auger' else 'piles'
    patches=group.get('structural_overrides',{}).get(kind,{})
    if patches and count is not None and scale:
        from .boq_measurement_engine import structural_quantities
        values=[];lengths=[]
        for index in range(int(count)):
            row=dict(diameter_mm=str(diameter*1000/scale) if diameter is not None else '',depth_mm=str(depth*1000/scale) if depth is not None else '')
            row.update(patches.get(str(index),{}));values.append(structural_quantities(row,kind)[0]['concrete'])
            lengths.append(Decimal(0) if row.get('work_status') in ('retained','existing','removed') else value(row.get('depth_mm'))/1000 if value(row.get('depth_mm')) is not None else None)
        concrete=sum(values,Decimal(0)) if all(v is not None for v in values) else None
        drilling=sum(lengths,Decimal(0)) if all(v is not None for v in lengths) else None
    return dict(drilling_length=drilling,concrete_volume=concrete,drilling_display=display(drilling),concrete_display=display(concrete))


def explicit_area(capture,sources):
    entered=value(capture.get('floor_area_m2'),True)
    if entered is not None:return entered
    options=[]
    for source in sources:
        data=source['data'];raw=data.get('floor_area_m2',data.get('footprint',{}).get('floor_area_m2'))
        area=value(raw,True)
        if area is not None:options.append(area)
    unique=set(options)
    return next(iter(unique)) if len(unique)==1 else None


@decimal_quantities
def build_report(captures,sources):
    rows=[];totals={}
    def add(reference,description,material,unit,quantity,estimated=False,note='',aggregate=True):
        rows.append(dict(reference=reference,description=description,material=material,unit=unit,quantity=display(quantity),estimated=estimated,note=note))
        if aggregate:
            entry=totals.setdefault((material,unit),dict(known=Decimal(0),complete=True,estimated=False))
            if quantity is None:entry['complete']=False
            else:entry['known']+=quantity
            entry['estimated']|=estimated
    if not captures:
        for name,material,unit in [('Strip foundations','Concrete','m3'),('Column footings','Concrete','m3'),('Columns','Concrete','m3'),('Piling','Concrete','m3'),('Foundation brickwork','Brickwork','m3'),('Ground slab','Concrete','m3'),('Reinforcement','Steel','kg')]:add('',name,material,unit,None)
    for capture in captures:
        unit=capture.get('unit');scale=factor(unit);scope_volumes={key:[] for key,label in STEEL_SCOPES}
        for side in capture.get('sides',[]):
            reference=side['reference'];estimate=side.get('concrete_estimate')
            horizontal=value(estimate.get('horizontal_volume')) if estimate else None
            transition=value(estimate.get('transition_volume')) if estimate else None
            add(reference,'Strip horizontal concrete','Concrete','m3',horizontal)
            add(reference,'Estimated strip transition concrete','Concrete','m3',transition,True,'Allowance is a concrete estimate, not structural design.')
            scope_volumes['strip'].append(horizontal+transition if horizontal is not None and transition is not None else None)
            a=value(side.get('display_depth_start'));b=value(side.get('display_depth_end'))
            top=value(capture.get('slab_top'));slab=value(capture.get('slab_thickness'),True);thickness=value(side.get('thickness'),True)
            length=value(side.get('horizontal_length',side.get('length',side.get('original_horizontal_length'))),True)
            basis=capture.get('depth_basis');ffl=value(capture.get('ffl'));area=None
            if basis=='below_ffl' and ffl is not None and a is not None and b is not None:a,b=ffl-a,ffl-b
            elif basis!='levels':a=b=None
            if all(item is not None for item in (a,b,top,slab,thickness,length,scale)):
                heights=(top-slab-a-thickness,top-slab-b-thickness)
                if min(heights)>=0:area=length*sum(heights)/(2*scale**2)
            wall=value(side.get('brickwork_thickness',capture.get('brickwork_thickness')),True)
            masonry=area*wall/scale if area is not None and wall is not None and scale else None
            add(reference,'Foundation brickwork to slab underside','Brickwork','m2',area,note='Uses horizontal length and mean endpoint height; no overlap deductions.')
            add(reference,'Foundation brickwork material volume','Brickwork','m3',masonry)
        if not capture.get('sides'):
            add('','Strip foundations','Concrete','m3',None);scope_volumes['strip'].append(None)
            add('','Foundation brickwork','Brickwork','m2',None);add('','Foundation brickwork volume','Brickwork','m3',None)
        for group in capture.get('columns',[]):
            quantities=footing_quantities(group,capture);reference=group['reference']
            add(reference,'Grouped column footing concrete','Concrete','m3',quantities['footing_volume'])
            add(reference,'Grouped column concrete to slab underside','Concrete','m3',quantities['column_volume'],note='Column height: '+quantities['height_display']+' '+str(unit)+' ('+quantities['height_mode']+').')
            scope_volumes['footings'].append(quantities['footing_volume']);scope_volumes['columns'].append(quantities['column_volume'])
        if not capture.get('columns'):
            for key,label in [('footings','Column footing concrete'),('columns','Column concrete')]:add('',label,'Concrete','m3',None);scope_volumes[key].append(None)
        for group in capture.get('piles',[]):
            quantities=pile_quantities(group,unit)
            add(group['reference'],'Total drilling length','Drilling','m',quantities['drilling_length'])
            add(group['reference'],'Nominal grouped piling / auger concrete','Concrete','m3',quantities['concrete_volume'],note='Nominal cylinder; no overbreak allowance.')
            scope_volumes['piles'].append(quantities['concrete_volume'])
        if not capture.get('piles'):
            add('','Piling / auger concrete','Concrete','m3',None);scope_volumes['piles'].append(None)
        area=explicit_area(capture,sources);slab=value(capture.get('slab_thickness'),True)
        slab_volume=area*slab/scale if area is not None and slab is not None and scale else None
        # A Level slab is shared information; multiple capture records must not duplicate it.
        if len(captures)!=1:slab_volume=None
        add('','Ground slab concrete','Concrete','m3',slab_volume,note='Uses explicit floor area only; no inferred polygon or FAR area.')
        scope_volumes['slab'].append(slab_volume)
        specifications=capture.get('reinforcement',{})
        if not isinstance(specifications,dict):specifications={}
        for key,label in STEEL_SCOPES:
            spec=specifications.get(key,{})
            if not isinstance(spec,dict):spec={}
            mode=spec.get('mode');steel=None;estimated=mode=='allowance';bar_groups=[]
            if mode=='allowance':
                allowance=value(spec.get('kg_per_m3'));volumes=scope_volumes[key]
                if allowance is not None and allowance>=0 and volumes and all(volume is not None for volume in volumes):steel=allowance*sum(volumes)
            elif mode=='bars':
                groups=spec.get('groups',[]);weights=[]
                if not isinstance(groups,list):groups=[]
                bar_groups=groups
                for index,group in enumerate(groups):
                    count=value(group.get('count'));length=value(group.get('length_m'),True);mass=value(group.get('kg_per_m'),True)
                    weight=product([count,length,mass]) if count is not None and count>=0 and count==count.to_integral_value() else None
                    weights.append(weight)
                    add(label+' / '+(str(group.get('reference','')).strip() or 'Bar '+str(index+1)),'Specified reinforcement bar group','Steel','kg',weight,note='Total count x bar length (m) x entered kg/m.')
                if weights and all(weight is not None for weight in weights):steel=sum(weights)
            add(label,('Estimated steel allowance' if estimated else 'Specified reinforcement steel'),'Steel','kg',steel,estimated,
                'Contractor-entered kg/m3.' if estimated else 'Total bar count x length in m x specified kg/m. No structural requirements assumed.',aggregate=not bool(bar_groups))
    summary=[dict(material=material,unit=unit,quantity=display(entry['known']) if entry['complete'] else REQUIRED,
        known_subtotal=display(entry['known']) if not entry['complete'] else '',estimated=entry['estimated']) for (material,unit),entry in totals.items()]
    return dict(rows=rows,totals=summary,notes=[
        'Saved measurements only. No rates, costing, excavation charges or overlap deductions.',
        'Estimated transition quantities and steel allowances are not structural design specifications.',
        'Column height is to the underside of the slab; derived heights remain overridable.',
        'Missing, negative derived or ambiguous information is Measurement Required; known subtotals are incomplete.',
        'Floor area must be explicitly captured. Totals use unrounded quantities and display two decimals.'])


def member_column_height(group,capture,index,base_height):
    """Reuse the established one-footing-per-column group order; never infer shared supports."""
    if base_height is None:return None
    mode=group.get('column_height_mode') or ('manual' if group.get('column_height') not in ('',None) else 'derived')
    patch=group.get('structural_overrides',{}).get('footings',{}).get(str(index),{})
    thickness=value(patch.get('thickness_mm'));old=value(group.get('thickness'));scale=factor(capture.get('unit'))
    if mode=='manual' or thickness is None or old is None or not scale or value(group.get('footing_count',group.get('count')))!=value(group.get('count')):return base_height
    height=base_height+old-thickness*scale/1000
    return height if height>=0 else None
