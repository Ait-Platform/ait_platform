"""Saved, scoped Foundation-to-Slab report; never posts financial records."""
from copy import deepcopy
from decimal import Decimal
from .boq_foundation_quantities import value, display, factor, product, footing_quantities, pile_quantities, decimal_quantities, explicit_area, REQUIRED
from .boq_foundation_capture import reference_points
from .boq_measurement_engine import footprint_references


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


def boundary(capture):
    raw=capture.get('report_inputs',{}).get('boundary') or capture.get('footprint')
    if raw:
        try:return footprint_references(raw)[0]
        except ValueError:return []
    graph={}
    for side in capture.get('sides',[]):
        pair=reference_points(side['reference'])
        if not pair:return []
        a,b=pair;graph.setdefault(a,set()).add(b);graph.setdefault(b,set()).add(a)
    if len(graph)<3 or any(len(neighbors)!=2 for neighbors in graph.values()):return []
    first=min(graph);points=[first];previous=None;current=first
    while True:
        following=next((node for node in sorted(graph[current]) if node!=previous),None)
        if following==first:break
        if following is None or following in points:return []
        points.append(following);previous,current=current,following
    return points if len(points)==len(graph) else []


@decimal_quantities
def triangulate(capture,need,sources):
    """An explicit fan layout resolves reflection ambiguity; reject crossed/inconsistent geometry."""
    settings=capture.get('report_inputs',{});scale=factor(capture.get('unit'))
    geometry=deepcopy(capture)
    matches=[source for source in sources if source['id']==capture.get('source_footprint_id')]
    if not matches and len(sources)==1:matches=sources
    if len(matches)==1:
        footprint=matches[0]['data'].get('footprint',{})
        if not geometry.get('footprint'):geometry['footprint']=footprint.get('labels','')
        present={tuple(sorted(pair)) for side in geometry.get('sides',[]) if (pair:=reference_points(side['reference'],geometry.get('footprint','')))}
        for segment in footprint.get('segments',[]):
            pair=reference_points(segment['reference'],geometry.get('footprint',''))
            if pair and tuple(sorted(pair)) not in present and scale and value(segment.get('length_mm'),True) is not None:
                geometry.setdefault('sides',[]).append(dict(reference=segment['reference'],horizontal_length=str(value(segment['length_mm'])*scale/1000)))
    points=boundary(geometry)
    # Retain an explicitly saved contractor area when no ordered geometry exists.
    if not points and explicit_area(capture,sources) is not None:return explicit_area(capture,sources)
    if not points:
        need('report_inputs.boundary','Ordered slab boundary points (comma separated)',kind='text')
        return None
    lengths={};conflict=False
    def put(a,b,raw):
        nonlocal conflict
        length=value(raw,True)
        if length is None:return
        key=tuple(sorted((a,b)))
        if key in lengths and lengths[key]!=length:conflict=True
        lengths[key]=length
    for side in geometry.get('sides',[]):
        pair=reference_points(side['reference'],','.join(points))
        if pair:put(*pair,side.get('horizontal_length',side.get('length')))
    for key,raw in settings.get('diagonals',{}).items():
        pair=reference_points(key,','.join(points))
        if pair:put(*pair,raw)
    required=set()
    for i in range(1,len(points)-1):
        for a,b in ((points[0],points[i]),(points[i],points[i+1]),(points[0],points[i+1])):required.add(tuple(sorted((a,b))))
    missing=False
    for a,b in sorted(required):
        if (a,b) not in lengths:
            need('report_inputs.diagonals.'+a+'-'+b,'Slab side / diagonal '+a+'-'+b+' ('+str(capture.get('unit'))+')');missing=True
    for i in range(2,len(points)-1):
        if settings.get('triangle_layout',{}).get(str(i)) not in ('left','right'):
            need('report_inputs.triangle_layout.'+str(i),'Triangle '+points[0]+' / '+points[i]+' / '+points[i+1]+' orientation',kind='select',options=[['left','Left turn about '+points[0]],['right','Right turn about '+points[0]]]);missing=True
    if missing or not scale:return None
    if conflict:
        need('report_inputs.boundary','Conflicting saved lengths: edit the Measurement Register or remove the obsolete additional diagonal',kind='issue');return None
    coordinates=[(Decimal(0),Decimal(0)),(lengths[tuple(sorted(points[:2]))],Decimal(0))]
    layout=settings.get('triangle_layout',{})
    for i in range(1,len(points)-1):
        key=str(i);direction=layout.get(key)
        if i==1 and direction not in ('left','right'):direction='left'  # Global reflection does not change area.
        if direction not in ('left','right'):
            need('report_inputs.triangle_layout.'+key,'Triangle '+points[0]+' / '+points[i]+' / '+points[i+1]+' orientation',kind='select',options=[['left','Left turn about '+points[0]],['right','Right turn about '+points[0]]]);missing=True;continue
        a=lengths[tuple(sorted((points[0],points[i])))];b=lengths[tuple(sorted((points[0],points[i+1])))];c=lengths[tuple(sorted((points[i],points[i+1])))]
        if min(a+b-c,a+c-b,b+c-a)<=0:
            need('report_inputs.boundary','Invalid triangle '+points[0]+' / '+points[i]+' / '+points[i+1]+': correct saved lengths / diagonals in Common Information',kind='issue');return None
        cosine=(a*a+b*b-c*c)/(2*a*b);sine=(1-cosine*cosine).sqrt()*(1 if direction=='left' else -1)
        if missing:continue
        x,y=coordinates[-1];coordinates.append((b*(x*cosine-y*sine)/a,b*(x*sine+y*cosine)/a))
    if missing:return None
    def cross(a,b,c):return (b[0]-a[0])*(c[1]-a[1])-(b[1]-a[1])*(c[0]-a[0])
    def on(a,b,c):return cross(a,b,c)==0 and min(a[0],b[0])<=c[0]<=max(a[0],b[0]) and min(a[1],b[1])<=c[1]<=max(a[1],b[1])
    def intersects(a,b,c,d):
        p,q,r,s=cross(a,b,c),cross(a,b,d),cross(c,d,a),cross(c,d,b)
        return (p*q<0 and r*s<0) or on(a,b,c) or on(a,b,d) or on(c,d,a) or on(c,d,b)
    count=len(points)
    for i in range(count):
        for j in range(i+1,count):
            if j in (i,(i+1)%count) or i==(j+1)%count:continue
            if intersects(coordinates[i],coordinates[(i+1)%count],coordinates[j],coordinates[(j+1)%count]):
                need('report_inputs.boundary','Slab boundary crosses itself: correct point order / triangle orientations in Common Information',kind='issue');return None
    for (a,b),length in lengths.items():
        if a not in points or b not in points:continue
        x,y=coordinates[points.index(a)];u,v=coordinates[points.index(b)]
        measured=((x-u)**2+(y-v)**2).sqrt()
        if abs(measured-length)>max(Decimal('0.00000001'),length*Decimal('0.00000001')):
            need('report_inputs.boundary','Inconsistent slab geometry: correct '+a+'-'+b+' in the Measurement Register / Common Information',kind='issue');return None
    area=abs(sum(coordinates[i][0]*coordinates[(i+1)%count][1]-coordinates[(i+1)%count][0]*coordinates[i][1] for i in range(count)))/2
    if area<=0:
        need('report_inputs.boundary','Slab boundary must enclose a positive area',kind='text');return None
    return value(capture.get('floor_area_m2'),True) or area/scale**2


@decimal_quantities
def build_report(records,sources,options):
    requirements=[];details=[];materials={};saved=[]
    def add(description,material,unit,quantity,estimated=False,billable=True):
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
            key=str(rid)+':'+path
            if not any(row['key']==key for row in requirements):requirements.append(dict(key=key,record_id=rid,path=path,label=label,kind=kind,options=options or []))
        def number(path,label,positive=True):
            obj=capture
            for part in path.split('.'):obj=obj[int(part)] if isinstance(obj,list) else obj.get(part,{})
            result=value(obj,positive)
            if result is None:need(path,label)
            return result
        if not scale:need('unit','Measurement unit',kind='select',options=[['mm','mm'],['cm','cm'],['m','m']])
        scope={key:[] for key in ('strip','footings','columns','piles','slab')}
        if capture.get('sides'):
            number('slab_top','Top of Slab',False);number('slab_thickness','Slab thickness');number('brickwork_thickness','Foundation brickwork thickness')
            if capture.get('depth_basis') not in ('levels','below_ffl'):need('depth_basis','Strip endpoint depth basis',kind='select',options=[['levels','Levels on shared datum'],['below_ffl','Depths below FFL']])
            if capture.get('depth_basis')=='below_ffl':number('ffl','FFL',False)
        for i,side in enumerate(capture.get('sides',[])):
            prefix='sides.'+str(i)+'.';ref=side['reference']
            length=value(side.get('horizontal_length',side.get('length',side.get('original_horizontal_length'))),True)
            if length is None:need(prefix+'horizontal_length',ref+' horizontal length')
            width=number(prefix+'width',ref+' foundation width');thickness=number(prefix+'thickness',ref+' foundation thickness')
            a=value(side.get('display_depth_start'));b=value(side.get('display_depth_end'))
            if a is None:a=number(prefix+'depth_start',ref+' depth at start',False)
            if b is None:b=number(prefix+'depth_end',ref+' depth at end',False)
            horizontal=product([length,width,thickness]);horizontal=horizontal/scale**3 if horizontal is not None and scale else None
            allowance=abs(a-b)+2*thickness if a is not None and b is not None and thickness is not None and a!=b else Decimal(0) if a is not None and b is not None and thickness is not None else None
            transition=product([allowance,width,thickness]);transition=transition/scale**3 if transition is not None and scale else None
            total=horizontal+transition if horizontal is not None and transition is not None else None
            add(ref+' horizontal foundation concrete','Concrete','m3',horizontal);add(ref+' Estimated transition concrete','Concrete','m3',transition,True);scope['strip'].append((ref,total))
            top=value(capture.get('slab_top'));slab=value(capture.get('slab_thickness'),True);ffl=value(capture.get('ffl'))
            if capture.get('depth_basis')=='below_ffl' and ffl is not None and a is not None and b is not None:a,b=ffl-a,ffl-b
            elif capture.get('depth_basis')!='levels':a=b=None
            wall=value(capture.get('brickwork_thickness'),True);masonry=None
            if all(v is not None for v in (length,thickness,a,b,top,slab,wall,scale)):
                heights=(top-slab-a-thickness,top-slab-b-thickness)
                if min(heights)>=0:masonry=length*sum(heights)*wall/(2*scale**3)
                else:
                    need(prefix+'depth_start',ref+' invalid brickwork height: correct start depth');need(prefix+'depth_end',ref+' invalid brickwork height: correct end depth')
            add(ref+' foundation brickwork to slab underside','Foundation brickwork','m3',masonry)
        for i,group in enumerate(capture.get('columns',[])):
            prefix='columns.'+str(i)+'.';ref=group['reference']
            for key in ('count','length','width','thickness','column_length','column_width'):number(prefix+key,ref+' '+key.replace('_',' '))
            q=footing_quantities(group,capture)
            if q['column_height'] is None:need(prefix+'column_height',ref+' column height to slab underside (override)')
            add(ref+' grouped footing concrete','Concrete','m3',q['footing_volume']);add(ref+' grouped column concrete','Concrete','m3',q['column_volume'])
            scope['footings'].append((ref,q['footing_volume']));scope['columns'].append((ref,q['column_volume']))
        for i,group in enumerate(capture.get('piles',[])):
            for key in ('count','diameter','depth'):number('piles.'+str(i)+'.'+key,group['reference']+' '+key)
            q=pile_quantities(group,capture.get('unit'));add(group['reference']+' nominal piling concrete','Concrete','m3',q['concrete_volume']);scope['piles'].append((group['reference'],q['concrete_volume']))
            add(group['reference']+' drilling length (covered by TLB hire; not charged)','Drilling','m',q['drilling_length'],billable=False)
        if record['id']==records[0]['id']:
            area=triangulate(capture,need,sources)
            slab=number('slab_thickness','Slab thickness');slab_volume=area*slab/scale if area is not None and slab is not None and scale else None
            add('Ground slab concrete','Concrete','m3',slab_volume);scope['slab'].append(('Ground slab',slab_volume))
            mesh=str(settings.get('mesh_reference','')).strip()
            if not mesh:need('report_inputs.mesh_reference','BRC mesh reference',kind='text')
            overlap=value(settings.get('mesh_overlap_percent'))
            if overlap is None or overlap<0:need('report_inputs.mesh_overlap_percent','BRC mesh overlap allowance (%)');overlap=None
            mesh_area=area*(1+overlap/100) if area is not None and overlap is not None else None
            add('BRC mesh '+mesh,'BRC mesh','m2',mesh_area,True)
        for key,entries in scope.items():
            if not entries:continue
            spec=capture.get('reinforcement',{}).get(key,{})
            allowance=value(spec.get('kg_per_m3'))
            if spec.get('mode')=='bars':
                weights=[product([value(g.get('count'),True),value(g.get('length_m'),True),value(g.get('kg_per_m'),True)]) for g in spec.get('groups',[])]
                steel=sum(weights) if weights and all(w is not None for w in weights) else None
                if steel is None:need('reinforcement.'+key+'.kg_per_m3',key+' Estimated reinforcement allowance (kg/m3)'+(' excluding BRC mesh' if key=='slab' else ''))
                add(key+' specified reinforcement','Reinforcement steel','kg',steel)
            else:
                if allowance is None or allowance<0:need('reinforcement.'+key+'.kg_per_m3',key+' Estimated reinforcement allowance (kg/m3)'+(' excluding BRC mesh' if key=='slab' else ''));allowance=None
                for ref,volume in entries:add(ref+' Estimated '+key+' reinforcement','Reinforcement steel','kg',product([volume,allowance]),True)
    if not records:return dict(requirements=[],rows=[],details=[],grand_total=REQUIRED,notes=['Measurement Required: capture common information and measurements first.'],records=[])
    rows=[];grand=Decimal(0);complete=True
    primary=records[0]['data']['foundation_capture'];rate_settings=primary.get('report_inputs',{}).get('rates',{})
    for (material,unit),entry in materials.items():
        key=material+'|'+unit;choices=rate_options(options,unit);choice=rate_settings.get(key,{})
        selected=next((o for o in choices if o['source']==choice.get('source')),None)
        if not choice:
            exact=[o for o in choices if any(option['source_key']==o['source'] and str(option.get('description','')).strip().casefold()==material.casefold() for option in options)]
            if len(exact)==1:selected=exact[0]
        rate=value(choice.get('override')) if choice.get('override') not in (None,'') else value(selected['rate']) if selected else None
        if rate is None or rate<0:
            requirements.append(dict(key='rate:'+key,record_id=records[0]['id'],path='rate:'+key,label=material+' rate per '+unit,kind='rate',options=choices))
        quantity=entry['quantity'] if entry['complete'] else None;total=product([quantity,rate])
        if total is None:complete=False
        else:grand+=total
        rows.append(dict(description=material+(' '+str(primary.get('report_inputs',{}).get('mesh_reference','')) if material=='BRC mesh' else '')+(' (includes Estimated quantities)' if entry['estimated'] else ''),unit=unit,quantity=display(quantity),rate=display(rate),total=display(total),rate_source=selected['label'] if selected else 'Contractor override'))
    return dict(requirements=requirements,rows=rows,details=details,grand_total=display(grand) if complete else REQUIRED,known_subtotal=display(grand),records=saved,sources=[dict(id=source['id'],revision=source['revision']) for source in sources],notes=['Each material row is its subtotal. Quantities and amounts use unrounded values; displayed to two decimal places. An explicit saved floor-area override takes precedence after geometry validation.','Estimated steel / mesh allowances and transition quantities are not structural design requirements.','No excavation charge, foundation overlap deduction or posting to Item Costing.'])
