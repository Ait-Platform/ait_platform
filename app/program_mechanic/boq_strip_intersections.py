"""Declared strip/footing intersections, not automatic spatial detection."""
from copy import deepcopy
from decimal import Decimal
from .boq_measurement_engine import number

FIELDS=('count','length_mm','width_mm','thickness_mm','intersection_length_mm','intersection_width_mm','intersection_thickness_mm')

def normalise(raw):
    if not isinstance(raw,list) or len(raw)>500:raise ValueError('Use up to 500 declared intersections.')
    result=[];seen=set()
    for entry in raw:
        if not isinstance(entry,dict):raise ValueError('Invalid footing intersection.')
        row={key:str(number(entry.get(key))) if number(entry.get(key)) is not None else '' for key in FIELDS}
        count=number(row['count'])
        if count is None or count!=count.to_integral_value() or not 1<=count<=1000:raise ValueError('Enter a whole intersecting footing count from 1 to 1000.')
        ref=str(entry.get('junction_reference','')).strip()
        if not ref or len(ref)>100 or ref.casefold() in seen:raise ValueError('Use a unique junction reference for each declared intersection group.')
        seen.add(ref.casefold());row.update(junction_reference=ref,unresolved_source=entry.get('unresolved_source') is True,unresolved_junction=entry.get('unresolved_junction') is True,preliminary_estimate=entry.get('preliminary_estimate') is True,confirmed=entry.get('confirmed') is True and entry.get('unresolved_source') is not True,footing_source=str(entry.get('footing_source','')),footing_master_id=str(entry.get('footing_master_id','')),source_signature=deepcopy(entry.get('source_signature',{})),strip_signature=deepcopy(entry.get('strip_signature',{})))
        if any(number(row[key]) is not None and number(row[key])<=0 for key in ('length_mm','width_mm','thickness_mm')):raise ValueError('Footing dimensions must be positive when supplied.')
        if row['confirmed'] and any(number(row[key]) is None for key in FIELDS):raise ValueError('Complete all footing and intersection dimensions before confirming.')
        if row['confirmed']:
            if any(number(row[key])<=0 for key in ('length_mm','width_mm','thickness_mm')):raise ValueError('Footing dimensions must be positive.')
            if number(row['intersection_length_mm'])>max(number(row['length_mm']),number(row['width_mm'])) or number(row['intersection_width_mm'])>max(number(row['length_mm']),number(row['width_mm'])) or number(row['intersection_thickness_mm'])>number(row['thickness_mm']):raise ValueError('Intersection dimensions cannot exceed the declared footing extent.')
        result.append(row)
    return result

def volume(row):
    return Decimal(row['count'])*Decimal(row['intersection_length_mm'])*Decimal(row['intersection_width_mm'])*Decimal(row['intersection_thickness_mm'])/Decimal('1000000000')

def apply(element,seen,sources=None):
    rows=element.get('footing_intersections',[])
    if not rows:return element,[]
    result=deepcopy(element);deduction=Decimal(0);issues=[]
    for row in normalise(rows):
        if any(number(element.get(key))!=number(row.get('strip_signature',{}).get(key)) for key in ('width_mm','thickness_mm','depth_start_mm','depth_end_mm','source_revision')):row['confirmed']=False
        if row.get('footing_master_id') and not row.get('footing_source') and sources is not None:
            source=sources.get('master:'+row['footing_master_id'])
            if source is None or any(number(source.get(key))!=number(row.get(key)) for key in ('length_mm','width_mm','thickness_mm')) or number((source or {}).get('schedule_quantity',1))!=number(row['count']):row['confirmed']=False
        if row.get('footing_source') and sources is not None:
            source=sources.get(row['footing_source']);signature={key:str((source or {}).get(key,'')) for key in ('length_mm','width_mm','thickness_mm','schedule_quantity','source_revision')}
            if source is None or any((number(signature.get(key)) or (Decimal(1) if key=='schedule_quantity' else None))!=(number(row.get('source_signature',{}).get(key)) or (Decimal(1) if key=='schedule_quantity' else None)) for key in signature):
                row['confirmed']=False
        if not row['confirmed']:
            issues.append(element['reference']+': footing intersection '+row['junction_reference']+' is unconfirmed; gross concrete retained.');continue
        ref=row['junction_reference'].casefold()
        if ref in seen and seen[ref]!=element['key']:raise ValueError('Junction '+row['junction_reference']+' is deducted more than once. Allocate shared corner regions once only.')
        seen[ref]=element['key']
        width=number(element.get('width_mm'));thickness=number(element.get('thickness_mm'))
        if width is None or thickness is None:issues.append(element['reference']+': strip dimensions missing; intersection cannot be deducted.');continue
        if number(row['intersection_width_mm'])>width or number(row['intersection_thickness_mm'])>thickness:raise ValueError('Declared intersection exceeds the strip width or concrete thickness.')
        if str(element.get('deduction_reference','')).casefold()==ref:
            if (number(element.get('concrete_deduction_m3')) or Decimal(0))!=volume(row):raise ValueError('The existing junction deduction conflicts with its declared intersection volume.')
            continue  # Existing named deduction already owns this volume.
        deduction+=volume(row)
    result['concrete_deduction_m3']=str((number(element.get('concrete_deduction_m3')) or Decimal(0))+deduction)
    return result,issues

def validate(index,levels):
    seen={}
    for item in index['items']:
        if item['kind']!='strip':continue
        for lid,rows in item.get('footing_intersections',{}).items():
            if not item.get('levels',{}).get(lid,bool(item.get('members',{}).get(lid))):continue
            if lid not in levels:raise ValueError('Footing intersections must belong to registered levels.')
            for row in normalise(rows):
                if not row['confirmed']:continue
                key=(lid,row['junction_reference'].casefold())
                if key in seen:raise ValueError('Junction '+row['junction_reference']+' is already allocated to another strip. Shared corner deductions must be allocated once.')
                seen[key]=item['id']


def legacy_refs(session,pid,uid,lid,strip_rows):
    """Named legacy deductions keep ownership; a declaration may not deduct them again."""
    from sqlalchemy import text
    refs={}
    def visit(value,gid):
        if isinstance(value,list):
            for child in value:visit(child,gid)
        elif isinstance(value,dict):
            ref=str(value.get('deduction_reference') or '').strip().casefold();amount=number(value.get('concrete_deduction_m3'))
            if ref and amount:
                if ref in refs:raise ValueError('Existing junction '+ref+' has duplicate deduction associations; review it before generating.')
                matches=[row for row in strip_rows if row.get('geometry_id')==gid and str(row.get('deduction_reference','')).casefold()==ref]
                refs[ref]=matches[0]['key'] if len(matches)==1 else 'legacy-other:'+str(gid)
            for key,child in value.items():
                if not key.endswith('history') and key not in ('history','source_snapshot','layout_snapshot','report_posting','superseded_report_postings'):visit(child,gid)
    for row in session.execute(text("SELECT g.id,g.data FROM protrade_boq_geometry g JOIN protrade_project_node n ON n.id=g.node_id AND n.project_id=g.project_id AND n.user_id=g.user_id WHERE g.project_id=:pid AND g.user_id=:uid AND (n.id=:lid OR n.parent_id=:lid) AND NOT(g.data ? 'basic_cost')"),dict(pid=pid,uid=uid,lid=lid)).mappings():visit(row['data'],row['id'])
    return refs
