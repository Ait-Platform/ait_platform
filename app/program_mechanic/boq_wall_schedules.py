"""Individual wall schedule view over existing measured geometry sections."""
from decimal import Decimal
from .boq_constituent_measurements import model as measured, merge_values, recalculate_walls, wall_section
from .boq_measurement_engine import section_quantities, number
from .boq_common_rates import resolve
from .project_boq import fmt_money

KINDS=('external_walls','internal_walls')

def model(session,state,uid,block,level,kind):
    editor=measured(session,state,uid,block,level,kind)
    for row in editor['rows']:
        if row.get('wall_area_mode')!='direct':row['net_area_m2']=''  # Never present derived/gross area as supplied net.
    editor.update(schedule=True,wall_schedule=True,fields=['net_area_m2','thickness_mm'],labels={},prefix='EW' if kind=='external_walls' else 'IW',defaults=dict(plaster_faces='0',paint_faces='0',work_status='new',wall_area_mode='direct',net_area_m2='',height_mode='level',height_mm=editor.get('height_mm','')),inherit_sources=[],inherits_id=None)
    from .boq_master_register import apply
    editor=apply(session,state,uid,block,level,kind,editor)
    if any(row.get('master_id') for row in editor['rows']):editor['rows']=[row for row in editor['rows'] if not (str(row.get('key','')).startswith('perimeter:') and not row.get('geometry_id') and row.get('thickness_mm') in ('',None) and row.get('net_area_m2') in ('',None))]
    return editor

def calculate(session,state,uid,block,level,kind,editor=None):
    editor=editor or model(session,state,uid,block,level,kind)
    active=[row for row in editor['rows'] if row.get('calc_enabled',True)]
    quantity,issues=(Decimal(0),[]) if editor['rows'] and not active else recalculate_walls(session,state,uid,block,level,active,include_openings=kind!='foundation_brickwork',partial=True)
    issues=[note for note in issues if note.startswith('Deductions exceed')]
    editor['quantity_raw']=str(quantity) if quantity is not None else None
    details=[]
    from .boq_opening_schedules import deductions
    for row in active:
        if row.get('operation','add')!='add':
            details.append(dict(description=row['reference']+' / saved deduction',quantity=section_quantities(wall_section(row),{})['volume'],unit='m3',estimated=True));continue
        thickness=number(row.get('thickness_mm'))
        if row.get('wall_area_mode')=='direct':area=number(row.get('net_area_m2'));basis='Supplied net area; no further deductions'
        else:
            # One-metre section depth retrieves face area through the existing volume primitive.
            face=section_quantities(dict(wall_section(row),width_mm='1000'),{})['volume']
            opening_area,notes=(Decimal(0),[]) if kind=='foundation_brickwork' else deductions(session,state,uid,block,level,[dict(row,thickness_mm='1000')])
            area=face-opening_area if face is not None else None
            basis='Legacy geometry; supplied net area unconfirmed'
        row['thickness_display']=fmt_money(thickness) if thickness is not None else 'Required'
        row['area_display']=fmt_money(area) if row.get('wall_area_mode')=='direct' and area is not None else 'Required'
        row['basis']=basis
        details.append(dict(description=row['reference']+' / '+basis,quantity=str(area) if area is not None else 'Missing measurements',unit='m2',estimated=row.get('wall_area_mode')!='direct'))
        missing=['net brickwork area'] if row.get('wall_area_mode')=='direct' and area is None else []
        if thickness is None:missing.append('thickness')
        if missing and row.get('wall_area_mode')=='direct' and row.get('work_status') not in ('removed','existing','retained'):issues.append(row['reference']+': supply '+', '.join(missing)+'.')
    price=resolve(session,state['project']['id'],uid,state['project']['shop_id'])['brickwork']
    line=dict(key='wall',description='Brickwork',unit='m3',quantity_raw=editor['quantity_raw'],rate_raw=price['rate'] if price['rate'] is not None else '',basis='Individual wall areas x thickness; supplied net areas are never deducted twice.',provisional=bool(issues) or price['provisional'],classification_bound=True,scoped_construction=True,common_material='brickwork',project_common_rate=price.get('project_rate',False),measurement_editor=editor)
    line['excluded_work']=bool(editor['rows']) and not active
    line['partial_quantity']=any(row.get('work_status','new') not in ('removed','existing','retained') and section_quantities(wall_section(row),{})['volume'] is None for row in active)
    return [line],list(dict.fromkeys(issues)),details

def preview(session,state,uid,block,level,kind,capture):
    editor=model(session,state,uid,block,level,kind);editor['rows'],changed=merge_values(editor,capture)
    return calculate(session,state,uid,block,level,kind,editor)


def save(session,state,uid,block,level,kind,capture,confirmed):
    from .boq_constituent_measurements import save as save_measurements
    editor=measured(session,state,uid,block,level,kind);rows,changed=merge_values(editor,capture)
    known={r['key']:r for r in editor['rows']}
    for row in rows:
        if row.get('operation','add')!='add' or row.get('work_status') in ('removed','existing','retained') or row.get('wall_area_mode')!='direct':continue
        old=known.get(row['key'],{})
        defaults=dict(net_area_m2='',thickness_mm='',wall_area_mode='calculated',work_status='new',plaster_faces='0',paint_faces='0')
        if all(row.get(f,default)==old.get(f,default) for f,default in defaults.items()):continue
        if number(row.get('net_area_m2')) is None:raise ValueError(row['reference']+': enter the net brickwork area (m2).')
        if not number(row.get('thickness_mm')):raise ValueError(row['reference']+': enter the wall thickness (mm).')
    return save_measurements(session,state,uid,block,level,kind,capture,confirmed)
