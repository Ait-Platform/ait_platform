"""Saved construction cost coverage and applicable area; no new costing engine."""
from decimal import Decimal,InvalidOperation
from .project_boq import fmt_money
from .boq_foundation_quantities import decimal_quantities

@decimal_quantities
def build(session,state,uid,block_id=None,level_id=None):
    from .boq_basic_costing import saved_records,PARTS,incomplete_row,structural
    from .boq_structural_schedules import model as structural_model
    from .boq_floor_retrieval import retrieve
    allocations={r['node_id']:r['data']['basic_cost'] for r in saved_records(session,state['project']['id'],uid)}
    rows=[];total_area=Decimal(0);basic=Decimal(0);additional=Decimal(0);unknown_area=False;complete=True;issues=[];selected=set()
    for block in state['blocks']:
        if block_id and block['id']!=block_id:continue
        for level in block['levels']:
            if level_id and level['id']!=level_id:continue
            selected.add(level['id']);n=level.get('construction_level');area=None
            if n is not None and n>0:
                try:
                    slabs=structural_model(session,state,uid,block,level,'suspended_slab')['rows']
                    measured=[Decimal(str(r['area_m2'])) for r in slabs if r.get('area_m2') not in ('',None) and r.get('operation','add')=='add' and r.get('work_status')!='removed']
                    area=sum(measured,Decimal(0)) if measured else retrieve(session,state['project']['id'],uid,level['id'],include_foundation=True)['area']
                except (ValueError,TypeError,InvalidOperation) as exc:issues.append(block['name']+' / '+level['name']+': '+str(exc))
                if area is None or area<=0:unknown_area=True;area=None
                else:total_area+=area
            elif n is None:unknown_area=True;issues.append(level['name']+': construction-level association requires review.')
            saved=allocations.get(level['id'],{});parts=saved.get('constituents',{});expected={k:v for k,v in PARTS[0 if n==0 else 1].items() if n!=0 or k not in ('piles','auger_piles','raft') or k in parts};outstanding=[]
            for key,name in expected.items():
                entry=parts.get(key)
                if not entry or not entry.get('rows') or any(incomplete_row(r) or r.get('service_incomplete') for r in entry.get('rows',[])):outstanding.append(name)
            provisional=any(r.get('provisional') for entry in parts.values() for r in entry.get('rows',[])) or any(entry.get('issues') for entry in parts.values())
            if outstanding or provisional:complete=False
            costs=[c for c in state['cost_items'] if c.get('level_id')==level['id']];b=sum((Decimal(str(c.get('amount_exact') or 0)) for c in costs if structural(c,state['nodes_by_id'])),Decimal(0));a=sum((Decimal(str(c.get('amount_exact') or 0)) for c in costs if not structural(c,state['nodes_by_id'])),Decimal(0));basic+=b;additional+=a
            coverage='Not yet costed' if not parts else 'Substructure' if n==0 else 'Services / finishes' if any(k in parts for k in ('electrical','plumbing','finishes')) else 'Structural work'
            rows.append(dict(block=block['name'],level=level['name'],level_id=level['id'],floor_area=fmt_money(area) if area is not None else 'Excluded (Plinth)' if n==0 else 'Required',basic=fmt_money(b),additional=fmt_money(a),total=fmt_money(a+b),rate=fmt_money((a+b)/area) if area else 'Not applicable',stage=coverage+' / preliminary' if outstanding or provisional else coverage+' / listed scope priced',outstanding=', '.join(outstanding) or 'Engineering/provisional allowances require review' if provisional else ', '.join(outstanding) or 'No listed gaps; verify scope and physical progress'))
    # Include legacy project/block charges once, without assigning them to an invented Level.
    for cost in state['cost_items']:
        if cost.get('level_id') in {l['id'] for b in state['blocks'] for l in b['levels']}:continue
        if level_id or block_id and cost.get('block_id')!=block_id:continue
        amount=Decimal(str(cost.get('amount_exact') or 0));complete=False
        if structural(cost,state['nodes_by_id']):basic+=amount
        else:additional+=amount
        issues.append('Unallocated legacy cost included: '+str(cost.get('description') or cost.get('activity_name') or cost['id']))
    complete=complete and not unknown_area
    total=basic+additional;rate=total/total_area if total_area>0 and not unknown_area else None
    return dict(rows=rows,floor_area=fmt_money(total_area),basic=fmt_money(basic),additional=fmt_money(additional),total=fmt_money(total),rate=fmt_money(rate) if rate is not None else 'Area required',status='Working estimate / scope/engineering review required' if complete else 'Incomplete construction costing / not a completed building rate',issues=list(dict.fromkeys(issues)),note='Plinth costs are included in Block/Project totals but Plinth adds no floor area. Individual level rates exclude unallocated foundation costs. Stage describes costing coverage, not verified physical progress.')
