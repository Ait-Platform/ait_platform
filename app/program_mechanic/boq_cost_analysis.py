"""Saved construction cost coverage and applicable area; no new costing engine."""
from decimal import Decimal, InvalidOperation
from .project_boq import fmt_money
from .boq_foundation_quantities import decimal_quantities


@decimal_quantities
def build(session,state,uid,block_id=None,level_id=None):
    from .boq_basic_costing import saved_records,PARTS,incomplete_row,structural
    from .boq_structural_schedules import model as structural_model
    from .boq_floor_retrieval import retrieve
    allocations={r['node_id']:r['data']['basic_cost'] for r in saved_records(session,state['project']['id'],uid)}
    rows=[];total_area=Decimal(0);basic=Decimal(0);additional=Decimal(0)
    rate_cost=Decimal(0);unknown_area=False;issues=[]
    for block in state['blocks']:
        if block_id and block['id']!=block_id:continue
        block_rate=Decimal(0);plinth=Decimal(0);costed_floors=False
        for level in block['levels']:
            if level_id and level['id']!=level_id:continue
            n=level.get('construction_level');area=None
            costs=[c for c in state['cost_items'] if c.get('level_id')==level['id']]
            b=sum((Decimal(str(c.get('amount_exact') or 0)) for c in costs if structural(c,state['nodes_by_id'])),Decimal(0))
            a=sum((Decimal(str(c.get('amount_exact') or 0)) for c in costs if not structural(c,state['nodes_by_id'])),Decimal(0))
            amount=a+b;basic+=b;additional+=a;costed=amount!=0
            if n is not None and n>0:
                try:
                    slabs=structural_model(session,state,uid,block,level,'suspended_slab')['rows']
                    active=[r for r in slabs if r.get('operation','add')=='add' and r.get('work_status')!='removed']
                    measured=[Decimal(str(r['area_m2'])) for r in active if r.get('area_m2') not in ('',None)]
                    area=sum(measured,Decimal(0)) if measured and len(measured)==len(active) else None if active else retrieve(session,state['project']['id'],uid,level['id'],include_foundation=True)['area']
                except (ValueError,TypeError,InvalidOperation) as exc:issues.append(block['name']+' / '+level['name']+': '+str(exc))
                if area is not None and area<=0:area=None
                if costed:
                    costed_floors=True;block_rate+=amount
                    if area is None:unknown_area=True
                    else:total_area+=area
            elif n==0:plinth+=amount
            elif costed:
                unknown_area=True;issues.append(level['name']+': construction-level association requires review.')
            saved=allocations.get(level['id'],{});parts=saved.get('constituents',{})
            expected={k:v for k,v in PARTS[0 if n==0 else 1].items() if n!=0 or k not in ('piles','auger_piles','raft') or k in parts}
            missing=[]
            for key in expected:
                entry=parts.get(key)
                if not entry or entry.get('requires_regeneration') or not entry.get('rows') or any(incomplete_row(r) or r.get('service_incomplete') for r in entry.get('rows',[])):missing.append(key)
            provisional=any(r.get('provisional') for entry in parts.values() for r in entry.get('rows',[])) or any(entry.get('issues') for entry in parts.values())
            coverage='Not yet costed' if not costed and not parts else 'Substructure' if n==0 else 'Services / finishes' if any(k in parts for k in ('electrical','plumbing','finishes')) else 'Structural work'
            outdated=any(entry.get('requires_regeneration') for entry in parts.values())
            outstanding='Outdated - regenerate' if outdated else 'Not yet costed' if not parts and not costed else 'Incomplete' if missing or provisional else 'Scope priced'
            rows.append(dict(block=block['name'],block_id=block['id'],level=level['name'],level_id=level['id'],floor_area=fmt_money(area) if area is not None else 'Excluded (Plinth)' if n==0 else 'Required',basic=fmt_money(b),additional=fmt_money(a),total=fmt_money(amount),rate=fmt_money(amount/area) if area and costed else 'Not yet costed' if n!=0 and not costed else 'Not applicable',stage=coverage,outstanding=outstanding,rate_area=fmt_money(area) if area and costed and n!=0 else '0.00'))
        # Foundation costs accompany costed floors of the same Block, without a second area.
        if costed_floors:rate_cost+=block_rate+plinth
    known_levels={l['id'] for b in state['blocks'] for l in b['levels']}
    for cost in state['cost_items']:
        if cost.get('level_id') in known_levels:continue
        if level_id or block_id and cost.get('block_id')!=block_id:continue
        amount=Decimal(str(cost.get('amount_exact') or 0))
        if structural(cost,state['nodes_by_id']):basic+=amount
        else:additional+=amount
        if amount:unknown_area=True;issues.append('Unallocated legacy cost requires a level association: '+str(cost.get('description') or cost.get('activity_name') or cost['id']))
    rate=rate_cost/total_area if total_area>0 and not unknown_area else None
    return dict(rows=rows,floor_area=fmt_money(total_area),basic=fmt_money(basic),additional=fmt_money(additional),total=fmt_money(basic+additional),rate_cost=fmt_money(rate_cost),rate=fmt_money(rate) if rate is not None else 'Area required' if unknown_area else 'Not yet costed',status='Preliminary Construction Cost',issues=list(dict.fromkeys(issues)),note='Current rate uses costed floor areas and corresponding costs, including Plinth costs in the same blocks. Uncosted floors add no rate area. Level-only rates exclude unallocated Plinth costs. Costing coverage is not physical construction progress.')
