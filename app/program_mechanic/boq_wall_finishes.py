"""Wall-face quantity links within the existing Finishes item schedule."""
from decimal import Decimal
import re,uuid
from .boq_measurement_engine import section_quantities
from .boq_common_rates import unit


def enrich(session,state,uid,block,level,rows,prices,suppressed=(),reserved_references=()):
    from .boq_wall_schedules import model as walls
    from .boq_constituent_measurements import wall_section
    from .boq_service_schedules import item_name
    from .project_boq_catalog import component_catalogue_category
    sources={};issues=[]
    for wall_kind,prefix,label in (('external_walls','EW','External'),('internal_walls','IW','Internal')):
        wall_rows=walls(session,state,uid,block,level,wall_kind)['rows']
        for finish,field,name,short in (('plaster','plaster_faces','plastering','PL'),('paint','paint_faces','painting','PA')):
            source='wall-finish:'+wall_kind+':'+finish
            if source in suppressed:continue
            selected=[r for r in wall_rows if r.get('operation','add')=='add' and r.get('work_status') not in ('removed',) and str(r.get(field,'0')) in ('1','2')]
            values=[]
            for row in selected:
                # Explicit finish selections specify work independently of retained brickwork.
                area=section_quantities(dict(wall_section(row),width_mm='1000'),{})['volume'] if row.get('wall_area_mode')=='direct' else None
                values.append(area*Decimal(str(row[field])) if area is not None else None)
            quantity=sum(values,Decimal(0)) if all(v is not None for v in values) else None
            sources[source]=dict(label=label+' wall '+name,unit='m2',quantity=str(quantity) if quantity is not None else None)
            existing=[r for r in rows if r.get('finish_wall_kind')==wall_kind and r.get('finish_kind')==finish]
            if len(existing)>1:issues.append(label+' wall '+name+': duplicate linked finish items require reconciliation.');continue
            if existing:
                row=existing[0]
                # A supplied quantity override remains independent; deselecting all faces stops generated work.
                if not selected:row.update(quantity_source=source,quantity='0')
                continue
            if not selected:continue
            description=label+' wall '+name
            candidates=[p for p in prices if unit(p['unit'])=='m2' and re.search(r'\b(?:'+('plaster|plastering' if finish=='plaster' else 'paint|painting')+r')\b',item_name(p['description'])) and ('wall' in item_name(p['description']) or item_name(p['description']) in ('plaster','plastering','paint','painting')) and not any(word in item_name(p['description']) for word in (('internal','interior') if label=='External' else ('external','exterior')))]
            exact=[p for p in candidates if item_name(p['description'])==item_name(description)]
            match=exact[0] if len(exact)==1 else candidates[0] if len(candidates)==1 else None
            if match:description=match['description']
            # Do not silently replace contractor quantities already entered for the same work.
            manual=[r for r in rows if r.get('work_status','new')=='new' and not r.get('finish_kind') and unit(r.get('unit',''))=='m2' and (item_name(r.get('description'))==item_name(description) or match and r.get('price_source')==match['source'])]
            direct=[]
            for cost in state.get('cost_items',[]):
                node=state['nodes_by_id'].get(cost.get('component_id'),{})
                if cost.get('level_id')!=level['id'] or cost.get('basic_cost') or component_catalogue_category(node.get('name',''),node.get('component_category'))!='finishes':continue
                if unit(cost.get('unit',''))=='m2' and (item_name(cost.get('description'))==item_name(description) or match and cost.get('price_list_source')==match['source']):direct.append(cost)
            if manual or direct:
                issues.append(label+' wall '+name+': matching finish work is already captured. Reconcile that item before adding linked wall finishes.');continue
            key='new:'+str(uuid.uuid5(uuid.NAMESPACE_URL,'boq-wall-finish:'+str(state['project']['id'])+':'+str(level['id'])+':'+source))
            reference='FN-'+prefix+'-'+short;sequence=2
            used={r['reference'].casefold() for r in rows}|{ref.casefold() for ref in reserved_references}
            while reference.casefold() in used:reference='FN-'+prefix+'-'+short+'-'+str(sequence);sequence+=1
            rows.append(dict(key=key,reference=reference,description=description,unit=match['unit'] if match else 'm\u00b2',quantity='',quantity_source=source,rate=match['rate'] if match else '',price_source=match['source'] if match else '',rate_override=False,work_status='new',finish_wall_kind=wall_kind,finish_kind=finish))
    return sources,issues
