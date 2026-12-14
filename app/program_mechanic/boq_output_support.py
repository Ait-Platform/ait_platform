"""Output-only support for JSON foundation measurements and actionable warnings."""
from copy import deepcopy
from decimal import Decimal
import re
from sqlalchemy import text
from .boq_foundation_quantities import value,display,factor,footing_quantities,pile_quantities,explicit_area,decimal_quantities,REQUIRED
from .boq_measurement_network import hydrate
from .boq_geometry import schema_ready


@decimal_quantities
def measurement_rows(records,sources=()):
    records=deepcopy(records);hydrate(records);rows=[]
    from .boq_foundation_capture import concrete_estimate
    def add(reference,description,count,length=None,width=None,height=None,linear=None,area=None,volume=None):
        rows.append(dict(id=-(len(rows)+1),reference=reference,description=description,qty=display(count),length=display(length),width=display(width),height=display(height),linear=display(linear),area=display(area),volume=display(volume),linear_source='foundation',area_source='foundation',volume_source='foundation',linear_raw=str(linear) if linear is not None else None,area_raw=str(area) if area is not None else None,volume_raw=str(volume) if volume is not None else None))
    for record in records:
        capture=record['data']['foundation_capture'];scale=factor(capture.get('unit'))
        def metres(raw):
            amount=value(raw)
            return amount/scale if amount is not None and scale else None
        for side in capture.get('sides',[]):
            if side.get('network_duplicate'):continue
            estimate=concrete_estimate(side,capture.get('unit'),side.get('display_depth_start'),side.get('display_depth_end')) or {}
            length=metres(side.get('horizontal_length',side.get('length',side.get('original_horizontal_length'))))
            add(side['reference'],'Strip foundation; concrete includes estimated transition',Decimal(1),length,metres(side.get('width')),metres(side.get('thickness')),linear=length,volume=value(estimate.get('total_volume')))
        for group in capture.get('columns',[]):
            q=footing_quantities(group,capture);count=value(group.get('count'))
            add(group['reference']+' / footing','Grouped column footings',value(group.get('footing_count',group.get('count'))),metres(group.get('length')),metres(group.get('width')),metres(group.get('thickness')),volume=q['footing_volume'])
            add(group['reference']+' / column','Grouped columns to slab underside',count,metres(group.get('column_length')),metres(group.get('column_width')),metres(q['column_height']),volume=q['column_volume'])
        for group in capture.get('piles',[]):
            q=pile_quantities(group,capture.get('unit'))
            add(group['reference'],'Grouped piling / augering; nominal concrete',value(group.get('count')),metres(group.get('depth')),metres(group.get('diameter')),None,linear=q['drilling_length'],volume=q['concrete_volume'])
    if records:
        capture=records[0]['data']['foundation_capture'];area=explicit_area(capture,sources);scale=factor(capture.get('unit'));thickness=value(capture.get('slab_thickness'),True)
        if area is not None:add('Slab','Supplied drawing area / ground slab',Decimal(1),height=thickness/scale if thickness is not None and scale else None,area=area,volume=area*thickness/scale if thickness is not None and scale else None)
    return rows


def covered_placeholder(item,nodes,report_lines):
    if not item.get('is_incomplete') or str(item.get('description') or '').strip() or str(item.get('material_spec') or '').strip() or item.get('measurement_id') or item.get('geometry_id'):return False
    if any(item.get(key) is not None for key in ('extra_length_m','extra_width_m','extra_height_m')):return False
    if value(item.get('manual_quantity')) not in (None,Decimal(0)):
        # A generated empty Sum placeholder is quantity 1 with no captured rate.
        if not (str(item.get('unit','')).lower()=='sum' and value(item.get('manual_quantity'))==1 and all(item.get(key) is None for key in ('combined_rate','material_rate','labour_rate'))):return False
    if re.search(r'\b(formwork|shuttering|labou?r|plant|equipment|screed|waterproofing|insulation|finishes)\b',str(item.get('activity_name','')),re.I):return False
    from .boq_foundation_posting import category
    node=nodes.get(item['component_id'],{});kind=category(node)
    if kind not in ('foundation','column','slab'):return False
    return any(line.get('level_id')==item.get('level_id') for lines in report_lines.values() for line in lines)


def load_support(session,pid,uid,nodes,report_lines):
    if not schema_ready(session):return dict(rows=[],issues=[])
    raw=[dict(row) for row in session.execute(text("""SELECT id,node_id,structural_id,revision,data FROM protrade_boq_geometry
        WHERE project_id=:pid AND user_id=:uid AND data ? 'foundation_capture'
        AND COALESCE(data->'foundation_capture'->>'common_removed','false')<>'true' ORDER BY id"""),dict(pid=pid,uid=uid)).mappings()]
    groups={}
    for row in raw:groups.setdefault(row['node_id'],[]).append(row)
    result=[];issues=[]
    for lid,records in groups.items():
        posted=next((line for lines in report_lines.values() for line in lines if line.get('level_id')==lid),None)
        candidates=[node for node in nodes.values() if node.get('node_type')=='component' and node.get('level_id')==lid]
        from .boq_foundation_posting import category
        foundation=next((node for node in candidates if category(node)=='foundation'),None)
        node=nodes.get(posted['component_id']) if posted else foundation
        if not node:
            level=nodes.get(lid,{})
            issues.append(dict(component_id=candidates[0]['id'] if candidates else None,block_id=level.get('block_id'),level_id=lid,block=level.get('block_name',''),level=level.get('name',''),component='Foundation / Footings',activity='Foundation to Slab',issue='Foundation / Footings component is missing for these saved Level measurements. Add the component, then save the report.',workspace='register'))
            continue
        def issue(message):issues.append(dict(component_id=node['id'],block_id=node.get('block_id'),level_id=lid,block=node.get('block_name',''),level=node.get('level_name',''),component=node['name'],activity='Foundation to Slab',issue=message,workspace='measurement'))
        from .boq_foundation_capture import footprints
        sources=footprints(session,pid,uid,lid);live_measurements=measurement_rows(records,sources)
        for entry in live_measurements:
            if entry['volume']==REQUIRED:issue(entry['reference']+': '+entry['description']+' requires dimensions or resolved depths. Complete this entry in Measurement.')
        if posted:
            owner=next(row for row in records if row['id']==posted['report_geometry_id']);posting=posted['foundation_report']
            snapshot=next((s for s in owner['data']['foundation_capture'].get('report_history',[]) if s.get('id')==posting.get('snapshot_id')),None)
            if snapshot is None:issue('Saved report snapshot is unavailable; open Measurement and save the consolidated report.');continue
            versions={row['id']:row['revision'] for row in snapshot.get('measurement_revisions',[])}
            unchanged=all(row['revision']==versions.get(row['id'], -999)+(1 if row['id']==owner['id'] else 0) for row in records) and len(versions)==len(records)
            measurements=deepcopy(snapshot.get('output_measurements'))
            if measurements is None and unchanged:
                measurements=deepcopy(live_measurements)
            if measurements is None:
                measurements=[]
                # Retain saved calculation quantities without guessing old physical dimensions.
                for index,detail in enumerate(snapshot.get('details',[])):
                    unit=detail.get('unit');quantity=detail.get('quantity',REQUIRED);field={'m':'linear','m2':'area','m3':'volume'}.get(unit)
                    if field:
                        entry=dict(id=-(index+1),reference='Saved '+str(index+1),description=detail['description'],qty='1.00',length=REQUIRED,width=REQUIRED,height=REQUIRED,linear=REQUIRED,area=REQUIRED,volume=REQUIRED,linear_source='saved',area_source='saved',volume_source='saved',linear_raw=None,area_raw=None,volume_raw=None);entry[field]=quantity;measurements.append(entry)
            if not unchanged:issue('Measurements or report inputs changed after the saved charge; review and save the consolidated report. The posted total remains unchanged.')
        else:
            measurements=deepcopy(live_measurements)
            if measurements:issue('Foundation measurements have no posted consolidated report. Complete and save the report; do not add duplicate direct costs.')
        network=hydrate(deepcopy(records))
        for ref,point in network['points'].items():
            if point['conflict']:issue('Point '+ref+' has conflicting or missing depths. Correct and confirm its depth in Add Run / Edit.')
        if network['duplicates']:issue('Duplicate or reversed saved segments require correction in the Measurement Register.')
        for index,entry in enumerate(measurements):
            entry.update(id=-(records[0]['id']*10000+index+1),component_id=node['id'],component_breadcrumb=node['breadcrumb'],block_id=node.get('block_id'),level_id=lid)
            result.append(entry)
    return dict(rows=result,issues=issues)


@decimal_quantities
def output_cost_lines(items):
    """Expand a saved lump sum into its original priced materials without changing its amount."""
    result=[]
    for item in items:
        rows=item.get('foundation_saved_rows')
        if not rows:
            result.append(item);continue
        expanded=[];amount=Decimal(0)
        for index,row in enumerate(rows):
            quantity=value(row.get('quantity_raw'));rate=value(row.get('rate_raw'))
            if quantity is None or rate is None or quantity<0 or rate<0:expanded=[];break
            total=quantity*rate;amount+=total
            line=dict(item,id=-(item['report_geometry_id']*10000+index+1),description=row['description'],activity_name='Foundation to Slab - '+row['description'],material_spec_effective=row['description'],unit={'m3':'m'+chr(179),'m2':'m'+chr(178)}.get(row['unit'],row['unit']),computed_qty=quantity,computed_qty_display=display(quantity),effective_rate=rate,effective_rate_display=display(rate),combined_rate=rate,amount_exact=total,amount_display=display(total),amount_2dp=value(display(total).replace(',','')),formula_label='Saved report quantity x saved rate',linked_ref_label='Saved Foundation to Slab report',is_incomplete=False,incomplete_reason='')
            expanded.append(line)
        # Never let a malformed historical breakdown alter the posted charge.
        result.extend(expanded if expanded and amount==item['amount_exact'] else [item])
    return result
