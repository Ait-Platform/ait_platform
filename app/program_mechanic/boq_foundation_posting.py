"""One explicitly saved Foundation-to-Slab charge per owned Block/Level; no new tables."""
from decimal import Decimal
import re
from sqlalchemy import text
from flask import abort
from .boq_geometry import schema_ready
from .boq_foundation_quantities import value, decimal_quantities


def category(row):
    from .project_boq_catalog import component_catalogue_category
    return component_catalogue_category(row.get('name',''),row.get('component_category'))


def postings(session,pid,uid):
    if not schema_ready(session):return []
    return [dict(row) for row in session.execute(text("""SELECT g.id,g.node_id,g.data,l.parent_id AS block_id
        FROM protrade_boq_geometry g JOIN protrade_project_node l ON l.id=g.node_id AND l.project_id=g.project_id AND l.user_id=g.user_id
        WHERE g.project_id=:pid AND g.user_id=:uid AND l.node_type='level'
        AND g.data->'foundation_capture' ? 'report_posting'
        AND COALESCE(g.data->'foundation_capture'->>'common_removed','false')<>'true' ORDER BY g.id"""),dict(pid=pid,uid=uid)).mappings()]


def assert_no_overlap(session,pid,uid,lid):
    """Ambiguous existing material work must be resolved explicitly; never erase direct costs."""
    rows=session.execute(text("""SELECT c.id,(SELECT g.geometry_id FROM protrade_boq_geometry_cost_link g WHERE g.cost_item_id=c.id AND g.project_id=c.project_id AND g.user_id=c.user_id) AS geometry_id,c.description,c.material_spec,c.manual_quantity,c.combined_rate,c.material_rate,c.labour_rate,c.rate_mode,c.quantity_mode,
        n.name,n.component_category,a.activity_name FROM protrade_project_cost_item c
        JOIN protrade_project_node n ON n.id=c.component_id AND n.project_id=c.project_id AND n.user_id=c.user_id
        JOIN protrade_project_activity a ON a.id=c.activity_id AND a.project_id=c.project_id AND a.user_id=c.user_id
        WHERE c.project_id=:pid AND c.user_id=:uid AND n.parent_id=:lid"""),dict(pid=pid,uid=uid,lid=lid)).mappings()
    conflicts=[]
    for row in rows:
        kind=category(row)
        if kind=='earthworks':continue  # Includes the existing TLB hire / R6,000 direct charge.
        text_value=' '.join(str(row.get(key) or '') for key in ('description','material_spec','activity_name')).lower()
        covered=kind in ('foundation','column','slab') or ('pil' in text_value and kind in ('general','')) or (kind=='masonry' and 'foundation' in text_value) or bool(re.search(r'\b(reinforcement|steel|brc|mesh)\b',text_value))
        if not covered:continue
        quantity=value(row.get('manual_quantity'));combined=value(row.get('combined_rate'));material=value(row.get('material_rate'));labour=value(row.get('labour_rate'))
        if row.get('quantity_mode')=='manual' and quantity in (None,Decimal(0)) and not row.get('geometry_id'):continue
        if combined is None and material is None and labour is None:continue
        if row.get('rate_mode')=='split' and material in (None,Decimal(0)) and labour is not None:continue
        if row.get('rate_mode')!='split' and combined==0:continue
        # Clearly separate formwork/plant/labour may coexist; a material/combined or unspecified item cannot be assumed distinct.
        if re.search(r'\b(formwork|shuttering|tlb|labou?r|plant hire|equipment hire)\b',text_value) and not re.search(r'\b(concrete|brickwork|reinforcement|steel|mesh)\b',text_value):continue
        conflicts.append(row.get('description') or row['activity_name'])
    if conflicts:raise ValueError('These Items overlap the foundation report: '+', '.join(conflicts)+'. Edit or remove the overlapping working costs before saving.')


@decimal_quantities
def prepare_posting(session,pid,uid,lid,bid,snapshot,requested_component=None,previous=None):
    if snapshot.get('requirements') or snapshot.get('warnings') or not snapshot.get('rows'):raise ValueError('Complete the report measurements and resolve warnings before saving to the BOQ Register.')
    total=Decimal(0)
    for row in snapshot['rows']:
        quantity=value(row.get('quantity_raw'));rate=value(row.get('rate_raw'))
        if quantity is None or rate is None or quantity<0 or rate<0:raise ValueError('Complete all report quantities and rates before saving to the BOQ Register.')
        total+=quantity*rate
    candidates=[dict(row) for row in session.execute(text("SELECT id,name,component_category FROM protrade_project_node WHERE project_id=:pid AND user_id=:uid AND parent_id=:lid AND node_type='component' ORDER BY id"),dict(pid=pid,uid=uid,lid=lid)).mappings() if category(row)=='foundation']
    ids={row['id'] for row in candidates};target=(previous or {}).get('component_id')
    if target not in ids:target=int(requested_component) if str(requested_component or '').isdigit() and int(requested_component) in ids else candidates[0]['id'] if len(candidates)==1 else None
    assert_no_overlap(session,pid,uid,lid)
    if target is None and not candidates:
        target=session.execute(text("INSERT INTO protrade_project_node(project_id,user_id,parent_id,node_type,name,component_category,sort_order) VALUES(:pid,:uid,:lid,'component','Foundation / Footings','foundation',10) RETURNING id"),dict(pid=pid,uid=uid,lid=lid)).scalar_one()
    if target is None:raise ValueError('Multiple Foundation components require reconciliation. Open the report from its owning Component.')
    return dict(component_id=target,level_id=lid,block_id=bid,amount_exact=format(total,'f'))


def guard_direct_changes(session,pid,uid,component_id=None):
    session.execute(text('SELECT id FROM protrade_project_boq WHERE id=:pid AND user_id=:uid FOR UPDATE'),dict(pid=pid,uid=uid))
    level=None
    if component_id is not None:
        level=session.execute(text('SELECT parent_id FROM protrade_project_node WHERE id=:cid AND project_id=:pid AND user_id=:uid'),dict(cid=component_id,pid=pid,uid=uid)).scalar()
        if level is None:return
    try:
        if level is not None:
            from .boq_service_schedules import guard_duplicates
            guard_duplicates(session,pid,uid,level,side='additional')
        for row in postings(session,pid,uid):
            if component_id is None or row['node_id']==level:
                basic=session.execute(text("SELECT id FROM protrade_boq_geometry WHERE project_id=:pid AND user_id=:uid AND node_id=:lid AND data ? 'basic_cost'"),dict(pid=pid,uid=uid,lid=row['node_id'])).scalar()
                if not basic:assert_no_overlap(session,pid,uid,row['node_id'])
    except ValueError as exc:
        session.rollback();abort(400,description=str(exc))


def guard_node_change(session,pid,uid,node_id,removing=False):
    session.execute(text('SELECT id FROM protrade_project_boq WHERE id=:pid AND user_id=:uid FOR UPDATE'),dict(pid=pid,uid=uid))
    if not removing:return
    for basic in session.execute(text("SELECT data FROM protrade_boq_geometry WHERE project_id=:pid AND user_id=:uid AND data ? 'basic_cost'"),dict(pid=pid,uid=uid)).mappings():
        if basic['data']['basic_cost'].get('component_id')==node_id:abort(409,description='This Component owns the saved Basic Cost. Preserve its association while editing the estimate.')
    # Remove the working charge only when its owning Component is explicitly removed.
    # The level's measurements and immutable report_history remain available.
    for row in postings(session,pid,uid):
        posting=row['data']['foundation_capture']['report_posting']
        if node_id==posting['component_id']:
            import json
            from copy import deepcopy
            data=deepcopy(row['data']);capture=data['foundation_capture']
            capture.setdefault('superseded_report_postings',[]).append(capture.pop('report_posting'))
            session.execute(text('UPDATE protrade_boq_geometry SET data=CAST(:data AS jsonb),revision=revision+1,updated_at=CURRENT_TIMESTAMP WHERE id=:id AND project_id=:pid AND user_id=:uid'),dict(data=json.dumps(data),id=row['id'],pid=pid,uid=uid))


def state_lines(session,pid,uid,nodes,evaluate):
    lines={};seen=set()
    for row in postings(session,pid,uid):
        if row['node_id'] in seen:continue
        seen.add(row['node_id']);posting=row['data']['foundation_capture']['report_posting'];cid=int(posting['component_id']);node=nodes.get(cid)
        if not node or node.get('level_id')!=row['node_id']:continue
        amount=value(posting.get('amount_exact'))
        if amount is None or amount<0:continue
        raw=dict(id=-row['id'],component_id=cid,activity_id=0,measurement_id=None,description='Saved Foundation to Slab report',unit='Sum',quantity_mode='manual',manual_quantity='1',rate_mode='combined',combined_rate=str(amount),material_rate=None,labour_rate=None,material_spec='Foundation to Slab',price_list_source=None)
        activity=dict(activity_name='Foundation to Slab report',activity_code='FND-REPORT',category='foundation',unit='Sum',material_group='Foundation to Slab')
        line=evaluate(raw,[],{},activity)
        for key in ('block_id','block_name','level_id','level_name'):line[key]=node.get(key)
        snapshot=next((entry for entry in row['data']['foundation_capture'].get('report_history',[]) if entry.get('id')==posting.get('snapshot_id')),{})
        line.update(component_name=node['name'],component_breadcrumb=node['breadcrumb'],foundation_report=posting,report_geometry_id=row['id'],foundation_saved_rows=snapshot.get('rows',[]))
        lines.setdefault(cid,[]).append(line)
    return lines
