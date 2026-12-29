"""Previewed deletion of exclusive level records; preserve shared sources and issued documents."""
from copy import deepcopy
import hashlib,json
from flask import current_app
from itsdangerous import URLSafeTimedSerializer,BadSignature
from sqlalchemy import text

MAPS={'levels','members','overrides','calc_levels','level_structures','member_references','connections','footing_intersections','display_members'}
REFS={'level_id','node_id','layout_source_node_id','measurement_source_node_id','source_level_id','inherit_level_id'}

def historical(key):return key=='history' or key.endswith('_history') or 'backup' in key

def refers(value,ids,keys):
    if isinstance(value,list):return any(refers(v,ids,keys) for v in value)
    if not isinstance(value,dict):return False
    for key,item in value.items():
        if historical(key):continue
        if key in keys and str(item) in ids:return True
        if key in MAPS and isinstance(item,dict) and ids.intersection(item):return True
        if refers(item,ids,keys):return True
    return False


def clean_master(data,lid,summary):
    result=deepcopy(data);register=result.get('master_structural_register')
    if not register:return result
    kept=[]
    for source in register.get('items',[]):
        item=deepcopy(source);touch=any(str(lid) in item.get(field,{}) for field in MAPS)
        if not touch:kept.append(item);continue
        active=bool(item.get('levels',{}).get(str(lid)) or any(item.get(field,{}).get(str(lid)) for field in ('members','overrides','level_structures','connections','footing_intersections')))
        for field in MAPS:
            if isinstance(item.get(field),dict):item[field].pop(str(lid),None)
        shared=any(item.get(field) for field in MAPS)
        if item.get('kind')=='stairs':summary['staircases'].append(dict(reference=item.get('reference','Staircase'),shared=shared or not active))
        if shared or not active:summary['shared_master_preserved']+=1;kept.append(item)
        else:summary['exclusive_master_removed']+=1
    register['items']=kept
    return result


def hierarchy(data,lid,current):
    from .boq_level_heights import KEY,convention
    result=deepcopy(data);capture=result.get(KEY)
    if not capture or str(lid) not in capture.get('levels',{}):return result
    if capture.get('convention_version')!=2 or len(current['rows'])!=current['number_of_storeys']+1:raise ValueError('Review the existing Project Setup convention before removing a level.')
    selected=capture['levels'].pop(str(lid));number=selected['level_number']
    capture['number_of_storeys']-=1
    basements=capture.get('number_of_basements',0)-(1 if selected.get('level_kind')=='basement' else 0);capture['number_of_basements']=basements
    for entry in capture['levels'].values():
        if entry.get('level_number')==0 or entry.get('inactive_structure') or entry.get('explicitly_removed'):continue
        role=convention(entry['level_number']-(1 if entry['level_number']>number else 0),basements)
        for field in ('level_number','level_kind','storey_index','basement_index','from_label','to_label'):entry[field]=role[field]
    return result


def collect(session,pid,uid,block,key,current):
    row=next((r for r in current['rows'] if r['key']==key),None)
    if not row or row['plinth']:raise ValueError('The Plinth datum cannot be removed.')
    if not row.get('can_remove'):raise ValueError('Keep at least one non-Plinth level.')
    lid=int(key);params=dict(pid=pid,uid=uid,lid=lid)
    nodes=[dict(r) for r in session.execute(text('SELECT * FROM protrade_project_node WHERE project_id=:pid AND user_id=:uid ORDER BY id'),params).mappings()]
    selected={lid}
    while True:
        after=selected|{r['id'] for r in nodes if r.get('parent_id') in selected}
        if after==selected:break
        selected=after
    geometry=[dict(r) for r in session.execute(text('SELECT * FROM protrade_boq_geometry WHERE project_id=:pid AND user_id=:uid ORDER BY id'),params).mappings()]
    records={}
    for table in ('protrade_project_measurement','protrade_project_activity','protrade_project_cost_item','protrade_boq_geometry_cost_link'):
        records[table]=[dict(r) for r in session.execute(text('SELECT * FROM '+table+' WHERE project_id=:pid AND user_id=:uid ORDER BY '+('cost_item_id' if table.endswith('cost_link') else 'id')),params).mappings()]
    measures=[r for r in records['protrade_project_measurement'] if r['component_id'] in selected]
    activities=[r for r in records['protrade_project_activity'] if r['component_id'] in selected]
    costs=[r for r in records['protrade_project_cost_item'] if r['component_id'] in selected]
    gids={r['id'] for r in geometry if r['node_id'] in selected};aids={r['id'] for r in activities};mids={r['id'] for r in measures};cids={r['id'] for r in costs}
    issues=session.execute(text('SELECT id FROM protrade_project_boq_issue WHERE project_id=:pid AND user_id=:uid ORDER BY id'),params).scalars().all()
    summary=dict(level=row['reference'],measurements=len(measures),geometry=len(gids),activities=len(activities),cost_lines=len(costs),saved_prices=sum('basic_cost' in r['data'] for r in geometry if r['id'] in gids),exclusive_master_removed=0,shared_master_preserved=0,staircases=[],issued_preserved=len(issues),blockers=[])
    for r in geometry:
        if r['id'] in gids:
            if any(key in r['data'] for key in ('basic_rates','level_heights','working_boq_state')):summary['blockers'].append('A project-wide shared register is stored on this level and must be preserved.')
            if r['data'].get('report_history') or r['data'].get('document_history') or r['data'].get('issued_documents') or r['data'].get('foundation_capture',{}).get('report_history'):summary['blockers'].append('Existing document history is attached to this source record and must be preserved.')
        if r['id'] not in gids and r.get('inherits_id') in gids:summary['blockers'].append('Another level inherits geometry from this level; immutable shared-source links require review.')
    for r in records['protrade_boq_geometry_cost_link']:
        if r['geometry_id'] in gids and r['cost_item_id'] not in cids:summary['blockers'].append('A cost on another level uses this geometry.')
    if any(r['id'] not in cids and r.get('measurement_id') in mids for r in records['protrade_project_cost_item']):summary['blockers'].append('A cost on another level uses a measurement from this level.')
    if session.execute(text('SELECT EXISTS(SELECT 1 FROM protrade_project_node WHERE parent_id=ANY(:ids) AND NOT(id=ANY(:ids)))'),dict(ids=sorted(selected))).scalar():summary['blockers'].append('A cross-scope hierarchy relationship requires review.')
    for table,column in [('protrade_boq_geometry','node_id'),('protrade_project_measurement','component_id'),('protrade_project_activity','component_id'),('protrade_project_cost_item','component_id')]:
        if session.execute(text('SELECT EXISTS(SELECT 1 FROM '+table+' WHERE '+column+'=ANY(:ids) AND (project_id<>:pid OR user_id<>:uid))'),dict(params,ids=sorted(selected))).scalar():summary['blockers'].append('Cross-scope dependent records require review.')
    if gids:
        if session.execute(text('SELECT EXISTS(SELECT 1 FROM protrade_boq_geometry WHERE inherits_id=ANY(:gids) AND NOT(id=ANY(:gids)))'),dict(gids=sorted(gids))).scalar():summary['blockers'].append('Shared inherited geometry must be preserved; immutable links prevent deletion of its source level.')
        if session.execute(text('SELECT EXISTS(SELECT 1 FROM protrade_boq_geometry_cost_link WHERE geometry_id=ANY(:gids) AND NOT(cost_item_id=ANY(:cids)))'),dict(gids=sorted(gids),cids=sorted(cids))).scalar():summary['blockers'].append('Shared geometry is used by a preserved cost line.')
    if any(r['id'] not in cids and r.get('activity_id') in aids for r in records['protrade_project_cost_item']):summary['blockers'].append('A preserved cost uses an activity from this level.')
    if aids and session.execute(text('SELECT EXISTS(SELECT 1 FROM protrade_project_cost_item WHERE activity_id=ANY(:aids) AND NOT(id=ANY(:cids)))'),dict(aids=sorted(aids),cids=sorted(cids))).scalar():summary['blockers'].append('A preserved cost uses an activity from this level.')
    if mids and session.execute(text('SELECT EXISTS(SELECT 1 FROM protrade_project_cost_item WHERE measurement_id=ANY(:mids) AND NOT(id=ANY(:cids)))'),dict(mids=sorted(mids),cids=sorted(cids))).scalar():summary['blockers'].append('A preserved cost uses a measurement from this level.')
    if cids and session.execute(text('SELECT EXISTS(SELECT 1 FROM protrade_boq_geometry_cost_link WHERE cost_item_id=ANY(:cids) AND (project_id<>:pid OR user_id<>:uid))'),dict(pid=pid,uid=uid,cids=sorted(cids))).scalar():summary['blockers'].append('A cross-scope cost link requires review.')
    from decimal import Decimal
    from .project_boq import parse_decimal,fmt_money
    saved_total=Decimal(0)
    for record in geometry:
        if record['id'] in gids and 'basic_cost' in record['data']:
            amount=parse_decimal(record['data']['basic_cost'].get('amount_exact'),allow_negative=True)
            if amount is None:raise ValueError('A saved Basic Cost has no verified total. Review it before removal.')
            saved_total+=amount
    summary['saved_cost_total']=fmt_money(saved_total)
    patches=[]
    for record in geometry:
        if record['id'] in gids:continue
        updated=clean_master(record['data'],lid,summary)
        if record['node_id']==block['id']:updated=hierarchy(updated,lid,current)
        working=updated.get('working_boq_state')
        if working and 'inactive_activity_ids' in working:working['inactive_activity_ids']=[v for v in working['inactive_activity_ids'] if int(v) not in aids]
        if refers(updated,{str(lid)},REFS):summary['blockers'].append('A shared working record still references this level; preserve it until its source association is reviewed.')
        if gids and refers(updated,{str(g) for g in gids},{'geometry_id','source_geometry_id','source_id','inherits_id'}):summary['blockers'].append('A shared working record uses geometry that must be retained.')
        if selected and refers(updated,{str(n) for n in selected},{'component_id','source_component_id'}):summary['blockers'].append('Another level has a working dependency on this level component.')
        if updated!=record['data']:patches.append((record,updated))
    summary['blockers']=list(dict.fromkeys(summary['blockers']))
    payload=dict(nodes=nodes,geometry=geometry,records=records,issued=issues,level=lid,block=block['id'])
    digest=hashlib.sha256(json.dumps(payload,sort_keys=True,default=str).encode()).hexdigest()
    return dict(lid=lid,nodes=selected,gids=gids,cids=cids,patches=patches,geometry=geometry,summary=summary,digest=digest)


def signer():return URLSafeTimedSerializer(current_app.secret_key,salt='protrade-level-delete-v2')

def preview(session,pid,uid,block,key,current):
    plan=collect(session,pid,uid,block,key,current)
    token=signer().dumps(dict(project=pid,user=uid,block=block['id'],level=int(key),digest=plan['digest']))
    return dict(summary=plan['summary'],confirmation_token=token)


def remove(session,pid,uid,block,key,current,confirmed,confirmation_token=None):
    from .boq_level_heights import context
    if confirmed is not True:raise ValueError('Confirm the current removal preview before deleting records.')
    try:approved=signer().loads(confirmation_token or '',max_age=600)
    except BadSignature:raise ValueError('Removal preview expired. Review the level again; nothing was removed.')
    # Prevent new FK dependants and concurrent edits while rebuilding the approved plan.
    for table in ('protrade_project_node','protrade_boq_geometry','protrade_project_measurement','protrade_project_activity','protrade_project_cost_item','protrade_boq_geometry_cost_link'):
        session.execute(text('SELECT '+('cost_item_id' if table.endswith('cost_link') else 'id')+' FROM '+table+' WHERE project_id=:pid AND user_id=:uid FOR UPDATE'),dict(pid=pid,uid=uid)).all()
    plan=collect(session,pid,uid,block,key,current)
    if approved!=dict(project=pid,user=uid,block=block['id'],level=int(key),digest=plan['digest']):raise ValueError('Dependencies changed after preview. Review again; nothing was removed.')
    if plan['summary']['blockers']:raise ValueError(' '.join(plan['summary']['blockers']))
    params=dict(pid=pid,uid=uid,ids=sorted(plan['nodes']))
    for record,data in plan['patches']:
        changed=session.execute(text('UPDATE protrade_boq_geometry SET data=CAST(:data AS jsonb),revision=revision+1,updated_at=CURRENT_TIMESTAMP WHERE id=:gid AND project_id=:pid AND user_id=:uid AND revision=:revision'),dict(pid=pid,uid=uid,gid=record['id'],revision=record['revision'],data=json.dumps(data))).rowcount
        if changed!=1:raise ValueError('Shared measurements changed. Nothing was removed.')
    for table in ('protrade_project_cost_item','protrade_project_activity','protrade_project_measurement'):
        session.execute(text('DELETE FROM '+table+' WHERE project_id=:pid AND user_id=:uid AND component_id=ANY(:ids)'),params)
    pending=set(plan['gids'])
    while pending:
        parents={r.get('inherits_id') for r in plan['geometry'] if r['id'] in pending}
        leaves=pending-parents
        if not leaves:raise ValueError('Cyclic geometry inheritance requires review. Nothing was removed.')
        session.execute(text('DELETE FROM protrade_boq_geometry WHERE project_id=:pid AND user_id=:uid AND id=ANY(:gids)'),dict(pid=pid,uid=uid,gids=sorted(leaves)))
        pending-=leaves
    if session.execute(text("DELETE FROM protrade_project_node WHERE id=:lid AND parent_id=:bid AND project_id=:pid AND user_id=:uid AND node_type='level'"),dict(pid=pid,uid=uid,lid=int(key),bid=block['id'])).rowcount!=1:raise ValueError('Level deletion was not confirmed.')
    if session.execute(text('SELECT EXISTS(SELECT 1 FROM protrade_project_node WHERE id=ANY(:ids))'),params).scalar():raise ValueError('Exclusive hierarchy deletion was not confirmed.')
    after=context(session,pid,uid,block['id'])
    if after['error'] or {r.get('node_id') for r in after['rows']}!={int(r['key']) for r in current['rows'] if r['key']!=key}:raise ValueError('Remaining levels could not be verified. Nothing was removed.')
    session.execute(text('UPDATE protrade_project_boq SET updated_at=CURRENT_TIMESTAMP WHERE id=:pid AND user_id=:uid'),dict(pid=pid,uid=uid))
    return key
