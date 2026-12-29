"""Explicit, dependency-blocked active-level removal; never cascade/delete/reassociate."""
from copy import deepcopy
from datetime import datetime,timezone
import json
from sqlalchemy import text

REFERENCE_KEYS={'level_id','node_id','layout_source_node_id','measurement_source_node_id','source_level_id','inherit_level_id'}
LEVEL_MAPS={'levels','members','overrides','calc_levels','level_structures','member_references','connections','footing_intersections','display_members'}

def refers(value,lid):
    if isinstance(value,list):return any(refers(item,lid) for item in value)
    if not isinstance(value,dict):return False
    for key,item in value.items():
        if key in REFERENCE_KEYS and str(item)==str(lid):return True
        if key in LEVEL_MAPS and isinstance(item,dict) and str(lid) in item:return True
        if key=='scope_id' and value.get('scope_type')=='level' and str(item)==str(lid):return True
        if refers(item,lid):return True
    return False


def dependencies(session,pid,uid,lid):
    params=dict(pid=pid,uid=uid,lid=lid);reasons=[]
    nodes=session.execute(text("""WITH RECURSIVE descendants AS (
        SELECT id FROM protrade_project_node WHERE id=:lid AND project_id=:pid AND user_id=:uid
        UNION SELECT n.id FROM protrade_project_node n JOIN descendants d ON n.parent_id=d.id
        WHERE n.project_id=:pid AND n.user_id=:uid) SELECT id FROM descendants"""),params).scalars().all()
    if len(nodes)>1:reasons.append('child components or hierarchy records')
    for table,column,label in [('protrade_project_measurement','component_id','measurement records'),('protrade_project_activity','component_id','activity records'),('protrade_project_cost_item','component_id','saved prices or additional costs')]:
        if session.execute(text('SELECT EXISTS(SELECT 1 FROM '+table+' WHERE project_id=:pid AND user_id=:uid AND '+column+'=ANY(:nodes))'),dict(params,nodes=nodes)).scalar():reasons.append(label)
    for row in session.execute(text('SELECT id,node_id,data FROM protrade_boq_geometry WHERE project_id=:pid AND user_id=:uid'),params).mappings():
        if row['node_id'] in nodes:reasons.append('saved geometry, pricing or measurement records');continue
        data=deepcopy(row['data']);heights=data.pop('level_heights',None)
        if heights:
            for key,entry in heights.get('levels',{}).items():
                if str(key)==str(lid):
                    layout=entry.get('layout_snapshot') or {}
                    if any(layout.get(field) for field in ('points','segments','columns','beams','structural_distances','slab_area_m2')):reasons.append('saved structural layout measurements')
                    if any(entry.get(field) not in ('',None,'0',0) for field in ('beam_projection_mm','parapet_height_mm','lift_enclosure_height_mm','stairwell_enclosure_height_mm')):reasons.append('saved shared structural dimensions')
                elif refers(entry,lid):reasons.append('another level inherits or references this level')
        if refers(data,lid):reasons.append('Master associations, saved measurements or pricing references')
    for row in session.execute(text('SELECT snapshot_json FROM protrade_project_boq_issue WHERE project_id=:pid AND user_id=:uid'),params).mappings():
        try:snapshot=json.loads(row['snapshot_json']) if isinstance(row['snapshot_json'],str) else row['snapshot_json']
        except (ValueError,TypeError):raise ValueError('An issued BOQ snapshot requires dependency review before removing a level.')
        if not isinstance(snapshot,dict):raise ValueError('An issued BOQ snapshot requires dependency review before removing a level.')
        if refers(snapshot,lid):reasons.append('issued BOQ snapshot references')
    return list(dict.fromkeys(reasons))


def remove(session,pid,uid,block,key,current,confirmed):
    from .boq_level_heights import sources,registry,write_registry,KEY,convention,context
    if confirmed is not True:raise ValueError('Confirm removal of the selected level.')
    row=next((r for r in current['rows'] if r['key']==key),None)
    if row is None or row['plinth']:raise ValueError('The Plinth datum cannot be removed.')
    if not row.get('can_remove'):raise ValueError('Keep at least one registered level above the protected Plinth datum.')
    lid=int(key)
    reason=dependencies(session,pid,uid,lid)
    if reason:raise ValueError('Cannot remove '+row['reference']+': '+', '.join(reason)+'. Existing records were preserved.')
    old=registry(sources(session,pid,uid,block['id']),block['id'])
    if not old or key not in old['data'][KEY].get('levels',{}):raise ValueError('The registered level association requires review.')
    data=deepcopy(old['data']);capture=data[KEY];before=deepcopy(capture)
    if capture.get('convention_version')!=2 or len(current['rows'])!=current['number_of_storeys']+1:raise ValueError('The existing building convention requires Project Setup review before level removal.')
    selected=capture['levels'][key];removed_number=selected['level_number']
    basements=capture.get('number_of_basements',0)-(1 if row['level_kind']=='basement' else 0)
    capture['number_of_storeys']-=1;capture['number_of_basements']=basements
    selected.setdefault('removal_history',[]).append(dict(removed_at=datetime.now(timezone.utc).isoformat(),actor_id=uid,previous={k:v for k,v in selected.items() if k!='removal_history'}))
    selected.update(explicitly_removed=True,inactive_structure=True)
    for other_key,entry in capture['levels'].items():
        if other_key==key or entry.get('level_number')==0 or entry.get('inactive_structure') or entry.get('explicitly_removed'):continue
        number=entry['level_number']-(1 if entry['level_number']>removed_number else 0)
        role=convention(number,basements)
        for field in ('level_number','level_kind','storey_index','basement_index','from_label','to_label'):entry[field]=role[field]
    capture.setdefault('structure_history',[]).append(dict(action='remove_level',node_id=lid,previous=dict(number_of_storeys=before.get('number_of_storeys'),number_of_basements=before.get('number_of_basements'),levels={key:{field:entry.get(field) for field in ('level_number','level_name','level_kind','storey_index','basement_index','inactive_structure','explicitly_removed')} for key,entry in before['levels'].items()})))
    write_registry(session,pid,uid,block['id'],old,data)
    actual=session.execute(text('SELECT data FROM protrade_boq_geometry WHERE id=:gid AND project_id=:pid AND user_id=:uid'),dict(pid=pid,uid=uid,gid=old['id'])).scalar_one()
    if actual!=data:raise ValueError('The database did not confirm the level removal.')
    after=context(session,pid,uid,block['id'])
    if after['error'] or {r.get('node_id') for r in after['rows']}!={int(r['key']) for r in current['rows'] if int(r['key'])!=lid}:raise ValueError('The active level projection could not be verified; no removal was committed.')
    session.execute(text('UPDATE protrade_project_boq SET updated_at=CURRENT_TIMESTAMP WHERE id=:pid AND user_id=:uid'),dict(pid=pid,uid=uid))
    return key
