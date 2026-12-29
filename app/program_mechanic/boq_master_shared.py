"""Master adapters over authoritative height and foundation point storage; no costing."""
from copy import deepcopy
from decimal import Decimal
from datetime import datetime,timezone
import re
from flask import request,jsonify,render_template,url_for,abort
from sqlalchemy import text
from sqlalchemy.exc import SQLAlchemyError
from app.extensions import db
from .boq_master_hierarchy import MASTER_PROFILES,capture_levels
from .boq_foundation_quantities import value

SHARED_PROFILES={'storey_heights':dict(name='Storey Heights'),'foundation_depths':dict(name='Foundation Depths')}
ROOF_FIELDS=('parapet_height_mm','lift_enclosure_height_mm','stairwell_enclosure_height_mm')

def top_elevations(rows):
    total=Decimal(0)
    for row in sorted((row for row in rows if row.get('level_kind')=='storey'),key=lambda row:row['storey_index']):
        height=value(row.get('floor_height_mm'));total=total+height if total is not None and height is not None else None
        row['top_elevation_mm']=format(total,'f') if total is not None else ''
    depth=Decimal(0)
    for row in sorted((row for row in rows if row.get('level_kind')=='basement'),key=lambda row:row['basement_index']):
        row['top_elevation_mm']=format(-depth,'f') if depth is not None else ''
        height=value(row.get('floor_height_mm'));depth=depth+height if depth is not None and height is not None else None
    for row in rows:
        if row['plinth']:row['top_elevation_mm']='0'



def view(session,pid,uid,block,kind):
    if kind=='storey_heights':
        from .boq_level_heights import context,convention
        current=context(session,pid,uid,block['id']);count=current['number_of_storeys'];basements=current['number_of_basements']
        rows=[dict(key=str(row['node_id']),reference=row['level_name'],floor_height_mm=row['floor_height_mm'],slab_thickness_mm=row['slab_thickness_mm'],underside_mm=row['underside_mm'],plinth=row['level_number']==0,level_kind=row['level_kind'],storey_index=row['storey_index'],basement_index=row['basement_index'],**{field:row.get(field,'') for field in ROOF_FIELDS}) for row in current['rows'] if row['node_id']]
        for row in rows:row['can_remove']=not row['plinth'] and count is not None and count>1 and not current['error']
        top_elevations(rows)
        return dict(rows=rows,versions=current['versions'],node_signature=current['node_signature'],number_of_storeys=count,number_of_basements=basements,next_level_name=convention(count+1,basements)['default_name'] if count is not None else '',can_add=not current['error'] and count is not None and count<199,error=current['error'] or ('Complete the building structure in Project Setup before adding storeys.' if count is None else ''))
    from .boq_foundation_capture import records,footprints
    from .boq_measurement_network import catalogue
    plinth=capture_levels(block,'ground_slab')
    if len(plinth)!=1:return dict(rows=[],versions=[],error='Establish one registered Plinth Level in Project Setup.')
    lid=plinth[0]['id'];saved=records(session,pid,uid,lid);shapes=footprints(session,pid,uid,lid);network=catalogue(saved)
    return dict(rows=[dict(key=ref,reference=ref,depth_mm=entry['depth_mm'] or '',conflict=len(entry['observations'])>1) for ref,entry in network['points'].items()],versions=[dict(id=row['id'],revision=row['revision']) for row in saved+shapes],node_id=lid,error='')


def save(session,pid,uid,block,kind,payload,current):
    if current['error']:raise ValueError(current['error'])
    if not isinstance(payload,dict) or payload.get('save_measurements') is not True or payload.get('versions')!=current['versions']:raise ValueError('Shared measurements changed. Reopen this register; drafts are retained.')
    patch=payload.get('row')
    if not isinstance(patch,dict):raise ValueError('Select one measurement row to save.')
    key=str(patch.get('key',''));original=next((row for row in current['rows'] if row['key']==key),None)
    if kind=='storey_heights':
        from .boq_level_heights import sources,registry,write_registry,configure_storeys,context,node_signature,KEY
        if payload.get('node_signature')!=current['node_signature']:raise ValueError('Registered levels changed. Reopen this register.')
        if payload.get('remove_level') is True:
            from .boq_level_management import remove
            return remove(session,pid,uid,block,key,current,payload.get('confirm_remove'),payload.get('confirmation_token'))
        if patch.get('isNewStorey') is True:
            if not current.get('can_add'):raise ValueError('Complete the building structure in Project Setup before adding a storey.')
            before=registry(sources(session,pid,uid,block['id']),block['id']);prior_levels=deepcopy(before['data'][KEY]['levels']);count=current['number_of_storeys']+1
            name=str(patch.get('reference','')).strip()
            if not name or len(name)>160:raise ValueError('Enter a new storey name of up to 160 characters.')
            configure_storeys(session,pid,uid,block['id'],count,current['number_of_basements'],{'level:'+str(count):name},append_only=True)
            updated=registry(sources(session,pid,uid,block['id']),block['id'])
            if any(updated['data'][KEY]['levels'].get(lid)!=entry for lid,entry in prior_levels.items()):raise ValueError('Adding a storey must preserve every existing level measurement and association.')
            after_nodes={node['id']:node for node in node_signature(session,pid,uid,block['id'])}
            if any(after_nodes.get(node['id'])!=node for node in current['node_signature']):raise ValueError('Existing level identities changed; the new storey was not saved.')
            row=next(row for row in context(session,pid,uid,block['id'])['rows'] if row['level_number']==count);key=str(row['node_id']);original=dict(plinth=False)
        if not original:raise ValueError('Select an existing registered level or use Add for a new storey.')
        old=registry(sources(session,pid,uid,block['id']),block['id'])
        if not old or key not in old['data'][KEY].get('levels',{}):raise ValueError('The saved level association requires Project Setup review. No association was changed.')
        data=deepcopy(old['data']);entry=data[KEY]['levels'][key];before=deepcopy(entry)
        name=str(patch.get('reference',original.get('reference',''))).strip()
        if not name or len(name)>160:raise ValueError('Use a level name of up to 160 characters.')
        renamed=name!=original.get('reference')
        if renamed and original['plinth']:raise ValueError('The Plinth datum name is protected.')
        if renamed:
            if data[KEY].get('convention_version')!=2:raise ValueError('The existing building convention requires Project Setup review before renaming levels.')
            normal=' '.join(name.split()).casefold()
            if any(row['key']!=key and ' '.join(row['reference'].split()).casefold()==normal for row in current['rows']):raise ValueError('Level names must be unique within this Block.')
            entry['level_name']=name
            changed=session.execute(text("UPDATE protrade_project_node SET name=:name,updated_at=CURRENT_TIMESTAMP WHERE id=:lid AND parent_id=:bid AND project_id=:pid AND user_id=:uid AND node_type='level'"),dict(name=name,lid=int(key),bid=block['id'],pid=pid,uid=uid)).rowcount
            if changed!=1 or session.execute(text('SELECT name FROM protrade_project_node WHERE id=:lid AND project_id=:pid AND user_id=:uid'),dict(lid=int(key),pid=pid,uid=uid)).scalar_one()!=name:raise ValueError('The database did not confirm the registered level name.')
        slab=value(patch.get('slab_thickness_mm'));height=value(patch.get('floor_height_mm'))
        slab_changed=slab!=value(original.get('slab_thickness_mm'));height_changed=not original['plinth'] and height!=value(original.get('floor_height_mm'))
        if (slab_changed or patch.get('isNewStorey')) and (slab is None or slab<=0 or slab>Decimal('1e8')):raise ValueError('Enter a positive slab thickness within 1e8 mm.')
        if not original['plinth'] and (height_changed or slab_changed or patch.get('isNewStorey')) and (height is None or slab is None or height<=slab or height>Decimal('1e8')):raise ValueError('Floor-to-floor height must exceed the positive slab thickness.')
        if slab_changed:entry.update(slab_thickness_mm=str(slab),slab_override=True,shared_measurements_saved=True)
        if height_changed:entry.update(floor_height_mm=str(height),height_override=True,shared_measurements_saved=True)
        for field in ROOF_FIELDS:
            if field not in patch:continue
            raw=patch[field];roof=value(raw)
            if raw not in ('',None) and (roof is None or not 0<=roof<=Decimal('1e8')):raise ValueError('Enter separate non-negative parapet, lift enclosure and stairwell enclosure heights, within 1e8 mm.')
            normalized=str(roof) if roof is not None else ''
            if normalized!=str(entry.get(field) if entry.get(field) is not None else ''):entry[field]=normalized
        if entry!=before:
            entry.setdefault('history',[]).append({field:raw for field,raw in before.items() if field!='history'})
            write_registry(session,pid,uid,block['id'],old,data)
            actual=session.execute(text('SELECT data FROM protrade_boq_geometry WHERE id=:gid AND project_id=:pid AND user_id=:uid'),dict(gid=old['id'],pid=pid,uid=uid)).scalar_one()
            if actual!=data:raise ValueError('The database did not confirm the shared height measurements.')
    else:
        from .boq_foundation_capture import records,write_capture,KEY
        if not re.fullmatch(r'[A-Z][A-Z0-9]{0,7}',key):raise ValueError('Enter a reference point of up to eight letters/digits, starting with a letter.')
        if original and original['conflict']:raise ValueError('Conflicting historical point depths require a verified preview and approval. No repair was made.')
        depth=value(patch.get('depth_mm'))
        if depth is None or not 0<=depth<=Decimal('1e8'):raise ValueError('Enter a non-negative depth within 1e8 mm below ground slab top.')
        lid=current['node_id'];saved=records(session,pid,uid,lid)
        if not saved and session.execute(text("SELECT id FROM protrade_boq_geometry WHERE project_id=:pid AND user_id=:uid AND node_id=:lid AND data ? 'foundation_capture'"),dict(pid=pid,uid=uid,lid=lid)).first():raise ValueError('A retired foundation capture requires review. No replacement was created.')
        old=saved[0] if saved else None;data=deepcopy(old['data']) if old else {KEY:dict(unit='mm',slab_top='0',sides=[],columns=[],piles=[])}
        points=data[KEY].setdefault('measurement_points',{});label=next((label for label in points if label.upper()==key),key)
        entry=points.setdefault(label,{})
        if value(entry.get('depth_mm'))!=depth or not entry.get('shared_authoritative'):
            entry.setdefault('history',[]).append(dict(depth_mm=entry.get('depth_mm'),saved_at=datetime.now(timezone.utc).isoformat()))
            entry.update(depth_mm=str(depth),shared_authoritative=True)
            write_capture(session,pid,uid,lid,old,data,old['revision'] if old else 0)
            actual=records(session,pid,uid,lid)
            if not actual or actual[0]['data']!=data:raise ValueError('The database did not confirm the shared foundation depth.')

    return key


def workspace(state,uid,block,kind):
    pid=state['project']['id'];current=view(db.session,pid,uid,block,kind)
    if request.method=='POST':
        try:
            if request.content_length and request.content_length>100000:raise ValueError('Shared capture is too large.')
            payload=request.get_json()
            if kind=='storey_heights' and isinstance(payload,dict) and payload.get('preview_remove') is True:
                if current['error'] or payload.get('versions')!=current['versions'] or payload.get('node_signature')!=current['node_signature']:raise ValueError('Levels changed. Reopen the register before previewing removal.')
                from .boq_level_management import preview
                result=preview(db.session,pid,uid,block,str((payload.get('row') or {}).get('key','')),current)
                db.session.rollback()
                return jsonify(preview=True,**result)
            key=save(db.session,pid,uid,block,kind,payload,current)
            db.session.commit()
            return jsonify(saved=True,persisted=True,removed=kind=='storey_heights' and payload.get('remove_level') is True,selected_key=key,model=view(db.session,pid,uid,block,kind))
        except (ValueError,TypeError,KeyError,SQLAlchemyError) as exc:
            db.session.rollback();return jsonify(error='Shared measurement save could not be confirmed. Reopen before retrying.' if isinstance(exc,SQLAlchemyError) else str(exc)),400
    return render_template('program_mechanic/project_boq/master_shared.html',state=state,block=block,kind=kind,kinds=dict(MASTER_PROFILES,**SHARED_PROFILES),shared=current,master_url=url_for('mechanic_bp.project_boq_master_register',project_id=pid,block_id=block['id'],parent_menu=request.args.get('parent_menu')),parent_url=url_for('mechanic_bp.mechanic_dashboard',shop_id=state['project']['shop_id']))
