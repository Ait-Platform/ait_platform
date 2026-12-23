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


def view(session,pid,uid,block,kind):
    if kind=='storey_heights':
        from .boq_level_heights import context
        current=context(session,pid,uid,block['id'])
        return dict(rows=[dict(key=str(row['node_id']),reference=row['level_name'],floor_height_mm=row['floor_height_mm'],slab_thickness_mm=row['slab_thickness_mm'],underside_mm=row['underside_mm'],plinth=row['level_number']==0) for row in current['rows'] if row['node_id']],versions=current['versions'],node_signature=current['node_signature'],error=current['error'] or ('Establish the registered storeys in Project Setup.' if current['number_of_storeys'] is None else ''))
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
        from .boq_level_heights import sources,registry,write_registry,KEY
        if payload.get('node_signature')!=current['node_signature']:raise ValueError('Registered levels changed. Reopen this register.')
        if not original:raise ValueError('Add measurements to an existing registered level; manage construction levels in Project Setup.')
        old=registry(sources(session,pid,uid,block['id']),block['id'])
        if not old or key not in old['data'][KEY].get('levels',{}):raise ValueError('The saved level association requires Project Setup review. No association was changed.')
        data=deepcopy(old['data']);entry=data[KEY]['levels'][key];before=deepcopy(entry)
        slab=value(patch.get('slab_thickness_mm'));height=value(patch.get('floor_height_mm'))
        if slab is None or slab<=0 or slab>Decimal('1e8'):raise ValueError('Enter a positive slab thickness within 1e8 mm.')
        if not original['plinth'] and (height is None or height<=slab or height>Decimal('1e8')):raise ValueError('Floor-to-floor height must exceed the positive slab thickness.')
        entry.update(slab_thickness_mm=str(slab),slab_override=True,shared_measurements_saved=True)
        if not original['plinth']:entry.update(floor_height_mm=str(height),height_override=True)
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


def workspace(state,uid,block,kind):
    pid=state['project']['id'];current=view(db.session,pid,uid,block,kind)
    if request.method=='POST':
        try:
            if request.content_length and request.content_length>100000:raise ValueError('Shared capture is too large.')
            save(db.session,pid,uid,block,kind,request.get_json(),current)
            db.session.commit()
            return jsonify(saved=True,persisted=True,model=view(db.session,pid,uid,block,kind))
        except (ValueError,TypeError,KeyError,SQLAlchemyError) as exc:
            db.session.rollback();return jsonify(error='Shared measurement save could not be confirmed. Reopen before retrying.' if isinstance(exc,SQLAlchemyError) else str(exc)),400
    return render_template('program_mechanic/project_boq/master_shared.html',state=state,block=block,kind=kind,kinds=dict(MASTER_PROFILES,**SHARED_PROFILES),shared=current,parent_url=url_for('mechanic_bp.mechanic_dashboard',shop_id=state['project']['shop_id']))
