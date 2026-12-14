"""Shared block vertical measurements in existing geometry JSON. No financial writes."""
from copy import deepcopy
from decimal import Decimal
import json
import re
import uuid
from flask import abort, jsonify, request
from flask_login import current_user, login_required
from sqlalchemy import text
from app.extensions import db
from .boq_geometry import schema_ready
from .boq_foundation_capture import number, integer
from .boq_foundation_quantities import factor, value, decimal_quantities

KEY='level_heights'


def levels(session,pid,uid,bid):
    return [dict(row) for row in session.execute(text("SELECT id,name,sort_order FROM protrade_project_node WHERE project_id=:pid AND user_id=:uid AND parent_id=:bid AND node_type='level' ORDER BY sort_order,id"),dict(pid=pid,uid=uid,bid=bid)).mappings()]


def sources(session,pid,uid,bid):
    return [dict(row) for row in session.execute(text("""SELECT g.id,g.node_id,g.revision,g.data,CASE WHEN n.node_type='level' THEN n.id WHEN n.node_type='component' THEN n.parent_id END AS level_id FROM protrade_boq_geometry g
        JOIN protrade_project_node n ON n.id=g.node_id AND n.project_id=g.project_id AND n.user_id=g.user_id
        WHERE g.project_id=:pid AND g.user_id=:uid AND (n.id=:bid OR n.parent_id=:bid OR EXISTS(SELECT 1 FROM protrade_project_node l WHERE l.id=n.parent_id AND l.project_id=n.project_id AND l.user_id=n.user_id AND l.parent_id=:bid AND l.node_type='level'))
        AND (g.data ? 'level_heights' OR g.data ? 'foundation_capture' OR g.data ? 'superstructure_capture' OR g.data ? 'footprint' OR g.data ? 'heights') ORDER BY g.id"""),dict(pid=pid,uid=uid,bid=bid)).mappings()]


def registry(raw,bid):
    matches=[row for row in raw if row['node_id']==bid and KEY in row['data']]
    if len(matches)>1:abort(409,description='Multiple Level Heights registers require review. No record was merged.')
    return matches[0] if matches else None


def convention(n):
    names={0:'Foundation & Plinth',1:'Ground Floor',2:'First Floor',3:'Second Floor',4:'Third Floor',5:'Fourth Floor',6:'Fifth Floor',7:'Sixth Floor',8:'Seventh Floor',9:'Eighth Floor',10:'Ninth Floor'}
    return dict(level_number=n,default_name=names.get(n,'Floor '+str(n-1)),from_label='Foundations' if n==0 else 'Previous slab top',to_label='GF slab top' if n==0 else 'Next slab top')


def node_signature(session,pid,uid,bid):
    return [dict(row) for row in session.execute(text("""SELECT id,parent_id,node_type,name,component_category FROM protrade_project_node
        WHERE project_id=:pid AND user_id=:uid AND (id=:bid OR parent_id=:bid OR parent_id IN
        (SELECT id FROM protrade_project_node WHERE project_id=:pid AND user_id=:uid AND parent_id=:bid)) ORDER BY id"""),dict(pid=pid,uid=uid,bid=bid)).mappings()]


def verified_associations(raw,nodes,capture):
    saved=capture.get('levels',{});version=capture.get('convention_version',1);mapped={};errors=[]
    foundation_ids={row['level_id'] for row in raw if 'foundation_capture' in row['data'] and row.get('level_id') is not None}
    for node in nodes:
        if node['node_type']=='component' and node.get('component_category')=='foundation':foundation_ids.add(node['parent_id'])
    aliases={'foundation':0,'foundations':0,'foundationplinth':0,'gf':1,'groundfloor':1,'ff':2,'firstfloor':2,'1stfloor':2,'sf':3,'secondfloor':3,'2ndfloor':3,'tf':4,'thirdfloor':4,'3rdfloor':4}
    aliases.update({re.sub(r'[^a-z0-9]','',convention(n)['default_name'].casefold()):n for n in range(200)})
    for node in (row for row in nodes if row['node_type']=='level'):
        prior=saved.get(str(node['id']));name=re.sub(r'[^a-z0-9]','',node['name'].casefold())
        descriptive=re.sub(r'^level[0-9]+','',name)
        if prior is not None and 'level_number' in prior:
            n=int(prior['level_number'])-(0 if version==2 else 1)
        elif node['id'] in foundation_ids and all(child.get('component_category')=='foundation' or re.search(r'foundation|footing|pile|plinth|earthwork|excavat',child['name'],re.I) for child in nodes if child['node_type']=='component' and child['parent_id']==node['id']):n=0
        elif name in aliases or descriptive in aliases:n=aliases.get(name,aliases.get(descriptive))
        else:
            errors.append('Review the existing level name "'+node['name']+'" in Project Setup before generating construction levels.');continue
        if n<0 or n in mapped:errors.append('Existing levels have conflicting construction associations. Review their names in Project Setup.');continue
        mapped[n]=node['id']
    return mapped,foundation_ids,errors


@decimal_quantities
def recover(raw,lid,field,foundation=False):
    observations=[]
    if not foundation:
        ground=recover(raw,lid,'slab_thickness_mm',foundation=True)
        for record in raw:
            old=record['data'].get(KEY,{})
            prior=old.get('levels',{}).get(str(lid),{}) if old.get('convention_version',1)==1 else {}
            slab=value(prior.get('slab_thickness_mm'),True)
            above=prior.get('level_number',0)>1 or (slab is not None and ground['value'] and slab!=Decimal(ground['value']))
            if above and value(prior.get('floor_height_mm'),True) is not None and value(prior.get(field),True) is not None:
                observations.append(dict(value=str(prior[field]),source='saved storey measurements'))
    for record in raw:
        if record.get('level_id',record['node_id'])!=lid:continue
        if foundation:
            capture=record['data'].get('foundation_capture',{});amount=value(capture.get('slab_thickness'),True);scale=factor(capture.get('unit'))
            if field=='slab_thickness_mm' and amount is not None and scale:observations.append(dict(value=format(amount*1000/scale,'f'),source='ground-bearing slab'))
            continue
        capture=record['data'].get('superstructure_capture',{})
        history=capture.get('common_history',[])
        vertical=bool(value(capture.get('floor_height_mm'),True) is not None or any(value(row.get('floor_height_mm'),True) is not None for row in history))
        if vertical:
            current=capture.get(field)
            candidates=[{field:current}] if value(current,True) is not None else history
            for entry in candidates:
                if value(entry.get(field),True) is not None:observations.append(dict(value=str(entry[field]),source='saved floor measurements'))
        legacy=record['data'].get('heights',{})
        floor=value(legacy.get('floor_to_floor'),True);under=value(legacy.get('underside_slab'),True)
        recovered=floor if field=='floor_height_mm' else floor-under if floor is not None and under is not None and floor>under else None
        if recovered is not None:observations.append(dict(value=format(recovered,'f'),source='saved level heights'))
    values={Decimal(row['value']) for row in observations}
    return dict(value=format(next(iter(values)),'f') if len(values)==1 else '',observations=observations,conflict=len(values)>1)


@decimal_quantities
def context(session,pid,uid,bid):
    raw=sources(session,pid,uid,bid);record=registry(raw,bid);capture=(record or {}).get('data',{}).get(KEY,{})
    saved=capture.get('levels',{});nodes=node_signature(session,pid,uid,bid);mapped,foundation_ids,errors=verified_associations(raw,nodes,capture)
    foundation_source=next(iter(foundation_ids)) if len(foundation_ids)==1 else mapped.get(0)
    count=capture.get('number_of_storeys');inferred=max(mapped,default=0)
    if foundation_source and recover(raw,foundation_source,'floor_height_mm')['value']:inferred=max(inferred,1)
    maximum=count if count is not None else inferred
    rows=[]
    for n in range(maximum+1):
        lid=mapped.get(n);prior=deepcopy(saved.get(str(lid),{})) if lid else {};row=dict(prior,**convention(n),node_id=lid)
        source=prior.get('measurement_source_node_id') or lid or (foundation_source if n in (0,1) else None)
        def measurement(field):
            recovered=recover(raw,source,field,foundation=n==0) if source else dict(value='',observations=[],conflict=False)
            if n==1 and not recovered['observations'] and foundation_source and foundation_source!=source:recovered=recover(raw,foundation_source,field)
            return recovered
        height=measurement('floor_height_mm');slab=measurement('slab_thickness_mm')
        row.update(level_name=prior.get('level_name') if capture.get('convention_version')==2 and prior.get('level_name') else row['default_name'],measurement_source_node_id=source,
            floor_height_mm='' if n==0 else prior.get('floor_height_mm') or height['value'],slab_thickness_mm=slab['value'] if n==0 and slab['value'] else prior.get('slab_thickness_mm') or slab['value'],
            recovered_height=height,recovered_slab=slab)
        row.pop('layout_snapshot',None);row.pop('history',None)
        row['recovery_conflict']=(height['conflict'] if n else False) or slab['conflict']
        a=value(row.get('floor_height_mm'));b=value(row.get('slab_thickness_mm'))
        row['underside_mm']=format(a-b,'f') if n>0 and a is not None and b is not None and a>b else ''
        rows.append(row)
    return dict(rows=rows,number_of_storeys=count,common_height_mm=capture.get('common_height_mm',''),common_slab_mm=capture.get('common_slab_mm',''),
        versions=[dict(id=row['id'],revision=row['revision']) for row in raw],node_signature=nodes,revision=record['revision'] if record else 0,error=' '.join(dict.fromkeys(errors)))


def write_registry(session,pid,uid,bid,old,data):
    params=dict(pid=pid,uid=uid,bid=bid,data=json.dumps(data),sid=str(uuid.uuid4()))
    if old:
        result=session.execute(text("UPDATE protrade_boq_geometry SET data=CAST(:data AS jsonb),revision=revision+1,updated_at=CURRENT_TIMESTAMP WHERE id=:gid AND project_id=:pid AND user_id=:uid AND node_id=:bid AND revision=:revision"),dict(params,gid=old['id'],revision=old['revision']))
        if result.rowcount!=1:abort(409,description='Level Heights changed. Reopen the workspace.')
    else:session.execute(text("INSERT INTO protrade_boq_geometry(project_id,user_id,node_id,structural_id,label,data) VALUES(:pid,:uid,:bid,CAST(:sid AS uuid),'Shared Level Heights',CAST(:data AS jsonb))"),params)


def configure_storeys(session,pid,uid,bid,count):
    count=integer(count,'Number of Storeys',minimum=1,maximum=199)
    current=context(session,pid,uid,bid)
    if current['error']:raise ValueError(current['error'])
    raw=sources(session,pid,uid,bid);old=registry(raw,bid);data=deepcopy(old['data']) if old else {};previous=data.get(KEY,{})
    mapped,foundation_ids,errors=verified_associations(raw,current['node_signature'],previous)
    def has_geometry(lid):
        return session.execute(text('SELECT EXISTS(SELECT 1 FROM protrade_boq_geometry WHERE project_id=:pid AND user_id=:uid AND node_id=:lid)'),dict(pid=pid,uid=uid,lid=lid)).scalar()
    if any(n>count and (has_geometry(lid) or any(node['node_type']=='component' and node['parent_id']==lid for node in current['node_signature']) or any(row.get('level_id')==lid for row in raw) or any(previous.get('levels',{}).get(str(lid),{}).get(field) for field in ('floor_height_mm','slab_thickness_mm'))) for n,lid in mapped.items()):raise ValueError('The reduced storey count excludes saved measurements or populated levels. Existing levels were preserved.')
    capture=deepcopy(previous);capture.update(convention_version=2,number_of_storeys=count,levels={})
    if previous and previous.get('convention_version')!=2:capture.setdefault('convention_history',[]).append(deepcopy(previous))
    projected={row['level_number']:row for row in current['rows']}
    for n in range(max(count,max(mapped,default=0))+1):
        lid=mapped.get(n)
        if n>count and not lid:continue
        if not lid:
            name=convention(n)['default_name']
            lid=session.execute(text("""INSERT INTO protrade_project_node(project_id,user_id,parent_id,node_type,name,sort_order)
                VALUES(:pid,:uid,:bid,'level',:name,(SELECT COALESCE(MAX(sort_order),0)+10 FROM protrade_project_node WHERE project_id=:pid)) RETURNING id"""),dict(pid=pid,uid=uid,bid=bid,name=name)).scalar_one()
        prior=deepcopy(previous.get('levels',{}).get(str(lid),{}));projection=projected.get(n,{})
        entry=dict(prior,**convention(n),node_id=lid,level_name=projection.get('level_name') or convention(n)['default_name'],
            floor_height_mm='' if n==0 else projection.get('floor_height_mm',previous.get('common_height_mm','')),
            slab_thickness_mm=projection.get('slab_thickness_mm',previous.get('common_slab_mm','') if n else ''),
            measurement_source_node_id=projection.get('measurement_source_node_id'))
        if not prior.get('layout_snapshot') and n>0:
            source=capture['levels'].get(str(mapped.get(n-1))) or next((row for row in capture['levels'].values() if row['level_number']==n-1),{})
            source_id=source.get('node_id')
            if source_id:
                layouts=[row['data']['superstructure_capture'] for row in raw if row['node_id']==source_id and 'superstructure_capture' in row['data']]
                if len(layouts)>1:raise ValueError('The source Level has multiple structural layouts. Review it before generating storeys.')
                from .boq_superstructure import inheritance
                seed=layouts[0] if layouts else source.get('layout_snapshot') or inheritance(session,pid,uid,source_id)
                if seed.get('segments'):
                    entry['layout_source_node_id']=source_id;entry['layout_snapshot']={key:deepcopy(seed[key]) for key in ('points','segments','point_sequence','distances','structural_points','structural_distances','columns','beams','footprint_alignment','slab_area_m2') if key in seed}
        capture['levels'][str(lid)]=entry
    data[KEY]=capture
    if not old or data!=old['data']:write_registry(session,pid,uid,bid,old,data)


@decimal_quantities
def applicable(session,pid,uid,lid,beam_depth_mm=None):
    node=session.execute(text("SELECT parent_id FROM protrade_project_node WHERE id=:lid AND project_id=:pid AND user_id=:uid AND node_type='level'"),dict(pid=pid,uid=uid,lid=lid)).mappings().first()
    if not node:return None
    record=registry(sources(session,pid,uid,node['parent_id']),node['parent_id'])
    view=context(session,pid,uid,node['parent_id'])
    if view['error'] or view['number_of_storeys'] is None:return None
    row=next((row for row in view['rows'] if row['node_id']==lid),None)
    if not row:return None
    result=deepcopy(row);a=value(row.get('floor_height_mm'));slab=value(row.get('slab_thickness_mm'));beam=value(beam_depth_mm)
    result['revision']=record['revision'] if record else None;result['node_id']=lid
    stored=(record or {}).get('data',{}).get(KEY,{}).get('levels',{}).get(str(lid),{})
    for key in ('layout_snapshot','layout_source_node_id'):
        if key in stored:result[key]=deepcopy(stored[key])
    result['underside_mm']=format(a-slab,'f') if a is not None and slab is not None and a>slab else ''
    # Beam depth is total depth from slab top, not an additional slab deduction.
    obstruction=max(slab,beam) if slab is not None and beam is not None else slab
    clearance=a-obstruction if a is not None and obstruction is not None else None
    result['column_height_mm']=result['wall_height_mm']=format(clearance,'f') if clearance is not None and clearance>=0 else ''
    result['downstand_mm']=format(max(beam-slab,Decimal(0)),'f') if beam is not None and slab is not None else ''
    return result


@decimal_quantities
def beam_options(session,pid,uid,lid):
    vertical=applicable(session,pid,uid,lid)
    if not vertical or vertical['level_number']==0:return []
    floor=value(vertical.get('floor_height_mm'));slab=value(vertical.get('slab_thickness_mm'))
    if floor is None or slab is None:return []
    layouts=[row for row in sources(session,pid,uid,session.execute(text('SELECT parent_id FROM protrade_project_node WHERE id=:lid AND project_id=:pid AND user_id=:uid'),dict(lid=lid,pid=pid,uid=uid)).scalar()) if row['node_id']==lid and 'superstructure_capture' in row['data']]
    result=[]
    for record in layouts:
        for beam in record['data']['superstructure_capture'].get('beams',[]):
            depth=value(beam.get('depth_mm'),True)
            if depth is None or depth>=floor:continue
            pairs=beam.get('pairs',[dict(a=beam.get('a',''),b=beam.get('b',''))])
            result.append(dict(id=beam['id'],label=', '.join(pair['a']+'-'+pair['b'] for pair in pairs),underside_mm=format(floor-max(slab,depth),'f'),depth_mm=format(depth,'f')))
    return result


@decimal_quantities
def column_clearances(session,pid,uid,lid,capture):
    vertical=applicable(session,pid,uid,lid)
    if not vertical or vertical['level_number']==0:return {}
    floor=value(vertical.get('floor_height_mm'));slab=value(vertical.get('slab_thickness_mm'))
    result={}
    for group in capture.get('columns',[]):
        heights={}
        for ref in group.get('positions',[]):
            connected=[beam for beam in capture.get('beams',[]) if any(ref in (pair['a'],pair['b']) for pair in beam.get('pairs',[dict(a=beam.get('a'),b=beam.get('b'))]))]
            depths=[value(beam.get('depth_mm'),True) for beam in connected]
            obstruction=max([slab]+depths) if slab is not None and all(depth is not None for depth in depths) else None
            height=floor-obstruction if floor is not None and obstruction is not None else None
            override=value(group.get('height_override_mm'))
            heights[ref]=format(override if override is not None else height,'f') if override is not None or height is not None and height>=0 else ''
        result[group['id']]=heights
    return result


def setup_context(session,pid,uid,blocks):
    if not schema_ready(session):return dict(block_storeys=[])
    result=[]
    for block in blocks:
        row=context(session,pid,uid,block['id']);result.append(dict(id=block['id'],name=block['name'],**row))
    return dict(block_storeys=result)


def guard_level_removal(session,pid,uid,nid):
    node=session.execute(text('SELECT node_type,parent_id FROM protrade_project_node WHERE id=:nid AND project_id=:pid AND user_id=:uid'),dict(nid=nid,pid=pid,uid=uid)).mappings().first()
    if not node or node['node_type'] not in ('level','block'):return
    if node['node_type']=='level':
        old=registry(sources(session,pid,uid,node['parent_id']),node['parent_id'])
        if old and str(nid) in old['data'][KEY].get('levels',{}):abort(409,description='This construction level is managed by Number of Storeys. Preserve it through Project Setup.')
    populated=session.execute(text("""WITH RECURSIVE descendants AS (
        SELECT id,node_type FROM protrade_project_node WHERE id=:nid AND project_id=:pid AND user_id=:uid
        UNION ALL SELECT n.id,n.node_type FROM protrade_project_node n JOIN descendants d ON n.parent_id=d.id WHERE n.project_id=:pid AND n.user_id=:uid)
        SELECT EXISTS(SELECT 1 FROM descendants WHERE node_type='component') OR EXISTS(SELECT 1 FROM protrade_boq_geometry g JOIN descendants d ON g.node_id=d.id WHERE g.project_id=:pid AND g.user_id=:uid)"""),dict(nid=nid,pid=pid,uid=uid)).scalar()
    if populated:abort(409,description='This level or block has saved measurements or components and cannot be deleted.')


def register_routes(bp):
    def owned_project(pid):
        uid=int(current_user.id)
        project=db.session.execute(text("""SELECT p.id FROM protrade_project_boq p WHERE p.id=:pid AND p.user_id=:uid
            AND (p.shop_id IS NULL OR EXISTS(SELECT 1 FROM mech_shops s WHERE s.id=p.shop_id AND s.user_id=:uid)) FOR UPDATE"""),dict(pid=pid,uid=uid)).first()
        if not project:abort(404)
        if not schema_ready(db.session):abort(409,description='Existing measurement storage is unavailable. No migration was run.')
        return uid

    def read_payload(pid,uid,bid):
        block=db.session.execute(text("SELECT id FROM protrade_project_node WHERE id=:bid AND project_id=:pid AND user_id=:uid AND node_type='block'"),dict(bid=bid,pid=pid,uid=uid)).first()
        if not block:abort(404)
        if len(request.form.get('capture_data','').encode())>100000:raise ValueError('Capture is too large.')
        payload=json.loads(request.form.get('capture_data','{}'))
        if not isinstance(payload,dict):raise ValueError('Invalid level capture.')
        current=context(db.session,pid,uid,bid)
        if payload.get('versions')!=current['versions'] or payload.get('node_signature')!=current['node_signature']:abort(409,description='Project levels or measurements changed. Reopen the workspace.')
        if current['error']:raise ValueError(current['error'])
        return payload,current

    @bp.route('/mechanic/project-boq/<int:project_id>/blocks/<int:block_id>/storeys',methods=['POST'],endpoint='project_boq_storeys_save')
    @login_required
    def storeys(project_id,block_id):
        uid=owned_project(project_id)
        try:
            payload,current=read_payload(project_id,uid,block_id)
            count=integer(payload.get('number_of_storeys'),'Number of Storeys',minimum=1,maximum=199)
            if current['number_of_storeys'] is not None and count!=current['number_of_storeys'] and payload.get('confirmed') is not True:raise ValueError('Confirm the changed Number of Storeys.')
            configure_storeys(db.session,project_id,uid,block_id,count);db.session.commit();return jsonify(saved=True)
        except (ValueError,TypeError,KeyError,json.JSONDecodeError) as exc:
            db.session.rollback();return jsonify(error=str(exc)),400

    @bp.route('/mechanic/project-boq/<int:project_id>/level-heights/save',methods=['POST'],endpoint='project_boq_level_heights_save')
    @login_required
    def save(project_id):
        uid=owned_project(project_id)
        try:
            bid=int(request.form.get('block_id') or 0);payload,current=read_payload(project_id,uid,bid)
            if current['number_of_storeys'] is None:raise ValueError('Set Number of Storeys in Project Setup first.')
            raw=sources(db.session,project_id,uid,bid);old=registry(raw,bid);data=deepcopy(old['data']);capture=data[KEY]
            if capture.get('convention_version')!=2:raise ValueError('Save Number of Storeys in Project Setup first.')
            def fields(row):return (row.get('level_name'),value(row.get('floor_height_mm')),value(row.get('slab_thickness_mm')))
            changes=[]
            if payload.get('mode')=='common':
                height=number(payload.get('floor_height_mm'),'Common height to slab top');slab=number(payload.get('slab_thickness_mm'),'Common slab thickness')
                if not height and not slab:raise ValueError('Enter at least one common value.')
                if height and Decimal(height)<=0 or slab and Decimal(slab)<=0:raise ValueError('Common measurements must be positive.')
                for projected in current['rows']:
                    if projected['level_number']==0:continue
                    entry=capture['levels'][str(projected['node_id'])];before=deepcopy(entry)
                    if height and not entry.get('height_override'):entry['floor_height_mm']=height
                    if slab and not entry.get('slab_override'):entry['slab_thickness_mm']=slab
                    if value(entry.get('floor_height_mm')) is not None and value(entry.get('slab_thickness_mm')) is not None and Decimal(entry['floor_height_mm'])<=Decimal(entry['slab_thickness_mm']):raise ValueError('Height to slab top must exceed slab thickness for every storey.')
                    if fields(before)!=fields(entry):
                        changes.append((before,entry))
                if height:capture['common_height_mm']=height
                if slab:capture['common_slab_mm']=slab
            else:
                lid=int(payload.get('node_id') or 0);projected=next((row for row in current['rows'] if row['node_id']==lid),None)
                if not projected:abort(404)
                entry=capture['levels'][str(lid)];before=deepcopy(entry);name=str(payload.get('level_name','')).strip()
                if not name or len(name)>160:raise ValueError('Enter a level name of up to 160 characters.')
                entry['level_name']=name
                if entry['level_number']>0:
                    height=number(payload.get('floor_height_mm'),'Height to slab top',required=True);slab=number(payload.get('slab_thickness_mm'),'Slab thickness',required=True)
                    if Decimal(slab)<=0 or Decimal(height)<=Decimal(slab):raise ValueError('Height to slab top must exceed a positive slab thickness.')
                    entry.update(floor_height_mm=height,slab_thickness_mm=slab,height_override=value(height)!=value(capture.get('common_height_mm')),slab_override=value(slab)!=value(capture.get('common_slab_mm')))
                if fields(before)!=fields(entry):changes.append((before,entry))
            changed_saved=any((a.get('level_name') and a.get('level_name')!=b.get('level_name')) or any(value(a.get(field)) is not None and value(a.get(field))!=value(b.get(field)) for field in ('floor_height_mm','slab_thickness_mm')) for a,b in changes)
            if changed_saved and payload.get('confirmed') is not True:raise ValueError('Confirm changes to existing measurements.')
            for before,entry in changes:entry.setdefault('history',[]).append({key:val for key,val in before.items() if key!='history'})
            if data==old['data']:db.session.rollback();return jsonify(saved=True)
            write_registry(db.session,project_id,uid,bid,old,data);db.session.commit();return jsonify(saved=True)
        except (ValueError,TypeError,KeyError,json.JSONDecodeError) as exc:
            db.session.rollback();return jsonify(error=str(exc)),400
