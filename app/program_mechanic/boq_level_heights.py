"""Shared block vertical measurements in existing geometry JSON. No financial writes."""
from copy import deepcopy
from decimal import Decimal
import json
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
    def slab(index):
        if index==1:return 'GF slab top'
        if index==2:return 'FF slab top'
        return 'Floor '+str(index-1)+' slab top'
    return dict(level_number=n,default_name={1:'Foundation',2:'Ground Floor',3:'First Floor'}.get(n,'Floor '+str(n-2)),
        from_label='Foundations' if n==1 else slab(n-1),to_label=slab(n))


@decimal_quantities
def recover(raw,lid,field):
    observations=[]
    for record in raw:
        if record.get('level_id',record['node_id'])!=lid:continue
        capture=record['data'].get('superstructure_capture')
        if capture:
            current=capture.get(field)
            if value(current,True) is not None:observations.append(dict(value=str(current),source='Saved layout #'+str(record['id']),geometry_id=record['id'],revision=record['revision']))
            else:
                for entry in capture.get('common_history',[]):
                    if value(entry.get(field),True) is not None:observations.append(dict(value=str(entry[field]),source='Saved layout history #'+str(record['id']),geometry_id=record['id'],revision=record['revision']))
        legacy=record['data'].get('heights',{})
        floor=value(legacy.get('floor_to_floor'),True);under=value(legacy.get('underside_slab'),True)
        recovered=floor if field=='floor_height_mm' else floor-under if floor is not None and under is not None and floor>under else None
        if recovered is not None:observations.append(dict(value=format(recovered,'f'),source='Saved measurement heights #'+str(record['id']),geometry_id=record['id'],revision=record['revision']))
        foundation=record['data'].get('foundation_capture')
        if foundation and field=='slab_thickness_mm':
            scale=factor(foundation.get('unit'));amount=value(foundation.get('slab_thickness'),True)
            if scale and amount is not None:observations.append(dict(value=format(amount*1000/scale,'f'),source='Saved foundation #'+str(record['id']),geometry_id=record['id'],revision=record['revision']))
    values={Decimal(row['value']) for row in observations}
    return dict(value=format(next(iter(values)),'f') if len(values)==1 else '',observations=observations,conflict=len(values)>1)


@decimal_quantities
def context(session,pid,uid,bid):
    raw=sources(session,pid,uid,bid);record=registry(raw,bid);saved=(record or {}).get('data',{}).get(KEY,{}).get('levels',{})
    rows=[]
    for node in levels(session,pid,uid,bid):
        row=deepcopy(saved.get(str(node['id']),{}));row.pop('layout_snapshot',None);height=recover(raw,node['id'],'floor_height_mm');slab=recover(raw,node['id'],'slab_thickness_mm')
        row.update(node_id=node['id'],saved_name=node['name'],recovered_height=height,recovered_slab=slab,mapped=bool(row.get('level_number')))
        if not row.get('mapped'):row.update(level_name=node['name'],floor_height_mm=height['value'],slab_thickness_mm=slab['value'])
        if row.get('level_number'):row.update(convention(row['level_number']))
        a=value(row.get('floor_height_mm'));b=value(row.get('slab_thickness_mm'))
        row['underside_mm']=format(a-b,'f') if a is not None and b is not None and a>b else ''
        rows.append(row)
    return dict(rows=rows,versions=[dict(id=row['id'],revision=row['revision']) for row in raw],revision=record['revision'] if record else 0,
        conventions=[convention(n) for n in range(1,max([len(rows)+1]+[row.get('level_number',0)+1 for row in rows])+1)])


@decimal_quantities
def applicable(session,pid,uid,lid,beam_depth_mm=None):
    node=session.execute(text("SELECT parent_id FROM protrade_project_node WHERE id=:lid AND project_id=:pid AND user_id=:uid AND node_type='level'"),dict(pid=pid,uid=uid,lid=lid)).mappings().first()
    if not node:return None
    record=registry(sources(session,pid,uid,node['parent_id']),node['parent_id'])
    row=(record or {}).get('data',{}).get(KEY,{}).get('levels',{}).get(str(lid))
    if not row:return None
    result=deepcopy(row);a=value(row.get('floor_height_mm'));slab=value(row.get('slab_thickness_mm'));beam=value(beam_depth_mm)
    result['revision']=record['revision'];result['node_id']=lid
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
    if not vertical or vertical['level_number']==1:return []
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
    if not vertical or vertical['level_number']==1:return {}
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


def register_routes(bp):
    @bp.route('/mechanic/project-boq/<int:project_id>/level-heights/save',methods=['POST'],endpoint='project_boq_level_heights_save')
    @login_required
    def save(project_id):
        uid=int(current_user.id)
        owned=db.session.execute(text("""SELECT p.id FROM protrade_project_boq p WHERE p.id=:pid AND p.user_id=:uid
            AND (p.shop_id IS NULL OR EXISTS(SELECT 1 FROM mech_shops s WHERE s.id=p.shop_id AND s.user_id=:uid)) FOR UPDATE"""),dict(pid=project_id,uid=uid)).first()
        if not owned:abort(404)
        if not schema_ready(db.session):abort(409,description='Existing measurement storage is unavailable. No migration was run.')
        try:
            if len(request.form.get('capture_data','').encode())>100000:raise ValueError('Level Heights capture is too large.')
            payload=json.loads(request.form.get('capture_data','{}'))
            if not isinstance(payload,dict):raise ValueError('Invalid Level Heights capture.')
            bid=int(request.form.get('block_id') or 0)
            block=db.session.execute(text("SELECT id FROM protrade_project_node WHERE id=:bid AND project_id=:pid AND user_id=:uid AND node_type='block'"),dict(bid=bid,pid=project_id,uid=uid)).first()
            if not block:abort(404)
            raw=sources(db.session,project_id,uid,bid);old=registry(raw,bid)
            if payload.get('versions')!=[dict(id=row['id'],revision=row['revision']) for row in raw]:abort(409,description='Level measurements changed. Reopen Level Heights.')
            existing_levels=levels(db.session,project_id,uid,bid);lid=int(payload.get('node_id') or 0)
            if lid and not any(row['id']==lid for row in existing_levels):abort(404)
            data=deepcopy(old['data']) if old else {};capture=data.setdefault(KEY,dict(levels={}))
            prior=capture['levels'].get(str(lid),{})
            n=integer(payload.get('level_number'),'Construction level',maximum=200,minimum=1)
            if any(int(key)!=lid and row['level_number']==n for key,row in capture['levels'].items()):raise ValueError('That construction level is already associated with another saved Level.')
            name=str(payload.get('level_name','')).strip()
            if not name or len(name)>160:raise ValueError('Enter a descriptive Level Name of up to 160 characters.')
            height=number(payload.get('floor_height_mm'),'Floor-to-floor height',required=n!=1)
            slab=number(payload.get('slab_thickness_mm'),'Slab thickness',required=True)
            if Decimal(slab)<=0 or height and Decimal(height)<=Decimal(slab):raise ValueError('Height must exceed a positive slab thickness.')
            entry=dict(prior,**convention(n),level_name=name,floor_height_mm=height,slab_thickness_mm=slab)
            source_id=int(payload.get('layout_source_node_id') or 0)
            if source_id:
                if source_id==lid or not any(row['id']==source_id for row in existing_levels):raise ValueError('Choose another existing Level in this Block as the measurement source.')
                if source_id!=prior.get('layout_source_node_id'):
                    from .boq_superstructure import inheritance
                    layouts=[row for row in raw if row['node_id']==source_id and 'superstructure_capture' in row['data']]
                    if len(layouts)>1:raise ValueError('The source has multiple layouts. Review them before inheriting.')
                    seed=layouts[0]['data']['superstructure_capture'] if layouts else inheritance(db.session,project_id,uid,source_id)
                    if not seed.get('segments'):raise ValueError('Save the source footprint before inheriting it.')
                    entry['layout_snapshot']={key:deepcopy(seed.get(key,{} if key not in ('segments','columns','beams','point_sequence') else [])) for key in ('points','segments','point_sequence','distances','structural_points','structural_distances','columns','beams','footprint_alignment','slab_area_m2') if key in seed}
                entry['layout_source_node_id']=source_id
            else:
                entry.pop('layout_source_node_id',None);entry.pop('layout_snapshot',None)
            recovered=next((row for row in context(db.session,project_id,uid,bid)['rows'] if row['node_id']==lid),None)
            changed=bool(prior) and (any(prior.get(key)!=entry.get(key) for key in ('level_number','level_name','layout_source_node_id')) or any(value(prior.get(key))!=value(entry.get(key)) for key in ('floor_height_mm','slab_thickness_mm')))
            if not prior and recovered:
                for field,source in (('floor_height_mm','recovered_height'),('slab_thickness_mm','recovered_slab')):
                    observed={Decimal(row['value']) for row in recovered[source]['observations']}
                    if len(observed)>1 or observed and (not entry[field] or Decimal(entry[field]) not in observed):changed=True
            if changed and payload.get('confirmed') is not True:raise ValueError('Confirm changes to existing measurements and associations.')
            if prior.get('level_number')!=n and recovered and payload.get('association_verified') is not True:raise ValueError('Verify the saved Level identity before assigning its construction level.')
            if prior and not changed:
                db.session.rollback();return jsonify(saved=True)
            if not lid and len(existing_levels)>=200:raise ValueError('Use up to 200 Levels per Block.')
            if not lid:
                if any(row['name'].casefold()==name.casefold() for row in existing_levels):raise ValueError('An existing Level has this name. Select it instead of duplicating it.')
                lid=db.session.execute(text("""INSERT INTO protrade_project_node(project_id,user_id,parent_id,node_type,name,sort_order)
                    VALUES(:pid,:uid,:bid,'level',:name,(SELECT COALESCE(MAX(sort_order),0)+10 FROM protrade_project_node WHERE project_id=:pid)) RETURNING id"""),dict(pid=project_id,uid=uid,bid=bid,name=name)).scalar_one()
            if prior and changed:entry['history']=prior.get('history',[])+[{key:deepcopy(val) for key,val in prior.items() if key!='history'}]
            entry['node_id']=lid;capture['levels'][str(lid)]=entry
            params=dict(pid=project_id,uid=uid,bid=bid,data=json.dumps(data),sid=str(uuid.uuid4()))
            if old:
                result=db.session.execute(text("UPDATE protrade_boq_geometry SET data=CAST(:data AS jsonb),revision=revision+1,updated_at=CURRENT_TIMESTAMP WHERE id=:gid AND project_id=:pid AND user_id=:uid AND node_id=:bid AND revision=:revision"),dict(params,gid=old['id'],revision=old['revision']))
                if result.rowcount!=1:abort(409)
            else:db.session.execute(text("INSERT INTO protrade_boq_geometry(project_id,user_id,node_id,structural_id,label,data) VALUES(:pid,:uid,:bid,CAST(:sid AS uuid),'Shared Level Heights',CAST(:data AS jsonb))"),params)
            db.session.commit()
            return jsonify(saved=True)
        except (ValueError,TypeError,KeyError,json.JSONDecodeError) as exc:
            db.session.rollback();return jsonify(error=str(exc)),400
