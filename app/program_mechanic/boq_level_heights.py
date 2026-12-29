"""Shared block vertical measurements in existing geometry JSON. No financial writes."""
from copy import deepcopy
from decimal import Decimal
import json
import re
import uuid
from flask import abort, jsonify, request
from flask_login import current_user, login_required
from .boq_working_revisions import refresh as refresh_working_costs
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


def convention(n,basements=0):
    names={1:'Ground Floor',2:'First Floor',3:'Second Floor',4:'Third Floor',5:'Fourth Floor',6:'Fifth Floor',7:'Sixth Floor',8:'Seventh Floor',9:'Eighth Floor',10:'Ninth Floor'}
    if n==0:name='Plinth Level (Level 0)';kind='foundation';index=0
    elif n<=basements:name='Basement '+str(basements-n+1);kind='basement';index=basements-n+1
    else:index=n-basements;name=names.get(index,'Floor '+str(index-1));kind='storey'
    return dict(level_number=n,default_name=name,level_kind=kind,storey_index=index if kind=='storey' else 0,
        basement_index=index if kind=='basement' else 0,from_label='Foundations' if n==0 else 'Previous slab top',to_label='Lowest slab top' if n==0 and basements else 'GF slab top' if n==0 else 'Next slab top')


def physical_role(entry,capture):
    if entry.get('level_kind') in ('foundation','basement','storey'):return entry['level_kind'],entry.get('basement_index',0) if entry['level_kind']=='basement' else entry.get('storey_index',0)
    n=int(entry['level_number'])-(0 if capture.get('convention_version',1)==2 else 1)
    old_basements=capture.get('number_of_basements',0)
    return ('foundation',0) if n==0 else ('basement',old_basements-n+1) if n<=old_basements else ('storey',n-old_basements)


def node_signature(session,pid,uid,bid):
    return [dict(row) for row in session.execute(text("""SELECT id,parent_id,node_type,name,component_category,CASE WHEN node_type='block' THEN notes END AS notes FROM protrade_project_node
        WHERE project_id=:pid AND user_id=:uid AND (id=:bid OR parent_id=:bid OR parent_id IN
        (SELECT id FROM protrade_project_node WHERE project_id=:pid AND user_id=:uid AND parent_id=:bid)) ORDER BY id"""),dict(pid=pid,uid=uid,bid=bid)).mappings()]


@decimal_quantities
def verified_associations(raw,nodes,capture,basements=None):
    saved=capture.get('levels',{});mapped={};errors=[];basements=capture.get('number_of_basements',0) if basements is None else basements
    foundation_ids={row['level_id'] for row in raw if 'foundation_capture' in row['data'] and row.get('level_id') is not None}
    for node in nodes:
        if node['node_type']=='component' and node.get('component_category')=='foundation':foundation_ids.add(node['parent_id'])
    aliases={'foundation':0,'foundations':0,'foundationplinth':0,'gf':1,'groundfloor':1,'ff':2,'firstfloor':2,'1stfloor':2,'sf':3,'secondfloor':3,'2ndfloor':3,'tf':4,'thirdfloor':4,'3rdfloor':4}
    aliases.update({re.sub(r'[^a-z0-9]','',convention(n)['default_name'].casefold()):n for n in range(200)})
    level_nodes=[row for row in nodes if row['node_type']=='level']
    if any(int(key) not in {node['id'] for node in level_nodes} for key in saved):errors.append('A saved level association is unavailable. Existing records require review in Project Setup.')
    for node in level_nodes:
        prior=saved.get(str(node['id']))
        if prior and prior.get('explicitly_removed'):continue
        name=re.sub(r'[^a-z0-9]','',node['name'].casefold());descriptive=re.sub(r'^level[0-9]+','',name)
        if prior is not None and 'level_number' in prior:
            kind,index=physical_role(prior,capture)
            n=0 if kind=='foundation' else basements-index+1 if kind=='basement' else basements+index
            if kind=='basement' and n<=0:continue  # Retain unused basement nodes; never delete them.
        else:
            ground=recover(raw,node['id'],'slab_thickness_mm',foundation=True)
            height=recover(raw,node['id'],'floor_height_mm');slab=recover(raw,node['id'],'slab_thickness_mm')
            separate_gf=any(other['id']!=node['id'] and re.sub(r'[^a-z0-9]','',other['name'].casefold()) in ('gf','groundfloor') for other in level_nodes)
            groups={(record['id'],group['id']):group for record in raw if record.get('level_id')==node['id'] for group in record['data'].get('foundation_capture',{}).get('columns',[])}
            layouts=[record['data']['superstructure_capture'] for record in raw if record.get('level_id')==node['id'] and 'superstructure_capture' in record['data']]
            dimensions=[]
            for record in raw:
                capture_source=record['data'].get('foundation_capture',{});scale=factor(capture_source.get('unit'))
                if record.get('level_id')!=node['id'] or not scale:continue
                for footing in capture_source.get('columns',[]):
                    length=value(footing.get('column_length'),True);width=value(footing.get('column_width'),True)
                    dimensions.append((str(footing['reference']).casefold(),value(footing.get('count'),True),length*1000/scale if length is not None else None,width*1000/scale if width is not None else None))
            def source_column(group):
                if (group.get('source_geometry_id'),group.get('source_group_id')) in groups:return True
                signature=(str(group.get('reference','')).casefold(),value(group.get('quantity'),True),value(group.get('length_mm'),True),value(group.get('width_mm'),True))
                return all(part is not None for part in signature) and dimensions.count(signature)==1
            referenced=all(source_column(group) for layout in layouts for group in layout.get('columns',[]))
            alignments_only=all(not value(beam.get('depth_mm'),True) for layout in layouts for beam in layout.get('beams',[]))
            legacy_foundation=(name in ('lgf','lowergroundfloor') and node['id'] in foundation_ids and bool(groups) and referenced and (alignments_only or all(layout.get('network_role')=='foundation' for layout in layouts)) and separate_gf
                and bool(ground['value']) and bool(height['value']) and bool(slab['value']) and Decimal(ground['value'])!=Decimal(slab['value']))
            foundation_only=node['id'] in foundation_ids and all(child.get('component_category')=='foundation' or re.search(r'foundation|footing|pile|plinth|earthwork|excavat',child['name'],re.I) for child in nodes if child['node_type']=='component' and child['parent_id']==node['id'])
            basement=re.fullmatch(r'(?:basement|b)([1-9][0-9]*)',descriptive or name)
            if legacy_foundation or foundation_only:n=0
            elif basement:
                n=basements-int(basement.group(1))+1
                if n<=0:errors.append('Basement count does not include the existing level "'+node['name']+'".');continue
            elif name in aliases or descriptive in aliases:
                above=aliases.get(name,aliases.get(descriptive));n=0 if above==0 else basements+above
            else:errors.append('Unresolved legacy level "'+node['name']+'": saved measurements do not establish a unique construction association.');continue
        if n<0 or n in mapped:errors.append('Conflicting saved levels require review in Project Setup; their identities were preserved.');continue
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
def context(session,pid,uid,bid,basements_override=None,storeys_override=None):
    raw=sources(session,pid,uid,bid);record=registry(raw,bid);capture=(record or {}).get('data',{}).get(KEY,{})
    saved=capture.get('levels',{});nodes=node_signature(session,pid,uid,bid);basements=capture.get('number_of_basements',0) if basements_override is None else basements_override
    mapped,foundation_ids,errors=verified_associations(raw,nodes,capture,basements)
    foundation_source=next(iter(foundation_ids)) if len(foundation_ids)==1 else mapped.get(0)
    count=capture.get('number_of_storeys');inferred=max(mapped,default=0)
    if foundation_source and recover(raw,foundation_source,'floor_height_mm')['value']:inferred=max(inferred,basements+1)
    maximum=storeys_override if storeys_override is not None else count if count is not None else inferred
    rows=[]
    for n in range(maximum+1):
        lid=mapped.get(n);prior=deepcopy(saved.get(str(lid),{})) if lid else {};row=dict(prior,**convention(n,basements),node_id=lid)
        source=prior.get('measurement_source_node_id') or lid or (foundation_source if n in (0,basements+1) else None)
        def measurement(field):
            recovered=recover(raw,source,field,foundation=n==0) if source else dict(value='',observations=[],conflict=False)
            if n==basements+1 and not recovered['observations'] and foundation_source and foundation_source!=source:recovered=recover(raw,foundation_source,field)
            return recovered
        height=measurement('floor_height_mm');slab=measurement('slab_thickness_mm')
        row.update(level_name=prior.get('level_name') if capture.get('convention_version')==2 and prior.get('level_name') else row['default_name'],measurement_source_node_id=source,
            floor_height_mm='' if n==0 else prior.get('floor_height_mm') or height['value'],slab_thickness_mm=slab['value'] if n==0 and slab['value'] else prior.get('slab_thickness_mm') or slab['value'],
            clear_headroom_mm=prior.get('clear_headroom_mm',''),beam_projection_mm=prior.get('beam_projection_mm',''),recovered_height=height,recovered_slab=slab)
        if n==0 and row['level_name'] in ('Foundation & Plinth','Level 0 - Foundation & Plinth'):row['level_name']='Plinth Level (Level 0)'
        row.pop('layout_snapshot',None);row.pop('history',None)
        row['recovery_conflict']=(height['conflict'] if n else False) or slab['conflict']
        a=value(row.get('floor_height_mm'));b=value(row.get('slab_thickness_mm'))
        row['underside_mm']=format(a-b,'f') if n>0 and a is not None and b is not None and a>b else ''
        rows.append(row)
    active_ids={row['node_id'] for row in rows}
    retained=[]
    for key,entry in saved.items():
        if int(key) not in active_ids:
            kind,index=physical_role(entry,capture);retained.append(dict(node_id=int(key),level_name=entry.get('level_name',''),level_kind=kind,storey_index=index if kind=='storey' else 0,basement_index=index if kind=='basement' else 0))
    return dict(rows=rows,retained_levels=retained,number_of_storeys=count,number_of_basements=basements,common_height_mm=capture.get('common_height_mm',''),common_slab_mm=capture.get('common_slab_mm',''),
        versions=[dict(id=row['id'],revision=row['revision']) for row in raw],node_signature=nodes,revision=record['revision'] if record else 0,error=' '.join(dict.fromkeys(errors)))


def write_registry(session,pid,uid,bid,old,data):
    params=dict(pid=pid,uid=uid,bid=bid,data=json.dumps(data),sid=str(uuid.uuid4()))
    if old:
        result=session.execute(text("UPDATE protrade_boq_geometry SET data=CAST(:data AS jsonb),revision=revision+1,updated_at=CURRENT_TIMESTAMP WHERE id=:gid AND project_id=:pid AND user_id=:uid AND node_id=:bid AND revision=:revision"),dict(params,gid=old['id'],revision=old['revision']))
        if result.rowcount!=1:abort(409,description='Level Heights changed. Reopen the workspace.')
    else:session.execute(text("INSERT INTO protrade_boq_geometry(project_id,user_id,node_id,structural_id,label,data) VALUES(:pid,:uid,:bid,CAST(:sid AS uuid),'Shared Level Heights',CAST(:data AS jsonb))"),params)


def configure_storeys(session,pid,uid,bid,count,basements=0,level_names=None,append_only=False):
    count=integer(count,'Number of Storeys',minimum=1,maximum=199)
    basements=integer(basements,'Basements',minimum=0,maximum=count)
    current=context(session,pid,uid,bid,basements_override=basements,storeys_override=count)
    if current['error']:raise ValueError(current['error'])
    raw=sources(session,pid,uid,bid);old=registry(raw,bid);data=deepcopy(old['data']) if old else {};previous=data.get(KEY,{})
    mapped,foundation_ids,errors=verified_associations(raw,current['node_signature'],previous,basements)
    if append_only:
        prior_count=previous.get('number_of_storeys')
        if previous.get('convention_version')!=2 or not isinstance(prior_count,int) or count!=prior_count+1 or basements!=previous.get('number_of_basements',0):raise ValueError('Append one storey to the established Project Setup structure.')
        if any(n not in mapped for n in range(prior_count+1)) or any(n>prior_count for n in mapped) or any(str(lid) not in previous.get('levels',{}) for lid in mapped.values()):raise ValueError('Retained or unresolved levels require Project Setup review; no level was reactivated or reassociated.')
    def has_geometry(lid):
        return session.execute(text('SELECT EXISTS(SELECT 1 FROM protrade_boq_geometry WHERE project_id=:pid AND user_id=:uid AND node_id=:lid)'),dict(pid=pid,uid=uid,lid=lid)).scalar()
    if any(n>count and (has_geometry(lid) or any(node['node_type']=='component' and node['parent_id']==lid for node in current['node_signature']) or any(row.get('level_id')==lid for row in raw) or any(previous.get('levels',{}).get(str(lid),{}).get(field) for field in ('floor_height_mm','slab_thickness_mm'))) for n,lid in mapped.items()):raise ValueError('The reduced storey count excludes saved measurements or populated levels. Existing levels were preserved.')
    for key,entry in previous.get('levels',{}).items():
        if not entry.get('explicitly_removed') and int(key) not in mapped.values() and (has_geometry(int(key)) or any(node['node_type']=='component' and node['parent_id']==int(key) for node in current['node_signature']) or entry.get('floor_height_mm') or entry.get('slab_thickness_mm')):raise ValueError('Changing basements would remove a populated level association. Its records were preserved.')
    capture=deepcopy(previous);capture.update(convention_version=2,structure_version=3,number_of_storeys=count,number_of_basements=basements,levels=deepcopy(previous.get('levels',{})))
    for key,entry in capture['levels'].items():
        if append_only or entry.get('explicitly_removed'):continue
        kind,index=physical_role(entry,previous)
        entry.update(level_kind=kind,basement_index=index if kind=='basement' else 0,storey_index=index if kind=='storey' else 0,inactive_structure=not any(lid==int(key) and n<=count for n,lid in mapped.items()))
    if previous and previous.get('convention_version')!=2:capture.setdefault('convention_history',[]).append(deepcopy(previous))
    projected={row['level_number']:row for row in current['rows']}
    generated={}
    for n in range(max(count,max(mapped,default=0))+1):
        lid=mapped.get(n)
        if n>count and not lid:continue
        if append_only and lid:
            generated[n]=deepcopy(previous['levels'][str(lid)]);continue
        if not lid:
            name=convention(n,basements)['default_name']
            lid=session.execute(text("""INSERT INTO protrade_project_node(project_id,user_id,parent_id,node_type,name,sort_order)
                VALUES(:pid,:uid,:bid,'level',:name,(SELECT COALESCE(MAX(sort_order),0)+10 FROM protrade_project_node WHERE project_id=:pid)) RETURNING id"""),dict(pid=pid,uid=uid,bid=bid,name=name)).scalar_one()
        prior=deepcopy(previous.get('levels',{}).get(str(lid),{}));projection=projected.get(n,{})
        entry=dict(prior,**convention(n,basements),node_id=lid,inactive_structure=n>count,level_name=projection.get('level_name') or prior.get('level_name') or convention(n,basements)['default_name'],
            floor_height_mm='' if n==0 else projection.get('floor_height_mm') or prior.get('floor_height_mm') or previous.get('common_height_mm',''),
            slab_thickness_mm=projection.get('slab_thickness_mm') or prior.get('slab_thickness_mm') or (previous.get('common_slab_mm','') if n else ''),
            measurement_source_node_id=projection.get('measurement_source_node_id') or prior.get('measurement_source_node_id'))
        if not prior.get('layout_snapshot') and n>0:
            source=generated.get(n-1,{})
            source_id=source.get('node_id')
            if source_id:
                layouts=[row['data']['superstructure_capture'] for row in raw if row['node_id']==source_id and 'superstructure_capture' in row['data']]
                if len(layouts)>1:raise ValueError('The source Level has multiple structural layouts. Review it before generating storeys.')
                from .boq_superstructure import inheritance
                seed=layouts[0] if layouts else source.get('layout_snapshot') or inheritance(session,pid,uid,source_id)
                if seed.get('segments'):
                    entry['layout_source_node_id']=source_id;entry['layout_snapshot']={key:deepcopy(seed[key]) for key in ('points','segments','point_sequence','distances','structural_points','structural_distances','columns','beams','footprint_alignment','slab_area_m2') if key in seed}
        names=level_names or {}
        supplied_name=names.get(str(lid)) or names.get('level:'+str(n))
        if supplied_name is not None:
            supplied_name=str(supplied_name).strip()
            if not supplied_name or len(supplied_name)>160:raise ValueError('Enter a level name of up to 160 characters.')
            entry['level_name']=supplied_name
        capture['levels'][str(lid)]=entry;generated[n]=entry
    active_names=[' '.join(row['level_name'].split()).casefold() for row in capture['levels'].values() if not row.get('inactive_structure')]
    if len(active_names)!=len(set(active_names)):raise ValueError('Level names must be unique within a Block.')
    def structure_snapshot(register):
        return dict(number_of_storeys=register.get('number_of_storeys'),number_of_basements=register.get('number_of_basements',0),levels={key:{field:entry.get(field) for field in ('level_number','level_name','level_kind','storey_index','basement_index','inactive_structure')} for key,entry in register.get('levels',{}).items()})
    if previous and structure_snapshot(previous)!=structure_snapshot(capture):capture.setdefault('structure_history',[]).append(structure_snapshot(previous))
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
    if beam is None and value(row.get('beam_projection_mm')) is not None and slab is not None:beam=slab+value(row['beam_projection_mm'])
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
    if vertical and vertical['level_number']==0:return {}
    if not vertical:
        if capture.get('network_role')!='floor':return {}
        vertical=dict(floor_height_mm=capture.get('floor_height_mm'),slab_thickness_mm=capture.get('slab_thickness_mm'))
    floor=value(vertical.get('floor_height_mm'));slab=value(capture.get('slab_thickness_mm')) if capture.get('slab_thickness_override') else value(vertical.get('slab_thickness_mm'))
    result={}
    for group in capture.get('columns',[]):
        heights={}
        for ref in group.get('positions',[]):
            connected=[beam for beam in capture.get('beams',[]) if any(ref in (pair['a'],pair['b']) for pair in beam.get('pairs',[dict(a=beam.get('a'),b=beam.get('b'))]))]
            from .boq_superstructure import edge
            depths=[value(beam.get('pair_dimensions',{}).get(edge(pair['a'],pair['b']),{}).get('depth_mm',beam.get('depth_mm')),True) for beam in connected for pair in beam.get('pairs',[dict(a=beam.get('a'),b=beam.get('b'))]) if ref in (pair['a'],pair['b']) and beam.get('pair_dimensions',{}).get(edge(pair['a'],pair['b']),{}).get('work_status',beam.get('work_status','new'))!='removed']
            obstruction=max([slab+(value(vertical.get('beam_projection_mm')) or Decimal(0))]+depths) if slab is not None and all(depth is not None for depth in depths) else None
            height=floor-obstruction if floor is not None and obstruction is not None else None
            member=group.get('member_dimensions',{}).get(ref,{})
            override=value(group.get('height_override_mm') if member.get('height_mode')=='level' else member.get('height_mm',group.get('height_override_mm')))
            heights[ref]=format(override if override is not None else height,'f') if override is not None or height is not None and height>=0 else ''
        result[group['id']]=heights
    return result


def structure_names(session,pid,uid):
    if not schema_ready(session):return {}
    names={}
    for row in session.execute(text("SELECT g.node_id,g.data FROM protrade_boq_geometry g JOIN protrade_project_node b ON b.id=g.node_id AND b.project_id=g.project_id AND b.user_id=g.user_id WHERE g.project_id=:pid AND g.user_id=:uid AND b.node_type='block' AND g.data ? 'level_heights'"),dict(pid=pid,uid=uid)).mappings():
        capture=row['data'][KEY]
        if capture.get('number_of_storeys') is None:continue
        for key,entry in capture.get('levels',{}).items():
            names[int(key)]=dict(name=('Plinth Level (Level 0)' if entry['level_number']==0 and entry.get('level_name') in ('Foundation & Plinth','Level 0 - Foundation & Plinth') else entry.get('level_name')) or convention(entry['level_number'],capture.get('number_of_basements',0))['default_name'],
                construction_level=entry['level_number'],inactive_structure=entry.get('inactive_structure',False) or entry['level_number']>capture['number_of_storeys'],block_id=row['node_id'])
    return names


def apply_structure(session,pid,uid,nodes):
    names=structure_names(session,pid,uid)
    for node in nodes:
        entry=names.get(node['id'])
        if entry and node['node_type']=='level' and node['parent_id']==entry['block_id']:
            node['saved_name']=node['name'];node.update(name=entry['name'],construction_level=entry['construction_level'],inactive_structure=entry['inactive_structure'])


def setup_context(session,pid,uid,blocks):
    if not schema_ready(session):return dict(block_storeys=[])
    result=[]
    for block in blocks:
        row=context(session,pid,uid,block['id']);result.append(dict(id=block['id'],name=block.get('saved_name',block['name']),description=block.get('notes') or '',**row))
    return dict(block_storeys=result)


def guard_active_level(session,pid,uid,lid):
    entry=structure_names(session,pid,uid).get(lid)
    if entry and entry['inactive_structure']:abort(409,description='This Level is outside the current building structure. Review it in Project Setup.')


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

    def read_payload(pid,uid,bid,check_associations=True):
        block=db.session.execute(text("SELECT id FROM protrade_project_node WHERE id=:bid AND project_id=:pid AND user_id=:uid AND node_type='block'"),dict(bid=bid,pid=pid,uid=uid)).first()
        if not block:abort(404)
        if len(request.form.get('capture_data','').encode())>100000:raise ValueError('Capture is too large.')
        payload=json.loads(request.form.get('capture_data','{}'))
        if not isinstance(payload,dict):raise ValueError('Invalid level capture.')
        current=context(db.session,pid,uid,bid)
        if payload.get('versions')!=current['versions'] or payload.get('node_signature')!=current['node_signature']:abort(409,description='Project levels or measurements changed. Reopen the workspace.')
        if check_associations and current['error']:raise ValueError(current['error'])
        return payload,current

    @bp.route('/mechanic/project-boq/<int:project_id>/blocks/<int:block_id>/storeys',methods=['POST'],endpoint='project_boq_storeys_save')
    @login_required
    def storeys(project_id,block_id):
        owned_project(project_id)
        return jsonify(error='Use the Block Register in Project Setup. Reload Project Setup to retrieve the current structure.'),409

    @bp.route('/mechanic/project-boq/<int:project_id>/building/block/save',methods=['POST'],endpoint='project_boq_block_save')
    @login_required
    def block_save(project_id):
        uid=owned_project(project_id)
        try:
            bid=int(request.form.get('block_id') or 0)
            if bid:payload,current=read_payload(project_id,uid,bid,check_associations=False)
            else:
                if len(request.form.get('capture_data','').encode())>100000:raise ValueError('Block capture is too large.')
                payload=json.loads(request.form.get('capture_data','{}'));current=None
                if not isinstance(payload,dict):raise ValueError('Invalid Block capture.')
            name=str(payload.get('name','')).strip();description=str(payload.get('description',''))
            if not name or len(name)>160:raise ValueError('Enter a Block name of up to 160 characters.')
            duplicate=db.session.execute(text("SELECT id FROM protrade_project_node WHERE project_id=:pid AND user_id=:uid AND node_type='block' AND lower(regexp_replace(trim(name),'[[:space:]]+',' ','g'))=lower(:normalized_name) AND id<>:bid"),dict(pid=project_id,uid=uid,normalized_name=' '.join(name.split()),bid=bid)).first()
            if duplicate:raise ValueError('This Block already exists. Use Edit.')
            count=integer(payload.get('number_of_storeys'),'Storeys',minimum=1,maximum=199);basements=integer(payload.get('number_of_basements'),'Basements',minimum=0,maximum=count)
            names=payload.get('level_names',{})
            if not isinstance(names,dict):raise ValueError('Invalid level names.')
            if bid:
                original=db.session.execute(text('SELECT name,notes FROM protrade_project_node WHERE id=:bid AND project_id=:pid AND user_id=:uid'),dict(bid=bid,pid=project_id,uid=uid)).mappings().one()
                changed=original['name']!=name or (original['notes'] or '')!=description or current['number_of_storeys'] is not None and current['number_of_storeys']!=count or current['number_of_basements']!=basements
                changed=changed or any(str(row['node_id']) in names and names[str(row['node_id'])]!=row['level_name'] for row in current['rows']+current['retained_levels'])
                if changed and payload.get('confirmed') is not True:raise ValueError('Confirm changes to the existing Block structure.')
            else:
                bid=db.session.execute(text("INSERT INTO protrade_project_node(project_id,user_id,parent_id,node_type,name,notes,sort_order) VALUES(:pid,:uid,NULL,'block',:name,:notes,(SELECT COALESCE(MAX(sort_order),0)+10 FROM protrade_project_node WHERE project_id=:pid)) RETURNING id"),dict(pid=project_id,uid=uid,name=name,notes=description or None)).scalar_one()
            configure_storeys(db.session,project_id,uid,bid,count,basements,names)
            db.session.execute(text("UPDATE protrade_project_node SET name=:name,notes=:notes,updated_at=CURRENT_TIMESTAMP WHERE id=:bid AND project_id=:pid AND user_id=:uid AND (name IS DISTINCT FROM :name OR notes IS DISTINCT FROM :notes)"),dict(pid=project_id,uid=uid,bid=bid,name=name,notes=description or None))
            refresh_working_costs(db.session,project_id,uid);db.session.commit();return jsonify(saved=True)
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
            if payload.get('clear_headroom_mm') not in ('',None):
                head=number(payload.get('clear_headroom_mm'),'Clear headroom',required=True)
                projection=number(payload.get('beam_projection_mm'),'Beam projection',required=True)
                thickness=number(payload.get('slab_thickness_mm'),'Slab thickness',required=True)
                if Decimal(head)<=0 or Decimal(thickness)<=0:raise ValueError('Headroom and slab thickness must be positive.')
                payload['floor_height_mm']=str(Decimal(head)+Decimal(projection)+Decimal(thickness))
            elif payload.get('beam_projection_mm') not in ('',None):raise ValueError('Enter clear headroom before setting beam projection.')
            if payload.get('mode')=='common':
                height=number(payload.get('floor_height_mm'),'Common height to slab top');slab=number(payload.get('slab_thickness_mm'),'Common slab thickness')
                if not height and not slab:raise ValueError('Enter at least one common value.')
                if height and Decimal(height)<=0 or slab and Decimal(slab)<=0:raise ValueError('Common measurements must be positive.')
                for projected in current['rows']:
                    if projected['level_number']==0:continue
                    entry=capture['levels'][str(projected['node_id'])];before=deepcopy(entry)
                    if height and not entry.get('height_override'):entry['floor_height_mm']=height
                    if slab and not entry.get('slab_override'):entry['slab_thickness_mm']=slab
                    if not entry.get('height_override') and all(value(entry.get(field)) is not None for field in ('clear_headroom_mm','beam_projection_mm','slab_thickness_mm')) and payload.get('clear_headroom_mm') in ('',None):
                        entry['floor_height_mm']=str(sum((value(entry[field]) for field in ('clear_headroom_mm','beam_projection_mm','slab_thickness_mm')),Decimal(0)))
                    if value(entry.get('floor_height_mm')) is not None and value(entry.get('slab_thickness_mm')) is not None and Decimal(entry['floor_height_mm'])<=Decimal(entry['slab_thickness_mm']):raise ValueError('Height to slab top must exceed slab thickness for every storey.')
                    if payload.get('clear_headroom_mm') not in ('',None) and not entry.get('height_override'):
                        entry.update(clear_headroom_mm=head,beam_projection_mm=projection)
                    if fields(before)!=fields(entry) or before.get('clear_headroom_mm')!=entry.get('clear_headroom_mm') or before.get('beam_projection_mm')!=entry.get('beam_projection_mm'):
                        changes.append((before,entry))
                if height:capture['common_height_mm']=height
                if slab:capture['common_slab_mm']=slab
            else:
                lid=int(payload.get('node_id') or 0);projected=next((row for row in current['rows'] if row['node_id']==lid),None)
                if not projected:abort(404)
                entry=capture['levels'][str(lid)];before=deepcopy(entry)
                if payload.get('level_name') not in (None,entry['level_name']):raise ValueError('Edit level names in Project Setup.')
                if entry['level_number']>0:
                    height=number(payload.get('floor_height_mm'),'Height to slab top',required=True);slab=number(payload.get('slab_thickness_mm'),'Slab thickness',required=True)
                    if Decimal(slab)<=0 or Decimal(height)<=Decimal(slab):raise ValueError('Height to slab top must exceed a positive slab thickness.')
                    entry.update(floor_height_mm=height,slab_thickness_mm=slab,height_override=value(height)!=value(capture.get('common_height_mm')),slab_override=value(slab)!=value(capture.get('common_slab_mm')))
                if payload.get('clear_headroom_mm') not in ('',None):entry.update(clear_headroom_mm=head,beam_projection_mm=projection)
                if fields(before)!=fields(entry) or before.get('clear_headroom_mm')!=entry.get('clear_headroom_mm') or before.get('beam_projection_mm')!=entry.get('beam_projection_mm'):changes.append((before,entry))
            changed_saved=any((a.get('level_name') and a.get('level_name')!=b.get('level_name')) or any(value(a.get(field)) is not None and value(a.get(field))!=value(b.get(field)) for field in ('floor_height_mm','slab_thickness_mm','clear_headroom_mm','beam_projection_mm')) for a,b in changes)
            if changed_saved and payload.get('confirmed') is not True:raise ValueError('Confirm changes to existing measurements.')
            for before,entry in changes:entry.setdefault('history',[]).append({key:val for key,val in before.items() if key!='history'})
            if data==old['data']:db.session.rollback();return jsonify(saved=True)
            write_registry(db.session,project_id,uid,bid,old,data);refresh_working_costs(db.session,project_id,uid);db.session.commit();return jsonify(saved=True)
        except (ValueError,TypeError,KeyError,json.JSONDecodeError) as exc:
            db.session.rollback();return jsonify(error=str(exc)),400
