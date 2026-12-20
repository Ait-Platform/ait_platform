"""Non-merging block index over permanent level-specific structural identities."""
from copy import deepcopy
import uuid
from flask import abort,request,jsonify,render_template,url_for,flash,has_request_context
from flask_login import current_user,login_required
from sqlalchemy import text
from app.extensions import db
from .boq_measurement_engine import STRUCTURAL_PROFILES,STRUCTURAL_EXTRA_FIELDS,number
from .boq_level_heights import sources,registry,write_registry,applicable

KEY='master_structural_register'

def stored(session,pid,uid,bid):
    record=registry(sources(session,pid,uid,bid),bid)
    return record,deepcopy((record or {}).get('data',{}).get(KEY,{'items':[]}))

def apply(session,state,uid,block,level,kind,editor):
    record,index=stored(session,state['project']['id'],uid,block['id']);rows=editor['rows'];by_key={r['key']:r for r in rows};active=[]
    for item in index['items']:
        if item['kind']!=kind:continue
        lid=str(level['id']);member=item.get('members',{}).get(lid);enabled=item.get('levels',{}).get(lid, bool(member))
        if member:
            row=by_key.get(member)
            if row is None:raise ValueError('Master '+item['reference']+': saved Level association is unavailable. Review the Master Register.')
            if not enabled:rows=[r for r in rows if r['key']!=member];continue
            row.update(deepcopy(item.get('overrides',{}).get(lid,{})));row['master_id']=item['id']
            row['reference']=item.get('member_references',{}).get(lid,row['reference'])
            if kind=='strip':row['footing_intersections']=deepcopy(item.get('footing_intersections',{}).get(lid,[]))
        elif enabled:
            row=dict(editor['defaults'],**deepcopy(item.get('base',{})));row.update(deepcopy(item.get('overrides',{}).get(lid,{})))
            row.update(key='master:'+item['id'],source='master',master_id=item['id'],reference=item.get('member_references',{}).get(lid,item['reference']))
            row['schedule_quantity']=item.get('overrides',{}).get(lid,{}).get('schedule_quantity',item.get('base',{}).get('schedule_quantity','1')) if kind=='footings' else '1'
            vertical=applicable(session,state['project']['id'],uid,level['id']) or {}
            if kind in ('columns','foundation_columns') and 'height_mm' not in item.get('overrides',{}).get(lid,{}):row.update(height_mm=vertical.get('column_height_mm',''),height_mode='level')
            if kind=='beams':row['slab_thickness_mm']=vertical.get('slab_thickness_mm','')
            if kind in ('ground_slab','suspended_slab') and row.get('thickness_mm') in ('',None):row['thickness_mm']=vertical.get('slab_thickness_mm','')
            if kind=='strip':row['footing_intersections']=deepcopy(item.get('footing_intersections',{}).get(lid,[]))
            rows.append(row)
        if enabled and item.get('level_structures',{}).get(lid):row['staircase']=deepcopy(item['level_structures'][lid])
        if enabled and item.get('connections',{}).get(lid):
            connection=item['connections'][lid];row.update(connection)
            row['pair']='|'.join(sorted((connection['a'],connection['b']))) if connection.get('a') and connection.get('b') else ''
        active.append(item['id'])
    editor['rows']=rows;editor['master_ids']=active
    editor['master_url']=url_for('mechanic_bp.project_boq_master_register',project_id=state['project']['id'],block_id=block['id'],kind=kind,level_id=level['id']) if has_request_context() else None
    if kind=='beams':
        editor['column_aliases']=column_aliases(session,state,uid,block,level,index)
        for ref in editor['column_aliases']:
            if not ref.startswith('@column:') and ref not in editor['columns']:editor['columns'].append(ref)
        for item in index['items']:
            if item['kind'] in ('columns','foundation_columns') and item.get('levels',{}).get(str(level['id']),bool(item.get('members',{}).get(str(level['id'])))):
                if item['reference'] not in editor['columns']:editor['columns'].append(item['reference'])
    return editor

def inventory(session,state,uid,block,kind):
    from .boq_structural_schedules import model
    result=[];geometry={r['id']:dict(r) for r in session.execute(text('SELECT id,structural_id,inherits_id FROM protrade_boq_geometry WHERE project_id=:pid AND user_id=:uid'),dict(pid=state['project']['id'],uid=uid)).mappings()}
    for level in block['levels']:
        editor=model(session,state,uid,block,level,kind,include_master=False)
        state.setdefault('_master_known_lengths',{})[str(level['id'])]=editor.get('known_lengths',{})
        state.setdefault('_master_level_defaults',{})[str(level['id'])]=editor.get('defaults',{})
        for row in editor['rows']:
            # No generated perimeter placeholders are promoted into persistent identities.
            if row.get('source') not in ('foundation','layout','beam','layout_slab','section'):continue
            identity=None;g=geometry.get(row.get('geometry_id'))
            if row.get('section_id') and g:
                chain=g;visited=set()
                while chain.get('inherits_id') and chain['id'] not in visited:
                    visited.add(chain['id']);parent=geometry.get(chain['inherits_id'])
                    if not parent or str(parent['structural_id'])!=str(chain['structural_id']):break
                    chain=parent
                identity='section:'+str(chain['id'])+':'+row['section_id']+':'+str(row.get('member','0'))
            # No reference/dimension based inference for independent snapshots or copies.
            result.append(dict(row,level_id=level['id'],level_name=level['name'],verified_identity=identity))
    return result

def column_aliases(session,state,uid,block,level,index=None):
    """Display aliases resolve to stable source references; source IDs never change."""
    from .boq_structural_schedules import model
    kind='foundation_columns' if level.get('construction_level')==0 else 'columns'
    raw=model(session,state,uid,block,level,kind,include_master=False)['rows'];lookup={row['key']:row for row in raw};aliases={row['reference']:row['reference'] for row in raw}
    if index is None:_,index=stored(session,state['project']['id'],uid,block['id'])
    lid=str(level['id'])
    for item in index['items']:
        if item['kind']!=kind:continue
        member=item.get('members',{}).get(lid)
        if not item.get('levels',{}).get(lid,bool(member)):continue
        canonical=lookup.get(member,{}).get('reference') or '@column:'+item['id']
        display=item.get('member_references',{}).get(lid,lookup.get(member,{}).get('reference',item['reference']))
        if display in aliases and aliases[display]!=canonical:raise ValueError('Column reference '+display+' conflicts with a different saved column.')
        aliases[display]=canonical;aliases[canonical]=canonical
        historical=item.get('canonical_reference')
        if historical and historical not in aliases:aliases[historical]=canonical
    return aliases


def validate_direct(session,state,uid,block,kind,index,rows,levels):
    by_key={(str(row['level_id']),row['key']):row for row in rows}
    for lev,level in levels.items():
        references={};pairs={};owners={item.get('members',{}).get(lev):item for item in index['items'] if item['kind']==kind and item.get('members',{}).get(lev)}
        effective=[]
        for row in rows:
            if str(row['level_id'])!=lev:continue
            owner=owners.get(row['key'])
            if owner and not owner.get('levels',{}).get(lev,True):continue
            effective.append((owner,row,row['key']))
        for item in index['items']:
            if item['kind']==kind and item.get('levels',{}).get(lev) and not item.get('members',{}).get(lev):effective.append((item,item.get('base',{}),'master:'+item['id']))
        aliases=column_aliases(session,state,uid,block,level,index) if kind=='beams' else {}
        for owner,row,key in effective:
            reference=owner.get('member_references',{}).get(lev,row.get('reference',owner['reference'])) if owner else row['reference']
            if not isinstance(reference,str) or not reference.strip():raise ValueError(level['name']+': enter the missing element reference in the register.')
            ref=reference.casefold()
            if ref in references and references[ref]!=key:raise ValueError(level['name']+': reference '+reference+' belongs to more than one independent element. Use distinct references.')
            references[ref]=key
            if kind in ('columns','foundation_columns') and owner:
                own=by_key.get((lev,owner.get('members',{}).get(lev)),{}).get('reference',owner.get('canonical_reference',reference))
                if any(raw['reference'].casefold()==ref and raw['key']!=key and str(raw['level_id'])==lev for raw in rows):raise ValueError(reference+': this name is already a saved source reference.')
                if owner.get('canonical_reference') and reference!=own and any(other['id']!=owner['id'] and other['kind']==kind and other.get('canonical_reference')==reference for other in index['items']):raise ValueError(reference+': this name is reserved by another column identity.')
            if kind!='beams':continue
            connection=owner.get('connections',{}).get(lev) if owner else None
            source=connection or row;a=source.get('a','');b=source.get('b','')
            if not a and not b and row.get('pair') and '|' in row['pair']:a,b=row['pair'].split('|')
            if not a and not b:continue  # Measured beam with no column association.
            if a not in aliases or b not in aliases:raise ValueError(level['name']+': beam '+reference+' has an unavailable column association.')
            a,b=aliases[a],aliases[b]
            if a==b:raise ValueError(reference+': select two different column identities.')
            pair='|'.join(sorted((a,b)))
            if pair in pairs and pairs[pair]!=key:raise ValueError(level['name']+': beam connection '+pair+' is duplicated, including its reverse.')
            pairs[pair]=key
            if owner and connection:owner['connections'][lev]=dict(a=a,b=b,pair=pair)


def register_routes(bp):
    @bp.route('/mechanic/project-boq/<int:project_id>/master-register',methods=['GET','POST'],endpoint='project_boq_master_register')
    @login_required
    def workspace(project_id):
        from .project_boq import compute_project_state
        uid=int(current_user.id)
        if not db.session.execute(text('SELECT p.id FROM protrade_project_boq p JOIN mech_shops s ON s.id=p.shop_id AND s.user_id=p.user_id WHERE p.id=:pid AND p.user_id=:uid'),dict(pid=project_id,uid=uid)).scalar():abort(404)
        if request.method=='POST':db.session.execute(text('SELECT id FROM protrade_project_boq WHERE id=:pid AND user_id=:uid FOR UPDATE'),dict(pid=project_id,uid=uid)).one()
        state=compute_project_state(project_id,uid,session=db.session,include_output_support=False)
        bid=request.args.get('block_id',type=int);kind=request.args.get('kind','columns');lid=request.args.get('level_id',type=int)
        block=next((b for b in state['blocks'] if b['id']==bid),None)
        if not block or kind not in STRUCTURAL_PROFILES:abort(404)
        levels={str(l['id']):l for l in block['levels']};lid=lid if str(lid) in levels else next(iter(block['levels']),{}).get('id')
        old,index=stored(db.session,project_id,uid,bid);rows=inventory(db.session,state,uid,block,kind);by_key={(str(r['level_id']),r['key']):r for r in rows}
        versions={str(r['id']):r['revision'] for r in db.session.execute(text("SELECT id,revision FROM protrade_boq_geometry WHERE project_id=:pid AND user_id=:uid AND NOT(data ? 'basic_cost')"),dict(pid=project_id,uid=uid)).mappings()}
        if request.method=='POST':
            try:
                if request.content_length and request.content_length>200000:raise ValueError('Master capture is too large.')
                payload=request.get_json();
                if not isinstance(payload,dict) or payload.get('versions')!=versions:raise ValueError('Measurements changed. Reload the Master Register; entered values are retained.')
                if not old:raise ValueError('Establish the Block Register in Project Setup first.')
                def stage(payload):
                    mid=payload.get('id');previous=next((i for i in index['items'] if i['id']==mid),None)
                    if mid and (not previous or previous['kind']!=kind):raise ValueError('Master association is unavailable.')
                    item=deepcopy(previous) if previous else dict(id=str(uuid.uuid4()),kind=kind,members={},levels={},overrides={},base={})
                    requested=payload.get('levels',{});members=payload.get('members',{});overrides=payload.get('overrides',{})
                    if not all(isinstance(v,dict) for v in (requested,members,overrides)):raise ValueError('Invalid registered-level data.')
                    def preserve_inactive(values,field):
                        prior=(previous or {}).get(field,{})
                        if any(lev not in prior or value!=prior[lev] for lev,value in values.items() if lev not in levels):raise ValueError('Change selections only for active registered levels; older associations are retained.')
                    preserve_inactive(requested,'levels');preserve_inactive(members,'members');preserve_inactive(overrides,'overrides')
                    assigned={(lev,key) for other in index['items'] if other['id']!=item['id'] and other['kind']==kind for lev,key in other.get('members',{}).items()}
                    for lev,key in members.items():
                        if lev not in levels or not key:continue
                        if (lev,key) not in by_key or (lev,key) in assigned:raise ValueError('A selected occurrence is unavailable or already associated.')
                        if item.get('members',{}).get(lev) not in (None,key):raise ValueError('Keep existing member identities. Create a separate master for a different occurrence.')
                        item['members'][lev]=key
                    # Omitted existing members/levels are preserved; N is an applicability mask only.
                    for lev,value in requested.items():
                        if not isinstance(value,bool):raise ValueError('Use Y or N for level applicability.')
                        item['levels'][lev]=value
                    unlink=payload.get('unlink',[])
                    if not isinstance(unlink,list) or set(unlink)-set(levels):raise ValueError('Select a registered level to unlink.')
                    for lev in unlink:
                        item['members'].pop(lev,None);item['levels'][lev]=False
                    ref=str(payload.get('reference') or item.get('reference') or '').strip()
                    if not ref:
                        used={r['reference'] for r in rows}|{i['reference'] for i in index['items']};prefix=STRUCTURAL_PROFILES[kind]['prefix'];n=1
                        while prefix+str(n) in used:n+=1
                        ref=prefix+str(n)
                    if len(ref)>80:raise ValueError('Reference must be at most 80 characters.')
                    item.setdefault('canonical_reference',previous.get('canonical_reference',previous['reference']) if previous else ref)
                    item['reference']=ref
                    structures=payload.get('level_structures',{})
                    if not isinstance(structures,dict):raise ValueError('Invalid stair level data.')
                    preserve_inactive(structures,'level_structures')
                    for lev,structure in structures.items():
                        if lev not in levels:continue
                        if kind!='stairs':raise ValueError('Stair arrangement belongs to a different constituent.')
                        from .boq_staircase_quantities import normalise
                        item.setdefault('level_structures',{})[lev]=normalise(structure)
                    connections=payload.get('connections',{})
                    if not isinstance(connections,dict):raise ValueError('Invalid beam level data.')
                    preserve_inactive(connections,'connections')
                    for lev,connection in connections.items():
                        if lev not in levels:continue
                        if kind!='beams' or not isinstance(connection,dict) or set(connection)-{'a','b','pair'} or any(not isinstance(value,str) or len(value)>(200 if key=='pair' else 80) for key,value in connection.items()):raise ValueError('Invalid beam column connection.')
                        item.setdefault('connections',{})[lev]=dict(a=connection.get('a','').strip(),b=connection.get('b','').strip())
                    aliases=payload.get('member_references',{})
                    if not isinstance(aliases,dict) or any(not isinstance(value,str) or not value.strip() or len(value)>80 for lev,value in aliases.items() if lev in levels):raise ValueError('Use non-empty level references of at most 80 characters.')
                    preserve_inactive(aliases,'member_references')
                    item.setdefault('member_references',{}).update({lev:value.strip() for lev,value in aliases.items()})
                    if payload.get('retired') is True:item['retired']=True;item['levels']={lev:False for lev in set(item['levels'])|set(levels)}
                    allowed=set(STRUCTURAL_PROFILES[kind]['fields'])|set(STRUCTURAL_EXTRA_FIELDS)
                    base=payload.get('base',{})
                    if not isinstance(base,dict):raise ValueError('Invalid shared dimensions.')
                    for field,value in base.items():
                        if field in allowed:item['base'][field]=str(number(value)) if number(value) is not None else ''
                        elif field=='staircase' and isinstance(value,dict):item['base'][field]=deepcopy(value)
                        elif field in ('a','b','pair','beam_depth_basis','formwork_mode','shape','work_status','operation','deduction_reference'):item['base'][field]=str(value)
                    for lev,values in overrides.items():
                        if lev not in levels:continue
                        if not isinstance(values,dict) or set(values)-allowed:raise ValueError('Use dimension overrides for registered levels.')
                        item['overrides'][lev]={key:str(number(val)) if number(val) is not None else '' for key,val in values.items() if not (kind in ('columns','foundation_columns') and key=='height_mm' and number(val) is None)}
                    if item['base'].get('staircase'):
                        from .boq_staircase_quantities import normalise
                        item['base']['staircase']=normalise(item['base']['staircase'])
                    if not item['members']:
                        item['base'].setdefault('work_status','new');item['base'].setdefault('operation','add');item['base'].setdefault('formwork_mode',STRUCTURAL_PROFILES[kind]['form'])
                    if item['base'].get('work_status','new') not in ('new','existing','retained','alteration','altered','demolition','removed'):raise ValueError('Invalid construction classification.')
                    if item['base'].get('beam_depth_basis','') not in ('','net','overall_no_slab','overall_with_slab'):raise ValueError('Invalid beam depth basis.')
                    active=[lev for lev,v in item['levels'].items() if v and lev in levels]
                    if not active and not previous and not item['members']:raise ValueError('Select at least one applicable level.')
                    for lev in active:
                        member=item['members'].get(lev);existing=by_key.get((lev,member))
                        if not existing:
                            if any(r['reference'].casefold()==ref.casefold() for r in rows if str(r['level_id'])==lev):raise ValueError('Reference already exists on this level. Associate its saved occurrence instead.')
                            if any(i['id']!=item['id'] and i['kind']==kind and i['reference'].casefold()==ref.casefold() and i.get('levels',{}).get(lev) for i in index['items']):raise ValueError('Reference already assigned to this level.')
                        dimensions=dict(existing or item['base'],**item['overrides'].get(lev,{}));dimensions['reference']=ref
                        if kind in ('columns','foundation_columns') and 'height_mm' not in item['overrides'].get(lev,{}):dimensions['height_mm']=(applicable(db.session,project_id,uid,int(lev)) or {}).get('column_height_mm','')
                        if kind=='beams' and not payload.get('direct_register'):
                            dimensions['slab_thickness_mm']=(applicable(db.session,project_id,uid,int(lev)) or {}).get('slab_thickness_mm','')
                            a,b=dimensions.get('a'),dimensions.get('b');pair='|'.join(sorted((a,b))) if a and b else dimensions.get('pair')
                            if a or b:
                                if not a or not b or a==b:raise ValueError('Select two different registered columns.')
                                from .boq_structural_schedules import model
                                col=model(db.session,state,uid,block,levels[lev],'columns')
                                if a not in {r['reference'] for r in col['rows']} or b not in {r['reference'] for r in col['rows']}:raise ValueError('Beam columns must exist on every selected level.')
                            if pair:
                                if any(r.get('pair')==pair and r['key']!=member and str(r['level_id'])==lev and r.get('work_status')!='removed' for r in rows):raise ValueError('Beam connection already exists on this level, including its reverse.')
                                for other in index['items']:
                                    otherpair=other.get('base',{}).get('pair') or '|'.join(sorted((other.get('base',{}).get('a',''),other.get('base',{}).get('b',''))))
                                    if other['id']!=item['id'] and other['kind']=='beams' and other.get('levels',{}).get(lev) and pair==otherpair:raise ValueError('Beam connection is already assigned to this level.')
                    if 'footing_intersections' not in payload and previous and {key:value for key,value in item.items() if key!='association_history'}=={key:value for key,value in previous.items() if key!='association_history'}:
                        return False
                    if kind=='strip' and 'footing_intersections' in payload:
                        from .boq_strip_intersections import normalise,validate
                        intersections=payload['footing_intersections']
                        if not isinstance(intersections,dict) or set(intersections)-set(levels):raise ValueError('Select a registered level for footing intersections.')
                        item.setdefault('footing_intersections',{})
                        for lev,entries in intersections.items():
                            if not item['levels'].get(lev,bool(item['members'].get(lev))):raise ValueError('The strip must be applicable to this level before associating footings.')
                            entries=normalise(entries)
                            legacy={}
                            if payload.get('simple_footings') is True:
                                from .boq_strip_intersections import legacy_refs
                                legacy=legacy_refs(db.session,project_id,uid,int(lev),[row for row in rows if str(row['level_id'])==lev])
                            strip_source=dict(by_key.get((lev,item['members'].get(lev)),item.get('base',{})),**item.get('overrides',{}).get(lev,{}))
                            for entry in entries:
                                entry['strip_signature']={key:str(strip_source.get(key,'')) for key in ('width_mm','thickness_mm','depth_start_mm','depth_end_mm','source_revision')}
                                if payload.get('simple_footings') is True and entry.get('preliminary_estimate'):
                                    conflicts=[other for other in index['items'] if other['id']!=item['id'] and other['kind']=='strip' and other.get('levels',{}).get(lev,bool(other.get('members',{}).get(lev))) and any(row.get('confirmed') and row.get('junction_reference','').casefold()==entry['junction_reference'].casefold() for row in other.get('footing_intersections',{}).get(lev,[]))]
                                    ref=entry['junction_reference'].casefold();owner=item['members'].get(lev,'master:'+item['id'])
                                    legacy_conflict=ref in legacy and legacy[ref]!=owner
                                    if ref in legacy and legacy[ref]==owner:
                                        from .boq_strip_intersections import volume
                                        if entry.get('confirmed') and (number(strip_source.get('concrete_deduction_m3')) or 0)!=volume(entry):legacy_conflict=True
                                    if conflicts or legacy_conflict:entry.update(confirmed=False,unresolved_junction=True)
                                    else:entry['unresolved_junction']=False
                                if entry.get('unresolved_source'):
                                    entry['confirmed']=False;continue
                                if entry['footing_source']:
                                    from .boq_structural_schedules import model
                                    saved=next((r for r in model(db.session,state,uid,block,levels[lev],'footings')['rows'] if r['key']==entry['footing_source']),None)
                                    owned_manual=next((i for i in index['items'] if i['id']==entry.get('footing_master_id')),None)
                                    if owned_manual and owned_manual.get('levels',{}).get(lev) and entry['footing_source']!='master:'+owned_manual['id']:raise ValueError('The manual footing group remains separately registered. Exclude it in Footings before replacing it with an existing source.')
                                    if not saved:raise ValueError('The saved footing source is unavailable on this level.')
                                    entry['source_signature']={key:str(saved.get(key,'')) for key in ('length_mm','width_mm','thickness_mm','schedule_quantity','source_revision')}
                                else:
                                    fid=entry.get('footing_master_id') or str(uuid.uuid4());footing=next((i for i in index['items'] if i['id']==fid),None)
                                    if footing and (footing['kind']!='footings' or footing.get('strip_owner')!=item['id']):raise ValueError('This footing group belongs to a separate schedule; select its saved source.')
                                    if not footing:
                                        prefix='FT';used={r['reference'] for r in inventory(db.session,state,uid,block,'footings')}|{i['reference'] for i in index['items']};n=1
                                        while prefix+str(n) in used:n+=1
                                        footing=dict(id=fid,kind='footings',reference=prefix+str(n),members={},levels={},overrides={},base={},strip_owner=item['id'])
                                        index['items'].append(footing)
                                    footing['levels'][lev]=True
                                    footing.setdefault('overrides',{})[lev]=dict(length_mm=entry['length_mm'],width_mm=entry['width_mm'],thickness_mm=entry['thickness_mm'],schedule_quantity=entry['count'])
                                    entry['footing_master_id']=fid
                            item['footing_intersections'][lev]=entries
                        proposed=dict(items=[i for i in index['items'] if i['id']!=item['id']]+[item]);validate(proposed,levels)
                    item.setdefault('association_history',[]).append({key:deepcopy(value) for key,value in previous.items() if key!='association_history'} if previous else {'created':True})
                    index['items']=[i for i in index['items'] if i['id']!=item['id']]+[item]
                    return True

                updates=payload.get('items') if 'items' in payload else [payload]
                if not isinstance(updates,list) or len(updates)>1000 or any(not isinstance(entry,dict) for entry in updates):raise ValueError('Use up to 1000 register rows per Save.')
                changed=False
                for entry in updates:
                    try:changed=stage(entry) or changed
                    except (ValueError,TypeError,KeyError) as exc:raise ValueError(str(entry.get('reference') or 'Register row')+': '+str(exc)) from exc
                if not changed:
                    db.session.rollback();flash('Saved successfully','boq_saved');return jsonify(saved=True)
                if any(entry.get('direct_register') for entry in updates):validate_direct(db.session,state,uid,block,kind,index,rows,levels)
                data=deepcopy(old['data']);data[KEY]=index
                write_registry(db.session,project_id,uid,bid,old,data)
                from .boq_working_revisions import refresh
                refresh(db.session,project_id,uid);db.session.commit();flash('Saved successfully','boq_saved');return jsonify(saved=True)
            except (ValueError,TypeError,KeyError) as exc:db.session.rollback();return jsonify(error=str(exc)),400
        # Group live-inherited sections only by validated root and permanent section/member IDs.
        groups={};assigned={(lev,key) for item in index['items'] if item['kind']==kind for lev,key in item.get('members',{}).items()}
        for row in rows:
            if (str(row['level_id']),row['key']) in assigned:continue
            identity=row['verified_identity'] or str(row['level_id'])+':'+row['key'];groups.setdefault(identity,[]).append(row)
        for item in index['items']:
            item['display_members']=[]
            for lev in levels:
                if not item.get('levels',{}).get(lev,bool(item.get('members',{}).get(lev))):continue
                source=by_key.get((lev,item.get('members',{}).get(lev)),{})
                dimensions=dict(source or item.get('base',{}),**item.get('overrides',{}).get(lev,{}))
                dimensions['reference']=item.get('member_references',{}).get(lev,dimensions.get('reference',item['reference']))
                dimensions.update(item.get('connections',{}).get(lev,{}))
                if item.get('level_structures',{}).get(lev):dimensions['staircase']=deepcopy(item['level_structures'][lev])
                item['display_members'].append(dict(level_name=levels[lev]['name'],dimensions=dimensions))
        from .boq_structural_schedules import model
        columns=sorted({r['reference'] for level in block['levels'] for r in model(db.session,state,uid,block,level,'columns')['rows']}) if kind=='beams' else []
        footing_rows=[dict(row,level_id=level['id']) for level in block['levels'] for row in model(db.session,state,uid,block,level,'footings')['rows']] if kind=='strip' else []
        return render_template('program_mechanic/project_boq/master_register.html',state=state,block=block,kind=kind,profile=STRUCTURAL_PROFILES[kind],levels=list(levels.values()),rows=rows,index=index,groups=list(groups.values()),versions=versions,level_id=lid,kinds=STRUCTURAL_PROFILES,extra_fields=STRUCTURAL_EXTRA_FIELDS,column_aliases={str(level['id']):column_aliases(db.session,state,uid,block,level,index) for level in block['levels']} if kind=='beams' else {},level_defaults=state.get('_master_level_defaults',{}),parent_url=url_for('mechanic_bp.mechanic_dashboard',shop_id=state['project']['shop_id']) if request.args.get('parent_menu')=='dashboard' else url_for('mechanic_bp.project_boq_hub',project_id=project_id,shop_id=state['project']['shop_id'],tab='project_setup',setup_view='measurements',measurement_node_id=lid,block_id=bid) if request.args.get('parent_menu')=='measurements' else url_for('mechanic_bp.project_boq_hub',project_id=project_id,shop_id=state['project']['shop_id'],tab='boq_register',block_id=bid,parent_id=lid),columns=columns,known_lengths=state.get('_master_known_lengths',{}),footing_rows=footing_rows)
