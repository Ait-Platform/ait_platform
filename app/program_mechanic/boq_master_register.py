"""Non-merging block index over permanent level-specific structural identities."""
from copy import deepcopy
import uuid
from flask import abort,request,jsonify,render_template,url_for,has_request_context,current_app
from flask_login import current_user,login_required
from werkzeug.exceptions import BadRequest
from sqlalchemy import text
from sqlalchemy.exc import SQLAlchemyError
from app.extensions import db
from .boq_measurement_engine import STRUCTURAL_EXTRA_FIELDS,number
from .boq_master_hierarchy import MASTER_PROFILES,PLINTH_KINDS,MASONRY_KINDS,capture_levels
from .boq_level_heights import sources,registry,write_registry,applicable

KEY='master_structural_register'

def stored(session,pid,uid,bid):
    record=registry(sources(session,pid,uid,bid),bid)
    return record,deepcopy((record or {}).get('data',{}).get(KEY,{'items':[]}))

def apply(session,state,uid,block,level,kind,editor):
    record,index=stored(session,state['project']['id'],uid,block['id']);rows=editor['rows'];by_key={r['key']:r for r in rows};active=[]
    for item in index['items']:
        if item['kind']!=kind:continue
        lid=str(level['id']);member=item.get('members',{}).get(lid);enabled=not item.get('retired',False) and item.get('levels',{}).get(lid, bool(member))
        if member:
            if not enabled:rows=[r for r in rows if r['key']!=member];continue
            row=by_key.get(member)
            if row is None:raise ValueError('Master '+item['reference']+': saved Level association is unavailable. Review the Master Register.')
            row.update(deepcopy(item.get('overrides',{}).get(lid,{})));row['master_id']=item['id']
            row['reference']=item.get('member_references',{}).get(lid,row['reference'])
            if kind=='strip':row['footing_intersections']=deepcopy(item.get('footing_intersections',{}).get(lid,[]))
        elif enabled:
            row=dict(editor['defaults'],**deepcopy(item.get('base',{})));row.update(deepcopy(item.get('overrides',{}).get(lid,{})))
            row.update(key='master:'+item['id'],source='master',master_id=item['id'],reference=item.get('member_references',{}).get(lid,item['reference']))
            row['schedule_quantity']=item.get('overrides',{}).get(lid,{}).get('schedule_quantity',item.get('base',{}).get('schedule_quantity','1')) if kind=='footings' else '1'
            vertical=applicable(session,state['project']['id'],uid,level['id']) or {}
            if kind in ('columns','foundation_columns') and row.get('height_mm') in ('',None) and row.get('height_mode')!='actual':row.update(height_mm=vertical.get('column_height_mm',''),height_mode='level')
            if kind=='beams':row['slab_thickness_mm']=vertical.get('slab_thickness_mm','')
            if kind in ('ground_slab','suspended_slab') and row.get('thickness_mm') in ('',None):row['thickness_mm']=vertical.get('slab_thickness_mm','')
            if kind=='strip':row['footing_intersections']=deepcopy(item.get('footing_intersections',{}).get(lid,[]))
            rows.append(row)
        if enabled and kind in ('external_walls','internal_walls'):
            own=item.get('overrides',{}).get(lid,{})
            # Derived gross area is explicit only after a deliberate dimensional Save.
            if 'area_m2' in own:row['wall_area_mode']='calculated'
            elif 'net_area_m2' in own:row['wall_area_mode']='direct'
            elif row.get('net_area_m2') in ('',None) and any(key in own for key in ('length_mm','height_mm')):row['wall_area_mode']='calculated'
            if row.get('height_mm') in ('',None) and 'height_mm' not in own:
                row['height_mm']=(applicable(session,state['project']['id'],uid,level['id']) or {}).get('wall_height_mm','')
        if enabled:row['calc_enabled']=item.get('calc_levels',{}).get(lid,row.get('calc_enabled',True))
        if enabled and item.get('level_structures',{}).get(lid):row['staircase']=deepcopy(item['level_structures'][lid])
        if enabled and kind=='stairs' and row.get('staircase'):
            height=(applicable(session,state['project']['id'],uid,level['id']) or {}).get('floor_height_mm')
            if height not in ('',None):row['staircase']['floor_height_mm']=str(height)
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

def inventory(session,state,uid,block,kind,level_ids=None):
    from .boq_structural_schedules import model
    result=[];geometry={r['id']:dict(r) for r in session.execute(text('SELECT id,structural_id,inherits_id FROM protrade_boq_geometry WHERE project_id=:pid AND user_id=:uid'),dict(pid=state['project']['id'],uid=uid)).mappings()}
    for level in capture_levels(block,kind):
        if level_ids is not None and level['id'] not in level_ids:continue
        if kind in MASONRY_KINDS:
            from .boq_master_masonry import model as masonry_model
            editor=masonry_model(session,state,uid,block,level,kind,include_master=False)
        else:editor=model(session,state,uid,block,level,kind,include_master=False)
        if kind=='stairs':
            from .boq_staircase_schedules import hydrate
            editor=hydrate(session,state,uid,level,editor)
        state.setdefault('_master_known_lengths',{})[str(level['id'])]=editor.get('known_lengths',{})
        state.setdefault('_master_level_defaults',{})[str(level['id'])]=editor.get('defaults',{})
        for row in editor['rows']:
            # No generated perimeter placeholders are promoted into persistent identities.
            if row.get('source') not in ('foundation','layout','beam','layout_slab','section','masonry'):continue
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
        if item.get('retired') or not item.get('levels',{}).get(lid,bool(member)):continue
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
            if owner and (owner.get('retired') or not owner.get('levels',{}).get(lev,True)):continue
            effective.append((owner,row,row['key']))
        for item in index['items']:
            if item['kind']==kind and not item.get('retired') and item.get('levels',{}).get(lev) and not item.get('members',{}).get(lev):effective.append((item,item.get('base',{}),'master:'+item['id']))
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
            # Preliminary measurements may retain incomplete/unavailable endpoints.
            # They remain explicit stored relationships, never inferred or discarded.
            if not a or not b:continue
            a,b=aliases.get(a,a),aliases.get(b,b)
            if a==b:raise ValueError(reference+': select two different column identities.')
            pair='|'.join(sorted((a,b)))
            if pair in pairs and pairs[pair]!=key:raise ValueError(level['name']+': beam connection '+pair+' is duplicated, including its reverse.')
            pairs[pair]=key


def verify_persisted_registry(session,pid,uid,bid,gid,expected):
    """Confirm the complete staged registry, including selected-level edits, from PostgreSQL."""
    row=session.execute(text("SELECT data->'master_structural_register' AS saved_index,revision FROM protrade_boq_geometry WHERE id=:gid AND project_id=:pid AND user_id=:uid AND node_id=:bid"),dict(gid=gid,pid=pid,uid=uid,bid=bid)).mappings().one_or_none()
    if row is None or row['saved_index']!=expected:raise ValueError('The database did not confirm the submitted measurements. Nothing has been confirmed saved; your edits are retained.')
    return row['revision']


def register_routes(bp):
    @bp.errorhandler(BadRequest)
    def master_bad_request(error):
        if request.endpoint!='mechanic_bp.project_boq_master_register':return error.get_response()
        # Includes Flask-WTF rejection before the view: preserve CSRF protection.
        return jsonify(error=error.description),400

    @bp.route('/mechanic/project-boq/<int:project_id>/master-register',methods=['GET','POST'],endpoint='project_boq_master_register')
    @login_required
    def workspace(project_id):
        from .project_boq import compute_project_state
        uid=int(current_user.id)
        if not db.session.execute(text('SELECT p.id FROM protrade_project_boq p JOIN mech_shops s ON s.id=p.shop_id AND s.user_id=p.user_id WHERE p.id=:pid AND p.user_id=:uid'),dict(pid=project_id,uid=uid)).scalar():abort(404)
        if request.method=='POST':db.session.execute(text('SELECT id FROM protrade_project_boq WHERE id=:pid AND user_id=:uid FOR UPDATE'),dict(pid=project_id,uid=uid)).one()
        state=compute_project_state(project_id,uid,session=db.session,include_output_support=False,measurements_only=True)
        bid=request.args.get('block_id',type=int);kind=request.args.get('kind','');lid=request.args.get('level_id',type=int)
        block=next((b for b in state['blocks'] if b['id']==bid),None)
        from .boq_master_shared import SHARED_PROFILES,workspace as shared_workspace
        if block and kind in SHARED_PROFILES:return shared_workspace(state,uid,block,kind)
        # Non-structural saved constituents use the same inline Pricing engine,
        # without introducing a measurement capture register for those items.
        if block and kind not in MASTER_PROFILES and request.args.get('from_level_costing')=='1':
            if request.method!='GET':abort(404)
            from .boq_level_costing import pricing_context
            from .boq_basic_costing import PARTS
            return_url=pricing_context(project_id,state,kind,lid)
            profile=dict(name=PARTS[0 if state['nodes_by_id'][lid].get('construction_level')==0 else 1][kind],prefix='',fields=[],form='none')
            return render_template('program_mechanic/project_boq/master_register.html',state=state,block=block,
                kind=kind,profile=profile,pricing_only=True,costing_return_url=return_url,
                measurement_url=url_for('mechanic_bp.project_boq_basic_cost',project_id=project_id,shop_id=state['project']['shop_id'],
                    block_id=bid,level_id=lid,part=kind,from_level_costing='1',master_block_id=request.args.get('master_block_id'),capture_return='pricing'),
                levels=capture_levels(block,kind),selection_error='',auto_level=False,rows=[],index=dict(items=[]),
                groups=[],versions={},level_id=lid,kinds={kind:profile},extra_fields=[],column_aliases={},
                level_defaults={},parent_url=return_url,columns=[],known_lengths={},footing_rows=[])
        if not block or kind and kind not in MASTER_PROFILES or request.method=='POST' and not kind:abort(404)
        levels={str(l['id']):l for l in block['levels']}
        eligible=capture_levels(block,kind);editable={str(level['id']):level for level in eligible}
        requested_levels=request.args.get('selected_levels')
        if requested_levels is not None:lid=int(requested_levels) if requested_levels.isdigit() else None
        lid=eligible[0]['id'] if kind in PLINTH_KINDS and len(eligible)==1 else lid if str(lid) in editable else None
        costing_return_url=None
        if request.args.get('from_level_costing')=='1':
            from .boq_level_costing import pricing_context
            costing_return_url=pricing_context(project_id,state,kind,lid)
        capture_mode=request.args.get('capture')=='1'
        measurement_return_url=None
        if capture_mode and (costing_return_url or request.args.get('pricing_return')=='1'):
            measurement_return_url=url_for('mechanic_bp.project_boq_master_register',project_id=project_id,
                shop_id=state['project']['shop_id'],block_id=bid,level_id=lid,kind=kind,open_pricing='1',
                from_level_costing='1' if costing_return_url else None,master_block_id=request.args.get('master_block_id') if costing_return_url else None)
        selection_error=('Establish one registered Plinth Level in Project Setup.' if kind in PLINTH_KINDS else 'Establish the applicable registered levels in Project Setup.') if kind and not eligible else ''
        old,index=stored(db.session,project_id,uid,bid);rows=inventory(db.session,state,uid,block,kind,level_ids={lid}) if kind and lid is not None else [];by_key={(str(r['level_id']),r['key']):r for r in rows}
        versions={str(r['id']):r['revision'] for r in db.session.execute(text("SELECT id,revision FROM protrade_boq_geometry WHERE project_id=:pid AND user_id=:uid AND NOT(data ? 'basic_cost')"),dict(pid=project_id,uid=uid)).mappings()}
        if request.method=='POST':
            try:
                if request.content_length and request.content_length>200000:raise ValueError('Master capture is too large.')
                payload=request.get_json();
                if not isinstance(payload,dict) or payload.get('save_measurements') is not True:raise ValueError('Use the Measurement Save button to persist edited measurements.')
                if not isinstance(payload,dict) or payload.get('versions')!=versions:raise ValueError('Measurements changed. Reload the Master Register; entered values are retained.')
                if not old:raise ValueError('Establish the Block Register in Project Setup first.')
                opening_jobs=[]
                if kind in ('external_walls','internal_walls'):
                    from .boq_master_masonry import model as wall_model
                    prior_walls={r['key']:deepcopy(r) for r in wall_model(db.session,state,uid,block,editable[str(lid)],kind)['rows']}
                def stage(payload):
                    mid=payload.get('id');previous=next((i for i in index['items'] if i['id']==mid),None)
                    if mid and (not previous or previous['kind']!=kind):raise ValueError('Master association is unavailable.')
                    item=deepcopy(previous) if previous else dict(id=str(uuid.uuid4()),kind=kind,members={},levels={},overrides={},base={})
                    edit_levels=payload.get('edit_levels')
                    if not isinstance(edit_levels,list) or not edit_levels or any(not isinstance(lev,str) or lev not in editable for lev in edit_levels) or set(edit_levels)!={str(lid)}:raise ValueError('Reopen the Master Register and select the destination levels before saving.')
                    edit_levels=set(edit_levels)
                    if previous and previous.get('retired'):raise ValueError('This master is retired. Recovery requires a separately approved preview; ordinary Save cannot reactivate it.')
                    if payload.get('retired') not in (None,False):raise ValueError('Measurement Save cannot retire a master. Use Calc Y/N for costing inclusion.')
                    if payload.get('unlink'):raise ValueError('Save cannot remove source member identities.')
                    if payload.get('exclude_levels') or payload.get('operation'):raise ValueError('Measurement Save cannot exclude levels. Use Calc Y/N for costing inclusion.')
                    requested=payload.get('levels',{});members=payload.get('members',{});overrides=payload.get('overrides',{})
                    if not all(isinstance(v,dict) for v in (requested,members,overrides)):raise ValueError('Invalid registered-level data.')
                    def preserve_inactive(values,field):
                        prior=(previous or {}).get(field,{})
                        if any(lev not in prior or value!=prior[lev] for lev,value in values.items() if lev not in levels):raise ValueError('Change selections only for active registered levels; older associations are retained.')
                    preserve_inactive(requested,'levels');preserve_inactive(members,'members');preserve_inactive(overrides,'overrides')
                    if not previous and (set(members)-edit_levels or any(lev not in edit_levels and value for lev,value in requested.items())):raise ValueError('New capture may use only its explicitly selected registered destination.')
                    def preserve_other_levels(values,field):
                        prior=(previous or {}).get(field,{})
                        if previous and any(value!=prior.get(lev) for lev,value in values.items() if lev not in edit_levels):raise ValueError('Save cannot alter unselected level '+field+'.')
                    for field,values in (('levels',requested),('members',members),('overrides',overrides)):preserve_other_levels(values,field)
                    assigned={(lev,key) for other in index['items'] if other['id']!=item['id'] and other['kind']==kind for lev,key in other.get('members',{}).items()}
                    for lev,key in members.items():
                        if previous and lev not in edit_levels:continue
                        if previous and item['members'].get(lev)!=key:raise ValueError('Keep all existing source member identities on Save.')
                        if lev not in levels or not key:continue
                        if (lev,key) not in by_key or (lev,key) in assigned:raise ValueError('A selected occurrence is unavailable or already associated.')
                        if item.get('members',{}).get(lev) not in (None,key):raise ValueError('Keep existing member identities. Create a separate master for a different occurrence.')
                        item['members'][lev]=key
                    # A captured snapshot or selection filter is never authority to change applicability.
                    for lev,value in requested.items():
                        if previous and lev not in edit_levels:continue
                        if not isinstance(value,bool):raise ValueError('Use Y or N for level applicability.')
                        if not previous and value is False and item['members'].get(lev):raise ValueError('Measurement Save cannot disable a source occurrence.')
                        prior=item['levels'].get(lev,bool(item['members'].get(lev)))
                        if previous and value!=prior:raise ValueError('Ordinary Save preserves existing level associations.')
                        item['levels'][lev]=value
                    ref=str(payload.get('reference') or item.get('reference') or '').strip()
                    if not ref:
                        used={r['reference'] for r in rows}|{i['reference'] for i in index['items']};prefix=MASTER_PROFILES[kind]['prefix'];n=1
                        while prefix+str(n) in used:n+=1
                        ref=prefix+str(n)
                    if len(ref)>80:raise ValueError('Reference must be at most 80 characters.')
                    item.setdefault('canonical_reference',previous.get('canonical_reference',previous['reference']) if previous else ref)
                    item['reference']=ref
                    calc=payload.get('calc_levels',{})
                    if not isinstance(calc,dict) or any(type(value) is not bool for value in calc.values()):raise ValueError('Select Y or N for Calc.')
                    preserve_inactive(calc,'calc_levels');preserve_other_levels(calc,'calc_levels')
                    item.setdefault('calc_levels',{}).update({lev:value for lev,value in calc.items() if not previous or lev in edit_levels})
                    structures=payload.get('level_structures',{})
                    if not isinstance(structures,dict):raise ValueError('Invalid stair level data.')
                    preserve_inactive(structures,'level_structures');preserve_other_levels(structures,'level_structures')
                    for lev,structure in structures.items():
                        if lev not in levels or previous and lev not in edit_levels:continue
                        if kind!='stairs':raise ValueError('Stair arrangement belongs to a different constituent.')
                        from .boq_staircase_quantities import normalise
                        from .boq_master_stairs import validate_links
                        prior_structure=(previous or {}).get('level_structures',{}).get(lev) or (previous or {}).get('base',{}).get('staircase') or by_key.get((lev,item.get('members',{}).get(lev)),{}).get('staircase')
                        item.setdefault('level_structures',{})[lev]=validate_links(db.session,state,uid,block,levels[lev],normalise(structure),prior_structure)
                    connections=payload.get('connections',{})
                    if not isinstance(connections,dict):raise ValueError('Invalid beam level data.')
                    preserve_inactive(connections,'connections');preserve_other_levels(connections,'connections')
                    for lev,connection in connections.items():
                        if lev not in levels or previous and lev not in edit_levels:continue
                        if kind!='beams' or not isinstance(connection,dict) or set(connection)-{'a','b','pair'} or any(not isinstance(value,str) or len(value)>(200 if key=='pair' else 80) for key,value in connection.items()):raise ValueError('Invalid beam column connection.')
                        item.setdefault('connections',{})[lev]=dict(a=connection.get('a','').strip(),b=connection.get('b','').strip())
                    aliases=payload.get('member_references',{})
                    if not isinstance(aliases,dict) or any(not isinstance(value,str) or len(value)>80 for lev,value in aliases.items() if lev in levels):raise ValueError('Use level references of at most 80 characters.')
                    preserve_inactive(aliases,'member_references');preserve_other_levels(aliases,'member_references')
                    item.setdefault('member_references',{}).update({lev:value.strip() or ref for lev,value in aliases.items() if not previous or lev in edit_levels})
                    allowed=set(MASTER_PROFILES[kind]['fields'])|set(STRUCTURAL_EXTRA_FIELDS)
                    if kind in ('external_walls','internal_walls'):allowed.add('net_area_m2')
                    base=payload.get('base',{})
                    if not isinstance(base,dict):raise ValueError('Invalid shared dimensions.')
                    if previous and base and base!=previous.get('base',{}):raise ValueError('Save dimensional changes as selected-level overrides; shared source dimensions are preserved.')
                    for field,value in (base.items() if not previous else ()):
                        if field in allowed:item['base'][field]=str(number(value)) if number(value) is not None else ''
                        elif field=='staircase' and isinstance(value,dict):item['base'][field]=deepcopy(value)
                        elif field in ('a','b','pair','beam_depth_basis','formwork_mode','shape','work_status','operation','deduction_reference'):item['base'][field]=str(value)
                    for lev,values in overrides.items():
                        if lev not in levels or previous and lev not in edit_levels:continue
                        if not isinstance(values,dict) or set(values)-allowed:raise ValueError('Use dimension overrides for registered levels.')
                        item['overrides'].setdefault(lev,{}).update({key:str(number(val)) if number(val) is not None else '' for key,val in values.items()})
                    if not previous and item['base'].get('staircase'):
                        from .boq_staircase_quantities import normalise
                        item['base']['staircase']=normalise(item['base']['staircase'])
                    if not previous and not item['members']:
                        item['base'].setdefault('work_status','new');item['base'].setdefault('operation','add');item['base'].setdefault('formwork_mode',MASTER_PROFILES[kind]['form'])
                    if item['base'].get('work_status','new') not in ('new','existing','retained','alteration','altered','demolition','removed'):raise ValueError('Invalid construction classification.')
                    if item['base'].get('beam_depth_basis','') not in ('','net','overall_no_slab','overall_with_slab'):raise ValueError('Invalid beam depth basis.')
                    active=[lev for lev,v in item['levels'].items() if v and lev in edit_levels]
                    # Unassigned preliminary rows are retained; no level means no cost coverage.
                    for lev in active:
                        member=item['members'].get(lev);existing=by_key.get((lev,member))
                        if not existing:
                            if any(r['reference'].casefold()==ref.casefold() for r in rows if str(r['level_id'])==lev):raise ValueError('Reference already exists on this level. Associate its saved occurrence instead.')
                            if any(i['id']!=item['id'] and i['kind']==kind and i['reference'].casefold()==ref.casefold() and i.get('levels',{}).get(lev) for i in index['items']):raise ValueError('Reference already assigned to this level.')
                        dimensions=dict(existing or item['base'],**item['overrides'].get(lev,{}));dimensions['reference']=ref
                        if kind in ('columns','foundation_columns') and 'height_mm' not in item['overrides'].get(lev,{}):dimensions['height_mm']=(applicable(db.session,project_id,uid,int(lev)) or {}).get('column_height_mm','')
                        if kind in ('external_walls','internal_walls') and 'area_m2' in item['overrides'].get(lev,{}):
                            if dimensions.get('height_mm') in ('',None):dimensions['height_mm']=(applicable(db.session,project_id,uid,int(lev)) or {}).get('wall_height_mm','')
                            length,height=number(dimensions.get('length_mm')),number(dimensions.get('height_mm'))
                            if length is None or height is None:raise ValueError(ref+': enter Length and Height before saving the calculated area.')
                            item['overrides'][lev]['area_m2']=str(length*height/1000000)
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
                        preserve_other_levels(intersections,'footing_intersections')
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
                    if previous:
                        if item.get('members',{})!=previous.get('members',{}):raise ValueError('Save cannot remove or replace source member identities.')
                        for field in ('levels','overrides','calc_levels','connections','member_references','level_structures','footing_intersections'):
                            before={lev:value for lev,value in previous.get(field,{}).items() if lev not in edit_levels}
                            after={lev:value for lev,value in item.get(field,{}).items() if lev not in edit_levels}
                            if before!=after:raise ValueError('Save attempted to change an unselected level; no measurements were saved.')
                    item.setdefault('association_history',[]).append({key:deepcopy(value) for key,value in previous.items() if key!='association_history'} if previous else {'created':True})
                    index['items']=[i for i in index['items'] if i['id']!=item['id']]+[item]
                    if 'wall_openings' in payload:
                        if kind not in ('external_walls','internal_walls'):raise ValueError('Openings must belong to a selected wall.')
                        key=item.get('members',{}).get(str(lid)) or 'master:'+item['id']
                        opening_jobs.append((item,payload['wall_openings'],prior_walls.get(key)))
                    return True

                updates=payload.get('items') if 'items' in payload else [payload]
                if not isinstance(updates,list) or not updates or len(updates)>1000 or any(not isinstance(entry,dict) for entry in updates):raise ValueError('Use up to 1000 register rows per Save.')
                changed=False
                for entry in updates:
                    try:changed=stage(entry) or changed
                    except (ValueError,TypeError,KeyError) as exc:raise ValueError(str(entry.get('reference') or 'Register row')+': '+str(exc)) from exc
                if not changed:
                    revision=verify_persisted_registry(db.session,project_id,uid,bid,old['id'],index)
                    db.session.rollback();return jsonify(saved=True,persisted=True,changed=False,revision=revision)
                if any(entry.get('direct_register') for entry in updates):validate_direct(db.session,state,uid,block,kind,index,rows,{str(lid):editable[str(lid)]})
                data=deepcopy(old['data']);data[KEY]=index
                write_registry(db.session,project_id,uid,bid,old,data)
                if opening_jobs:
                    from .boq_wall_openings import save as save_openings
                    for item,opening_rows,prior in opening_jobs:save_openings(db.session,state,uid,block,editable[str(lid)],kind,item,opening_rows,prior)
                from .boq_working_revisions import mark_outdated
                mark_outdated(db.session,project_id,uid)
                revision=verify_persisted_registry(db.session,project_id,uid,bid,old['id'],index)
                db.session.commit()
                return jsonify(saved=True,persisted=True,changed=True,revision=revision)
            except (ValueError,TypeError,KeyError) as exc:
                db.session.rollback()
                current_app.logger.warning('Master Register Save rejected: project=%s block=%s constituent=%s reason=%s',project_id,bid,kind,str(exc))
                return jsonify(error=str(exc)),400
            except SQLAlchemyError as exc:
                db.session.rollback()
                current_app.logger.error('Master Register persistence not confirmed: project=%s block=%s constituent=%s exception=%s',project_id,bid,kind,type(exc).__name__)
                return jsonify(error='Saving was not confirmed by the database. Your edits are retained; reopen the register before retrying.'),503
        # Group live-inherited sections only by validated root and permanent section/member IDs.
        groups={};assigned={(lev,key) for item in index['items'] if item['kind']==kind for lev,key in item.get('members',{}).items()}
        for row in rows:
            if (str(row['level_id']),row['key']) in assigned:continue
            identity=row['verified_identity'] or str(row['level_id'])+':'+row['key'];groups.setdefault(identity,[]).append(row)
        from .boq_structural_schedules import model
        aliases={str(level['id']):column_aliases(db.session,state,uid,block,level,index) for level in eligible if level['id']==lid} if kind=='beams' else {}
        columns=sorted({ref for values in aliases.values() for ref in values if not ref.startswith('@column:')})
        footing_rows=[dict(row,level_id=level['id']) for level in eligible if level['id']==lid for row in model(db.session,state,uid,block,level,'footings')['rows']] if kind=='strip' else []
        stair_context=None
        if kind=='stairs' and lid:
            from .boq_master_stairs import context as stair_capture
            stair_context=stair_capture(db.session,state,uid,block,editable[str(lid)])
        opening_views={}
        if kind in ('external_walls','internal_walls') and lid:
            from .boq_wall_openings import summary as opening_summary
            opening_views=opening_summary(db.session,state,uid,block,editable[str(lid)],kind)
        return render_template('program_mechanic/project_boq/master_register.html',stair_context=stair_context,opening_references=opening_views.pop('__references__',[]),opening_views=opening_views,state=state,block=block,kind=kind,costing_return_url=costing_return_url,capture_mode=capture_mode,measurement_return_url=measurement_return_url,profile=MASTER_PROFILES[kind] if kind else dict(fields=[],name='',prefix=''),levels=eligible,selection_error=selection_error,auto_level=kind in PLINTH_KINDS,rows=rows,index=dict(items=[item for item in index['items'] if item['kind']==kind]),groups=list(groups.values()),versions=versions,level_id=lid,kinds=dict(MASTER_PROFILES,**SHARED_PROFILES),extra_fields=STRUCTURAL_EXTRA_FIELDS,column_aliases=aliases,level_defaults=state.get('_master_level_defaults',{}),parent_url=costing_return_url or url_for('mechanic_bp.mechanic_dashboard',shop_id=state['project']['shop_id']),columns=columns,known_lengths=state.get('_master_known_lengths',{}),footing_rows=footing_rows)
