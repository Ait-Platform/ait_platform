"""Window/door schedules over owned geometry sections and existing wall quantities."""
from copy import deepcopy
from decimal import Decimal
import json, uuid
from sqlalchemy import text
from .boq_measurement_engine import number, section_quantities, validate_data
from .project_boq import fmt_money

KINDS={'windows':'Windows','doors':'Doors'}
ALIASES={'windows':'windows','windows & glazing':'windows','doors':'doors','doors & frames':'doors'}

def records(session,state,uid,level):
    result=[dict(r) for r in session.execute(text("SELECT g.*,n.name AS component_name FROM protrade_boq_geometry g JOIN protrade_project_node n ON n.id=g.node_id AND n.project_id=g.project_id AND n.user_id=g.user_id WHERE g.project_id=:pid AND g.user_id=:uid AND n.parent_id=:lid AND n.node_type='component' AND g.data ? 'sections' ORDER BY g.id"),dict(pid=state['project']['id'],uid=uid,lid=level['id'])).mappings()]
    inherited=[r for r in result if r.get('inherits_id')]
    if inherited:
        from .boq_geometry import load_geometry
        resolved=load_geometry(session,state['project']['id'],uid)
        for row in inherited:
            view=resolved.get(row['id'])
            if view is None:raise ValueError('Inherited opening geometry association is unresolved.')
            row['data']=dict(deepcopy(row['data']),sections=deepcopy(view['sections']),heights=deepcopy(view['heights']))
    return result

def walls(session,state,uid,block,level):
    from .boq_constituent_measurements import model
    from .boq_master_masonry import model as master_walls
    result={}
    for part in ('external_walls','internal_walls'):
        source=model(session,state,uid,block,level,part,include_openings=False)['rows']
        source+=master_walls(session,state,uid,block,level,part)['rows']
        for row in source:
            if row.get('operation','add')!='add' or row.get('work_status')=='removed':continue
            key='perimeter:'+row['perimeter_reference'] if row.get('perimeter_reference') else row['key']
            result[key]=dict(row,part=part,geometry_key=row['key'],key=key)
    return list(result.values())

def model(session,state,uid,block,level,kind):
    from .project_boq import load_shop_price_list_options
    prices=[dict(source_key=p['source_key'],description=str(p['description']),effective_rate=str(p['effective_rate'])) for p in load_shop_price_list_options(uid,state['project']['shop_id'],session=session) if p['source_key'].startswith('boq:') and str(p.get('unit','')).strip().casefold() in ('no','nr','each','ea','unit','number') and p.get('effective_rate') not in ('',None)]
    targets=walls(session,state,uid,block,level);rows=[];issues=[];owned=records(session,state,uid,level)
    prefix='WN' if kind=='windows' else 'DR';used={s.get('reference') for r in owned for s in r['data']['sections']};sequence=1
    for record in owned:
        for section in record['data']['sections']:
            if (section.get('opening_kind') or ALIASES.get(record['component_name'].strip().casefold()))!=kind:continue
            row=deepcopy(section);row.update(key=str(record['id'])+':'+section['id'],geometry_id=record['id'],section_id=section['id'],width_mm=section.get('length_mm',''),height_mm=section.get('height_mm') or record['data'].get('heights',{}).get(section.get('height_reference'),''),specification=section.get('specification',section.get('description','')),wall_key=section.get('wall_key',''),work_status=section.get('work_status','new'))
            if not row.get('reference'):
                while prefix+str(sequence).zfill(2) in used:sequence+=1
                row['reference']=prefix+str(sequence).zfill(2);used.add(row['reference']);sequence+=1
            if number(section.get('count',1))!=1:issues.append(row.get('reference','Opening')+': grouped quantity retained from wall capture.')
            canonical=next((w for w in targets if w.get('geometry_key')==row['wall_key']),None)
            if canonical:row['wall_key']=canonical['key']
            if not row['wall_key'] and section.get('wall_reference'):
                matches=[w for w in targets if w['reference']==section['wall_reference']]
                if len(matches)==1:row['wall_key']=matches[0]['key']
            rows.append(row)
    for record in records(session,state,uid,level):
        if any(s.get('operation')=='deduct' and not s.get('opening_kind') for s in record['data']['sections']):issues.append('Unclassified legacy wall deductions are retained. Verify their relationship before adding the same opening.')
    return dict(kind=kind,opening_schedule=True,rate_options=prices,schedule=True,rows=rows,walls=targets,fields=['wall_key','width_mm','height_mm','specification','rate'],labels={},common_fields=[],prefix='WN' if kind=='windows' else 'DR',defaults={},inherit_sources=[],inherits_id=None,issues=issues)

def merge(editor,capture):
    entries=(capture or {}).get('rows',{})
    if not isinstance(entries,dict) or len(entries)>500:raise ValueError('Use up to 500 openings.')
    known={r['key']:r for r in editor['rows']};result=[]
    from .boq_constituent_measurements import wall_decimal
    for key,entry in entries.items():
        if not isinstance(entry,dict):raise ValueError('Invalid opening.')
        if key not in known:
            if not key.startswith('new:'):raise ValueError('Opening references changed. Reopen the schedule.')
            uuid.UUID(key[4:])
        row=deepcopy(known.get(key,dict(key=key,count='1')))
        for field in ('reference','wall_key','specification','work_status'):row[field]=str(entry.get(field,row.get(field,''))).strip()
        if not row['reference'] or len(row['reference'])>40 or len(row['specification'])>500:raise ValueError('Use a unique reference (40 characters) and specification (500 characters).')
        if row['work_status'] not in ('new','existing','retained','removed'):raise ValueError('Select New or Existing construction.')
        for field in ('width_mm','height_mm','rate'):
            value=number(wall_decimal(entry.get(field,row.get(field))))
            row[field]=str(value) if value is not None else ''
        unchanged_link=key in known and row['wall_key']==known[key].get('wall_key')
        if row['work_status']!='removed' and not unchanged_link and row['wall_key'] not in {w['key'] for w in editor['walls']}:raise ValueError(row['reference']+': select a wall in this Block and Level.')
        if row['rate']=='':
            matches=[p for p in editor['rate_options'] if p['description'].strip().casefold()==row['specification'].casefold()]
            if len(matches)==1:row['rate']=str(number(matches[0]['effective_rate']))
        result.append(row)
    if set(known)-set(entries):raise ValueError('Use Remove to retain the original opening record.')
    refs=[r['reference'].casefold() for r in result]
    if len(refs)!=len(set(refs)):raise ValueError('Opening references must be unique, including removed records.')
    return result

def calculate(session,state,uid,block,level,kind,editor=None):
    """One price line per permanent opening, over the existing captured schedule."""
    editor=editor or model(session,state,uid,block,level,kind)
    issues=list(editor['issues']);details=[];lines=[];seen=set()
    targets={w['key']:w for w in editor['walls']}
    for row in editor['rows']:
        identity=row.get('section_id') or row['key']
        if identity in seen:
            issues.append(row['reference']+': duplicate opening identity requires review before pricing.')
            if lines:lines[0]['opening_incomplete']=True
            continue
        seen.add(identity)
        if row.get('rate') in ('',None):
            matches=[p for p in editor['rate_options'] if p['description'].strip().casefold()==row.get('specification','').casefold()]
            if len(matches)==1:row['rate']=str(number(matches[0]['effective_rate']))
        excluded=row.get('work_status') in ('existing','retained','removed')
        qty=Decimal(0) if excluded else number(row.get('count',1));rate=number(row.get('rate'))
        target=targets.get(row.get('wall_key'));missing=[]
        if not excluded:
            missing=[label for label,raw in (('width',row.get('width_mm')),('height',row.get('height_mm')),('wall thickness',(target or {}).get('thickness_mm'))) if raw in ('',None)]
            if target is None:missing.append('wall association')
            if qty is None or qty<=0:missing.append('quantity')
        if missing:issues.append(row['reference']+': complete '+', '.join(missing)+'.')
        if not excluded and rate is None:issues.append(row['reference']+': rate missing.')
        if excluded and rate is None:rate=Decimal(0)
        amount=qty*rate if qty is not None and rate is not None else Decimal(0)
        row['total']=str(amount);row['total_display']=fmt_money(amount)
        reference=row.get('reference') or row['key'];wall_reference=(target or {}).get('reference') or row.get('wall_reference','')
        dimensions=str(row.get('width_mm',''))+' × '+str(row.get('height_mm',''))+' mm'
        description=' / '.join(v for v in (reference,wall_reference,dimensions,row.get('specification','')) if v)
        lines.append(dict(key='opening:'+row['key'],description=description,unit='No',quantity_raw=str(qty) if qty is not None else None,rate_raw=str(rate) if rate is not None else '',amount=str(amount),opening_price=True,opening_reference=reference,opening_source=row['key'],wall_reference=wall_reference,width_mm=row.get('width_mm',''),height_mm=row.get('height_mm',''),excluded_work=excluded,partial_quantity=bool(missing),basis='Captured opening quantity × individual rate; no combined price allocation.',provisional=rate is None,classification_bound=True,scoped_construction=True,common_material=None))
        details.append(dict(description=reference,quantity=str(qty) if qty is not None else 'Missing quantity',unit='No',estimated=False))
    if lines:lines[0]['measurement_editor']=editor
    return lines,issues,details


def preview(session,state,uid,block,level,kind,capture):
    editor=model(session,state,uid,block,level,kind);editor['rows']=merge(editor,capture)
    return calculate(session,state,uid,block,level,kind,editor)

def save(session,state,uid,block,level,kind,capture,confirmed):
    editor=model(session,state,uid,block,level,kind);rows=merge(editor,capture)
    from .boq_wall_openings import sections as opening_sections
    reserved=opening_sections(session,state,uid,level);prior={r['key']:r for r in editor['rows']}
    for row in rows:
        reference=row['reference'].strip().casefold()
        if reference!=str(prior.get(row['key'],{}).get('reference','')).strip().casefold() and any(r['key']!=row['key'] and str(r.get('reference','')).strip().casefold()==reference for r in reserved):raise ValueError(row['reference']+': this opening reference already exists in the selected Block and Level.')
    if rows==editor['rows']:return False
    # Ambiguous legacy deductions must be associated, never charged/deducted a second time.
    for row in rows:
        if not row['key'].startswith('new:') or row['work_status']=='removed':continue
        for record in records(session,state,uid,level):
            for section in record['data']['sections']:
                if section.get('operation')=='deduct' and not section.get('opening_kind') and record['component_name'].strip().casefold() in ('external walls','internal walls') and number(section.get('length_mm'))==number(row['width_mm']) and number(section.get('height_mm'))==number(row['height_mm']):raise ValueError(row['reference']+': a matching legacy wall deduction needs association review before adding another opening.')
    if confirmed is not True:raise ValueError('Confirm shared opening changes before saving.')
    pid=state['project']['id'];lid=level['id'];owned={r['id']:r for r in records(session,state,uid,level)};updates={}
    cid=session.execute(text("SELECT id FROM protrade_project_node WHERE project_id=:pid AND user_id=:uid AND parent_id=:lid AND node_type='component' AND name=:name ORDER BY id"),dict(pid=pid,uid=uid,lid=lid,name=KINDS[kind])).scalars().all()
    if len(cid)>1:raise ValueError('Duplicate opening component association requires review.')
    cid=cid[0] if cid else session.execute(text("INSERT INTO protrade_project_node(project_id,user_id,parent_id,node_type,name,component_category,sort_order) VALUES(:pid,:uid,:lid,'component',:name,'general',10) RETURNING id"),dict(pid=pid,uid=uid,lid=lid,name=KINDS[kind])).scalar_one()
    for row in rows:
        gid=row.get('geometry_id');data=updates.setdefault(gid,deepcopy(owned[gid]['data']) if gid else dict(sections=[],heights={},overlap_reviewed=False))
        sid=row.get('section_id') or row['key'][4:];section=next((s for s in data['sections'] if s['id']==sid),None)
        if section is None:section=dict(id=sid,shape='rectangle',operation='deduct',count='1');data['sections'].append(section)
        before=deepcopy({k:v for k,v in section.items() if k!='history'})
        section.update(opening_kind=kind,reference=row['reference'],wall_key=row['wall_key'],length_mm=row['width_mm'],height_mm=row['height_mm'],specification=row['specification'],rate=row['rate'],work_status=row['work_status'])
        if before!={k:v for k,v in section.items() if k!='history'}:section.setdefault('history',[]).append(before)
    for gid,data in updates.items():
        validate_data(data);params=dict(pid=pid,uid=uid,cid=cid,data=json.dumps(data),gid=gid,sid=str(uuid.uuid4()))
        if gid:session.execute(text('UPDATE protrade_boq_geometry SET data=CAST(:data AS jsonb),inherits_id=NULL,revision=revision+1,updated_at=CURRENT_TIMESTAMP WHERE id=:gid AND project_id=:pid AND user_id=:uid'),params)
        else:session.execute(text("INSERT INTO protrade_boq_geometry(project_id,user_id,node_id,structural_id,label,data) VALUES(:pid,:uid,:cid,CAST(:sid AS uuid),'Opening measurements',CAST(:data AS jsonb))"),params)
    return True

def deductions(session,state,uid,block,level,wall_rows,replacement=None):
    """Physical openings apply even when their window/door is retained."""
    lookup={}
    for r in wall_rows:
        if r.get('operation','add')=='add':
            lookup[r['key']]=r
            if r.get('perimeter_reference'):lookup['perimeter:'+r['perimeter_reference']]=r
    total=Decimal(0);issues=[];seen=set();per_wall={}
    from .boq_constituent_measurements import chargeable
    sources=records(session,state,uid,level)
    if replacement is not None:
        kind,entries=replacement
        for record in sources:
            record['data']=deepcopy(record['data'])
            record['data']['sections']=[s for s in record['data']['sections'] if (s.get('opening_kind') or ALIASES.get(record['component_name'].strip().casefold()))!=kind]
        sources.append(dict(id='preview',component_name=kind,data=dict(sections=[dict(r,id=r['key'],opening_kind=kind,length_mm=r.get('width_mm')) for r in entries])))
    for record in sources:
        for s in record['data']['sections']:
            if not (s.get('opening_kind') or record['component_name'].strip().casefold() in ALIASES) or s.get('work_status')=='removed':continue
            identity=s['id']
            if identity in seen:
                issues.append('Repeated opening identity is deducted once; review duplicate geometry associations.')
                continue
            seen.add(identity);wall=lookup.get(s.get('wall_key'))
            if wall is None and s.get('wall_reference'):
                matches=[w for w in wall_rows if w['reference']==s['wall_reference'] and w.get('operation','add')=='add']
                if len(matches)==1:wall=matches[0]
            if wall is None:continue
            if not chargeable(wall) or wall.get('wall_area_mode')=='direct':continue
            from .boq_wall_openings import area as opening_area
            face=opening_area(s);thickness=number(wall.get('thickness_mm'))
            volume=face*thickness/1000 if face is not None and thickness is not None else None
            if volume is None:issues.append(s.get('reference','Opening')+': missing opening dimensions or associated wall thickness.')
            else:
                per_wall[wall['key']]=per_wall.get(wall['key'],Decimal(0))+volume
                gross=section_quantities(dict(shape=wall.get('shape','rectangle'),count=wall.get('count',1),length_mm=wall.get('length_mm'),height_mm=wall.get('height_mm'),width_mm=wall.get('thickness_mm')),{})['volume']
                if gross is not None and per_wall[wall['key']]>gross:raise ValueError(wall['reference']+': openings exceed this wall volume; review associations.')
                total+=volume
    return total,issues


def preview_wall_delta(session,state,uid,block,level,kind,editor,prior):
    """Use the same wall/evaluation engines for unsaved opening changes, without writes."""
    from .boq_basic_costing import calculate as calculate_part, evaluate_rows
    from .boq_constituent_measurements import model as wall_model
    delta=Decimal(0)
    for part in ('external_walls','internal_walls'):
        entry=prior.get('constituents',{}).get(part)
        if not entry:continue
        wall_editor=wall_model(session,state,uid,block,level,part,include_openings=False)
        old,notes=deductions(session,state,uid,block,level,wall_editor['rows'])
        new,notes=deductions(session,state,uid,block,level,wall_editor['rows'],(kind,editor['rows']))
        rows,issues,details=calculate_part(session,state,uid,block,level,part)
        for row in rows:
            if row['key']=='wall' and row['quantity_raw'] is not None:
                value=Decimal(row['quantity_raw'])+old-new
                if value<0:raise ValueError('Opening deductions exceed the associated wall quantity.')
                row['quantity_raw']=str(value)
        clean,total=evaluate_rows(rows,entry.get('overrides',{}),issues)
        delta+=total-Decimal(entry['amount_exact'])
    return delta
