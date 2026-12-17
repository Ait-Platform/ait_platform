"""Electrical, plumbing and finishes over existing owned geometry sections."""
from copy import deepcopy
from decimal import Decimal,InvalidOperation
from datetime import datetime,timezone
import json,uuid
from sqlalchemy import text
from flask import current_app,has_request_context,request
from .boq_measurement_engine import number
from .boq_constituent_measurements import wall_decimal
from .project_boq import load_shop_price_list_options,fmt_money
from .boq_common_rates import unit as canonical_unit
from .boq_working_prices import MAX_DESCRIPTION_LENGTH

KINDS={'electrical':'Electrical','plumbing':'Plumbing','finishes':'Finishes'}
PREFIX={'electrical':'EL','plumbing':'PB','finishes':'FN'}

def item_name(value):return ' '.join(str(value or '').split()).casefold()

def records(session,state,uid,level,kind):
    return [dict(r) for r in session.execute(text("SELECT * FROM protrade_boq_geometry WHERE project_id=:pid AND user_id=:uid AND node_id=:lid AND data->>'service_kind'=:kind ORDER BY id"),dict(pid=state['project']['id'],uid=uid,lid=level['id'],kind=kind)).mappings()]

def measurements(session,state,uid,block,level,kind,requested=None):
    manual=dict(manual=dict(label="Contractor quantity",unit="",quantity=None))
    if requested is not None and not (set(requested)-{"manual"}):return manual
    from .boq_floor_retrieval import retrieve
    from .boq_constituent_measurements import model as walls
    floor=retrieve(session,state['project']['id'],uid,level['id'],include_foundation=True)
    from .boq_structural_schedules import model as structural_model
    from .boq_staircase_schedules import slab_openings
    slabs=structural_model(session,state,uid,block,level,'suspended_slab')['rows'];areas=[]
    for slab in slabs:
        if slab.get('operation','add')!='add' or slab.get('work_status')=='removed':continue
        area=number(slab.get('area_m2'));opening,edge,notes=slab_openings(session,state,uid,block,level,slab['key'])
        if area is not None:
            if opening>area:raise ValueError('Stairwell openings exceed the finish floor area.')
            areas.append(area-opening)
    floor_area=sum(areas,Decimal(0)) if areas and len(areas)==len([s for s in slabs if s.get('operation','add')=='add' and s.get('work_status')!='removed']) else floor['area'] if not slabs else None
    result={'manual':dict(label='Contractor quantity',unit='',quantity=None),'slab_area':dict(label='Net floor/slab area',unit='m2',quantity=floor_area)}
    for wall_kind,label in (('external_walls','External net wall area'),('internal_walls','Internal net wall area')):
        view=walls(session,state,uid,block,level,wall_kind);values=[]
        for row in view['rows']:
            if row.get('operation','add')!='add' or row.get('work_status')=='removed':continue
            if row.get('wall_area_mode')=='direct':values.append(number(row.get('net_area_m2')))
            else:values.append(None)  # Do not mistake gross wall geometry for a supplied net finish area.
        result[wall_kind]=dict(label=label,unit='m2',quantity=sum(values,Decimal(0)) if values and all(v is not None for v in values) else None)
    from .project_boq_catalog import component_catalogue_category
    for measured in state.get('measurements',[]):
        node=state['nodes_by_id'].get(measured.get('component_id'),{})
        if node.get('parent_id')!=level['id'] or component_catalogue_category(node.get('name',''),node.get('component_category'))!=kind:continue
        for field,unit in (('linear_m','m'),('area_m2','m2'),('volume_m3','m3')):
            value=measured.get(field)
            if value is not None:result['measurement:'+str(measured['id'])+':'+unit]=dict(label='Saved '+str(measured.get('reference') or measured['id'])+' / '+unit,unit=unit,quantity=Decimal(str(value)))
    # A linked source is selected explicitly: no assumed points, pipe lengths or double wall faces.
    return {k:dict(v,quantity=str(v['quantity']) if v['quantity'] is not None else None) for k,v in result.items()}

def placeholder(row):
    """Ignore only genuinely empty manual placeholders; never discard financial data."""
    if str(row.get('description') or '').strip() or row.get('finish_kind') or row.get('price_source') or row.get('quantity_source','manual') not in ('','manual'):return False
    values={}
    for field in ('quantity','rate'):
        value=row.get(field)
        if value in ('',None):values[field]=Decimal(0);continue
        try:
            values[field]=Decimal(str(value))
            if not values[field].is_finite() or values[field]<0:return False
        except (InvalidOperation,ValueError,TypeError):return False
    return values['rate']==0 and (not str(row.get('reference') or '').strip() or values['quantity']==0)


def raw_items(owned):
    result=[]
    for record in owned:
        for section in record['data'].get('sections',[]):
            if not section.get('item_schedule'):continue
            row=deepcopy(section['item_schedule'])
            row.update(key=str(record['id'])+':'+section['id'],geometry_id=record['id'],section_id=section['id'])
            for field,default in (('reference',section.get('reference') or ''),('description',''),('unit',''),('work_status','new'),('quantity_source','manual')):row[field]=str(row.get(field) or default)
            result.append(row)
    return result


def model(session,state,uid,block,level,kind,include_derived=False):
    owned=records(session,state,uid,level,kind);raw=raw_items(owned)
    reserved=[str(r.get('reference') or '').strip() for r in raw if str(r.get('reference') or '').strip()]
    reserved.extend(str(entry['item'].get('reference') or '').strip() for record in owned for entry in record['data'].get('service_item_history',[]) if entry.get('item') and entry['item'].get('reference'))
    rows=[r for r in raw if not placeholder(r) and r.get('work_status')!='removed']
    suppressed={source for record in owned for source in record['data'].get('removed_finish_sources',[])}
    active_sources={'wall-finish:'+r['finish_wall_kind']+':'+r['finish_kind'] for r in rows if r.get('finish_kind') and r.get('finish_wall_kind')}
    suppressed.update('wall-finish:'+r['finish_wall_kind']+':'+r['finish_kind'] for r in raw if r.get('work_status')=='removed' and r.get('finish_kind') and r.get('finish_wall_kind') and 'wall-finish:'+r['finish_wall_kind']+':'+r['finish_kind'] not in active_sources)
    from .boq_dynamic_prices import UNIT_IDS
    prices=[dict(description=p['description'],unit=p['unit'],rate=str(p['effective_rate']) if p.get('effective_rate') is not None else '',source=p['source_key']) for p in load_shop_price_list_options(uid,state['project']['shop_id'],session=session) if p.get('trade')==kind]
    prices.sort(key=lambda p:(item_name(p['description']),p['unit'].casefold()))
    finish_sources={};finish_issues=[]
    if kind=='finishes':
        from .boq_wall_finishes import enrich
        finish_sources,finish_issues=enrich(session,state,uid,block,level,rows,prices,suppressed,reserved)
        if not include_derived:
            rows=[r for r in rows if r.get('geometry_id')]
            finish_issues=[note for note in finish_issues if 'duplicate linked' in note]
    requested={r.get('quantity_source','manual') for r in rows}
    sources=measurements(session,state,uid,block,level,kind,requested-set(finish_sources))
    sources.update(finish_sources)
    units=list(UNIT_IDS)
    units.extend(sorted({r.get('unit') for r in rows if r.get('unit') and r['unit'] not in units}))
    unit_aliases={p['unit']:next((u for u in units if canonical_unit(u)==canonical_unit(p['unit'])),p['unit']) for p in prices}
    return dict(reserved_references=reserved,description_limit=MAX_DESCRIPTION_LENGTH,price_units=list(UNIT_IDS),unit_aliases=unit_aliases,kind=kind,title=KINDS[kind]+' schedule',units=units,schedule=True,service_schedule=True,rows=rows,fields=[],labels={},common_fields=[],prefix=PREFIX[kind],defaults=dict(work_status='new',quantity_source='manual'),inherit_sources=[],inherits_id=None,issues=finish_issues,prices=prices,quantity_sources=sources)

def validation_error(editor,row,key,field,reason):
    if has_request_context():
        payload=request.get_json(silent=True) or {}
        if not isinstance(payload,dict):payload={}
        current_app.logger.warning('BOQ service validation rejected: %s',json.dumps(dict(project_id=(request.view_args or {}).get('project_id'),part=editor['kind'],preview=payload.get('preview') is True,active_key=(payload.get('measurement_capture') or {}).get('active_key'),row_key=key,reference=row.get('reference',''),field=field,description_length=len(row.get('description','')),unit_length=len(row.get('unit','')),unit_registered=row.get('unit') in editor['units'],reason=reason),sort_keys=True))
    raise ValueError((row.get('reference') or 'Item')+': '+reason)


def merge(editor,capture):
    entries=(capture or {}).get('rows',{})
    if not isinstance(entries,dict) or len(entries)>200:raise ValueError('Use up to 200 items per schedule.')
    known={r['key']:r for r in editor['rows']};rows=[];refs=set()
    for key,patch in entries.items():
        if not isinstance(patch,dict):raise ValueError('Invalid schedule item.')
        if key not in known:
            if not key.startswith('new:'):raise ValueError('Item references changed. Reopen the schedule.')
            uuid.UUID(key[4:])
        row=deepcopy(known.get(key,dict(key=key)))
        for field in ('reference','description','unit','work_status','quantity_source'):row[field]=str(patch.get(field,row.get(field,editor['defaults'].get(field,'')))).strip()
        if not row['reference'] or len(row['reference'])>40 or row['reference'].casefold() in refs:raise ValueError('Use unique item references (up to 40 characters).')
        refs.add(row['reference'].casefold())
        by_name=[p for p in editor['prices'] if item_name(p['description'])==item_name(row['description'])]
        if not row['unit'] and len({canonical_unit(p['unit']) for p in by_name})==1:row['unit']=editor.get('unit_aliases',{}).get(by_name[0]['unit'],by_name[0]['unit'])
        if not row['description']:validation_error(editor,row,key,'description','Description is required.')
        if len(row['description'])>MAX_DESCRIPTION_LENGTH and not by_name:validation_error(editor,row,key,'description','Description exceeds '+str(MAX_DESCRIPTION_LENGTH)+' characters.')
        if not row['unit']:validation_error(editor,row,key,'unit','Select a Unit.')
        if len(row['unit'])>20:validation_error(editor,row,key,'unit','Unit exceeds 20 characters.')
        if row['work_status'] not in ('new','existing','removed'):raise ValueError('Select New or Existing construction.')
        if row['unit'] not in editor['units']:validation_error(editor,row,key,'unit','Select a registered Unit.')
        if row['quantity_source'] not in editor['quantity_sources']:raise ValueError('Select an applicable quantity source.')
        if row['quantity_source'].startswith('wall-finish:'):
            _,row['finish_wall_kind'],row['finish_kind']=row['quantity_source'].split(':')
        for field in ('quantity','rate'):
            value=number(wall_decimal(patch.get(field,row.get(field))));row[field]=str(value) if value is not None else ''
        matches=[p for p in editor['prices'] if item_name(p['description'])==item_name(row['description']) and canonical_unit(p['unit'])==canonical_unit(row['unit'])]
        requested=str(patch.get('price_source',row.get('price_source','')))
        old=known.get(key,{})
        if 'price_source' not in patch and (old.get('description')!=row['description'] or canonical_unit(old.get('unit',''))!=canonical_unit(row['unit'])):requested='';row.pop('price_source',None)
        if not requested:row['price_source']=''
        source=next((p for p in matches if p['source']==requested),None) if requested else matches[0] if len(matches)==1 else None
        if requested and source is None and not (requested==old.get('price_source') and row['description']==old.get('description') and row['unit']==old.get('unit')):raise ValueError('The saved Price List source no longer matches this item/unit.')
        if source:row['price_source']=source['source']
        if source and source['rate'] not in ('',None) and (not row['rate'] or number(row['rate'])==number(source['rate'])):row.update(rate=source['rate'],price_source=source['source'],rate_override=False)
        else:row['rate_override']=True
        rows.append(row)
    if set(known)-set(entries):raise ValueError('Use Remove to preserve the item history.')
    for linked in rows:
        if not linked.get('finish_kind') or linked.get('work_status')!='new':continue
        for other in rows:
            if other.get('finish_kind') or other.get('work_status')!='new' or canonical_unit(other['unit'])!=canonical_unit(linked['unit']):continue
            if item_name(other['description'])==item_name(linked['description']) or linked.get('price_source') and other.get('price_source')==linked['price_source']:raise ValueError(linked['reference']+': this finish work is already included in a linked wall item.')
    return rows

def calculate(session,state,uid,block,level,kind,editor=None):
    editor=editor or model(session,state,uid,block,level,kind);total=Decimal(0);issues=list(editor.get('issues',[]));details=[]
    for row in editor['rows']:
        source=editor['quantity_sources'].get(row.get('quantity_source','manual'),{})
        quantity=number(row.get('quantity')) if row.get('quantity_source','manual')=='manual' else number(source.get('quantity'))
        if source.get('unit') and canonical_unit(row.get('unit',''))!=canonical_unit(source['unit']):raise ValueError(row['reference']+': quantity source requires unit '+source['unit']+'.')
        matches=[p for p in editor['prices'] if item_name(p['description'])==item_name(row.get('description','')) and canonical_unit(p['unit'])==canonical_unit(row.get('unit',''))]
        rate=number(row.get('rate'))
        bound=next((p for p in matches if p['source']==row.get('price_source')),None)
        if bound and bound['rate'] not in ('',None) and not row.get('rate_override') and not row.get('geometry_id'):rate=number(bound['rate']);row['rate']=str(rate)
        if rate is None and len(matches)==1 and matches[0]['rate'] not in ('',None):rate=number(matches[0]['rate']);row['rate']=str(rate)
        excluded=row.get('work_status') in ('existing','removed')
        amount=Decimal(0) if excluded or quantity is None or rate is None else quantity*rate
        if not excluded and (quantity is None or rate is None and quantity!=0):issues.append(row['reference']+': '+('quantity/source measurement' if quantity is None else 'rate')+' required.')
        total+=amount;row['quantity_display']=fmt_money(quantity) if quantity is not None else 'Required';row['total_display']=fmt_money(amount)
        details.append(dict(description=row['reference']+' / '+row.get('description','')+' / R'+fmt_money(amount),quantity=str(quantity) if quantity is not None else 'Required',unit=row.get('unit',''),estimated=bool(issues)))
        return [dict(key=kind,description=KINDS[kind],unit='Sum',quantity_raw='1',rate_raw=str(total),service_incomplete=bool(issues),schedule_amount=str(total),schedule_total=True,classification_bound=True,scoped_construction=True,provisional=bool(issues),basis='Sum of individual working schedule items.',measurement_editor=editor)],issues,details

def selected(editor,capture):
    operation=capture.get('operation');key=str(capture.get('item_key') or '')
    if operation not in ('upsert','remove'):raise ValueError('Open Add or Edit before saving an item.')
    old=next((r for r in editor['rows'] if r['key']==key),None)
    if operation=='remove':
        if old is None:raise ValueError('This item is no longer in the register. Reopen it before removing.')
        return key,None
    patch=capture.get('item')
    if not isinstance(patch,dict):raise ValueError('Invalid item capture.')
    if old is None:
        if not key.startswith('new:'):raise ValueError('Item changed. Reopen the selected item.')
        uuid.UUID(key[4:])
    isolated=dict(editor,rows=[old] if old else [])
    row=merge(isolated,dict(rows={key:patch}))[0]
    others={str(r.get('reference') or '').strip().casefold() for r in editor['rows'] if r['key']!=key}
    others.update(ref.casefold() for ref in editor['reserved_references'] if old is None or ref.casefold()!=str(old.get('reference') or '').casefold())
    if row['reference'].casefold() in others:raise ValueError('This reference is already used by another item.')
    quantity=number(row.get('quantity')) if row.get('quantity_source','manual')=='manual' else number(editor['quantity_sources'].get(row['quantity_source'],{}).get('quantity'))
    if row['work_status']=='new':
        if quantity is None:raise ValueError(row['reference']+': Quantity is required.')
        if number(row.get('rate')) is None and quantity!=0:raise ValueError(row['reference']+': Rate is required.')
    # Check linked/manual finish duplication without revalidating unrelated records.
    if row.get('finish_kind'):
        candidates=[r for r in editor['rows'] if r['key']!=key and not r.get('finish_kind')]
    else:candidates=[r for r in editor['rows'] if r['key']!=key and r.get('finish_kind')]
    for other in candidates:
        if other.get('work_status','new')=='new' and row['work_status']=='new' and canonical_unit(other.get('unit'))==canonical_unit(row['unit']) and (item_name(other.get('description'))==item_name(row['description']) or row.get('price_source') and row['price_source']==other.get('price_source')):raise ValueError(row['reference']+': matching finish work is already included.')
    return key,row


def preview(session,state,uid,block,level,kind,capture):
    editor=model(session,state,uid,block,level,kind)
    if (capture or {}).get('operation'):
        key,row=selected(editor,capture);editor['rows']=[r for r in editor['rows'] if r['key']!=key]
        if row:editor['rows'].append(row)
    else:editor['rows']=merge(editor,capture)  # Existing inheritance/wall-source adapters.
    return calculate(session,state,uid,block,level,kind,editor)


def save(session,state,uid,block,level,kind,capture,confirmed):
    if not (capture or {}).get('operation'):return save_all(session,state,uid,block,level,kind,capture,confirmed)
    editor=model(session,state,uid,block,level,kind);key,row=selected(editor,capture)
    owned=records(session,state,uid,level,kind);old=next((r for r in editor['rows'] if r['key']==key),None)
    record=next((r for r in owned if old and r['id']==old.get('geometry_id')),None)
    if record is None:record=owned[0] if owned else None
    if row is not None and not (old and old.get('geometry_id')) and record and len(record['data'].get('sections',[]))>=200:record=None
    data=deepcopy(record['data']) if record else dict(sections=[],heights={},service_kind=kind)
    data.setdefault('service_item_history',[]).append(dict(action=capture['operation'],item=deepcopy(old),saved_at=datetime.now(timezone.utc).isoformat()))
    sid=old.get('section_id') if old and old.get('geometry_id') else key[4:]
    if row is None:
        data['sections']=[section for section in data['sections'] if section['id']!=sid]
        if old.get('finish_kind') and not any(r['key']!=key and r.get('finish_kind')==old['finish_kind'] and r.get('finish_wall_kind')==old.get('finish_wall_kind') and r.get('work_status')!='removed' for r in raw_items(owned)):
            source='wall-finish:'+old['finish_wall_kind']+':'+old['finish_kind']
            data['removed_finish_sources']=sorted(set(data.get('removed_finish_sources',[]))|{source})
    else:
        retain_prices(session,state,editor,[row])
        section=next((section for section in data['sections'] if section['id']==sid),None)
        if section is None:section=dict(id=sid,shape='line',count='1',operation='add');data['sections'].append(section)
        section.update(reference=row['reference'],item_schedule={k:v for k,v in row.items() if k not in ('key','geometry_id','section_id','quantity_display','total_display')})
    params=dict(pid=state['project']['id'],uid=uid,lid=level['id'],kind=kind,data=json.dumps(data),gid=record['id'] if record else None,sid=str(uuid.uuid4()),label=KINDS[kind]+' schedule')
    if record:session.execute(text("UPDATE protrade_boq_geometry SET data=CAST(:data AS jsonb),revision=revision+1,updated_at=CURRENT_TIMESTAMP WHERE id=:gid AND project_id=:pid AND user_id=:uid AND node_id=:lid AND data->>'service_kind'=:kind"),params)
    else:session.execute(text('INSERT INTO protrade_boq_geometry(project_id,user_id,node_id,structural_id,label,data) VALUES(:pid,:uid,:lid,CAST(:sid AS uuid),:label,CAST(:data AS jsonb))'),params)
    if row:guard_duplicates(session,params['pid'],uid,level['id'],selected_kind=kind,selected_reference=row['reference'])
    return True


def retain_prices(session,state,editor,rows):
    # Reuse the existing shop/category price capture; individual overrides never rewrite common prices.
    from .boq_working_prices import save_price
    from types import SimpleNamespace
    for row in rows:
        if row.get('work_status')!='new' or row.get('rate') in ('',None):continue
        if not any(item_name(p['description'])==item_name(row['description']) and canonical_unit(p['unit'])==canonical_unit(row['unit']) for p in editor['prices']):
            price=save_price(SimpleNamespace(id=state['project']['shop_id']),dict(category=editor['kind'],description=row['description'],unit=row['unit'],material_rate=row['rate'],labour_rate='0'))
            row.update(price_source=price['source_key'],rate_override=False)
            editor['prices'].append(dict(description=row['description'],unit=row['unit'],rate=price['total_rate'],source=price['source_key']))
        else:
            match=next((p for p in editor['prices'] if item_name(p['description'])==item_name(row['description']) and canonical_unit(p['unit'])==canonical_unit(row['unit'])),None)
            if match and match['rate'] in ('',None):
                price=save_price(SimpleNamespace(id=state['project']['shop_id']),dict(category=editor['kind'],description=row['description'],unit=match['unit'],source_key=match['source'],material_rate=row['rate'],labour_rate='0'))
                match.update(rate=price['total_rate'],source=price['source_key']);row.update(price_source=price['source_key'],rate_override=False)
            elif match and not row.get('price_source'):row['price_source']=match['source']


def save_all(session,state,uid,block,level,kind,capture,confirmed):
    editor=model(session,state,uid,block,level,kind);rows=merge(editor,capture)
    if rows==editor['rows']:return False
    retain_prices(session,state,editor,rows)
    pid=state['project']['id'];lid=level['id'];owned=records(session,state,uid,level,kind)
    updates={r['id']:deepcopy(r['data']) for r in owned};fallback=owned[0]['id'] if owned else None
    for row in rows:
        gid=row.get('geometry_id',fallback);data=updates.setdefault(gid,dict(sections=[],heights={},service_kind=kind));sid=row.get('section_id') or row['key'][4:]
        section=next((s for s in data['sections'] if s['id']==sid),None)
        if section is None:section=dict(id=sid,shape='line',count='1',operation='add');data['sections'].append(section)
        before=deepcopy({k:v for k,v in section.items() if k!='history'})
        section.update(reference=row['reference'],item_schedule={k:v for k,v in row.items() if k not in ('key','geometry_id','section_id','quantity_display','total_display')})
        if before!=section:section.setdefault('history',[]).append(before)
    for gid,data in updates.items():
        params=dict(pid=pid,uid=uid,lid=lid,gid=gid,data=json.dumps(data),sid=str(uuid.uuid4()),label=KINDS[kind]+' schedule')
        if gid:session.execute(text('UPDATE protrade_boq_geometry SET data=CAST(:data AS jsonb),revision=revision+1,updated_at=CURRENT_TIMESTAMP WHERE id=:gid AND project_id=:pid AND user_id=:uid'),params)
        else:session.execute(text('INSERT INTO protrade_boq_geometry(project_id,user_id,node_id,structural_id,label,data) VALUES(:pid,:uid,:lid,CAST(:sid AS uuid),:label,CAST(:data AS jsonb))'),params)
    guard_duplicates(session,pid,uid,lid)
    return True

def guard_duplicates(session,pid,uid,lid,side='basic',selected_kind=None,selected_reference=None):
    schedules=session.execute(text("SELECT data FROM protrade_boq_geometry WHERE project_id=:pid AND user_id=:uid AND node_id=:lid AND data ? 'service_kind'"),dict(pid=pid,uid=uid,lid=lid)).mappings()
    items={};sources={}
    for record in schedules:
        kind=record['data']['service_kind']
        if selected_kind and kind!=selected_kind:continue
        for section in record['data'].get('sections',[]):
            item=section.get('item_schedule',{})
            if item.get('work_status')=='new' and not placeholder(item) and (selected_reference is None or item.get('reference')==selected_reference):
                items[(kind,item_name(item.get('description','')),canonical_unit(item.get('unit','')))]=item.get('reference','Item')
                if item.get('price_source'):sources[(kind,item['price_source'],canonical_unit(item.get('unit','')))]=item.get('reference','Item')
    direct=session.execute(text("SELECT c.description,c.material_spec,c.unit,c.price_list_source,n.name,n.component_category FROM protrade_project_cost_item c JOIN protrade_project_node n ON n.id=c.component_id AND n.project_id=c.project_id AND n.user_id=c.user_id WHERE c.project_id=:pid AND c.user_id=:uid AND n.parent_id=:lid"),dict(pid=pid,uid=uid,lid=lid)).mappings()
    from .project_boq_catalog import component_catalogue_category
    for row in direct:
        category=component_catalogue_category(row['name'],row['component_category'])
        kind=category if category in KINDS else row['name'].strip().casefold()
        source_key=(kind,str(row['price_list_source'] or ''),canonical_unit(row['unit']))
        if source_key in sources:raise ValueError(sources[source_key]+': this Price List item is already covered by the other costing schedule. Reconcile it before adding another charge.')
        for description in (row['description'],row['material_spec']):
            key=(kind,item_name(description),canonical_unit(row['unit']))
            if key in items:raise ValueError(items[key]+': the same work is already in '+('Additional Cost' if side=='basic' else 'Basic Cost')+'. Reconcile that line before saving another charge.')
