"""Strip-segment selector over existing geometry and working costing records."""
from decimal import Decimal, InvalidOperation
import json
from flask import abort,jsonify,request,url_for
from flask_login import current_user,login_required
from sqlalchemy import text
from werkzeug.datastructures import MultiDict
from werkzeug.exceptions import HTTPException
from app.extensions import db
from .boq_activity_codes import foundation_activity_code
from .project_boq_catalog import component_catalogue_category
from .boq_geometry import context as geometry_context,selected_geometry,bind_cost,schema_ready
from .project_boq import load_shop_price_list_options,parse_decimal
from .boq_dynamic_prices import activity_price_options
from .boq_foundation_report import PROVISIONAL_CONCRETE_RATE

UNIT='m\u00b3'
WARNING='Gross volume. Footing deductions and end allowances have no verified segment relationships in Project Setup.'


def applies(component,item):
    return bool(component and item and component_catalogue_category(component['name'],component.get('component_category'))=='foundation' and foundation_activity_code(item.get('activity_name',''))=='FND-F02')


def empty_slot(cost):
    return not cost.get('geometry_id') and cost.get('quantity_mode')=='manual' and all(cost.get(key) is None for key in ('manual_quantity','description','measurement_id','allowance_factor','sides_count','extra_length_m','extra_width_m','extra_height_m','material_spec','notes'))


def context(session,pid,uid,component,item,costs):
    if not applies(component,item):return dict(strip_costing=None)
    linked={row.get('price_list_source') for row in costs if row.get('price_list_source')}
    project=session.execute(text('SELECT shop_id FROM protrade_project_boq WHERE id=:pid AND user_id=:uid'),dict(pid=pid,uid=uid)).mappings().one()
    prices=activity_price_options(load_shop_price_list_options(uid,project['shop_id'],session=session),item['activity_code'],item['category'],linked)
    prices=[dict(row) for row in prices if row['unit']==UNIT and row.get('effective_rate') is not None]
    from .boq_common_rates import resolve
    common=resolve(session,pid,uid,project['shop_id'])['concrete']
    common_option=next((p for p in common['choices'] if p['source_key']==common['source']),None)
    if common_option and not any(p['source_key']==common_option['source_key'] for p in prices):prices.append(common_option)
    default_price=common_option
    default_rate=common['rate'] or str(PROVISIONAL_CONCRETE_RATE)
    rows=[];unallocated=[]
    relevant=[row for row in costs if row['unit']==UNIT]
    for record in geometry_context(session,pid,uid,component['id'])['geometry_options']:
        if not record.get('capture_source') or record['node_id']!=component.get('parent_id'):continue
        for section in record['sections']:
            if section.get('capture_kind')!='foundation_run':continue
            identifier=section['id'];selected=selected_geometry(record,[identifier]);quantity=selected['gross']['volume'] if selected else None
            if quantity is not None and quantity<=0:quantity=None
            covered=[cost for cost in relevant if cost.get('geometry_id')==record['id'] and (not cost.get('geometry_elements') or identifier in cost['geometry_elements'])]
            editable=[cost for cost in covered if cost.get('geometry_elements')==[identifier] and cost.get('geometry_basis')=='gross' and not cost.get('geometry_quantity_key')]
            existing=editable[0] if len(covered)==len(editable)==1 else None
            blocked=bool(covered and existing is None)
            rows.append(dict(key=str(record['id'])+':'+identifier,geometry_id=record['id'],revision=record['revision'],element_id=identifier,
                segment=section['segment_reference'],quantity=None if quantity is None else str(quantity),basis='gross',warning=WARNING,
                blocked=blocked,cost_id=existing['id'] if existing else None,rate=str(existing['effective_rate']) if existing and existing.get('effective_rate') is not None else default_rate,
                description=(existing.get('description') or item['activity_name']) if existing else item['activity_name'],source=existing.get('price_list_source') if existing and existing.get('effective_rate') is not None else default_price['source_key'] if default_price else '',
                included_cost_ids=[cost['id'] for cost in covered]))
    for cost in relevant:
        if not cost.get('geometry_id') and not (len(costs)==1 and empty_slot(cost)):unallocated.append(cost['id'])
    footprint_order={}
    for saved in session.execute(text("SELECT data FROM protrade_boq_geometry WHERE project_id=:pid AND user_id=:uid AND node_id=:lid AND data ? 'footprint' ORDER BY id"),dict(pid=pid,uid=uid,lid=component['parent_id'])).mappings():
        for segment in saved['data']['footprint'].get('segments',[]):
            footprint_order.setdefault(segment.get('reference'),len(footprint_order))
    rows.sort(key=lambda row:footprint_order.get(row['segment'],len(footprint_order)))
    return dict(strip_costing=dict(rows=rows,prices=prices,unallocated=unallocated,warning=WARNING))


def register_routes(bp):
    @bp.route('/mechanic/project-boq/<int:project_id>/strip-segments/save',methods=['POST'],endpoint='project_boq_strip_segments_save')
    @login_required
    def save(project_id):
        uid=int(current_user.id)
        try:
            if not schema_ready(db.session):raise ValueError('Shared measurements are unavailable.')
            if len(request.form.get('capture_data','').encode())>100000:raise ValueError('Too many selected segments.')
            payload=json.loads(request.form.get('capture_data','{}'));cid=int(request.form.get('component_id') or 0);aid=int(request.form.get('activity_id') or 0)
            if not isinstance(payload,dict) or not isinstance(payload.get('segments'),list) or not 1<=len(payload['segments'])<=500:raise ValueError('Select at least one segment.')
            owner=db.session.execute(text('SELECT p.shop_id FROM protrade_project_boq p JOIN mech_shops s ON s.id=p.shop_id AND s.user_id=p.user_id WHERE p.id=:pid AND p.user_id=:uid'),dict(pid=project_id,uid=uid)).mappings().first()
            if not owner:abort(404)
            db.session.execute(text('SELECT id FROM mech_shops WHERE id=:sid AND user_id=:uid FOR UPDATE'),dict(sid=owner['shop_id'],uid=uid)).one()
            db.session.execute(text('SELECT id FROM protrade_project_boq WHERE id=:pid AND user_id=:uid FOR UPDATE'),dict(pid=project_id,uid=uid)).one()
            component=db.session.execute(text("SELECT id,name,parent_id,component_category FROM protrade_project_node WHERE id=:cid AND project_id=:pid AND user_id=:uid AND node_type='component' FOR UPDATE"),dict(cid=cid,pid=project_id,uid=uid)).mappings().first()
            item=db.session.execute(text('SELECT id,activity_code,activity_name,category,unit FROM protrade_project_activity WHERE id=:aid AND component_id=:cid AND project_id=:pid AND user_id=:uid FOR UPDATE'),dict(aid=aid,cid=cid,pid=project_id,uid=uid)).mappings().first()
            if not applies(component,item):abort(404)
            from .project_boq import DIRECT_COMPONENT_LUMPSUM_CODE
            if db.session.execute(text('SELECT c.id FROM protrade_project_cost_item c JOIN protrade_project_activity a ON a.id=c.activity_id AND a.project_id=c.project_id AND a.user_id=c.user_id WHERE c.project_id=:pid AND c.user_id=:uid AND c.component_id=:cid AND a.activity_code=:code LIMIT 1'),dict(pid=project_id,uid=uid,cid=cid,code=DIRECT_COMPONENT_LUMPSUM_CODE)).scalar():raise ValueError('Review the Component lump sum before adding segment costing.')
            from .boq_foundation_posting import postings
            if any(row['node_id']==component['parent_id'] for row in postings(db.session,project_id,uid)):raise ValueError('A foundation report charge covers this Level. Review that working charge before adding segment costs.')
            from .boq_level_heights import guard_active_level
            guard_active_level(db.session,project_id,uid,component['parent_id'])
            from .project_boq import compute_project_state
            state=compute_project_state(project_id,uid,session=db.session)
            costs=[row for row in state['cost_items_by_component'].get(cid,[]) if row['activity_id']==aid]
            current=context(db.session,project_id,uid,component,item,costs)['strip_costing'];available={row['key']:row for row in current['rows']}
            if current['unallocated']:raise ValueError('This Item has costs without segment links. Resolve its missing segment associations in Project Setup before saving.')
            entries=[];seen=set()
            for entry in payload['segments']:
                if not isinstance(entry,dict):raise ValueError('Invalid segment selection.')
                row=available.get(entry.get('key'))
                if row is None or row['key'] in seen:raise ValueError('Select each saved segment once.')
                seen.add(row['key'])
                if int(entry.get('revision') or 0)!=row['revision']:raise ValueError('Measurements changed. Reopen DC before saving.')
                if row['blocked']:raise ValueError(row['segment']+' is already included in existing costing. Edit or remove that Cost Line first.')
                if row['quantity'] is None:raise ValueError('Complete '+row['segment']+' measurements in Project Setup.')
                rate=parse_decimal(entry.get('rate'))
                if rate is None or rate<0 or rate>Decimal('999999999999.99') or rate!=rate.quantize(Decimal('0.0001')):raise ValueError('Enter a valid rate with up to four decimal places.')
                description=str(row['description'] or item['activity_name']).strip()
                if not description or len(description)>255:raise ValueError('Enter a description of up to 255 characters.')
                source=str(entry.get('source') or '')
                price=next((price for price in current['prices'] if price['source_key']==source),None)
                existing=next((cost for cost in costs if cost['id']==row['cost_id']),None)
                retain=existing and source==(existing.get('price_list_source') or '') and rate==existing.get('effective_rate') and description==(existing.get('description') or item['activity_name'])
                verified=bool(price and rate==Decimal(str(price['effective_rate'])))
                if source and not price:raise ValueError('Select a rate belonging to this shop and Item, or use a provisional rate.')
                rmode='combined';material=labour=None
                if verified and price['rate_mode']=='split':rmode='split';material=price.get('material_rate');labour=price.get('labour_rate')
                elif retain and existing.get('rate_mode')=='split':rmode='split';material=existing.get('material_rate');labour=existing.get('labour_rate')
                notes=(existing.get('notes') or '') if existing else ''
                if WARNING not in notes:notes=(notes+'\n'+WARNING).strip()
                entries.append((row,rate,description,source if verified or retain else None,rmode,material,labour,notes))
            empty_id=costs[0]['id'] if len(costs)==1 and empty_slot(costs[0]) else None
            saved=[]
            for row,rate,description,source,rmode,material,labour,notes in entries:
                params=dict(pid=project_id,uid=uid,cid=cid,aid=aid,unit=UNIT,description=description,rate=rate if rmode=='combined' else None,source=source,notes=notes,rmode=rmode,material=material,labour=labour)
                iid=row['cost_id']
                if iid is None and empty_id is not None:iid=empty_id;empty_id=None
                if iid is not None:
                    db.session.execute(text("UPDATE protrade_project_cost_item SET description=:description,rate_mode=:rmode,combined_rate=:rate,material_rate=:material,labour_rate=:labour,price_list_source=:source,notes=:notes,updated_at=CURRENT_TIMESTAMP WHERE id=:iid AND project_id=:pid AND user_id=:uid AND component_id=:cid AND activity_id=:aid"),dict(params,iid=iid))
                else:
                    iid=db.session.execute(text("INSERT INTO protrade_project_cost_item(project_id,user_id,component_id,activity_id,description,unit,quantity_mode,manual_quantity,rate_mode,combined_rate,material_rate,labour_rate,price_list_source,notes) VALUES(:pid,:uid,:cid,:aid,:description,:unit,'manual',0,:rmode,:rate,:material,:labour,:source,:notes) RETURNING id"),params).scalar_one()
                form=MultiDict([('geometry_id',str(row['geometry_id'])),('geometry_basis','gross'),('geometry_quantity',''),('geometry_elements[]',row['element_id'])])
                bind_cost(db.session,project_id,uid,cid,iid,form);saved.append(iid)
            from .boq_working_state import select_item
            from .boq_foundation_posting import guard_direct_changes
            select_item(db.session,project_id,uid,aid);guard_direct_changes(db.session,project_id,uid,cid)
            db.session.execute(text("UPDATE protrade_project_activity SET unit=:unit WHERE id=:aid AND project_id=:pid AND user_id=:uid AND unit=''"),dict(unit=UNIT,aid=aid,pid=project_id,uid=uid))
            db.session.execute(text('UPDATE protrade_project_boq SET updated_at=CURRENT_TIMESTAMP WHERE id=:pid AND user_id=:uid'),dict(pid=project_id,uid=uid))
            db.session.commit()
            return jsonify(saved=True,redirect=url_for('mechanic_bp.project_boq_hub',project_id=project_id,shop_id=owner['shop_id'],tab='boq_register',component_id=cid))
        except HTTPException as exc:
            db.session.rollback();return jsonify(error=exc.description),exc.code
        except (ValueError,TypeError,KeyError,InvalidOperation) as exc:
            db.session.rollback();return jsonify(error=str(exc)),400
