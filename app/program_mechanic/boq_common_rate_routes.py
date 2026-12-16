"""Confirmed common UPL changes and atomic rate recalculation of saved Basic Cost."""
from copy import deepcopy
from decimal import Decimal
from datetime import datetime,timezone
import json,uuid
from flask import request,jsonify,abort,url_for
from flask_login import current_user,login_required
from sqlalchemy import text
from sqlalchemy.exc import IntegrityError
from werkzeug.datastructures import MultiDict
from app.extensions import db
from .boq_common_rates import resolve,records,MATERIALS,material


def register_routes(bp):
    @bp.route('/mechanic/project-boq/<int:project_id>/common-rates',methods=['POST'],endpoint='project_boq_common_rates')
    @login_required
    def apply(project_id):
        from app.models.mechanic import MechShop
        from .project_boq import compute_project_state,parse_decimal,load_shop_activity_catalogue
        from .boq_working_prices import save_price
        from .boq_basic_costing import saved_records,structural,cost_part,PARTS
        uid=int(current_user.id)
        try:
            owner=db.session.execute(text('SELECT p.shop_id FROM protrade_project_boq p JOIN mech_shops s ON s.id=p.shop_id AND s.user_id=p.user_id WHERE p.id=:pid AND p.user_id=:uid'),dict(pid=project_id,uid=uid)).mappings().first()
            if not owner:abort(404)
            db.session.execute(text('SELECT id FROM mech_shops WHERE id=:sid AND user_id=:uid FOR UPDATE'),dict(sid=owner['shop_id'],uid=uid)).one()
            db.session.execute(text('SELECT id FROM protrade_project_boq WHERE id=:pid AND user_id=:uid FOR UPDATE'),dict(pid=project_id,uid=uid)).one()
            if request.content_length and request.content_length>50000:raise ValueError('Rate changes are too large.')
            payload=request.get_json()
            if not isinstance(payload,dict) or payload.get('confirmed') is not True:raise ValueError('Confirm common rate changes and project-wide recalculation.')
            try:bid=int(request.args.get('block_id',''));lid=int(request.args.get('level_id',''))
            except ValueError:abort(404)
            state=compute_project_state(project_id,uid,session=db.session)
            block=next((b for b in state['blocks'] if b['id']==bid),None)
            if not block or not any(l['id']==lid for l in block['levels']):abort(404)
            current=resolve(db.session,project_id,uid,owner['shop_id'])
            if payload.get('expected')!={key:dict(rate=p['rate'],source=p['source']) for key,p in current.items()}:raise ValueError('Common rates changed. Reopen the workspace before applying changes.')
            values=payload.get('rates')
            if not isinstance(values,dict) or set(values)!=set(MATERIALS):raise ValueError('Invalid common rates.')
            previous=records(db.session,project_id,uid);mapping=deepcopy(previous[0]['data']['basic_rates'].get('sources',{})) if previous else {}
            shop=MechShop.query.filter_by(id=owner['shop_id'],user_id=uid).one()
            groups=load_shop_activity_catalogue(uid,shop.id,session=db.session,include_items=True,complete_components=True)
            for key,entry in values.items():
                if not isinstance(entry,dict):raise ValueError('Invalid material rate.')
                raw=entry.get('rate','');source=entry.get('source','')
                if raw in ('',None):
                    if source:raise ValueError('Enter a rate for the selected Price List item.')
                    continue
                rate=parse_decimal(raw)
                if rate is None or rate>Decimal('999999999999.99'):raise ValueError('Enter valid non-negative common rates.')
                option=next((p for p in current[key]['choices'] if p['source_key']==source),None)
                if source and option is None:raise ValueError('Select an owned applicable Price List item.')
                if option and Decimal(str(option['effective_rate']))==rate:
                    mapping[key]=source;continue
                if option:
                    # Preserve source identity/trade/Unit even for prices absent from catalogue presentation.
                    db.session.execute(text('UPDATE protrade_boq_items SET combined_rate=:rate,material_rate=NULL,labour_rate=NULL WHERE id=:iid AND user_id=:uid AND shop_id=:sid'),dict(rate=rate,iid=int(source.split(':',1)[1]),uid=uid,sid=shop.id))
                    mapping[key]=source;continue
                category=next((g['category'] for g in groups if any(i['source_key']==source for i in g['items'])),None) if source else MATERIALS[key]['category']
                if not category:raise ValueError('This legacy rate needs a catalogue association before editing.')
                name=option['description'] if option else MATERIALS[key]['name']
                result=save_price(shop,MultiDict(dict(category=category,description=name,unit=MATERIALS[key]['unit'].replace('m3','m'+chr(179)).replace('m2','m'+chr(178)),material_rate=str(rate),labour_rate='0',source_key=source)))
                mapping[key]=result['source_key']
            data=deepcopy(previous[0]['data']) if previous else {}
            data.setdefault('basic_rate_history',[]).append(dict(saved_at=datetime.now(timezone.utc).isoformat(),previous={key:dict(rate=p['rate'],source=p['source'],price=next((v for v in p['choices'] if v['source_key']==p['source']),None)) for key,p in current.items()}))
            data['basic_rates']=dict(sources=mapping)
            params=dict(pid=project_id,uid=uid,bid=bid,data=json.dumps(data))
            if previous:db.session.execute(text('UPDATE protrade_boq_geometry SET data=CAST(:data AS jsonb),revision=revision+1,updated_at=CURRENT_TIMESTAMP WHERE id=:gid AND project_id=:pid AND user_id=:uid'),dict(params,gid=previous[0]['id']))
            else:db.session.execute(text("INSERT INTO protrade_boq_geometry(project_id,user_id,node_id,structural_id,label,data) VALUES(:pid,:uid,:bid,CAST(:sid AS uuid),'Common BOQ rate sources',CAST(:data AS jsonb))"),dict(params,sid=str(uuid.uuid4())))
            db.session.expire_all();common=resolve(db.session,project_id,uid,owner['shop_id'])
            for record in saved_records(db.session,project_id,uid):
                node=state['nodes_by_id'].get(record['node_id'])
                if not node or node['node_type']!='level':raise ValueError('A saved Basic Cost has an unresolved Level association.')
                saved=deepcopy(record['data']);old=deepcopy(saved['basic_cost']);saved.setdefault('basic_cost_history',[]).append(deepcopy(old))
                known=[c for c in state['cost_items'] if c.get('level_id')==record['node_id'] and not c.get('basic_cost') and structural(c,state['nodes_by_id'])]
                allocations=old.get('constituents');entries=allocations or {None:old}
                for part,entry in entries.items():
                    total=Decimal(0);pending=False
                    for row in entry['rows']:
                        key=row.get('common_material') or material(row['description'])
                        override=entry.get('overrides',{}).get(row['key'],{})
                        if key and override.get('rate') in ('',None):
                            row['rate_raw']=common[key]['rate'] or '';row['provisional']=row.get('provisional',False) or common[key]['provisional'];row['common_material']=key;row['rate_basis']='Established provisional rate' if common[key]['provisional'] else 'Common Unified Price List rate'
                        quantity=parse_decimal(row.get('quantity_raw'));rate=parse_decimal(row.get('rate_raw'))
                        row['amount']=str(quantity*rate) if quantity is not None and rate is not None else '0'
                        if abs(Decimal(row['amount']))>Decimal('1e18'):raise ValueError('Calculated amount exceeds the estimate limit.')
                        total+=Decimal(row['amount']);pending|=quantity is None or rate is None and quantity!=0
                    prior=sum((c.get('amount_exact') or Decimal(0) for c in known if not part or cost_part(c,state['nodes_by_id'])==part or part=='foundation_columns' and cost_part(c,state['nodes_by_id'])=='columns'),Decimal(0))
                    entry['amount_exact']=str(max(total,prior) if pending and not any(r.get('scoped_construction') for r in entry['rows']) else total);entry['saved_at']=datetime.now(timezone.utc).isoformat();entry['common_rate_sources']={key:dict(source=p['source'],rate=p['rate']) for key,p in common.items()}
                if allocations:
                    assigned=sum((Decimal(e['amount_exact']) for e in allocations.values()),Decimal(0))
                    part_names=PARTS[0 if node.get('construction_level')==0 else 1]
                    pending=set(allocations)!=set(part_names) or any(r.get('quantity_raw') is None or r.get('rate_raw') in ('',None) for e in allocations.values() for r in e['rows'])
                    balance=Decimal(old.get('unallocated_amount','0')) if pending else Decimal(0)
                    old.update(amount_exact=str(assigned+balance),unallocated_amount=str(balance),rows=[r for e in allocations.values() for r in e['rows']])
                old['saved_at']=datetime.now(timezone.utc).isoformat();saved['basic_cost']=old
                db.session.execute(text('UPDATE protrade_boq_geometry SET data=CAST(:data AS jsonb),revision=revision+1,updated_at=CURRENT_TIMESTAMP WHERE id=:gid AND project_id=:pid AND user_id=:uid'),dict(pid=project_id,uid=uid,gid=record['id'],data=json.dumps(saved)))
            db.session.execute(text('UPDATE protrade_project_boq SET updated_at=CURRENT_TIMESTAMP WHERE id=:pid AND user_id=:uid'),dict(pid=project_id,uid=uid));db.session.commit()
            return jsonify(saved=True,redirect=url_for('mechanic_bp.project_boq_basic_cost',project_id=project_id,block_id=bid,level_id=lid,part=request.args.get('part')))
        except (ValueError,TypeError,KeyError,IntegrityError) as exc:
            db.session.rollback();return jsonify(error='Unable to update common rates. Resolve any duplicate Price List association.' if isinstance(exc,IntegrityError) else str(exc)),400
