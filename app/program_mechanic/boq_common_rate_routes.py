"""Confirmed project material prices; retained costing amounts are never recalculated."""
from copy import deepcopy
from decimal import Decimal
from datetime import datetime,timezone
import json,uuid
from flask import request,jsonify,abort,url_for
from flask_login import current_user,login_required
from sqlalchemy import text
from sqlalchemy.exc import SQLAlchemyError
from app.extensions import db
from .boq_common_rates import resolve,records,MATERIALS,material


def register_routes(bp):
    @bp.route('/mechanic/project-boq/<int:project_id>/common-rates',methods=['POST'],endpoint='project_boq_common_rates')
    @login_required
    def apply(project_id):
        from .project_boq import compute_project_state,parse_decimal
        from .boq_basic_costing import saved_records
        uid=int(current_user.id)
        try:
            owner=db.session.execute(text('SELECT p.shop_id FROM protrade_project_boq p JOIN mech_shops s ON s.id=p.shop_id AND s.user_id=p.user_id WHERE p.id=:pid AND p.user_id=:uid'),dict(pid=project_id,uid=uid)).mappings().first()
            if not owner:abort(404)
            db.session.execute(text('SELECT id FROM mech_shops WHERE id=:sid AND user_id=:uid FOR UPDATE'),dict(sid=owner['shop_id'],uid=uid)).one()
            db.session.execute(text('SELECT id FROM protrade_project_boq WHERE id=:pid AND user_id=:uid FOR UPDATE'),dict(pid=project_id,uid=uid)).one()
            if request.content_length and request.content_length>50000:raise ValueError('Rate changes are too large.')
            payload=request.get_json()
            if not isinstance(payload,dict) or payload.get('confirmed') is not True:raise ValueError('Confirm applying material prices across this project.')
            try:bid=int(request.args.get('block_id',''));lid=int(request.args.get('level_id',''))
            except ValueError:abort(404)
            state=compute_project_state(project_id,uid,session=db.session,include_output_support=False,measurements_only=True)
            block=next((b for b in state['blocks'] if b['id']==bid),None)
            if not block or not any(l['id']==lid for l in block['levels']):abort(404)
            current=resolve(db.session,project_id,uid,owner['shop_id'])
            if payload.get('expected')!={key:dict(rate=p['rate'],source=p['source']) for key,p in current.items()}:raise ValueError('Common rates changed. Reopen Costing before applying changes.')
            values=payload.get('rates')
            if not isinstance(values,dict) or not values or set(values)-set(MATERIALS):raise ValueError('Invalid common rates.')
            previous=records(db.session,project_id,uid)
            data=deepcopy(previous[0]['data']) if previous else {}
            settings=data.setdefault('basic_rates',{});mapping=settings.setdefault('sources',{});prices=settings.setdefault('prices',{});changed=set()
            for key,entry in values.items():
                if not isinstance(entry,dict):raise ValueError('Invalid material rate.')
                raw=entry.get('rate','');source=entry.get('source','')
                if raw in ('',None):
                    if source:raise ValueError('Enter a rate for the selected Price List item.')
                    continue  # A blank never deletes an existing price.
                rate=parse_decimal(raw)
                if rate is None or rate>Decimal('999999999999.99'):raise ValueError('Enter valid non-negative common rates.')
                if source and source!=current[key]['source'] and not any(p['source_key']==source for p in current[key]['choices']):raise ValueError('Select an owned applicable Price List item.')
                if rate==parse_decimal(current[key]['rate']) and source==current[key]['source']:continue
                prices[key]=str(rate);mapping[key]=source;changed.add(key)
            if changed:
                data.setdefault('basic_rate_history',[]).append(dict(saved_at=datetime.now(timezone.utc).isoformat(),previous={key:dict(rate=p['rate'],source=p['source']) for key,p in current.items()},changed=sorted(changed)))
                params=dict(pid=project_id,uid=uid,bid=bid,data=json.dumps(data))
                if previous:db.session.execute(text('UPDATE protrade_boq_geometry SET data=CAST(:data AS jsonb),revision=revision+1,updated_at=CURRENT_TIMESTAMP WHERE id=:gid AND project_id=:pid AND user_id=:uid'),dict(params,gid=previous[0]['id']))
                else:db.session.execute(text("INSERT INTO protrade_boq_geometry(project_id,user_id,node_id,structural_id,label,data) VALUES(:pid,:uid,:bid,CAST(:sid AS uuid),'Common BOQ rate sources',CAST(:data AS jsonb))"),dict(params,sid=str(uuid.uuid4())))
                for record in saved_records(db.session,project_id,uid):
                    saved=deepcopy(record['data']);basic=saved['basic_cost'];entries=basic.get('constituents') or {'legacy':basic}
                    for entry in entries.values():
                        if any((row.get('common_material') or material(row.get('description'))) in changed for row in entry.get('rows',[])):entry['requires_regeneration']=True
                    basic['requires_regeneration']=any(entry.get('requires_regeneration',False) for entry in entries.values())
                    if saved!=record['data']:db.session.execute(text('UPDATE protrade_boq_geometry SET data=CAST(:data AS jsonb),revision=revision+1,updated_at=CURRENT_TIMESTAMP WHERE id=:gid AND project_id=:pid AND user_id=:uid'),dict(pid=project_id,uid=uid,gid=record['id'],data=json.dumps(saved)))
                db.session.execute(text('UPDATE protrade_project_boq SET updated_at=CURRENT_TIMESTAMP WHERE id=:pid AND user_id=:uid'),dict(pid=project_id,uid=uid))
            db.session.commit()
            return jsonify(saved=True,changed=sorted(changed),redirect=url_for('mechanic_bp.project_boq_basic_cost',project_id=project_id,block_id=bid,level_id=lid,part=request.args.get('part')))
        except (ValueError,TypeError,KeyError,SQLAlchemyError) as exc:
            db.session.rollback();return jsonify(error='Common rate save could not be confirmed. Reopen Costing before retrying.' if isinstance(exc,SQLAlchemyError) else str(exc)),400
