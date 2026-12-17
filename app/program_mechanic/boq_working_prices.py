"""BOQ-only view of the existing owned Unified Price List; no schema changes."""
import re
from flask import abort, jsonify, render_template, request
from flask_login import current_user, login_required
from sqlalchemy import text
from sqlalchemy.exc import IntegrityError
from app.extensions import db
from .project_boq import load_shop_activity_catalogue
from .project_boq_catalog import COMPONENT_CATEGORY_LABELS
from .boq_activity_codes import COMPONENT_PREFIXES, COMPONENT_LETTERS
from .boq_dynamic_prices import UNIT_IDS
from app.protrade_boq_catalog import decimal_value, UNITS, component_work_items_for


MAX_DESCRIPTION_LENGTH=4000

def save_price(shop,payload=None):
    uid=int(current_user.id);payload=request.form if payload is None else payload
    db.session.execute(text('SELECT id FROM mech_shops WHERE id=:sid AND user_id=:uid FOR UPDATE'),dict(sid=shop.id,uid=uid))
    category=payload.get('category','');name=' '.join(payload.get('description','').split());unit=payload.get('unit','')
    if category not in COMPONENT_CATEGORY_LABELS or not name or len(name)>MAX_DESCRIPTION_LENGTH or unit not in UNITS:raise ValueError('Select a Component and Unit, and enter an Item name.')
    source=payload.get('source_key','');groups=load_shop_activity_catalogue(uid,shop.id,session=db.session,include_items=True,complete_components=True)
    definition=next((item for group in groups if group['category']==category for item in group['items'] if item['source_key']==source),None)
    if source and definition is None:raise ValueError('Select an Item in this Component.')
    existing=None
    if source.startswith('boq:'):
        existing=db.session.execute(text('SELECT * FROM protrade_boq_items WHERE id=:id AND user_id=:uid AND shop_id=:sid'),dict(id=int(source[4:]),uid=uid,sid=shop.id)).mappings().first()
        if not existing:abort(404)
    material=payload.get('material_rate','').strip();labour=payload.get('labour_rate','').strip()
    if not material and not labour and existing and existing['combined_rate'] is not None:
        mr=lr=None;combined=existing['combined_rate']
    else:
        if not material or not labour:raise ValueError('Enter Material and Labour Rates; use 0 where applicable.')
        mr=decimal_value(material);lr=decimal_value(labour);combined=None
    if existing:code=existing['code']
    elif definition:code=definition['code']
    else:
        prefix=COMPONENT_PREFIXES[category];stem=prefix+'-'+COMPONENT_LETTERS[prefix]
        codes=set(db.session.execute(text('SELECT code FROM protrade_boq_items WHERE user_id=:uid AND shop_id=:sid UNION SELECT a.activity_code FROM protrade_project_activity a JOIN protrade_project_boq p ON p.id=a.project_id AND p.user_id=a.user_id WHERE p.user_id=:uid AND p.shop_id=:sid'),dict(uid=uid,sid=shop.id)).scalars())
        codes.update(item['code'] for item in component_work_items_for(category))
        number=max((int(match.group(1)) for entry in codes if (match:=re.fullmatch(re.escape(stem)+r'([0-9]{2})',entry or ''))),default=0)+1
        if number>99:raise ValueError('This Component has no available Item codes.')
        code=f'{stem}{number:02d}'
    params=dict(uid=uid,sid=shop.id,category=category,name=name,unit=unit,unit_id=UNIT_IDS[unit],mr=mr,lr=lr,cr=combined,code=code,id=existing['id'] if existing else 0,check_name=existing is None or existing['description'].strip().casefold()!=name.casefold() or existing['unit']!=unit)
    duplicate=db.session.execute(text(r"SELECT id FROM protrade_boq_items WHERE user_id=:uid AND shop_id=:sid AND id<>:id AND unit=:unit AND (code=:code OR (:check_name AND trade=:category AND lower(trim(regexp_replace(description,'\s+',' ','g')))=lower(:name)))"),params).scalar()
    if duplicate:raise ValueError('This Item already exists. Select it to edit its rates.')
    if existing:
        db.session.execute(text('UPDATE protrade_boq_items SET description=:name,unit=:unit,unit_id=:unit_id,material_rate=:mr,labour_rate=:lr,combined_rate=:cr WHERE id=:id AND user_id=:uid AND shop_id=:sid'),params);iid=existing['id']
    else:
        iid=db.session.execute(text('INSERT INTO protrade_boq_items(user_id,shop_id,trade,code,description,unit,unit_id,quantity,material_rate,labour_rate,combined_rate,created_at) VALUES(:uid,:sid,:category,:code,:name,:unit,:unit_id,1,:mr,:lr,:cr,CURRENT_TIMESTAMP) RETURNING id'),params).scalar_one()
    return dict(source_key='boq:'+str(iid),code=code,name=name,unit=unit,material_rate=str(mr) if mr is not None else None,labour_rate=str(lr) if lr is not None else None,total_rate=str(combined if combined is not None else mr+lr))


def workspace(shop):
    if request.method=='POST':
        try:
            item=save_price(shop);db.session.commit();return jsonify(saved=True,item=item)
        except (ValueError,KeyError,TypeError,IntegrityError) as exc:
            db.session.rollback();return jsonify(error='Unable to save this Item. Check for an existing Item.' if isinstance(exc,IntegrityError) else str(exc)),400
    groups=load_shop_activity_catalogue(int(current_user.id),shop.id,session=db.session,include_items=True,complete_components=True)
    return render_template('program_mechanic/boq_working_price_list.html',shop=shop,groups=groups,units=UNITS)


def register_routes(bp):
    @bp.route('/mechanic/boq-prices/<int:shop_id>/save',methods=['POST'],endpoint='boq_working_price_save')
    @login_required
    def save(shop_id):
        from app.models.mechanic import MechShop
        shop=MechShop.query.filter_by(id=shop_id,user_id=current_user.id,trade='boq').first()
        if not shop:abort(404)
        return workspace(shop)
