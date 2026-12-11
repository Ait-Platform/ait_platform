"""Permanent units and transaction capture in the existing Unified Price List."""
from decimal import Decimal
from sqlalchemy import text

# Append identifiers only. Never renumber or infer identity from a display label.
UNIT_IDS = {'Each':'UNIT-001','m':'UNIT-002','m\u00b2':'UNIT-003','m\u00b3':'UNIT-004',
            'Hour':'UNIT-005','Hours':'UNIT-006','Days':'UNIT-007','kg':'UNIT-008','t':'UNIT-009',
            'Loads':'UNIT-010','Sum':'UNIT-011','Item':'UNIT-012','Bags':'UNIT-013','Litres':'UNIT-014'}

def activity_price_options(options, activity_code, category=None, linked_sources=()):
    """Scope already shop-owned choices; unassigned rows belong only to their own code."""
    return sorted((item for item in options
                   if (item.get('source_key') and item['source_key'] in linked_sources) or ((item.get('parent_activity_code') == activity_code
                       or (not item.get('parent_activity_code') and item.get('code') == activity_code))
                   and (category is None or item.get('trade',item.get('category')) == category))),
                  key=lambda item: (item.get('description','').casefold(),item.get('unit','').casefold()))


def capture_price(sess, user_id, shop_id, project_id, component_id, activity_id, description, unit, rate, existing_code=None):
    """Caller commits price and costing together; shop lock serialises identities/rates."""
    if unit not in UNIT_IDS or not rate.is_finite() or rate < 0 or rate > Decimal('999999999999.99'):
        raise ValueError('Select a registered unit and a valid non-negative rate.')
    description = ' '.join(description.split())
    if not description or len(description) > 255:
        raise ValueError('Enter a description of up to 255 characters.')
    owner = sess.execute(text('SELECT id FROM mech_shops WHERE id=:sid AND user_id=:uid FOR UPDATE'),dict(sid=shop_id,uid=user_id)).scalar()
    if owner is None:
        raise ValueError('Shop not found.')
    activity = sess.execute(text('''SELECT a.activity_code,a.category FROM protrade_project_activity a
        JOIN protrade_project_boq p ON p.id=a.project_id AND p.user_id=a.user_id
        WHERE a.id=:aid AND a.project_id=:pid AND a.component_id=:cid AND a.user_id=:uid AND p.shop_id=:sid'''),
        dict(aid=activity_id,pid=project_id,cid=component_id,uid=user_id,sid=shop_id)).mappings().first()
    if not activity:
        raise ValueError('Activity not found in this shop.')
    parent, category = activity['activity_code'], activity['category']
    params=dict(uid=user_id,sid=shop_id,parent=parent,trade=category,name=description,key=description.lower(),unit=unit,unit_id=UNIT_IDS[unit],rate=rate)
    found=sess.execute(text(r'''SELECT code FROM protrade_boq_items WHERE user_id=:uid AND shop_id=:sid AND trade=:trade
        AND (activity_code=:parent OR (activity_code IS NULL AND code=:parent))
        AND lower(trim(regexp_replace(description,'\s+',' ','g')))=:key
        ORDER BY activity_code NULLS LAST,id LIMIT 1'''),params).scalar()
    if existing_code:
        if found and found != existing_code:
            raise ValueError('This description already belongs to another Item Code in this activity.')
        code=existing_code
        params['code']=code
        sess.execute(text("UPDATE protrade_boq_items SET description=:name WHERE user_id=:uid AND shop_id=:sid AND trade=:trade AND code=:code"),params)
    elif found:
        code=found
    else:
        codes=set(sess.execute(text('SELECT code FROM protrade_boq_items WHERE user_id=:uid AND shop_id=:sid'),params).scalars().all())
        sequence=1
        while f'{parent}-{sequence:03d}' in codes:
            sequence+=1
        code=f'{parent}-{sequence:03d}'
        if len(code)>50:
            raise ValueError('The activity code is too long to generate a permanent item code.')
    params['code']=code
    row=sess.execute(text('''INSERT INTO protrade_boq_items
        (user_id,shop_id,trade,code,description,unit,unit_id,activity_code,quantity,combined_rate,material_rate,labour_rate,created_at)
        VALUES (:uid,:sid,:trade,:code,:name,:unit,:unit_id,:parent,1,:rate,NULL,NULL,CURRENT_TIMESTAMP)
        ON CONFLICT (shop_id,trade,code,unit) DO UPDATE
          SET combined_rate=EXCLUDED.combined_rate,material_rate=NULL,labour_rate=NULL,
              unit_id=EXCLUDED.unit_id,activity_code=protrade_boq_items.activity_code
          WHERE protrade_boq_items.user_id=EXCLUDED.user_id
        RETURNING id,code,unit_id'''),params).mappings().first()
    if not row:
        raise ValueError('Price item owner mismatch.')
    return dict(row,source_key='boq:'+str(row['id']))
