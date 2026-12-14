"""Materialise new BOQ activity definitions in the existing Unified Price List."""
import re
from sqlalchemy import text
from .boq_dynamic_prices import UNIT_IDS

COMPONENT_PREFIXES={'foundation':'FND','earthworks':'EWK','column':'COL','beam':'BEM','slab':'SLB',
    'retaining_wall':'RTW','roofing':'ROF','masonry':'MSN','finishes':'FIN','plumbing':'PLM',
    'electrical':'ELC','general':'GEN','windows':'WIN','doors':'DOR','waterproofing':'WPI','external':'EXT'}
COMPONENT_LETTERS={'GEN':'P','EWK':'E','FND':'F','COL':'C','BEM':'B','SLB':'S','RTW':'R','ROF':'R',
    'MSN':'M','FIN':'F','PLM':'P','ELC':'E','CMP':'C','WIN':'W','DOR':'D','WPI':'W','EXT':'E'}
FOUNDATION_ACTIVITIES={
    'FND-F01':('Trench excavation',('trench excavation','excavate trenches','excavate foundations','foundation trench excavation')),
    'FND-F02':('Concrete strip foundations',('concrete strip foundations','strip foundation concrete','strip footing concrete','concrete strip footings','foundation concrete','place concrete')),
    'FND-F03':('Column bases',('column bases','column base concrete','column foundations','isolated column bases')),
    'FND-F04':('Reinforcement',('reinforcement','reinforcement steel','foundation reinforcement','foundation reinforcement steel')),
    'FND-F05':('Formwork',('formwork','foundation formwork','shuttering')),
    'FND-F06':('Backfilling',('backfilling','backfill','backfill around foundations','foundation backfilling')),
}
COMPONENT_NAMES={'earthworks':'EWK','foundation footings':'FND','foundation':'FND','foundations':'FND','footings':'FND',
    'columns':'COL','column':'COL','beams':'BEM','beam':'BEM','beams lintels':'BEM','floor slabs':'SLB','floor slab':'SLB',
    'slabs floors':'SLB','slabs':'SLB','retaining walls':'RTW','retaining wall':'RTW','roofing':'ROF','roof level':'ROF','roofing ceilings':'ROF','general works':'GEN','general':'GEN'}


def component_prefix(category,name):
    return COMPONENT_PREFIXES.get(category) or COMPONENT_NAMES.get(re.sub(r'[^a-z0-9]+',' ',name.casefold()).strip(),'CMP')


def foundation_activity_code(name):
    normal=re.sub(r'[^a-z0-9]+',' ',name.casefold()).strip()
    return next((code for code,(_,aliases) in FOUNDATION_ACTIVITIES.items() if normal in aliases),None)


def materialise_component_activity(session,uid,shop_id,pid,cid,item):
    """Caller holds the owned shop lock, then component lock. Never recode saved rows."""
    template=str(item.get('source_key','')).startswith('template:')
    generic=bool(re.fullmatch(r'BOQ-STD(?:-\d+)?',item.get('code','')))
    component_code=any(re.fullmatch(re.escape(value)+r'-(?:[A-Z])?\d+',item.get('code','')) for value in set(COMPONENT_PREFIXES.values())|{'CMP'})
    if not template and not component_code and not generic:
        return item
    scope=session.execute(text('''SELECT n.component_category,n.name FROM protrade_project_node n
        JOIN protrade_project_boq p ON p.id=n.project_id AND p.user_id=n.user_id
        WHERE n.id=:cid AND n.project_id=:pid AND n.user_id=:uid AND p.shop_id=:sid'''),dict(cid=cid,pid=pid,uid=uid,sid=shop_id)).mappings().first()
    if not scope:raise ValueError('Select an owned shop component.')
    from .project_boq_catalog import component_catalogue_category
    prefix=component_prefix(component_catalogue_category(scope['name'],scope['component_category']),scope['name'])
    letter=COMPONENT_LETTERS[prefix]
    stem=prefix+'-'+letter
    if not template and re.fullmatch(re.escape(stem)+r'[0-9]{2}',item['code']):return item
    if not template and re.fullmatch(re.escape(prefix)+r'-[0-9]+',item['code']):
        raise ValueError('Review the existing numeric activity code before adding another definition.')
    predefined=str(item.get('source_key','')).startswith('template:component:')
    canonical=item['code'] if predefined and re.fullmatch(re.escape(stem)+r'[0-9]{2}',item['code']) else foundation_activity_code(item['name']) if prefix=='FND' else item['code'] if prefix=='GEN' and re.fullmatch(r'GEN-P[0-9]{2}',item['code']) else None
    if canonical:
        definitions=session.execute(text('''SELECT description FROM protrade_boq_items WHERE user_id=:uid AND shop_id=:sid AND code=:code AND activity_code IS NULL
            UNION ALL SELECT a.activity_name FROM protrade_project_activity a JOIN protrade_project_boq p ON p.id=a.project_id AND p.user_id=a.user_id
            WHERE p.shop_id=:sid AND a.user_id=:uid AND a.activity_code=:code'''),dict(uid=uid,sid=shop_id,code=canonical)).scalars().all()
        if any((foundation_activity_code(name)!=canonical if canonical in FOUNDATION_ACTIVITIES else name.strip().casefold()!=item['name'].strip().casefold()) for name in definitions):
            raise ValueError(canonical+' is already assigned to a different activity; review the existing code before continuing.')
    if predefined and not item.get('unit'):
        # Activity selection establishes identity only. A Unit and rate are captured in Item Costing.
        return dict(item,code=canonical,unit='',rate_mode='combined',combined_rate=None,material_rate=None,labour_rate=None)
    params=dict(uid=uid,sid=shop_id,category=item['category'],name=item['name'],unit=item['unit'],prefix=stem+'%',pattern='^'+stem+'[0-9]{2}$',canonical=canonical)
    row=session.execute(text('''SELECT id,code,unit,combined_rate,material_rate,labour_rate
        FROM protrade_boq_items WHERE user_id=:uid AND shop_id=:sid AND trade=:category
        AND activity_code IS NULL AND code LIKE :prefix AND code ~ :pattern AND unit=:unit
        AND ((CAST(:canonical AS text) IS NOT NULL AND code=:canonical) OR (CAST(:canonical AS text) IS NULL AND lower(trim(description))=lower(trim(:name))))
        ORDER BY id LIMIT 1'''),params).mappings().first()
    if not row:
        # Keep previously established activity codes, even if their source was an unsaved template.
        legacy=session.execute(text('''SELECT a.activity_code FROM protrade_project_activity a
            JOIN protrade_project_boq p ON p.id=a.project_id AND p.user_id=a.user_id
            JOIN protrade_project_node n ON n.id=a.component_id AND n.project_id=a.project_id AND n.user_id=a.user_id
            WHERE p.shop_id=:sid AND p.user_id=:uid AND a.activity_code=:code
            AND n.component_category IS NOT DISTINCT FROM :cat LIMIT 1'''),dict(sid=shop_id,uid=uid,code=item['code'],cat=scope['component_category'])).scalar()
        if legacy:
            if generic:raise ValueError('Correct the existing generic activity code before adding another copy.')
            return item
        codes=set(session.execute(text('''SELECT code FROM protrade_boq_items WHERE shop_id=:sid AND user_id=:uid
            UNION SELECT a.activity_code FROM protrade_project_activity a JOIN protrade_project_boq p ON p.id=a.project_id
            WHERE p.shop_id=:sid AND a.user_id=:uid AND p.user_id=:uid'''),dict(sid=shop_id,uid=uid)).scalars())
        sequence=max((int(match.group(1)) for code in codes if (match:=re.fullmatch(re.escape(stem)+r'([0-9]{2})',code or ''))),default=6 if prefix=='FND' else 5 if prefix=='GEN' else 0)+1
        from app.protrade_boq_catalog import component_work_items_for
        reserved=component_work_items_for(component_catalogue_category(scope['name'],scope['component_category']))
        sequence=max(sequence,max((int(entry['code'][-2:]) for entry in reserved),default=0)+1)
        if prefix=='FND':sequence=max(sequence,7)
        if prefix=='GEN':sequence=max(sequence,6)
        if not canonical and sequence>99:
            raise ValueError('The component activity sequence is full; review existing definitions.')
        code=canonical or f'{stem}{sequence:02d}'
        row=session.execute(text('''INSERT INTO protrade_boq_items
            (user_id,shop_id,trade,code,description,unit,unit_id,quantity,combined_rate,material_rate,labour_rate,created_at)
            VALUES(:uid,:sid,:category,:code,:name,:unit,:unit_id,1,:cr,:mr,:lr,CURRENT_TIMESTAMP)
            RETURNING id,code,unit,combined_rate,material_rate,labour_rate'''),dict(params,code=code,unit_id=UNIT_IDS.get(item['unit']),
                cr=item.get('combined_rate'),mr=item.get('material_rate'),lr=item.get('labour_rate'))).mappings().one()
    if canonical and row['code']!=canonical:
        raise ValueError('This activity has an established non-standard code; review it without recoding its records automatically.')
    return dict(item,code=row['code'],source_key='boq:'+str(row['id']),unit=row['unit'],
        rate_mode='combined' if row['combined_rate'] is not None else 'split' if row['material_rate'] is not None or row['labour_rate'] is not None else item['rate_mode'],
        combined_rate=row['combined_rate'],material_rate=row['material_rate'],labour_rate=row['labour_rate'])
