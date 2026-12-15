"""Common material identities resolving owned Unified Price List entries."""
from decimal import Decimal
from sqlalchemy import text

MATERIALS={
 'concrete':dict(name='Concrete',unit='m3',category='foundation',fallback='1800'),
 'steel':dict(name='Reinforcement steel',unit='kg',category='foundation',fallback='22'),
 'brickwork':dict(name='Brickwork',unit='m3',category='masonry',fallback='2500'),
 'mesh':dict(name='BRC mesh',unit='m2',category='foundation',fallback='65'),
 'formwork':dict(name='Formwork',unit='m2',category='foundation',fallback='450'),
}


def material(description):
    name=' '.join(str(description or '').casefold().split())
    if 'concrete' in name or name in ('strip foundations','column footings','foundation columns','ground-bearing slab','suspended slab'):return 'concrete'
    if 'reinforcement' in name or name=='steel':return 'steel'
    if 'brickwork' in name:return 'brickwork'
    if 'brc' in name or name=='mesh':return 'mesh'
    if 'formwork' in name or 'shuttering' in name:return 'formwork'
    return None


def unit(raw):return str(raw or '').replace('\u00b3','3').replace('\u00b2','2').casefold()


def records(session,pid,uid):
    return [dict(r) for r in session.execute(text("SELECT * FROM protrade_boq_geometry WHERE project_id=:pid AND user_id=:uid AND data ? 'basic_rates' ORDER BY id"),dict(pid=pid,uid=uid)).mappings()]


def resolve(session,pid,uid,sid):
    from .project_boq import load_shop_price_list_options
    options=load_shop_price_list_options(uid,sid,session=session);saved=records(session,pid,uid)
    if len(saved)>1:raise ValueError('Multiple common-rate associations require review.')
    mapping=saved[0]['data']['basic_rates'].get('sources',{}) if saved else {};result={}
    for key,spec in MATERIALS.items():
        choices=[dict(p) for p in options if material(p.get('description'))==key and unit(p.get('unit'))==spec['unit'] and p.get('effective_rate') is not None and str(p.get('source_key','')).startswith('boq:')]
        exact=[p for p in choices if p['description'].strip().casefold()==spec['name'].casefold()]
        selected=next((p for p in choices if p['source_key']==mapping.get(key)),None)
        aliases={
            'concrete':('concrete','foundation concrete','concrete strip foundations','column concrete','beam concrete','suspended slab concrete','ground slab concrete'),
            'steel':('reinforcement steel','reinforcement','steel'),
            'brickwork':('brickwork','foundation brickwork'),
            'mesh':('brc mesh','mesh'),
            'formwork':('formwork','shuttering'),
        }
        candidates=exact or [p for p in choices if p['description'].strip().casefold() in aliases[key]]
        if selected is None and len({Decimal(str(p['effective_rate'])) for p in candidates})==1 and candidates:selected=candidates[0]
        result[key]=dict(spec,key=key,choices=choices,source=selected['source_key'] if selected else '',rate=str(selected['effective_rate']) if selected else spec['fallback'],provisional=selected is None,ambiguous=selected is None and bool(choices))
    return result
