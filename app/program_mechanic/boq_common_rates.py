"""Common material identities resolving owned Unified Price List entries."""
from decimal import Decimal
from sqlalchemy import text
import re,unicodedata

MATERIALS={
 'concrete':dict(name='Concrete',unit='m3',category='foundation',fallback='1800'),
 'steel':dict(name='Reinforcement steel',unit='kg',category='foundation',fallback='22'),
 'brickwork':dict(name='Brickwork',unit='m3',category='masonry',fallback='2500'),
 'mesh':dict(name='BRC mesh',unit='m2',category='foundation',fallback='65'),
 'demolition':dict(name='Demolition',unit='m3',category='earthworks',fallback=None),
 'removal':dict(name='Removal',unit='m3',category='earthworks',fallback=None),
 'excavation':dict(name='Excavation',unit='m3',category='earthworks',fallback=None),
 'formwork':dict(name='Formwork',unit='m2',category='foundation',fallback='450'),
}


def material(description):
    name=' '.join(re.sub(r'[^a-z0-9]+',' ',unicodedata.normalize('NFKC',str(description or '')).casefold()).split())
    # Combined demolition/removal services need an explicit scope; never apply one rate twice.
    if re.search(r'\bdemoli',name) and re.search(r'\bremov',name):return None
    if re.search(r'\bdemoli',name):return 'demolition'
    if re.search(r'\bremov',name):return 'removal'
    if 'excavation' in name or 'excavate' in name:return 'excavation'
    if 'concrete' in name or name in ('strip foundations','column footings','foundation columns','ground bearing slab','suspended slab'):return 'concrete'
    if 'brc' in name or re.search(r'\bmesh\b',name):return 'mesh'
    if 'reinforcement' in name or re.search(r'\b(steel|rebar)\b',name):return 'steel'
    if 'brickwork' in name:return 'brickwork'
    if 'formwork' in name or 'shuttering' in name:return 'formwork'
    return None


def unit(raw):return re.sub(r'\s+','',unicodedata.normalize('NFKC',str(raw or '').replace(chr(194),'')).casefold()).replace('^','')


def records(session,pid,uid):
    return [dict(r) for r in session.execute(text("SELECT * FROM protrade_boq_geometry WHERE project_id=:pid AND user_id=:uid AND data ? 'basic_rates' ORDER BY id"),dict(pid=pid,uid=uid)).mappings()]


def resolve(session,pid,uid,sid):
    # The UPL table is authoritative; catalogue/trade presentation must not hide a saved price.
    raw=session.execute(text('''SELECT i.* FROM protrade_boq_items i
        JOIN mech_shops s ON s.id=i.shop_id AND s.user_id=i.user_id
        JOIN protrade_project_boq p ON p.shop_id=s.id AND p.user_id=s.user_id
        WHERE p.id=:pid AND p.user_id=:uid AND s.id=:sid ORDER BY i.id'''),dict(pid=pid,uid=uid,sid=sid)).mappings()
    options=[]
    for row in raw:
        combined=row['combined_rate'];mr=row['material_rate'];lr=row['labour_rate']
        rate=Decimal(str(combined)) if combined is not None else (Decimal(str(mr or 0))+Decimal(str(lr or 0))) if mr is not None or lr is not None else None
        if rate is None or not rate.is_finite() or rate<0:continue
        options.append(dict(source_key='boq:'+str(row['id']),code=row['code'],description=row['description'],unit=row['unit'],trade=row['trade'],parent_activity_code=row.get('activity_code'),effective_rate=str(rate),rate_mode='combined' if combined is not None else 'split',combined_rate=str(combined) if combined is not None else None,material_rate=str(mr) if mr is not None else None,labour_rate=str(lr) if lr is not None else None))
    saved=records(session,pid,uid)
    if len(saved)>1:raise ValueError('Multiple common-rate associations require review.')
    settings=saved[0]['data']['basic_rates'] if saved else {}
    mapping=settings.get('sources',{});prices=settings.get('prices',{});result={}
    for key,spec in MATERIALS.items():
        choices=[dict(p) for p in options if (material(p.get('description'))==key or p['source_key']==mapping.get(key)) and unit(p.get('unit'))==spec['unit'] and p.get('effective_rate') is not None and str(p.get('source_key','')).startswith('boq:')]
        exact=[p for p in choices if str(p.get('description') or '').strip().casefold()==spec['name'].casefold()]
        selected=next((p for p in choices if p['source_key']==mapping.get(key)),None)
        aliases={
            'concrete':('concrete','foundation concrete','concrete strip foundations','column concrete','beam concrete','suspended slab concrete','ground slab concrete'),
            'steel':('reinforcement steel','reinforcement','steel'),
            'brickwork':('brickwork','foundation brickwork'),
            'mesh':('brc mesh','mesh'),
            'formwork':('formwork','shuttering'),
            'demolition':('demolition','concrete demolition','demolition of concrete'),
            'removal':('removal','rubble removal','concrete rubble removal'),
            'excavation':('excavation','trench excavation','foundation excavation'),
        }
        candidates=exact or [p for p in choices if str(p.get('description') or '').strip().casefold() in aliases[key]]
        if not candidates and len({Decimal(str(p['effective_rate'])) for p in choices})==1:candidates=choices
        if selected is None and len({Decimal(str(p['effective_rate'])) for p in candidates})==1 and candidates:selected=candidates[0]
        captured=prices.get(key)
        result[key]=dict(spec,key=key,choices=choices,source=mapping.get(key,'') if captured is not None else selected['source_key'] if selected else '',rate=str(captured) if captured is not None else str(selected['effective_rate']) if selected else spec['fallback'],provisional=captured is None and selected is None,ambiguous=captured is None and selected is None and bool(choices),project_rate=captured is not None)
    return result
