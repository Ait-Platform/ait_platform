"""One-off Almond beam capture. Preview first; never calculates or posts costs."""
import argparse
from copy import deepcopy
from datetime import datetime, timezone
from decimal import Decimal, InvalidOperation
import hashlib
import json
import os
import re
from pathlib import Path
import runpy
import sys
import uuid

import sqlalchemy as sa
from sqlalchemy.engine import make_url
from sqlalchemy.pool import NullPool

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT))
PROTOCOL = runpy.run_path(str(ROOT / 'scripts/protrade_dynamic_prices_026_execute.py'))
SHOP = 8
PAIRS = [('C1','C2'),('C2','C5'),('C10','C6'),('C11','C12'),('C12','C15'),
         ('C1','C10'),('C10','C11'),('C2','C9'),('C9','C12'),('C3','C8'),
         ('C8','C13'),('C4','C7'),('C7','C14'),('C5','C6'),('C6','C15')]
FIELDS = ('length_mm', 'width_mm', 'depth_mm')
KEY = 'master_structural_register'
VERSION = 2


def need(ok, message):
    if not ok:
        raise RuntimeError(message)


def serial(value):
    return json.dumps(value, sort_keys=True, separators=(',', ':'), default=str)


def digest(value):
    return hashlib.sha256(serial(value).encode()).hexdigest()


def pair(a, b):
    return '|'.join(sorted((a, b))) if a and b else ''


def numeric(value):
    if value in (None, ''):
        return ''
    try:
        number = Decimal(str(value).strip().replace(',', '.'))
    except InvalidOperation as exc:
        raise RuntimeError('A saved beam dimension is not numeric; review the source.') from exc
    need(number.is_finite() and 0 <= number <= Decimal('1e12'), 'Saved beam dimension is outside supported limits.')
    return str(number)


def source_hash():
    # Refuse execution if the reviewed script or measurement adapters changed.
    files = [Path(__file__), ROOT/'app/program_mechanic/boq_master_register.py',
             ROOT/'app/program_mechanic/boq_structural_schedules.py',
             ROOT/'app/program_mechanic/boq_floor_retrieval.py',
             ROOT/'app/program_mechanic/boq_geometry.py',
             ROOT/'app/program_mechanic/boq_measurement_engine.py',
             ROOT/'app/program_mechanic/boq_level_heights.py',
             ROOT/'app/program_mechanic/boq_foundation_capture.py',
             ROOT/'app/program_mechanic/boq_superstructure.py',
             ROOT/'scripts/protrade_dynamic_prices_026_execute.py']
    return digest({str(p.relative_to(ROOT)): hashlib.sha256(p.read_bytes()).hexdigest() for p in files})


def load(conn, lock=False):
    project = conn.execute(sa.text("""
        SELECT p.*,s.user_id AS shop_owner,s.trade,s.business_name AS shop_name
        FROM protrade_project_boq p JOIN mech_shops s ON s.id=p.shop_id AND s.user_id=p.user_id
        WHERE p.shop_id=:sid AND lower(trim(p.name))='almond'
    """), dict(sid=SHOP)).mappings().all()
    need(len(project) == 1, 'Expected exactly one Almond project owned by BOQ shop 8; no name-based guess is allowed.')
    project = dict(project[0]);pid = project['id'];uid = project['user_id']
    need(project['shop_owner'] == uid and project['trade'] == 'boq' and not project['is_archived'], 'Project/shop ownership, trade or archive status differs.')
    if lock:
        conn.execute(sa.text('SELECT id FROM protrade_project_boq WHERE id=:pid AND user_id=:uid FOR UPDATE'), dict(pid=pid,uid=uid)).one()
    nodes = [dict(r) for r in conn.execute(sa.text('SELECT * FROM protrade_project_node WHERE project_id=:pid AND user_id=:uid ORDER BY sort_order,id'),dict(pid=pid,uid=uid)).mappings()]
    blocks = [n for n in nodes if n['node_type']=='block' and n['name'].strip().casefold()=='block a']
    need(len(blocks)==1, 'Expected exactly one saved Block A; no block will be created or renamed.')
    block = deepcopy(blocks[0]);bid = block['id']
    geometry = [dict(r) for r in conn.execute(sa.text('SELECT id,node_id,structural_id,inherits_id,revision,data FROM protrade_boq_geometry WHERE project_id=:pid AND user_id=:uid ORDER BY id'),dict(pid=pid,uid=uid)).mappings()]
    registers = [g for g in geometry if g['node_id']==bid and 'level_heights' in g['data']]
    need(len(registers)==1, 'One existing Block Level Heights/Master register is required.')
    register = registers[0]
    need('basic_cost' not in register['data'], 'Measurement register unexpectedly contains costing data; stop.')
    heights = register['data']['level_heights']
    saved_levels = heights.get('levels',{});levels=[];targets={}
    expected={'Ground Floor':{'gf','ground floor'},'First Floor':{'ff','first floor'},
              'Second Floor':{'second floor','2nd floor'},'Third Floor':{'third floor','3rd floor'}}
    for node in nodes:
        if node['node_type']!='level' or node['parent_id']!=bid:
            continue
        entry=saved_levels.get(str(node['id']))
        need(entry is not None, 'Registered level '+str(node['id'])+' / '+node['name']+' has no verified Project Setup association.')
        need(entry.get('node_id',node['id'])==node['id'], 'A level identity disagrees with its Project Setup node.')
        level=deepcopy(node);level['saved_node_name']=node['name'];level['name']=entry.get('level_name') or node['name']
        level['construction_level']=entry['level_number'];level['inactive_structure']=entry.get('inactive_structure',False)
        level['roof_level']=any(entry.get(key) is True for key in ('is_roof','roof_level','is_roof_level')) or entry.get('level_kind')=='roof' or 'roof' in level['name'].casefold()
        name=re.sub(r'^level\s+\d+\s*[-\u2013\u2014:]\s*','',level['name'].strip().casefold())
        role=next((role for role,names in expected.items() if name in names),None)
        level['target_floor']=role
        if role:
            need(role not in targets, 'Multiple registered IDs identify '+role+'; no association will be guessed.')
            need(not level['inactive_structure'] and not level['roof_level'] and level['construction_level']!=0,
                 role+' / ID '+str(level['id'])+' is inactive, Plinth or Roof; review its saved association.')
            targets[role]=level
        levels.append(level)
    catalogue=[dict(id=l['id'],saved_node_name=l['saved_node_name'],registered_name=l['name'],registered_number=l['construction_level'],target_floor=l['target_floor'],roof=l['roof_level'],inactive=l['inactive_structure']) for l in levels]
    need(set(targets)==set(expected), 'Each of Ground Floor, First Floor, Second Floor and Third Floor must identify one registered level. Registered levels: '+serial(catalogue))
    block['capture_registered_levels']=dict(number_of_storeys=heights.get('number_of_storeys'),number_of_basements=heights.get('number_of_basements'),levels=catalogue)
    block['levels']=sorted(levels,key=lambda n:(n['construction_level'],n['id']))
    state=dict(project=project,blocks=[block],nodes_by_id={n['id']:n for n in nodes},_capture_only=True)
    # Financial/history tables are never queried or modified. Geometry snapshots are
    # fingerprinted only; they are not passed to any financial/report evaluator.
    return state,block,register,geometry


def make_plan(conn):
    from app.program_mechanic.boq_master_register import inventory,column_aliases
    state,block,register,geometry=load(conn)
    uid=state['project']['user_id'];pid=state['project']['id'];bid=block['id']
    index=deepcopy(register['data'].get(KEY,dict(items=[])))
    need(isinstance(index.get('items'),list), 'Invalid existing Master Register.')
    original=deepcopy(index);items=index['items'];conflicts=[];summary=[];masked=[]
    raw=inventory(conn,state,uid,block,'beams')
    raw_by={(str(r['level_id']),r['key']):r for r in raw}
    target_ids={str(n['id']) for n in block['levels'] if n.get('target_floor')}
    aliases={str(level['id']):column_aliases(conn,state,uid,block,level,index) for level in block['levels']}
    namespace=uuid.uuid5(uuid.NAMESPACE_URL,'ait:almond-beams:'+str(pid)+':'+str(bid))
    def new_item(identity,reference):
        mid=str(uuid.uuid5(namespace,identity))
        found=next((i for i in items if i['id']==mid),None)
        if found:return found
        result=dict(id=mid,kind='beams',reference=reference,canonical_reference=reference,base={},members={},levels={},overrides={},connections={},member_references={},calc_levels={})
        items.append(result);return result
    owners={}
    for item in items:
        if item['kind']!='beams':continue
        for lid,key in item.get('members',{}).items():
            if not key:continue
            if (lid,key) in owners:conflicts.append('One saved source has multiple Master owners: '+lid+':'+key)
            owners[lid,key]=item
    def effective(lid):
        result=[]
        for (lev,key),source in raw_by.items():
            if lev!=lid:continue
            owner=owners.get((lev,key));row=deepcopy(source)
            if owner:
                row.update(owner.get('overrides',{}).get(lid,{}));row.update(owner.get('connections',{}).get(lid,{}))
            result.append((owner,row,key))
        for item in items:
            if item['kind']!='beams' or item.get('members',{}).get(lid):continue
            if lid not in item.get('levels',{}) and lid not in item.get('overrides',{}):continue
            row=dict(item.get('base',{}),**item.get('overrides',{}).get(lid,{}));row.update(item.get('connections',{}).get(lid,{}));row['reference']=item.get('member_references',{}).get(lid,item['reference'])
            result.append((item,row,'master:'+item['id']))
        return result
    def endpoints(row,lid):
        a,b=row.get('a',''),row.get('b','')
        if not a and not b and row.get('pair') and '|' in row['pair']:a,b=row['pair'].split('|')
        return aliases[lid].get(a,a),aliases[lid].get(b,b)
    def adopt(owner,row,key,lid):
        if owner:return owner
        identity=row.get('verified_identity') or lid+':'+key
        owner=new_item('source:'+identity,row.get('reference') or key)
        owner['members'][lid]=key;owners[lid,key]=owner
        return owner
    owner_pairs={}
    for level in block['levels']:
        lid=str(level['id']);current=effective(lid);desired={pair(aliases[lid].get(a,a),aliases[lid].get(b,b)):(a,b) for a,b in PAIRS}
        selected=lid in target_ids
        if not selected:
            for owner,row,key in current:
                if pair(*endpoints(row,lid)) not in desired:continue
                owner=adopt(owner,row,key,lid)
                if owner.get('levels',{}).get(lid,bool(owner.get('members',{}).get(lid))):masked.append(dict(level=level['name'],reference=row.get('reference'),reason='outside requested four floors'))
                owner.setdefault('levels',{})[lid]=False
            continue
        for canonical,(a,b) in desired.items():
            label=a+'-'+b
            matches=[candidate for candidate in current if pair(*endpoints(candidate[1],lid))==canonical]
            if len(matches)>1:
                conflicts.append(level['name']+': independent duplicate connection '+label+'; manual association review required.')
                continue
            if matches:
                owner,row,key=matches[0];owner=adopt(owner,row,key,lid)
            else:
                # References alone never prove a saved source relationship.
                named=[c for c in current if str(c[1].get('reference','')).replace('\u2013','-').replace('|','-') in (label,b+'-'+a)]
                if named:
                    conflicts.append(level['name']+': '+label+' has a matching label without verified endpoints; no duplicate will be inserted.')
                    continue
                owner=new_item('new:'+pair(a,b),label);row={};key='master:'+owner['id']
            prior_pair=owner_pairs.setdefault(owner['id'],label)
            if prior_pair!=label:
                conflicts.append('A Master identity points to different requested pairs: '+owner['id']);continue
            owner['reference']=label;owner['retired']=False
            owner.setdefault('levels',{})[lid]=True;owner.setdefault('calc_levels',{})[lid]=True
            owner.setdefault('member_references',{})[lid]=label
            ca,cb=aliases[lid].get(a,a),aliases[lid].get(b,b)
            owner.setdefault('connections',{})[lid]=dict(a=ca,b=cb,pair=pair(ca,cb))
            dimensions={field:numeric(row.get(field)) for field in FIELDS}
            known=state.get('_master_known_lengths',{}).get(lid,{})
            known_values={numeric(value) for k,value in known.items() if '|' in k and pair(*(aliases[lid].get(ref,ref) for ref in k.split('|')))==canonical and value not in ('',None)}
            if len(known_values)>1:conflicts.append(level['name']+': conflicting verified lengths for '+label)
            if not dimensions['length_mm'] and len(known_values)==1:dimensions['length_mm']=next(iter(known_values))
            owner.setdefault('overrides',{}).setdefault(lid,{}).update(dimensions)
            # Explicit user-declared connection, not a guess about physical sections.
            summary.append(dict(level=level['name'],level_id=int(lid),reference=label,master_id=owner['id'],source_key=key,calc='Y',dimensions=dimensions,missing=[field for field,value in dimensions.items() if value==''],unresolved_column_references=[ref for ref in (a,b) if ref not in aliases[lid]]))
        wanted=set(desired)
        for owner,row,key in current:
            if pair(*endpoints(row,lid)) in wanted:continue
            owner=adopt(owner,row,key,lid)
            if owner.get('levels',{}).get(lid,bool(owner.get('members',{}).get(lid))):masked.append(dict(level=level['name'],reference=row.get('reference'),reason='superseded arrangement'))
            owner.setdefault('levels',{})[lid]=False
    for item in items:
        previous=next((old for old in original['items'] if old['id']==item['id']),None)
        if previous and previous!=item:
            item.setdefault('association_history',[]).append({k:deepcopy(v) for k,v in previous.items() if k!='association_history'})
    need(len({r['id'] for r in items})==len(items), 'Duplicate Master IDs require review.')
    # Verify the effective non-merging measurement view, including native sources.
    verification=[]
    for level in block['levels']:
        lid=str(level['id']);active=[]
        for owner,row,key in effective(lid):
            enabled=owner.get('levels',{}).get(lid,bool(owner.get('members',{}).get(lid))) if owner else True
            if enabled:active.append((pair(*endpoints(row,lid)),owner))
        if lid in target_ids:
            wanted={pair(aliases[lid].get(a,a),aliases[lid].get(b,b)) for a,b in PAIRS}
            if len(active)!=15 or {k for k,_ in active}!=wanted or any(not i or not i.get('calc_levels',{}).get(lid) for _,i in active):conflicts.append(level['name']+': effective schedule is not exactly 15 unique Calc Y beams.')
            verification.append(dict(level=level['name'],level_id=level['id'],beam_occurrences=len(active)))
    new_data=deepcopy(register['data']);new_data[KEY]=index
    result=dict(version=VERSION,registered_levels=block['capture_registered_levels'],script_sources=source_hash(),project_id=pid,shop_id=SHOP,user_id=uid,block_id=bid,registry_id=register['id'],registry_revision=register['revision'],before_fingerprint=digest(geometry),backup_registry=register,new_registry_data=new_data,summary=summary,masked=masked,verification=verification,conflicts=sorted(set(conflicts)),ready=not conflicts and len(summary)==60)
    result['plan_id']=digest(result)
    return result


def report(plan):
    return {key:plan[key] for key in ('plan_id','ready','project_id','shop_id','block_id','registered_levels','summary','masked','verification','conflicts')}


def main():
    parser=argparse.ArgumentParser(description=__doc__)
    mode=parser.add_mutually_exclusive_group(required=True)
    mode.add_argument('--preview',metavar='PLAN_JSON')
    mode.add_argument('--execute',metavar='PLAN_JSON')
    args=parser.parse_args()
    raw=os.environ.get('DATABASE_URL','')
    need(raw, 'Use the authenticated Render service assigned DATABASE_URL; no dotenv substitution.')
    url=make_url(raw)
    need(url.get_backend_name()=='postgresql' and url.host==PROTOCOL['HOST'] and url.database=='ait_platform_db' and url.username==PROTOCOL['LOGIN'] and (url.port or 5432)==5432,'Configured production identity mismatch. Do not substitute a connection or SET ROLE.')
    engine=sa.create_engine(url,poolclass=NullPool)
    try:
        with engine.connect() as conn:
            tx=conn.begin()
            try:
                conn.exec_driver_sql('SET TRANSACTION ISOLATION LEVEL SERIALIZABLE'+(' READ ONLY' if args.preview else ' READ WRITE'))
                conn.exec_driver_sql("SET LOCAL lock_timeout='10s'")
                identity=PROTOCOL['identity'](conn)
                if args.preview:
                    plan=make_plan(conn);tx.rollback()
                    payload=dict(plan=plan,identity=identity,previewed_at=datetime.now(timezone.utc).isoformat())
                    fd=os.open(args.preview,os.O_WRONLY|os.O_CREAT|os.O_EXCL,0o600)
                    with os.fdopen(fd,'w',encoding='utf-8') as handle:json.dump(payload,handle,indent=2,default=str);handle.flush();os.fsync(handle.fileno())
                    print(json.dumps(dict(mode='READ ONLY PREVIEW',plan_file=args.preview,**report(plan)),indent=2))
                    return
                saved=json.loads(Path(args.execute).read_text(encoding='utf-8'))['plan']
                need(saved['script_sources']==source_hash(), 'Script/adapters changed since preview; preview again.')
                expected=saved['plan_id'];check=deepcopy(saved);check.pop('plan_id')
                need(digest(check)==expected and saved['ready'], 'Preview is modified or contains unresolved conflicts.')
                state,block,registry,_=load(conn,lock=True)
                if registry['data'].get(KEY,{}).get('capture_receipts',{}).get(expected):
                    current=deepcopy(registry['data']);current[KEY].pop('capture_receipts',None)
                    prior=deepcopy(saved['new_registry_data']);prior[KEY].pop('capture_receipts',None)
                    need(registry['revision']==saved['registry_revision']+1 and current==prior, 'Register changed after the prior execution; preview again rather than reapply.')
                    tx.rollback();print(json.dumps(dict(status='ALREADY APPLIED - no writes',plan_id=expected,verification=saved['verification'],total_beam_occurrences=60),indent=2));return
                live=make_plan(conn)
                need(live['plan_id']==expected,'Saved measurements changed since preview. No writes; generate a new preview.')
                PROTOCOL['identity'](conn)
                data=deepcopy(live['new_registry_data'])
                data[KEY].setdefault('capture_receipts',{})[expected]=dict(saved_at=datetime.now(timezone.utc).isoformat(),beam_occurrences=60)
                result=conn.execute(sa.text('UPDATE protrade_boq_geometry SET data=CAST(:data AS jsonb),revision=revision+1,updated_at=CURRENT_TIMESTAMP WHERE id=:gid AND node_id=:bid AND project_id=:pid AND user_id=:uid AND revision=:revision'),dict(data=json.dumps(data),gid=live['registry_id'],bid=live['block_id'],pid=live['project_id'],uid=live['user_id'],revision=live['registry_revision']))
                need(result.rowcount==1, 'Revision guard failed; transaction rolled back.')
                _,_,after,geometry=load(conn)
                need(after['data']==data, 'Saved registry differs from reviewed plan.')
                before=live['backup_registry']
                need(digest({k:v for k,v in before['data'].items() if k!=KEY})==digest({k:v for k,v in after['data'].items() if k!=KEY}),'Unrelated register roots changed.')
                # No other geometry, dimensions, or saved costs may change.
                restored=[dict(g,data=before['data'],revision=before['revision']) if g['id']==before['id'] else g for g in geometry]
                need(digest(restored)==live['before_fingerprint'],'An unrelated geometry/cost record changed; rollback.')
                tx.commit()
                print(json.dumps(dict(status='COMMITTED',identity=identity,plan_id=expected,verification=live['verification'],total_beam_occurrences=60,backup_plan=args.execute,masked=live['masked'],costs='UNCHANGED - Generate not run',missing_measurements=[r for r in live['summary'] if r['missing']],unresolved_column_references=[r for r in live['summary'] if r['unresolved_column_references']]),indent=2))
            finally:
                if tx.is_active:tx.rollback()
    finally:engine.dispose()


if __name__=='__main__':
    try:main()
    except Exception as exc:
        message=str(exc) if isinstance(exc,(RuntimeError,ValueError)) else type(exc).__name__+' / SQLSTATE '+str(getattr(getattr(exc,'orig',None),'pgcode',None))
        raise SystemExit('Beam capture stopped: '+message)
