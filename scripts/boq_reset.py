"""Almond working-cost reset. Default --plan is read-only; --apply requires verified production identity."""
import argparse
from datetime import datetime,timezone
import hashlib
import json
import os
from pathlib import Path
import runpy
import uuid
import sqlalchemy as sa
from sqlalchemy.engine import make_url
from sqlalchemy.pool import NullPool
from alembic.config import Config
from alembic.script import ScriptDirectory

ROOT=Path(__file__).resolve().parents[1]
PROTOCOL=runpy.run_path(str(ROOT/'scripts/protrade_dynamic_prices_026_execute.py'))
need=PROTOCOL['need']
PID,SID=1,8
TABLES=('protrade_project_node','protrade_project_measurement','protrade_project_activity','protrade_project_cost_item','protrade_boq_geometry','protrade_boq_geometry_cost_link','protrade_project_boq_issue')


def rows(conn,table,condition,parameters=None):
    need(table in TABLES+('protrade_boq_items','protrade_project_boq'),'Unexpected backup table.')
    order='cost_item_id' if table=='protrade_boq_geometry_cost_link' else 'id'
    return [row[0] for row in conn.execute(sa.text('SELECT to_jsonb(t)::text FROM public.'+table+' t WHERE '+condition+' ORDER BY '+order),parameters or {})]


def digest(value):return hashlib.sha256(json.dumps(value,sort_keys=True,separators=(',',':')).encode()).hexdigest()


def identity(conn,url):
    need(url.get_backend_name()=='postgresql' and url.host==PROTOCOL['HOST'] and url.database=='ait_platform_db' and url.username==PROTOCOL['LOGIN'] and (url.port or 5432)==5432,'Assigned DATABASE_URL does not match the verified production service identity; no role or connection substitution is allowed.')
    actual=PROTOCOL['identity'](conn)
    cfg=Config(str(ROOT/'alembic.ini'));cfg.set_main_option('script_location',str(ROOT/'migrations'));graph=ScriptDirectory.from_config(cfg)
    heads=PROTOCOL['heads'](conn);ancestors=set()
    def visit(key):
        if key in ancestors:return
        revision=graph.get_revision(key);need(revision is not None,'Unknown recorded migration ancestry.')
        ancestors.add(key)
        for group in (revision.down_revision,revision.dependencies):
            for parent in group if isinstance(group,(list,tuple)) else [group] if group else []:visit(parent)
    for head in heads:visit(head)
    need('protrade_geometry_027' in ancestors,'Existing geometry schema ancestry is required. No migrations will run.')
    return dict(identity=actual,heads=sorted(heads))


def snapshot(conn):
    project=conn.execute(sa.text("SELECT p.id,p.user_id,p.shop_id,p.name,s.user_id AS shop_owner,s.trade FROM protrade_project_boq p JOIN mech_shops s ON s.id=p.shop_id WHERE p.id=:pid AND p.shop_id=:sid"),dict(pid=PID,sid=SID)).mappings().first()
    need(project is not None and project['name'].strip().casefold()=='almond' and project['user_id']==project['shop_owner'] and project['trade']=='boq','Almond project/shop/owner identity does not match the authorised reset.')
    uid=project['user_id'];params=dict(pid=PID,uid=uid)
    for table,privilege in (('protrade_boq_geometry','SELECT,INSERT,UPDATE'),('protrade_project_activity','SELECT'),('protrade_project_cost_item','SELECT,DELETE'),('protrade_boq_geometry_cost_link','SELECT,DELETE')):
        for action in privilege.split(','):
            need(conn.execute(sa.text('SELECT has_table_privilege(current_user,:table,:privilege)'),dict(table='public.'+table,privilege=action)).scalar(),'Required privileges are unavailable for '+table+'. No grants will be changed.')
    for table in TABLES:
        need(not conn.execute(sa.text('SELECT EXISTS(SELECT 1 FROM public.'+table+' WHERE project_id=:pid AND user_id<>:uid)'),params).scalar(),'Mixed ownership in '+table+'; review before resetting.')
    data={table:rows(conn,table,'project_id=:pid',params) for table in TABLES}
    data['protrade_project_boq']=rows(conn,'protrade_project_boq','id=:pid',params)
    data['protrade_boq_items']=rows(conn,'protrade_boq_items','shop_id=:sid AND user_id=:uid',dict(sid=SID,uid=uid))
    nodes={json.loads(raw)['id']:json.loads(raw) for raw in data['protrade_project_node']}
    for table,key in (('protrade_project_measurement','component_id'),('protrade_project_activity','component_id'),('protrade_project_cost_item','component_id'),('protrade_boq_geometry','node_id')):
        for raw in data[table]:
            row=json.loads(raw);need(row[key] in nodes,'Unresolved measurement/cost node association in '+table+'. No shared records will be deleted.')
    activities={json.loads(raw)['id']:json.loads(raw) for raw in data['protrade_project_activity']}
    measurements={json.loads(raw)['id']:json.loads(raw) for raw in data['protrade_project_measurement']}
    costs={json.loads(raw)['id']:json.loads(raw) for raw in data['protrade_project_cost_item']}
    geometry={json.loads(raw)['id']:json.loads(raw) for raw in data['protrade_boq_geometry']}
    for row in costs.values():
        activity=activities.get(row['activity_id']);need(activity and activity['component_id']==row['component_id'],'Unresolved cost/Item association; reset stopped.')
        need(not row.get('measurement_id') or row['measurement_id'] in measurements,'Unresolved cost measurement; reset stopped.')
    for row in geometry.values():
        need(not row.get('inherits_id') or row['inherits_id'] in geometry,'Cross-project or missing inherited geometry; reset stopped.')
    for raw in data['protrade_boq_geometry_cost_link']:
        row=json.loads(raw);need(row['cost_item_id'] in costs and row['geometry_id'] in geometry,'Cross-project or missing geometry-cost association; reset stopped.')
    blocks=[node for node in nodes.values() if node['node_type']=='block'];need(blocks,'No established owned Block is available for a durable reset backup.')
    unresolved=[node['id'] for node in nodes.values() if node['node_type']=='component' and (not nodes.get(node.get('parent_id')) or nodes[node['parent_id']]['node_type']!='level')]
    inactive={int(key) for row in geometry.values() for key in row['data'].get('working_boq_state',{}).get('inactive_activity_ids',[])}-{row['activity_id'] for row in costs.values()}
    return dict(project_id=PID,shop_id=SID,user_id=uid,tables=data,active_activity_ids=sorted(set(activities)-inactive),backup_node_id=min(node['id'] for node in blocks),legacy_component_anchors=unresolved)


def protected(conn):
    return {table:digest(rows(conn,table,'project_id<>:pid',dict(pid=PID))) for table in TABLES}|{'catalogue_all':digest(rows(conn,'protrade_boq_items','true')),'other_projects':digest(rows(conn,'protrade_project_boq','id<>:pid',dict(pid=PID)))}


# Only current charge pointers and deleted cost-link metadata change. Dimensions,
# all node/measurement identities and report_history are retained byte-for-byte.
TRANSFORM="""WITH original AS (SELECT CAST(:raw AS jsonb) AS row), source AS (SELECT row->'data' AS data FROM original), cleaned AS (
 SELECT CASE WHEN data->'foundation_capture' ? 'report_posting' THEN jsonb_set(data,'{foundation_capture}',
 ((data->'foundation_capture')-'report_posting')||jsonb_build_object('superseded_report_postings',COALESCE(data#>'{foundation_capture,superseded_report_postings}','[]'::jsonb)||jsonb_build_array(data#>'{foundation_capture,report_posting}'))) ELSE data END AS data FROM source), quantities AS (
 SELECT CASE WHEN data ? 'cost_quantities' THEN jsonb_set(data,'{cost_quantities}',(data->'cost_quantities')-CAST(:ids AS text[])) ELSE data END AS data FROM cleaned)
 SELECT (CASE WHEN data ? 'cost_selections' THEN jsonb_set(data,'{cost_selections}',(data->'cost_selections')-CAST(:ids AS text[])) ELSE data END)::text FROM quantities"""


def reset(conn,before,environment):
    uid=before['user_id'];tables=before['tables'];cost_ids=[str(json.loads(raw)['id']) for raw in tables['protrade_project_cost_item']]
    backup_id=str(uuid.uuid4());payload=dict(created_at=datetime.now(timezone.utc).isoformat(),scope='Almond working costing only; explicitly authorised 15 December 2026',environment=environment,source_sha256=hashlib.sha256(Path(__file__).read_bytes()).hexdigest(),snapshot=before,protected=protected(conn))
    checksum=digest(payload)
    record=dict(working_boq_backup=dict(id=backup_id,sha256=checksum,payload=payload),working_boq_state=dict(inactive_activity_ids=[json.loads(raw)['id'] for raw in tables['protrade_project_activity']]))
    backup_gid=conn.execute(sa.text("INSERT INTO protrade_boq_geometry(project_id,user_id,node_id,structural_id,label,data) VALUES(:pid,:uid,:nid,CAST(:key AS uuid),'Almond working BOQ reset backup',CAST(:data AS jsonb)) RETURNING id"),dict(pid=PID,uid=uid,nid=before['backup_node_id'],key=backup_id,data=json.dumps(record,separators=(',',':')))).scalar_one()
    recovered=conn.execute(sa.text("SELECT data->'working_boq_backup' FROM protrade_boq_geometry WHERE id=:id AND project_id=:pid AND user_id=:uid"),dict(id=backup_gid,pid=PID,uid=uid)).scalar_one()
    need(recovered['sha256']==checksum and digest(recovered['payload'])==checksum,'Backup read-back checksum failed. Nothing will be cleared.')
    print(json.dumps(dict(backup_verified=True,backup_id=backup_id,backup_geometry_id=backup_gid,sha256=checksum)),flush=True)
    expected={}
    for raw in tables['protrade_boq_geometry']:
        row=json.loads(raw);transformed=conn.execute(sa.text(TRANSFORM),dict(raw=raw,ids=cost_ids)).scalar_one()
        expected[row['id']]=conn.execute(sa.text("SELECT ((CAST(:raw AS jsonb)-'revision'-'updated_at')||jsonb_build_object('data',CAST(:data AS jsonb)))::text"),dict(raw=raw,data=transformed)).scalar_one()
        conn.execute(sa.text("UPDATE protrade_boq_geometry SET data=CAST(:data AS jsonb),revision=revision+1,updated_at=CURRENT_TIMESTAMP WHERE id=:id AND project_id=:pid AND user_id=:uid AND data IS DISTINCT FROM CAST(:data AS jsonb)"),dict(data=transformed,id=row['id'],pid=PID,uid=uid))
    conn.execute(sa.text('DELETE FROM protrade_boq_geometry_cost_link WHERE project_id=:pid AND user_id=:uid'),dict(pid=PID,uid=uid))
    conn.execute(sa.text('DELETE FROM protrade_project_cost_item WHERE project_id=:pid AND user_id=:uid'),dict(pid=PID,uid=uid))
    after=snapshot(conn)
    for table in ('protrade_project_node','protrade_project_measurement','protrade_project_activity','protrade_project_boq_issue','protrade_boq_items','protrade_project_boq'):
        need(after['tables'][table]==tables[table],table+' preservation failed; rolling back reset.')
    need(not after['tables']['protrade_project_cost_item'] and not after['active_activity_ids'] and not after['tables']['protrade_boq_geometry_cost_link'],'Working cost records remain; rolling back.')
    actual={row['id']:row['data'] for row in conn.execute(sa.text("SELECT id,(to_jsonb(g)-'revision'-'updated_at')::text AS data FROM protrade_boq_geometry g WHERE project_id=:pid AND user_id=:uid AND id<>:backup"),dict(pid=PID,uid=uid,backup=backup_gid)).mappings()}
    need(actual==expected,'Geometry identities, measurements, relationships or histories differ from the reviewed preservation plan.')
    need(not conn.execute(sa.text("SELECT EXISTS(SELECT 1 FROM protrade_boq_geometry WHERE project_id=:pid AND user_id=:uid AND data->'foundation_capture' ? 'report_posting')"),dict(pid=PID,uid=uid)).scalar(),'An aggregate foundation charge remains.')
    need(protected(conn)==payload['protected'],'Other projects, shops or catalogue rates changed; rolling back reset.')
    need(PROTOCOL['heads'](conn)==set(environment['heads']),'Migration tracking changed; reset stopped.')
    return dict(backup_id=backup_id,backup_geometry_id=backup_gid,working_total='0.00',measurements_preserved=True,history_preserved=True,catalogue_preserved=True,other_projects_preserved=True,retained_component_anchors=before['legacy_component_anchors'])


def main():
    parser=argparse.ArgumentParser(description=__doc__);mode=parser.add_mutually_exclusive_group();mode.add_argument('--plan',action='store_true');mode.add_argument('--apply',action='store_true');args=parser.parse_args();engine=None;committed=False
    try:
        raw=os.environ.get('DATABASE_URL','');raw='postgresql://'+raw[len('postgres://'):] if raw.startswith('postgres://') else raw;url=make_url(raw)
        need(url.get_backend_name()=='postgresql' and url.host==PROTOCOL['HOST'] and url.username==PROTOCOL['LOGIN'] and url.database=='ait_platform_db','Assigned DATABASE_URL does not match the recorded production service. No changes made.')
        engine=sa.create_engine(url,poolclass=NullPool,echo=False)
        with engine.connect() as conn:
            conn.exec_driver_sql('SET TRANSACTION READ ONLY');environment=identity(conn,url);before=snapshot(conn)
            cost_ids=[str(json.loads(row)['id']) for row in before['tables']['protrade_project_cost_item']]
            for row in before['tables']['protrade_boq_geometry']:
                conn.execute(sa.text(TRANSFORM),dict(raw=row,ids=cost_ids)).scalar_one()
            print(json.dumps(dict(environment=environment,project_id=PID,shop_id=SID,counts={table:len(data) for table,data in before['tables'].items()},measurement_backup_fingerprint=digest(before),legacy_component_anchors=before['legacy_component_anchors'],active_item_selections=len(before['active_activity_ids']),mode='read-only preflight'),default=str),flush=True);conn.rollback()
        if not args.apply:return
        live_posting=any('report_posting' in json.loads(raw)['data'].get('foundation_capture',{}) for raw in before['tables']['protrade_boq_geometry'])
        if not before['tables']['protrade_project_cost_item'] and not before['active_activity_ids'] and not live_posting:
            print('Working BOQ already clear; reset not repeated.');return
        with engine.connect().execution_options(isolation_level='SERIALIZABLE') as conn:
            with conn.begin():
                conn.exec_driver_sql("SET LOCAL lock_timeout='5s'");conn.exec_driver_sql("SET LOCAL statement_timeout='60s'")
                need(identity(conn,url)==environment,'Production identity/ancestry changed.')
                conn.execute(sa.text('SELECT id FROM mech_shops WHERE id=:sid AND user_id=:uid FOR UPDATE'),dict(sid=SID,uid=before['user_id'])).one()
                conn.execute(sa.text('SELECT id FROM protrade_project_boq WHERE id=:pid AND user_id=:uid AND shop_id=:sid FOR UPDATE'),dict(pid=PID,uid=before['user_id'],sid=SID)).one()
                locked=snapshot(conn);need(locked==before,'Records changed after preflight. Re-run the read-only plan; no reset performed.')
                result=reset(conn,locked,environment)
            committed=True
        with engine.connect() as conn:
            conn.exec_driver_sql('SET TRANSACTION READ ONLY');identity(conn,url);verified=snapshot(conn)
            need(not verified['tables']['protrade_project_cost_item'] and not verified['active_activity_ids'],'Post-commit working-cost verification needs review. Do not repeat reset.')
            conn.rollback()
        print(json.dumps(dict(committed=True,verified=True,**result)),flush=True)
    except Exception as exc:
        print('STOP: post-commit verification requires review; do not repeat reset.' if committed else 'STOP: no reset committed; any write transaction rolls back.')
        if isinstance(exc,RuntimeError):print(str(exc))
        else:
            original=getattr(exc,'orig',None);diagnostic=getattr(original,'diag',None)
            print('Error type:',type(exc).__name__,'SQLSTATE:',getattr(original,'pgcode',None),'Message:',getattr(diagnostic,'message_primary','Unavailable'))
        raise SystemExit(1) from None
    finally:
        if engine is not None:engine.dispose()


if __name__=='__main__':main()
