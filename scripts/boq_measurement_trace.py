"""Read-only Almond measurement trace. Run in the deployed service's assigned environment."""
import json
import os
from pathlib import Path
import runpy
import subprocess
from decimal import Decimal
import sqlalchemy as sa
from sqlalchemy.engine import make_url
from sqlalchemy.pool import NullPool

ROOT=Path(__file__).resolve().parents[1]
PROTOCOL=runpy.run_path(str(ROOT/'scripts/protrade_dynamic_prices_026_execute.py'))
PID,SID=1,8
OMIT={'history','report_history','report_posting','superseded_report_postings','working_boq_backup','basic_cost_history','basic_rate_history','rates','rate','source_rate','rate_raw','amount','amount_exact','total','grand_total','combined_rate','material_rate','labour_rate'}
ROOTS={'foundation_capture','superstructure_capture','footprint','level_heights','heights','sections','floor_area_m2','measurement_type','overlap_reviewed','basic_cost','cost_selections','cost_quantities'}


def clean(value):
    if isinstance(value,dict):return {k:clean(v) for k,v in value.items() if k not in OMIT and not k.endswith('_history')}
    if isinstance(value,list):return [clean(v) for v in value]
    return value


def inspect():
    raw=os.environ.get('DATABASE_URL','')
    if not raw:raise RuntimeError('The deployed service assigned DATABASE_URL is required. No dotenv or connection substitution is allowed.')
    url=make_url(raw)
    if not (url.get_backend_name()=='postgresql' and url.host==PROTOCOL['HOST'] and url.database=='ait_platform_db' and url.username==PROTOCOL['LOGIN'] and (url.port or 5432)==5432):raise RuntimeError('Assigned connection does not match the verified production identity. Use the authenticated deployed service shell; no alternate login or SET ROLE.')
    engine=sa.create_engine(url,poolclass=NullPool)
    try:
        with engine.connect() as conn:
            transaction=conn.begin()
            try:
                conn.exec_driver_sql('SET TRANSACTION ISOLATION LEVEL REPEATABLE READ, READ ONLY')
                identity=PROTOCOL['identity'](conn)
                if conn.exec_driver_sql('SHOW transaction_read_only').scalar()!='on':raise RuntimeError('Read-only transaction was not established.')
                project=conn.execute(sa.text('SELECT p.id,p.name,p.user_id,p.shop_id,s.user_id AS shop_owner,s.trade FROM protrade_project_boq p JOIN mech_shops s ON s.id=p.shop_id WHERE p.id=:pid AND p.shop_id=:sid'),dict(pid=PID,sid=SID)).mappings().first()
                if not project or project['name'].strip().casefold()!='almond' or project['user_id']!=project['shop_owner'] or project['trade']!='boq':raise RuntimeError('Almond project/shop ownership identity does not match.')
                params=dict(pid=PID,uid=project['user_id'])
                nodes=[dict(r) for r in conn.execute(sa.text('SELECT id,parent_id,node_type,name,component_category FROM protrade_project_node WHERE project_id=:pid AND user_id=:uid ORDER BY id'),params).mappings()]
                activities=[dict(r) for r in conn.execute(sa.text('SELECT id,component_id,activity_code,activity_name,category,unit FROM protrade_project_activity WHERE project_id=:pid AND user_id=:uid ORDER BY id'),params).mappings()]
                geometry=[]
                for row in conn.execute(sa.text('SELECT id,node_id,structural_id,inherits_id,revision,data FROM protrade_boq_geometry WHERE project_id=:pid AND user_id=:uid ORDER BY id'),params).mappings():
                    if 'working_boq_backup' in row['data']:continue
                    geometry.append(dict(id=row['id'],node_id=row['node_id'],structural_id=str(row['structural_id']),inherits_id=row['inherits_id'],revision=row['revision'],root_keys=sorted(row['data']),measurements=clean({k:v for k,v in row['data'].items() if k in ROOTS})))
                legacy=[clean(r[0]) for r in conn.execute(sa.text("SELECT to_jsonb(m)-'notes' FROM protrade_project_measurement m WHERE project_id=:pid AND user_id=:uid ORDER BY id"),params)]
                links=[dict(r) for r in conn.execute(sa.text('SELECT c.id AS cost_item_id,c.component_id,c.activity_id,c.measurement_id,c.quantity_mode,c.manual_quantity,l.geometry_id,l.basis FROM protrade_project_cost_item c LEFT JOIN protrade_boq_geometry_cost_link l ON l.cost_item_id=c.id AND l.project_id=c.project_id AND l.user_id=c.user_id WHERE c.project_id=:pid AND c.user_id=:uid ORDER BY c.id'),params).mappings()]
                result=dict(identity=identity,configured_host=url.host,transaction_read_only=True,project=dict(project),nodes=nodes,activities=activities,geometry=geometry,legacy_measurements=legacy,cost_measurement_links=links)
                try:result['deployed_commit']=subprocess.check_output(['git','rev-parse','HEAD'],cwd=ROOT,text=True).strip()
                except (OSError,subprocess.SubprocessError):result['deployed_commit']='unavailable'
                transaction.rollback()
                return result
            finally:
                if transaction.is_active:transaction.rollback()
    finally:engine.dispose()


if __name__=='__main__':
    try:print(json.dumps(inspect(),indent=2,default=lambda v:str(v) if isinstance(v,Decimal) else str(v)))
    except Exception as exc:
        safe=str(exc) if isinstance(exc,RuntimeError) else type(exc).__name__+' / SQLSTATE '+str(getattr(getattr(exc,'orig',None),'pgcode',None))
        raise SystemExit('Read-only measurement trace stopped: '+safe)
