"""Read-only production code plan by default; explicit guarded data-only repair."""
import argparse
import hashlib
import json
import os
from pathlib import Path
import runpy
import sqlalchemy as sa
from sqlalchemy.engine import make_url
from sqlalchemy.pool import NullPool
from alembic.config import Config
from alembic.script import ScriptDirectory

ROOT=Path(__file__).resolve().parents[1]
protocol=runpy.run_path(str(ROOT/'scripts/protrade_dynamic_prices_026_execute.py'))
need,identity,heads=(protocol[k] for k in ('need','identity','heads'))
SOURCE_HASHES = {'app/program_mechanic/boq_activity_codes.py': '1a619896bf219878c50fcde818d5ad3430651f480dbada619a2b721577b65629', 'scripts/sql/protrade_boq_code_plan.sql': '50ee39b76102c3fd4cc0576d12fd2cacf6bf010ac6d9f39a6e4ee8c6df89fc74', 'scripts/sql/protrade_boq_code_repair.sql': '9117d9274236eb9fbfa7555f1ce784f16c0a54cb8e463354491c78fcd7dd6691'}


def preflight(conn,graph):
    identity(conn)
    current=heads(conn);applied=set()
    def visit(key):
        if key in applied:return
        revision=graph.get_revision(key)
        need(revision is not None,'Unknown Alembic revision; stop for review.')
        applied.add(key)
        for parents in (revision.down_revision,revision.dependencies):
            for parent in (parents if isinstance(parents,(list,tuple)) else [parents] if parents else []):visit(parent)
    for head in current:visit(head)
    need('protrade_geometry_027' in applied,'Migration 027 ancestry is required; no stamping or schema repair is allowed here.')
    return current


def main():
    parser=argparse.ArgumentParser(description=__doc__)
    mode=parser.add_mutually_exclusive_group()
    mode.add_argument('--apply',action='store_true')
    mode.add_argument('--plan',action='store_true',help='Read-only identity, ancestry and proposed correction report (default).')
    parser.add_argument('--backup-confirmed',action='store_true')
    args=parser.parse_args();engine=None;committed=False
    try:
        for path,expected in SOURCE_HASHES.items():
            source=(ROOT/path).read_text(encoding='utf-8-sig').replace('\r\n','\n')
            need(hashlib.sha256(source.encode()).hexdigest()==expected,'Reviewed code-repair source differs: '+path)
        raw=os.environ.get('DATABASE_URL','')
        if raw.startswith('postgres://'):raw='postgresql://'+raw[len('postgres://'):]
        url=make_url(raw)
        need(url.get_backend_name()=='postgresql' and url.host==protocol['HOST'] and url.database=='ait_platform_db' and url.username==protocol['LOGIN'] and (url.port or 5432)==5432,'Configured service identity mismatch.')
        cfg=Config(str(ROOT/'alembic.ini'));cfg.set_main_option('script_location',str(ROOT/'migrations'));graph=ScriptDirectory.from_config(cfg)
        engine=sa.create_engine(url,poolclass=NullPool,echo=False)
        query=(ROOT/'scripts/sql/protrade_boq_code_plan.sql').read_text(encoding='utf-8')
        with engine.connect() as conn:
            conn.exec_driver_sql('SET TRANSACTION READ ONLY');before=preflight(conn,graph)
            plan=[dict(r) for r in conn.exec_driver_sql(query).mappings()]
            print(json.dumps(dict(heads=sorted(before),plan=plan),indent=2,default=str));conn.rollback()
        need(not any(r['issue'] for r in plan),'Code mapping/collision requires review; no data has been changed.')
        if not args.apply:return
        need(args.backup_confirmed,'Confirm a current backup and explicit production data-repair authorisation.')
        with engine.begin() as conn:
            conn.execution_options(stream_results=False)
            conn.exec_driver_sql("SET LOCAL lock_timeout='10s'");conn.exec_driver_sql("SET LOCAL statement_timeout='120s'")
            conn.exec_driver_sql('LOCK TABLE public.alembic_version IN SHARE MODE')
            need(preflight(conn,graph)==before,'Alembic heads changed; recheck the repair plan.')
            need(conn.exec_driver_sql("SELECT has_database_privilege(current_user,current_database(),'TEMP') AND has_table_privilege(current_user,'public.protrade_project_activity','UPDATE') AND has_table_privilege(current_user,'public.protrade_boq_items','UPDATE') AND has_table_privilege(current_user,'public.protrade_boq_items','INSERT') AND has_sequence_privilege(current_user,pg_get_serial_sequence('public.protrade_boq_items','id'),'USAGE')").scalar(),'Required data-repair permissions are missing; no grants or role changes are allowed here.')
            conn.exec_driver_sql((ROOT/'scripts/sql/protrade_boq_code_repair.sql').read_text(encoding='utf-8'))
            need(heads(conn)==before,'Unrelated Alembic heads changed.')
        committed=True
        with engine.connect() as conn:
            conn.exec_driver_sql('SET TRANSACTION READ ONLY');need(preflight(conn,graph)==before,'Post-commit Alembic verification failed.')
            remaining=conn.exec_driver_sql(query).all();need(not remaining,'Generic code repair remains incomplete.');conn.rollback()
        print('Code correction committed and verified; financial values, IDs and Alembic revisions preserved.')
    except Exception as exc:
        print('STOP: post-commit verification failed.' if committed else 'STOP: no successful commit; repair transaction rolls back on failure.')
        if isinstance(exc,RuntimeError):print(str(exc))
        else:
            original=getattr(exc,'orig',None)
            print('Error type:',type(exc).__name__,'SQLSTATE:',getattr(original,'pgcode',None))
            if getattr(original,'pgcode',None)=='P0001':print(getattr(getattr(original,'diag',None),'message_primary','Data repair requires review.'))
        raise SystemExit(1) from None
    finally:
        if engine is not None:engine.dispose()


if __name__=='__main__':main()
