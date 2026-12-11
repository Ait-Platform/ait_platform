"""Manual Render command; never called by application startup. Retains verified service guards."""
import argparse
import hashlib
import json
import os
from pathlib import Path
import runpy
import sqlalchemy as sa
from sqlalchemy.engine import make_url
from sqlalchemy.pool import NullPool
from alembic import command
from alembic.config import Config
from alembic.script import ScriptDirectory

ROOT = Path(__file__).resolve().parents[1]
TARGET = 'protrade_geometry_027'
PARENT = 'protrade_dynamic_prices_026'
SOURCE_HASHES = {'migrations/versions/protrade_geometry_027.py': 'a0c082d3feb30a59ed552efd6919b17875c8a1c48a71d2d6bbeab92395a2b3df', 'migrations/sql/protrade_geometry_027_schema.sql': 'f4189e790f762c031eaf26519c67dd86caad04ff004fb21fac824fe84c678f66'}
# Reuse established identity checks without invoking its migration command.
protocol = runpy.run_path(str(ROOT/'scripts/protrade_dynamic_prices_026_execute.py'))
need, identity, heads = (protocol[key] for key in ('need','identity','heads'))
HOST, LOGIN = protocol['HOST'], protocol['LOGIN']


def pending(conn, graph):
    identity(conn)
    current = heads(conn)
    for head in current:
        need(graph.get_revision(head) is not None, 'Unknown Alembic head.')
    steps = graph._upgrade_revs(TARGET, tuple(sorted(current)))
    need([s.revision.revision for s in steps] == [TARGET], 'Migration plan must contain only 027; review all recorded heads.')
    need(PARENT in current, '026 must be a current head; stop for ancestry review.')
    need(conn.exec_driver_sql("SELECT to_regclass('public.protrade_boq_geometry') IS NULL AND to_regclass('public.protrade_boq_geometry_cost_link') IS NULL").scalar(), 'Partial/untracked geometry schema exists.')
    return current


def verify(conn, expected):
    identity(conn)
    need(heads(conn) == expected, 'Alembic heads differ; unrelated heads must be preserved.')
    inspector = sa.inspect(conn)
    for table, columns in {
        'protrade_boq_geometry': {'id','project_id','user_id','node_id','structural_id','inherits_id','label','data','revision','created_at','updated_at'},
        'protrade_boq_geometry_cost_link': {'cost_item_id','project_id','user_id','geometry_id','basis'},
    }.items():
        need({c['name'] for c in inspector.get_columns(table,schema='public')} == columns, 'Geometry schema columns differ: '+table)
    need(conn.exec_driver_sql("SELECT count(*) FROM pg_trigger WHERE tgrelid IN ('public.protrade_boq_geometry'::regclass,'public.protrade_boq_geometry_cost_link'::regclass) AND NOT tgisinternal AND tgenabled='O'").scalar() == 2, 'Ownership triggers are not ready.')
    need(conn.exec_driver_sql("SELECT count(*) FROM pg_index WHERE indrelid IN ('public.protrade_boq_geometry'::regclass,'public.protrade_boq_geometry_cost_link'::regclass) AND NOT(indisvalid AND indisready)").scalar() == 0, 'Geometry indexes are not ready.')
    need(conn.exec_driver_sql("SELECT count(*) FROM pg_constraint WHERE conrelid IN ('public.protrade_boq_geometry'::regclass,'public.protrade_boq_geometry_cost_link'::regclass) AND NOT convalidated").scalar() == 0, 'Unvalidated geometry constraints.')
    need(conn.exec_driver_sql("SELECT count(*) FROM pg_constraint WHERE conrelid IN ('public.protrade_boq_geometry'::regclass,'public.protrade_boq_geometry_cost_link'::regclass)").scalar() == 16, 'Geometry constraints are missing or differ.')
    need(conn.exec_driver_sql("SELECT count(*) FROM pg_index WHERE indrelid IN ('public.protrade_boq_geometry'::regclass,'public.protrade_boq_geometry_cost_link'::regclass)").scalar() == 6, 'Geometry indexes are missing or differ.')
    return sorted(expected)


def main():
    parser=argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--verify-only',action='store_true')
    parser.add_argument('--backup-confirmed',action='store_true',help='Operator confirms a current backup and separate migration authorisation.')
    args=parser.parse_args()
    engine=None
    committed=False
    try:
        for relative, expected_hash in SOURCE_HASHES.items():
            source=(ROOT/relative).read_text(encoding='utf-8-sig').replace('\r\n','\n')
            need(hashlib.sha256(source.encode()).hexdigest()==expected_hash,'Migration source differs from the reviewed geometry migration: '+relative)
        raw=os.environ.get('DATABASE_URL','')
        if raw.startswith('postgres://'):
            raw='postgresql://'+raw[len('postgres://'):]
        url=make_url(raw)
        need(url.get_backend_name()=='postgresql' and url.host==HOST and url.database=='ait_platform_db' and url.username==LOGIN and (url.port or 5432)==5432, 'Configured service identity mismatch; do not expose or substitute credentials.')
        cfg=Config(str(ROOT/'alembic.ini'))
        cfg.set_main_option('script_location',str(ROOT/'migrations'))
        cfg.attributes['skip_app_metadata']=True
        graph=ScriptDirectory.from_config(cfg)
        revision=graph.get_revision(TARGET)
        need(revision.down_revision==PARENT and not revision.dependencies,'Unexpected migration ancestry.')
        engine=sa.create_engine(url,poolclass=NullPool,echo=False)
        with engine.connect() as conn:
            conn.exec_driver_sql('SET TRANSACTION READ ONLY')
            current=heads(conn)
            if TARGET in current:
                print('Already applied; verified heads:',verify(conn,current))
                conn.rollback()
                return
            before=pending(conn,graph)
            conn.rollback()
            print('Identity and pending 027 plan verified; heads:',sorted(before))
        if args.verify_only:
            return
        need(args.backup_confirmed,'A current backup and separate production migration authorisation are required.')
        with engine.begin() as conn:
            conn.execution_options(stream_results=False)
            conn.exec_driver_sql("SET LOCAL lock_timeout='10s'")
            conn.exec_driver_sql("SET LOCAL statement_timeout='120s'")
            conn.exec_driver_sql('LOCK TABLE public.alembic_version IN SHARE ROW EXCLUSIVE MODE')
            before=pending(conn,graph)
            cfg.attributes['connection']=conn
            command.upgrade(cfg,TARGET)
            expected=(before-{PARENT})|{TARGET}
            verify(conn,expected)
            print('Pre-commit schema verification passed; transaction will commit.')
        committed=True
        with engine.connect() as conn:
            conn.exec_driver_sql('SET TRANSACTION READ ONLY')
            print('Committed and verified:',verify(conn,expected))
            conn.rollback()
    except Exception as exc:
        print('STOP: post-commit verification failed.' if committed else 'STOP: no successful commit; transaction rolled back on failure.')
        if isinstance(exc,RuntimeError):
            print(str(exc))
        else:
            original=getattr(exc,'orig',None)
            print('Error type:',type(exc).__name__,'SQLSTATE:',getattr(original,'sqlstate',None) or getattr(original,'pgcode',None))
        raise SystemExit(1) from None
    finally:
        if engine is not None:
            engine.dispose()


if __name__=='__main__':
    main()
