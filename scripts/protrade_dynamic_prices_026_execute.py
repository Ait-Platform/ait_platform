"""Guarded manual Render execution of BOQ 026; --verify-only never writes."""
import argparse
import hashlib
import json
import os
from pathlib import Path

import sqlalchemy as sa
from sqlalchemy.engine import make_url
from sqlalchemy.pool import NullPool
from alembic import command
from alembic.config import Config
from alembic.script import ScriptDirectory

TARGET = 'protrade_dynamic_prices_026'
PARENT = 'protrade_project_boq_025'
HOST = 'dpg-d4bkqsf5r7bs73989ia0-a'
LOGIN = 'aitplatformdb_retirement'
ROLE = 'ait_platform_db_user'
SOURCE_HASH = '114140baeac3832d4630e6621df1a8fbc53806a7bdc143280347fccfb34c5a92'
UNITS = dict(zip(('Each','m','m\u00b2','m\u00b3','Hour','Hours','Days','kg','t','Loads','Sum','Item','Bags','Litres'),(f'UNIT-{i:03}' for i in range(1,15))))
ROOT = Path(__file__).resolve().parents[1]


def need(ok, message):
    if not ok:
        raise RuntimeError(message)


def identity(conn):
    actual = conn.exec_driver_sql('SELECT current_database(),session_user,current_user,current_setting(\'role\'),current_schema(),current_setting(\'port\'),inet_server_port()').one()
    need(tuple(actual) == ('ait_platform_db',LOGIN,ROLE,ROLE,'public','5432',5432), 'Runtime identity mismatch; do not change roles.')
    driver = conn.connection.driver_connection
    host = getattr(getattr(driver,'info',None),'host',None)
    if host is None and hasattr(driver,'get_dsn_parameters'):
        host = driver.get_dsn_parameters().get('host')
    need(host == HOST, 'Actual driver hostname mismatch.')
    return list(actual)


def heads(conn):
    return set(conn.exec_driver_sql('SELECT version_num FROM public.alembic_version').scalars())


def plan_only_026(graph, current):
    for head in current:
        need(graph.get_revision(head) is not None, 'Unknown recorded Alembic head.')
    steps = graph._upgrade_revs(TARGET, tuple(sorted(current)))
    planned = [step.revision.revision for step in steps]
    need(planned == [TARGET], 'Expected only pending revision 026; actual plan: '+repr(planned))
    return planned


def fingerprint(conn, table='public.protrade_boq_items'):
    need(table in ('public.protrade_boq_items','pg_temp.protrade_boq_items'), 'Unexpected fingerprint relation.')
    digest, count = hashlib.sha256(), 0
    # Per-statement options do not mutate SQLAlchemy 2 Connection options.
    result = conn.exec_driver_sql("SELECT (to_jsonb(p)-'activity_code'-'unit_id')::text FROM "+table+' p ORDER BY p.id', execution_options={'stream_results':True})
    try:
        for row in result:
            raw = row[0].encode('utf-8')
            digest.update(len(raw).to_bytes(8,'big'));digest.update(raw);count += 1
    finally:
        result.close()
    return count, digest.hexdigest()


def verify_pending(conn, graph):
    identity(conn)
    current = heads(conn)
    plan_only_026(graph,current)
    columns = {c['name'] for c in sa.inspect(conn).get_columns('protrade_boq_items',schema='public')}
    need(not columns.intersection(('activity_code','unit_id')), 'Partial/untracked 026 columns exist; stop for review.')
    uniques = sa.inspect(conn).get_unique_constraints('protrade_boq_items',schema='public')
    need(any(c['name']=='uq_protrade_boq_shop_trade_code' and c['column_names']==['shop_id','trade','code'] for c in uniques), 'Prerequisite code-only unique constraint differs.')
    return current


def verify_ready(conn, expected):
    identity(conn)
    need(heads(conn) == expected, 'Unexpected Alembic heads after migration.')
    ins = sa.inspect(conn)
    columns = {c['name']:c for c in ins.get_columns('protrade_boq_items',schema='public')}
    for name,size in (('activity_code',50),('unit_id',24)):
        c = columns.get(name)
        need(c is not None and isinstance(c['type'],sa.String) and c['type'].length==size and c['nullable'], 'Incorrect column: '+name)
    uniques = {c['name']:c['column_names'] for c in ins.get_unique_constraints('protrade_boq_items',schema='public')}
    need(uniques.get('uq_protrade_boq_shop_trade_code_unit')==['shop_id','trade','code','unit'] and 'uq_protrade_boq_shop_trade_code' not in uniques, 'Code/unit uniqueness verification failed.')
    need(conn.exec_driver_sql("SELECT convalidated FROM pg_constraint WHERE conrelid='public.protrade_boq_items'::regclass AND conname='ck_protrade_boq_unit' AND contype='c'").scalar() is True, 'Allowed-unit check is missing/unvalidated.')
    indexes = conn.exec_driver_sql("SELECT c.relname,i.indisvalid,i.indisready,i.indisunique,pg_get_indexdef(i.indexrelid) FROM pg_index i JOIN pg_class c ON c.oid=i.indexrelid WHERE i.indrelid='public.protrade_boq_items'::regclass AND c.relname IN ('ix_protrade_boq_activity_items','uq_protrade_boq_capture_description') ORDER BY c.relname").all()
    need(len(indexes)==2 and all(r[1] and r[2] for r in indexes), 'Required indexes are not ready.')
    need(any(r[0]=='uq_protrade_boq_capture_description' and r[3] for r in indexes), 'Description index is not unique.')
    rows = conn.exec_driver_sql('SELECT unit,unit_id,count(*) FROM public.protrade_boq_items GROUP BY unit,unit_id ORDER BY unit_id,unit').all()
    need(all(unit in UNITS and identifier==UNITS[unit] for unit,identifier,count in rows), 'Permanent unit mapping mismatch.')
    return dict(heads=sorted(expected),unit_counts=[list(r) for r in rows],indexes=[dict(name=r[0],definition=r[4]) for r in indexes])


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--verify-only',action='store_true',help='Read-only confirmation that 026 remains pending after 025 ancestry.')
    args = parser.parse_args()
    engine,committed = None,False
    try:
        source = (ROOT/'migrations/versions/protrade_dynamic_prices_026.py').read_text(encoding='utf-8-sig').replace('\r\n','\n')
        need(hashlib.sha256(source.encode()).hexdigest()==SOURCE_HASH, 'Migration source differs from the reviewed correction; deploy the corrected commit.')
        raw = os.environ.get('DATABASE_URL')
        need(bool(raw), 'Service-assigned DATABASE_URL is missing.')
        if raw.startswith('postgres://'):
            raw = 'postgresql://'+raw[len('postgres://'):]
        url = make_url(raw)
        need(url.get_backend_name()=='postgresql' and url.host==HOST and url.database=='ait_platform_db' and url.username==LOGIN and (url.port or 5432)==5432, 'Configured production identity mismatch.')
        cfg = Config(str(ROOT/'alembic.ini'))
        cfg.set_main_option('script_location',str(ROOT/'migrations'))
        cfg.attributes['skip_app_metadata'] = True
        graph = ScriptDirectory.from_config(cfg)
        rev = graph.get_revision(TARGET)
        need(rev.down_revision==PARENT and not rev.dependencies, 'Unexpected migration ancestry.')
        engine = sa.create_engine(url,poolclass=NullPool,echo=False)
        with engine.connect() as conn:
            conn.exec_driver_sql('SET TRANSACTION READ ONLY')
            before = verify_pending(conn,graph)
            print('READ-ONLY VERIFIED: 025 ancestry applied; 026 pending; no partial 026 columns.')
            print('Heads before:',json.dumps(sorted(before)))
            conn.rollback()
        if args.verify_only:
            return
        with engine.begin() as conn:
            conn.execution_options(stream_results=False)
            conn.exec_driver_sql("SET LOCAL lock_timeout='10s'")
            conn.exec_driver_sql("SET LOCAL statement_timeout='120s'")
            identity(conn)
            conn.exec_driver_sql('LOCK TABLE public.alembic_version IN SHARE ROW EXCLUSIVE MODE')
            before = verify_pending(conn,graph)
            need(conn.exec_driver_sql("SELECT has_schema_privilege(current_user,'public','USAGE') AND has_schema_privilege(current_user,'public','CREATE') AND has_table_privilege(current_user,'public.protrade_boq_items','SELECT') AND has_table_privilege(current_user,'public.protrade_boq_items','UPDATE') AND has_table_privilege(current_user,'public.alembic_version','SELECT') AND has_table_privilege(current_user,'public.alembic_version','INSERT') AND has_table_privilege(current_user,'public.alembic_version','UPDATE') AND has_table_privilege(current_user,'public.alembic_version','DELETE') AND pg_has_role(current_user,(SELECT relowner FROM pg_class WHERE oid='public.protrade_boq_items'::regclass),'USAGE')").scalar(), 'Required DDL/data permissions are missing.')
            conn.exec_driver_sql('LOCK TABLE public.protrade_boq_items IN ACCESS EXCLUSIVE MODE')
            original = fingerprint(conn)
            cfg.attributes['connection'] = conn
            command.upgrade(cfg,TARGET)
            expected = (before-{PARENT})|{TARGET}
            verify_ready(conn,expected)
            need(fingerprint(conn)==original, 'Original price-row preservation failed.')
            print('Verified before commit; existing price rows preserved:',original[0])
        committed = True
        with engine.connect() as conn:
            conn.exec_driver_sql('SET TRANSACTION READ ONLY')
            report = verify_ready(conn,expected)
            conn.rollback()
        print('SUCCESS: protrade_dynamic_prices_026 committed; schema ready.')
        print(json.dumps(report,indent=2))
    except Exception as exc:
        print('STOP: post-commit verification failed.' if committed else 'STOP: no successful commit confirmed; verify revision before retrying.')
        if isinstance(exc,RuntimeError):
            print(str(exc))
        else:
            original = getattr(exc,'orig',None)
            print('Error type:',type(exc).__name__,'SQLSTATE:',getattr(original,'sqlstate',None) or getattr(original,'pgcode',None))
        raise SystemExit(1) from None
    finally:
        if engine is not None:
            engine.dispose()


if __name__=='__main__':
    main()
