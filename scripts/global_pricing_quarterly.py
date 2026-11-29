"""Draft-only scheduler entry point WITHOUT Flask application startup.
No publication, gateway request or token operation. Deployment needs approval.
"""
import argparse
import importlib
import os
from pathlib import Path
import sys
import types
import sqlalchemy as sa
from sqlalchemy.engine import make_url

def main():
    parser=argparse.ArgumentParser()
    parser.add_argument('--allow-production-drafts',action='store_true')
    args=parser.parse_args()
    raw=os.environ.get('DATABASE_URL','')
    if raw.startswith('postgres://'):raw='postgresql://'+raw[len('postgres://'):]
    url=make_url(raw)
    production=args.allow_production_drafts
    expected_host='dpg-d4bkqsf5r7bs73989ia0-a'
    if production:
        if (url.host,url.database,url.port or 5432)!=(expected_host,'ait_platform_db',5432):
            raise RuntimeError('Production connection configuration does not match recorded identity')
    elif url.host not in ('localhost','127.0.0.1') or url.database!='ait_local_db':
        raise RuntimeError('Only verified loopback local database is allowed without production-draft authorisation')
    root=Path(__file__).resolve().parents[1]
    package=types.ModuleType('ait_quarterly');package.__path__=[str(root/'app/payments')]
    sys.modules['ait_quarterly']=package
    workflow=importlib.import_module('ait_quarterly.quarterly_prices')
    engine=sa.create_engine(url,connect_args={'connect_timeout':10})
    try:
        with engine.begin() as conn:
            conn.execute(sa.text("SET LOCAL lock_timeout='5s'"))
            conn.execute(sa.text("SET LOCAL statement_timeout='60s'"))
            identity=conn.execute(sa.text("SELECT current_database(),session_user,current_user,current_setting('role'),current_schema(),inet_server_port()" )).one()
            if production:
                if tuple(identity)!=('ait_platform_db','aitplatformdb_retirement','ait_platform_db_user','ait_platform_db_user','public',5432):
                    raise RuntimeError('Production identity guard failed')
                driver=conn.connection.driver_connection
                driver_host=driver.info.host if hasattr(driver,'info') else driver.get_dsn_parameters().get('host')
                if driver_host!=expected_host:raise RuntimeError('Driver hostname guard failed')
            elif identity[0]!='ait_local_db' or identity[4]!='public':
                raise RuntimeError('Local database identity guard failed')
            conn.execute(sa.text('SET LOCAL search_path TO public'))
            review=workflow.create_due_review(types.SimpleNamespace(execute=conn.execute,scalar=conn.scalar))
        print('Quarterly draft prepared: '+review+'; live prices unchanged, Admin publication required.')
    finally:engine.dispose()

if __name__=='__main__':
    try:main()
    except Exception:
        raise SystemExit('Quarterly draft stopped. Transaction rolled back; review identity, schema and approved policy. No prices were published.')
