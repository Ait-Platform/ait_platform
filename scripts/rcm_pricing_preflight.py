"""Read-only Render RCM pricing diagnosis. Uses assigned DATABASE_URL; no app startup.
Run: python scripts/rcm_pricing_preflight.py
No migration or policy change is executed.
"""
import json
import os
from pathlib import Path
import sqlalchemy as sa
from sqlalchemy.engine import make_url
from alembic.config import Config
from alembic.script import ScriptDirectory

HOST='dpg-d4bkqsf5r7bs73989ia0-a'

def main():
    url=make_url(os.environ['DATABASE_URL'])
    if url.drivername=='postgres':url=url.set(drivername='postgresql')
    if url.host!=HOST or url.database!='ait_platform_db' or (url.port or 5432)!=5432:
        raise RuntimeError('STOP: configured database identity mismatch')
    engine=sa.create_engine(url)
    try:
        with engine.connect() as conn,conn.begin():
            conn.exec_driver_sql('SET TRANSACTION READ ONLY')
            conn.exec_driver_sql("SET LOCAL statement_timeout='15s'")
            identity=conn.execute(sa.text("""SELECT current_database() AS database,
                session_user AS login,current_user AS effective,current_setting('role') AS role,
                current_schema() AS schema,inet_server_port() AS port,
                inet_server_addr()::text AS backend""")).mappings().one()
            expected={'database':'ait_platform_db','login':'aitplatformdb_retirement',
                'effective':'ait_platform_db_user','role':'ait_platform_db_user','schema':'public','port':5432}
            if any(identity[k]!=v for k,v in expected.items()):
                raise RuntimeError('STOP: actual database identity mismatch')
            raw=conn.connection.driver_connection
            driver_host=raw.info.host if hasattr(raw,'info') else raw.get_dsn_parameters().get('host')
            if driver_host!=HOST:raise RuntimeError('STOP: actual driver hostname mismatch')
            print('Verified configured/driver hostname, database, login, effective/active role, schema and port.')
            print('Backend address (informational; DNS equality is not required):',identity['backend'])
            columns=conn.execute(sa.text("""SELECT column_name,data_type,character_maximum_length,is_nullable
                FROM information_schema.columns WHERE table_schema='public'
                AND table_name='system_settings' ORDER BY ordinal_position""")).mappings().all()
            print('Settings schema:',[dict(c) for c in columns])
            if not columns:raise RuntimeError('STOP: settings table missing or inaccessible')
            permissions=conn.execute(sa.text("""SELECT
                has_table_privilege(current_user,'public.system_settings','SELECT') AS select,
                has_table_privilege(current_user,'public.system_settings','INSERT') AS insert,
                has_table_privilege(current_user,'public.system_settings','UPDATE') AS update""")).mappings().one()
            print('Effective role settings permissions:',dict(permissions))
            if not all(permissions.values()):raise RuntimeError('STOP: insufficient pricing save permissions')
            value=conn.scalar(sa.text("SELECT value FROM public.system_settings WHERE key='rcm_token_pricing_v1'"))
            if value is None:print('Policy row absent: GET uses approved defaults; first save must retain full history.')
            else:
                policy=json.loads(value)
                if type(policy.get('version')) is not int or not isinstance(policy.get('history'),list):
                    raise RuntimeError('STOP: invalid policy structure')
                print('Policy exists; characters:',len(value),'version:',policy['version'],'history entries:',len(policy['history']))
            heads=tuple(conn.scalars(sa.text('SELECT version_num FROM public.alembic_version ORDER BY version_num')))
            print('Recorded heads:',heads)
            config=Config();config.set_main_option('script_location',str(Path(__file__).resolve().parents[1]/'migrations'))
            graph=ScriptDirectory.from_config(config)
            ancestors={r.revision for r in graph.iterate_revisions(heads,'base')}
            print('Settings creation revision in recorded ancestry:', 'e510e680be6d' in ancestors)
            print('Storage revision in recorded ancestry:', 'rcm_policy_storage_001' in ancestors)
            print('Read-only diagnosis complete. No migration or pricing update executed.')
    finally:engine.dispose()

if __name__=='__main__':main()
