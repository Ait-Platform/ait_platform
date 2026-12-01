"""Read-only Render preflight for pm_debtor_lifecycle_001; never runs upgrades."""
import argparse
import ast
import os
import re
from pathlib import Path

import sqlalchemy as sa
from sqlalchemy.engine import make_url
from alembic.config import Config
from alembic.script import ScriptDirectory

ROOT = Path(__file__).resolve().parents[1]
TARGET = 'pm_debtor_lifecycle_001'
HOST = 'dpg-d4bkqsf5r7bs73989ia0-a'
CODE = """rpad(left(upper(regexp_replace(coalesce(name,''),'[^[:alpha:]]','','g')),3),3,'X') ||
CASE WHEN length(id::text)<3 THEN lpad(id::text,3,'0') ELSE id::text END"""


def require(ok, message):
    if not ok:
        raise SystemExit('STOP: ' + message)


def normalize(body):
    # Deliberately conservative: semantic rewrites require renewed review.
    return re.sub(r'\s+', ' ', body).strip()


def closure(scripts, heads):
    found, todo = set(), list(heads)
    while todo:
        item = scripts.get_revision(todo.pop())
        require(item is not None, 'Unknown migration revision')
        if item.revision in found:
            continue
        found.add(item.revision)
        todo.extend(item._all_down_revisions)
    return found


def checks(conn, scripts):
    def rows(sql, **params):
        return conn.execute(sa.text(sql), params).mappings().all()

    def scalar(sql, **params):
        return conn.scalar(sa.text(sql), params)

    identity = rows("""SELECT current_database() AS db, session_user AS login,
        current_user AS effective, current_setting('role') AS role,
        current_schema() AS schema, inet_server_port() AS port,
        current_setting('transaction_read_only') AS readonly""")[0]
    require(dict(identity) == dict(db='ait_platform_db', login='aitplatformdb_retirement',
        effective='ait_platform_db_user', role='ait_platform_db_user', schema='public',
        port=5432, readonly='on'), 'Runtime identity mismatch')
    driver = conn.connection.driver_connection
    driver_host = driver.info.host if hasattr(driver, 'info') else driver.get_dsn_parameters()['host']
    require(driver_host == HOST, 'Driver hostname mismatch')
    print('PASS: configured/driver host and independent runtime identities')
    heads = list(conn.execute(sa.text('SELECT version_num FROM public.alembic_version')).scalars())
    applied = closure(scripts, heads)
    target = scripts.get_revision(TARGET)
    source = ast.parse(Path(target.path).read_text(encoding='utf-8-sig'))
    updates = [node.args[0].value for node in ast.walk(source)
        if isinstance(node, ast.Call) and isinstance(node.func, ast.Attribute)
        and node.func.attr == 'execute' and node.args
        and isinstance(node.args[0], ast.Constant) and isinstance(node.args[0].value, str)
        and node.args[0].value.lstrip().upper().startswith('UPDATE ')]
    require(len(updates) == 1 and normalize(updates[0]) ==
        normalize('UPDATE bil_tenant SET customer_code= ' + CODE),
        'Backfill SQL changed; renew trigger and projection review')
    require(target.down_revision == 'pm_soa_004' and target.dependencies == 'pm_tenant_002',
            'Target ancestry changed')
    require(TARGET not in applied, 'Target already applied; use post-migration verification')
    # Planning only: these Script objects are never executed.
    plan = [step.revision.revision for step in scripts._upgrade_revs(TARGET, tuple(heads))]
    print('Existing heads:', heads, 'Proposed plan:', plan)
    require(plan == [TARGET], 'Outstanding prerequisites require separate review/approval')
    require(closure(scripts, [target.down_revision, target.dependencies]) <= applied,
            'Missing prerequisite ancestry')

    inspector = sa.inspect(conn)
    cols = {c['name']: c for c in inspector.get_columns('bil_tenant', schema='public')}
    require({'id', 'name', 'property_id', 'sectional_unit_id'} <= cols.keys(), 'Missing tenant columns')
    require(isinstance(cols['id']['type'], sa.Integer) and isinstance(cols['name']['type'], sa.String),
            'Unexpected tenant id/name types')
    require(not ({'customer_code', 'pm_archived_at', 'pm_lifecycle_history', 'pm_test_origin'} & cols.keys()),
            'Target column collision / partial migration')
    for name in ('bil_pm_test_record', 'bil_pm_test_cleanup', 'uq_pm_customer_code'):
        require(scalar('SELECT to_regclass(:name) IS NULL', name='public.' + name), 'Object collision: ' + name)
    require(not scalar("SELECT EXISTS(SELECT 1 FROM pg_proc WHERE pronamespace='public'::regnamespace AND proname='pm_customer_code_guard')"), 'Function collision')
    require(not scalar("SELECT EXISTS(SELECT 1 FROM pg_constraint WHERE conrelid='public.bil_tenant'::regclass AND conname IN ('uq_pm_customer_code','ck_pm_customer_code','ck_pm_lifecycle_history'))"), 'Constraint collision')
    require(scalar("SELECT pg_has_role(current_user,relowner,'USAGE') FROM pg_class WHERE oid='public.bil_tenant'::regclass"), 'Tenant ownership required for ALTER/TRIGGER')
    for priv in ('USAGE', 'CREATE'):
        require(scalar("SELECT has_schema_privilege(current_user,'public',:p)", p=priv), 'Missing schema privilege: ' + priv)
    for priv in ('SELECT', 'UPDATE', 'REFERENCES', 'TRIGGER'):
        require(scalar("SELECT has_table_privilege(current_user,'public.bil_tenant',:p)", p=priv), 'Missing tenant privilege: ' + priv)
    require(not scalar("SELECT relrowsecurity OR relforcerowsecurity OR relkind<>'r' OR relispartition FROM pg_class WHERE oid='public.bil_tenant'::regclass"), 'RLS/partitioned/nonordinary tenant table requires review')
    require(not scalar("SELECT EXISTS(SELECT 1 FROM pg_inherits WHERE inhparent='public.bil_tenant'::regclass OR inhrelid='public.bil_tenant'::regclass)"), 'Tenant inheritance requires review')
    require(not scalar("SELECT EXISTS(SELECT 1 FROM pg_rewrite WHERE ev_class='public.bil_tenant'::regclass AND ev_type='2')"), 'UPDATE rules require review')
    require(not any(c.get('computed') for c in cols.values()), 'Generated-column trigger dependencies require review')

    triggers = rows("""SELECT t.tgname, t.tgtype, t.tgenabled, t.tgnargs,
        t.tgqual IS NULL AS no_when, t.tgconstraint=0 AS ordinary,
        pg_get_triggerdef(t.oid,true) AS definition,
        ARRAY(SELECT a.attname::text FROM unnest(t.tgattr::smallint[]) n
          JOIN pg_attribute a ON a.attrelid=t.tgrelid AND a.attnum=n ORDER BY a.attname) AS columns,
        p.proname, n.nspname, l.lanname, p.prosecdef, p.proconfig,
        p.prorettype='trigger'::regtype AS returns_trigger, p.pronargs,
        p.prosrc, pg_get_functiondef(p.oid) AS function_definition
        FROM pg_trigger t JOIN pg_proc p ON p.oid=t.tgfoid
        JOIN pg_namespace n ON n.oid=p.pronamespace JOIN pg_language l ON l.oid=p.prolang
        WHERE t.tgrelid='public.bil_tenant'::regclass AND NOT t.tgisinternal
        ORDER BY t.tgname""")
    known = [t for t in triggers if t['tgname'] == 'pm_tenant_unit_property_check']
    require(len(known) == 1, 'Expected integrity trigger missing')
    t = known[0]
    print(t['definition'])
    print(t['function_definition'])
    expected_body = re.search(r'AS \$function\$(.*?)\$function\$',
        (ROOT / 'docs/sql/pm_tenant_002.pgadmin.sql').read_text(encoding='utf-8'), re.S).group(1)
    require(t['tgtype'] == 23 and t['tgenabled'] == 'O' and t['tgnargs'] == 0
        and t['no_when'] and t['ordinary']
        and t['columns'] == ['property_id', 'sectional_unit_id']
        and t['proname'] == 'pm_tenant_validate_unit' and t['nspname'] == 'public'
        and t['lanname'] == 'plpgsql' and not t['prosecdef'] and not t['proconfig']
        and t['returns_trigger'] and t['pronargs'] == 0
        and normalize(t['prosrc']) == normalize(expected_body),
        'Live integrity trigger/function differs from reviewed definition')
    require(scalar("SELECT current_setting('session_replication_role')") == 'origin', 'Unexpected trigger firing mode')
    # Include disabled triggers in review: never silently allow an unknown UPDATE path.
    require(not [x['tgname'] for x in triggers if x['tgtype'] & 16 and x['tgname'] != t['tgname']],
            'Additional UPDATE triggers require review')
    require(not scalar("SELECT EXISTS(SELECT 1 FROM pg_trigger WHERE tgrelid='public.bil_tenant'::regclass AND tgname='pm_customer_code_guard')"), 'Target trigger collision')
    print('PASS: reviewed trigger excludes customer_code; function and safeguards preserved')
    invalid_links = scalar("""SELECT count(*) FROM public.bil_tenant t
        LEFT JOIN public.bil_sectional_unit u ON u.id=t.sectional_unit_id
        WHERE t.sectional_unit_id IS NOT NULL AND
        (u.id IS NULL OR t.property_id IS NULL OR u.property_id IS NULL OR u.property_id<>t.property_id)""")
    require(invalid_links == 0, 'Existing unit/property inconsistencies: ' + str(invalid_links))
    stats = rows("""WITH proposed AS (SELECT id, """ + CODE + """ AS code FROM public.bil_tenant)
        SELECT count(*) AS tenants, count(DISTINCT code) AS unique_codes,
        count(*) FILTER (WHERE code IS NULL OR length(code)>32 OR
          NOT (code ~ '^[[:alpha:]]{3}[0-9]{3,}$' AND code=upper(code)) OR
          substring(code FROM 4)::bigint IS DISTINCT FROM id) AS invalid_codes FROM proposed""")[0]
    require(stats['invalid_codes'] == 0 and stats['tenants'] == stats['unique_codes'], 'Proposed code constraint/uniqueness failure')
    print('PASS: SELECT-only backfill projection:', dict(stats))
    print('PASS: read-only preflight complete; no migration executed. Backup/rehearsal and explicit execution approval remain required. RCM and unrelated work remain on HOLD.')


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--expected-commit', required=True)
    args = parser.parse_args()
    require(re.fullmatch('[0-9a-f]{40}', args.expected_commit) is not None, 'Supply approved full commit SHA')
    require(os.environ.get('RENDER') == 'true' and os.environ.get('RENDER_GIT_COMMIT') == args.expected_commit,
            'Run on the approved deployed Render commit')
    raw = os.environ.get('DATABASE_URL', '')
    require(bool(raw), 'Assigned DATABASE_URL missing')
    url = make_url(re.sub(r'^postgres:', 'postgresql:', raw))
    require(url.get_backend_name() == 'postgresql' and (url.host, url.database, url.port or 5432)
        == (HOST, 'ait_platform_db', 5432), 'Configured identity mismatch')
    cfg = Config()
    cfg.set_main_option('script_location', str(ROOT / 'migrations'))
    scripts = ScriptDirectory.from_config(cfg)  # Does not load env.py or create_app().
    engine = sa.create_engine(url, poolclass=sa.pool.NullPool, connect_args={'connect_timeout': 10})
    try:
        with engine.connect() as conn:
            tx = conn.begin()
            try:
                conn.exec_driver_sql('SET TRANSACTION ISOLATION LEVEL REPEATABLE READ READ ONLY')
                conn.exec_driver_sql("SET LOCAL lock_timeout='5s'")
                conn.exec_driver_sql("SET LOCAL statement_timeout='30s'")
                checks(conn, scripts)
            finally:
                tx.rollback()
    finally:
        engine.dispose()


if __name__ == '__main__':
    try:
        main()
    except SystemExit:
        raise
    except Exception as exc:
        # Driver exceptions can contain connection secrets; report only the type.
        raise SystemExit('STOP: preflight failed (' + type(exc).__name__ + '); review securely') from None
