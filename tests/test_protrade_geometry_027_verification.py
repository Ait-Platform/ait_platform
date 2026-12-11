"""Complete local PostgreSQL 027 execution/verification; no production connections."""
import hashlib
import os
from pathlib import Path
import runpy
from types import SimpleNamespace
import unittest
from unittest.mock import patch

from alembic import command
from alembic.config import Config
from alembic.script import ScriptDirectory
from dotenv import dotenv_values
import sqlalchemy as sa
from sqlalchemy.engine import make_url
from sqlalchemy.pool import NullPool

ROOT=Path(__file__).resolve().parents[1]
TARGET='protrade_geometry_027'
PARENT='protrade_dynamic_prices_026'
OTHER='pm_owner_002'


class GeometryMigrationVerificationTests(unittest.TestCase):
    def setUp(self):
        url=make_url(os.environ.get('PM_LEASE_TEST_DATABASE_URL') or dotenv_values(ROOT/'.env')['DATABASE_URL'])
        self.assertIn(url.host,('localhost','127.0.0.1'))
        self.assertEqual(url.database,'ait_local_db')
        self.engine=sa.create_engine(url,poolclass=NullPool)
        self.conn=self.engine.connect()
        self.addCleanup(self.engine.dispose)
        self.addCleanup(self.conn.close)
        self.assertEqual(self.conn.exec_driver_sql('SELECT current_database()').scalar(),'ait_local_db')
        self.version=int(self.conn.exec_driver_sql("SELECT current_setting('server_version_num')").scalar())
        self.conn.exec_driver_sql('CREATE TEMP TABLE geometry_verify_seed(id integer)')
        self.schema=self.conn.exec_driver_sql('SELECT pg_my_temp_schema()::regnamespace::text').scalar()
        self.conn.exec_driver_sql('SET search_path TO '+self.schema)
        self.conn.exec_driver_sql('CREATE TABLE "user"(id integer PRIMARY KEY)')
        self.conn.exec_driver_sql('CREATE TABLE protrade_project_boq(id integer PRIMARY KEY,user_id integer)')
        self.conn.exec_driver_sql('CREATE TABLE protrade_project_node(id integer PRIMARY KEY,project_id integer,user_id integer)')
        self.conn.exec_driver_sql('CREATE TABLE protrade_project_cost_item(id integer PRIMARY KEY,project_id integer,user_id integer)')
        self.conn.exec_driver_sql('INSERT INTO "user" VALUES(1); INSERT INTO protrade_project_boq VALUES(1,1); INSERT INTO protrade_project_node VALUES(1,1,1); INSERT INTO protrade_project_cost_item VALUES(1,1,1)')
        self.conn.exec_driver_sql('CREATE TABLE alembic_version(version_num varchar(64) PRIMARY KEY)')
        self.conn.execute(sa.text('INSERT INTO alembic_version VALUES(:p),(:o)'),dict(p=PARENT,o=OTHER))
        self.conn.commit()
        self.cfg=Config(str(ROOT/'alembic.ini'))
        self.cfg.set_main_option('script_location',str(ROOT/'migrations'))
        self.cfg.attributes.update(connection=self.conn,skip_app_metadata=True)
        self.graph=ScriptDirectory.from_config(self.cfg)
        self.wrapper=runpy.run_path(str(ROOT/'scripts/protrade_geometry_027_execute.py'))
        # The only DDL adaptation: pg_temp functions need explicit schema lookup.
        def qualify(conn,cursor,statement,parameters,context,executemany):
            for name in ('protrade_boq_geometry_guard','protrade_boq_geometry_link_guard'):
                statement=statement.replace(name+'()',self.schema+'.'+name+'()')
            return statement,parameters
        sa.event.listen(self.conn,'before_cursor_execute',qualify,retval=True)
        inspector=sa.inspect(self.conn)
        self.inspector=SimpleNamespace(get_columns=lambda table,schema:inspector.get_columns(table,schema=self.schema))
        self.proxy=SimpleNamespace(exec_driver_sql=lambda sql:self.conn.exec_driver_sql(self.local_sql(sql)))

    def local_sql(self,sql):
        return sql.replace('public.',self.schema+'.').replace("'public'","'"+self.schema+"'")

    def identity(self,conn):
        # Test-only local identity, never an option on the production command.
        self.assertEqual(self.conn.exec_driver_sql('SELECT current_database()').scalar(),'ait_local_db')
        self.assertEqual(self.conn.connection.driver_connection.get_dsn_parameters()['host'],self.engine.url.host)

    def wrapped(self,name,*args):
        fn=self.wrapper[name]
        with patch.dict(fn.__globals__,identity=self.identity),patch.object(sa,'inspect',return_value=self.inspector):
            return fn(self.proxy,*args)

    def heads(self):
        return set(self.conn.exec_driver_sql('SELECT version_num FROM alembic_version').scalars())

    def assert_pending_unchanged(self):
        self.assertEqual(self.heads(),{PARENT,OTHER})
        self.assertIsNone(self.conn.exec_driver_sql("SELECT to_regclass('protrade_boq_geometry')").scalar())
        self.assertEqual(self.conn.exec_driver_sql('SELECT * FROM protrade_project_cost_item').all(),[(1,1,1)])

    def test_complete_alembic_wrapper_verification_rollback_commit_and_unrelated_head(self):
        self.assertEqual(self.wrapped('pending',self.graph),{PARENT,OTHER})
        savepoint=self.conn.begin_nested()
        command.upgrade(self.cfg,TARGET)
        self.assertEqual(self.wrapped('verify',{TARGET,OTHER}),sorted([TARGET,OTHER]))
        counts=dict(self.conn.exec_driver_sql("SELECT contype,count(*) FROM pg_constraint WHERE conrelid IN ('protrade_boq_geometry'::regclass,'protrade_boq_geometry_cost_link'::regclass) GROUP BY contype").all())
        self.assertEqual({k:v for k,v in counts.items() if k!='n'},{'c':5,'f':8,'p':2,'u':1})
        self.assertEqual(counts.get('n',0),15 if self.version>=180000 else 0)
        if self.version>=180000:
            self.assertEqual(sum(counts.values()),31)
            with self.assertRaisesRegex(RuntimeError,'Geometry constraints are missing or differ'):
                self.wrapper['need'](sum(counts.values())==16,'Geometry constraints are missing or differ.')
        savepoint.rollback()
        self.assert_pending_unchanged()
        command.upgrade(self.cfg,TARGET)
        self.wrapped('verify',{TARGET,OTHER})
        self.conn.commit()
        self.conn.exec_driver_sql('SET TRANSACTION READ ONLY')
        self.wrapped('verify',{TARGET,OTHER})
        self.assertEqual(self.conn.exec_driver_sql('SELECT * FROM protrade_project_cost_item').all(),[(1,1,1)])
        self.conn.rollback()

    def test_rejects_missing_replaced_unvalidated_and_extra_constraints_then_rolls_back(self):
        alterations=[
            'ALTER TABLE protrade_boq_geometry DROP CONSTRAINT protrade_boq_geometry_label_check',
            'ALTER TABLE protrade_boq_geometry DROP CONSTRAINT protrade_boq_geometry_label_check; ALTER TABLE protrade_boq_geometry ADD CONSTRAINT protrade_boq_geometry_label_check CHECK(length(trim(label))>=0)',
            'ALTER TABLE protrade_boq_geometry DROP CONSTRAINT protrade_boq_geometry_node_id_fkey; ALTER TABLE protrade_boq_geometry ADD CONSTRAINT protrade_boq_geometry_node_id_fkey FOREIGN KEY(node_id) REFERENCES protrade_project_cost_item(id) ON DELETE CASCADE',
            'ALTER TABLE protrade_boq_geometry ALTER COLUMN label DROP NOT NULL',
            'ALTER TABLE protrade_boq_geometry DROP CONSTRAINT protrade_boq_geometry_label_check; ALTER TABLE protrade_boq_geometry ADD CONSTRAINT protrade_boq_geometry_label_check CHECK(length(trim(label))>0) NOT VALID',
            'ALTER TABLE protrade_boq_geometry ADD CONSTRAINT unexpected CHECK(revision<10)',
        ]
        for alteration in alterations:
            with self.subTest(alteration=alteration):
                savepoint=self.conn.begin_nested()
                try:
                    command.upgrade(self.cfg,TARGET)
                    self.conn.exec_driver_sql(alteration)
                    with self.assertRaises((sa.exc.DBAPIError,RuntimeError)):
                        self.wrapped('verify',{TARGET,OTHER})
                finally:
                    savepoint.rollback()
                self.assert_pending_unchanged()

    def test_manual_sql_shared_verification_rerun_and_failed_verification_rollback(self):
        manual=(ROOT/'docs/protrade_geometry_027_render.sql').read_text()
        canonical=(ROOT/'migrations/sql/protrade_geometry_027_verify.sql').read_text()
        self.assertIn(canonical,manual)
        self.assertIn(canonical,(ROOT/'docs/protrade_geometry_027_verify.sql').read_text())
        self.assertIn((ROOT/'migrations/sql/protrade_geometry_027_schema.sql').read_text(),manual)
        body=manual[manual.index('LOCK TABLE public.alembic_version'):manual.rindex('COMMIT;')]
        savepoint=self.conn.begin_nested()
        self.conn.exec_driver_sql(self.local_sql(body))
        self.wrapped('verify',{TARGET,OTHER})
        self.conn.exec_driver_sql(self.local_sql(body))
        self.assertEqual(self.heads(),{TARGET,OTHER})
        post=(ROOT/'docs/protrade_geometry_027_verify.sql').read_text()
        post=post[post.index('BEGIN READ ONLY;')+len('BEGIN READ ONLY;'):post.rindex('COMMIT;')]
        self.conn.exec_driver_sql(self.local_sql(post))
        savepoint.rollback()
        self.assert_pending_unchanged()
        # Inject a fault between the actual DDL/revision update and verification.
        faulty=body.replace('DO $geometry_constraints$', 'ALTER TABLE protrade_boq_geometry ALTER COLUMN label DROP NOT NULL;\nDO $geometry_constraints$',1)
        savepoint=self.conn.begin_nested()
        try:
            with self.assertRaises(sa.exc.DBAPIError):self.conn.exec_driver_sql(self.local_sql(faulty))
        finally:savepoint.rollback()
        self.assert_pending_unchanged()

    def test_reviewed_sources_and_configured_identity_rejection_before_connection(self):
        for path,expected in self.wrapper['SOURCE_HASHES'].items():
            self.assertEqual(hashlib.sha256((ROOT/path).read_text(encoding='utf-8-sig').replace('\r\n','\n').encode()).hexdigest(),expected)
        import sys
        with patch.dict(os.environ,DATABASE_URL='postgresql://test@localhost/ait_local_db'),patch.object(sys,'argv',['027','--verify-only']),patch.object(sa,'create_engine') as connect,patch('builtins.print'):
            with self.assertRaises(SystemExit) as stopped:self.wrapper['main']()
            self.assertEqual(stopped.exception.code,1)
            connect.assert_not_called()


if __name__=='__main__':unittest.main()
