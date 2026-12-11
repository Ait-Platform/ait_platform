"""Focused dynamic capture/migration tests using guarded local PostgreSQL temporary tables."""
from decimal import Decimal
from pathlib import Path
import os
import runpy
from types import SimpleNamespace
from sqlalchemy import create_engine, text
from sqlalchemy.engine import make_url
from sqlalchemy.pool import NullPool
from dotenv import dotenv_values
from alembic.migration import MigrationContext
from alembic.operations import Operations
from tests.test_protrade_boq_direct_hub import DirectShopBoqTests

ROOT=Path(__file__).resolve().parents[1]

class DynamicBoqPriceTests(DirectShopBoqTests):
    def test_dynamic_capture_existing_codes_unit_variants_latest_rates_and_isolation(self):
        url=make_url(os.environ.get('PM_LEASE_TEST_DATABASE_URL') or dotenv_values(ROOT/'.env').get('DATABASE_URL'))
        self.assertIn(url.host,('localhost','127.0.0.1'));self.assertEqual(url.database,'ait_local_db')
        self.install_mutation('project_boq_cost_item_add');self.install_mutation('project_boq_costing_save')
        dynamic=runpy.run_path(str(ROOT/'app/program_mechanic/boq_dynamic_prices.py'))
        self.ns.update(QUANTITY_MODE_CHOICES=runpy.run_path(str(ROOT/'app/program_mechanic/project_boq_catalog.py'))['QUANTITY_MODE_CHOICES'],capture_price=dynamic['capture_price'],UNIT_IDS=dynamic['UNIT_IDS'],DIRECT_COMPONENT_LUMPSUM_CODE='DIRECT-COMPONENT-LUMPSUM',PROJECT_BOQ_UNITS=list(dynamic['UNIT_IDS']),parse_decimal=lambda v:Decimal(v) if v and Decimal(v).is_finite() and Decimal(v)>=0 else None)
        engine=create_engine(url,poolclass=NullPool)
        try:
            with engine.connect() as conn:
                conn.execute(text('CREATE TEMP TABLE mech_shops (id integer,user_id integer)'))
                conn.execute(text('INSERT INTO mech_shops VALUES (11,1),(12,1),(13,2)'))
                conn.execute(text('CREATE TEMP TABLE protrade_project_boq (id integer PRIMARY KEY,user_id integer,business_id integer,shop_id integer,name text,updated_at timestamp)'))
                conn.execute(text("INSERT INTO protrade_project_boq VALUES (21,1,1,11,'Own',NULL),(22,1,1,12,'Other shop',NULL),(23,2,2,13,'Foreign',NULL)"))
                conn.execute(text('CREATE TEMP TABLE protrade_project_node (id integer,project_id integer,user_id integer,node_type text)'))
                conn.execute(text("INSERT INTO protrade_project_node VALUES (41,21,1,'component'),(42,22,1,'component'),(43,23,2,'component')"))
                conn.execute(text('CREATE TEMP TABLE protrade_project_activity (id integer,project_id integer,component_id integer,user_id integer,activity_code text,category text)'))
                conn.execute(text("INSERT INTO protrade_project_activity VALUES (61,21,41,1,'GEN-P03','general'),(62,22,42,1,'GEN-P03','general'),(63,23,43,2,'GEN-P03','general')"))
                conn.execute(text('CREATE TEMP TABLE protrade_project_measurement (id integer,project_id integer,component_id integer,user_id integer)'))
                conn.execute(text('''CREATE TEMP TABLE protrade_boq_items (id serial PRIMARY KEY,user_id integer,shop_id integer,trade varchar(50),code varchar(50),description text,unit varchar(8),quantity numeric DEFAULT 1,combined_rate numeric,material_rate numeric,labour_rate numeric,created_at timestamp,
                    CONSTRAINT uq_protrade_boq_shop_trade_code UNIQUE (shop_id,trade,code), CONSTRAINT ck_protrade_boq_unit CHECK (unit IN ('Each','m','Hour')))'''))
                conn.execute(text("INSERT INTO protrade_boq_items (user_id,shop_id,trade,code,description,unit,combined_rate) VALUES (1,11,'general','KEEP-LEGACY','Earlier item','Hour',10)"))
                migration=runpy.run_path(str(ROOT/'migrations/versions/protrade_dynamic_prices_026.py'))
                migration['upgrade'].__globals__['op']=Operations(MigrationContext.configure(conn))
                migration['upgrade']()
                self.assertEqual(conn.execute(text('SELECT id,code,unit_id,combined_rate FROM protrade_boq_items WHERE id=1')).one(),(1,'KEEP-LEGACY','UNIT-005',Decimal('10')))
                with self.assertRaises(RuntimeError):migration['downgrade']()
                conn.execute(text('CREATE TEMP TABLE protrade_project_cost_item (id serial,project_id integer,component_id integer,activity_id integer,user_id integer,measurement_id integer,description text,unit text,quantity_mode text,manual_quantity numeric,rate_mode text,combined_rate numeric,material_rate numeric,labour_rate numeric,price_list_source text,allowance_factor numeric,sides_count numeric,extra_length_m numeric,extra_width_m numeric,extra_height_m numeric,material_spec text,notes text,updated_at timestamp)'))
                conn.commit();self.ns['db']=SimpleNamespace(session=conn)
                def prices(uid,sid,**kw):
                    rows=conn.execute(text('SELECT * FROM protrade_boq_items WHERE user_id=:uid AND shop_id=:sid'),dict(uid=uid,sid=sid)).mappings().all()
                    return [dict(row,source_key='boq:'+str(row['id']),rate_mode='combined',parent_activity_code=row['activity_code']) for row in rows]
                self.ns['load_shop_price_list_options']=prices
                def add(description,unit,rate,**extra):
                    values=dict(component_id=41,activity_id=61,description=description,unit=unit,quantity='2',rate=rate)
                    values.update(extra)
                    return self.client.post('/test/project_boq_cost_item_add/21',data=values)
                self.assertEqual(add('TLB  hire','Hours','100').status_code,302)
                self.assertEqual(add('  tlb hire  ','Days','500').status_code,302)
                self.assertEqual(add('TLB hire','Hours','125').status_code,302)
                self.assertEqual(add('Bobcat hire','Hours','80').status_code,302)
                self.assertEqual(add('Roller hire','Hours','60').status_code,302)
                rows=conn.execute(text('SELECT code,unit,unit_id,combined_rate FROM protrade_boq_items WHERE activity_code IS NOT NULL ORDER BY id')).all()
                self.assertEqual(rows,[('GEN-P03-001','Hours','UNIT-006',Decimal('125')),('GEN-P03-001','Days','UNIT-007',Decimal('500')),('GEN-P03-002','Hours','UNIT-006',Decimal('80')),('GEN-P03-003','Hours','UNIT-006',Decimal('60'))])
                self.assertEqual(conn.execute(text('SELECT count(*) FROM protrade_project_cost_item WHERE activity_id=61')).scalar(),5)
                hourly=next(p for p in prices(1,11) if p['code']=='GEN-P03-001' and p['unit']=='Hours')
                self.assertEqual(add('TLB hire','Days','600',price_list_source=hourly['source_key']).status_code,302)
                self.assertEqual(add('Unsafe','Days','1',unit_id='UNIT-006').status_code,400)
                self.assertEqual(add('Unsafe','Hours','1',price_list_source='boq:99999').status_code,400)
                other=dict(component_id=42,activity_id=62,description='TLB hire',unit='Hours',quantity='1',rate='9')
                self.assertEqual(self.client.post('/test/project_boq_cost_item_add/22',data=other).status_code,302)
                self.assertEqual(prices(1,12)[0]['code'],'GEN-P03-001')
                self.assertEqual(prices(1,12)[0]['combined_rate'],Decimal('9'))
                self.assertEqual(add('Unsafe','Hours','1',activity_id=63,component_id=43).status_code,404)
                self.assertEqual(add('Unsafe','Hours','1',price_list_source=prices(1,12)[0]['source_key']).status_code,400)
                first=conn.execute(text('SELECT id FROM protrade_project_cost_item WHERE activity_id=61 ORDER BY id LIMIT 1')).scalar()
                values={'component_id':41,'activity_id':61,'cost_item_id[]':[str(first)],f'item_{first}_description':'TLB hire',f'item_{first}_unit':'Hours',f'item_{first}_quantity_mode':'manual',f'item_{first}_manual_quantity':'2',f'item_{first}_rate_mode':'combined',f'item_{first}_combined_rate':'150'}
                self.assertEqual(self.client.post('/test/project_boq_costing_save/21',data=values).status_code,302)
                self.assertEqual(conn.execute(text("SELECT combined_rate FROM protrade_boq_items WHERE shop_id=11 AND code='GEN-P03-001' AND unit='Hours'")).scalar(),Decimal('150'))
                self.assertEqual(conn.execute(text("SELECT combined_rate FROM protrade_boq_items WHERE shop_id=11 AND code='GEN-P03-001' AND unit='Days'")).scalar(),Decimal('600'))
                self.assertEqual(len(set(dynamic['UNIT_IDS'].values())),len(dynamic['UNIT_IDS']))
                # An unrelated unassigned legacy description must not be reused for this activity.
                self.assertEqual(add('Earlier item','Hours','40',price_list_source='boq:1').status_code,400)
                self.assertEqual(add('Earlier item','Hours','40').status_code,302)
                self.assertEqual(conn.execute(text("SELECT code,combined_rate FROM protrade_boq_items WHERE activity_code='GEN-P03' AND description='Earlier item'")).one(),('GEN-P03-004',Decimal('40')))
                self.assertEqual(conn.execute(text('SELECT code,combined_rate FROM protrade_boq_items WHERE id=1')).one(),('KEEP-LEGACY',Decimal('10')))
                self.assertEqual(add(' earlier   ITEM ','Hours','45').status_code,302)
                self.assertEqual(conn.execute(text("SELECT count(*) FROM protrade_boq_items WHERE code='GEN-P03-004'")).scalar(),1)
                # Editing changes the existing record and keeps its permanent code on rename/unit change.
                original_total=conn.execute(text("SELECT sum(manual_quantity*COALESCE(combined_rate,COALESCE(material_rate,0)+COALESCE(labour_rate,0))) FROM protrade_project_cost_item WHERE activity_id=61")).scalar()
                cost_count=conn.execute(text('SELECT count(*) FROM protrade_project_cost_item')).scalar()
                price_count=conn.execute(text('SELECT count(*) FROM protrade_boq_items')).scalar()
                edited=dict(values,editing_item_id=str(first),item_code='FORGED-IGNORED')
                edited[f'item_{first}_description']='Renamed TLB'
                edited[f'item_{first}_unit']='Days';edited[f'item_{first}_combined_rate']='700'
                self.assertEqual(self.client.post('/test/project_boq_costing_save/21',data=edited).status_code,302)
                self.assertEqual(conn.execute(text('SELECT count(*) FROM protrade_project_cost_item')).scalar(),cost_count)
                self.assertEqual(conn.execute(text('SELECT count(*) FROM protrade_boq_items')).scalar(),price_count)
                self.assertEqual(conn.execute(text("SELECT code,description,combined_rate FROM protrade_boq_items WHERE shop_id=11 AND code='GEN-P03-001' AND unit='Days'")).one(),('GEN-P03-001','Renamed TLB',Decimal('700')))
                self.assertEqual(conn.execute(text('SELECT id,description,unit,combined_rate FROM protrade_project_cost_item WHERE id=:id'),dict(id=first)).one(),(first,'Renamed TLB','Days',Decimal('700')))
                self.assertEqual(conn.execute(text("SELECT sum(manual_quantity*COALESCE(combined_rate,COALESCE(material_rate,0)+COALESCE(labour_rate,0))) FROM protrade_project_cost_item WHERE activity_id=61")).scalar(),original_total+Decimal('1100'))
                edited[f'item_{first}_unit']='kg';edited[f'item_{first}_combined_rate']='25'
                for _ in range(2):self.assertEqual(self.client.post('/test/project_boq_costing_save/21',data=edited).status_code,302)
                self.assertEqual(conn.execute(text('SELECT count(*) FROM protrade_boq_items')).scalar(),price_count+1)
                self.assertEqual(conn.execute(text('SELECT count(*) FROM protrade_project_cost_item')).scalar(),cost_count)
                self.assertEqual(conn.execute(text("SELECT code,unit_id,combined_rate FROM protrade_boq_items WHERE shop_id=11 AND code='GEN-P03-001' AND unit='kg'")).one(),('GEN-P03-001','UNIT-008',Decimal('25')))
                self.assertEqual(conn.execute(text("SELECT combined_rate FROM protrade_boq_items WHERE shop_id=11 AND code='GEN-P03-001' AND unit='Hours'")).scalar(),Decimal('150'))
                conflict=dict(edited);conflict[f'item_{first}_description']='Bobcat hire'
                self.assertEqual(self.client.post('/test/project_boq_costing_save/21',data=conflict).status_code,400)
                multiple=dict(edited);multiple['cost_item_id[]']=[str(first),'2']
                self.assertEqual(self.client.post('/test/project_boq_costing_save/21',data=multiple).status_code,400)
                other_id=conn.execute(text('SELECT id FROM protrade_project_cost_item WHERE project_id=22 LIMIT 1')).scalar()
                foreign=dict(edited,editing_item_id=str(other_id));foreign['cost_item_id[]']=[str(other_id)]
                self.assertEqual(self.client.post('/test/project_boq_costing_save/21',data=foreign).status_code,404)
                conn.execute(text('INSERT INTO protrade_project_measurement VALUES (1,21,41,1),(2,21,99,2)'))
                conn.execute(text("UPDATE protrade_project_cost_item SET notes='Keep original notes' WHERE id=:id"),dict(id=first))
                linked=dict(edited)
                linked.update({f'item_{first}_quantity_mode':'volume_allowance',f'item_{first}_measurement_id':'1',f'item_{first}_allowance_factor':'25.1256',f'item_{first}_sides_count':'2.1234'})
                self.assertEqual(self.client.post('/test/project_boq_costing_save/21',data=linked).status_code,302)
                self.assertEqual(conn.execute(text('SELECT quantity_mode,measurement_id,allowance_factor,sides_count,notes FROM protrade_project_cost_item WHERE id=:id'),dict(id=first)).one(),('volume_allowance',1,Decimal('25.1256'),Decimal('2.1234'),'Keep original notes'))
                invalid_link=dict(linked);invalid_link[f'item_{first}_measurement_id']='2'
                self.assertEqual(self.client.post('/test/project_boq_costing_save/21',data=invalid_link).status_code,400)
                invalid_value=dict(linked);invalid_value[f'item_{first}_sides_count']='-1'
                self.assertEqual(self.client.post('/test/project_boq_costing_save/21',data=invalid_value).status_code,400)

                self.assertEqual(conn.execute(text('SELECT count(*) FROM protrade_project_cost_item')).scalar(),cost_count)


                conn.rollback()
        finally:engine.dispose()

    def test_existing_unified_adapter_retains_all_unit_rates_without_activity_duplicates(self):
        import ast
        from tests.test_protrade_boq_direct_hub import function
        canonical=runpy.run_path(str(ROOT/'app/protrade_boq_catalog.py'))
        class Query:
            def __init__(self,rows):self.rows=rows
            def filter_by(self,**values):return Query([row for row in self.rows if all(getattr(row,k)==v for k,v in values.items())])
            def first(self):return self.rows[0] if self.rows else None
            def order_by(self,*args):return self
            def all(self):return list(self.rows)
        shop=SimpleNamespace(id=11,user_id=1,trade='boq')
        rows=[SimpleNamespace(id=i,user_id=1,shop_id=11,trade='general',code='GEN-P03-001',description='TLB hire',unit=unit,combined_rate=rate,material_rate=None,labour_rate=None,legacy_part_id=None,activity_code='GEN-P03',unit_id=identifier) for i,unit,rate,identifier in [(1,'Hours',Decimal('100'),'UNIT-006'),(2,'Days',Decimal('500'),'UNIT-007')]]
        ns=dict(MechShop=SimpleNamespace(query=Query([shop])),ProTradeBoqItem=SimpleNamespace(query=Query(rows),id='id'),MechCatalogPart=None,selected_price_list=lambda shop:[],quotation_catalogue=canonical['quotation_catalogue'],UNITS=canonical['UNITS'],Optional=object)
        node=function('app/program_mechanic/project_boq.py','load_shop_activity_catalogue')
        node.body=[n for n in node.body if not isinstance(n,ast.ImportFrom)]
        for arg in node.args.args:arg.annotation=None
        exec(compile(ast.Module(body=[node],type_ignores=[]),'actual_catalogue','exec'),ns)
        activities=ns['load_shop_activity_catalogue'](1,11)
        self.assertFalse(any(i['code']=='GEN-P03-001' for g in activities for i in g['items']))
        choices=ns['load_shop_activity_catalogue'](1,11,include_items=True)
        captured=[i for g in choices for i in g['items'] if i['code']=='GEN-P03-001']
        self.assertEqual({(i['unit_id'],i['combined_rate']) for i in captured},{('UNIT-006','100'),('UNIT-007','500')})
        self.assertEqual({i['source_key'] for i in captured},{'boq:1','boq:2'})
        self.assertEqual(len(rows),2)

    def test_migration_disables_leaked_streaming_before_ddl_and_preserves_data(self):
        url=make_url(os.environ.get('PM_LEASE_TEST_DATABASE_URL') or dotenv_values(ROOT/'.env').get('DATABASE_URL'))
        self.assertIn(url.host,('localhost','127.0.0.1'));self.assertEqual(url.database,'ait_local_db')
        engine=create_engine(url,poolclass=NullPool)
        try:
            with engine.connect() as conn:
                conn.exec_driver_sql("CREATE TEMP TABLE protrade_boq_items (id serial PRIMARY KEY,user_id integer,shop_id integer,trade text,code text,description text,unit varchar(8),combined_rate numeric,CONSTRAINT uq_protrade_boq_shop_trade_code UNIQUE(shop_id,trade,code),CONSTRAINT ck_protrade_boq_unit CHECK(unit IN ('Each','m','Hour')))")
                conn.exec_driver_sql("INSERT INTO protrade_boq_items(user_id,shop_id,trade,code,description,unit,combined_rate) VALUES(1,1,'general','KEEP','Earlier item','Hour',12.3456)")
                rows=conn.execution_options(stream_results=True).exec_driver_sql('SELECT id FROM protrade_boq_items')
                list(rows);rows.close()
                self.assertTrue(conn.get_execution_options()['stream_results'])
                migration=runpy.run_path(str(ROOT/'migrations/versions/protrade_dynamic_prices_026.py'))
                migration['upgrade'].__globals__['op']=Operations(MigrationContext.configure(conn))
                migration['upgrade']()
                self.assertFalse(conn.get_execution_options()['stream_results'])
                self.assertEqual(conn.exec_driver_sql('SELECT id,code,combined_rate,unit_id FROM protrade_boq_items').one(),(1,'KEEP',Decimal('12.3456'),'UNIT-005'))
                self.assertEqual(conn.exec_driver_sql("SELECT count(*) FROM pg_index WHERE indrelid='protrade_boq_items'::regclass AND indisvalid").scalar(),4)
                conn.rollback()
        finally:engine.dispose()

    def test_operational_fingerprint_does_not_leak_streaming_and_alembic_rolls_back(self):
        from alembic.config import Config
        from alembic import command
        url=make_url(os.environ.get('PM_LEASE_TEST_DATABASE_URL') or dotenv_values(ROOT/'.env').get('DATABASE_URL'))
        self.assertIn(url.host,('localhost','127.0.0.1'));self.assertEqual(url.database,'ait_local_db')
        operation=runpy.run_path(str(ROOT/'scripts/protrade_dynamic_prices_026_execute.py'))
        engine=create_engine(url,poolclass=NullPool)
        try:
            with engine.connect() as conn:
                conn.exec_driver_sql("CREATE TEMP TABLE protrade_boq_items (id serial PRIMARY KEY,user_id integer,shop_id integer,trade text,code text,description text,unit varchar(8),combined_rate numeric,CONSTRAINT uq_protrade_boq_shop_trade_code UNIQUE(shop_id,trade,code),CONSTRAINT ck_protrade_boq_unit CHECK(unit IN ('Each','m','Hour')))")
                conn.exec_driver_sql("INSERT INTO protrade_boq_items(user_id,shop_id,trade,code,description,unit,combined_rate) VALUES(1,1,'general','KEEP','Earlier item','Hour',12.3456)")
                conn.exec_driver_sql('CREATE TEMP TABLE alembic_version (version_num varchar(64) PRIMARY KEY)')
                conn.exec_driver_sql("INSERT INTO alembic_version VALUES ('protrade_project_boq_025'),('pm_bank_id_003')")
                conn.commit()
                original=operation['fingerprint'](conn,'pg_temp.protrade_boq_items')
                self.assertFalse(conn.get_execution_options().get('stream_results',False))
                conn.rollback()
                cfg=Config(str(ROOT/'alembic.ini'));cfg.set_main_option('script_location',str(ROOT/'migrations'))
                cfg.attributes.update(connection=conn,skip_app_metadata=True)
                with self.assertRaisesRegex(RuntimeError,'rollback probe'):
                    with conn.begin():
                        command.upgrade(cfg,'protrade_dynamic_prices_026')
                        self.assertEqual(set(conn.exec_driver_sql('SELECT version_num FROM alembic_version').scalars()),{'protrade_dynamic_prices_026','pm_bank_id_003'})
                        raise RuntimeError('rollback probe')
                self.assertEqual(set(conn.exec_driver_sql('SELECT version_num FROM alembic_version').scalars()),{'protrade_project_boq_025','pm_bank_id_003'})
                self.assertEqual(conn.exec_driver_sql("SELECT count(*) FROM pg_attribute WHERE attrelid='protrade_boq_items'::regclass AND attname IN ('unit_id','activity_code') AND NOT attisdropped").scalar(),0)
                conn.rollback()
                with conn.begin():
                    operation['fingerprint'](conn,'pg_temp.protrade_boq_items')
                    self.assertFalse(conn.get_execution_options().get('stream_results',False))
                    command.upgrade(cfg,'protrade_dynamic_prices_026')
                    self.assertEqual(operation['fingerprint'](conn,'pg_temp.protrade_boq_items'),original)
                self.assertEqual(set(conn.exec_driver_sql('SELECT version_num FROM alembic_version').scalars()),{'protrade_dynamic_prices_026','pm_bank_id_003'})
                self.assertEqual(conn.exec_driver_sql('SELECT unit_id FROM protrade_boq_items').scalar(),'UNIT-005')
                conn.rollback()
        finally:engine.dispose()

    def test_description_scope_keeps_only_matching_activity_and_sorts_names(self):
        dynamic=runpy.run_path(str(ROOT/'app/program_mechanic/boq_dynamic_prices.py'))
        options=[dict(parent_activity_code='GEN-P03',code='GEN-P03-001',description='Zulu hire',unit='Hours',trade='general'),
                 dict(parent_activity_code='GEN-P03',code='GEN-P03-002',description='apple hire',unit='Days',trade='general'),
                 dict(parent_activity_code=None,code='GEN-P03',description='Beta legacy',unit='Hour',trade='general'),
                 dict(parent_activity_code=None,code='OTHER',description='Unrelated legacy',unit='Hours',trade='general'),
                 dict(parent_activity_code='OTHER',code='OTHER-001',description='Other activity',unit='Hours',trade='general'),
                 dict(parent_activity_code='GEN-P03',code='GEN-P03-003',description='Wrong category',unit='Hours',trade='building')]
        before=[dict(o) for o in options]
        scoped=dynamic['activity_price_options'](options,'GEN-P03','general')
        self.assertEqual([o['description'] for o in scoped],['apple hire','Beta legacy','Zulu hire'])
        self.assertEqual([o['code'] for o in scoped],['GEN-P03-002','GEN-P03','GEN-P03-001'])
        self.assertEqual(options,before)
