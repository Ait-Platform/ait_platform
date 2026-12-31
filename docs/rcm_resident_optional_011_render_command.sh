#!/usr/bin/env bash
(
set -euo pipefail
umask 077
[ -f AGENT.md ] && [ -d migrations ] || { printf '%s\n' 'STOP: use the deployed repository root.'; exit 1; }
[ "${RENDER:-}" = true ] || { printf '%s\n' 'STOP: use Render Shell with its assigned DATABASE_URL.'; exit 1; }
RCM011_TASK_DIR=$(mktemp -d /tmp/rcm-resident-optional-011-XXXXXXXX)
RCM011_HELPER="$RCM011_TASK_DIR/review.py"
RCM011_MANIFEST="$RCM011_TASK_DIR/preflight-011.json"
cat > "$RCM011_HELPER" <<'RCM011_GUARDED_ACTIVATION_PY'
"""Prepared 011-only Render procedure. No app import, connection or execution on import."""
import argparse
import hashlib
import importlib.util
import io
import json
import os
import ast
import copy
import re
from pathlib import Path
import sqlalchemy as sa
from alembic import command
from alembic.runtime.migration import MigrationContext,HeadMaintainer
from alembic.script import ScriptDirectory

TARGET='rcm_resident_optional_011'
PARENT='rcm_resident_register_010'
VERIFIED_LOCAL_BACKUP=dict(source='local',reference='ait_platform_db_20261231T055004104671Z.dump',
    timestamp='2026-12-31T07:53:22+02:00',sha256='3a3d092788a14404bf9a0a4ad9629f55cfde43410fd861d2c85978e322374de7',
    status='VERIFIED_ARCHIVE_NOT_RESTORE_TESTED',verification_authority='user-reported local verification',
    restoration_tested=False)

CONTACT_FIELDS={'address':'text','contact_person':'character varying(200)','telephone':'character varying(50)','email':'character varying(254)'}
NEW_TABLES=('retirement_resident_capture',)
NULLABLE_FIELDS=('surname','demographic_digest','sex','admission_date','monthly_contribution','contribution_currency')
PINS={'scripts/rcm_activation_review.py': 'b7b0c715ae5d59c5d6cf2a82ef83339eeacc4015fb069115173c258e10b9294b', 'migrations/env.py': '4cb6af519e85872b9ac38576f18a8ca5ad06264435e45e54b9438e034625dea9', 'migrations/versions/rcm_home_name_unique_008.py': 'ff426f38dda77f2721ceb61a1472a6e931c1f448b6e74b4567c03356a99c96cb', 'migrations/versions/rcm_home_profile_009.py': 'e1d4f702d73f8102c6aaf2f93e27cac6a82fe332f11a5be4bd4bf47f2016f649', 'migrations/versions/rcm_resident_register_010.py': '229e5c2b75cf85b5d02fa3e1c8397e6e545f922b11f07fdad7e69690293851c2', 'migrations/versions/rcm_token_precision_005.py': 'd7cbafa7d5a31d57221937286677a7119959fa8694063c74d9f65f7a7e488079', 'migrations/versions/rcm_resident_optional_011.py': 'dd8613de79311bb7758d2573973495d5a033f893cc566c32e07d1fe6c5785ddf'}
# Trusted supplied heads, allowing only approved 009 and 010 advancement before 011.
REPORTED_PRE009_HEADS=['ait_sub_002', 'contact_email_security_001', 'franchise_client_001', 'franchise_registration_003', 'geo_ref_002', 'home_sace_003', 'loss_email_security_001', 'pm_arrangement_capture_002', 'pm_bank_id_003', 'pm_debtor_lifecycle_001', 'pm_lease_001', 'pm_lease_master_001', 'pm_owner_002', 'pm_soa_brand_001', 'protrade_geometry_027', 'rcm_home_name_unique_008', 'rcm_owner_cardinality_004', 'reading_sace_002', 'reading_sace_audit_001', 'reset_email_security_001', 'uip_p57']
EXPECTED_BEFORE_HEADS=sorted((set(REPORTED_PRE009_HEADS)-{'rcm_home_name_unique_008'})|{PARENT})



def need(condition,message):
    if not condition:raise SystemExit('STOP: '+message)


def sha(raw):return hashlib.sha256(raw).hexdigest()


def sources(root):
    names=['AGENT.md','scripts/rcm_activation_review.py','migrations/env.py']
    names+=sorted(str(path.relative_to(root)).replace('\\','/') for path in (root/'migrations'/'versions').glob('*.py'))
    values={name:sha((root/name).read_text(encoding='utf-8-sig').encode()) for name in names}
    need(all(values.get(name)==pin for name,pin in PINS.items()),'Reviewed migration/helper/environment source differs. No execution allowed.')
    return values


def guard_module(root):
    path=root/'scripts'/'rcm_activation_review.py'
    need(sha(path.read_text(encoding='utf-8-sig').encode())==PINS['scripts/rcm_activation_review.py'],'Identity helper differs from reviewed source.')
    spec=importlib.util.spec_from_file_location('rcm_review_identity',path)
    module=importlib.util.module_from_spec(spec);spec.loader.exec_module(module)
    return module


def config(root,guard,conn=None,approved=False):
    cfg=guard.config(root,conn)
    if approved:cfg.attributes['rcm_resident_optional_approved']=True
    return cfg


def heads(conn):return list(conn.scalars(sa.text('SELECT version_num FROM public.alembic_version ORDER BY version_num')))


def applied_revisions(scripts,recorded):
    pending=list(recorded);applied=set()
    while pending:
        item=pending.pop()
        if item in applied:continue
        revision=scripts.get_revision(item)
        need(revision is not None,'Unresolved recorded revision; stop without stamping: '+item)
        applied.add(revision.revision)
        for links in (revision.down_revision,revision.dependencies):
            if links:pending.extend([links] if isinstance(links,str) else links)
    return applied


def plan(conn,root,guard):
    scripts=ScriptDirectory.from_config(config(root,guard))
    target=scripts.get_revision(TARGET)
    need(target.down_revision==PARENT and not target.dependencies,'011 must directly follow rcm_resident_register_010 without extra dependencies.')
    current=heads(conn)
    print(json.dumps(dict(current_heads=current,expected_pre011_heads=EXPECTED_BEFORE_HEADS),sort_keys=True,indent=2),flush=True)
    applied=applied_revisions(scripts,current)
    print(json.dumps(dict(parent_010_applied=PARENT in applied,precision_005_applied='rcm_token_precision_005' in applied),sort_keys=True),flush=True)
    need(PARENT in applied,'010 is not applied. Do not replay it in this 011-only procedure.')
    need('rcm_token_precision_005' not in applied,'Unexpected precision_005 ancestry; stop for review.')
    need(current==EXPECTED_BEFORE_HEADS,'Unexpected migration heads since the supplied read-only report plus approved 009 and 010. No migration may run; do not stamp or accept a new baseline automatically.')
    steps=scripts._upgrade_revs(TARGET,tuple(current))
    pending=[step.revision.revision for step in steps]
    need(pending==[TARGET],'Actual pending plan is not exactly 011: '+str(pending)+'. No prerequisites or other branches are authorised.')
    preview=HeadMaintainer(MigrationContext.configure(dialect_name='postgresql',opts={'as_sql':True,'output_buffer':io.StringIO()}),set(current))
    for step in steps:preview.update_to_step(step)
    return dict(before_heads=current,pending=pending,after_heads=sorted(preview.heads),direct_parent=PARENT,
        parent_010_applied=True,unexpected_revisions_since_report=False,precision_005_applied=False,
        heads_evidence='User-supplied read-only heads plus the approved 008-to-009-to-010 advancement only')


def relation(conn,name):return 'public.'+conn.dialect.identifier_preparer.quote(name)


def metadata(conn,table):
    columns=[dict(row) for row in conn.execute(sa.text("""SELECT a.attname AS name,format_type(a.atttypid,a.atttypmod) AS type,
        NOT a.attnotnull AS nullable,pg_get_expr(d.adbin,d.adrelid) AS default,a.attidentity::text AS identity,a.attgenerated::text AS generated
        FROM pg_attribute a JOIN pg_class c ON c.oid=a.attrelid JOIN pg_namespace n ON n.oid=c.relnamespace
        LEFT JOIN pg_attrdef d ON d.adrelid=a.attrelid AND d.adnum=a.attnum
        WHERE n.nspname='public' AND c.relname=:table AND a.attnum>0 AND NOT a.attisdropped ORDER BY a.attnum"""),dict(table=table)).mappings()]
    owner=conn.scalar(sa.text("SELECT pg_get_userbyid(c.relowner) FROM pg_class c JOIN pg_namespace n ON n.oid=c.relnamespace WHERE n.nspname='public' AND c.relname=:table"),dict(table=table))
    constraints=[dict(row) for row in conn.execute(sa.text("SELECT conname,contype::text,convalidated,pg_get_constraintdef(oid,true) AS definition, ARRAY(SELECT a.attname::text FROM unnest(conkey) WITH ORDINALITY AS k(attnum,position) JOIN pg_attribute a ON a.attrelid=conrelid AND a.attnum=k.attnum ORDER BY k.position) AS columns FROM pg_constraint WHERE conrelid=to_regclass(:table) ORDER BY conname"),dict(table=relation(conn,table))).mappings()]
    indexes=list(conn.scalars(sa.text("SELECT indexdef FROM pg_indexes WHERE schemaname='public' AND tablename=:table ORDER BY indexname"),dict(table=table)))
    triggers=[dict(row) for row in conn.execute(sa.text("SELECT tgname,tgenabled::text AS enabled,pg_get_triggerdef(oid,true) AS definition FROM pg_trigger WHERE tgrelid=to_regclass(:table) AND NOT tgisinternal ORDER BY tgname"),dict(table=relation(conn,table))).mappings()]
    return dict(schema_columns=columns,owner=owner,constraints=constraints,indexes=indexes,triggers=triggers)


def digest_rows(conn,table,columns):
    q=conn.dialect.identifier_preparer.quote
    selected=','.join(q(column) for column in columns)
    where=" WHERE subject_slug='retire'" if table=='Paystack_payment' else " WHERE key='rcm_token_pricing_v1' OR key LIKE 'rcm_monthly_subscription%'" if table=='system_settings' else " WHERE lower(program_slug)='retire'" if table=='universal_signup_bonus' else ' WHERE subject_id=46' if table=='subject_country_price' else ''
    statement='SELECT row_to_json(p)::text FROM (SELECT '+selected+' FROM '+relation(conn,table)+where+') p ORDER BY 1'
    hashed=hashlib.sha256();count=0
    for row in conn.scalars(sa.text(statement).execution_options(stream_results=True)):
        raw=row.encode();hashed.update(len(raw).to_bytes(8,'big'));hashed.update(raw);count+=1
    return dict(count=count,sha256=hashed.hexdigest())


def protected_tables(conn):
    tables=set(sa.inspect(conn).get_table_names(schema='public'))
    required={'retirement_organisation','retirement_membership','retirement_relationship','retirement_staff_role_assignment','retirement_authority_event',
        'retirement_resident','retirement_resident_output_email','retirement_home_wallet','retirement_registration_order','retirement_home_credit','retirement_home_subscription','retirement_home_token_event','retirement_home_name_claim','user','Paystack_payment'}
    need(required<=tables,'RCM prerequisite tables missing. Review 008/foundation completion separately.')
    return sorted({name for name in tables if name.startswith('retirement_')}|{'user','Paystack_payment'}|({'system_settings','universal_signup_bonus','subject_country_price'}&tables))


def snapshot(conn):
    result={}
    for table in protected_tables(conn):
        need(not conn.scalar(sa.text("SELECT c.relrowsecurity FROM pg_class c JOIN pg_namespace n ON n.oid=c.relnamespace WHERE n.nspname='public' AND c.relname=:table"),dict(table=table)),'Row-level security requires separate fingerprint visibility review: '+table)
        schema=metadata(conn,table)
        columns=[column['name'] for column in schema['schema_columns']]
        fingerprint_columns=[column for column in columns if column in ('id','name','email','is_active')] if table=='user' else columns
        if table=='user':need(set(fingerprint_columns)=={'id','name','email','is_active'},'Selected user fields missing.')
        result[table]=dict(schema=schema,fingerprint_columns=fingerprint_columns,data=digest_rows(conn,table,fingerprint_columns))
    return result


def reviewed_changes(root):
    tree=ast.parse((root/'migrations/versions/rcm_resident_optional_011.py').read_text(encoding='utf-8-sig'))
    node=next(node for node in tree.body if isinstance(node,ast.Assign) and any(isinstance(target,ast.Name) and target.id=='DDL' for target in node.targets))
    ddl=ast.literal_eval(node.value)
    return dict(direct_parent=PARENT,nullable_columns=list(NULLABLE_FIELDS),
        relaxed_checks=['ck_rcm_resident_name','ck_rcm_resident_identity_pair'],
        added_check='ck_rcm_resident_contribution_currency',
        removed_index='uq_rcm_resident_demographic',added_nonunique_index='ix_rcm_resident_demographic',
        created_table='retirement_resident_capture',existing_data_updates=0,sql=ddl)


def prerequisites(conn):
    # Validate the installed 010 schema without requiring its resident/email tables empty.
    verify_010_schema(conn)
    home_columns={column['name']:column for column in metadata(conn,'retirement_organisation')['schema_columns']}
    for name,kind in CONTACT_FIELDS.items():
        column=home_columns.get(name)
        need(column is not None and column['type']==kind and column['nullable'] and column['default'] is None,'Existing 009 contact schema differs: '+name)
    resident=metadata(conn,'retirement_resident')
    columns={column['name']:column for column in resident['schema_columns']}
    need(all(not columns[name]['nullable'] for name in NULLABLE_FIELDS),'Unexpected existing/partial 011 nullability. Stop without replay.')
    need(not conn.scalar(sa.text("SELECT to_regclass('public.retirement_resident_capture') IS NOT NULL")),'Existing capture table requires separate review.')
    need(not conn.scalar(sa.text("SELECT to_regclass('public.ix_rcm_resident_demographic') IS NOT NULL")),'Existing/partial replacement demographic index requires review.')
    need(conn.scalar(sa.text("SELECT pg_has_role(current_user,c.relowner,'USAGE') OR r.rolsuper FROM pg_class c JOIN pg_namespace n ON n.oid=c.relnamespace CROSS JOIN pg_roles r WHERE n.nspname='public' AND c.relname='retirement_resident' AND r.rolname=current_user")),'Resident ALTER/index ownership authority missing; never SET ROLE or GRANT.')
    need(conn.scalar(sa.text("SELECT has_schema_privilege(current_user,'public','CREATE')")),'Public schema CREATE privilege missing.')
    for table in ('retirement_organisation','retirement_resident','user'):
        need(conn.scalar(sa.text("SELECT has_table_privilege(current_user,:table,'REFERENCES')"),dict(table=relation(conn,table))),'Required REFERENCES privilege missing: '+table)
    need(conn.scalar(sa.text("SELECT bool_and(has_table_privilege(current_user,'public.alembic_version',privilege)) FROM unnest(ARRAY['SELECT','INSERT','UPDATE','DELETE']) AS p(privilege)")),'Alembic tracking privileges missing.')
    return dict(parent_010_schema_present=True,new_capture_table_absent=True,old_resident_records_may_be_present=True)


def verify_010_schema(conn):
    expected_resident={
        'id':'bigint','organisation_id':'integer','reference':'character varying(32)','first_names':'character varying(200)','surname':'character varying(200)',
        'identity_kind':'character varying(16)','identity_ciphertext':'text','identity_digest':'character varying(64)','identity_last4':'character varying(4)',
        'demographic_digest':'character varying(64)','date_of_birth':'date','manual_age':'integer','sex':'character varying(16)','admission_date':'date',
        'monthly_contribution':'numeric(14,2)','contribution_currency':'character varying(3)','status':'character varying(16)','revision':'integer',
        'created_at':'timestamp with time zone','updated_at':'timestamp with time zone','created_by_user_id':'integer','updated_by_user_id':'integer'}
    expected_email={'request_key':'character varying(64)','organisation_id':'integer','user_id':'integer','report_digest':'character varying(64)',
        'status':'character varying(16)','created_at':'timestamp with time zone','finished_at':'timestamp with time zone'}
    nullable={'retirement_resident':{'identity_ciphertext','identity_digest','identity_last4','date_of_birth','manual_age'},'retirement_resident_output_email':{'finished_at'}}
    ins=sa.inspect(conn);schemas={}
    for table,expected in (('retirement_resident',expected_resident),('retirement_resident_output_email',expected_email)):
        actual=metadata(conn,table);schemas[table]=actual
        columns={column['name']:column for column in actual['schema_columns']}
        need({name:column['type'] for name,column in columns.items()}==expected,'Unexpected new resident/email column set or types: '+table)
        need({name for name,column in columns.items() if column['nullable']}==nullable[table],'Unexpected new nullability: '+table)
        need(all(row['convalidated'] for row in actual['constraints']),'A new constraint is not validated: '+table)
    reference={column['name']:column for column in schemas['retirement_resident']['schema_columns']}['reference']
    need(reference['generated']=='s' and all(part in (reference['default'] or '').lower() for part in ('lpad','greatest','length',"'res'")),'Permanent generated resident reference is not installed as reviewed.')
    resident_columns={column['name']:column for column in schemas['retirement_resident']['schema_columns']}
    need("'Active'" in (resident_columns['status']['default'] or '') and resident_columns['revision']['default']=='1','Resident status/revision defaults differ.')
    for name in ('created_at','updated_at'):need(resident_columns[name]['default']=='now()','Resident timestamp default differs: '+name)
    email_columns={column['name']:column for column in schemas['retirement_resident_output_email']['schema_columns']}
    need(email_columns['created_at']['default']=='now()' and email_columns['status']['default'] is None,'Email reservation defaults differ.')
    for name,column in resident_columns.items():
        if name not in ('id','reference','status','revision','created_at','updated_at'):need(column['default'] is None,'Unexpected resident default: '+name)
    for name,column in email_columns.items():
        if name!='created_at':need(column['default'] is None,'Unexpected email default: '+name)

    need(ins.get_pk_constraint('retirement_resident',schema='public')['constrained_columns']==['id'],'Resident primary key differs.')
    need(ins.get_pk_constraint('retirement_resident_output_email',schema='public')['constrained_columns']==['request_key'],'Email reservation primary key differs.')
    expected_fks={
        'retirement_resident':{(('organisation_id',),'retirement_organisation',('id',)),(('created_by_user_id',),'user',('id',)),(('updated_by_user_id',),'user',('id',))},
        'retirement_resident_output_email':{(('organisation_id',),'retirement_organisation',('id',)),(('user_id',),'user',('id',))}}
    for table,expected in expected_fks.items():
        fks=ins.get_foreign_keys(table,schema='public')
        need(all(fk['referred_schema'] in (None,'public') for fk in fks),'Unexpected foreign schema reference: '+table)
        need({(tuple(fk['constrained_columns']),fk['referred_table'],tuple(fk['referred_columns'])) for fk in fks}==expected,'New home/user foreign keys differ: '+table)
    uniques={tuple(item['column_names']) for item in ins.get_unique_constraints('retirement_resident',schema='public')}
    need(uniques=={('organisation_id','id'),('organisation_id','reference'),('organisation_id','identity_digest')},'Resident unique constraints differ.')
    checks={row['conname'] for row in schemas['retirement_resident']['constraints'] if row['contype']=='c'}
    need(checks=={'ck_rcm_resident_name','ck_rcm_resident_identity_kind','ck_rcm_resident_identity_pair','ck_rcm_resident_sex','ck_rcm_resident_status','ck_rcm_resident_contribution','ck_rcm_resident_currency','ck_rcm_resident_age','ck_rcm_resident_revision'},'Resident validation constraint set differs.')
    need({row['conname'] for row in schemas['retirement_resident_output_email']['constraints'] if row['contype']=='c'}=={'ck_rcm_resident_email_status'},'Email status constraint differs.')
    indexes={item['name']:item for item in ins.get_indexes('retirement_resident',schema='public')}
    demographic=indexes.get('uq_rcm_resident_demographic',{})
    need(demographic.get('unique') and demographic.get('column_names')==['organisation_id','demographic_digest'] and 'identity_digest IS NULL' in str(demographic.get('dialect_options',{}).get('postgresql_where','')),'Missing/incorrect demographic duplicate index.')
    need(indexes.get('ix_rcm_resident_home_status',{}).get('column_names')==['organisation_id','status'],'Home/status index differs.')
    need(conn.scalar(sa.text("SELECT pg_get_serial_sequence('public.retirement_resident','id')"))=='public.retirement_resident_id_seq','Resident reference sequence differs.')
    need(conn.scalar(sa.text("SELECT count(*)=1 FROM pg_trigger WHERE tgrelid='public.retirement_resident'::regclass AND tgname='rcm_resident_permanent_identity' AND tgfoid='public.rcm_resident_permanent_identity()'::regprocedure AND tgtype=27 AND tgenabled IN ('O','A') AND NOT tgisinternal")),'Permanent home/reference/deletion trigger is missing or disabled.')
    return schemas


def index_named(definition,name):
    return re.search(r'\bINDEX\s+"?'+re.escape(name)+r'"?\s',definition,re.IGNORECASE) is not None


def exact_schema_comparison(expected,actual,message):
    if expected!=actual:
        differences={key:dict(expected=expected.get(key),actual=actual.get(key))
            for key in sorted(set(expected)|set(actual)) if expected.get(key)!=actual.get(key)}
        print(json.dumps(dict(schema_differences=differences),sort_keys=True,indent=2),flush=True)
        need(False,message)


def not_null_rows(schema,required_columns):
    rows=[row for row in schema['constraints'] if row['contype']=='n' and set(row['columns']) & set(required_columns)]
    need(len(rows)==len(required_columns) and all(row['convalidated'] and len(row['columns'])==1 for row in rows)
        and {row['columns'][0] for row in rows}==set(required_columns),
        'PostgreSQL 18 NOT NULL catalogue differs from the exact reviewed column set.')
    return rows


def verify_resident_delta(conn,prior):
    actual=metadata(conn,'retirement_resident')
    expected=copy.deepcopy(prior)
    for column in expected['schema_columns']:
        if column['name'] in NULLABLE_FIELDS:column['nullable']=True
    need(actual['schema_columns']==expected['schema_columns'],'Resident column changes exceed the six approved nullable fields.')
    changed={'ck_rcm_resident_name','ck_rcm_resident_identity_pair'}
    added='ck_rcm_resident_contribution_currency'
    constraints={row['conname']:row for row in actual['constraints']}
    for name in changed|{added}:
        need(name in constraints and constraints[name]['contype']=='c' and constraints[name]['convalidated'],'Missing/unvalidated revised resident check: '+name)
    name_def=' '.join(constraints['ck_rcm_resident_name']['definition'].split()).lower()
    pair_def=' '.join(constraints['ck_rcm_resident_identity_pair']['definition'].split()).lower()
    currency_def=' '.join(constraints[added]['definition'].split()).lower()
    need(all(part in name_def for part in ('first_names','surname is null','length')),'Optional surname check differs from reviewed 011.')
    need(all(part in pair_def for part in ('identity_ciphertext is null','identity_digest is null','identity_last4 is null','identity_kind','<>')),'Revised identity consistency check differs.')
    need('monthly_contribution is null' in currency_def and 'contribution_currency is not null' in currency_def and ' or ' in currency_def,'Contribution/currency consistency check differs.')
    old_index='uq_rcm_resident_demographic';new_index='ix_rcm_resident_demographic'
    need(sum(index_named(value,old_index) for value in expected['indexes'])==1,'Reviewed original demographic index missing from baseline.')
    need(not any(index_named(value,old_index) for value in actual['indexes']),'Old demographic uniqueness index remains.')
    need(sum(index_named(value,new_index) for value in actual['indexes'])==1,'Replacement demographic lookup index missing.')
    removed_not_null=not_null_rows(prior,NULLABLE_FIELDS)
    removed_names={row['conname'] for row in removed_not_null}
    need(not any(row['contype']=='n' and set(row['columns']) & set(NULLABLE_FIELDS) for row in actual['constraints']),
        'An approved optional column still has a NOT NULL catalogue constraint.')
    expected['constraints']=[row for row in expected['constraints'] if row['conname'] not in changed|removed_names]
    expected['indexes']=[value for value in expected['indexes'] if not index_named(value,old_index)]
    comparison=copy.deepcopy(actual)
    comparison['constraints']=[row for row in comparison['constraints'] if row['conname'] not in changed|{added}]
    comparison['indexes']=[value for value in comparison['indexes'] if not index_named(value,new_index)]
    exact_schema_comparison(expected,comparison,'An unapproved resident schema/owner/key/index/trigger change occurred.')
    index=next(item for item in sa.inspect(conn).get_indexes('retirement_resident',schema='public') if item['name']==new_index)
    predicate=re.sub(r'[\s()]','',str(index.get('dialect_options',{}).get('postgresql_where',''))).lower()
    need(not index['unique'] and index['column_names']==['organisation_id','demographic_digest'] and predicate=='demographic_digestisnotnull','Replacement lookup index differs from approved 011.')
    return dict(nullable_columns=list(NULLABLE_FIELDS),removed_not_null_constraints=removed_not_null,revised_checks={name:constraints[name]['definition'] for name in sorted(changed|{added})},replacement_index=dict(name=index['name'],unique=bool(index['unique']),columns=list(index['column_names']),predicate=str(index.get('dialect_options',{}).get('postgresql_where',''))))


def verify_capture_schema(conn):
    table='retirement_resident_capture';actual=metadata(conn,table)
    columns={column['name']:column for column in actual['schema_columns']}
    expected={'request_key':'character varying(64)','organisation_id':'integer','resident_id':'bigint','user_id':'integer','created_at':'timestamp with time zone'}
    need({name:column['type'] for name,column in columns.items()}==expected,'Capture receipt column names/types differ.')
    need(all(not column['nullable'] and column['generated']=='' and column['identity']=='' for column in columns.values()),'Capture receipt nullability/generated attributes differ.')
    need(columns['created_at']['default']=='now()' and all(column['default'] is None for name,column in columns.items() if name!='created_at'),'Capture receipt defaults differ.')
    need(sa.inspect(conn).get_pk_constraint(table,schema='public')['constrained_columns']==['request_key'],'Capture request key is not unique.')
    foreign_keys=sa.inspect(conn).get_foreign_keys(table,schema='public')
    need(all(item['referred_schema'] in (None,'public') for item in foreign_keys),'Unexpected foreign schema in capture receipt.')
    expected_fks={(('organisation_id',),'retirement_organisation',('id',)),(('user_id',),'user',('id',)),(('organisation_id','resident_id'),'retirement_resident',('organisation_id','id'))}
    need({(tuple(item['constrained_columns']),item['referred_table'],tuple(item['referred_columns'])) for item in foreign_keys}==expected_fks,'Capture home/resident/operator foreign keys differ.')
    not_null_rows(actual,set(expected))
    key_constraints=[item for item in actual['constraints'] if item['contype']!='n']
    need(len(actual['constraints'])==9 and len(key_constraints)==4
        and all(item['convalidated'] and item['contype'] in ('p','f') for item in key_constraints),
        'Capture receipt must have exactly five validated NOT NULL constraints, one primary key and three foreign keys.')
    indexes=sa.inspect(conn).get_indexes(table,schema='public')
    need(not indexes and not actual['triggers'],'Unexpected capture receipt secondary index or trigger.')
    need(conn.scalar(sa.text('SELECT count(*) FROM public.retirement_resident_capture'))==0,'New live capture receipts appeared. Preserve them; review activity instead of rerunning or deleting records.')
    return actual


def verify(conn,baseline,root,guard):
    current=heads(conn)
    need(current==baseline['plan']['after_heads'],'Final heads differ. Do not stamp or repeat execution.')
    scripts=ScriptDirectory.from_config(config(root,guard));applied=applied_revisions(scripts,current)
    need(PARENT in applied and TARGET in applied and 'rcm_home_profile_009' in applied,'009 and direct parent 010 must remain applied as ancestors of 011.')
    need('rcm_token_precision_005' not in applied,'Unexpected precision_005 revision is recorded.')
    need(protected_tables(conn)==sorted(set(baseline['snapshot'])|set(NEW_TABLES)),'Unexpected protected table set after 011.')
    resident_change=None
    for table,record in baseline['snapshot'].items():
        if table=='retirement_resident':resident_change=verify_resident_delta(conn,record['schema'])
        else:need(metadata(conn,table)==record['schema'],'An original schema/owner/constraint/index/trigger changed: '+table)
        need(digest_rows(conn,table,record['fingerprint_columns'])==record['data'],'Original data fingerprint differs: '+table+'. Preserve records and review live activity; do not repair to force a match.')
    capture=verify_capture_schema(conn)
    return dict(result='VERIFIED_011_ONLY',heads=current,parent_010_remains_applied=True,precision_005_applied=False,unexpected_revisions=False,
        preserved_counts={table:record['data']['count'] for table,record in baseline['snapshot'].items()},original_fingerprints_match=True,
        exact_resident_changes=resident_change,new_capture_schema=capture)


def main():
    parser=argparse.ArgumentParser(description='Prepared only. 011 execution requires separate explicit production approval.')
    parser.add_argument('mode',choices=('identity','preflight','execute','verify','rollback'))
    parser.add_argument('--backup-reference')
    parser.add_argument('--backup-timestamp',help='Completed local backup timestamp or Render displayed timestamp.')
    parser.add_argument('--backup-source',choices=('render','local'),default='render')
    parser.add_argument('--backup-sha256')
    parser.add_argument('--backup-status')
    parser.add_argument('--manifest')
    parser.add_argument('--reviewed-manifest-sha256')
    parser.add_argument('--execution-approval',default='NOT_APPROVED')
    args=parser.parse_args()
    root=Path.cwd();need((root/'AGENT.md').is_file(),'Run at the deployed repository root.')
    need(os.environ.get('RENDER_GIT_COMMIT'),'Render deployment revision missing.')
    reviewed_sources=sources(root);guard=guard_module(root)
    baseline=None;backup_evidence=None
    if args.mode!='identity':
        need(args.backup_reference and len(args.backup_reference)>=8 and not args.backup_reference.upper().startswith(('TODO','REPLACE','EXAMPLE')),'Actual successful recoverable backup reference required.')
        need(args.backup_timestamp and len(args.backup_timestamp.strip())>=8 and not args.backup_timestamp.upper().startswith(('TODO','REPLACE','EXAMPLE')),'Completed backup timestamp is required.')
        if args.backup_source=='local':
            backup_evidence=dict(source='local',reference=args.backup_reference,timestamp=args.backup_timestamp,
                sha256=args.backup_sha256,status=args.backup_status,
                verification_authority='user-reported local verification',restoration_tested=False)
            need(backup_evidence==VERIFIED_LOCAL_BACKUP,'Local backup evidence differs from the explicitly reviewed archive. Stop for backup review; never relabel an unverified backup.')
        else:
            need(not args.backup_sha256 and not args.backup_status,'Local verification fields supplied for a Render export; review backup source.')
            backup_evidence=dict(source='render',reference=args.backup_reference,timestamp=args.backup_timestamp)
        need(args.manifest,'Manifest path required.')
    if args.mode in ('execute','verify','rollback'):
        raw=Path(args.manifest).read_bytes();need(sha(raw)==args.reviewed_manifest_sha256,'Reviewed manifest SHA256 mismatch.')
        baseline=json.loads(raw)
        need(baseline.get('kind')=='RCM_RESIDENT_OPTIONAL_011' and baseline.get('format_version')==4,'A fresh 011-specific format4 manifest is required; do not reuse 009/010 or activation manifests.')
        need(baseline.get('backup_evidence')==backup_evidence,'Backup source/evidence differs; create/review a fresh 011 preflight after helper changes.')
        need(baseline['sources']==reviewed_sources and baseline['deployment']==os.environ['RENDER_GIT_COMMIT'] and baseline['runner_sha256']==sha(Path(__file__).read_text(encoding='utf-8-sig').encode()),'Source/deployment/helper changed; stop for fresh review.')
    if args.mode=='execute':need(args.execution_approval=='APPROVED_RCM_RESIDENT_OPTIONAL_011_ONLY','011 production execution is not currently authorised. Separate approval is required.')
    engine,expected=guard.connect(root);commit_started=False
    try:
        with engine.connect() as conn:
            tx=conn.begin()
            try:
                conn.exec_driver_sql('SET TRANSACTION ISOLATION LEVEL '+('READ COMMITTED READ WRITE' if args.mode=='execute' else 'REPEATABLE READ READ ONLY'))
                conn.exec_driver_sql("SET LOCAL lock_timeout='5s'")
                conn.exec_driver_sql("SET LOCAL statement_timeout='60s'")
                conn.exec_driver_sql("SET LOCAL TIME ZONE 'UTC'")
                verified_identity=guard.identity(conn,expected,args.mode!='execute')
                if args.mode=='identity':
                    print(json.dumps(dict(identity=verified_identity,heads=heads(conn)),sort_keys=True,indent=2));tx.rollback()
                elif args.mode=='preflight':
                    proposed=plan(conn,root,guard);physical=prerequisites(conn);before=snapshot(conn)
                    value=dict(kind='RCM_RESIDENT_OPTIONAL_011',format_version=4,identity=verified_identity,
                        backup_reference=args.backup_reference,backup_timestamp=args.backup_timestamp,backup_evidence=backup_evidence,
                        sources=reviewed_sources,deployment=os.environ['RENDER_GIT_COMMIT'],runner_sha256=sha(Path(__file__).read_text(encoding='utf-8-sig').encode()),
                        plan=proposed,physical_prerequisites=physical,snapshot=before,reviewed_changes=reviewed_changes(root))
                    guard.write_manifest(args.manifest,value)
                    print(json.dumps(dict(backup_evidence=backup_evidence,plan=proposed,preserved_counts={table:record['data']['count'] for table,record in before.items()},new_tables=NEW_TABLES,reviewed_changes=reviewed_changes(root)),sort_keys=True,indent=2));tx.rollback()
                elif args.mode=='rollback':
                    need(heads(conn)==baseline['plan']['before_heads'],'Rollback migration heads do not match the original preflight. Stop for review; do not stamp.')
                    need(snapshot(conn)==baseline['snapshot'],'Rollback schema/data differs from the original preflight. Preserve records and investigate, never accept a new baseline automatically.')
                    tx.rollback();print('READ-ONLY ROLLBACK VERIFIED: original heads, protected schema and recorded fingerprints match the original manifest. No migration executed.')
                elif args.mode=='verify':
                    result=verify(conn,baseline,root,guard);tx.rollback();print(json.dumps(result,sort_keys=True,indent=2))
                else:
                    need(conn.scalar(sa.text("SELECT pg_try_advisory_xact_lock(hashtextextended('rcm_resident_optional_011',0))")),'Another 011 activation is running.')
                    conn.exec_driver_sql('LOCK TABLE public.retirement_organisation IN SHARE ROW EXCLUSIVE MODE')
                    conn.exec_driver_sql('LOCK TABLE public.retirement_resident IN ACCESS EXCLUSIVE MODE')
                    tables=[name for name in baseline['snapshot'] if name not in ('retirement_organisation','retirement_resident')]+['alembic_version']
                    conn.exec_driver_sql('LOCK TABLE '+','.join(relation(conn,name) for name in sorted(tables))+' IN SHARE ROW EXCLUSIVE MODE')
                    need(sources(root)==reviewed_sources and plan(conn,root,guard)==baseline['plan'],'Source or exact live plan changed; review again.')
                    prerequisites(conn)
                    need(snapshot(conn)==baseline['snapshot'],'Preflight data/schema changed. Take a fresh reviewed baseline; never reset records.')
                    command.upgrade(config(root,guard,conn,approved=True),TARGET)
                    need(conn.in_transaction(),'Unexpected early migration commit.')
                    conn.exec_driver_sql('SET CONSTRAINTS ALL IMMEDIATE')
                    result=verify(conn,baseline,root,guard)
                    commit_started=True;tx.commit()
                    print('COMMITTED: 011 only. Optional resident constraints and capture receipts installed; all existing row fingerprints and unrelated heads are preserved. Run separate read-only verification immediately.')
            except BaseException:
                if tx.is_active:tx.rollback()
                if args.mode=='execute':print('COMMIT OUTCOME UNCERTAIN: read-only verification required before any retry.' if commit_started else 'ROLLED BACK: 011 transaction did not commit.')
                raise
    finally:engine.dispose()


if __name__=='__main__':
    try:main()
    except Exception as error:raise SystemExit('STOP: '+type(error).__name__+'. No credentials or SQL parameters logged; inspect the reviewed evidence privately.') from None
RCM011_GUARDED_ACTIVATION_PY
RCM011_BACKUP_REF='ait_platform_db_20261231T055004104671Z.dump'
RCM011_BACKUP_TIMESTAMP='2026-12-31T07:53:22+02:00'
RCM011_BACKUP_SHA256='3a3d092788a14404bf9a0a4ad9629f55cfde43410fd861d2c85978e322374de7'
RCM011_BACKUP_STATUS='VERIFIED_ARCHIVE_NOT_RESTORE_TESTED'
printf '%s\n' 'Backup source: independent local archive, verified by the user; no restoration test performed.'
printf 'Backup: %s\nCompleted: %s\nSHA256: %s\nStatus: %s\n' "$RCM011_BACKUP_REF" "$RCM011_BACKUP_TIMESTAMP" "$RCM011_BACKUP_SHA256" "$RCM011_BACKUP_STATUS"
printf '%s\n' 'Render does not hold or independently rehash this local archive. Preserve the local dump and verification files securely.'
python "$RCM011_HELPER" preflight \
  --backup-source local \
  --backup-sha256 "$RCM011_BACKUP_SHA256" \
  --backup-status "$RCM011_BACKUP_STATUS" \
  --backup-reference "$RCM011_BACKUP_REF" \
  --backup-timestamp "$RCM011_BACKUP_TIMESTAMP" \
  --manifest "$RCM011_MANIFEST"
RCM011_REVIEWED_SHA256=$(python -c 'import hashlib,pathlib,sys; print(hashlib.sha256(pathlib.Path(sys.argv[1]).read_bytes()).hexdigest())' "$RCM011_MANIFEST")
printf 'Manifest: %s\nSHA256: %s\n' "$RCM011_MANIFEST" "$RCM011_REVIEWED_SHA256"
printf 'After reviewing the 011-only preflight and obtaining separate execution approval, type APPLY_RCM_RESIDENT_OPTIONAL_011_ONLY; otherwise press Enter to stop: '
IFS= read -r RCM011_CONFIRM </dev/tty
[ "$RCM011_CONFIRM" = APPLY_RCM_RESIDENT_OPTIONAL_011_ONLY ] || { printf '%s\n' 'STOPPED: read-only preflight completed; no migration executed. Preserve the manifest outside /tmp.'; exit 0; }
RCM011_EXECUTION_STATUS=0
python "$RCM011_HELPER" execute \
  --backup-source local \
  --backup-sha256 "$RCM011_BACKUP_SHA256" \
  --backup-status "$RCM011_BACKUP_STATUS" \
  --backup-reference "$RCM011_BACKUP_REF" \
  --backup-timestamp "$RCM011_BACKUP_TIMESTAMP" \
  --manifest "$RCM011_MANIFEST" \
  --reviewed-manifest-sha256 "$RCM011_REVIEWED_SHA256" \
  --execution-approval APPROVED_RCM_RESIDENT_OPTIONAL_011_ONLY || RCM011_EXECUTION_STATUS=$?
if [ "$RCM011_EXECUTION_STATUS" -ne 0 ]; then
  printf '%s\n' 'Execution failed. Checking the original preflight state read-only; final-011 verification is not appropriate after a rollback.'
  python "$RCM011_HELPER" rollback \
    --backup-source local \
    --backup-sha256 "$RCM011_BACKUP_SHA256" \
    --backup-status "$RCM011_BACKUP_STATUS" \
    --backup-reference "$RCM011_BACKUP_REF" \
    --backup-timestamp "$RCM011_BACKUP_TIMESTAMP" \
    --manifest "$RCM011_MANIFEST" \
    --reviewed-manifest-sha256 "$RCM011_REVIEWED_SHA256"
  printf '%s\n' 'STOP: preserve the original manifest and review the failure. No automatic retry, new baseline, stamp or repair.'
  exit 1
fi
if python "$RCM011_HELPER" verify \
  --backup-source local \
  --backup-sha256 "$RCM011_BACKUP_SHA256" \
  --backup-status "$RCM011_BACKUP_STATUS" \
  --backup-reference "$RCM011_BACKUP_REF" \
  --backup-timestamp "$RCM011_BACKUP_TIMESTAMP" \
  --manifest "$RCM011_MANIFEST" \
  --reviewed-manifest-sha256 "$RCM011_REVIEWED_SHA256"; then
  printf '%s\n' 'Verified: 011 only; 010 remains applied as direct parent; every recorded existing resident/home/financial row is preserved; exact constraint/index/nullability changes and capture receipt schema are verified.'
else
  printf '%s\n' 'STOP: read-only post-verification failed. Preserve evidence. Do not rerun migrations, stamp tracking or repair records.'
  printf 'Helper: %s\nManifest: %s\nSHA256: %s\n' "$RCM011_HELPER" "$RCM011_MANIFEST" "$RCM011_REVIEWED_SHA256"
  exit 1
fi
printf 'Preserve manifest outside Render /tmp: %s\nSHA256: %s\n' "$RCM011_MANIFEST" "$RCM011_REVIEWED_SHA256"
if [ "$RCM011_EXECUTION_STATUS" -ne 0 ]; then
  printf '%s\n' 'STOP: execution returned an error despite passing post-verification. Review both outputs; do not repeat execution.'
  exit 1
fi
)
