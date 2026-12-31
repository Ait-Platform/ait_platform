#!/usr/bin/env bash
(
set -euo pipefail
umask 077
[ -f AGENT.md ] && [ -d migrations ] || { printf '%s\n' 'STOP: use the deployed repository root.'; exit 1; }
[ "${RENDER:-}" = true ] || { printf '%s\n' 'STOP: use Render Shell and its assigned DATABASE_URL.'; exit 1; }
[ "$#" -le 1 ] || { printf '%s\n' 'Usage: bash docs/rcm_resident_optional_011_rollback_verify.sh [preserved-evidence-directory]'; exit 1; }
export RCM011_EVIDENCE_DIR="${1:-/tmp/rcm-resident-optional-011-CeYi1DWO}"
PYTHONDONTWRITEBYTECODE=1 python - <<'RCM011_ORIGINAL_MANIFEST_READONLY_PY'
import hashlib
import importlib.util
import json
import os
from pathlib import Path
import sqlalchemy as sa

MANIFEST=Path(os.environ['RCM011_EVIDENCE_DIR'])/'preflight-011.json'
EXPECTED_SHA256='277bbf8ba81b9a8ff00a9a9ff2d1534efc799ac0969b2364b42ee15737479491'
BACKUP=dict(source='local',reference='ait_platform_db_20261231T055004104671Z.dump',
    timestamp='2026-12-31T07:53:22+02:00',sha256='3a3d092788a14404bf9a0a4ad9629f55cfde43410fd861d2c85978e322374de7',
    status='VERIFIED_ARCHIVE_NOT_RESTORE_TESTED',verification_authority='user-reported local verification',restoration_tested=False)
OPTIONAL={'surname','demographic_digest','sex','admission_date','monthly_contribution','contribution_currency'}

def need(condition,message):
    if not condition: raise SystemExit('STOP: '+message)

def show(value): print(json.dumps(value,sort_keys=True,indent=2),flush=True)

def main():
    need(MANIFEST.is_file(),'Original manifest is unavailable. Preserve evidence; do not replace it with a new baseline.')
    raw=MANIFEST.read_bytes()
    need(hashlib.sha256(raw).hexdigest()==EXPECTED_SHA256,'Original manifest SHA256 mismatch. No database connection attempted.')
    baseline=json.loads(raw)
    need(baseline.get('kind')=='RCM_RESIDENT_OPTIONAL_011' and baseline.get('format_version')==3,'Original 011 format3 manifest required.')
    need(baseline.get('backup_evidence')==BACKUP,'Original reviewed local-backup evidence differs.')
    need(baseline['plan']['pending']==['rcm_resident_optional_011'] and baseline['plan']['direct_parent']=='rcm_resident_register_010','Original reviewed plan differs.')
    original_helper=MANIFEST.parent/'review.py'
    need(original_helper.is_file(),'Original extracted helper is unavailable. Preserve the manifest; do not substitute an unverified helper.')
    need(hashlib.sha256(original_helper.read_text(encoding='utf-8-sig').encode()).hexdigest()==baseline['runner_sha256'],'Original helper hash differs from the original manifest.')
    spec=importlib.util.spec_from_file_location('original_011_evidence',original_helper)
    original=importlib.util.module_from_spec(spec);spec.loader.exec_module(original)
    root=Path.cwd()
    source_hashes=original.sources(root)
    source_changes=[name for name in sorted(set(source_hashes)|set(baseline['sources'])) if source_hashes.get(name)!=baseline['sources'].get(name)]
    need(not (set(source_changes)-{'AGENT.md'}),'Migration/environment/identity source changed since the incident. Stop for review; do not migrate.')
    guard=original.guard_module(root)
    engine,expected=guard.connect(root)
    try:
        with engine.connect() as conn:
            tx=conn.begin()
            try:
                conn.exec_driver_sql('SET TRANSACTION ISOLATION LEVEL REPEATABLE READ READ ONLY')
                conn.exec_driver_sql("SET LOCAL lock_timeout='5s'")
                conn.exec_driver_sql("SET LOCAL statement_timeout='60s'")
                conn.exec_driver_sql("SET LOCAL TIME ZONE 'UTC'")
                identity=guard.identity(conn,expected,True)
                need(identity==baseline['identity'],'Verified live identity differs from the original preflight identity. Stop for review.')
                current_heads=original.heads(conn)
                before_heads=baseline['plan']['before_heads']
                current=original.snapshot(conn)
                before=baseline['snapshot']
                schema_differences={}
                data_differences={}
                for table in sorted(set(before)&set(current)):
                    old,new=before[table],current[table]
                    if old['schema']!=new['schema']:
                        schema_differences[table]={key:dict(expected=old['schema'].get(key),actual=new['schema'].get(key))
                            for key in sorted(set(old['schema'])|set(new['schema'])) if old['schema'].get(key)!=new['schema'].get(key)}
                    if old['data']!=new['data'] or old['fingerprint_columns']!=new['fingerprint_columns']:
                        data_differences[table]=dict(expected_count=old['data']['count'],actual_count=new['data']['count'],
                            fingerprint_matches=old['data']==new['data'],selected_columns_match=old['fingerprint_columns']==new['fingerprint_columns'])
                catalogue=[dict(row) for row in conn.execute(sa.text("""SELECT p.conname,p.contype::text,p.convalidated,
                    pg_get_constraintdef(p.oid,true) AS definition,
                    ARRAY(SELECT a.attname::text FROM unnest(p.conkey) WITH ORDINALITY AS k(attnum,position)
                        JOIN pg_attribute a ON a.attrelid=p.conrelid AND a.attnum=k.attnum ORDER BY k.position) AS columns
                    FROM pg_constraint p WHERE p.conrelid='public.retirement_resident'::regclass AND p.contype='n' ORDER BY p.conname""")).mappings()]
                not_nulls=[row for row in catalogue if set(row['columns']) & OPTIONAL]
                old_constraints={row['conname']:row for row in before['retirement_resident']['schema']['constraints']}
                exact_not_null_evidence=(len(not_nulls)==6 and {tuple(row['columns']) for row in not_nulls}=={(name,) for name in OPTIONAL}
                    and all(row['convalidated'] and old_constraints.get(row['conname'])=={key:row[key] for key in ('conname','contype','convalidated','definition')} for row in not_nulls))
                heads_match=current_heads==before_heads
                tables_match=set(current)==set(before)
                show(dict(manifest=str(MANIFEST),manifest_sha256=EXPECTED_SHA256,original_deployment=baseline['deployment'],
                    sources_changed=source_changes,identity=identity,backup_evidence=BACKUP,
                    before_heads=before_heads,current_heads=current_heads,heads_match=heads_match,
                    protected_table_set_matches=tables_match,added_tables=sorted(set(current)-set(before)),missing_tables=sorted(set(before)-set(current)),
                    schema_differences=schema_differences,data_differences=data_differences,
                    preserved_counts={table:record['data']['count'] for table,record in current.items()},
                    postgresql_version=conn.scalar(sa.text('SHOW server_version')),
                    original_not_null_constraints_for_six_approved_optional_columns=not_nulls,
                    catalogue_matches_original_manifest=exact_not_null_evidence,
                    diagnosis='Original guard retained these six NOT NULL constraint records while permitting their columns to become nullable. Dropping NOT NULL removes these records on PostgreSQL 18.' if exact_not_null_evidence else 'Exact NOT NULL diagnosis not confirmed; preserve the differences and stop for review.',
                    scope='All original manifest schema and selected row fingerprints. No new baseline, migration, stamp, restore or data repair. Fields/tables and sequence counters not recorded in the original manifest are not independently proven.'))
                need(heads_match and tables_match and not schema_differences and not data_differences,'Original manifest rollback/preservation comparison failed. Preserve legitimate live activity; do not repair or accept differences automatically.')
                need(exact_not_null_evidence,'Rollback comparison passed, but exact constraint diagnosis requires review.')
                tx.rollback()
                print('READ-ONLY ROLLBACK AND RECORDED PRESERVATION VERIFIED AGAINST THE ORIGINAL MANIFEST. PostgreSQL 18 NOT NULL verification defect confirmed; no migration executed.',flush=True)
            except BaseException:
                if tx.is_active:tx.rollback()
                raise
    finally:
        engine.dispose()

try:
    main()
except Exception as error:
    raise SystemExit('STOP: '+type(error).__name__+'. Raw connection/SQL diagnostics suppressed. Preserve the original manifest; no migration or repair was attempted.') from None

RCM011_ORIGINAL_MANIFEST_READONLY_PY
)
