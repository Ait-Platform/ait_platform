# PM arrangement capture — prepared migration, not executed

Target: `pm_arrangement_capture_002`, child of `pm_muni_manager_unique_001`.
This is preparation only. No production identity, schema, revision, record or
backup was accessed or changed. Execution remains subject to explicit approval
and AGENT.md's Verified Identity and Migration Protocol.

## Reviewable changes

- Add `bil_municipal_arrangement.capture_terms` JSONB, not null, default `{}`.
  Existing agreement, principal, schedule, payment evidence and audit values stay
  unchanged. The empty object identifies an existing legacy arrangement.
- Check that captured terms are an object with schema version 1, or empty legacy
  terms. Extra capture fields are validated server-side before writes.
- Replace only `ck_muni_arrangement_amounts`: retain positive principal/monthly
  amounts, 1–600 instalments, and a strictly positive remaining final instalment.
  Legacy rows retain their existing ceiling constraint. New captured terms allow
  the final instalment to be larger or smaller than the stated monthly amount.
- No data backfill, payment allocation, write-off application, ledger posting,
  record deletion, table recreation or role/grant change. Forward-only migration.

## Deployment behavior before approval

The register, existing arrangement details, recorded payments and status/history
remain available. Add/Edit displays the expanded fields but disables saving while
the new column is absent. The backend also rejects expanded capture when absent.
No startup migration or automatic schema change is introduced. Once the complete
approved migration is applied, the gate opens without rewriting legacy terms.

## Amount interpretation confirmed by the user

Original debt R13,671.40; separate down payment R360.00; conditional 50% write-off
R6,655.70; Credit Authority principal R6,655.70; three instalments, monthly stated
amount R2,215.00; final adjusted amount R2,225.70; total payable R7,015.70.
This is a manual review example, not an executed test or seeded production record.
Never derive or overwrite a municipality's stated write-off/principal. Final is
`principal - monthly * (count - 1)`. Total is `principal + down payment`.

## Required approval/execution review

Verify the assigned Render database identity, roles, schema/physical constraints,
all revision ancestry (including prerequisites and unrelated heads), DDL rights
and recoverable backup before proposing the exact production target. Do not run
`upgrade heads`, stamp revisions or apply prerequisite work without approval.
Execute the authorized target transactionally; review resulting schema and
preservation of existing arrangement/payment/event rows. No such verification
or execution occurred in this task. The application build has syntax checks only;
no automated tests or live save, payment or schedule verification was performed.


## Preparation update — 27 December 2026

**Execution remains on HOLD. Production identity and live revision are NOT
VERIFIED in this task.** The available desktop DATABASE_URL is a local file URL,
not the assigned Render PostgreSQL connection. No connection was attempted.
The browser runtime could not start, so an authenticated Render Shell could not
be accessed. The Render connector was discovered but is not installed/connected.
No credentials were requested, substituted, logged or changed.
The recorded production identity remains solely in AGENT.md's production
protocol section; historical confirmation is not a new live verification.

### Source dependencies

Literal source-metadata inspection (no migration/app imports or execution) gives:

`metsoa_setup_001 → metsoa_setup_002 → pm_utilities_001 →
pm_meter_exceptions_001 → pm_meter_exceptions_002 → pm_meter_exceptions_003 →
pm_meter_exceptions_004 → pm_tariff_authority_001 → pm_tariff_authority_002 →
pm_muni_arrangements_001 → pm_meter_reference_001 → pm_mar_payment_reference_001
→ pm_muni_manager_unique_001 → pm_arrangement_capture_002`.

These are ancestry, **not a claim that they are pending**. Every recorded live
head must be traversed, including unrelated heads and depends_on/merge ancestry.
The new migration's immediate parent, pm_muni_manager_unique_001, has a separate
approval-context guard and changes municipal uniqueness rules/triggers. Do not
silently apply it or any other unapplied prerequisite as part of this task.
The target now also requires config.attributes['pm_arrangement_capture_approved']
to be True in an explicitly approved Alembic context. This preparation does not
set either approval flag or authorise revision stamping.

### Read-only production verification command

Run only in the deployed AIT Render service Shell, at the reviewed deployed
commit, with its assigned DATABASE_URL. This is a direct SQLAlchemy read-only
connection, no .env loading, app factory, migration module execution or env.py:

```bash
python scripts/pm_arrangement_capture_preflight.py \
  --expected-commit "<full reviewed deployed commit SHA>" \
  --output /tmp/pm-arrangement-pre.json
```

The script fails closed before connecting on a configured-identity mismatch.
It independently checks actual driver hostname, runtime database/session login/
effective role/active role/schema/port and transaction read-only state before
reading revisions or records. Backend IP is informational only. It checks every
live head through static source ancestry, lists unapplied prerequisites, records
column/constraint definitions and effective ownership/schema rights, and produces
counts plus ordered row fingerprints for arrangements, payments and events.
A safe identity-only diagnostic is emitted even if runtime identity then fails;
no records are read on that failure. No raw records, personal fields or connection
passwords are printed. Missing
identity, ancestry, role or schema evidence stops preparation for review; never
SET ROLE or change grants to make a guard pass. The script always rolls back its
read-only transaction. Return/review this report before proposing execution.

### Backup procedure (provided only; not performed)

1. Complete the read-only identity/ancestry review above. Confirm the live
   effective role can read the entire database or use a fresh verified Render
   managed backup. Do not change privileges or accept an incomplete dump.
2. Use a PostgreSQL client compatible with the observed server major version.
   With the same service-assigned connection, create a **full custom-format
   database dump**, including Alembic history, all arrangement tables, foreign
   relationships, sequences and other application data. Do not use data-only or
   table-only dumps as the sole recovery backup. Retain owner/ACL metadata.
3. Example Render Shell backup command, after the read-only report passes. It
   does not put a password/URI in command arguments or output; keep shell tracing
   disabled. It creates a private local backup file, not a database modification:

```bash
python - <<'PY'
import hashlib,json,os,shutil,subprocess
from datetime import datetime,timezone
from pathlib import Path
from sqlalchemy.engine import make_url
raw=os.environ['DATABASE_URL']
url=make_url(raw.replace('postgres://','postgresql://',1))
report=json.loads(Path('/tmp/pm-arrangement-pre.json').read_text())
assert report['read_only'] is True and report['migration_executed'] is False
assert url.get_backend_name()=='postgresql'
assert (url.host,url.database,url.port or 5432)==(report['configured_host'],report['identity']['database'],report['identity']['port'])
assert shutil.which('pg_dump') and shutil.which('pg_restore')
env=dict(os.environ,PGHOST=url.host,PGPORT=str(url.port or 5432),
         PGDATABASE=url.database,PGUSER=url.username,PGPASSWORD=url.password or '')
for key,name in [('sslmode','PGSSLMODE'),('sslrootcert','PGSSLROOTCERT'),('sslcert','PGSSLCERT'),('sslkey','PGSSLKEY'),('options','PGOPTIONS')]:
    if key in url.query:env[name]=str(url.query[key])
os.umask(0o077)
stamp=datetime.now(timezone.utc).strftime('%Y%m%dT%H%M%SZ')
folder=Path('/tmp')/('pm-arrangement-backup-'+stamp)
folder.mkdir(mode=0o700)
backup=folder/'ait-platform-before-arrangement-capture.dump'
subprocess.run(['pg_dump','--format=custom','--file',str(backup)],env=env,check=True)
with (folder/'restore-catalog.txt').open('w') as output:
    subprocess.run(['pg_restore','--list',str(backup)],env=env,stdout=output,check=True)
with backup.open('rb') as stream:digest=hashlib.file_digest(stream,'sha256').hexdigest()
(folder/'backup-manifest.json').write_text(json.dumps(dict(utc=stamp,file=backup.name,
    bytes=backup.stat().st_size,sha256=digest,database=report['identity']['database'],
    deployed_commit=report['deployed_commit'],revisions=report['current_revisions']),indent=2))
print('Backup file, manifest and restore catalog created:',str(folder))
PY
```

4. Check successful exit, nonzero size, archive catalog, manifest and checksum.
   A catalog listing alone is not a successful restore rehearsal. Securely copy
   the dump, manifest and baseline report off the ephemeral Render container into
   the approved private backup destination, verify the transferred checksum and
   confirm the recovery owner can retrieve it. No upload/destination was selected
   or used in this task. Retain existing backups and historical PDFs.
5. Confirm recovery through the approved isolated restore procedure; never restore
   a rehearsal onto production. No restore/rehearsal was run or claimed here.
   Record any explicitly approved waiver truthfully. Capture a fresh baseline
   immediately before a later approved migration. Concurrent legitimate user
   saves can change inventories; reconcile them in the approved execution window
   rather than repair or overwrite data automatically.

### Migration SQL and revision tracking

Reference DDL: `docs/sql/pm_arrangement_capture_002.sql`.
It intentionally ends in ROLLBACK and must not be run as a production migration.
The canonical Alembic revision performs the same ADD COLUMN and CHECK replacement
and is guarded against unapproved execution. It contains no financial/data
INSERT/UPDATE/DELETE, no table recreation and no backfill. No code marks down
payments/instalments as paid or applies a write-off during migration.

Exact Alembic version-row transitions depend on the live head set, which is not
verified yet. The approved Alembic plan must handle tracking atomically with DDL;
do not substitute manual version INSERT/UPDATE, blanket upgrade heads, or a stamp.
If the target is already an applied ancestor, stop; do not rerun it. If any
prerequisite is pending, stop and obtain a separately reviewed plan.

### Post-migration verification SQL

- `docs/sql/pm_arrangement_capture_post.sql`: identity, all revision rows, new
  JSONB column/default/NOT NULL, both validated constraints, unchanged initial
  legacy terms and payment/event relationship checks.
- `docs/sql/pm_arrangement_capture_preservation.sql`: read-only before/after
  counts, amount totals and ID/row fingerprints for all three existing tables.
  The arrangement comparison excludes only the newly added capture_terms key;
  all previous terms, IDs, timestamps, property/account associations and money
  values remain in the fingerprint. Payment/event fingerprints exclude nothing.
- Rerun the guarded read-only preflight after an approved migration and compare
  its preservation fingerprints and ancestry with the approved pre-run report.

Static source review confirms that the **target migration is designed to preserve
existing arrangements and all payment/audit history**. Live preservation is not
proven until the verified baseline/backup and post-migration comparisons exist.
No migration, backup, SQL verification or production write was executed here.

### Dropdowns

Service Type and Arrangement Type are proposed AIT categories, not a verified
complete municipal classification list. Other accepts a custom description.
Unknown previously saved free-text values remain selectable unchanged. New
categories and descriptions use the existing capture_terms object; no additional
schema change is needed. Retain editable write-off percentage and all other stated
values. The user's current agreement calls for Consolidated / 50% Debt Write-off;
no production agreement was selected, recategorised or saved during preparation.
