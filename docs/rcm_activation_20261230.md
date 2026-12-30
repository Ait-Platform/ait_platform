# RCM database activation — REVIEW ONLY, 30 December 2026

## Current authority / STOP conditions

User confirms the production backup completed and Render ancestry confirms003/004
applied. Backup reference and actual completion timestamp remain operator inputs.
The collation preflight was corrected as documented in
[the008 compatibility review](rcm_collation_008_correction.md). Use only the freshly
deployed correction, regenerated helper and NEW preflight manifest. Current
instruction permits preparation/commit/push, not database execution. The agent has
not connected to production, renamed records or run migrations.

Approved scope:

| Home | Administrator/owner guard | Before | After | Wallet guard |
|---|---|---|---|---|
|2|634|WBH NPC|WBH NPC — unchanged|100 tokens — unchanged|
|3|659|WBH NPC|RCM Test Home|100 tokens — unchanged|

The exact live owner/name/wallet facts must match these user-supplied guards.
A mismatch stops; never change ownership or balance to make the guard pass.
Do not update either registration order's historical home_name, paid references,
credit/receipt amounts, purchase tokens, membership/relationship facts or documents.

## Ancestry reviewed from source, not from production tracking

```text
... → e510e680be6d → rcm_policy_storage_001
                         └─ rcm_commercial_payment_003
                               ├─ rcm_join_requests_005 (sibling, NOT required)
                               └─ rcm_free_access_006 → rcm_home_subscription_007
                                                          → rcm_home_name_unique_008
```

Source AST inspection resolves all12 ancestor declarations, including the older
system-settings merge ancestors. `e510e680be6d` depends on `bec556b95366`; its chain
ultimately includes both `2e7b57097f5f` and `ref_country_currency` roots. No source
parent is missing. Runtime verification must include every actual recorded head,
down_revision/depends_on and merge ancestry: absence of a003-named head does not
mean003 is unapplied; it may already be an ancestor of a different head.

**Prerequisite to006:** commercial003 and its001/system-settings ancestry must
already be applied and physically compatible. Existing paid homes do NOT justify
replaying003 if tracking is inconsistent. The guarded preflight must propose
exactly006,007,008 and no earlier revision. Any extra prerequisite/tracking mismatch
stops for a separately reviewed plan; no stamping or schema replay is prepared.

004 owner-cardinality is a sibling of003, not automatically part of this upgrade.
Its obsolete owner-only unique key must be absent physically; if present, review004
separately. Precision005 is another branch (parents003/004), not a required006
ancestor; preserve it if already applied. Join-request005 is not required:006
provisions/reuses the canonical association/request foundation. Existing partial
role/member/Waiting tables must pass the column checks rather than being reset.
No unrelated migration heads or PM/PT/global-pricing changes are included.

## Prepared safe runner

Review [the complete runner](../scripts/rcm_activation_review.py) and
[reviewed migration/environment hashes](rcm_activation_review_sources.json).
Hashes normalise UTF8/BOM/newline differences between Windows and Render.

It verifies configured AND actual driver identity plus runtime database, login,
effective/active role, schema/port and replication/read-only state using AGENT.md's
identity table. It reads only Render's assigned DATABASE_URL, never .env/scratch
credentials, never SET ROLE, and never imports app/create_app/ORM metadata.
Alembic uses the existing supplied-connection/skip_app_metadata path.

After successful backup it provides:

1. **Read-only preflight:** actual full Alembic plan/predicted heads, foundation,
   permissions, PG18/UTF8 and exact pg_catalog.pg_unicode_fast compatibility requirements, exact home/owner/100-token and original paid
   order/credit guards. It refuses an existing target name, extra WBH NPC IDs or an
   unpaid/in-flight Home3 order. Renaming an in-flight order's home would require
   separate review; no historical order name is rewritten.
2. **Protected review manifest:** original counts and SHA256 fingerprints of every
   existing retirement_* table, scoped RCM Paystack payments, relevant settings/
   country/bonus rows and user634/659 identity fields; original column/FK lists;
   expected home-name-only difference. No passwords/provider data are printed.
   Manifest is created0600 with exclusive creation; existing snapshots are not
   overwritten. This supplements, never replaces, the recoverable database backup.
3. **Future execute mode:** requires the reviewed manifest hash and an explicit
   execution-approval phrase. It repeats identity/source/plan/data guards under
   bounded locks, then applies rename and migrations in ONE outer transaction.
4. **SELECT-only verification:** before commit AND through a separate fresh
   read-only connection afterwards. No data-changing test/probe is performed.

The execute operation is, in exact order:

```sql
-- Review fragment only: do not run outside the guarded transaction.
-- Prior guards check owners, names, balances, paid references and fingerprints.
UPDATE public.retirement_organisation
SET name = 'RCM Test Home'
WHERE id = 3 AND owner_user_id = 659 AND name = 'WBH NPC'
RETURNING id; -- must return exactly home ID3
```

Then, inside that same guarded transaction:

```python
command.upgrade(cfg, 'rcm_free_access_006')
command.upgrade(cfg, 'rcm_home_subscription_007')
command.upgrade(cfg, 'rcm_home_name_unique_008')
```

006/007 are unchanged;008 contains the reviewed collation-name compatibility correction. Their approval attributes are set only
inside the reviewed execute mode; preflight does not set them.008 runs AFTER the
rename, so its name claims map WBH NPC→2 and RCM Test Home→3 without selecting,
merging or deleting a duplicate identity. Only006's missing canonical Home Admin
role catalogue row may be added; no existing membership or authority is backfilled.
007 subscription/grant tables must remain empty after migration; no existing-home
50-token allocation, deduction or plan enrolment is part of this activation.

Any failure before commit rolls back the rename, DDL and Alembic tracking together.
A commit-response failure is an UNCERTAIN OUTCOME: use read-only verification,
never blindly rerun or stamp. No retry/cleanup/deletion is automated.

## Exact Render Shell commands — DO NOT RUN NOW

First wait for actual successful backup completion. Record its actual artifact/ID
and completed-at timestamp;06:22 is a START time, not completion evidence. Use the
reviewed deployment root (normally `/opt/render/project/src`) containing AGENT.md
and migrations. Coordinate a quiet maintenance window: no home/token writes until
the separate verification completes. Do not change scheduler/activation controls.

The helper is prepared locally and is not assumed to be in the live deployment.
After backup success, paste the entire contents of
[the guarded installer](rcm_activation_review_install.sh) into Render Shell.
It installs only `/tmp/rcm_activation_review.py` and refuses to overwrite it. Before
pasting, set the following ONLY when successful completion is actually confirmed:

```sh
export RCM_BACKUP_SUCCESS_CONFIRMED=YES
```

Then set reviewed values; placeholders below intentionally fail the guards:

```sh
BACKUP_REF='REPLACE_WITH_SUCCESSFUL_RECOVERABLE_BACKUP_ID'
BACKUP_COMPLETED_AT='REPLACE_WITH_ACTUAL_COMPLETION_ISO_TIMESTAMP_WITH_TIMEZONE'
MANIFEST='/tmp/rcm-activation-20261230-pre.json'
```

### A. Read-only preflight after backup completion

```sh
python /tmp/rcm_activation_review.py preflight \
  --backup-success-confirmed \
  --backup-reference "$BACKUP_REF" \
  --backup-completed-at "$BACKUP_COMPLETED_AT" \
  --manifest "$MANIFEST"
```

Send/review the printed manifest SHA256, exact pending plan, before/after head sets,
home facts and prerequisite checks. Keep the protected manifest. If data or source
changes, stop for a new review; do not overwrite the snapshot. Migration execution
requires separate approval after this review. No production preflight has run yet.

### B. Future execution — still NOT authorised

Only after successful backup AND explicit review/approval of the preflight:

```sh
REVIEWED_SHA256='REPLACE_WITH_REVIEWED_PREFLIGHT_MANIFEST_SHA256'
python /tmp/rcm_activation_review.py execute \
  --backup-success-confirmed \
  --backup-reference "$BACKUP_REF" \
  --backup-completed-at "$BACKUP_COMPLETED_AT" \
  --manifest "$MANIFEST" \
  --reviewed-manifest-sha256 "$REVIEWED_SHA256" \
  --execution-approval APPROVED_RENAME_HOME_3_AND_RCM_006_007_008
```

Do not run individual Flask/Alembic upgrade commands: they omit the external
transaction/rename/fingerprint guards and may load application startup. No
`upgrade heads`, historical migration replay or manual tracking reconciliation.

### C. Post-commit read-only verification

```sh
python /tmp/rcm_activation_review.py verify \
  --backup-success-confirmed \
  --backup-reference "$BACKUP_REF" \
  --backup-completed-at "$BACKUP_COMPLETED_AT" \
  --manifest "$MANIFEST" \
  --reviewed-manifest-sha256 "$REVIEWED_SHA256"
```

Expected printed facts: Home2/owner634/WBH NPC/100 and Home3/owner659/RCM Test
Home/100; original activation/payment references and registration-history names;
all original data fingerprints/FKs preserved except the projected Home3 name;
expected008 branch head with all unrelated heads intact; zero new subscriptions
and zero complimentary/monthly events. A verification mismatch after allowing
live activity may reflect real new user actions: stop, report and inspect; never
rerun the migration, reset a balance or erase the new history.

After verified activation, user661's Waiting Room and approved home flows can be
reviewed live. Existing-home plan enrolment and 50-token grants/deductions are NOT
part of the rename/migration command. PM/PT, automated testing and unrelated
HOLDs remain. Only local Python syntax/source-ancestry review was performed here.


## Backup and sequence confirmation received

The user now confirms backup completed successfully and Render Alembic current/
history confirms003 and004 applied, with006→007→008 required. This supersedes
the earlier backup-started-only status. Backup artifact/reference and actual
completion time remain operator inputs;06:22 must not be substituted as completion.

[Self-contained exact Render command](rcm_activation_render_command.sh) embeds
the reviewed helper, uses a fresh0600 temporary manifest, runs read-only preflight,
pauses for confirmation of that displayed scope, executes the single guarded
transaction and runs fresh read-only verification even if execution returns an
error. It needs no new deployment/helper installation and does not invoke any
blanket heads command. No command was executed by the agent.


## Execution failure: new review required

The user reports preflight passed but execution rolled back at
`STOP: Unexpected columns: user`. See the [schema/fingerprint correction](rcm_schema_fingerprint_correction.md).
The selected user data columns were incorrectly used as full schema metadata.
Preserve the failed-run manifest and its original SHA256 outside /tmp before
redeployment, then use the self-contained [read-only rollback check](rcm_rollback_readonly_command.sh).
Actual production rollback verification remains pending that output.

All activation commands above remain preparation only. The refreshed helper
requires a NEW format2 manifest for execution; old evidence is valid only for
read-only rollback comparison. Do not execute migrations or stamp tracking
until the rollback output and refreshed preflight have been reviewed.
