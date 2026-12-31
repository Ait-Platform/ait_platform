# Resident reference migration 012 — prepared, not executed

This is a review document, not a Render Shell command. Do not paste this Markdown
into a shell. Initial implementation used syntax checks only. The subsequently
authorised fresh backup and read-only production preflight are recorded below.
Only migration 012 was subsequently explicitly authorised, committed and independently verified as recorded below. No other migration, non-reference resident update, restore or automated test was performed. Do not rerun 012 or stamp revisions.

`rcm_resident_reference_012` directly follows `rcm_resident_optional_011`, with no
additional dependencies. Published migrations 010 and 011 remain unchanged.
Separate verified identity, backup, reference-change preview and execution
approval are required. The revision rejects execution unless the separately
reviewed caller supplies `rcm_resident_reference_approved=True`; ordinary startup
or deployment does not supply this flag. Never use `upgrade heads` or stamping.

The current reference is a stored generated column based only on ID. A name-based
generated expression would change the reference when First Names is corrected,
so 012 converts the same column to an ordinary stored value assigned on insertion.

| Object | Approved change |
| --- | --- |
| `retirement_resident.reference` | `DROP EXPRESSION`; retain varchar(32), NOT NULL, column identity, existing unique key and indexes |
| Existing resident references | One reference-only backfill using first-name prefix and the original internal ID |
| `rcm_resident_reference(text,bigint)` | New pure formatting function |
| `rcm_resident_assign_reference()` and trigger | Assign the reference before each new resident INSERT |
| `rcm_resident_permanent_identity()` | Retain ID/home/deletion protection and also reject later reference changes |

The prefix takes the first word in First Names, uses up to its first three letters
and uppercases it. Punctuation inside that word is ignored. A shorter name uses
its available letters; a name with no letters uses RES. The suffix is the original
internal resident ID, padded to at least three digits without truncation:

- Test Person, ID 1 → TES001
- Jean, ID 2 → JEA002
- Test, ID 1000 → TES1000

After assignment, correcting First Names never recalculates the reference. IDs,
home associations, identity fields, contributions, currencies, status, revisions,
capture receipts and email receipts remain unchanged. Sequence values are not
reset. No homes, AIT identities, wallets, payments or subscriptions are created,
merged or rewritten. Existing issued documents retain their original bytes.

The migration verifies the legacy generated column and existing values, rejects
unexpected resident triggers or partial 012 functions, rejects any foreign key
that uses the display reference rather than IDs, and does not use CASCADE or
disable identity protection. The original trigger remains active during the
reference-only backfill. It then strengthens reference permanence before commit.
Non-reference resident values and existing capture/email receipt fingerprints,
ownership and constraints are compared before and after. Any difference aborts
the transaction. No identity or other private row values are printed.

Before approving execution, the activation review must independently:

1. Take and verify a fresh complete backup including the current 011 schema and
   records, following the AIT-wide identity and local-backup procedure.
2. Read current heads and prove the pending plan is exactly 012, retaining all
   unrelated heads, parent 011 and the separately applied owner-cardinality head.
3. Save a private old-reference → proposed-reference preview keyed by resident
   ID and home ID; review any short/non-letter names and all affected records.
   Keep this mapping and the original full schema/data manifest outside Git.
4. Review the exact SQL constants in the migration, verify privileges and capture
   all other original table schemas/fingerprints, relationships and financial
   balances. Require separate, explicit 012-only execution approval.
5. Execute only after approval in one caller-owned transaction, including Alembic
   tracking. Verify the reference-only transformation, unchanged IDs and all
   remaining original fingerprints before commit and independently afterward.
   Do not insert probe residents or run automated tests.

Quick Entry requires the already approved optional-resident/capture-receipt schema
011 and does not require another table. It remains usable before 012 using the
current database-generated references. The register and Quick Entry clearly
indicate that the new reference format awaits approval; existing capture remains
available. After approved 012, Add Resident and Quick Entry automatically receive
the frozen name-based database references without another application change.

Multiple-home navigation reuses the existing country/setup/membership/wallet/
subscription flow and the already established owner-cardinality architecture.
No additional multi-home migration, account duplication, automatic home creation
or import from PM is included. Each new home keeps its own once-only 50-token
grant, free first month, subsequent 50-token subscription and separate balances.

## Standalone guarded procedure

The executable source is docs/rcm_resident_reference_012_render_command.sh and its
reviewed helper is scripts/rcm_resident_reference_review.py. The shell file contains
only shell/Python code. Its default is read-only preflight; it does not progress
automatically to execution. It accepts a private local-backup verification report,
the report SHA256, independently rehashed archive SHA256 and a private exclusive
manifest path. Execute is separately gated by explicit 012-only approval and the
reviewed manifest SHA256. Never infer execution approval from preflight success.

The helper verifies the assigned Render URL against the canonical identity table,
full runtime identity, reviewed source/deployment/helper hashes, 011 direct parent,
exact 012-only plan, no unexpected heads, required privileges, legacy references,
existing trigger/function definitions and original ID-based FKs. It computes the
private reference preview directly from the exact reviewed SQL expression using
SELECT only, checks every proposed reference for uniqueness and non-truncating
ID suffixes, and fingerprints the predicted reference-only result. It snapshots
all protected original schemas/data, resident non-reference values, incoming FKs
and the existing ID sequence state. Populated capture/email receipts are retained;
012 must not reuse 011's initial-empty-table assumption.

PostgreSQL 18 verification permits only reference.generated changing from s to
empty and its generation expression becoming NULL, plus the exact new INSERT
trigger and reviewed functions. The existing reference NOT NULL record, all
other contype n entries, keys, indexes, owner, existing trigger definition and all
other original schema/data remain exact. Do not globally filter NOT NULL records.
Function bodies/security/ownership are checked structurally without inserting
probe residents or running DDL experiments. Name edits do not reassign the stored
reference; direct reference/ID/home edits and deletion remain guarded.

Guarded execution repeats all source/plan/schema/data/reference/sequence
checks under bounded locks, invokes only 012 in one external transaction, verifies
the exact result before commit and requires independent read-only verification
afterward. The original manifest/helper remains evidence. Rollback mode compares
against its original before-state; it does not expect successful-final-state
heads after rollback. Any unexpected difference or uncertainty stops; no stamp,
repair, unrelated upgrade, automatic retry or automatic baseline acceptance.

## Read-only production preparation result ? 31 December 2026

Fresh local backup: ait_platform_db_20261231T132245501758Z.dump, completed
2026-12-31T13:26:19.218929+00:00, 15,661,005 bytes, SHA256
b9a9374231267faf02cf0965fa620fee72c4e1f4b55a1bd596bcc8b4e287c505.
Archive catalogue/readability/archived-head checks passed through pg_restore;
independent local archive/sidecar rehash passed. Status remains
VERIFIED_ARCHIVE_NOT_RESTORE_TESTED. PostgreSQL clients 18.1 match server major 18
(production 18.7). No database was restored.

Authenticated, host-key-pinned SSH verified the exact live 1d58c152 deployment
and reviewed migration SHA256
207b8534960cb4fc34d8816a404656c16abc54c5232d7eb1afa06f1dfab70130.
Fresh read-only preflight passed with runtime transaction_read_only=on. Backup
heads match live heads; the only planned transition is 011 to 012. All unrelated
heads are retained, including owner-cardinality; precision_005 remains unapplied.

Exactly two current resident references would change. The private preview
retains their original resident/home IDs and confirms no collisions. Both existing
capture receipts are included, with no empty-table assumption. All other original
protected data/schema, financial rows, incoming associations and ID sequence state
are captured for the explicit execution preservation checks.

Original 012 manifest SHA256:
3f32c1e9e189ecfe3a6aa26326be146a42ef7fb1dfa7e1ab26ceed411b776e9d.
The manifest, exact private reference mapping, helper, backup report, source/hash
receipt and read-only output are securely retained outside Git beneath the local
AIT-Database-Backups/rcm012-preflight-20261231T133210Z directory. Do not commit
those private files. Render's /tmp copy is not durable evidence; local originals
are retained. Do not deploy a changed helper/source and then reuse this manifest.

Execution was NOT APPROVED at that preflight stage. The user subsequently gave
explicit 012-only execution approval; completed execution is recorded below.
Source/deployment/data changes must never be accepted by replacing the original
manifest. Retain the historical guard and evidence; do not rerun this migration.

## Authorised production completion ? 31 December 2026

The user explicitly authorised 012 only using the reviewed local backup and
original preflight. Both were rehashed before the single recorded execution
attempt. Strictly host-key-pinned SSH targeted the original reviewed deployment;
remote guard/backup-report/manifest hashes matched before invocation. No new
baseline or changed reference preview was substituted.

Guarded execute completed at 2026-12-31T13:55:17.723320+00:00 with exit zero and
COMMITTED: 012 only. Identity, exact ancestry, sources, fingerprints, references,
Fks/functions/sequence and all other original data/schema were rechecked under
locks before executing the unchanged reviewed migration. Pre-commit preservation
verification passed and the one external transaction committed.

Independent REPEATABLE READ READ ONLY verification returned VERIFIED_012_ONLY at
2026-12-31T13:56:42.530513+00:00. Exactly the two reviewed references changed. A further
read-only SELECT confirmed the assigned values and original internal/home IDs
against the original private reference preview. The new INSERT trigger and
strengthened permanent-reference UPDATE/DELETE trigger attachments and exact
function bodies/security were verified. No failed-write/probe resident tests
were performed.

The reference column is stored, remains varchar(32) NOT NULL, and is assigned only
on insertion. All existing PostgreSQL 18 NOT NULL records, original constraints,
keys, indexes, owners and other schema metadata match the approved transformation.
Original resident values except reference, associations, capture/email history,
sequence state and all other recorded fingerprints match. The head is now 012,
011 remains an applied ancestor and every unrelated head is unchanged.

Original and new execution evidence is securely retained outside Git in
AIT-Database-Backups/rcm012-preflight-20261231T133210Z, including the original
manifest/helper, reference preview, verified backup report, explicit attempt,
stdout/stderr, independent post-verification, actual-reference SELECT result,
completion receipt and separate execution SHA256SUMS. Original evidence was not
overwritten. No public uploads, disk configuration or R2 integration changed.

This migration task is complete. Do not rerun, stamp, restore, resequence IDs or
execute another migration. Live browser capture/edit review is separate and has
not been performed here. All unrelated HOLDs and automated-testing HOLD remain.
