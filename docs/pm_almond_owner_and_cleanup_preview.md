# Almond owner identity and MAR012 cleanup review

Scope: Property Management only, property_id=26 (Almond / historical Almond House).
ProTrade remains on HOLD. The user conditionally authorised scoped MAR012
removal on 24 December 2026 after production identity verification, completed
backup and unambiguous dependency review. Retain MAR014. Verified genuine
financial associations may be preserved/reassociated with MAR014 without duplicate
charges; stop before deletion if any association is ambiguous. This preview tool
has no write/deletion mode. No migrations, automated testing or unrelated changes.

## Evidence status

Source review completed. Production records have **not** been accessed in this
session: the available DATABASE_URL was not an assigned PostgreSQL connection
matching the verified production protocol. No live personal ID, tenant/lease ID,
dependency count or backup is claimed verified. The user has confirmed the
owner ID correction working; do not reopen or alter those corrected owner details.
That is user-reported functional verification, not an independent database audit.
Do not infer that an owner or lease record is missing or replace it speculatively.

The existing owner list reads bil_owner_identity.identity_number directly; its
edit form used a generic ID / registration label. The representative save path
previously accepted nonblank browser name/ID values even when a registered owner
was selected. Almond now freshly reads owner details before editing, rejects stale
edits, checks persistence, distinguishes personal IDs from company/trust numbers,
and uses the current saved individual owner's name/ID for representative appointment.
Successful explicit appointment clears the ownership-change confirmation flag
against the current complete owner set; it does not change signed/finalised leases.
All three owner assignments and registered identities remain in place.

An existing lease edit could previously allocate a new tenant when changed identity
particulars no longer matched the master register and its original debtor had
external/financial links. Almond lease edits now preserve the original authorised
tenant ID and existing permanent code, reject collisions or missing linkage, and
do not create a new account as a fallback. Names/IDs in production must still be
verified before any manual correction. No identity or financial account is guessed.

MAR014 is the explicit preferred Almond/Marelise selection. The newest associated
owned MAR014 draft is preferred by Lease Data Capture/View Lease when no draft is
explicitly selected; the property tenant source shared by Ledger/SOA/METSOA puts
MAR014 first. Explicit historical MAR012 selections remain available. No alias
redirects, ownership changes, financial merges, archive flags or deletions are
performed. A genuine MAR012 charge is still a MAR012 charge until separately
reviewed; it is not silently presented as MAR014 activity.

## Produce the backed-up production preview

After this commit is deployed, use the **authenticated Render service shell**
from the deployed repository root, with its assigned DATABASE_URL. Do not copy a
connection string into chat, use an external SQL-editor login, change roles or
point this tool at another database. Follow the verified identity table in AGENT.md.
Replace APPROVED_FULL_COMMIT_SHA with this reviewed deployment's full Git SHA.
Choose a private directory outside the web/static roots that does not already exist:

```sh
python scripts/pm_almond_cleanup_preview.py --expected-commit APPROVED_FULL_COMMIT_SHA --output-dir /tmp/almond-cleanup-review-20261224
```

The tool is a diagnostic, not an automated test. It checks configured host/database/
login, actual driver host/port, current database/session user/effective role/active
role/schema/port and READ ONLY status **before reading application records**. It
uses one repeatable-read snapshot and rolls back; there is no deletion/repair mode
and it does not start the application or run migrations.

It verifies property identity/manager and the saved MAR012/MAR014 codes and names,
backs up the property's scoped rows, follows incoming foreign keys (including
composite keys), and captures declared property JSON/audit records. It records
owner identity observations from current identities, ownership snapshots and draft
lessor snapshots, plus candidate leases/drafts, dependencies and blockers. Linked
rows with a NULL legacy scope inherit the verified FK scope; rows explicitly
belonging to another property/manager are excluded and flagged. Shared-owner
records do not sweep other properties into the backup.

Files are created exclusively with restricted permissions, flushed/fsynced and
hashed: almond-scoped-backup.json, cleanup-preview.json and manifest.json. The
preview is written only after its backup is complete. Securely retain the files
and verify manifest hashes before any proposed cleanup. These files contain
personal IDs and financial information; do not commit them or publish their URLs.
This is a scoped database snapshot, not a full service backup. PDF/R2 document
bytes are neither fetched nor altered. Undeclared/JSON references still require
manual review; the tool does not certify deletion safety automatically.

## Required review before any deletion

1. Verify the production identity, property name/id and manager in the preview.
2. Verify all three registered owners, Sunjithlall Nanhoo's actual identity type,
   current saved ID and assignment IDs as preservation checks. The user confirmed
   the ID correction working; do not perform any further owner repair.
3. Verify MAR012 and MAR014 tenant IDs, each bil_lease/draft ID, property/unit scope,
   statuses and related documents. MAR014 and its debtor code are to be retained.
4. Review every dependency, including genuine charges, payments, deposits,
   municipal accounts, meters/readings, reconciliations, allocations and audit trails.
   Every genuine record must be preserved. Reassociate it with MAR014 only when
   its identity, property/unit, period, source reference and financial purpose are
   verified. Compare against existing MAR014 postings before moving anything;
   matching amounts/dates alone do not establish duplicate charges. Stop before
   deletion and report unresolved associations or duplicate-risk questions. Never
   use the broad tenant delete route or cascade deletion to resolve this duplicate.
5. Review undeclared JSON/text references and historical/issued documents, preserve
   all genuine records and verify backups. Only verified in-scope financial
   reassociations are authorised; never infer ownership from matching amounts.
6. The user's conditional authorisation is sufficient when every check is clear;
   no additional approval is required for an unambiguous scoped cleanup. Record
   exact IDs, backup hashes, preservation/mapping decisions, duplicate checks and
   before/after invariants. Stop and report ambiguity before deletion. The preview
   tool itself still performs no writes and supplies no guessed deletion SQL.
7. After cleanup, verify MAR014 is the only current Almond tenant retrieved by
   Lease Data Capture, View Lease, Ledger, SOA and METSOA. Preserve its debtor code,
   tenant/lease IDs, genuine financial/utility records and all three owners. Confirm
   the existing edit path preserves those IDs; do not create test production data.

Live source/data verification and a production-backed preview remain pending until
the verified Render shell diagnostic runs and its output is reviewed.


## Access check on the removal instruction

Direct connection configuration did not match the verified production PostgreSQL
service, and this was not an authenticated Render shell. Tool discovery found no
connected Render/database tool. The Render connector is not installed; browser/
desktop access also failed because its runtime is unavailable. No production
application query, backup, dependency inspection, reassociation or deletion ran.
No financial association has therefore been declared either clear or ambiguous.
The blocker is production access, not missing cleanup authorisation. Do not hide
MAR012 in the UI or redirect its finances to simulate a completed removal.
