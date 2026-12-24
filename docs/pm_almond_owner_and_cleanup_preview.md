# Almond owner identity and MAR012 cleanup review

Scope: Property Management only, property_id=26 (Almond / historical Almond House).
ProTrade remains on HOLD. No migration, automated testing, deletion, financial
transfer, debtor merge or document regeneration is authorised by this document.

## Evidence status

Source review completed. Production records have **not** been accessed in this
session: the available DATABASE_URL was not an assigned PostgreSQL connection
matching the verified production protocol. No live personal ID, tenant/lease ID,
dependency count or backup is claimed verified. The production cause of the
company registration number remains pending the identity-verified report below.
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
   current saved ID and all older identity observations. Record the actual root
   cause; do not choose a conflicting/missing ID by inference.
3. Verify MAR012 and MAR014 tenant IDs, each bil_lease/draft ID, property/unit scope,
   statuses and related documents. MAR014 and its debtor code are to be retained.
4. Review every dependency, including genuine charges, payments, deposits,
   municipal accounts, meters/readings, reconciliations, allocations and audit trails.
   Any genuine or ambiguous data blocks deletion until an explicit preservation
   plan is reviewed. Never use the broad existing tenant delete route or cascade
   deletion to resolve this duplicate.
5. Review undeclared JSON/text references and historical/issued documents, preserve
   all genuine records and verify backups. No financial relocation is authorised.
6. Obtain approval for the **exact IDs and cleanup plan** before a separate execution
   step is prepared. Production deletion remains on HOLD. This task supplies no
   executable deletion SQL or cleanup execution route.

Live source/data verification and a production-backed preview remain pending until
the verified Render shell diagnostic runs and its output is reviewed.
