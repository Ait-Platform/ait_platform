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
