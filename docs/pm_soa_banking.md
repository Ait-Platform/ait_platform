# PM tenant SOA banking - 1 December 2026

Banking Details is available from the Tenant Ledger and uses the existing PM bank
register. Capture or edit the bank fields, link an existing portfolio account to a
property, then choose **Tenant SOA receiving account / Use for Tenant SOA**. Different
properties can select different accounts or reuse the same account.

## Existing infrastructure reused

- `bil_bank_detail`: account holder, bank, number, branch code and account type.
- `bil_property_payment_account`: many-to-many property/account links and portfolio
  provenance; existing rental/utilities flags are preserved.
- `bil_property.bank_detail_id`: the property's designated receiving account.
- Existing bank form validation, masked register, guarded editing and shared lock.
- `pm_bank_id_003`: existing forward repair of bank ID generation, inspected and
  tested on TEMP tables; no new migration, table, field or sequence was introduced.

New captures establish a property link without inferring a payment purpose or
selecting the statement's receiving account. Bank register reads and link-by-ID
requests are manager-scoped. Unlinked legacy/global rows have no verifiable manager
provenance and are hidden; they are not automatically reassigned. Accounts shared
with another manager's portfolio retain the existing edit prohibition. No account
is selected by bank name, global default or first-match fallback.

## Statement and distribution

The tenant statement projects the designated property's bank into a six-row table.
Payment Reference is the persisted `bil_tenant.customer_code`, preserving it after
name edits. When the prepared debtor lifecycle schema is absent, the statement
shows that the permanent reference is pending rather than inventing a payment code.
This work does not apply that migration.

Preview, browser Print, Download PDF and Email use the same statement template and
banking partial. PDF uses the shared renderer; Email uses the standard AIT mailer,
editable recipient/subject/message, Cancel and explicit Send. Existing PM signed
preview verification covers property, tenant, reporting dates, banking, branding and
ledger projection. A changed bank or statement requires a fresh preview before
PDF/email. Email reuses durable PM Output audit receipts and duplicate-send locks;
uncertain transport outcomes retain the claim and are not automatically resent.
Existing audit infrastructure must be available to send; failures do not fall back
to unprotected SMTP. Export access rechecks current property and tenant ownership.

This adds output for newly requested statements only. No historical PDF viewer,
file, stored issued document or lease banking snapshot is regenerated or rewritten.
There are no changes to ledger arithmetic, METSOA, tariffs, token charging or
Folder Management. No production connection, migration or record change was made.

## Verification

Final focused run: **76 passed, 3 skipped** (79 total).

Focused local tests cover bank capture/reuse/designation, distinct property banks,
manager isolation, shared-account edit refusal, CSRF, stale previews, missing code
schema, duplicate/uncertain email outcomes, standard mailer routing, and preservation
of lease snapshots/ledger rows. A real PDF was rendered and visually inspected.
Headless browser checks cover print visibility, email Cancel and double submission.
Existing PM statement/ledger/branding/lifecycle/METSOA transfer and shared Output
regressions are included. Three older bank integration tests require an absent
external `pm-owner-stage2` worktree and remain skipped; the new self-contained TEMP
suite covers bank creation, selection, editing and the existing ID repair directly.
The shared Output fixture needed a test-only duplicate endpoint registration guard.

These are local automated results, not production, native Windows printing or real
SMTP delivery verification. Production banking schema readiness and the read-only
preflight still need confirmation on the deployed service. RCM and unrelated
functionality remain on HOLD.

The read-only debtor migration preflight is documented in
[pm_debtor_lifecycle_preflight.md](pm_debtor_lifecycle_preflight.md). Run it with the
exact final deployed commit SHA; it does not execute the migration.
