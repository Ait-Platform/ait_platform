# RCM Accounts 016 — prepared only

Direct parent: `rcm_representative_scope_015`. Target: `rcm_accounts_016` only.
No branch dependency, migration execution or tracking stamp is authorised.
The authoritative proposed SQL is the migration's `DDL` string. A fresh backup,
authenticated read-only preflight, reviewed transactional wrapper and separate
execution approval are required before activation under AGENT.md's AIT protocol.

## Additive schema

Seven new home-scoped tables:

- `retirement_account_month`: immutable month/currency snapshot, composite key.
- `retirement_account_charge`: immutable expected contributions, referencing the
  existing home/resident and saved month. Unknown amounts stay NULL. References
  and display names are retrieved, never recaptured as new residents.
- `retirement_account_entry`: actual receipts/payments, dates, allocation months,
  reference, category, amount, currency, actors/revisions and audited void state.
- `retirement_account_budget`: month-specific optional category budgets; updates
  advance revisions. Only rent commitments are carried into future months.
- `retirement_account_rent`: append-only effective-month commitment changes;
  zero explicitly stops commitments. It never creates an actual payment.
- `retirement_account_event`: immutable before/after audit and globally unique
  signed-form request keys for duplicate-submission protection.
- `retirement_account_output_email`: durable attempted/accepted/uncertain outcomes
  using the existing shared report email service.

Three functions and six triggers preserve month/charge/rent/event history, reject
physical transaction deletion, retain financial identity, advance revisions and
enforce saved-month currency. Existing tables and records are not rewritten,
deleted, backfilled or automatically charged. Three new serial sequences are
owned only by the new entry, rent and event tables. All FK actions are ordinary
NO ACTION; no cascading record deletion is introduced.

Guarded activation must compare full schema separately from selected-column row
fingerprints; preserve original PostgreSQL 18 NOT NULL/constraint OIDs and
enforcement metadata, functions, triggers, keys, incoming dependencies, sequences,
owners/ACLs and unrelated heads. Derive real key columns from the catalogue:
month/charge/budget have composite keys; not every table has an `id`. Use SELECT 1
for existence/CHECK expression compilation and EXPLAIN without ANALYZE. Verify
only reviewed new objects and empty new tables before commit; independently
verify after commit. Preserve all resident edits, compliance information, pending
requests, permissions, wallets, subscriptions and financial history.

## Operator rules

The administrator explicitly saves a month's expected contributions after seeing
the current Resident Register preview. Past months require review because no
historical contribution or status is invented. Saved snapshots are not silently
recalculated when residents are later edited. Missing contributions remain unknown;
statements with unknown charges do not claim a definitive balance. A payment
requires a saved payment month; contribution receipts also require a saved
resident/contribution month. Earlier inactive residents remain available for
payments and statements without new resident capture.

Income & Expenditure is a cash summary compared with known expected/budget
amounts. Receipts and expenses use actual payment dates; allocation months track
resident balances and rent arrears independently. Future scheduled payments are
not actual cash. Positive variance is favourable. Uncaptured categories/budgets
show a dash and totals are labelled known/recorded amounts; missing spending is
never estimated.

The administrator confirmed rent carries only as a budget/commitment. Actual
payment is captured separately; unpaid rent remains an obligation. Commitment
changes are append-only, effective from the selected month; previously saved
later budgets retain their values until explicitly amended. Only rent carries
forward. Other category budgets and payments are captured for their actual month.
Overpayments/credits are not automatically reallocated between months.

Add/Edit/Remove require authenticated home administration, CSRF, signed
home/user/month/currency/object/revision tokens, a locked owner context and a
durable unique audit request key. Corrections require reasons; Remove requires
confirmation and a reason, marks an entry void and preserves original/audit
records. Exact referenced duplicate payments are rejected while different
residents or allocation months remain separate. No receipt is proof of an
uncaptured payment, and no budget is treated as money received or paid.

## Application and Output

Accounts endpoints, register retrieval, PDF and email are administrator-only.
Staff finance duties and resident representative grants do not grant home-wide
Accounts access. Every query binds the authorised home; currencies come from
the existing country mechanism and remain fixed in saved monthly records. Mixed
historical currencies stop combined reporting rather than being converted.

Monthly and resident statements share the same financial read model, existing
AIT preview-digest tokens, PDF renderer, print styles, email composer and durable
duplicate-safe email callbacks. A4 landscape uses existing typography and table
styles. Email respects the existing 10 MB cap and reports transport acceptance,
not inbox delivery. No PM, ProTrade or folder-management engine is modified.

Until 016 is approved and applied, Accounts shows an activation notice and blocks
financial writes; it does not fabricate empty financial totals. No live browser,
PDF, printing or real email success is claimed by syntax-only verification.

## Joining HOLD

`joining_policy.JOINING_SUSPENDED` is the single policy flag. UI links are disabled,
direct legacy/current join routes and Waiting Room POSTs are blocked, and join
persistence services independently reject new submissions. Existing Waiting Room
requests remain viewable; old joining intent cannot force repeated capture.
Setup Home and administrator access remain available. No relationship, pending
request, enrolment, permission, wallet or subscription is removed. Waiting Room,
approvals and non-administrator dashboard development remain on HOLD.
