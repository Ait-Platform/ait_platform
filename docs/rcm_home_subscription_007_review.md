# RCM home plan — 30 December 2026

## Approved behaviour and scope

Free AIT registration defaults to the RCM Hub; explicit join/setup continuations
remain free. The three-action Hub and My Retirement Homes remain unchanged.
Setup captures country and globally normalised unique home name, creates explicit
Home Admin membership and a home wallet, then enrols that home atomically:

- First calendar month: no deduction.
- Complimentary credit:50 tokens exactly once per home.
- Subsequent calendar months:50 tokens per home, not per resident or individual.
- Additional Paystack purchases:optional, add to the selected home balance and
  never reset the grant, commencement date or monthly anniversary.

The active policy is `rcm-home-50-v1` in `subscriptions.PLAN`; legacy100/110 initial
purchase and20-minimum resident consumption settings no longer control this plan.
Admin displays the agreed fixed terms and historical saved policy read-only.
No old settings/history or paid-order snapshot is rewritten or silently seeded.
Explicit legacy calculation inputs retain their historical formula. Universal
personal-wallet registration bonuses are not substituted for a home allocation.

## Shared engine and idempotency

`app/program_subscriptions.py` retains the PM/PT adapters and calculations. Its
existing shared dispatcher/CLI additionally invokes the RCM home-wallet adapter,
which reuses billing dates/calendar anniversary helpers and per-programme status
recording. Existing `flask run-programme-subscriptions` includes RCM after its
schema is approved; `--programme retire` selects RCM alone. No command, scheduler
or automated test was run here. Existing PM/PT activation switches are unchanged.
Missing RCM schema yields `schema_not_ready` without billing or blocking other
programmes. Daily scheduling infrastructure is reused, not duplicated or changed.

Home subscription PK prevents repeated enrolment. Gift events have an additional
unique home-only key. Each monthly period is unique by home/kind/date. Subscription
and wallet locks plus transactions protect balances and the renewal cursor; an
immutable financial-event table protects audit history. A crash before commit
rolls back the whole home transaction. After commit, retry observes the new cursor.
Insufficient balance never settles a period or makes the wallet negative: paid
periods commit, the first unpaid period stays due for retry. No new access suspension
or grace-period policy is inferred. Dashboard reads never deduct tokens.
Calendar dates use the shared SAST billing day, including month-end clamping while
retaining the original anniversary. New setup receives its grant and first-month
start in the same commit as home/country/Admin/wallet. No upfront Paystack call.

## Existing homes and purchased funds

The schema migration performs NO existing-home enrolment, grant, deduction or
balance reset. Existing unique homes have an explicit owner-only Start Home Plan
action. It adds50 once, preserves purchased balances and starts the free month on
the confirmed start date; no old periods are retrospectively billed. Existing
same-name WBH NPC identities require review before plan enrolment; no merge or
assumed complimentary entitlement is applied to both. This preserves the existing
100 purchased tokens and all references pending a separate verified identity review.
Until enrolled, an existing home is explicitly shown as not started on the new plan;
no claim of complete production billing cutover is made.

Top-ups reuse existing verified Paystack metadata, durable references and original
receipt/credit records. The prepared schema removes only the order's single-column
home uniqueness so multiple purchases can reference the same home. Reference and
composite credit FKs remain. New purchases use distinct internal purchase keys;
old name keys/references/amounts stay intact. One in-flight purchase per selected
home is resumed rather than duplicated. Fulfilment rechecks signed amounts,
owner/home ID and paid status, locks the wallet, adds purchased tokens and preserves
its original activation reference. Paid-callback retries never credit twice.
No existing records, balances or policy were accessed/modified in this task.

## Required migration — PREPARED ONLY / execution HOLD

Prepared target `rcm_home_subscription_007` depends on the previously prepared
`rcm_free_access_006`, which depends on the already published commercial003.
Review both exact SQL artifacts:

- [006 free home/association setup](rcm_free_access_006.sql)
- [007 home ledger/subscriptions and subsequent purchases](rcm_home_subscription_007.sql)

Do not use upgrade-heads, rerun003, stamp or alter unrelated tracking heads.
Existing005/004/precision heads must be preserved; the target-only ancestry and
physical catalog must be verified first. Both revisions contain explicit approval
attribute guards (`rcm_free_access_approved`, `rcm_home_subscription_approved`).
No execution is authorised by this document or the code push.007 refuses partial
pre-existing subscription tables or unexpected wallet/order uniqueness shapes.
Its wallet change permits an earned complimentary balance before first purchase,
retaining the activation timestamp/reference pair and nonnegative balance guard.
Only future explicit setup/enrolment creates grant/period rows. A role-catalogue
entry may be provisioned by006; no existing user is granted authority by migration.

Before approval: verified Render database identity under AGENT.md, current heads,
exact catalog/FKs/indexes, recoverable backup, and before snapshots/fingerprints of
all home/member/payment/order/credit/wallet/settings/history tables. Preserve WBH
NPC's distinct IDs and purchased funds. The earlier006 review contains read-only
catalog/financial checks. Add the following read-only AFTER-migration checks:

```sql
BEGIN READ ONLY;
SELECT version_num FROM public.alembic_version ORDER BY version_num;
SELECT count(*) FROM public.retirement_home_subscription;
SELECT count(*) FROM public.retirement_home_token_event;
SELECT organisation_id,balance,activated_at,activation_reference
FROM public.retirement_home_wallet ORDER BY organisation_id;
SELECT conrelid::regclass,conname,pg_get_constraintdef(oid)
FROM pg_constraint WHERE conrelid IN
('public.retirement_home_wallet'::regclass,
 'public.retirement_registration_order'::regclass,
 'public.retirement_home_subscription'::regclass,
 'public.retirement_home_token_event'::regclass)
ORDER BY conrelid,conname;
ROLLBACK;
```

Before live user enrolment, both new tables must be empty and original financial
rows/fingerprints unchanged. After approved live setup:one gift per home, first due
one calendar month later; repeat saves do not grant again. After approved live
monthly verification:one debit per home/period, no negative balance, correct unpaid
cursor, no double deduction on rerun. Verify real Paystack additions and repeated
callbacks separately. These are pending live checks, not executed automated tests.

Validation performed here is Python/Jinja syntax and diff checks only. Neither
migration, financial CLI, create_app, database query nor automated test was run.
Database setup and live subscription availability remain blocked pending approval
and migration. PM/PT, Folder Management and unrelated HOLDs remain unchanged.
