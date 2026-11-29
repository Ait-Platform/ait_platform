# RCM commercial pricing and payment flow

> Production status - 29 November 2026: the user confirms owner004 then
> commercial003 committed in one transaction, with all preservation checks passed.
> Paystack live mode and credential presence are confirmed. **Do not rerun either
> migration or the old execution block.** Preparation commands below are historical;
> live payment/activation verification still requires separate authorisation.


29 November 2026. This is the commercial-only correction to the previous payment
integration. **Do not use the earlier `rcm_home_payment_002` execution/preflight
plan for a new commercial rollout.** That published revision remains unchanged.
No production migration or payment has been executed by this correction.

## Public country selection before registration

The informational `/retire/pricing` page retains its table, narrative, styling and
Admin-controlled values. Only Continue changes: it opens the existing AIT
`paystack_bp.checkout_review` page with subject ID 46 and subject `retire`.

Country selection is public. It does not require an AIT account, registered home,
payment tables, operational membership, staff/resident/family relationship,
Waiting Room state or operational role. Selecting a country reads the configured
Global Pricing Engine values and stores only the country in the signed browser
session. It creates no order, home, payment, credit or membership.

The shared `payments/pricing.html` template and existing country selection/lock/
cancel routes are reused. RCM dispatch is limited to subject 46; mismatched
subject identities are rejected. Other programmes retain their original handlers,
actions and payment arrangements. No alternative PPP/FX engine is introduced.

After country selection, Continue to Registration uses shared AIT authentication
and captures the retirement home's commercial identity. A newly created account
signs in only after persisted-password/email and active-account checks. Retain
only the chosen country across that session reset; re-read prices from the global
engine before checkout. Never retain account IDs, privileges or trusted monetary
amounts from a previous session. Existing accounts still use shared Sign In.

The home-registration entry also remains supported:

Register Retirement Home -> Select Country -> Subject 46 Country Price -> Local
Currency and ZAR Display -> Confirm -> Paystack -> Verified Payment -> RCM
Commercial Activation.

Entering from public Pricing simply permits country-price discovery first. No
payment can start until an authenticated purchasing administrator and intended
home commercial order have been securely identified and the price confirmed.

## Global pricing and payment reuse

Read active configured subject-46 rows through `price_for_country`. Require one
exact active country row; do not silently substitute the global helper's legacy
fallback country. Read country labels from the existing global country helper.
Use the exact configured local and payable amounts without scaling, tax/discount
adjustment or a per-token monetary assumption. Settlement currency reuses the
existing shared Paystack country-price contract; there is no RCM currency default.
Subject country prices and all token parameters/history remain unchanged.

The initial quantity is read from the saved validated Admin token policy,
currently 100 tokens, and credited in full. Preserve minimum monthly tokens 20,
year-one rate 1, year-two rate 1.5 and annual increase 5%. No automatic billing or
resident-count inference is implemented. Orders retain policy and price snapshots.

Use the existing Paystack initializer, signed-order verification, production
live-domain check, webhook HMAC, shared receipt and global reference lock. Render
checkout also requires the existing `paystack_mode_retire` setting to be live.
No new credentials, gateway or programme activation environment flag is added.

## Commercial ownership is separate from operational authority

`retirement_organisation` is reused solely as the stable home identity. The
commercial order binds the authenticated purchaser's user ID to that identity;
the paid order remains the authority for viewing the commercial account. A home
name or another user's operational owner/role does not confer commercial access.

Verified fulfillment atomically creates the home identity, activates its separate
home wallet, credits the full purchased quantity, writes the shared Paystack
receipt and marks the order paid. It does NOT create/update memberships, assign
Owner/Admin or staff roles, create relationships, process waiting users or grant
operational access. Existing operational gates still require their independently
established membership/role records; those gates have not been weakened.

The previous implementation incorrectly checked `retirement_role` and missing
`retirement_membership` columns and inserted an active owner membership during
payment fulfillment. Those source dependencies are removed from the commercial
path. The exact missing production columns remain unverified; no membership
schema correction or historical replay is performed. Existing operational founder
services/fixtures, records and permissions remain unchanged.

Payment confirmation opens an authenticated, purchaser-owned Commercial Account
view, not an operational dashboard. The commercial account list also retrieves
that purchaser's pending orders for safe resumption after interrupted sign-in.
Neither view queries operational membership, roles or Waiting Room tables.

A unique durable order/reference is committed before gateway initialization.
Duplicate submissions reuse it; ambiguous initialization never automatically
creates a new reference. Callbacks and signed webhooks recheck signature, subject,
reference, amount, currency, quantity, email and order ID against the locked
order. Unique keys and composite foreign keys preserve exact home/credit mapping.
Failures roll the complete financial activation back; no failed/cancelled/
unconfirmed payment activates a home or grants tokens. Preserve the reference for
verification/support review. Historical records and existing associations are
never revoked, rewritten or backfilled by this change.

The Join button continues to use verified paid-order/wallet/credit evidence. This
commercial correction does not implement or reconcile operational joining,
membership approval, staff permissions or unfinished modules.

## Targeted migration for separate approval

New target: `rcm_commercial_payment_003`.
Parent: `rcm_policy_storage_001`.
It is a sibling of published `rcm_home_payment_002`, not its descendant: applying
002 first would reintroduce the unnecessary operational prerequisite checks.

003 creates the same three commercial tables with the same financial constraints:

- `retirement_registration_order`
- `retirement_home_wallet`
- `retirement_home_credit`

It requires explicit `rcm_commercial_payment_approved=True`. It verifies only the
existing shared user/home identity and payment-receipt schema; it does not query
or migrate role/membership/Waiting Room tables. The home identity and authenticated
owner foreign keys, home isolation and duplicate protections remain essential.
An obsolete unique-owner restriction on home identities still requires explicit
review rather than silent deletion or a weakened guard.

Before executing anything, verify the production identity, all recorded heads,
exact target-only plan, physical identity/receipt compatibility, effective-role
permissions and current recoverable backup/PITR coverage. No blanket upgrade,
stamp or historical migration replay is permitted. 003 refuses existing/partial
payment tables so any earlier deployment/financial records can be investigated
and preserved. If 002 is already genuinely applied, inspect its ancestry/schema
before deciding whether a migration is needed at all; the application correction
can use its compatible commercial tables without modifying old records.

The payment safety gate remains until the commercial tables and required global
configuration exist. Public country selection remains available independently.
Production migration requires separate authorisation and transactional post-checks.

## Verification and limits

Focused tests use verified loopback PostgreSQL temporary tables, real RCM/shared
country controllers and Paystack verification code, with all gateway HTTP mocked.
They exercise anonymous country selection with all home/payment/member tables
absent; commercial activation with deliberately incomplete membership columns and
no operational role; authenticated country retention; the browser journey;
independent wallets; ownership isolation; duplicate replay; tampered payments;
failed/uncertain payment recovery; rollback and approval-gated migration DDL.
The old 002 prerequisite failure is reproduced locally without changing that file.
This is not evidence of the exact production membership schema or a live payment.
Broader country architecture, Folder Management and Stage 4 remain on HOLD.


## Readiness update - 29 November 2026

RCM payment development is authorised again. Subject 46 prices are retrieved by
`app.payments.country_prices.get_country_price`: one exact active country row,
matching currency and a valid version, without base/other-country fallbacks.
New ZAR charges must be at least R20 (2000 cents), the AIT minimum. Paystack's
published ZAR minimum is R1, verified against
https://paystack.com/docs/v2/api/supported-currencies on 29 November 2026.
The R20 rule validates new checkout; it never raises stored country prices or
revalidates historical payment evidence against today's minimum.

The country page retains local/ZAR prices and a visible light border, without
technical activation/token narratives. Authenticated commercial home registration
is still necessary to identify the purchaser's intended wallet; operational
membership, roles and Waiting Room processing are never prerequisites.

Production policy v4 remains 110 initial tokens, monthly minimum 20, with its
entire history preserved. Do not replace saved policy with defaults. Local tests
explicitly exercise 110-token credit and unchanged raw policy/history.

The required target remains `rcm_commercial_payment_003`, parent
`rcm_policy_storage_001`; no additional RCM schema is required by this correction.
It remains a separately approved alternative to published 002, never an upgrade
through 002. Production readiness is blocked until the guarded ancestry/schema,
identity, permissions and recoverable-backup checks pass and execution is
explicitly authorised. No migration or live checkout was performed here.


## Production owner-cardinality prerequisite - superseding target-only plan

The latest production preflight found obsolete owner uniqueness. Prepare and
approve `rcm_owner_cardinality_004` FIRST, then published commercial003 unchanged,
in one outer transaction. These are explicit sibling targets with policy001 as
parent; preserve both resulting RCM heads and every unrelated head. No002 or
Global Pricing migration is included. Use the new read-only
`scripts/rcm_commercial_preflight.py --expected-commit <approved-full-SHA>`.
See [owner-cardinality recovery](rcm_owner_cardinality_004.md) for exact catalog
identification, permissions, preservation checks and local verification. The
migration has not been executed; no prices, token values or memberships change.
