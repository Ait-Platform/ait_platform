# RCM existing Global Pricing and Paystack integration

29 November 2026. Implementation is prepared; production migration and real
payment verification remain separate operational steps.

## Reused infrastructure

- Programme identity is `retire`, subject ID 46. No subject, country or price
  records are inserted or changed by this implementation.
- `app.payments.pricing.countries_from_ref_with_names` supplies country labels.
  RCM filters selection to active configured subject-46 country prices.
- `price_for_country(46, selected_country)` supplies the exact configured local
  amount, currency and payable ZAR-equivalent amount. RCM requires exactly one
  active matching country row before calling it, preventing its legacy fallback
  from silently selecting another country. RCM performs no PPP/FX calculation,
  price scaling, currency conversion, discount or tax adjustment.
- Settlement currency reuses `COUNTRY_PRICE_SETTLEMENT_CURRENCY` from the shared
  Paystack initializer. This names its pre-existing default/`zar_amount_cents`
  contract without changing other callers. RCM introduces no currency default or
  separate settlement rule and does not depend on a personal enrollment or an
  enrollment-price anchor to purchase a home package.
- The existing `templates/payments/pricing.html` supplies country selection,
  local/payable amount display and confirmation. Only its RCM context changes
  action URLs, adds CSRF tokens, identifies Paystack and displays the retained
  token-policy disclosure. Its original non-RCM actions/text remain unchanged.
- `create_paystack_transaction` still initializes checkout. Optional server-only
  reference, callback URL and RCM order context support durable home orders;
  existing callers retain the original defaults and payload behaviour.
- Existing signed-order verification, reference verification, production-domain
  checking, webhook HMAC and callback/webhook handling are reused. Only the
  verified `retire` subject dispatches to RCM fulfillment. Direct generic RCM
  checkout is redirected to registration to prevent personal-enrollment fallback.

## Journey and financial invariants

RCM Pricing (informational) -> shared AIT registration/automatic sign-in if
needed -> Register Retirement Home -> shared country/pricing page -> explicit
confirmation -> Paystack -> verified payment confirmation -> RCM Dashboard.

New RCM account creation retains existing shared password, CSRF and inactive-user
security. Automatic sign-in checks the persisted password and email, including a
get-or-create race, and clears stale session state. Existing accounts still use
shared Sign In; registration cannot replace their password. No personal welcome
wallet, programme enrollment or home authority is awarded during account signup.
Other programmes' registration branches are unchanged.

A pending order holds the authenticated founder ID, home name, unique payment
reference, initial token quantity, full Admin policy snapshot/version and locked
country-price snapshot/version. Same-founder normalized home-name duplicates
resume the same order; names do not grant access to another founder's home.
Different founders can register same-named homes with independent IDs/wallets.
No active home is created before verified payment.

The order is committed as `initializing` BEFORE the external initialization.
Repeated submissions cannot initialize a second payment reference. A successful
response stores its checkout URL for resumption. Uncertain initialization stays
tracked under the original reference; support review may be necessary if no
confirmation arrives. Never auto-retry with another reference or announce that a
charge was cancelled merely because the user left checkout.

Fulfillment rechecks the required order signature, reference, subject, email,
amount, currency, token quantity and order ID against the durable order. A shared
reference advisory lock plus order-row lock serializes delivery. Home creation,
founding Owner/Admin association, wallet activation, full purchased-token credit,
credit ledger, shared Paystack receipt and order completion commit atomically.
Any failure rolls everything back and permits later verification of the same
reference. Unique keys/composite foreign keys prevent duplicate or misassociated
credits. Browser returns and signed webhooks can complete the same order once;
webhooks do not require the founder's browser session.

Wallet ownership is the stable retirement organisation ID, never the payer's
personal wallet or the unrelated Core organisation model. Balances use exact
PostgreSQL NUMERIC; this task adds initial purchase credits only, not monthly
billing, resident-count inference, automatic deductions or Stage 4. No free trial,
registration deduction, synthetic activation or historical home backfill occurs.
The 20-token minimum and all other stored Admin parameters/history remain intact.
New orders read the configured initial quantity (currently 100), credited in full.

The public Join button queries paid orders with matching home wallet and credit
records and `accepts_members=true`; it appears automatically after the first
verified eligible activation. Legacy home existence alone never enables it.
Existing home authority, Waiting Room, relationships and roles remain unchanged.

## Required production migration and configuration

Prepared revision: `rcm_home_payment_002`, parent `rcm_policy_storage_001`.
It creates only:

- `retirement_registration_order`
- `retirement_home_wallet`
- `retirement_home_credit`

It requires the explicit Alembic configuration/context flag
`rcm_home_payment_approved=True`. Normal startup migration calls do not supply
that approval. No migration or price configuration has been executed in
production by this task. It is forward-only to protect financial records.

Verify all production heads/ancestry and exact prerequisites, the recorded
identity, effective-role DDL/DML/sequence permissions and a current recoverable
backup before authorising any production upgrade. Preserve unrelated heads and
use a single guarded transaction with lock/statement timeouts. The migration
checks the physical RCM foundation, shared payment-receipt columns and the absence
of an obsolete one-home-per-owner uniqueness restriction. Historical RCM sources
are not replayed or stamped; a foundation mismatch requires separate review.

Before opening checkout, verify subject 46's `retire` identity, founder role,
active configured global country prices, the shared settlement-currency contract,
saved validated RCM Admin policy, existing Paystack credentials/mode and callback/
webhook delivery. Reuse existing global Admin controls and credentials. Render
fulfillment requires live gateway transactions; local mocked test success is not
live-payment evidence. No RCM-specific credential or activation environment switch
is introduced.

Missing payment schema retains the commercial registration safety block. Missing
country, policy or Paystack configuration cannot create a charge/home
credit. Previewing pricing never starts checkout. Do not weaken these gates to
complete a deployment. Broader country architecture, Folder Management and Stage 4
remain on HOLD.

## Verification

`tests/retire/check_home_payments.py` uses loopback `ait_local_db` session-temporary
tables and real RCM controllers, global price-reader functions, signed Paystack
verification/initialization/webhook code, with gateway HTTP mocked. It covers the
browser journey, dynamic prices/quantities, separate home wallets, duplicate
submissions and replay, missing/changed prices, CSRF/isolation, cancellation,
timeouts and eventual verification, tampering, late-write rollback, migration
approval and transactional DDL. No real checkout or production migration occurs.
Shared ProTrade/BudgetCash payment regressions and existing RCM auth/pricing,
Waiting Room, Stage 2 and full-app authority/isolation smoke checks also pass.
Full-app tests suppress existing startup maintenance and roll back fixtures.
Real Render/Paystack delivery and settlement require a separately supervised live
test after the approved migration; they are not claimed as verified here.
