# RCM token pricing: completed scope and blocked dependencies

## Completed

Public Who Pays/Pricing/Hub, signup-first Register/Join, My Retirement Homes,
updated registration fields with no declaration checkbox, exact token calculator
and Admin Hub token policy configuration. All existing home authority remains.
The public page states quantities only and creates no payment obligation.
New-home submission returns an explicit dependency error and creates nothing.

The calculator verifies each requested scenario, activation anniversaries,
compounded years 3-5 and longer exact fractional calculations. It accepts explicit
counts for tests only; no live resident count is sourced or invented. Pricing
versions retain prior parameters in the existing shared settings table. There
is no financial ledger or billing job in this release.

## Inspected global infrastructure

- `app/payments/pricing.py`, `quote.py`: shared subject/country pricing and parity
  quotes exist, but include country/settlement defaults, subject enrolment coupling
  and fallback monetary amounts. They are not a verified home token quote API.
- `app/payments/routes.py:wallet_topup`: resolves an individual `AitTokenWallet`,
  fixes bundle amounts, derives monetary values from enrolment and locks the
  wallet quote's settlement currency. RCM must not use this as a home purchase.
- `app/payments/paystack.py:create_paystack_transaction` and
  `paystack_security.py`: approved gateway and signed order checks are reusable.
  The `_topup` fulfilment credits an individual user's integer wallet. No signed
  home target or RCM activation fulfilment adapter is present.
- `app/models/core.py`: CoreOrganizationWallet/Ledger are integer balances linked
  to core_organization, not retirement_organisation. Reusing them directly would
  conflate independent domains and lose fractional quantities.
- `universal_token_tariff` is integer-only. Use existing shared settings for RCM
  policy rather than changing another programme's tariff schema or arrangements.

## Required before commercial execution

1. A global token quote contract which accepts token quantity, resolves PPP money
   using configured country/currency data, and fails closed without a valid quote.
   No RCM-local monetary fallback or exchange calculation.
2. A durable order bound to the RCM home, paying actor, quantity, signed quote,
   expected amount/currency and gateway reference. Verified payment must match it.
3. Home-owned fractional wallet/immutable ledger and activation schema, with
   transaction locks and unique gateway-reference credits. Initial quantity is
   credited fully once; there is no second registration-fee debit or free trial.
   Administrator changes must not move or reset the home balance/history.
4. Authoritative active-resident register integration and activation date. Until
   then no automated billing, including minimum-only bills based on unknown counts.
5. Immutable monthly snapshots of counts, exact rate, policy and activation date,
   plus unique home/billing-period deductions and insufficient-balance policy.
6. Verified, separately approved forward production schema deployment. No migration
   or production financial write was performed. No speculative wallet tables were
   added before the global contract/domain integration is resolved.

These dependencies are reported rather than bypassed. The user/currency assumptions
in existing global code are findings, not changes made to other programmes.
Broader country architecture, Stage 4 and Folder Management remain on HOLD.

## Verification result

103 tests passed: Stage 1 8; retained Stage 2 21; Waiting Room 21; Stage 3 25;
shared RCM public/auth 8; token math/Admin 7; shared auth/Bridge regressions 13.
Eight obsolete legacy workflows remain explicitly skipped. The protected actual
factory/existing-home smoke passed with unrelated startup writes suppressed and
all RCM fixtures rolled back. New commercial payments were not mocked as successful:
existing-home fixtures exercise the preserved founder service separately, while
public unpaid/forged registration is tested to create no home or credit.
No production DB, payment, token balance or deployment environment was modified.
