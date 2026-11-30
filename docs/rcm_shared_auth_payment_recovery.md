# RCM shared authentication/payment recovery - 30 November 2026

## Direct comparison

| Stage | Established ProTrade path | RCM path and correction |
| --- | --- | --- |
| Initiation | Mechanic pricing/about -> shared `auth_bp.register`; existing users can use shared Sign In | Subject46 country review -> shared registration with canonical `/retire/register` continuation |
| Existing credentials submitted at registration | Generic registration validates the existing password and signs in without another form | Old RCM branch unconditionally redirected every existing email to Login; corrected to invoke the existing shared `login()` handler with the submitted credentials |
| New identity | `_ensure_or_create_user_from_session` and shared Flask-Login establish AIT identity | Same identity helper, with signup token awards disabled; authentication and role/session setup now run through shared Sign In instead of an RCM-specific scaffold |
| Payment initiation | ProTrade wallet -> `payment_bp.wallet_topup` -> `wallet_checkout` -> shared `paystack_start` -> `create_paystack_transaction` | Commercial home order -> same `create_paystack_transaction`, retaining subject46 stored price, owner/order reference and exact entitlement |
| Verification | Callback/webhook -> `process_verified_payment` -> `verified_transaction` -> `fulfill_order`, reference locking and duplicate receipt protection | Same gateway verification dispatches subject `retire` to `fulfill_home_payment`; only verified original durable terms can activate the home and credit its own wallet |

ProTrade has its existing free/trial registration entitlements and personal-wallet
top-ups; RCM is a paid home commercial account. Copying ProTrade's early entitlement
or personal-wallet credit would be incorrect. Reuse its shared identity/credentials
and gateway mechanisms while retaining the existing RCM ownership/fulfillment adapter.
No ProTrade payment, gateway, wallet, pricing or programme file was changed.

## Reproduced defect

The new existing-account regression failed against08ea24c8/4908aad1 behaviour:
correct credentials submitted to RCM registration returned
`/login?next=/retire/register` rather than the authorised continuation. RCM's
`if existing is None` branch attempted automatic authentication for new accounts
only; every existing identity took the unconditional Login fallback. Earlier
browser coverage tested an existing user choosing the Sign In link, not submitting
valid existing credentials in the registration form. That gap is now covered.
This is a confirmed source/reproduced cause of the reported detour; without a
production request trace it does not establish whether a particular user email
was newly created, already registered or failed credential/security checks.

## Focused correction

RCM registration persists a new shared identity only when needed and delegates
both cases to the actual shared Sign In handler. It does not trust a helper's
returned user ID as proof of authentication. Existing password/legacy-upgrade,
inactive-account, CSRF, Flask-Login and role/enrolment permission checks remain.
No existing password is replaced. The new/existing RCM lookup is case-insensitive;
non-RCM lookup/continuation behaviour is retained.

The Sign In handler validates credentials before rotating an RCM session, retains
only the validated public country/quote, and rebuilds authenticated identity and
permissions from the database. The strict RCM `next` allowlist is used for POST
continuations and retry forms, avoiding a generic dashboard detour. Incorrect
credentials remain on the shared Sign In form with the selected continuation.
The existing private/no-store login-response protection also covers shared-login
responses returned from RCM registration, including credential retry forms.
Minimal Render diagnostics identify created/existing handoff and successful
canonical continuation; never log credentials or the quote/session payload.

The existing signed-session snapshot retains subject46, country/currency, local
cents, stored ZAR cents, price ID/version and token entitlement. Home setup binds it
to an authenticated owned order; changed prices require explicit review. Gateway
signature, original amount/reference/entitlement checks and duplicate credit guards
are untouched. No operational membership is granted by commercial payment.

## Verification and limits

The formerly failing existing-registration regression now passes. Both new and
existing registration explicitly call the real shared Sign In handler in tests.
Headless browser coverage exercises new registration, existing registration with
valid credentials, and existing Sign In through home setup, retained country/quote,
mocked Paystack checkout and verified test fulfillment. Wrong passwords, inactive
accounts, concurrent identity lookup, duplicate accounts, session privilege erasure,
changed prices, historical credits and replay protection remain covered.

41 RCM/global payment/browser tests +12 shared auth/security tests +24 shared
ProTrade/BudgetCash payment regressions passed (77). No real gateway checkout,
production record/pricing change or migration was executed. Live confirmation is
still required. No new migration is needed for this correction; previously pending
schema approvals and unrelated HOLDs remain unchanged.
