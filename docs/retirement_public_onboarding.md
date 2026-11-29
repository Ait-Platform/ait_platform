> Current token-pricing update: the existing `/retire/entry` home-list continuation also uses identity-only shared signup; it never starts a token purchase. Register/Join now present signup first. See `retirement_token_pricing_dependencies.md` for the blocked commercial registration status.

# RCM public pages and shared authentication - 29 November 2026

## Navigation and UI

The platform Welcome RCM card retains its visibility rules and stable identifier.
Explore links directly to `/retire/about`, independently of its stored legacy
about URL. Anonymous `/retire/` redirects to About instead of displaying another
Get Started page. Authenticated `/retire/` still goes to `/retire/entry`.
About retains its programme description and module list, uses darker slate text
at the existing sizes and links Get Started to the onboarding hub. Its Back link
returns to the platform Welcome page, avoiding a redirect back into About.
The hub is Retirement Home Registration with the existing green/blue colours,
Register a Retirement Home / Join a Registered Home controls and the authorised
Register/Join explanations. Existing protected destination routes are unchanged.

## Shared authentication findings and correction

Shared Sign In already validates passwords and honours a safe same-origin next
URL. Its Create one link preserves next. Shared signup previously did not recognise
RCM continuations and could infer Loss, enter subject pricing and lose the selected
RCM journey. Explicit RCM continuation handling now reuses the same signup form,
account-creation helper, password hashing, CSRF, login form and login service.

Only `/retire/register` and `/retire/other` qualify, as relative URLs or URLs on
the current origin. External, protocol-relative, backslash/control-character and
ambiguous paths are not accepted as RCM continuations. A validated RCM signup
creates only shared AIT identity and then redirects to shared Sign In with that
selected destination. It does not create programme enrolment, individual pricing,
wallet/token transactions, RCM homes, relationships or authority. The shared
account helper's existing token-award behaviour remains its unchanged default;
the RCM caller explicitly opts out. No Stage 4 or commercial lifecycle is added.

Existing-account or concurrent signup results never authenticate a user by
get-or-create alone. Sign In must verify the password, including for existing
accounts; duplicate signup preserves the original password and account record.

The previous email shown on Sign In could be application-prefilled by
`DEFAULT_LOGIN_EMAIL`; it was not necessarily browser autofill. For RCM-only
Sign In requests, the application now renders blank email/password fields.
Normal browser autocomplete remains available. Other programmes retain their
existing configured prefill. No credentials were read from a browser profile.

## Verification

After the UI/auth changes: Stage 1 8 passed; retained Stage 2 21 passed and 8
explicit legacy skips; Waiting Room 21 passed; Stage 3 25 passed; RCM public/auth
8 passed (including both new-account browser journeys); shared auth/Bridge
13 passed. Total: 96 passing tests, 8 legacy skips, plus the protected full-app
RCM smoke. Synthetic auth accounts use session-temporary PostgreSQL tables;
RCM fixtures/history are rolled back. No production records, migration entry
points or historical migration replay are involved. Live Windows/browser-profile
autofill and production deployment are not certified by these automated checks.

Foundation provenance and the source-only migration location are recorded in
`retirement_foundation_recovery.md`. No Stage 4, Folder Management or country
architecture work is included.
