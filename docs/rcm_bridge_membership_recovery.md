# RCM Bridge, home context and free joining recovery

## Verified production reference

The user confirms WBH NPC completed a real R100 payment, commercial activation
and a 100-token home wallet. This is user-supplied production verification,
not a production query or another payment by Codex. Its records remain untouched.
No payment initialization, verification, credit or pricing calculation is changed.

## Confirmed implementation gaps

- Bridge built ordinary programme tiles from personal enrolments only. RCM's
  verified home-owned account did not establish such an enrolment, intentionally.
- RCM entry queried operational memberships only. Commercial revision003 deliberately
  creates no operational membership. A paid founder could be routed back to onboarding.
- Payment confirmation used a padded inline anchor after its paragraph. It had no
  Bridge continuation; the commercial-account page had no home/dashboard continuation.
- Shared registration recognised RCM identity-only handling through a short list of
  canonical next paths. Generic RCM links without that continuation, or with a legacy
  generic dashboard destination, could enter ordinary paid enrolment. Dashboard Info
  and Modes also lacked an RCM-specific routing exception. The exact live guardian URL
  was not captured; these are verified code paths, not an assumed production trace.
- About exposed Tokens but no link to the public Register/Join fork. Get Started now
  opens the existing hub, leaving Tokens and its destination unchanged.
- The existing Waiting Room held limited discovery identity and a home-name clue,
  not durable selected-home/relationship request intent. It must not be overloaded as
  a second permanent membership or use legacy role fields for an unapproved request.

## Implementation

Bridge checks authenticated RCM context in addition to legacy personal enrolment:
verified owned homes or existing RCM membership/Waiting Room identity. RCM bypasses
personal paid enrolment gates; other programme tile/payment behaviour is unchanged.
Admin Bridge retains its existing controls and offers RCM when the admin has RCM
context; it grants no home authority from global Admin status alone.

Home entry merges owned activated homes and existing authorised associations, removes
duplicate homes and opens one destination directly or shows an alphabetical selector.
Every home request rechecks the authenticated identity and home-specific authority.
Commercial administrator proof requires matching organisation/order owner, paid order,
wallet activation reference and original credit terms. Existing pending/denied/disabled
owner membership restrictions are not bypassed. A paid founder can reach the existing
home dashboard, wallet/account and permitted association administration without
creating an operational membership, Staff relationship or role. Existing Staff gates
remain independent. Legacy authorised reads do not require the nullable-status write
cutover; new association-only writes do. No operational modules were developed.

Payment confirmation has a separate spaced action row with View Commercial Account
and Continue to AIT Bridge. Commercial Account links to the selected home and Bridge.
The existing dashboard exposes its own wallet balance/account. Confirmation refresh
uses the unchanged verified-payment/idempotency implementation, not another credit.

Free journey: About/Get Started -> Join a Registered Home -> shared AIT registration
or Sign In -> selected eligible home -> requested relationship -> Waiting Room ->
explicit home-administrator approval. Generic RCM identity registration defaults to
this free path. Only explicit new-home registration continues the paid home purchase
journey. Existing Global Pricing, ProTrade, token rules and monetary snapshots remain
unchanged. No new individual registration, Staff, Resident or Guardian fee is created.
Additional purchases remain paid; no free top-up/credit path is introduced.

Relationship choices reuse existing Staff/Resident/Family Representative kinds;
Guardian maps to Family Representative. The signed session stores only identity-scoped
public request intent until consent/Waiting Room submission. Save rechecks eligibility
and ownership and atomically saves/reuses Waiting Room identity plus request intent.
Duplicate submissions preserve the original request. Directed requests are discoverable
only by selected homes while consent exists. Legacy unscoped discovery is retained.
Approval reuses existing canonical membership facts and immutable review history;
requested relationships and Staff roles require separate explicit existing authority
workflow actions. Approval alone, including family relationship approval, grants no
confidential resident-data access. Private RCM/registration responses are not cached.

## Outstanding production schema dependencies (separate approval)

1. Payment navigation and the paid-owner dashboard use the already applied
   rcm_commercial_payment_003 and owner cardinality004. Do not rerun them or002.
2. Free Waiting Room/approval needs the established Stage2 physical schema:
   retirement_role, full retirement_membership, retirement_waiting_user and
   retirement_association_review, including unique person/home and waiting-user
   identities, nullable legacy status and the paired association approval fields.
   Live payment success does NOT establish that this foundation is installed.
3. Prepared rcm_join_requests_005 follows commercial003 and creates ONLY
   retirement_join_request with waiting-user/home/relationship uniqueness, valid-kind
   check, FKs, timestamp and home lookup index. It makes no existing-row changes,
   membership/role backfill or financial updates. It stops if the association
   foundation is incomplete, including required uniqueness/nullability. It does
   not replay historical migration sources or reconcile broader membership schema.
4. Relationship/role administration needs the existing Stage3 relationship,
   assignment and authority-event schema/integrity controls. No Stage4 work is enabled.

Production Stage2/3 physical readiness still needs its own guarded read-only check;
missing fields must be reported for separate approved reconciliation, not guessed,
stamped or fabricated. Missing foundation/request schema blocks joining with an
explicit free-joining/setup message, never a Paystack redirect. Commercial navigation
and wallets remain usable independently. No production migration was executed.
Folder Management, broader country architecture and Stage4 remain on HOLD.


## Verification

Passed:16 new isolated RCM integration/browser tests;54 existing RCM payment/auth
regressions;24 shared ProTrade/BudgetCash tests; Stage2 Waiting Room21 and Stage3
relationship25 tests. Some legacy authority suites include shared scenario coverage;
these counts describe their executed suites, not a distinct production audit.
Browser checks include mobile-width confirmation layout and complete free guardian
registration/selection/Waiting Room without any Paystack navigation. Tests exercise
separate explicit family relationship grant after association approval, continued
private-data denial, multiple homes, restriction/ownership guards, missing schema,
legacy read compatibility and request-table migration rollback. Data snapshots prove
no unintended receipt/wallet/price/policy changes and no repeat credit on refresh.
No real payment, production migration or production record change was performed.
