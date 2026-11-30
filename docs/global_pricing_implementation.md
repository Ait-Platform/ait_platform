> **Current authority: definitive local-base/FX standard, 30 November 2026.**
> This supersedes the World Bank PPP proposal and conflicting older entries below.
> Production country prices remain unchanged. Owner004/commercial003 are already
> applied; never rerun them. See the current implementation entry at the end.

# Global Pricing Engine - implementation and rollout record

Updated 30 November 2026. This permanent global module is partially implemented.
Local development is authorised. The RCM migration pair below is confirmed
completed in production; further production changes, publication and real payments
still require explicit approval. Folder Management, unrelated country architecture and Stage 4
remain on HOLD. This record follows the historical
[Phase 1 audit](global_pricing_phase1_audit_2026-11-29.md), not a claim that every
programme is already deployed on the new standard.

## RCM immediate priority

Implemented and locally verified: Pricing Continue opens the existing country
selection route for subject 46; exact current `subject_country_price` amounts,
visible light selector border and simplified customer text; authenticated home
commercial identity; durable signed order; original amount/currency verification;
atomic home activation, receipt and full configured wallet credit; idempotency,
rollback and independent home wallets without operational membership or roles.

Production facts remain: 194 country rows, ZA R150, policy v4 initial tokens 110
and minimum monthly 20. Neither these rows nor policy/history were changed.
Commercial registration remains blocked if required schema is absent.

**Completed in production (user-confirmed, 29 November 2026):**
`rcm_owner_cardinality_004` followed by `rcm_commercial_payment_003`, committed
within one transaction. All post-migration preservation checks passed, including
existing homes/owner foreign key, payment receipts, country prices, policy/history
and unrelated migration heads. The exact legacy constraint removed was
`retirement_organisation_owner_user_id_key`. Both revisions remain sibling heads
with parent `rcm_policy_storage_001`.

**Do not rerun either migration, stamp revisions or reuse the old execution block.**
The schema prerequisite is resolved. Migration002 and Global Pricing migrations
were excluded; separate Global Pricing schema requirements remain pending.
[Focused recovery](rcm_owner_cardinality_004.md) and
[RCM integration](rcm_payment_integration.md) retain preparation history.

**Paystack configuration confirmed:** live mode and credential presence. The old
missing/invalid report came from exact-case diagnostic key matching. Both
application readers match `paystack_mode_retire` case-insensitively; the corrected
read-only diagnostic now matches that behaviour, normalises value case without
stripping whitespace, and flags duplicate case variants. No setting or credential
was changed. Mode/credential confirmation is not proof of a settled payment.

**Remaining RCM verification:** separately authorised supervised commercial
registration, live settlement, 110-token home-wallet credit, duplicate callback
protection and cross-home isolation. No real payment has been reported as tested.

## Monetary contract and completed shared changes

`app/payments/country_prices.py` is the reusable current monetary service. It
requires one exact active subject/product/country row, valid version and matching
currency. It never silently substitutes ZA, `auth_pricing`, another currency or a
fixed fee after a failed quote. Existing historical receipts/renewal agreements
retain original monetary snapshots; these are not replaced with current prices.

The Admin writer uses exact decimal input, no local150 or ZAR30 clamp, explicit
transaction-minimum validation, advisory locks and new rows/versions for actual
changes. No-op Save preserves local cents AND stored ZAR cents, including fractional
prices. Old versions are marked inactive, not deleted. Production legacy unique
constraints may prevent versioned insertion; a truthful rollback/error is shown,
and constraint reconciliation requires separate reviewed migration approval.

The old secondary Admin writer redirects into the same guarded Global Pricing
Engine. The destructive seed-country-prices CLI is retired. Generic country tuples,
base-reader import aliases, quote building/session storage, current-price API and
enrolment quote selection use the central reader. Generic registration stores the
actual country/currency/price ID/version/local/ZAR snapshot; new payments cannot
fall back to a hardcoded testing price or unrelated programme session quote.
The existing explicit 10% discount remains, applied consistently to local/ZAR.
Free/trial and operational entitlement rules remain separate.

**Minimum:** AIT requires R20 for new ZAR transactions. Paystack documents R1:
[Paystack supported currencies](https://paystack.com/docs/v2/api/supported-currencies),
verified 29 November 2026. No checkout is silently rounded up. The new rule never
rewrites/rejects historical payment evidence on the basis of today's minimum.
Unit meter prices may be below R20; the complete gateway transaction must meet
R20. Legacy non-ZAR settlement retains documented provider minima; a separate
approved ZAR-equivalence policy is still needed before claiming a universal
cross-currency R20-equivalent floor. RCM country checkout settles in ZAR.

## Programme-by-programme review

Staged adapters are dormant until the explicit product schema AND Admin-published
active product prices exist. Before adoption, established legacy fee paths remain
in service, not silently replaced by an enrolment fee. After a product is enabled,
a missing or ambiguous country price stops clearly; it does not revert to legacy
money. No product-price records were inserted or published in this work.

| Programme | Completed / reviewed | Outstanding |
| --- | --- | --- |
| RCM | Exact subject46 quote, full commercial activation/home-wallet workflow, 110-token/version preservation | Migrations and live mode/credential presence confirmed; supervised registration/settlement, credit and isolation verification remain |
| HOME | Generic quote/enrolment readers corrected; historical renewal price protected | Production country/flag inventory and supervised checkout regression |
| Reading | Shared quote/current-price path corrected; entitlement unchanged | Production matrix and checkout parity verification |
| Loss | Shared quote corrected, explicit discount preserved | Live country/discount parity verification |
| ProTrade / Mechanic | Shared money readers corrected; wallet product adapter; payment verification regressions | Publish reviewed `wallet_topup` prices only after schema approval; client material/labour/catalogue and token tariffs remain independent |
| BudgetCash | Shared readers and wallet adapter; existing 50-token bundle retained | Explicit wallet product publication and live regression, not automatic fee conversion |
| Debtors | Shared money/wallet adapter | Product publication; preserve debtor balances and statement financial amounts |
| Practice CRM | Shared country reader, wallet and post-trial registration adapters; trial and enquiry token rules intact | Approve product configuration and verify registration aliases/fulfillment |
| HDS | Staged subscription adapter for current display/trial monetary snapshot; existing SA scope retained | Publish reviewed subscription prices; legacy settings remain until adoption |
| Advanced Maths | Separate staged registration/subtopic monetary readers | Existing payflow still posts to development free-enrolment action labelled Submit Payment; real paid fulfillment and entitlement policy must be reconciled before declaring compliance; do not activate paid product prematurely |
| SMS | Staged registration price and full country/local/ZAR snapshot adapter | Publish product prices and verify new enrolment/renewal parity |
| PM municipal platform | Separate staged base/extra-meter money; included-meter/operational rules retained | Base/extra products must be reviewed together; monetary/derived-token coupling and display parity require review before rollout; no customer utility tariff changes |
| Cultural Fire | Shared country reader, generic wallet adapter and wallet display adapter | Sponsorship package/beneficiary flow remains separate and needs targeted standardisation; donation/beneficiary financial records must not become enrolment prices |
| SACE | Access/provisioning retained; shared money interfaces available if used | Confirm actual commercial flags; never add a payment requirement to free regulatory access |
| SPV, HealthCore, UIP and other catalogue subjects | Shared readers reviewed; no specialised country-price rewrite or entitlement changes | Full production active-subject inventory remains required; organisation/seat/financial flows need individual validation, not assumed equivalent to enrolment |
| Global Franchise | Registration/earnings untouched; historical educational seat calculator identified separately | Review legacy educational licence dependencies before retiring its hardcoded calculator; no broad Franchise change in this task |

No universal completion claim is made while these items remain. Keep source
inventory and verification separate from live production certification.

## Quarterly calculation, history and Admin approval

Implemented modules:

- `quarterly_prices.py`: pure calculation from an explicit dated policy with
  source, product base ZAR prices, relative PPP multipliers and country FX sources.
  No factor or market is hardcoded. Drafts snapshot policy and current-price hash.
- `/payments/pricing/review`: shared Admin authentication, CSRF, policy version
  history, draft table and explicit PUBLISH confirmation. Numeric columns align
  right. Draft generation never changes current country prices.
- Publication checks the latest policy and locks affected subjects. Any drift in
  the baseline country-price records stops publication. Successful publication
  versions prices and records approving Admin/time transactionally. A failed
  action rolls back the complete publication. Old drafts and price versions remain.
- `scripts/global_pricing_quarterly.py`: startup-free, draft-only scheduler entry;
  independently checks recorded production connection identity when explicitly
  authorised. No gateway request, wallet credit or live publication.

**Required schema target:** `global_pricing_review_001`, an independent global
branch. It adds `subject_country_price.product_code` with legacy default
`programme`, plus versioned `global_pricing_policy` and draft/approval records in
`global_pricing_review`. It changes no existing monetary/token amounts and drops
no old tables/constraints. It requires explicit `global_pricing_review_approved`.
It is prepared, not applied. Existing partial schema or old subject-country unique
constraints must be reviewed, never stamped/deleted around.

Proposed scheduler, **not installed or executed**: first day of January, April,
July and October at 02:00 UTC (`0 2 1 1,4,7,10 *`), using the Render-assigned URL:

```
python scripts/global_pricing_quarterly.py --allow-production-drafts
```

This command is for a separately approved job deployment, not an instruction to
execute now. It can run only after schema approval and an Admin-approved PPP/FX
policy exists. The current country-price/FX tables alone do not supply a verified
purchasing-power dataset. Policy V1.0 now identifies World Bank private-consumption PPP and ECB rates;
Admin ratification, missing-data decisions and deployment/refresh remain outstanding.
Do not invent factors or call the old nominal-local rule PPP. Admin must separately approve live publication. No production job is active.

## Verification and blockers

Focused tests cover actual local PostgreSQL temporary tables, the RCM browser
journey with mocked Paystack, 110-token history preservation, exact-country and
product isolation, decimal/no-op/versioned saves, R20 rejection, original payment
validation and duplicate credit/rollback. Quarterly tests cover draft-only/idempotent
calculation, explicit publication, preserved old prices, stale rejection and
recalculation without deleting old drafts; Admin/CSRF/publication guards are tested.

Full-app RCM smoke suppresses startup writes and rolls back test fixtures. Broader
payment/auth/policy/wallet tests are recorded in AGENT.md after completion.
A stale isolated Budget Bridge fixture lacked the existing Franchise endpoint;
only its endpoint stub was updated, without modifying Bridge/Franchise behaviour.

Outstanding: separately authorised RCM live-payment verification; complete
programme data inventory and remaining product-schema approvals; explicitly
approved product prices; verified PPP/FX input policy/source; and approved
scheduler deployment. The RCM owner004/commercial003 migrations are completed,
not outstanding. Their preservation checks passed. This documentation/diagnostic
update performs no production changes or payment. All other HOLDs remain.


## Global Pricing Policy V1.0 and RCM R110 review - 30 November 2026

The user specifies World Bank `PA.NUS.PRVT.PP` private-consumption PPP and ECB
exchange references, latest published observations, with actual observation dates,
source/retrieval metadata and policy version recorded. Policy V1.0 is proposed
subject to Admin approval, not published configuration. Use the South African
reference times the country/ZA PPP ratio, then ECB cross conversion to ZAR and
the R20 floor. Missing data is flagged, never invented.

The new reusable source adapter feeds the existing calculator. The R110 intended
ZA monetary reference is an offline draft; current price rows and historical
snapshots remain unchanged. Initial tokens110, monthly minimum20 and token-policy
v4/history remain separate. No value is hardcoded into checkout.

[Admin review artifacts](pricing/rcm_2026-11-30/README.md): 194-country local scope,
60 calculated and 134 missing-data rows; five calculated rows have differing latest
PPP years. Retained ECB date27Nov2026 and WB update11Nov2026, retrieved30Nov2026.
Draft ZA R110.00; UK GBP9.97/ZAR226.79; India INR281.95/ZAR52.56. Review the full
CSV/JSON, production scope, currency presentation and missing-data decisions before
approval/publication. The artifact is explicitly not publication-ready.

Shared country-page styling is corrected without changing the payment endpoints.
Source snapshots/checksums and a database-free reproduction script are retained.
No completed migration was rerun, no Global Pricing migration was applied, no
price was published and no payment was initiated. Outstanding: Admin ratification,
coverage/currency reconciliation, approved publishing infrastructure and supervised
live payment verification. All unrelated HOLDs remain unchanged.


## Implementation update - definitive local-base policy, 30 November 2026

The [definitive standard](../AGENT.md#definitive-ait-global-pricing-standard---30-november-2026)
supersedes World Bank PPP V1.0 and conflicting earlier implementation notes.
Historical source files and unpublished proposals are retained, clearly marked
superseded, and rejected by the active calculator/publisher.

| Area | Completed locally | Remaining production work |
| --- | --- | --- |
| Monetary source | `subject_country_price` reader and in-place writer with version counter; one local base; dated FX; exact R20 settlement floor/reverse local amount | Admin review and explicit price publication; no live rows changed |
| RCM Admin Save | Confirmed `registration` product guard was the failure; map subject46 registration to existing `programme` rows; hide unavailable product slots | Deploy and verify Save manually; no product migration needed for this correction |
| Admin input history | Versioned `global_price_base:<subject>:<product>` settings record calculation inputs, never checkout fallbacks | Inputs are created only on explicit Admin Save |
| RCM consumption | Two controls: resident monthly rate and home minimum; legacy v4 projected read-only; full previous snapshot appended on Save | Explicit Admin Save creates the simplified version; retain minimum20 and complete v4 history |
| RCM purchase credit | Derive new tokens one-to-one from final local amount; signed historical integer terms preserved; fractional metadata supported | Approve `rcm_token_precision_005` before fractional new checkout; supervised live verification |
| Quarterly review | Local-base/FX contract; draft-only recalculation; stale/obsolete-policy rejection; approval history retained | Separately approve `global_pricing_review_001`, policy/FX refresh and scheduler deployment |
| Admin styling | Shared scoped stylesheet, varied light tiles, visible borders, darker text, consistent controls and focus; responsive browser checks | Live visual confirmation across Admin screens |
| Other programme wallets | Existing payment/entitlement behaviour retained; shared regressions pass | Individual compliance review, especially integer personal-wallet ledgers and old ZAR-to-token fallback; audited promotional bonus controls |

### R110 calculation verification (unpublished)

[Replacement JSON review](pricing/rcm_2026-11-30/rcm_local_base_review.json) uses
retained ECB27Nov2026 observations retrieved30Nov2026, with source hashes/dates.
No World Bank factors. Existing local scope194:62 calculated,132 missing-FX flags.
Production country coverage/current-price baseline must be reconciled before
publication. Missing FX remains flagged; no guessed conversion is used.

| Country | Final local price | Stored ZAR proposal | Standard tokens |
| --- | ---: | ---: | ---: |
| South Africa | ZAR110.00 | 110.00 | 110 |
| United Kingdom | GBP110.00 | 2,502.20 | 110 |
| India | INR110.00 | 20.50 | 110 |
| Japan | JPY184.06 | 20.00 | 184.06 |

Reproduce offline with `scripts/prepare_local_base_price_review.py`, sources in
`docs/pricing/rcm_2026-11-30/sources`, subject46, `--base-local 110` and
`--retrieval-date 2026-11-30`; choose a new output filename (overwrites refused).
This is preparation, not live publication. R20 is AIT's floor; Paystack's official
[supported currencies](https://paystack.com/docs/v2/api/supported-currencies)
list R1.00 for ZAR (checked30Nov2026).

### Migration decisions

- `rcm_owner_cardinality_004` and `rcm_commercial_payment_003` remain completed in
  production. Never rerun them or superseded002.
- New [precision005](rcm_token_precision_005.md) merges only003/004. It converts
  order/credit integer token columns to numeric(20,2), preserving values, checks,
  uniqueness and the exact validated composite credit FK. No price/wallet mutation.
  Source graph inspection confirms only005 is needed from the two applied heads.
  Fractional quotes require both numeric columns; fail closed before checkout if
  either is unavailable. Preserve existing initialized and paid signed terms.
- Pending `global_pricing_review_001` is still needed for its distinct product
  and quarterly approval/history tables, not for RCM's existing programme-price
  editor. No hardcoded PPP requirement exists in that schema. Preflight must
  inspect legacy uniqueness first. It is not automatically included with005.

No production writes, migrations, settings, price publication or real payments
performed. Current recoverable backup/PITR, guarded identity/ancestry/permissions
and explicit approval remain mandatory for production migrations/publication.
Broader unrelated country architecture, Folder Management and Stage4 stay on HOLD.

Verification completed30Nov2026:36 RCM/global payment-pricing checks,11 RCM
policy/history checks and24 shared ProTrade/BudgetCash payment-wallet regressions
passed (71 total). Includes local temporary PostgreSQL migration/rollback checks
and headless browser styling at mobile/desktop widths. Python/Jinja sources parse;
Alembic graph plan from003/004 contains005 only. Existing deprecation warnings
remain. These checks do not establish a live payment or Windows deployment test.
Unrelated local work remains unstaged and preserved.

Until Admin publishes revised prices, new purchases continue using existing
published country amounts. For example, the last verified ZA R150 row would yield
150 standard tokens under the new rule; an already issued110-token order keeps110.
The110-base proposal has not been published by this work.


## Production constraint correction - 30 November 2026

The production subject/country unique key rejected ffd634da's replacement-row
INSERT with23505. Existing rows must be updated, not deactivated/reinserted.
The corrected writer retains row IDs and the unique constraint, increments the
current version counter, inserts only missing slots, and uses a savepoint for
all-or-nothing batch rollback. Historical payment/credit snapshots stay unchanged.
No migration, constraint removal or new pricing table is needed. Prior references
to retaining old country prices as separate rows are superseded; Admin input and
quarterly approval histories remain intact. Admin styling and monetary calculations
are unchanged. No production write or price publication performed.

Verification: all37 focused RCM/global payment-pricing/browser tests passed on
local temporary PostgreSQL tables. Regression coverage enforces the exact named
production unique constraint with existing subject46 GB/ZA rows, repeated110 /
125 /110 adjustments and no-op Save, inactive-row reuse, missing-country insertion,
R20 floor, unchanged original IDs/constraint, preserved orders/receipts/wallets/
credits, and complete rollback of earlier updates/inserts on validation or SQL
failure. Actual Admin Save and shared styling regressions also pass. Production
Save still requires user live verification after deployment; no production write,
price publication, payment or migration was executed by this correction.


## Complete-register settlement eligibility - 30 November 2026

Production Save reported unavailable FX forKP after uniqueness was corrected.
Bulk Admin Save now validates the ENTIRE country register in one shared pass,
collecting every exclusion before calling the existing atomic in-place writer
for supported countries. Missing, zero, negative, NaN/non-finite FX, disabled
countries and missing/invalid/no-currency codes require Admin review. No guessed
FX, borrowed currency or hardcoded country blacklist is used. Existing active
country configuration is the current settlement permission gate; this is not a
new sanctions/country-policy engine. Never describe a valid FX rate alone as
proof of gateway acceptance or regulatory permission.

Admin shows updated/unchanged/excluded counts and a complete named exclusion list
with reasons, including disabled countries. Full details are rendered from the
register, not packed into session cookies. Both shared country selectors and RCM
selection exclude unsupported entries; direct new-price lookup also fails closed.
Stale saved country selections recover to the selector. Existing initialized/paid
orders continue to verify their original stored terms and are not recalculated.

Supported-country updates remain atomic under the same subject lock, bounded
statement/lock timeouts and savepoint. Any genuine SQL failure rolls back all
supported changes. Excluded price rows are untouched: preserve their IDs, values,
versions and history, not deletion, currency replacement or automatic repricing.
The subject/country unique constraint, local-number FX methodology, exact R20 ZAR
floor, base-input history and shared Admin styling remain intact. No new table,
migration or production publication is required or authorised by this correction.

The regression fixture captures ALL194 entries from the guarded LOCAL country
register on30Nov2026. Its only missing/nonpositive FX isKP; this is not a claim
that production's complete country data/rates were queried. Runtime validation
reads the full deployed register afresh, so every production exclusion is reported
together. Full-register tests also inject simultaneous null/zero/negative/NaN FX,
inactive-country and no-currency cases, preserve excluded rows and historical
receipts/wallets/credits, test repeated adjustments and complete SQL rollback.
No production price, database record, migration or real payment was executed.
All existing unrelated HOLDs and production approval requirements remain unchanged.

Verification:38 focused RCM/global pricing/payment/browser tests and24 shared
ProTrade/BudgetCash payment-wallet regressions passed (62 total). The194-country
test observes exactly one complete validation scan,193 supported /1 excluded in
the actual local snapshot, then187 supported /7 simultaneous exclusions after
injected faults. It checks unchanged excluded rows and historic transactions,
repeated adjustments, stable IDs/uniqueness, R20, selectors/direct quote guards,
stale-session recovery and all-supported-row rollback on SQL failure. Admin
summary messages and shared styling remain covered. Python/Jinja syntax and
`git diff --check` pass. Production live Save remains for user verification.


## Country heading and authenticated RCM payment continuation - 30 November 2026

User confirms production Global Pricing Save is now working. Preserve that engine,
its uniqueness, local-number/FX methodology, R20 floor and exclusion handling.
This confirmation supersedes previous pending live-Save notes; it does not confirm
a real Paystack payment, RCM activation or token credit.

The shared country page now uses the standard AIT h1 (text-2xl, bold, dark text).
Country options sort by the actual displayed country name (case-insensitive, code
as tie-breaker), retaining every existing unsupported-country exclusion.

The anonymous RCM Continue link explicitly targets shared AIT registration with
subject `retire` and canonical `next=/retire/register`, instead of relying on the
protected home route's indirect redirect. Authenticated users resume that route.
Existing account holders use the shared Sign In link with the same continuation.
Do not route this handoff via generic programme registration/dashboard flows.
The repository already contained guarded RCM auto-sign-in; no production trace
was available proving why a particular live registration needed Sign In (an
existing account deliberately requires it). The explicit handoff and full browser
coverage resolve the route ambiguity without claiming an unverified root cause.

Country selection stores a server-generated public quote in the signed session:
subject46/retire, country/currency, local and stored ZAR cents, price ID/version
and one-to-one token entitlement. Across fresh registration-session clearing,
retain only a strictly validated public quote/country; never old account IDs,
roles or privileges. Ignore posted amounts/token claims. Newly created active
accounts auto-sign-in only after checking the persisted identity/password and
Flask-Login accepting the account. Existing-account registration cannot overwrite
passwords or authenticate that identity; Sign In remains required exactly once.
Shared security/verification requirements are unchanged.

Commercial home setup binds the chosen country to an owned durable order and
resumes payment review without re-selecting country. Compare the retained quote
with authoritative current prices on return: a changed price/version requires
explicit country-price review before checkout. Cancel/unsupported stale-country
recovery clears the snapshot. No home wallet, operational permission or token
credit is created by account registration or merely viewing prices. Only verified
payment fulfils the original signed durable order, with duplicate-credit guards.
No new authentication system, migration or pricing-engine change was introduced.
All existing unrelated HOLDs remain unchanged.

Verification:40 RCM/global payment/browser tests,11 shared RCM authentication
security tests and24 shared ProTrade/BudgetCash payment regressions passed (75).
Headless browser tests cover country selection through actual shared registration
or existing-account Sign In, preserved country/quote without re-selection, commercial
home setup, mocked Paystack checkout and verified test credit. Tests also cover
changed-price rejection/review recovery, ignored posted money/tokens, erased stale
privileges, duplicate/inactive accounts, CSRF, full194-country displayed-name sorting
and unchanged exclusions. Python/Jinja parsing and diff checks pass. No real payment,
production price change or migration was performed; live user confirmation of the
registration/payment continuation remains outstanding.


## RCM shared-auth handoff correction - 30 November 2026

The reproduced existing-email registration detour is corrected by delegating to
AIT's real shared Sign In handler, with its credential/security and permission
setup. [ProTrade comparison and tests](rcm_shared_auth_payment_recovery.md) cover
all three entry journeys through mocked Paystack and verified test credit (77
focused checks passed). ProTrade, Global Pricing calculations/writer, current
country prices and RCM home fulfillment are unchanged. No production migration,
price publication or payment executed. Scope is the explicitly resumed commercial
handoff only; unrelated HOLDs and PM month-end implementation are preserved.
