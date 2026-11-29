# AIT Global Pricing Engine - Phase 1 audit

Date: 29 November 2026 (SAST). Source baseline: `26dfe9b7`.

This is the historical Phase 1 audit. Later authorised code progress and remaining
rollout requirements are maintained in [the implementation record](global_pricing_implementation.md).

## Finding and evidence boundary

AIT has shared pricing and Paystack infrastructure, but it does **not** currently have one consistently enforced monetary price authority. `subject_country_price` is the primary country-price table; alternative base prices, programme settings, wallet bundles, historical enrolment ratios and session fallbacks remain active in other paths. Centralisation is needed, but no implementation or financial changes are authorised in this phase.

This report distinguishes repository-confirmed behaviour, live read-only page observations and verified Render production findings supplied by the user. The supplied production results were not independently re-queried by this audit. No production SQL, migrations, payment, price save or token operation was executed in this audit. Browser inspection used display pages only; no country selection or form submission was made. Existing unrelated working-tree changes are preserved.

Verified Render production findings now establish **194 subject-46 records in `subject_country_price`**, a stored South African price of **R150.00**, and RCM token policy **version 4 with 110 initial tokens and a 20-token monthly minimum**. The earlier zero-row finding is contradicted and must not be used to justify seeding or migration. Its original cause remains unconfirmed. These results resolve the existence of RCM prices, but do not certify active-row uniqueness, the complete production subject matrix, all physical constraints or the deployed SHA. No inference is made about current subject-46 `auth_pricing` rows from the country-price count.

## RCM discrepancy: what is established

1. The current Admin Global Pricing Engine `/admin/security/pricing?subject_id=46` reads `subject_country_price` with a left join. Its missing-price inputs are blank; it does not obtain displayed prices from `auth_pricing` or RCM token settings. Active subjects are selectable regardless of `requires_price` and `allow_country_pricing`.
2. The writer applies a hardcoded minimum of **15,000 local cents (150 local major units)** in bulk, single and multi-country saves. This identifies an actual mechanism capable of producing 150. It does not prove who saved any particular row or when. A minimum ZAR equivalent and FX conversion also affect saved values.
3. Fresh live Admin display showed subject 46 (`retire`) country prices. Austria displayed EUR 150 and ZAR 2830. The fresh customer route `/payments/paystack/checkout/review?subject_id=46&subject=retire` displayed Austria EUR 150.00 and ZAR 2830.50. Admin truncates cents, explaining this presentation difference.
4. The current RCM `configured_quote()` requires exactly one active subject-46/country row joined to an active country. It rejects absent/ambiguous rows before monetary display, then cross-checks the shared reader. Therefore, this implementation cannot display that quote with genuinely zero matching rows in its queried database/schema. The verified 194-row production result corroborates stored-price availability. Full deployment/source identity and active-row uniqueness still require separate evidence.
5. Fresh public RCM pricing and the customer page displayed **110** initial tokens, minimum 20, resident rates 1/1.5 and annual increase 5%; the Admin page showed policy version 4. The user's verified production query confirms version 4, 110 initial tokens and the 20-token minimum. These supersede older assumptions that the current quantity must be 100. Nothing was saved or restored. Preserve the stored version-4 policy and complete history.
6. The reported RCM flags `requires_price=0`, `allow_country_pricing=0` conflict with the intended paid flow, but do not generate 150. `requires_price` affects generic access/payment decisions. Repository search found `allow_country_pricing` defined on the model but no application consumer enforcing it. RCM's strict commercial adapter independently requires a configured country price.

Evidence: `app/admin/security/routes.py:36-156`; `templates/admin/security/pricing.html`; `app/program_retire/payments.py:55-72,220-262`; `app/models/auth.py`; `app/auth/routes.py`.

## Why ZA R150, UK R3,271.50 and India R29.99 diverge

The UK and India ZAR equivalents below are the user-reported quoted charges, not evidence of completed payments. Production confirms ZA R150 and the 194 rows; exact GB/IN local-row values, historical FX rates and the original writer action were not supplied. The source mechanism and its arithmetic are established; original per-row save provenance remains unconfirmed.

### What the current writer actually computes

`app/admin/security/routes.py` implements this sequence in all three save modes:

1. Read an integer input. Bulk mode applies the **same number** to each country's local currency; it does not treat that number as a South African base to convert into each currency.
2. Set `local_cents = max(input_amount * 100, 15000)`. Thus any input below 150 becomes **150 local major units**, whether ZAR, GBP or INR. Even when 150 was entered intentionally, the same nominal value per currency has no demonstrated purchasing-power adjustment.
3. Compute `zar_cents = int(local_cents * fx_to_zar)`. FX is ZAR per one local unit; the cents-to-cents conversion assumes 100 minor units per currency.
4. If this is below 3000 ZAR cents, raise local cents to `int(3000 / fx)`. Bulk/single modes clamp the resulting ZAR amount to at least 3000. **Multi-save (Save All) does not apply that final clamp**: its second `int(local_cents * fx)` can leave 2999 cents.

The South African row is not read as an anchor by these loops. A GB row is computed from its own GBP input and FX, independently of the ZA row. The global reader subsequently returns the stored local and ZAR amounts; the current RCM adapter does not invent a GBP multiplier or turn the 110 tokens into money. Changing only the ZA row would not correct other stored country rows.

| Country | Arithmetic explaining the quoted equivalent | Evidence boundary |
| --- | --- | --- |
| South Africa | 150 local units x ZAR1 per local unit = **R150.00** | Stored R150 confirmed by the supplied production result; FX1 illustrates the writer |
| United Kingdom | **GBP150 x R21.81/GBP = R3,271.50** | Exact match to the reported amount; 21.81 is the implied rate if the local row is GBP150, not a freshly verified historical FX observation |
| India | An inexpensive local currency triggers the independent **R30** floor; double truncation in Save All can save **R29.99** | The defect is reproduced from the actual branch; the supplied results do not identify the exact historical INR FX rate or save action |

For an **illustrative**, not production-verified, INR FX of 0.19 ZAR/INR: `15000 * 0.19 = 2850` ZAR cents, below the floor; `int(3000 / 0.19) = 15789` local cents (INR157.89); `int(15789 * 0.19) = 2999`. The same input through bulk/single saves produces 3000 instead. A stored price of R29.99 is not explained by the Admin display merely hiding cents: truncation in the writer can persist that amount.

The UK equivalent is **21.81 times** the ZA price; India's reported equivalent is about **one fifth** of ZA. The variation comes from the nominal-local-unit rule, FX and a floor in this path. It is not evidence that Paystack applies an independent PPP surcharge. Other shared checkout paths still have alternative amount sources described below; no payment was initiated to test settlement.

### Consistency with intended PPP

**This writer does not implement or demonstrate the intended purchasing-power model.** Equal nominal numbers in different currencies do not establish comparable purchasing power. The path uses no purchasing-power factor, reference basket/income measure, policy version or approved country multiplier. Its R30 floor is an additional hardcoded commercial rule, not a PPP factor. Admin may have chosen some country values using external PPP information, but that provenance is not recorded or verified here, and the 150 floor can override those choices.

PPP does not require equal ZAR equivalents, so variation alone cannot determine the correct UK or India price. The approved factor source, reference market/date, conversion direction, rounding, minimum-price policy, update cadence and treatment of Admin overrides must be established before proposing replacement amounts. **Do not replace all countries with R150-equivalent prices, remove floors in production, or recalculate 194 rows under this documentation authority.** Admin-approved current monetary rows remain the source of truth until separately approved changes. The architecture must separate country-price determination (including agreed PPP policy) from FX settlement conversion and from programme token quantities.

## Pricing tables and responsibilities

| Table / configuration | Current purpose and dependencies | Classification / required treatment |
| --- | --- | --- |
| `subject_country_price` | Programme/country local and ZAR cents, local currency, active flag and version; Admin writers, country quotes, enrolment and some wallet paths | Active primary monetary source; intended sole current authority, not yet uniformly enforced |
| `auth_pricing` | Role/plan/currency base prices with activity/effective dates; generic enrolment, Paystack fallback, SMS and older Admin payment paths | Active competing monetary source, not merely history; migrate readers deliberately before retiring any current use |
| `subject_country_price_bak_20251226` | No runtime app reader/writer found; referenced by historical migrations | Apparently historical snapshot by name/source references, not verified recoverable backup; inspect production relation/dependencies before classification or future action |
| `tmp_country_price` | No runtime app reader/writer found; historical migrations recreate/drop it | Legacy staging candidate; name does not establish a PostgreSQL temporary relation; production persistence/dependencies unverified |
| `protrade_pricing_revision` | Append-only commercial/token tariff snapshots; current values also combine universal tariff records | Programme-specific audit/configuration, including suggested customer/BOQ monetary arrangements; not a country programme-fee substitute; preserve history |
| `system_settings` | Mixed global/programme settings, RCM versioned token policy, HDS/Advanced Maths monetary prices and legacy values | RCM token parameters belong here; competing programme monetary fees require a separate consolidation plan; never dump sensitive settings indiscriminately |
| `ref_country_currency` | Country identity, currency, FX-to-ZAR rate, active state | Shared reference data; FX is not by itself a complete PPP policy |
| `user_enrollment` | Enrolment/access and locked country/local/ZAR quote values | Historical/contract snapshots; currently also reused for later purchases and renewal pricing |
| `Paystack_payment`, payment logs/receipts and programme order records | Original amounts, references, status, verification and fulfillment evidence | Financial history; must remain immutable in meaning, not serve as current Admin prices |
| `universal_token_tariff` and programme wallets | Usage deductions/balances, ProTrade/Practice and other token rules | Operational/token layer; do not confuse token quantity with programme monetary country price |

Historical migrations `bec556b95366_add_mech_models` and `7da57fffdba9_sync_db_to_models` drop the backup/staging tables among many unrelated tables. **Do not replay them.** They also remove subject/country unique constraints and introduce a nonunique index. The current ORM similarly has a nonunique subject/country index. Actual production indexes/constraints require catalogue verification before planning a forward migration.

## Current end-to-end journey

### Administration and storage

The active Security Global Pricing Engine writes `subject_country_price` directly. Its conversion uses `ref_country_currency.fx_to_zar`, integer arithmetic and built-in floors, rather than a separately identified purchasing-power dataset. Inactive triple-quoted legacy handlers in `admin_general/routes.py` must not be mistaken for active writers. Active old Admin routes redirect into `/payments/pricing`, which still expects `auth_pricing` anchors and has a different R50 minimum. Its insert omits the current model's required `local_currency` and uses `ON CONFLICT(subject_id,country_code)`, incompatible with a schema lacking that unique constraint.

The manual `seed-country-prices` CLI in `app/__init__.py` deletes and recreates selected programme country rows from literal prices. This is a manual destructive seed path, not a startup action. It must not be used as a consolidation migration. Separately, application startup and some GET routes contain writes; the audit avoided invoking the application factory and known mutating settings/maintenance pages.

### Country selection and quotation

The public/global quote and authentication routes select a country from request, signed session or previous enrolments. `price_for_country(subject_id,country_code)` returns `(local_cents, zar_cents, currency)`, reading active country prices, but silently falls back to that subject's ZA row and then zero if nothing is found. Other ORM/raw-SQL readers omit active/version filters or select an arbitrary first row. RCM wraps the shared reader with stricter exact-country and ambiguity guards.

`build_amount_quote` still calls that reader with the old argument order and unpacks two values. The shared Paystack review and Admin FX helper contain incompatible callers. This is a confirmed interface defect, not proof every live programme checkout currently fails: actual route/session branches determine reachability. Duplicate auth-pricing helpers also use differing role defaults.

### Checkout and verification

Shared Paystack initialization can select amounts from programme billing sessions, wallet quotes, historical enrolment snapshots, session quote context and `auth_pricing` fallback. Therefore, central administration does not yet guarantee one path from the price shown to the price charged. Personal-wallet topups use fixed bundles and sometimes an old enrolment exchange ratio rather than an exact current country price.

The shared security layer validates provider status/reference/amount/currency and HMAC webhooks. When present, a signed order binds the original terms. Legacy orders without that token remain accepted, so strict snapshot verification is not universal. Shared reference locking and receipts provide duplicate fulfillment protection. RCM adds a durable owned order with amount/currency/token snapshots and strict fulfillment checks; its schema/development remain on HOLD. Do not weaken existing checks or reject historical legitimate transactions indiscriminately when tightening new-order rules.

## Programme/source inventory

This is a repository-wide source inventory, **not a certified list of production commercially active subjects**. The pending subject/flag/count query is needed to complete that classification. Multiple paths may apply to one programme.

| Programme / commercial path | Current monetary sources and exceptions |
| --- | --- |
| RCM, subject 46 | Strict exact active `subject_country_price` quote via shared reader; versioned `system_settings` policy supplies tokens/rates only; commercial orders snapshot monetary and token terms |
| Generic subject enrolment (including HOME, Reading, Loss and other catalogue subjects using shared routes) | Country table and session quote; `auth_pricing` base fallback; some renewals deliberately retain historical enrolment prices; free/organisation commercial flags alter access paths |
| ProTrade / Mechanic | Shared country-price path for programme pricing; fixed shared wallet bundle; programme-specific tariffs/revisions for token usage and suggested business charges; shop material/labour/customer prices remain a separate valid domain |
| BudgetCash | Shared country-price display; shared wallet path fixes 50 tokens/5000 ZAR cents; operational tariffs and bonus rules separate |
| Practice CRM | Shared country-price display; universal usage tariff with fallback token values; a legacy maintenance route can seed tariffs (not invoked) |
| Debtors | Shared country-price display/wallet; debtor payment/statement amounts are client-ledger financial values, not programme registration prices |
| HDS | `system_settings.hds_subscription_cents`, default 15000; trial/enrolment amount path independent of country-price authority |
| Advanced Maths (`grade_12_math`) | `adv_math_registration_cents` default 10000 and subtopic price default 6000 in `system_settings`; competing programme monetary configuration |
| PM / municipal billing platform charges | `BilPlatformSettings` base/meter charges and `metro_billing` checkout context; inconsistent default extra-meter values occur in different paths; customer utility tariffs are a separate domain |
| Cultural Fire | Shared country-price page, sponsorship amounts/packages, legacy wallet display fallback 15000; not uniformly central; session key/quantity differences need targeted regression before consolidation |
| SMS | `auth_pricing` base-price helper with default **150000 cents**, i.e. R1500, not the reported RCM 150 |
| Legacy educational franchise/seat quote | `franchise_fork.html` calculator hardcodes ZAR150 per seat; separate from current voluntary Global Franchise registration; do not remove licensing dependencies as part of this audit |
| SACE / organisation access / other configured subjects | Access and provisioning rules can be free or organisation scoped; do not infer a charge solely because a subject exists; match production commercial flags to shared route consumers before rollout |

Key source areas: `app/auth/routes.py`; `app/payments/{routes,pricing,quote,quote_store,paystack,paystack_security,auth_pricing}.py`; `app/quote/routes.py`; `app/utils/{pricing,enrollment}.py`; `app/enrollment/logic.py`; `app/program_{retire,hds,adv_math,billing,budget}/` and `app/program_culturalfire/routes.py`; `app/protrade_pricing.py`; `app/auth/pricing_helpers.py`; `templates/payments/franchise_fork.html`.

## Confirmed inconsistencies and risks

- **Admin monetary truncation:** a saved local amount 150.99 renders as editable 150; ZAR 2830.50 displays 2830. Save All can rewrite untouched fractional local prices. Preserve cents and use decimal-safe editing in an approved fix.
- **Different floors:** Security writer uses local150/ZAR30, old payment pricing uses ZAR50, shared checkout rejects amounts below ZAR5. These are different concepts and cannot be silently unified by choosing one.
- **Admin FX loop:** missing-FX branches can reuse a previous iteration's `computed_zar`. Multi-save truncation can produce 2999 cents after trying to enforce 3000. Reject missing rates or require explicit configured prices; do not invent conversion policy.
- **Ambiguity/versioning:** first-row/LIMIT1 reads, inconsistent active filters and writers updating arbitrary rows without consistent version advancement. Inactive or duplicate rows can produce mismatched display/checkout.
- **Flag disagreement:** free/organisation/price-required decisions exist across authentication and checkout, but `allow_country_pricing` is not an enforced runtime switch.
- **Contract drift:** old two-value callers versus the three-value reader can error; fallback wrappers may conceal errors instead of stopping clearly.
- **Session/historical fallback:** missing current prices may fall back to a base, country, old quote or fixed bundle. Quote ownership, programme identity, expiry and currency need one contract.
- **Currency source disagreement:** some readers use reference-country currency, others stored currency, or default ZAR/USD. Minor-unit assumptions and rounding require explicit validation.
- **No verified complete PPP model:** the inspected country-price flow uses saved Admin amounts and FX; unrelated SACE references to PPP mean educational material, not purchasing power. Do not invent PPP calculations from that acronym.

## Phased implementation plan - each phase requires separate approval

This is a proposed roadmap, not authority to implement, deploy, migrate or change prices. RCM payment development and its pending migration remain on HOLD throughout this documentation task. Future code approval does not imply approval to alter prices or production schema.

| Phase | Focused deliverable | Verification / exit gate |
| --- | --- | --- |
| 0. Reconcile and preserve | Record the verified RCM findings; inventory production subjects, commercial flags, current rows, duplicates, active versions, currencies, all readers/writers, schema constraints and dependencies. Capture existing behaviour and quote examples. Preserve version-4 policy/history and financial snapshots. | Reviewable programme/source matrix and exceptions; confirm no missing-row assumption, automatic seed or destructive cleanup. Production inventory remains read-only. |
| 1. Agree the monetary and PPP contract | Define subject/product/plan/bundle scope, ownership of Admin overrides, approved PPP inputs and reference market, FX settlement policy, minor-unit rounding and missing-price behaviour. Resolve whether the local150 and ZAR30 floors have any approved commercial purpose. | Owner approval of policy and country examples; **no replacement GB/IN/ZA prices inferred from this audit**. Additional commercial products must not be collapsed into one arbitrary row. |
| 2. Build the central read/quote module | One reusable service reads exact active `subject_country_price` records and returns subject/product, country, row/version, local amount/currency, settlement amount/currency and quote expiry. Missing or ambiguous prices fail clearly. Route old reader contracts through explicit adapters and compare against current behaviour offline. | Contract tests for all callers, inactive/duplicate/missing rows, cents, currency and country isolation. No new runtime PPP engine or per-programme monetary fallback. No live charge or price rewrite. Any required additive schema is proposed for separate approval. |
| 3. Consolidate Admin writes | Make existing Admin interfaces consume one validated write service. Replace obsolete duplicate writers; support decimal-safe entry, explicit policy/override metadata, version history and previewable bulk changes. Correct truncation and stale-FX reuse. Remove/replace the nominal150 floor only according to the approved policy. | No-op Save preserves every existing fractional price; inconsistent currency/FX rejected; all three save modes agree. Existing rows unchanged merely by deployment. Any actual price correction requires an explicit reviewed country-by-country change set and separate approval. |
| 4. Bind display to payment | Reuse existing Paystack initialization/verification with durable authenticated quote/order snapshots. Every new charge uses the displayed snapshot, with original reference, amount, currency and fulfillment rules. Price edits after checkout starts do not reprice an initiated payment. | Mocked checkout/callback/webhook tests: price equality, ownership, replay, duplicate sends/credits, failures and interrupted payments. Legacy paid receipts and legitimate in-flight transactions remain readable/verifiable. Existing gateway arrangements are preserved. |
| 5. Adopt programme by programme | Introduce separately authorised adapters for generic enrolment and each programme's current monetary fee paths. Inventory `auth_pricing`, monetary settings, bundles and subscriptions before switching. Run compatibility comparisons and pilot an explicitly approved programme; no automatic RCM rollout while its HOLD persists. | Per-programme sign-off for registration, subscriptions, historical renewals, wallets and token usage. Keep legitimate historical contracts and operational token rules. No bulk repricing or transaction replay. |
| 6. Enforce and retire safely | After every consumer is migrated, disable conflicting current-price writers/fallbacks and destructive seed commands. Add reviewed constraints and audit controls only where needed. Retain historical tables/references until dependencies and retention are approved. | Zero unmigrated monetary consumers, reviewed constraints, monitoring and rollback exercise. No table deletion, merge, published-migration rewrite or manual stamp by default. |

### Code and schema boundaries

- Likely code changes: central pricing service/typed quote contract; adapters for all inventoried readers; one Admin writer; precise money UI; payment snapshot validation and regression tests. Those are recommendations only in this phase.
- Potential **forward-only** migrations: active-price uniqueness/version audit metadata and durable shared quote storage, depending on verified production constraints and reuse of existing order tables. Confirm the product dimension before defining keys. Never add a unique constraint until existing duplicate/inactive records and all `ON CONFLICT` callers have an approved reconciliation plan.
- Data/pricing changes are a separate controlled activity. Deploying a corrected writer must not recompute existing prices. Any approved PPP correction should preview old/new local and ZAR values, provenance, effective date and unaffected historical orders before a separately authorised execution.
- Preserve `auth_pricing`, backup/staging tables, foreign keys and financial histories during transition. Do not move shop material/labour prices, customer debts, utility tariffs or historical invoices into programme country prices. Preserve token balances, programme usage schedules, signup rules and all current RCM version-4 values/history.
- Before a production migration: use the recorded identity/permissions/all-head ancestry protocol, verified recoverable backup, explicit authorisation and transactional validation. Do not replay historical migrations or use a destructive seed to repair prices.

### Rollout and rollback risks

The main risks are changed live prices, lost fractional amounts, a failed uniqueness constraint, incompatible older readers, altered renewal contracts, duplicate payment fulfillment and accidental mixing of personal/organisation wallets. Stage rollouts with compatibility adapters and existing-payment verification preserved. If a pilot fails, return routing to the compatible prior reader without deleting orders, reversing wallets, recalculating receipts or restoring obsolete hardcoded charges for new payments. Additive schema and existing financial records remain intact. Any price restoration is itself a separately approved price change. Stop new affected checkouts where a safe, verified price cannot be supplied.

No migration is justified merely by multiple table names or the now-contradicted zero-row report. The exact DDL and transition remain contingent on the full production catalogue and approved commercial/PPP model.

## Verification and remaining work

Source searches covered pricing tables and readers/writers, country routes, shared checkout/verification, programme-specific monetary settings, commercial flags, templates and migration references. Isolated AST execution of `build_amount_quote` with the current reader return contract reproduced `ValueError: too many values to unpack (expected 2)`. An isolated Jinja fragment confirmed missing values render blank and 15099 cents renders editable 150. Neither check imported the application, connected to a database or wrote test data.

Verified production evidence supplied by the user: 194 subject-46 country-price records, ZA R150.00, token policy version 4 with 110 initial tokens and minimum 20. Outstanding: deployed SHA, full production subject/source matrix and physical dependencies/constraints; the earlier zero-result cause and historical GB/IN row/FX/save provenance; live end-to-end payments (not authorised). The original zero-row claim is superseded, not a current blocker to recognising RCM stored prices.

Additional isolated execution of the actual Admin FX branches reproduced ZA 15000 ZAR cents and GB 327150 at illustrative FX1/21.81, and the multi-save India floor defect (2999 at illustrative FX0.19; bulk/single clamp to 3000). No app import, database access or persistent test data was involved. Full app tests were not run because this is documentation-only and application startup can write. The documentation update is authorised for a focused commit/push; no application change, price update, payment or migration is authorised or performed.
