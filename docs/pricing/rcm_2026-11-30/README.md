> **Superseded:** World Bank PPP proposals below are historical evidence only.
> The definitive 30 November local-base/FX standard replaces them. Do not publish
> `rcm_price_review.json` or its CSV. The active calculator rejects that contract.
>
> Replacement offline draft: [rcm_local_base_review.json](rcm_local_base_review.json).
> Base local number110, 62 calculated /132 missing-FX flags, dated ECB27Nov2026.
> Production scope/baseline and missing FX require Admin review before publication.
> No price has been published. Tokens equal each final local amount, not a fixed110.

# RCM monetary price review - Global Pricing Policy V1.0

**DRAFT ONLY - Admin approval required. No live prices were published.**
Policy date and retrieval date: 30 November 2026 (South Africa).
Subject: 46 / retire. Intended South African reference: **R110.00**.
This is a monetary reference, separate from the unchanged 110 initial tokens and
20-token monthly minimum. Current `subject_country_price` rows remain unchanged;
the last verified production ZA amount is R150 until a publication is approved.

## Review artifacts

- [All 194 countries - CSV](rcm_price_review.csv)
- [Auditable proposal and engine inputs - JSON](rcm_price_review.json)
- [Source snapshots and checksums](sources/retrieval_manifest.json)

60 countries have sufficient data to calculate. 134 are explicitly flagged with
blank proposed amounts: 132 lack an ECB currency reference and 5 lack a World Bank
PPP value (3 overlap). Five calculated countries use older PPP periods than ZA
and carry a mixed-year review warning. No missing factor was guessed; no fixed
local-currency minimum was used. None of the 60 calculated rows needed the R20
floor in this snapshot; floor edge cases are covered by focused tests.

| Country | Proposed local amount | Proposed ZAR payable |
| --- | ---: | ---: |
| South Africa | ZAR 110.00 | 110.00 |
| United Kingdom | GBP 9.97 | 226.79 |
| India | INR 281.95 | 52.56 |

## Reusable calculation policy

[World Bank PA.NUS.PRVT.PP](https://data.worldbank.org/indicator/PA.NUS.PRVT.PP)
is the private-consumption / households and NPISHs conversion factor in local
currency units per international dollar. Do not substitute GDP PPP. Request the
most recent non-empty published observation for each country (MRNEV=1), recording
its actual year; do not invent a day/month for an annual observation.

[ECB daily reference rates](https://www.ecb.europa.eu/stats/policy_and_exchange_rates/euro_reference_exchange_rates/html/index.en.html)
are currency units per EUR. Use the same dated ECB observation for both the local
currency and ZAR. EUR has a rate of 1 by definition of the source base. An absent
currency is unavailable, not an invitation to use another provider or currency.
ECB rates are informational references, not a bank/gateway execution-rate promise;
Paystack continues to charge the expressly approved stored ZAR amount.

```
PPP local price = reference ZAR price * country PPP / South Africa PPP
FX to ZAR      = ECB ZAR-per-EUR / ECB local-units-per-EUR
ZAR payable    = rounded local price * FX to ZAR
```

The existing global calculator receives
`ppp_multiplier = (country PPP / ZA PPP) * FX to ZAR`, so its established
`base ZAR * multiplier / FX` yields the same local price. This reuses one pricing
engine; the adapter supplies source-backed inputs only. Money uses Decimal and
the existing two-decimal country-price storage/display contract. For non-reference
currencies, Admin should review local minor-unit presentation before publication.

If converted ZAR would be below R20, the calculator proposes the smallest upward
rounded local-cent amount whose ZAR equivalent meets R20. This happens only in
the draft, is marked `minimum_applied`, and cannot silently round up checkout.
An actual transaction still validates its stored, approved amount.

## Actual retained observations

- World Bank data API last updated: 11 November 2026.
- ZA PPP observation: **2025**, value **7.73995922531754** ZAR/international dollar.
- GB PPP observation: **2025**, value **0.701529** GBP/international dollar.
- India PPP observation: **2025**, value **19.8389160640447** INR/international dollar.
- ECB observation: **27 November 2026**, latest published at retrieval.
- ECB units per EUR: ZAR **18.9949**, GBP **0.83504**, INR **101.9040**.
- Retrieval: **30 November 2026**; individual HTTP dates, URLs and SHA256 values
  are retained in the manifest. Every CSV/JSON country records its own PPP period,
  FX date, retrieval date and policy version.

## Scope and publication gates

The 194-country/currency scope is a read-only snapshot of the existing **local**
AIT reference table, not a certified production export. It must be reconciled with
production country codes/currencies, active status and current price versions
before publication. Matching row counts alone do not prove matching scope.
For example, the local Bulgaria reference is BGN, which is absent from the latest
ECB feed; it is flagged rather than silently reassigned to EUR.

This offline artifact has `publication_ready=false`. It is not a live baseline,
database policy record or an executable publication. Do not import its partial
60-country policy as a replacement for an existing global policy or publish those
60 while silently accepting the remaining 134 as compliant. Admin must resolve
coverage, mixed-year and currency metadata questions, review the intended scope,
and explicitly approve publication. Historical prices, locked payment snapshots,
token rules and other programmes' prices remain intact.

The separate Global Pricing review schema was not reported as deployed. No
migration is authorised or run in this task. Completed RCM owner004/commercial003
migrations must never be replayed. A later approved publication must use current
live baseline/version guards and retain all previous price versions.

## Reproduce without database access

Use a NEW output filename so prior drafts are not overwritten:

```
python scripts/prepare_global_price_review.py \
  --sources docs/pricing/rcm_2026-11-30/sources \
  --output tmp/rcm_price_review_v1 \
  --subject-id 46 --reference-country ZA --reference-zar-cents 11000 \
  --policy-version 1.0 --policy-date 2026-11-30 --retrieval-date 2026-11-30
```

The script verifies retained-source checksums and provenance, reuses the central
calculator and writes JSON/CSV only. It never connects to production, migrates,
publishes prices, creates a payment or changes token configuration.

Audited source snapshots and review CSVs use byte-preserving Git attributes so
Windows/Render checkout conversion cannot invalidate source checksums or alter
the reproducible CSV. JSON proposal comparisons remain semantic.
