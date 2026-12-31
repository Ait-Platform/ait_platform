# RCM five focused fixes and prepared optional-details migration

## Navigation and established homes

Bridge Open Program revalidates administrator homes and saved approved access.
Exactly one accessible home, administered by this user, opens its RC Dashboard.
Multiple accessible/administered homes open My Retirement Homes. Other users
retain home/request selection; no stored session ID confers authority. My Homes
hides Join a Home for administrators while public onboarding and directed joining
remain available. Setup New Home explicitly identifies a new registration.

Existing-home setup/country URLs without that new intent retrieve the existing
owned home, or the home register for multiple owned homes. They never ask that
administrator to select country again or create a new home. Explicit new-home
links retain the country screen, its user-bound selection and current creation
transaction. Saved home country/currency retrieval and existing pricing, wallet,
Paystack and subscription implementations remain unchanged.

## Resident capture

First Names is the only manual required field. Surname, identity/document,
birth date, manual age, sex, admission date and contribution can be unknown.
Identity defaults to Not available and status defaults to Active. Missing
contributions are NULL and display blank; zero is kept only when explicitly
supplied or already saved. No existing zero is reinterpreted as unknown.

The birth-year confirmation checkbox is removed. A supplied valid SA ID derives
DOB, age and sex. A matching full birth date/century is retained; otherwise the
latest nonfuture candidate is suggested. Date of Birth remains editable for
century correction. Number validation occurs only for newly supplied numbers;
blank leaves the saved encrypted identity and its type/digests untouched without
decrypting it. When no type was selected, a supplied 13-digit number is treated
as SA ID (and must pass validation); other supplied document numbers are treated
as passports. Explicit Passport selection remains available for numeric passports.
No identity or personal fields are invented merely to satisfy storage constraints.

Duplicate identity checks remain home-scoped. Name/DOB similarity is a non-blocking
notice only when surname and a birth date are available. It is not conclusive
identity evidence, so legitimate namesakes are retained separately. Same first
names alone never block legitimate incomplete residents. A signed Add form nonce
and durable home/operator/resident capture receipt make repeated submissions of
the same form idempotent; a new Add form can represent another legitimate person.
Permanent resident references, optimistic edit revisions, home/role checks,
identity encryption/masking and private request logging remain unchanged.

Register and shared Output handle absent names/dates/sex/amounts without errors.
Active counts include residents with unknown contributions, while financial sums
include known amounts only. Those totals are labelled known amounts when active
contributions are still missing, with an unknown count. Blank amounts are never
coerced to zero. Saved currency values remain attached to unchanged amounts;
changed amounts in a new home currency still require deliberate confirmation.

## Existing constraints and prepared 011

Published rcm_resident_register_010 requires NOT NULL surname, demographic digest,
sex, admission date, contribution and currency. Its name/identity checks and
partial duplicate index also assume more complete information. It is not edited.
Prepared rcm_resident_optional_011 directly follows 010 and:

- Drops NOT NULL on those six optional columns; First Names stays mandatory.
- Relaxes the name check to permit missing surname and the identity-pair check
  to permit a known document type without a supplied number. Ciphertext/digest/
  last-four consistency and encrypted identity duplicate uniqueness remain.
- Requires currency when an actual contribution is supplied, allowing both to
  remain unknown otherwise. Existing monetary precision/checks are retained.
- Replaces only the demographic unique index with a non-unique lookup index for
  similarity notices; the unique document identity index is retained unchanged.
- Creates retirement_resident_capture with a unique request key and home-scoped
  resident/operator references for repeat-Save protection.

There is no data UPDATE, backfill, deletion, resident reassociation, reference
change, currency conversion, financial posting or token/subscription change.
Existing demographic hashes and captured values are retained. The migration
refuses partial/unexpected schema and requires explicit rcm_resident_optional_approved
approval. Downgrade cannot destroy incomplete resident/capture records.

Do not run 011, extend the prepared 010-only command, upgrade all heads or stamp.
Separate production identity, backup, exact ancestry/SQL and preservation review
is required before any migration approval. No production schema query occurred
in this task; source constraints were inspected and runtime catalogue gates
report the actual pending schema.

Existing 010 registers/retrieval/complete edits remain available before approval.
Incomplete saves stop with a specific 011-pending message, rather than inserting
placeholder values or failing a NOT NULL/check constraint. After separately
approved 011, only First Names is required. No automatic schema operation runs.

## Validation

Python, Jinja and JavaScript syntax/source/diff review only. No automated tests,
application startup, production connection, migration or data modification was
performed. Live navigation, incomplete capture/retrieval, century correction,
contribution totals and Output require live review after schema approval.
Other management modules, PM, ProTrade, Folder Management and unrelated HOLDs
remain unchanged.
