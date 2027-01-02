# RCM receipt simplification and staff clocking - prepared 018 review

PREPARED ONLY. No production database connection, migration execution, restore,
app startup or automated tests are part of this implementation.

## Pending migration review

017 remains unchanged: `rcm_accounts_016` -> `rcm_staff_care_017`. Its seven new
tables, six functions and nine triggers provide staff profiles, resident-specific
duties, immutable professional encounters, private addenda, separate operator
actions, metadata auditing and the shared Output email ledger. The confirmed
professional-only note boundary is unchanged. No clocking feature alters a
clinical encounter, addendum, pending access request or permission grant.

018 has direct parent `rcm_staff_care_017`; it does not bypass or merge ancestry.
No existing table or constraint is altered and no records are backfilled.

## Exact 018 additions

Four tables:

1. `retirement_clock_policy`: one per home, IANA time zone, optional GPS requirement,
   home coordinates, radius, maximum reported uncertainty, discrepancy tolerance,
   revision and operator/time metadata. Absent policy defaults to UTC/GPS not
   required; configure the actual home zone before capturing shifts. Policy
   changes are revision-controlled and before/after snapshots are audited.
2. `retirement_staff_shift`: staff/home-specific first start, duration, configurable
   recurrence and end date. Existing attendance and old schedules are preserved;
   amendments explicitly close and replace a schedule. Same home/staff/start
   cannot have duplicate active schedules. Not a payroll or legal frequency rule.
3. `retirement_staff_clock`: permanent server-generated original in/out timestamps,
   attending AIT identity, staff/professional snapshot, optional shift occurrence,
   policy/proximity evidence and capture UUID. A cross-home partial unique index
   permits only one open punch for each AIT user. One original session per shift
   occurrence. Existing punches cannot be reassociated or deleted.
4. `retirement_clock_correction`: append-only operator-approved actual interval,
   attending identity snapshot, reason, approver and server approval timestamp.
   References either an original punch or a missed shift occurrence. Missing
   punches are explicitly operator-attested, never fabricated as server punches.
   A correction may finalise an unresolved original without adding a false original
   clock-out; the approved interval remains a separate record. Original proximity
   evidence never becomes evidence for a corrected historical timestamp.

Three new sequences (shift, clock, correction); six explicit indexes including
partial open-user and shift-occurrence uniqueness and correction lookup indexes;
four new trigger functions and five triggers. Correction history reuses 017's
immutable-history function. Exact definitions are in the migration; every new
FK/check/unique/NOT NULL constraint must be included in separate activation review.
Existing care audit and Output reservation tables are reused, without a new
email engine or financial ledger.

## Security and explicit-save rules

Only a currently approved Staff relationship with current home-specific duties,
active staff record and linked authenticated AIT identity may punch. Employees,
contracted nurses and social workers use the same route. Administrator status
alone does not grant another person's clocking or confidential care access.
Clock In/Out identity and timestamps are server-derived; timestamp fields in
ordinary punch submissions are rejected. The database trigger supplies the actual
clock timestamps. A signed home/user/state nonce, short validity, unique capture
UUID and existing metadata audit prevent repeated submission. Per-home row locks
and an AIT-user advisory transaction lock serialize cross-home attendance changes.
No background tracking, keystroke submission, payroll or automatic access grants.

Home GPS checking is optional until deliberately configured. The browser requests
location only on an explicit punch over a secure context. The server checks finite
coordinate ranges, reported uncertainty and Haversine distance: distance plus
reported uncertainty must fit entirely in the allowed radius. Missing, denied,
uncertain or outside-radius reports do not save a punch. No silent GPS bypass.
Only distance/accuracy/result and policy revision are retained, not staff latitude
and longitude. Device-reported location can be spoofed; it is proximity evidence,
not independent proof of physical presence. Server timestamps do not establish
that the location supplied by a device is genuine.

Only an authorised home operator may approve a correction or attest missing
punches after verification. Reason and explicit approval are mandatory. Original
punches, separate correction history and metadata audit persist. Corrected
intervals cannot overlap another known attendance interval for that AIT identity,
including other homes; collision checks do not expose other-home information.
Historical attestation never claims GPS verification. Revisions to attestations
append new corrections; the read model retrieves the latest approved interval.

Clinical notes remain encrypted, original-author-only and resident/home scoped.
Operators see only expressly shared recommendations and permitted metadata, and
append separate actions. No attendance route retrieves private care ciphertext.

## Output and calculations

Daily and monthly attendance reuse the existing care Output adapter and shared
AIT Preview, Print, Download PDF and duplicate-safe Email architecture. Dates are
interpreted in the configured home time zone. Overnight hours are split at local
midnight and clipped to the selected report period; open punches have unknown
hours and are excluded from completed-hour totals. Missed clock-in/out, unscheduled,
early/late punches and corrections are flagged against saved shifts and tolerance.
No expected shift length is substituted for unknown actual hours. Existing resident
duty schedules provide Set Shift Duration: retrieve the saved staff, dates, zone
and recurrence, add the expected duration and retain the source duty ID. One site
shift can cover multiple resident duties; do not create one attendance session
per resident. New source foreign key and trigger enforce the same home/staff.

Inspection Output retains resident service encounters separately from professional
on-site attendance, showing actual visit dates, configured shift frequency,
completed duration and distinct on-site sessions. On-site time is not multiplied
by resident encounters and does not assert time spent with an individual resident.
Counts do not certify statutory compliance. General reports exclude private and
shared narrative, diagnoses, identity documents and operator correction reasons.

## Outstanding activation requirements

Prepare a fresh independent verified local backup with retained archive/checksum/
verification receipt outside Git. Through authenticated SSH, review production
identity, exact deployed release, current heads and absence of partially present
new objects. Prepare separate guarded 017-only and 018-only transactions in order;
execution requires separate approval. Preserve full schema metadata separately
from selected-column data fingerprints, including every existing PostgreSQL 18
NOT NULL and other constraint OID/definition/enforcement/inheritance record.
Preserve homes, residents/contributions/references, staff, all permissions,
pending requests/Waiting Room, compliance information, wallets, subscriptions and
all financial/audit history; retain all unrelated migration heads. Verify exact
new objects before committing and independently after activation. Stop/rollback
on any unexpected difference. Never run upgrade heads or stamp a revision.

After approved activation, configure each home's time zone and GPS policy, capture
shifts and verify staff links/permissions. Manual live review remains outstanding
for browser location denial/uncertainty/retry, duplicate/concurrent punches,
missing and overnight attendance, corrections and cross-home isolation, reporting,
A4 printing, PDF and actual email delivery. Syntax checks are not live verification.
General joining, other Waiting Room development, Accommodation, PM, ProTrade,
Folder Management and automated testing remain on HOLD.
