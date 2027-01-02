# RCM staff duties and professional care - prepared migration 017

Status: PREPARED ONLY. No migration executed. Direct ancestry is
`rcm_accounts_016` -> `rcm_staff_care_017`, with no additional dependencies.
The migration refuses ordinary execution without a separately reviewed external
transaction and the `rcm_staff_care_approved` configuration attribute. This is not
an execution runbook or approval to set that attribute.

## Exact additions

Seven new tables, without changing existing tables or backfilling records:

- `retirement_staff_profile`: one home-checked profile per existing staff ID;
  full-time, part-time or contracted employment, professional capacity,
  registration and explicit credential verification. Revision-controlled edits.
- `retirement_care_assignment`: explicit staff/resident/home assignments, duty,
  service type, documentation authorisation, time zone, configurable recurrence,
  end date and explicit closure. Schedule amendments close and replace an
  assignment; past scheduled occurrences and originals remain.
- `retirement_care_visit`: immutable actual attendance, attending AIT identity
  and professional metadata snapshot, encrypted professional-only narrative,
  separately authorised operator recommendation and visible follow-up date.
  One completion per assignment/occurrence; capture UUID prevents repeated Save.
- `retirement_care_addendum`: immutable encrypted author-only corrections and
  professional follow-up closure/reopening; originals remain unchanged.
- `retirement_care_action`: separate immutable operator actions, including missed
  visits. Optional completed-visit link must match the exact duty occurrence.
- `retirement_care_audit`: immutable actor/time/scope metadata, including private
  record reads. Never stores decrypted clinical narrative or ciphertext copies.
- `retirement_care_output_email`: durable shared-Output duplicate-send receipts.

Five new primary-key sequences for assignment, visit, addendum, action and audit;
four explicit lookup indexes (profile has PK/unique indexes as well). All new
foreign keys and unique/check/NOT NULL constraints are defined in the migration.
Six trigger functions and nine triggers protect identity, scope, revisions,
professional verification, original attendance, addenda and audit history.
No cascaded deletion, existing-constraint replacement, token grant, subscription,
payment, resident capture or automatic permission allocation is introduced.

## Permission boundary confirmed by the administrator

Professional-only notes; explicitly shared operator actions. A home administrator
has no implicit right to decrypt care notes. A professional must have an active
staff record linked to their own authenticated AIT account, current approved
home-specific Staff duties, verified matching professional capacity, care_staff
permission and an explicit resident assignment authorising documentation.
Only the original attending professional can retrieve that encounter or append
private corrections. Registers never select clinical ciphertext. Existing AIT
versioned encryption is reused; loss of secure configuration/decryption or private
read auditing fails closed. Existing authenticated RCM no-store headers apply.
Private read access is audited; this security audit is distinct from explicit
clinical Save. Operators receive only schedule/attendance metadata, explicitly
shared recommendation text and the labelled visible follow-up date. They append
operational actions without editing the professional original or certifying
clinical follow-up completion.

Staff access grants are a separate operator-authorised route: exact existing User
ID and registered-email verification for new links, displayed registered name,
explicit identity/authority confirmation, signed state, optimistic authority
version and audited atomic grants through the established authority service.
No AIT account is created; no payment or tokens are required. Other relationships,
duties and original pending request records remain. Existing links cannot silently
be replaced. General Join a Home and broader Waiting Room development stay on HOLD.

## Schedules and reports

Recurrence is projected locally from saved assignments, never materialised as
completed visits or expenses. IANA zones and calendar-month clamping preserve
local schedules; ambiguous/nonexistent clock-change times require manual
amendment rather than guessing. Frequency is operator-configured, not a
regulatory assertion. Earlier missed occurrences remain overdue after closure.
Closing prevents later occurrences; existing attendance is retained.

The shared AIT Preview/Print/PDF/Email adapter uses a strict whitelist: resident
reference, professional name/capacity/registration, service type, scheduled and
actual time, time zone and status. No resident identity numbers, diagnoses,
private or shared narrative, action text or private addenda enter inspection
reports. Counts are resident service encounters, not site visits/hours or a
certification of DOH/DSD compliance. Preview fingerprints protect export/email
consistency and durable reservations prevent automatic duplicate sends.

## Separate guarded activation preparation required

Before any execution approval: create/verify a fresh independent PostgreSQL
backup using the AIT masked-prompt PowerShell procedure, preserve archive,
checksum and verification receipt outside Git; validate release pins, verified
production identity, active 016 ancestry and all unrelated heads over authenticated
SSH; capture complete schema separately from selected-column data fingerprints.
Review all query columns against actual production catalogues. Include residents,
contributions/references, homes, staff, requests/Waiting Room, permissions,
compliance records, wallets, subscriptions and all financial/payment history.

The future 017-only wrapper must preserve every original PostgreSQL 18 constraint
OID/definition/enforcement/inheritance metadata, including NOT NULL constraints;
verify the exact new schema/functions/triggers/indexes/sequences inside one
transaction, force deferred checks, then commit only if every safeguard passes.
Unexpected differences must roll back. Independently verify after commit and
retain original and resulting evidence securely. No `upgrade heads`, unrelated
revision, stamp, data probe, role grant, restore or backfill is authorised here.

## Validation limitations

Python, Jinja and JavaScript syntax checks only. No automated tests, application
startup, migration execution or live financial/care record entry. Cross-user,
home/resident isolation, professional-only retrieval, amended schedules, encrypted
round-trip, PDF/printing and actual email delivery remain for authorised manual
review after separately approved activation.
