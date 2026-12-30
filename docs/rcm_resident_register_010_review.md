# RCM Resident Management - implementation and prepared migration

## Scope and workflow

The dashboard Resident Management tile opens the permanent home-owned resident
register. Its existing Relationship & Access Management link remains available
to the home administrator. No Accommodation, Care, Accounts or Family operational
module was developed. Residents have no AIT account/membership requirement;
created_by/updated_by identify the operator only.

Register -> Add Resident or click saved resident name -> inline capture ->
explicit Save or Close -> same home's register. The register is not rendered
while capture is active. Capture uses Save | Close; the register uses Add Resident
| Output | Back. Calculations are local, with no per-keystroke requests or modal.
The shared AITProcessing modal is used only during actual form submission.

References are generated permanently from the resident primary key on Save,
formatted RES000001 and growing without truncation beyond six digits. Failed
inserts may leave sequence gaps; references are not reused. Database guards
prevent resident deletion or reassociation to another home; status changes retain
the resident. Future modules can reference resident ID plus home ID through the
existing composite uniqueness, without recapturing residents or linking an AIT
identity automatically.

Active totals use Decimal arithmetic and include only Active residents' expected
monthly contributions. These are not payments, invoices or ledger receipts.
Currency is retrieved from the saved home country via the existing country/
currency reference helper, never hardcoded. Saved contributions retain their
currency. If the home country changes, mixed currencies are shown/totalled
separately; editing requires deliberate confirmation before relabelling an amount.
There is no automatic FX conversion, billing, token grant or subscription change.

## Identity and access

Home administrators and currently approved Staff with explicit facility_manager
or administration_reception assignments can manage residents. Other Staff roles,
unapproved/disabled memberships, residents and family relationships alone cannot
access the register, capture or Output. Every endpoint rechecks the authenticated
user and selected home; writes lock/recheck home, membership and live role grants.
Changing URL/form IDs does not grant cross-home access. Optimistic revisions
prevent silent overwrites of concurrent resident edits.

Resident routes reuse the existing logging privacy boundary to omit form/query
values and exception contents from application logs. Other programmes retain
their existing logging behaviour. Identity numbers reuse shared AIT encrypted-profile storage. Duplicate indexes
use home-scoped keyed digests; plaintext ID/passport numbers are not stored in
the resident table or included in register, Output, URLs, preview tokens or logs.
Edit shows only the saved last four characters. Blank retains the existing number;
a deliberate replacement is validated and encrypted. Existing encrypted identities
are decrypted only when needed to validate an explicit Save. No new encryption
key, external lookup or change to another programme's encryption was introduced.

SA IDs receive 13-digit, citizenship digit, valid birth-date and Luhn checks.
Sex is derived from the ID serial. The year has two digits: the user confirms the
full birth year and can choose the correct century, including centenarians. This
is format validation, not confirmation that Home Affairs issued the document.
Passport/no-document capture supports manual birth date/sex/age. DOB-based age
is recalculated as at the register/report date; an age entered without a birth
date remains manually captured, not a fabricated precise date or birthday.

Sources reviewed: [Department of Basic Education identification/checksum material](https://www.education.gov.za/LinkClick.aspx?fileticket=ainySj4UwBc%3D&mid=10537&portalid=0&tabid=3137)
and [South African TIN/identity format](https://www.oecd.org/content/dam/oecd/en/topics/policy-issue-focus/aeoi/south-africa-tin.pdf).

Duplicate IDs/passports are prevented within a home. Matching normalized name
and DOB identifies duplicates where identity is unavailable; different supplied
documents can distinguish legitimate namesakes. Writes serialize per home and
unique indexes protect repeats/races. Without a verified identity, spelling or
birth-date differences cannot establish conclusively whether two people are the
same; no speculative merge or automatic correction occurs.

## Shared Output

Resident Output reuses partials/output_controls.html, the shared email composer,
ait_output_actions.js, report_output preview signatures/send_report_once,
pdf_render.html_to_pdf_bytes and existing report-table styles. Preview, Print,
Download PDF and Email use the same report builder/document template and signed
preview data. Edits or changed totals require Preview again. Date filters are
disabled because this is the current permanent register.

A4 landscape output contains only the requested seven columns, home name,
as-of date and bold active/expected-contribution totals. Identity numbers and
full dates of birth are excluded. Email uses an explicit recipient and existing
shared mail transport, with a durable nonce reservation before SMTP. Repeated
attempts from the same preview are blocked; uncertain outcomes are reported
truthfully, without automatic retry. No Folder Management integration is added.

## Prepared migration rcm_resident_register_010

Direct parent: rcm_home_profile_009. No unrelated prerequisites are executed.
Source inspection found no existing RCM resident entity. Prepared DDL is in
[migration 010](../migrations/versions/rcm_resident_register_010.py):

- Create retirement_resident, its home/user operator FKs, permanent generated
  reference, encrypted identity/digests, demographics, dates, expected monthly
  contribution/currency/status and edit revision/timestamps.
- Add home-scoped duplicate/reference indexes and validation checks.
- Add the permanent resident identity/deletion guard function and trigger.
- Create retirement_resident_output_email for durable shared-email reservation
  and delivery status. It does not contain a payment/debtor account.

No existing table, user, membership, relationship, home, wallet, credit, order,
payment, subscription or token record is altered/backfilled. No resident count
is wired into historical resident-based token-pricing code. The approved per-home
subscription adapter remains untouched. The revision refuses existing/partial
resident tables/functions, requires PostgreSQL and an explicit
rcm_resident_register_approved attribute, and refuses destructive downgrade.

Execution remains on HOLD. A separately reviewed identity/backup/actual-heads/
exact-plan/pre/post preservation procedure and explicit approval are required.
Do not extend the prepared 009-only command, upgrade all heads or stamp 010.
Until applied, the resident workspace reports its missing schema without showing
false empty records/zero totals or trying automatic schema creation.

## Verification status

Python/Jinja/JavaScript syntax and source/diff review only. No automated tests,
application startup, database access, migration or data import was performed.
Live capture/retrieval, centenarian dates, access isolation, currency display,
PDF rendering/printing and actual email remain unverified pending approved
schema application and live review. PM, ProTrade, Folder Management and other
operational modules remain unchanged. Resident Management is the only new module.
