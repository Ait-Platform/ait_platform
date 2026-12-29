# Antigravity Rules for AIT Platform

## 1. Flask Templates (Critical)
- The base template for this project is named layout.html. 
- NEVER use base.html, with ONE EXCEPTION: The UIP module (app/program_uip) uses its own separate layout architecture and internal UIP pages extend program_uip/base.html.
- For all non-UIP internal pages, ALWAYS use layout.html when creating new templates or modifying existing ones.

## 2. Databases (Postgres Strict)
- There is NO SQLite fallback in this project.
- The platform strictly requires PostgreSQL.
- **Two Database Environment**: The project uses two distinct databases:
  - Remote (Render): it_platform_db (Live tests and real users).
  - Local (Desktop): it_local_db (Where AI agent test scripts execute).
  - **Production changes require explicit authorisation.** Follow [AIT Production Database — Verified Identity and Migration Protocol](#ait-production-database--verified-identity-and-migration-protocol) before production migrations or other database writes. This instruction file does not itself grant production-write approval.
- The connection is managed via the DATABASE_URL environment variable.

## 3. Persistent Disk vs Static Assets
- Static Assets: Any files required for the app to run (like SACE workshop slides, logos, CSS, JavaScript) must be placed in app/static/ and pushed via Git.
- Dynamic Uploads: User uploads must never be checked into version control.
- Current R2 rollout instruction (2026-09-23): deploy R2-first video delivery while preserving Render Persistent Disk as the fallback/master. Do not delete, modify or replace disk videos. Defer individual playback repairs until they are identified in the live application.
- Reading videos: destination bucket is `ait-platform-assets`, prefix `reading_videos/`, public domain https://pub-d9878fa5cbe44074bd45bb83a4376153.r2.dev. Both ordinary Reading and SACE Auditor delivery use R2 first, with read-only fallback to `static/uploads/reading_videos` on remote availability failure. Environment variables `R2_PUBLIC_DOMAIN` and `R2_READING_PREFIX` can override the defaults.
- Prepared local video repairs are not approved for upload as part of this initial deployment. The persistent disk must remain attached. See `docs/r2_disk_migration.md` for findings and outstanding verification.


## 4. Local Project Path
- The canonical local development directory for this project on the primary Windows machine is: D:\Users\yeshk\Documents\ait_platform

## 5. System Architecture (SACE Module)
- **R Page (Reneilwe / SACE Admin Page):** We will design an "R page" for the SACE Admin later. This page will host the Audit Logs (/sace/audit_report). Do not place the Audit Logs button on the participant or evaluator hubs.
- **Provider vs SACE Relationship (Critical Domain Context):** AIT is the *Provider*. We are giving SACE an activity for approval. The activities belong to the Provider (AIT), NOT SACE. SACE is merely an endorsement entity. When naming pages or UI elements, do not frame them as if SACE owns the activity (e.g., use "Provider's SACE Activities" rather than "SACE\'s Evaluation Hub").
- **Facilitator-Participant Sync:** The SACE workshop operates on a strict singleton room design (demo-session-1).
- **State Management:** The Facilitator Dashboard dictates the state (slides, lobby, active). The Participant App strictly polls /sace/workshop/get_state every 1 second.
- **Interaction Logging:** All participant votes (polls, reflections) are securely UPSERTED/INSERTED into the Postgres SaceWorkshopInteraction table. This creates a permanent, crash-proof audit trail for the SACE evaluators.
- **Terminology (Critical):** The physical machine/hardware is the "LITRE Blending Machine". However, the official SACE Provider Activity name is **"I Learn to Read English Using the LITRE Method"**. NEVER refer to the activity as "LITRE Blending Machine" or "Litre Reading" in the UI. Always use the full correct activity name.
- **Auditors vs Evaluators:** When dealing with SACE's endorsement process, always refer to the individuals as "Auditors" (e.g. use "Provisioned Auditors"). You can provide examples of Auditors acting as "evaluators", but the official noun must be Auditors.
- **Auditor Access Codes:** SACE evaluators do not receive emails to log in. The admin generates single-use access codes on the Control Centre and hands them out. Auditors join via /sace/join using these codes.
- **Routing Rules:** 
  - The Participant Check-In is completely separated into /sace/participant/join.
  - The Interactive App (/sace/workshop/interactive) contains NO lobby HTML. If a user hits it without joining, they are bounced back to the join route.
- **Render Deployment Constraint:** Render takes 5-9 minutes to deploy. **Code Freezes** are required before live SACE evaluation demos.
  - **Communication Note:** The user uses the acronym **"wew"** (While We Wait). This means we are waiting 4-9 minutes for Render to deploy. During a 'wew' phase, we look forward and plan what to do next without writing any code. 



## 6. Payment Portal
- Paystack is AIT's sole target payment portal.
- Do not introduce or extend Yoco, PayFast, Stripe or any other payment provider.
- Existing non-Paystack integrations are legacy technical debt. Remove them only through separately tested cleanup after confirming no active dependency.
- When creating subjects or modifying payment constraints, ensure processor_default uses paystack.


## 7. Template & UI Layout Rules
All templates must strictly follow this Tailwind format:
1. **Base Layout**: Must {% extends 'layout.html' %}.
2. **Tile Container**: All content must be inside a central tile/card (e.g., a white div with shadow and rounded corners).
3. **Color Strip**: The top of the tile must have a color strip matching the subject/welcome page color.
4. **Row 1 (Header)**: The title must be on the left, and a Back button on the right.
5. **Row 2 (Actions)**: Any other primary action buttons should be in row 2, right-aligned.
6. **Flash Messages**: Flash messages MUST be rendered *inside* the tile content area, not outside it.
7. **Forms & Textboxes**: All textboxes must have clear outlines (order border-slate-300) so the user sees where to type.
8. **Autofocus**: The cursor must automatically focus on the first textbox (utofocus attribute).

## 8. Architectural Decision Making
- Always default to the industry best-practice architectural approach. Do not present multiple options to the user if one is clearly the standard best practice; just implement the best practice and explain why.


## 9. Certificates & Post-Test
- **NEVER** build custom HTML certificates for download.
- **ALWAYS** use the standardized _generate_certificate_pdf and _email_certificate_pdf functions (e.g., from pp.subject_reading.routes) to generate the official AIT PDF and email it to the user.
- **Email Delivery:** Instead of direct download buttons, provide a form where the user can confirm/enter their email address to have the certificate sent to them.

## 10. Strict UI Adherence
- **CRITICAL:** Re-read and strictly follow Rule 7 for all new templates. Do not deviate with custom Tailwind structures (e.g., placing titles outside the main tile, or skipping the back button row). 


## SACE Audio Generation Guidelines
When generating TTS (Text-to-Speech) audio for SACE Endorsement slides or modules:
- STRICT DICTATION ONLY.
- Do NOT add conversational narrative, filler words, or extra commentary (e.g., "Welcome to...", "As you can see...").
- The audio must be a 1:1 reading of the slide content.


## Program-first delivery / park unrelated infrastructure

AIT contains legacy and cross-program technical debt. Keep program work focused on getting that program operational and deployable end-to-end. Document unrelated migration, startup, schema and infrastructure issues as **PARKED** debt in this file or the appropriate project documentation. Do not expand into platform-wide cleanup unless an issue directly prevents safe testing or deployment. Prefer the smallest safe isolation/workaround; never silently modify another program to make the current one work. Preserve discovered blockers for later work. Success means working programs, not eliminating all historical debt first.

**PARKED STARTUP SAFETY:** `create_app()` contains automatic database mutation/maintenance blocks outside the existing `SKIP_AUTO_MIGRATE` guard, including unrelated Mech Shops, CRM and SPV maintenance. This needs a dedicated startup-safety cleanup later. Do not broaden Retirement work into it unless unavoidable for safe deployment. Use an isolated Retirement test context to avoid those startup mutations.


### Database Credential Source of Truth

- Use the Render service's assigned `DATABASE_URL` for production work. The current
  Render PostgreSQL resource configuration is the authority for credentials.
- Never obtain production credentials from maintenance or diagnostic scripts,
  scratch files, Git history or hard-coded connection strings.
- Local `.env` is intentionally local and points to `ait_local_db`. Do not replace
  it with the production URL or permanently store production credentials there.
- If external production access is separately required and authorised, obtain
  its connection configuration from the current Render PostgreSQL resource.
- If authoritative connection configuration is unavailable, stop and access the
  current Render resource configuration; do not fall back to historical scripts
  or repeatedly request the identity parameters already recorded here.
- Historical retirement preflight notes recorded a failed login using an obsolete
  connection configuration. Those historical login assumptions must not override
  the verified session/login and effective-role identities recorded below.
- Legacy credential references in maintenance, diagnostic and scratch scripts
  remain PARKED debt. They are not credential sources; their cleanup is separate.

## AIT Production Database — Verified Identity and Migration Protocol

Verified on **27 November 2026**. This protocol applies across **all AIT
programmes**. These are verified identity parameters, not credentials or standing
permission to modify production.

| Parameter | Verified value |
| --- | --- |
| Hosting platform | Render |
| Database hostname | `dpg-d4bkqsf5r7bs73989ia0-a` |
| Database name | `ait_platform_db` |
| Session/login user | `aitplatformdb_retirement` |
| Effective database role | `ait_platform_db_user` |
| Active role | `ait_platform_db_user` |
| Schema | `public` |
| Port | `5432` |
| PostgreSQL version at verification | 18.3 |

### SQL editor versus deployed service connection - 11 December 2026

The user confirms that the deployed AIT service's Render Shell diagnostic, using
its assigned DATABASE_URL, matches every connection identity recorded in the table
above. This confirmation is user-reported; the agent did not independently connect
to production. The user also confirms that the production backup is complete.

A separate SQL editor session reported session_user aitplatformdb_7r78_user while
current_user and the active role were ait_platform_db_user. The Render connection
settings displayed username ait_platform_db_user. These observations describe
different connection contexts; matching an effective role alone does not establish
the deployed service's login identity. Do not substitute the SQL editor login or
resource-displayed username for the independently checked service session/login
user. Use the deployed service's assigned DATABASE_URL and verify its configured
hostname, actual driver hostname, session_user and current_user together. Retain
the existing service identity guards; do not use SET ROLE to make them pass.

For protrade_dynamic_prices_026, a copy-and-paste Render Shell command is supplied
for the user's manual execution from the deployed repository root. It must verify
the actual Alembic plan across all recorded heads, allow only this revision, apply
DDL and revision tracking in one transaction, preserve existing price data and
unrelated heads, and verify the committed schema. Production execution and success
remain pending until its output is reviewed. No production migration was executed
by the agent and no full regression was run as part of this documentation update.

### Independent production identity verification ? 15 December 2026

For the explicitly authorised Almond project 1 / shop 8 working-cost reset,
independent read-only checks in the authenticated deployed Render service shell
matched the configured hostname/database/login and actual driver hostname, plus
all runtime session/login, effective role, active role, schema and port values in
the verified identity table above. All recorded Alembic heads resolved through the
repository ancestry and included geometry 027. No role, credentials, connection
settings, schema or migration revisions were changed.

### Explicit PM debtor lifecycle execution exception - 1 December 2026

The user explicitly authorises production execution of pm_debtor_lifecycle_001 only
against the reviewed deployed commit df636af8f0e8388f9b18d70ba86f1461ad606d07.
The separate restored-database rehearsal is explicitly waived for this execution.
Record its status as NOT PERFORMED / USER-APPROVED EXCEPTION, never as a passed
rehearsal. The user confirms backup 2026-12-01T03:45Z.dir.tar.gz, two additional
available backups and seven-day recovery coverage. Retain every database identity,
source/ancestry/preflight, single-transaction, rollback and pre-commit verification
guard. Do not introduce another approval or rehearsal gate for this authorised plan.
This exception is limited to this revision/plan; the general protocol is unchanged.
The self-contained command is docs/pm_debtor_lifecycle_execute_authorised.sh and
records the approval/exception in its execution output. **Production completion
recorded (1 December 2026):** The user confirms production migration
`pm_debtor_lifecycle_001` has been successfully committed and verified. **Do not
rerun `pm_debtor_lifecycle_001`.** RCM, Folder Management, ProTrade and unrelated
functionality remain on HOLD.

### Payment Arrangements production completion — 27 December 2026

**Completed and verified; database work is closed. Do not rerun the schema
migration or reconcile its tracking again.** Initial desktop preparation stopped
before connecting because its DATABASE_URL was a local file URL and no Render
browser/connector access was available. The user subsequently ran the guarded
commands in the deployed Render Shell. The agent reviewed the supplied read-only
output: configured/driver hostname and runtime database, session/login user,
effective/active role, schema and port matched the recorded identities above.
That output reported PostgreSQL 18.7 and verified_at 2026-12-27 04:56:10 UTC.
No identity guard, credential, role, grant or connection setting was changed.

The user confirmed a completed production backup dated 27 December 2026. The user
executed the reviewed schema SQL; supplied post-schema output confirmed the
capture_terms JSONB column, NOT NULL and empty-object default, and both validated
constraint definitions matched the reviewed migration. The revised constraint
permits the confirmed three-instalment agreement with final instalment R2,225.70.
The original arrangement values, payments and audit history were preserved.

Following explicit tracking-only authorisation, the user reports both execution
and separate read-only verification succeeded: exactly one Alembic row changed
from pm_muni_manager_unique_001 to pm_arrangement_capture_002. All unrelated heads
were preserved. The schema migration was not rerun during reconciliation. Final
preservation results are user-confirmed: 2 arrangements, 0 payment records and
3 audit records unchanged; all preservation fingerprints match. The agent reviewed
the detailed post-schema output; final reconciliation success is recorded from
the user's completion report, not an independent agent database connection.

The applicable revision is now **pm_arrangement_capture_002 — APPLIED**. No further
database changes, upgrade-heads, stamping, resets, record changes or automated
testing are authorised by this closure. All unrelated HOLDs remain.

Only live form verification remains outstanding: Almond → Utilities → Payment
Arrangements → Edit, then refresh. With the verified column present, the database
warning should disappear and expanded capture should become available. Do not
claim successful live form retrieval, capture, Save or refresh persistence until
observed. The confirmed agreement uses Consolidated / 50% Debt Write-off; retain
its municipality-stated amounts and deliberate Save workflow. Updating this
closure record does not itself capture or save that agreement.

### Mandatory migration protocol

1. Use the Render service's assigned `DATABASE_URL`.
2. Do not request database identity details repeatedly when the verified
   information is already recorded here. Use read-only runtime checks to verify
   the recorded identity. A mismatch must stop the operation for review; do not
   silently substitute another identity or weaken a guard.
3. Independently verify `session_user` and `current_user`. Their difference is
   expected: the session/login user and effective role have distinct identities.
   Also verify the database, active role, schema and port against the recorded
   values. Do not issue `SET ROLE` merely to make an identity guard pass.
4. Verify both the configured hostname and the actual driver connection hostname.
5. Treat differences between DNS addresses and PostgreSQL backend IP addresses
   as informational diagnostics. Render's private network addresses may differ;
   IP equality must not be a blocking identity assertion. When parsing PostgreSQL
   inet text containing a prefix, use `ipaddress.ip_interface(value).ip`.
6. Do not hardcode transient IP addresses as permanent identity guards.
7. Verify migration ancestry across all existing Alembic heads, including
   `down_revision`, `depends_on` and merge ancestry. A programme's applied
   revisions can be ancestors of a head named for another programme. Do not
   infer unapplied migrations merely from the absence of a programme-named head.
8. Verify the effective role's necessary migration permissions and physical
   schema compatibility. Check ownership rights where DDL requires them, plus
   relevant table, reference and sequence privileges. Permission or schema
   failures stop execution; changes to roles, grants or Render configuration
   require separate authorisation.
9. Confirm a recoverable production backup before executing migrations.
10. Obtain explicit authorisation for the production migration plan, including
    every outstanding prerequisite, before executing production migrations.
11. Preserve unrelated migration heads. Use the explicitly authorised target;
    do not use a blanket `upgrade heads` or stamp past an unexplained mismatch.
12. Execute migrations transactionally where supported and verify the results,
    including the resulting heads, required schema and preservation of existing
    data. Avoid application startup maintenance when running migration tooling.

**Deployment coordination:** Application deployments requiring database schema changes must be coordinated with their required migrations to prevent production schema incompatibility.

The PostgreSQL version above records the verification date's version; evaluate
compatibility if it changes rather than treating that snapshot as a permanent
version pin.

Never store database passwords, complete connection strings or other credentials
in repository documentation. Do not print credentials into reports or logs.

This protocol does not authorise production writes or lift programme scope holds.
**Folder Management remains on HOLD.**


## Permanent reusable AIT global modules

AIT programmes must reuse these global modules rather than develop competing
programme-specific implementations. Registration does not lift a module's HOLD.

| Global module | Canonical standard / development record |
| --- | --- |
| Folder Management | [Deferred centralised Folder Management](#deferred-centralised-folder-management); remains on HOLD |
| Output and Email | [Mandatory Global Output and Global Email architecture](#mandatory-global-output-and-global-email-architecture) |
| Franchise | [Mandatory Global Franchise Management standard](#mandatory-global-franchise-management-standard) |
| Global Pricing Engine | [Permanent module and progress register](#global-pricing-engine) |

## Mandatory Global Output and Global Email architecture

### Global Output

Global Output must provide a common, reusable interface for generating, viewing
and distributing current documents across all AIT programs.

The mandatory interface is:

- Header: Program Output with a Back button.
- Row 1: Program-specific entity selection, Category and Report/Document.
- Row 2: By Month, Date From, Date To and Preview, with Preview right-aligned.
- Row 3: Print, Download PDF and Email, right-aligned.
- Document preview immediately below these controls.

Selection fields must adapt to the calling program. Disable irrelevant date
controls. Preview, Print, Download PDF and Email must use the same document
content. Download PDF must use normal browser downloads without directory
authorisation. Email must invoke the Global Email module. Historical financial
documents must retain their original values. Right-align numeric columns and
preserve program-specific permissions and data isolation.

Use one reusable Output framework across AIT. Individual programs supply their
own document types, selection parameters, data and report-generation logic.
Avoid duplicating Output interfaces and common processing logic. Global Output
must remain independent of Global Folder Management and Franchise. Future folder
integration must not interfere with existing Output functionality.

### Global Email

The successfully live-tested ProTrade Email behaviour is the mandatory functional
standard for all AIT programs. The Global Email module must provide:

- An editable default recipient, subject and message.
- The selected PDF attachment, Send and Cancel buttons.
- Duplicate-send protection and clear success and failure messages.
- Support for documents that do not require a debtor.
- Reusable invocation from Global Output and, eventually, Global Folder Management.

A recipient override applies only to that email; it must not change the registered
contact. Preserve authentication, ownership, CSRF validation, attachment validation
and truthful uncertain-delivery messages. Individual programs must not develop
separate email senders where the Global Email module can be used.

### Current implementation and deferred centralisation (27 November 2026)

The standard above is mandatory architecture, not a claim that full centralisation
already exists. ProTrade currently owns `templates/program_mechanic/output.html`,
`app/static/js/protrade_output.js` and `app/protrade_output.py`. PM owns its separate
`templates/program_billing/utilities_output.html`, `pm_utilities_output.js` and
utilities Output/report adapters. Their selection, preview, printing, download,
email invocation and receipt orchestration remain program-specific.

Already shared are `templates/partials/email_composer_fields.html` (used by
ProTrade and other email pages), `app/utils/mailer.py` including
`send_standard_report_email`, and the HTML-to-PDF renderer in
`app/utils/pdf_render.py`. PM Utilities Output currently calls `send_pdf_email`;
ProTrade calls `send_standard_report_email` from that shared mailer module.
These shared pieces are not yet one complete Global
Output/Email controller. Future authorised centralisation should extract the
common Output interface and action handling and reusable Email invocation,
validation, duplicate-send/status lifecycle, while retaining program-specific
report adapters, permissions, snapshots and durable receipt associations.
Preserve the working ProTrade and PM workflows; this documentation does not
authorise broad refactoring, PM changes or Folder Management development.

AIT token charges must ultimately be configurable through Admin Hub. Consultants
remain responsible for setting their own customer charges. Do not publish fixed
AIT charges, suggested customer prices or operator remuneration arrangements in
ProTrade Help. This rule does not authorise changing the token charging engine,
wallet functionality or Paystack integration.

## Mandatory Global Franchise Management standard

Franchise Management is a global AIT module alongside Global Output, Global Email
and Global Folder Management. Franchise development and rollout are authorised
from 27 November 2026. Folder Management remains on HOLD; this authorisation does
not change any programme's financial, professional or regulatory permissions.

- Participation is open and voluntary for every registered AIT user. The Bridge
  Franchise tile opens registration for a new participant and the existing
  Franchise Dashboard for an existing participant.
- Register once using the existing AIT account, a simple profile and explicit
  acceptance of the applicable AIT terms and Franchise participation conditions.
  Record acceptance version, actor and timestamp in the existing audit history.
  Allocate the existing unique registration number and activate immediately.
- No invitation, applicant screening, Admin approval or manual activation is a
  prerequisite. Legacy invitation and review records remain preserved; historical
  decisions, issued numbers and audit history must never be rewritten on entry.
- One franchisee identity may participate across ProTrade, educational programmes,
  Property Management and future programmes. Reuse existing programme entry and
  licensing mechanisms; registration does not automatically grant programme
  enrolment, professional accreditation, regulatory approval or SACE delivery
  authority. SACE application outcomes do not govern Franchise registration.
- Administration is database-driven: retain one registration per account, unique
  numbers, client ownership and isolation. Admin Hub provides visibility of profile,
  status and history, with audited suspension and reinstatement as exceptions.
  Suspended participants must not reactivate themselves by submitting Register.
- Use trust-based registration with administrative accountability. Do not create
  Franchise-specific environment activation switches. New self-registration works
  with AIT's existing shared secure application configuration; no Franchise-specific
  Render setting is required. Preserve optional legacy PII decryption keys for
  existing ciphertext and legacy invitation configuration where still retained;
  these are compatibility/security data, not activation switches. Never remove
  keys required to read existing encrypted records.
- Reuse `franchise_registration`, its preserved number sequence and audited status
  model. Internal legacy `Approved` represents active registration, not a manual
  approval prerequisite. Suspension/reinstatement remain audited history events.
  Preserve existing educational `FranchiseLicense` records and programme access.
- Do not introduce fixed franchise fees, commissions or remuneration. Future
  commercial controls must be configurable through authorised administration.
  Existing historical earnings remain read-only at their original saved values.

All Global Franchise Management tables must use the `franchise_` prefix. The
forward-only `franchise_registration_002` migration renames
`ait_franchisee_registration` to `franchise_registration` without rebuilding it.
Preserve all existing rows, IDs, numbers, registration dates, ciphertext, audit
history, constraints, indexes, grants, relationships and sequence values. Published
migrations remain immutable. The application supports the physical legacy name
until the separately authorised rename is applied; it never creates or migrates
tables during registration.

New registration and profile writes use versioned encryption derived from AIT's
existing secure shared application configuration. No Franchise-specific Render
variable is required for new registration. Original untagged ciphertext remains
readable with its original legacy key; preserve that key for legacy reads and
never silently replace it, rotate existing ciphertext or claim encrypted data can
be recovered without the key. Malformed legacy configuration must not gate a new
shared-key registration. Retain duplicate email/account/number protection and
report field, terms, CSRF, duplicate or database-permission errors clearly. Do not
announce registration success before commit. Trust first, accountability
thereafter: one registration per AIT user, automatic activation and audited
administrative suspension/reinstatement; programme-specific regulatory
requirements remain separate.

### Simplified Franchise registration and editing (28 November 2026)

- Do not collect an SA ID number in registration or editing. There is no identity
  checksum validation, mandatory identity value, identity digest generation or
  duplicate identity check. Never fabricate placeholder identity data.
- Do not display an email textbox or accept an email value from a posted form.
  On every successful registration/profile Save, use the authenticated user's
  existing normalised AIT account email and stable user ID. Changes to that AIT
  account itself remain outside the Franchise form.
- Retain full name, cellphone, encrypted residential address, optional occupation
  and explicit terms acceptance for once-off registration. Activate automatically,
  allocate a unique franchisee number, enforce one registration per AIT user and
  show the committed record immediately in the Franchise Register.
- Preserve historical encrypted identity data and digests byte-for-byte. Keep the
  historical columns and authorised administrative viewing; neither registration
  nor editing may decrypt, clear, replace or validate those identity values.
  Preserve numbers, original registration dates, history, ownership and suspension.
- The approved forward migration `franchise_registration_003` removes the
  identity NOT NULL conditions from `ck_franchisee_submitted` and removes only the
  obsolete identity-digest unique constraint/index. User/email/number uniqueness,
  foreign keys and all other constraints remain. No existing record is rewritten.
- Revision 003 follows the separately authorised 002 rename. Do not modify the
  published migrations or execute either in production without explicit approval
  and the recorded identity/backup/transaction protocol. Until the required schema
  is present, show a clear pending-migration message and prevent a new registration
  from submitting values that the old identity constraint would reject.
- Preserve old invitation records/URLs, but direct profile entry through the
  authenticated account-based form. No anonymous form or posted email may choose
  the account receiving a registration.

No franchise licence, invitation, allocated seat or prior approval is required
for Global Franchise registration. `franchise_license` currently has a separate
educational dependency in `/franchise/dashboard` and
`/franchise/register_students`: it binds subjects and controls student enrolment
seat allocation. Preserve that table, fields, routes and existing records pending
a separately authorised educational licensing review. Global Franchise does not
query or require it for registration or its Available Programmes interface.

### Franchise dashboard business activity (28 November 2026)

- For registered franchisees the menu contains only **Available Franchise
  Programmes | Client Register | Output** as three equal-width buttons. Retain
  Register for unregistered participants
  and retain the saved Franchise Register with profile Edit. Remove Earnings and
  ProTrade operational dashboard interfaces, preserving all underlying earnings,
  financial records, registration and administrative functionality.
- Available Franchise Programmes is an explicit Franchise offering list, currently
  **ProTrade only**. Do not populate it from the general AIT subject catalogue,
  personal enrolments or educational seat licences. Further programmes require
  separate authorisation; this listing does not grant operational access.
- Client Register is a read-only business activity summary, never a second
  operational dashboard. Show one row per owned ProTrade shop with Client / Shop,
  Trade, Quotations, Invoices, SOAs and Tokens Used; right-align numeric columns
  and show a bold TOTAL row. Do not provide Open buttons or programme navigation.
- Count completed quote/invoice/SOA receipts in `protrade_document`; exclude drafts,
  previews and repeat access to the same receipt. Sum original recorded `tokens`
  across all shop receipts, including BOQ section charges, without applying current
  tariffs. Make the recorded-receipt basis visible; do not invent counts or charges
  for historical documents lacking receipts. Preserve all historical records.
- Independently scope receipts and shops to the authenticated franchisee's stable
  AIT user ID. Keep same-named shops separate and exclude orphaned, unassigned or
  mismatched-owner receipt associations. Empty shops show zero activity; missing
  clients and inactive/suspended registrations show meaningful messages. Viewing
  this summary must never generate documents, debit tokens or write financial data.
- Folder Management and country-based architecture remain on HOLD.

### Franchise Output (28 November 2026)

- Keep existing Dashboard font sizes; use dark slate text for headings, helper
  text, form values and tables. Retain semantic error/success indications.
- Franchise Output follows the AIT three-row standard: owned franchisee, Category,
  Report / Document; By Month, Date From, Date To and right-aligned Preview; then
  right-aligned Print, Download PDF and Email. Client Activity Report is cumulative,
  so date controls are disabled. Preview is immediately below these rows.
- Use the same `client_activity()` adapter for Client Register and the report,
  including original token values, exact totals and strict user/shop isolation.
  Include franchisee name, number and report date; right-align numeric columns
  and make the TOTAL row bold. Never deduct tokens or change activity records.
- Reuse `partials/output_controls.html`, `ait_output_actions.js`, the shared
  `report_output.py` preview/email helpers, existing HTML-to-PDF renderer, shared
  email composer fields and `send_standard_report_email`. This is incremental
  shared-component reuse, not a claim that PM and ProTrade controllers are fully
  centralised. Preserve their workflows; future programme adapters can consume
  these controls and helpers without duplicating transport code.
- Bind previews to authenticated user, registration and a signed data digest with
  a 30-minute expiry. Reject changed report/profile data before export/send and
  require a new Preview. Render the same report template/date for preview, print,
  PDF download and attachment. Downloads use the browser normally, with no folder
  permission requirement. No Folder Management integration is authorised.
- Reuse the registration's existing append-only audit history to reserve email
  attempts under a row lock before SMTP. Record nonce and outcome only; preserve
  all existing history. The durable reservation blocks repeated submissions of
  that preview across workers, including uncertain delivery or outcome-save
  failures. Editable recipient, subject and message apply only to the send;
  never change registered contact details. No new schema is required.
- Only the Output route permits same-origin action scripts; sensitive profile
  forms retain their script-disabled CSP. Require current active registration,
  ownership and CSRF for email. Transport acceptance is not inbox delivery.

## Deferred centralised Folder Management

AIT must have a centralised Folder Management module responsible for folder selection, authorisation, accessibility verification, replacement, automatic subfolder creation, document saving and historical document retrieval. Individual AIT programs must consume this shared module rather than maintain independent implementations.

ProTrade Folder Management is temporarily suspended: hide Folders in all ProTrade
menus and Save Report in Output. Preview, Print, Download PDF and the standardised
email sender operate independently of local folder registration or authorisation.
Preserve existing folder code, records, registered handles and historical documents.
Property Management and its existing Folder Management remain unchanged.
Folder Management development remains on HOLD; this requirement
does not authorise implementation of the centralised module.

**Historical exception (revoked 27 November 2026; retained for reference):** ProTrade may provide Main
Directory selection, read/write verification and explicit replacement, and create
`registered program / consultant / newly registered shop / Invoice, Statement`
through the existing shared directory store and owner markers after successful
shop registration. Do not backfill existing shops or create Quotes separately.
Output saving and broader Folder Management remain suspended. Do not modify PM
workflows, PDF operations, email or historical retrieval for this exception.

### Unresolved ProTrade Windows directory failure - HOLD

Live Windows testing failed again at commit `948f064a`. Earlier diagnostics
(`3baf2fe6`) confirmed successful server authorisation, IndexedDB handle retrieval,
shop ownership validation and lock acquisition, then stalled at
`Shop creation: query main-directory permission` for at least 165 seconds while
the creation lock remained held. The `948f064a` bounded-permission and
fresh-registration recovery changes passed automated tests but did not resolve
the reported live failure. An obsolete registration was investigated; its causal
role and the underlying Windows/browser failure remain unconfirmed.

All ProTrade Folder Management is now suspended, including Main Directory,
legacy folder routes, automatic folder creation during shop registration,
automatic permission checks and diagnostic processes. Shop registration must
return to its normal workflow without directory selection or authorisation.
Retain Preview, Print, Download PDF and Email independently. Preserve all folder
code, diagnostic findings, records, registered browser handles and historical
files. Do not clear registrations or delete, migrate or rewrite existing folders.
Property Management is unchanged. Folder Management remains on
HOLD until explicitly authorised to resume; the historical exception above no
longer authorises execution or development.

## Permanent filesystem and template naming conventions
- Legacy subjects use the `subject_` filesystem/template prefix.
- Programs use the `program_` filesystem/template prefix.
- All new standalone programs must follow `program_<slug>`.
- Public URLs, `auth_subject` slugs, database table names and business identities do not need the filesystem prefix.
- UIP and Retirement retain `/uip`, `/retire`, `uip_bp`, `retire_bp`, existing catalogue slugs, tables and business behavior.


## RCM / UIP — FROZEN AUTHORITY, ONBOARDING AND COMMERCIAL ARCHITECTURE

======================================================================
1. COMMON PLATFORM RULE
======================================================================

AIT authentication establishes user.id only.

Each program independently establishes:

    program-specific authority
        ↓
    organisation relationship
        ↓
    relationship / role
        ↓
    permissions/functions
        ↓
    working context
        ↓
    dashboard

Do not treat authentication itself as organisation membership or role authority.

UIP and RCM remain separate business domains and must not share business
organisation, membership, role, entitlement or operational records merely
because their UI concepts are similar.

======================================================================
2. ORGANISATION-FUNDED COMMERCIAL MODEL
======================================================================

RCM and UIP are organisation-funded programs.

RCM:
    The retirement home organisation pays for RCM.
    Example:
        Archoney House
        Samaritan Home

    Residents, nurses, staff, family/representatives and other individual
    users do NOT individually purchase RCM.

UIP:
    The UIP organisation pays for UIP.

    Ratepayers, elected members, staff, providers and public users do NOT
    individually purchase UIP.

Commercial entitlement must remain distinct from individual membership,
relationship, governance authority and role.

Paystack is AIT's approved payment processor where payment is required.

======================================================================
3. RCM ORGANISATION MODEL
======================================================================

RCM = Retirement Centre Management.

RCM is the AIT program.

Archoney House, Samaritan Home, etc. are client organisations operating
inside RCM.

An owner creates/registers their retirement home inside RCM; they do not
"create RCM".

One AIT user may belong to multiple retirement homes.

All relationships, roles, permissions and operational data are home-specific.

No data or authority may leak between homes.

======================================================================
4. RCM FIRST FORK
======================================================================

After About:

    HOW WILL YOU USE RETIREMENT CENTRE MANAGEMENT?

        OWNER / ORGANISATION ADMINISTRATOR
            → create a NEW retirement home

        OTHER
            → person belongs to or requires authorised access to an
              existing retirement home

This is a relationship/onboarding fork, not final operational role selection.

An Other user must never gain home-creation authority merely because no home
currently exists.

======================================================================
5. RCM WAITING ROOM = PERMISSION
======================================================================

RCM Waiting Room means:

    "I am waiting for permission to enter a retirement home's private
     digital environment."

Frozen waiting-user discovery information:

    - confirmed AIT name / recognisable preferred name
    - retirement-home name if known, optional free text
    - explicit consent to limited discovery by authorised RCM home admins

Do NOT require locality merely for discovery.
No access code is required for this initial mechanism.

A waiting user may exist before any retirement home has been created.

Example:

    Mary → Other → Waiting Room

Later:

    Graham → creates Archoney House
    Joanne → creates another home

Authorised home management may discover Mary.

Graham:
    "Not ours"
        → applies to Archoney House only.

Joanne:
    approves Mary
        → establishes permission/association with Joanne's home only.

One home's denial must never globally reject Mary from RCM or affect another
home's decision.

"NOT OURS" RECONSIDERATION - FROZEN:

A retirement home may explicitly reconsider its own previous "Not ours"
decision through an authorised action, provided the waiting user still
consents to discovery at the time of reconsideration.

The original decision remains permanently auditable. Reconsideration appends
history; it never overwrites history. Editing Waiting Room information does
not automatically reopen a home's decision.

Each home's decisions remain private and independent. "Not ours" is never a
global denial. Reconsideration grants no relationship, role or operational
permission beyond the home association being approved.

RCM WAITING ROOM / HOME ASSOCIATION — FROZEN
======================================================================

1. retirement_waiting_user

RCM Waiting Room identity exists independently of any retirement home.

One authenticated AIT user has at most one current RCM Waiting Room identity.

It contains only the limited discovery information already frozen:

- authenticated user identity;
- confirmed/recognisable preferred name;
- optional retirement-home name clue;
- discovery consent;
- appropriate consent/update timestamps.

It has no retirement_organisation dependency.

The optional home name is a clue only and establishes no authority or
association.

2. Discovery consent

Discovery consent controls whether authorised retirement-home management may
discover/review the Waiting Room user through the discovery process.

Withdrawal of discovery consent:

- removes the user from further discovery;
- prevents new discovery-based approval/reconsideration while consent is absent;
- does NOT delete the Waiting Room audit/history;
- does NOT revoke an already-approved home association;
- does NOT revoke an independently established relationship, role or authority.

Association revocation, relationship withdrawal and role withdrawal are
separate authority processes and must never be inferred from discovery-consent
withdrawal.

3. retirement_membership final meaning

retirement_membership is the durable:

    person
       ↕
    retirement home

association identity.

Preserve:

    UNIQUE(organisation_id, user_id)

Membership existence alone grants NO operational authority.

Do not create a second permanent person-home association entity.

4. Home-association approval

Home permission is represented independently of the legacy operational
membership lifecycle.

Add explicit positive association approval facts to retirement_membership:

    association_approved_at
    association_approved_by_user_id

These fields represent:

    "This retirement home has approved this person's association with the home."

They do NOT represent:

- Staff;
- Resident;
- Family / Representative;
- staff role;
- operational permission;
- dashboard entitlement;
- commercial entitlement.

For a NEW Waiting Room approval:

- create/reuse the unique person-home membership as appropriate;
- populate association approval facts;
- leave legacy status NULL for a new association-only row;
- leave requested_role_id NULL;
- leave approved_role_id NULL;
- append the immutable association-review event;
- commit association approval and audit event atomically.

NULL legacy status is NOT a new business status.

It means the legacy operational membership lifecycle is not being used for
that association-only row.

Do NOT call or display it as:

    associated
    incomplete
    access_setup_incomplete

or another invented lifecycle state.

5. Legacy coexistence

Existing legacy membership IDs, statuses, role assignments, review fields and
history must be preserved.

Stage 2 discovery approval must not silently alter:

    pending
    active
    denied
    disabled

legacy operational decisions.

Existing operational gates remain in place during Stage 2.

Association-only membership therefore does NOT gain operational access.

Where trustworthy historical evidence supports association approval, controlled
backfill may record it.

Never fabricate historical reviewer identity or approval dates.

Where evidence is insufficient, preserve the legacy row and require later
explicit reconciliation.

6. retirement_association_review

retirement_association_review is immutable home-specific audit/history.

It records:

- home;
- Waiting Room/person identity;
- decision;
- authenticated reviewer;
- timestamp;
- decision/reconsideration history and required concurrency/version data.

It is NOT the source of operational authority.

An approval event and the durable membership association approval must commit
atomically.

"Not ours":

- creates no membership merely because of rejection;
- applies only to that home;
- remains auditable;
- hides/resolves the candidate for that home's normal unresolved discovery;
- does not affect another home's discovery or decision.

Explicit reconsideration is permitted while discovery consent exists.

Reconsideration appends history and never overwrites the original decision.

7. Stage boundary

Stage 2 establishes only:

    Waiting Room identity
        ↓
    limited discovery
        ↓
    home-specific decision
        ↓
    durable approved person-home association

Stage 2 does NOT establish:

    relationship
    staff role
    operational permission
    Acting-as context
    commercial entitlement

Those remain later stages.

======================================================================

======================================================================
6. RCM INITIAL OWNER AUTHORITY
======================================================================

An authenticated user may create a NEW RCM organisation through the Owner path.

The authenticated Register Home action identifies the founding administrator.
Do not require an authority-declaration checkbox or claim legal/statutory
certification. New commercial registration completes only after the required
verified token purchase has been credited to the home.

That establishes the creator as founding Organisation Owner/Admin.

This is authority within RCM.

It is NOT AIT certification of legal ownership of the physical retirement
home.

Entering the same or similar name must never permit takeover of an existing
RCM organisation.

MULTIPLE FOUNDED HOMES - FROZEN:

The same authenticated AIT user may found more than one RCM retirement-home
organisation. Each NEW home follows its own commercial registration and
verified initial token purchase; balances and history belong to that home.

Example:
    Graham -> Archoney House -> founding Owner/Admin
    Graham -> Second Home -> founding Owner/Admin

This does not permit name-based takeover, claiming, merging or access to an
existing RCM organisation.

UNIQUE(retirement_organisation.owner_user_id) and route assumptions that an
owner can create only one home are NOT part of the target architecture.

Existing organisation IDs, membership IDs and review history must be preserved
when implementing this decision. This records design only; it does not itself
authorise application or schema changes.

======================================================================
7. RCM RELATIONSHIP THEN ROLE
======================================================================

After a home approves a person:

    Home permission
        ↓
    Home relationship
        ↓
    Operational role where required
        ↓
    Permissions/functions
        ↓
    Dashboard

Frozen high-level relationships:

    STAFF
        → requires explicit operational role(s)

        Examples:
            Facility Manager
            Nurse / Care Staff
            Administration / Reception
            Finance
            Kitchen / Catering

        One Staff relationship may hold multiple explicitly assigned roles.

        Do not manufacture combined roles or choose a "highest" role.

    RESIDENT
        → legitimate relationship in its own right
        → does not require an invented staff role

    FAMILY / REPRESENTATIVE
        → legitimate relationship in its own right
        → appropriate resident association and authorised scope must later
          be established
        → family connection alone does not grant resident-data access

A person may hold multiple independently authorised relationships within the
same home.

Example:

    Mary → Archoney House
              ├── Staff → Nurse / Care Staff
              └── Family / Representative

Changing/removing one relationship must not automatically alter another.

"Approved, access setup incomplete" is currently a BUSINESS CONDITION only.
Do not prematurely encode it as a prescribed database status.

STAGE 3 AUTHORITY - FROZEN:
Withdrawing Staff atomically closes every active role assignment beneath that
Staff grant. Preserve all history and leave Resident and Family / Representative
unchanged. Regranting Staff never revives old roles; explicitly grant roles again.
Current authority comes from unwithdrawn relationships and, for Staff, unwithdrawn
role assignments. Immutable authority events provide audit/concurrency evidence,
never current authority through event replay.
Owner/Admin authority is separate from Staff and implies no operational role.
Legacy active Staff authority requires evidenced migration before cutover.
Unresolved authority blocks cutover. Preserve all legacy fields/history; never
fabricate historical authority. Pending/denied/disabled rows are not automatically
authorised. After cutover, legacy approved_role_id cannot grant Staff authority.

======================================================================
8. RCM MULTIPLE HOMES AND WORKING CONTEXT
======================================================================

Relationships and roles belong to the home relationship, not globally to
user.id.

Example:

    Mary
      ├── Archoney House
      │      Staff → Nurse / Care Staff
      │      Family / Representative
      │
      └── Samaritan Home
             Staff
               ├── Nurse / Care Staff
               └── Facility Manager

Valid RCM working context:

    Home
      +
    Relationship
      +
    authority required by that relationship

Entry rule:

    one valid home
        → enter it automatically

    multiple valid homes
        → ask which home

Within selected home:

    one valid relationship
        → enter it automatically

    multiple valid relationships
        → ask "Acting as"

Multiple Staff roles inside one Staff relationship do NOT create another
identity-selection step.

The Staff dashboard may expose functions from all explicitly assigned Staff
roles without inventing a combined role or "highest" role.

Pending/incomplete relationships are not usable working contexts.

======================================================================
9. RCM CONTEXT ISOLATION
======================================================================

Every operational request must remain explicitly bound to:

    retirement home
        +
    relationship

Changing home resolves authority afresh for the selected home.

Changing "Acting as" retains the home but changes relationship context.

Never carry home-specific records, selected residents, unfinished actions or
other operational state into another context.

A bookmarked URL or another browser tab must remain bound to its own explicit
context.

Do not rely on a single mutable global "current home" value that could silently
reinterpret an old URL or another browser tab.

The context selector grants no authority.

Protected functions must independently enforce the authority represented by
the requested context.

Fresh RCM entry:

    if multiple valid contexts exist
        → ask again

    if only one valid context exists
        → enter directly

Within ordinary navigation, retain the explicitly selected context.

======================================================================
10. UIP FUNDAMENTAL AUTHORITY DISTINCTION
======================================================================

Do NOT copy RCM permission-based entry into UIP.

A UIP exists externally through its applicable governance/municipal process.

The UIP Admin establishes/configures that already-existing UIP on AIT.

They do not create the real-world UIP.

======================================================================
11. UIP RATEPAYER = VAULT ENTITLEMENT
======================================================================

The authoritative RP list in the Vault establishes the ratepayer relationship
and applicable UIP.

The Secretary does NOT approve or reject ratepayer entitlement.

    authenticated user
        ↓
    authoritative RP/Vault match
        ↓
    correct UIP
        ↓
    automatic entry

If the required authoritative data cannot yet establish the relationship:

        → UIP Waiting Room

UIP Waiting Room therefore means:

    "AIT cannot yet establish the authoritative relationship."

It does NOT mean:

    "Waiting for Secretary permission."

Once the Vault establishes the ratepayer relationship, entry is automatic.

A legitimate Vault-established ratepayer cannot be excluded merely because
UIP administration considers the person difficult or inconvenient.

======================================================================
12. UIP AUTHORITY SOURCES
======================================================================

UIP authority is distributed.

RATEPAYER
    authority = authoritative RP/Vault data

ELECTED MEMBER
    authority = election/governance evidence

STAFF
    authority = appropriate Committee/Subcommittee resolution

PROVIDER
    authority = appropriate Committee/Subcommittee resolution

PUBLIC / ANONYMOUS
    authority = public access rules
    → direct permitted public access

Do not collapse these into "Secretary approves user".

======================================================================
13. UIP RESOLUTION-DRIVEN GOVERNANCE
======================================================================

Resolutions are first-class UIP governance records.

A resolution must ultimately support formal governance information such as:

    resolution number
    resolution date
    meeting date where applicable
    originating Committee/Subcommittee
    title/subject
    decision/resolution text
    proposer/mover where applicable
    seconder where applicable
    voting/result where applicable
    effective date
    ratification required
    ratified date
    ratifying body
    status
    supporting minutes/document/evidence
    captured-by user
    audit timestamps

Exact schema is NOT yet frozen.

The governing requirement is traceability:

    Resolution
        ↓
    authorised decision / appointment
        ↓
    relationship / role
        ↓
    permissions
        ↓
    dashboard

AIT should be capable of answering:

    "By what authority does this person hold this UIP position/access?"

The Secretary/Admin records or implements governance authority.
The Secretary/Admin must not become the source of authority merely through
system access.

======================================================================
14. UIP INITIAL ADMIN AUTHORITY
======================================================================

Secretary and UIP Admin are conceptually different:

    Secretary = governance/office position
    UIP Admin = authority to administer the AIT UIP workspace

They may be held by the same person but are not synonymous.

For first setup:

    Existing UIP
        ↓
    valid UIP governance decision/resolution
        ↓
    named authenticated person authorised to establish/administer AIT presence
        ↓
    initial UIP Admin authority
        ↓
    existing UIP established on AIT

Preferred evidence is a formal UIP resolution expressly authorising the named
person to establish/administer the UIP's AIT workspace.

AIT records the authority; AIT does not create it.

Do not create an ordinary AIT human reviewer as the source of UIP authority.

Missing, contradictory or disputed evidence is an exception to normal
onboarding and must not result in guessed authority.

AIT is not to become a constitutional adjudication system.

======================================================================
15. UIP ROLE-SPECIFIC DESTINATIONS
======================================================================

Once legitimate authority/role is established, users reach the appropriate
working environment.

Examples:

    Chairman / Vice-Chairman
        → UIP Command Centre

    Treasurer
        → Accounts / Finance Dashboard

    other elected members
        → appropriate portfolio/functions

    Staff
        → authorised operational environment

    Provider
        → restricted provider environment

    Ratepayer
        → Ratepayer Dashboard

    Public / anonymous
        → Public Dashboard

Dashboard tiles must NEVER manufacture roles.

This is directly relevant to the existing UIP defect where provider identity
can incorrectly collapse into staff identity.

Correct the authority/membership/role architecture rather than patching a
single tile.

======================================================================
16. RCM COMMERCIAL LIFECYCLE — CURRENT FROZEN DIRECTION
======================================================================

Commercial entitlement belongs to the retirement-home organisation.

Conceptual lifecycle:

    Create home + establish founding authority
        ↓
    Organisation activation
        ↓
    Active RCM service
        ↓
    Expired entitlement: grace period with normal authorised service
        ↓
    Restricted service after grace / commercial suspension
        ↓
    Restoration after reactivation

These are business conditions, not prescribed database statuses.

Pricing/payment does NOT create Graham's authority.

After Graham creates Archoney House, organisation-level activation intervenes
before normal operational use.

Pre-activation recommended boundary:

    Graham may:
        - confirm basic home setup
        - view service/commercial status
        - arrange activation

    Waiting-user approval, role allocation and operational functions remain
    unavailable until organisation activation.

Mary remains in the Waiting Room while AH is inactive.

When AH is commercially active:

    BOTH conditions must hold for a protected function:

        organisation service availability
            AND
        user's independent authority in that home/context

Organisation payment does not create individual membership, role or permission.

Example:

    Mary belongs legitimately to:
        Archoney House — commercially active
        Samaritan Home — commercially inactive

    Mary may use authorised AH contexts.

    Mary's SH relationships/roles remain recorded. If SH is commercially
    restricted after grace or suspended, existing information remains read-only
    within Mary's current authority; no new operational activity is available.

    Mary is NEVER asked to purchase SH access personally.

    AH entitlement does not activate SH.

FROZEN COMMERCIAL-LAPSE POLICY

ACTIVE:
    Full operational service, subject to each user's existing home/relationship/
    role authority.

EXPIRED - GRACE:
    Normal authorised service continues temporarily.
    Owner/Admin receives clear renewal warnings.
    The grace-period duration is not yet selected.

RESTRICTED AFTER GRACE / COMMERCIAL SUSPENSION:
    Existing information remains available read-only to users who are otherwise
    authorised to see it.
    No user gains additional visibility because the organisation is restricted.

    Owner/Admin additionally retains the functions required to:
        - view service/commercial status;
        - reactivate/renew the organisation;
        - perform appropriate organisation-level export.

    No new operational activity is permitted while commercially restricted,
    including new operational records, waiting-user approvals, relationship/role
    changes, care entries, financial transactions or equivalent mutations.

REACTIVATION:
    Normal service availability resumes using CURRENT authority records.
    Do not recreate, restore or alter memberships, relationships, roles or
    permissions merely because payment resumes.

Commercial lapse/suspension must never erase or rewrite organisation data,
people, memberships, relationships, roles, permissions, governance/history or
operational records.

======================================================================
17. COMMERCIAL CONCEPT SEPARATION
======================================================================

Keep these independent:

    Organisation authority
        = who may establish/administer the organisation

    Organisation commercial entitlement
        = whether the organisation has the commercial right to use the program

    User membership/relationship
        = why the person legitimately belongs to the organisation

    User role/permissions
        = what the person is authorised to do

    Service availability
        = what the program currently makes available to the organisation

Payment must never become proof of user authority.

======================================================================
18. COMMERCIAL QUESTIONS NOT YET FROZEN
======================================================================

Do NOT invent answers yet for:

1. Duration of the commercial-expiry grace period. Normal authorised service
   during grace and the subsequent read-only restriction are frozen above.

2. Exact prices, billing periods or packages.

3. Paystack checkout implementation.

4. UIP commercial lifecycle details.

These remain open design questions.

======================================================================
19. IMPLEMENTATION HOLD
======================================================================

This section records governing functional architecture.

Do NOT treat it as authorisation to implement the redesign.

Before implementation:
    continue functional design,
    inspect existing program code/schema against the frozen architecture,
    identify conflicts,
    and make a controlled implementation plan.

Do not silently modify UIP while implementing RCM or vice versa.

Preserve the program-first rule and avoid unrelated platform cleanup.


## RCM token commercial model - 29 November 2026

This instruction supersedes the earlier authority-checkbox UI and unresolved RCM
price decisions, without authorising Stage 4 or country-architecture redesign.

- Public navigation: Welcome -> About -> Pricing -> RCM Hub. Do not mark the RCM
  programme Free; individual access is free, home usage is paid. Retain programme
  description/modules and font sizes; darken lighter RCM text. The hub offers
  Register a Retirement Home, Join a Registered Home and My Retirement Homes.
- Anonymous Register/Join starts at shared AIT signup with an Already have an AIT
  account? Sign In link. Preserve the selected safe RCM destination. Authenticated
  users proceed directly. No separate identity or authentication system.
- Registration UI is Register a Retirement Home / Retirement Home Name / Register
  Home. No authority checkbox or legal ownership certification. Stable authenticated
  identity, founding Owner/Admin and home isolation remain mandatory.
- Each new home must purchase 100 tokens initially, credited fully to its own
  wallet only after verified payment. No separate token registration deduction,
  free trial, personal-wallet substitute or fabricated activation is permitted.
  Additional homes are independent; home wallets survive administrator changes.
- Monthly quantity is MAX(the Admin-configured minimum, actual active residents x rate).
  The minimum approved on 29 November 2026 is 25 tokens per home, to be applied
  through an audited Admin policy revision retaining the previous 50-token policy. Year 1 is
  1.0000 per resident/month; year 2 is 1.5000; year 3 onwards compounds by 5% each
  activation anniversary. Calculate per home, not per administrator or combined
  residents. Treat the activation date as verified commercial data, never signup.
- `token_pricing.py` calculates exact rational quantities and converts to Decimal
  without cumulative rounding; it has no debit, resident-count or payment side
  effect. Missing resident counts are errors, never assumed zero. The operational
  resident register does not yet exist, so automatic deductions remain disabled.
- Admin Hub's RCM Token Pricing page uses the existing `system_settings` store,
  key `rcm_token_pricing_v1`, for validated versioned token parameters and retained
  prior values. Optimistic version checks, serialised saves, authentication and
  CSRF apply. Changes must never recalculate historical billing snapshots.
- RCM specifies token quantities only. Existing global AIT PPP and approved
  Paystack infrastructure must determine and verify money. Do not hardcode a
  country/currency or build an RCM conversion engine.
- CURRENT BLOCKER: global wallet topups are user-scoped and lock checkout to a
  legacy settlement currency; the organisation wallet is integer-only and tied
  to a different organisation model. No verified home-bound PPP token-order/
  credit adapter or RCM home-wallet/billing schema exists. New home registration
  is blocked visibly until these are integrated and verified; existing homes,
  membership, relationships and roles remain usable. No checkout, wallet credit,
  commercial activation or automated deduction is implemented by this change.
- Future implementation requires durable home-bound orders, gateway verification,
  atomic unique-reference credits/activation, immutable fractional home ledgers,
  resident-register snapshots and unique home/month deductions. Prepare and obtain
  approval for required production schema changes; do not stamp/replay historical
  revisions. No trial balances or resident counts may be fabricated meanwhile.
- Folder Management, Stage 4 and broader country-based architecture remain on HOLD.


### RCM public pricing presentation - 29 November 2026

The public pricing page shows only five free individual-access rows, the initial
home registration purchase, the initial token credit and the minimum monthly
charge per home. Numeric cells read the current central Admin token policy; no
numeric prices belong in the public template. Purchase and initial credit share
`initial_tokens` so the full purchase is credited without a separate fee. Admin
changes take effect on the next request without redeployment. Approved defaults
apply only until an Admin policy is saved; do not write settings during page views.
Resident rates, annual increases, formulae, policy versions and integration details
remain internal. Retain exact calculations and version history. When operational
PPP checkout is introduced, disclose the applicable resident rate and commercial
terms before a home commits to payment. This simplified display does not remove
the commercial registration safety block or lift any existing HOLD.


### RCM Hub styling and minimum-price change status - 29 November 2026

All three Hub actions share typography, padding, minimum height, alignment and
border radius. My Retirement Homes uses solid teal with white text and the
explanation: Access retirement homes you are already associated with.

The 25-token minimum is authorised, but the LIVE Admin update remains pending:
the user confirmed no authenticated Admin session was available during this task.
Do not claim that a local test or a Git push changed the stored production policy.
Apply only `minimum_monthly=25` through existing Admin Hub RCM Token Pricing,
retaining all other current parameters and the complete version history. Verify
that the public page subsequently reads 25 dynamically. Do not edit the public
pricing template or silently replace stored/default policy values to simulate
this Admin save. The local temporary-record test verifies the exact minimum-only
revision and preservation of the previous 50-token calculation.

Human live verification remains limited to the pricing page. Registration and
joining journeys have automated coverage but remain unverified by the user.
The commercial registration safety block and all existing HOLD items remain.


### RCM Admin pricing storage failure - 29 November 2026

The live Admin GET succeeds but the minimum-only POST returns 503. A concrete
storage defect was reproduced on isolated local PostgreSQL using the published
schema: `system_settings.value` is VARCHAR(255), while the first versioned policy
JSON requires over 400 characters including previous values, approval reason,
actor and timestamp. PostgreSQL raises SQLSTATE 22001 and the transaction rolls
back. Earlier RCM tests incorrectly used TEXT and concealed this capacity defect.
The live error page was inspected; the production column metadata and SQLSTATE
have not yet been independently confirmed. Do not describe that confirmation as
complete. Run `python scripts/rcm_pricing_preflight.py` in Render Shell for guarded
read-only identity, schema, settings privileges, policy presence and all-head
ancestry diagnostics. It uses only the assigned DATABASE_URL and no app startup.

Prepared forward revision `rcm_policy_storage_001` branches from the existing
settings-creation revision `e510e680be6d` and widens only the existing value column
to TEXT. It preserves all setting contents, keys, timestamps, constraints and
pricing history, requires explicit migration approval, and refuses destructive
narrowing. It has NOT been applied to production. Obtain a current recoverable
backup, verify physical schema and all-head ancestry, authorise the exact plan,
and retain unrelated heads before transactional execution. Do not replay earlier
migrations, stamp revisions, truncate history or change pricing values in DDL.

Admin saves are independent of PPP, home-wallet and payment adapters: they read
and write only the central policy under the existing transaction lock, optimistic
version guard, Admin access and CSRF checks. Sanitised failure logging records
exception class and SQLSTATE without policy contents or credentials. Capacity
errors now explain the required approved storage migration. The 25-token live
minimum remains pending successful Admin save after storage compatibility is
confirmed; retain all other parameters and history. No redeployment is needed
for subsequent pricing adjustments once compatible storage is in place.
The commercial registration safety block and all existing HOLD items remain.


### RCM public Hub and existing-user entry - 29 November 2026

Supersedes the earlier public three-action Hub: public onboarding offers Register
a Retirement Home and, only when a verified commercially activated home can accept
members, Join a Registered Home. My Retirement Homes belongs to authenticated
home selection, never public onboarding. Without eligible homes show: There are
currently no registered retirement homes available to join.

The current RCM schema has no commercial entitlement/activation evidence and new
commercial registration remains blocked. `commercial_access.joining_available`
therefore fails closed. The conditional UI is ready, but automatic availability
is NOT implemented until the future verified home-entitlement service supplies
this decision per request. Do not infer eligibility from organisation existence,
legacy membership status or personal wallet balances; do not fabricate activation
or introduce an environment switch. No commercial schema/payment work is authorised
by this navigation task. Existing Waiting Room and membership records remain intact.

Shared Sign In remains the sole authentication facility. RCM entry resolves one
associated home to its existing permission-aware destination, multiple associated
homes to My Retirement Homes, awaiting acceptance to Waiting Room and no existing
association to the Hub. Denied/disabled memberships do not become active home
choices. Existing relationship/role gates still decide actual operational access;
this routing never grants authority or changes any record. A valid home association
takes precedence over a pending application or retained Waiting Room profile.
All existing HOLD items and the commercial registration safety block remain.


## HOLD - RCM Country Pricing and Payment Integration - 29 November 2026

This instruction supersedes the previous authorisation to implement RCM payment
integration. Pause that work and await further instructions until subject country
pricing and the existing PPP implementation have been clarified. This record is
documentation only; it does not authorise code, configuration or database changes.

### RCM programme pricing

The existing public RCM pricing page is informational only. It does not initiate
the payment process. Preserve the existing Admin-controlled token parameters:

| Parameter | Tokens / rate |
| --- | --- |
| Initial registration purchase | 100 tokens |
| Initial wallet credit | 100 tokens |
| Minimum monthly deduction per home | 20 tokens |
| First-year resident rate | 1 token |
| Second-year resident rate | 1.5 tokens |
| Subsequent annual increase | 5% |

These are the current governing parameters, superseding earlier notes about a
25-token minimum. Do not change stored parameters, defaults or pricing history
as part of this documentation update. Amounts remain Admin-controlled.

### Country pricing clarification required before implementation

Establish how the existing AIT global pricing mechanism handles all of:

- Subject country price configuration.
- User country selection.
- Purchasing Power Parity (PPP).
- Display of the applicable local currency amount.
- Display of the equivalent payable ZAR amount.
- Transfer of the payable amount to the existing Paystack checkout.

RCM must reuse the established global pricing and payment infrastructure rather
than introduce its own. Paystack itself is established; do not rebuild the gateway
or infer unapproved country-pricing rules. Naming ZAR in the intended display is
not permission to hardcode a country, currency or monetary amount.

### Intended payment journey - deferred

Retirement Home Registration -> Country Selection -> Local and ZAR Pricing ->
Payment Confirmation -> Paystack -> Verified Payment -> Home Wallet Credit ->
Home Activation.

This is the intended future journey, not a claim that integration is operational.

### Mandatory HOLD and preservation instructions

- Do not implement payment integration yet; await further instructions.
- Do not hardcode a country or currency.
- Do not change existing pricing parameters.
- Do not remove the commercial registration safety block.
- Do not execute database migrations.
- Preserve all completed RCM functionality and existing records.
- Preserve the paused, uncommitted automatic-sign-in, Back-button styling and
  test changes without committing or pushing them in this documentation task.
- Folder Management, broader country-based architecture and Stage 4 remain on HOLD.

The subject country price and its existing PPP implementation still require
clarification before the previous integration work may proceed.


## RCM Global Pricing and Paystack integration - 29 November 2026

The user lifted the country-pricing/payment HOLD specifically for RCM integration
with the existing Global Pricing Engine and Paystack. This supersedes the earlier
RCM integration HOLD only. Broader country-based architecture, Folder Management
and Stage 4 remain on HOLD. No production migration is authorised by this change.

RCM is subject ID 46 (`retire`); Admin maintains its existing subject country
prices. Read the configured global prices dynamically and never seed, replace,
scale or hardcode a country price, currency or monetary equivalent in RCM. Reuse
global country labels, `price_for_country`, the shared checkout settlement contract, the
shared country/pricing template, existing Paystack initialization, signatures,
verification, webhook and receipt infrastructure. Non-RCM payment behaviour is
preserved. See [RCM payment integration](docs/rcm_payment_integration.md) for the
exact configuration contracts, failure handling and verification limits.

The public RCM Pricing page remains informational. The continued journey is:
RCM Pricing -> shared AIT registration/automatic sign-in if needed -> Retirement
Home Registration -> Country Selection -> Local Currency Price and ZAR Equivalent
-> explicit confirmation -> Paystack -> Verified Payment -> Home Wallet Credit
and Home Activation -> RCM Dashboard. Newly created RCM accounts sign in only
after persisted-password/email and active-account checks; existing accounts still
use shared Sign In. No personal token bonus or programme enrollment is added.
About and Pricing use the established filled Back-button styling.

Preserve the current Admin policy: initial purchase/full wallet credit 100 tokens,
minimum monthly deduction 20 tokens per home, first-year resident rate 1 token,
second-year rate 1.5 tokens and subsequent annual increase 5%. This task changes
no stored parameters, defaults, country prices or version history. Commercial
orders require a saved validated Admin policy, snapshot its values/version and
read initial token quantity dynamically. Disclose applicable resident rates and
the minimum before payment; do not recalculate historical records.

Prepared forward migration `rcm_home_payment_002` (parent
`rcm_policy_storage_001`) adds only RCM registration orders, home-owned wallets and
credit records. It requires explicit `rcm_home_payment_approved=True`, checks the
physical RCM foundation/shared receipt schema and refuses an obsolete unique
owner restriction. It has not been executed in production. Follow the recorded
identity, all-head ancestry, permissions, recoverable-backup and transactional
migration protocol. Do not replay historical migrations or stamp past mismatches.
Until the required schema exists, retain the commercial registration safety block.

One durable order/reference is stored before checkout. Verified payment creates
the home, founding Owner/Admin association, separate home wallet, full initial
credit, shared receipt and paid order atomically. Reference/order locks and unique
constraints prevent duplicate registration, payment initialization, credit and
activation. Unconfirmed/failed/cancelled/interrupted payments create no active
home or credit; retain the reference for verification and support review instead
of issuing another uncertain charge. Existing homes are not backfilled or
silently activated. The Join button becomes available from verified paid order,
wallet and credit evidence, not legacy home existence or a personal balance.

Local temporary-database tests include a browser journey with mocked Paystack;
shared-payment regressions and existing RCM authority/isolation checks pass.
No production payment, migration or configuration write was performed. Actual
Render/Paystack delivery and live settlement remain unverified until a separately
supervised test after approved schema deployment. The earlier paused auth/style
changes were reviewed and included within this specific authorisation.


## RCM commercial payment separation and country-first navigation - 29 November 2026

This instruction supersedes the earlier RCM payment sequence and any statement
that verified payment creates an operational Owner/Admin membership. The HOLD is
lifted only for the commercial payment flow. Other programmes' arrangements,
Folder Management, broader country-based architecture and Stage 4 remain on HOLD.

`/retire/pricing` retains its existing presentation and Admin token parameters.
Continue opens the existing AIT country-selection route for subject ID 46 directly.
Public country selection must work without login, a registered home, operational
membership or installed home-payment tables. It reads global country prices and
creates no registration/payment record. Do not introduce a PPP engine or change
country prices. Shared signup/sign-in remains mandatory before a purchaser can
register the intended commercial home and confirm checkout. Retain only the
selected country across a new-account sign-in and revalidate prices server-side.

The commercial registration path remains Register Retirement Home -> Select
Country -> Subject 46 Country Price -> Local Currency and ZAR Display -> Paystack
-> Verified Payment -> RCM Commercial Activation. Public Pricing allows country
price discovery before commercial registration; neither route requires staff,
resident, family/representative relationships, operational roles or Waiting Room
processing. Preserve initial purchase/full credit 100, minimum monthly tokens 20,
year-one rate 1, year-two rate 1.5 and annual increase 5%, all Admin-controlled.

Reuse the existing stable `retirement_organisation` home identity, authenticated
purchaser/order ownership, global pricing, shared country-selection template and
Paystack verification. Payment activates the home's commercial account and full
home-wallet credit atomically, with the existing unique reference/order locks,
financial constraints and duplicate protection. It must not insert/update an
operational membership, assign a role, create a staff relationship or grant
operational permissions. Existing operational authority gates remain unchanged.
Confirmation and subsequent commercial-account access use purchaser-owned views,
not an operational dashboard. Retain pending orders for safe status checking.

The original source coupling is verified: published `rcm_home_payment_002` checks
role/membership prerequisites, and the former fulfillment inserted an active owner
membership. Those dependencies are removed from the commercial application path.
The exact missing production membership columns remain unverified; do not claim
otherwise or undertake membership schema reconciliation as a payment prerequisite.
Preserve previously captured records, permissions and historical payments.

Published 002 remains unchanged. Its earlier execution/preflight plan is withdrawn
for a fresh commercial rollout. Prepare target `rcm_commercial_payment_003` directly
from `rcm_policy_storage_001` as an alternative sibling, not by applying 002 first.
003 creates the same three financial tables/constraints and requires explicit
`rcm_commercial_payment_approved=True`. It checks shared user/home identity and
receipt prerequisites only, never operational membership or role columns.
Existing/partial payment tables cause a stop for ancestry/schema review, never a
reset, rebuild or stamp. If 002 is already applied, inspect and preserve that
compatible schema and its records before deciding whether any migration is needed.
The recorded identity, permissions, all-head ancestry, backup and transactional
verification protocol remains mandatory. No production migration is executed here.

See [RCM commercial payment flow](docs/rcm_payment_integration.md). Focused local
verification includes anonymous country selection without any home/payment schema,
commercial activation with incomplete membership columns and no operational role,
CSRF/ownership isolation, duplicate protection and mocked Paystack browser flow.
These tests do not establish live Render/Paystack delivery or production schema.


<a id="global-pricing-engine"></a>

## Global Pricing Engine - permanent reusable AIT module

The Global Pricing Engine is a mandatory central, reusable AIT module serving all
programmes. `subject_country_price` must be the single authoritative source of
current programme-specific monetary country prices. Individual programmes must
consume the same global monetary pricing service rather than introduce competing
price tables, hardcoded charges or unrelated fallback prices.

Responsibilities remain separate:

- Subject configuration defines programme identity and commercial rules.
- Subject Country Price holds current programme/country monetary prices.
- Global Pricing Engine administers and retrieves those prices centrally.
- PPP supplies the agreed country-based monetary pricing; do not infer a new
  PPP formula from currency conversion or introduce another PPP engine.
- Programme-specific configuration holds token quantities, usage rates and
  operational charging rules, not competing programme monetary country prices.
- Paystack processes payments. Transaction records retain original monetary
  amounts, quote evidence and payment verification history.

The customer-visible price must agree with the amount used to initiate payment.
Verification must validate the original transaction amount, currency and identity,
not reprice a historical transaction using today's configuration. Missing or
ambiguous country prices must stop clearly rather than silently substitute an
unrelated or hardcoded charge. Preserve legitimate historical agreements,
programme/client financial records, wallets, subscriptions and token rules.
Client-facing catalogue rates and historical invoices are not programme country
prices and must not be moved into this table merely because they are monetary.

The Phase 1 audit was an investigation, not implementation approval. See
[Global pricing audit](docs/global_pricing_phase1_audit_2026-11-29.md) for the
existing competing paths and outstanding production evidence. No production
records, country prices, pricing tables or migrations may be changed under this
audit. Verified Render findings supplied on 29 November 2026 establish 194
subject-46 country-price records and a stored South African price of R150.00.
RCM token policy version 4 has 110 initial tokens and a 20-token monthly minimum;
preserve all its other parameters and complete history. These verified values
supersede older 100-token notes for current configuration; do not rewrite history.
The earlier zero-row finding is contradicted; its cause remains unconfirmed.

The audited pre-correction Admin writer enforced 150 local major units, not a ZA R150 anchor
converted to each country. Its nominal-local rule, FX conversion and separate
ZAR30 floor do not establish the intended PPP model. The reported UK R3,271.50
matches GBP150 at an implied ZAR21.81/GBP; Save All can persist R29.99 through
floor truncation. Exact historical row/FX/save provenance remains unverified.
Do not infer replacement country prices or correct stored rows under this audit.
Agree PPP inputs, override authority, rounding and minimum-price policy first.

Follow the audit's proposed phased plan only after separate authorisation:
read-only inventory; commercial/PPP contract; central quote service; unified Admin
writes; display/payment snapshots; programme-by-programme adoption; then reviewed
constraint enforcement/legacy retirement. Existing prices, financial records,
subscriptions, programme token rules and wallets must survive each phase. Code,
schema, price changes and production rollout require their own scoped approvals.
That Phase 1 instruction authorised documentation commit/push only; the standing
local-development authority and progress register below now govern implementation.

RCM payment development and its pending migrations are on HOLD again pending
approval of the global pricing findings. This supersedes the earlier limited
payment-development HOLD lift. Keep the commercial registration safety block.
Folder Management, broader country-based architecture and Stage 4 retain their
existing HOLDs. No payment transaction, rollout or production migration is
authorised by this architectural record.


### Standing authority and development register

**Immediate priority: complete verified RCM commercial payment activation.** Its
local development HOLD is lifted. The production migration, live verification and
payment remain subject to explicit authorisation. The preceding Phase 1 HOLD text
is historical and is superseded by this register and the authorised work below.

Mandatory outstanding requirements, maintained until fully implemented:

- **Single monetary authority:** `subject_country_price` for current programme,
  product and country monetary prices. Programme-specific token quantities,
  operational charging and entitlements remain separate and preserved.
- **Standard flow across programmes:** Pricing -> Continue -> Select Country ->
  Local Currency and ZAR Equivalent -> existing Paystack -> verified fulfillment.
  Shared authentication and ownership checks remain mandatory. RCM commercial
  activation and home-owned wallets must not grant operational membership.
- **Minimum:** R20 per new ZAR transaction, subject to verified provider support.
  Paystack documents R1 for ZAR; R20 is the AIT rule, not Paystack's minimum.
  Preserve original historical payment amounts and verification snapshots.
- **Quarterly recalculation:** automatically calculate reviewable drafts from
  approved, dated PPP/FX policy; require explicit Admin approval before publishing.
  Never invent factors, silently recalculate live rows or automatically publish.
- **Programme compliance:** review and correct each programme individually;
  preserve registrations, subscriptions, financial records, wallets, token rules
  and distinct commercial products. Track partial adoption rather than claiming
  all programmes are centralised before configuration and deployment are complete.
- **Autonomous local work:** repository inspection, scoped local code changes,
  tests and documentation are authorised without routine design/approval pauses.
  Proceed between programmes using the agreed standard; report genuine blockers.
- **Production boundary:** explicit approval is required for production database
  changes/migrations, live pricing publication, destructive operations and real
  payments. Local-development authority never grants those approvals.

| Workstream | Completed locally | Outstanding / blocker |
| --- | --- | --- |
| RCM activation | Exact subject46 pricing and membership-independent home wallets locally verified; owner004/commercial003 committed in production with preservation checks passed; live mode/credential presence confirmed | Separately authorised supervised registration/payment, 110-token credit, duplicate callback and home-isolation verification remain |
| Current monetary core | Central exact-country reader; decimal-safe versioned writer; no 150-local-unit clamp; R20 validation; stale reader contracts corrected | Production per-programme compatibility and current constraints/data verification |
| Programme adoption | Shared reader adapters; staged explicit-product adapters for wallet bundles, HDS, Advanced Maths, SMS, Practice and municipal platform fees | Separately approved product schema and Admin product-price publication; legacy fee paths remain until each product is enabled; sponsorship-package review outstanding |
| Quarterly review | Local draft calculation, idempotent quarter generation, Admin/CSRF/explicit-publication guards, stale-draft rejection and historical price versions tested | Approve `global_pricing_review_001`; Admin-ratify proposed Policy V1.0 (World Bank/ECB) and its coverage; approve scheduler deployment; no production job active |
| Records and token rules | Existing price rows/financial records not rewritten; unchanged policy/history and duplicate-credit protection tested | Continue preservation regressions for each programme before rollout |

Maintain this table and [implementation record](docs/global_pricing_implementation.md)
with completed work, remaining work, verification and blockers after every focused
change. The module is **partially implemented, not globally deployed**. Keep this
record until every programme complies and approved operations are verified.


## Authorised RCM completion and Global Pricing development - 29 November 2026

The latest user instruction lifts RCM payment development HOLD and authorises
local Global Pricing Engine consolidation across programmes, in small independent
commits. It supersedes the earlier audit-only/development HOLD for these tasks.
Production migrations, live price publication, destructive operations and real
payments still require explicit approval. Folder Management, Stage 4 and unrelated
country architecture remain on HOLD.

RCM readiness: country-first navigation and exact active subject-46 monetary
pricing use the central `app/payments/country_prices.py` contract. New ZAR payments
require at least R20, above Paystack's documented R1 minimum (source:
https://paystack.com/docs/v2/api/supported-currencies, checked 29 November 2026).
Never round up a checkout silently or apply the new minimum to historical
verification. All other settlement currencies retain their documented gateway
minimum pending an approved ZAR-equivalence policy. RCM settlement remains ZAR.

The Admin writer no longer forces 150 local units or R30, uses decimal-safe
conversion, rejects below-minimum new prices, versions changed rows and preserves
no-op local/ZAR prices exactly. No existing rows are recalculated by deployment.
The public country page has a visible light border and omits technical activation
narratives. Commercial activation remains separate from operational membership.
Preserve stored RCM v4: 110 initial tokens, 20-token monthly minimum and full
history. Prepared migration target remains `rcm_commercial_payment_003`, parent
`rcm_policy_storage_001`, for separate production approval; published 002 is intact.

Global follow-up: shared reader compatibility, programme-by-programme adapters
and quarterly draft/approval workflow are being implemented next. No current PPP
factor source has been verified; never invent one or publish inferred prices.

Focused verification: 19 RCM commercial tests passed (including mocked browser
checkout and 110-token history preservation); 13 ProTrade/BudgetCash gateway
regressions passed. This is local verification, not live payment certification.


Global shared-reader progress: country tuples, quote building, enrolment row
selection, quote sessions, base-price import aliases and current-price API now
consume the central exact active-country service. Obsolete two-value callers,
ZA/base monetary fallbacks and duplicate Admin writes are removed from these
paths. Existing role/entitlement decisions and historical payment verification
are unchanged. The established explicit 10% discount remains; both displayed local
and settlement amounts use the same discount and R20 validation. Missing prices
stop clearly rather than returning an unrelated amount.

Remaining programme-specific products need explicit central product identities;
never substitute enrolment prices for bundles/subtopics/municipal meter fees.
Quarterly recalculation requires an approved PPP input policy and draft review,
not automatic publication or invented country factors.


Latest verification checkpoint (permanent register remains authoritative): 24
RCM/global pricing tests passed, including browser checkout, Admin/CSRF review,
quarterly draft/publication protection, product isolation and unchanged 110-token
policy/history. 24 ProTrade/BudgetCash gateway/wallet/Bridge tests passed; 11 shared
auth and 11 RCM token-policy tests passed. Full-app RCM smoke passed with 34 startup
SQL writes suppressed and fixtures rolled back. Migration source ancestry and
Python/Jinja syntax checks passed. No production migration, live price publication,
scheduler activation or real payment was performed. The isolated Bridge test now
registers its pre-existing shared Franchise endpoint; application Franchise was
not modified.

Current implementation and remaining programme blockers are recorded in
[Global Pricing implementation](docs/global_pricing_implementation.md). In
particular, Advanced Maths still has a pre-existing development free-enrolment
Submit Payment action, Cultural Fire sponsorship packages need further review,
and municipal fee/token coupling requires adoption review. Do not label those
programmes fully compliant or activate their paid products prematurely. The new
product adapters remain dormant until separately approved schema and explicit
Admin product-price publication. Legacy fee paths are transitional, not the final
single-authority architecture; retain this outstanding work until resolved.


## RCM owner-cardinality recovery - preparation history (completed in production)

Production preflight confirmed obsolete uniqueness on
`retirement_organisation.owner_user_id`; the reported failure did not name the
actual constraint/index. Do not assume the usual generated name is the production
name. `scripts/rcm_commercial_preflight.py` prints exact catalog object names,
definitions and dependencies before approving a proposed removal. Current model
already permits multiple homes; no application or operational membership change
is required for this schema correction.

Prepared forward revision `rcm_owner_cardinality_004` (parent
`rcm_policy_storage_001`) removes only one catalog-verified legacy owner unique
constraint/index, with RESTRICT, bounded locking, effective ownership checks and
before/after row/schema/constraint/index preservation. Owner NOT NULL, shared-user
foreign key, home IDs and all other security/records remain intact. Missing,
ambiguous, partial, replica-identity or externally referenced keys stop for review.

Published `rcm_commercial_payment_003` remains unchanged. The exact proposed
execution sequence is owner004 FIRST, commercial003 SECOND, as explicit sibling
targets in one separately authorised outer transaction. Both approval attributes
are required. All unrelated heads remain. Do not apply superseded002 or
`global_pricing_review_001`, replay historical migrations or stamp around this
blocker. No production migration or payment was executed.

The revised preflight is READ ONLY (APPLY=False), validates the exact deployed
commit and recorded production identity, checks both target-only plans and ALTER/
DDL permissions, and retains subject46 prices and token-policy-v4 guards. Preserve
194 price records, ZA R150, 110 initial tokens, monthly minimum20 and complete
history; no pricing/token changes are part of this task. Before execution confirm
a current recoverable backup/PITR and obtain explicit approval for BOTH revisions.

See [focused recovery and preflight](docs/rcm_owner_cardinality_004.md).
Folder Management, unrelated country architecture and Stage4 remain on HOLD.

Verification for the owner-cardinality correction: all 28 focused RCM/global
commercial tests passed on local temporary PostgreSQL tables, including four new
owner-removal/preservation/multiple-wallet/combined-rollback cases. The two-step
source Alembic plan and revised read-only script syntax/guards were checked.
Published003, operational membership, prices and token settings remain untouched.
The exact production object name will be established by the new catalog output;
the prior unnamed STOP is not evidence of a particular generated constraint name.


## RCM production migration completion - 29 November 2026

The user confirms successful production COMMIT of `rcm_owner_cardinality_004`
FIRST and `rcm_commercial_payment_003` SECOND within one transaction. All final
preservation checks passed: existing home records/owner foreign key, payment
receipts, country prices, token policy/history and unrelated migration heads.
The verified legacy constraint removed was
`retirement_organisation_owner_user_id_key`. Both RCM sibling heads are deliberate;
parent remains `rcm_policy_storage_001`. Published migration sources are unchanged.

**COMPLETED IN PRODUCTION. Do not rerun either migration, replay the old execution
block, stamp revisions or invoke a fresh-install preflight to attempt them again.**
This production report supersedes earlier pending-migration/preparation wording.
No superseded002 or Global Pricing Engine migration was part of this deployment.
`global_pricing_review_001` and its separate approval requirements remain unchanged.

Paystack live mode and credential presence were confirmed in production. The
previous missing/invalid warning was a case-sensitive diagnostic defect, not a
confirmed missing configuration. Canonical key `paystack_mode_retire` is read
case-insensitively by both the RCM checkout and shared credential reader. Values
are lowercased, not stripped. `report_paystack_mode` in the read-only preflight
now follows those exact rules, reports matching key names, detects duplicate case
variants and never changes settings or reveals credentials. The fresh-install
preflight remains intentionally unsuitable for replaying already applied revisions;
reuse the diagnostic helper only from a separately guarded read-only connection.
Old execution-block source hashes are historical: do not bypass their guards.

RCM's schema and mode/credential prerequisites are confirmed complete. End-to-end
live commercial registration, Paystack settlement, full 110-token wallet credit,
duplicate callback protection and home isolation still require separately
authorised supervised verification; do not claim a real payment was tested from
mode/credential presence alone. Preserve policy v4, 110 initial tokens, minimum
monthly20 and its entire history. No further migrations or payments are authorised
by this documentation/diagnostic task. All unrelated HOLDs remain unchanged.

Diagnostic correction verification: all 29 focused local RCM checks passed,
including mixed-case key/value, malformed whitespace, duplicate-case detection
and unchanged settings. No production migration, setting change or payment was
performed by this update; production completion is recorded from the user report.


## SUPERSEDED - Global Pricing Policy V1.0 proposal (30 November 2026)

The user adopts this reusable policy for preparation, subject to Admin approval:
World Bank private-consumption PPP `PA.NUS.PRVT.PP` (LCU/international dollar),
latest non-empty published observation per country; ECB daily reference FX,
latest available published date. Record actual observation periods/dates, source,
retrieval date and policy version. Missing PPP or FX must be flagged for Admin
review, never replaced with guessed factors or a fixed local minimum.

For RCM subject46, the intended South African monetary reference is R110.00.
This changes the proposed reference only, not live `subject_country_price` or the
independent token policy: 110 initial tokens, minimum monthly20 and v4/history
remain unchanged. Checkout must continue reading approved monetary rows; never
hardcode 110 in its page or derive money from tokens.

Local price = ZA reference * country PPP / ZA PPP. FX to ZAR = ECB ZAR/EUR divided
by ECB local currency/EUR. Apply the R20 minimum to the converted proposal,
rounding local cents upward only when needed and visibly marking the draft floor.
The existing global calculator performs this arithmetic; `ppp_policy.py` adapts
source inputs rather than creating a competing pricing engine. Actual checkout
never silently rounds up an approved price. Use Decimal and retain provenance.

[RCM Admin review](docs/pricing/rcm_2026-11-30/README.md) contains unpublished JSON
and CSV for the existing local 194-country scope: 60 calculated, 134 missing-data
flags. WB last-update11Nov2026, ZA PPP2025 and ECB27Nov2026 were retrieved30Nov2026.
Country-specific periods and five mixed-year warnings are retained. Reconcile the
local reference scope with production and review currency presentation before
publication; no live price, policy approval or baseline is implied by this file.
The separately approved Global Pricing review schema/publishing workflow is not
assumed deployed. No publication, migration or payment is authorised here.

Shared country page now uses the AIT card/colour strip, Back button, darker text,
visible outlined inputs and consistent action buttons. Existing RCM/non-RCM
endpoints, dynamic prices, authentication, CSRF and calculations remain intact.
Completed production owner004/commercial003 must NOT be rerun. Unrelated HOLDs
remain unchanged. Quarterly live deployment and actual publication remain separate
approval gates; source choice is now defined by V1.0, not an outstanding guess.

Verification for Policy V1.0/shared-country styling: all 31 local focused checks
passed, including browser-computed borders/helper text/button sizing, unchanged
payment routing, dynamic database prices, PPP direction, missing-data flags and
R20 rounding. The retained JSON/CSV reproduced exactly without database access;
source hashes, 194-row scope and draft-only status were verified. No completed
production migration was rerun, no price was published and no payment initiated.


## Definitive AIT Global Pricing Standard - 30 November 2026

This standard SUPERSEDES the proposed World Bank PPP Policy V1.0 above and all
conflicting economic-PPP calculations. Retain those proposals/source snapshots as
historical evidence only; never publish them. Global Pricing Engine is a permanent
shared AIT module alongside Output, Email, Folder Management and Franchise.

- Admin sets one base local-currency number per programme/product. Initially use
  that same number in every country's local currency.
- Convert local to ZAR with a valid applicable FX rate (ZAR per local major unit).
  If the unrounded conversion is below R20, store ZAR exactly20 and reverse-calculate
  the local amount at that rate. Round displayed/stored local amounts to two
  decimal places, half-up; never reconvert the rounded display amount at checkout.
- Store final local and ZAR cents in `subject_country_price`, the sole authority
  for current monetary country prices. Checkout reads these approved stored rows;
  Paystack receives stored ZAR cents without another conversion. Historical
  transactions retain their original amounts, price identities and versions.
- Standard token entitlement equals the final local major-unit amount one-to-one,
  including decimals. Promotional bonus tokens may add to that entitlement, with
  explicit audited terms; never silently round/truncate purchased tokens.
- Programme consumption rules remain independent. No economic PPP factors, guessed
  exchange rates or fixed local-currency minimum. R20 is AIT's minimum, not an
  asserted Paystack minimum: official supported-currency docs list ZAR R1.00
  (checked30Nov2026, https://paystack.com/docs/v2/api/supported-currencies).
- Retain quarterly dated FX review, Admin approval before publication, historical
  price versions, original payment snapshots and duplicate-credit protection.
  Recalculation creates drafts; scheduling and live publication require approval.
- `system_settings` keys `global_price_base:<subject>:<product>` hold versioned
  Admin calculation inputs only. They are never a checkout monetary fallback.
  Dated quarterly policy/review snapshots retain separate approval evidence.

### RCM priority and confirmed save failure

User-supplied Render evidence confirms the Admin Save error was the deliberate
product-schema guard: `registration` was submitted before `product_code` existed.
HTTP302/200 is the flash-and-redirect path, not proof of a saved price. No SQLSTATE
or constraint failure was reported. RCM checkout already reads subject46's
`programme` rows. Admin now resolves its registration action to that same slot;
unsupported separate products remain blocked and unavailable in the selector
before the approved product schema. No migration is needed for this RCM fix.

Admin accepts one base, calculates final FX/floor amounts atomically and versions
changed rows; independent country override controls are retired. The central
writer's old below-R20 rejection is replaced by the exact floor/reverse calculation.
No-op saves retain versions. Invalid/missing FX or ambiguous prices fail closed.
SQL failure diagnostics report exception class, SQLSTATE and constraint name only.

RCM Admin now exposes only monthly tokens per active resident and minimum monthly
tokens per home. Read-only projection of legacy v4 uses its first-year resident
rate and existing minimum20, with no active year-two escalation. An explicit Admin
Save appends a new policy version with the full prior snapshot/history; deployment
never rewrites v4. Historical calculations with an explicit legacy snapshot retain
its original year-two/annual rules. Registration purchase quantity is no longer an
RCM consumption setting: newly reviewed orders derive tokens from stored country
local cents. Existing initialized/paid orders and signed integer terms remain valid.
New draft placeholders are not entitlements and cannot proceed without a quote.
The public informational table defers purchase entitlement to country selection.

`rcm_token_precision_005` is PREPARED ONLY: integer order/credit token columns become
numeric(20,2), retaining the exact validated composite credit FK, positive checks,
unique keys and all existing values. It merges the already applied003/004 heads;
no002, Global Pricing or unrelated migration belongs in that targeted plan.
Fractional new quotes stop clearly until this migration is separately approved.
Whole-token quotes and historical payment verification remain compatible with003.
Never rerun completed003/004. Guarded production preflight, current backup/PITR,
explicit authorisation and transaction/post-verification are still required.

`global_pricing_review_001` remains useful and pending: product discrimination plus
versioned Admin policy/quarterly draft/approval tables. It contains no mandatory
World Bank fields. It is NOT required for RCM's existing programme-price Save;
it IS needed for the currently prepared separate-product/quarterly database
workflow. Check legacy uniqueness/dependencies before separate approval. Do not
alter published migrations, stamp heads or run it implicitly with the RCM change.

The [implementation register](docs/global_pricing_implementation.md) tracks rollout.
The replacement [offline review](docs/pricing/rcm_2026-11-30/rcm_local_base_review.json)
uses the existing local194-country scope and retained ECB27Nov2026 source retrieved
30Nov2026: 62 calculated,132 missing-FX flags. Base local110 gives ZA110/ZAR110,
GB110/ZAR2502.20, IN110/ZAR20.50, JP184.06/ZAR20.00 (184.06 tokens).
These are drafts, not published prices or production scope verification. Missing
FX and production reconciliation require Admin review. Current live subject46
prices and historical policy v4 were not changed by this work.

### Reusable Admin styling standard

All AIT Admin screens use the established layout/Tailwind structure with scoped
`app/static/css/ait_admin.css`: varied soft teal/blue/lilac/amber menu tiles,
visible light slate borders on tiles, fields, dropdowns and working areas, darker
labels/helper/table text, consistent button radius/padding/alignment and visible
keyboard focus. Preserve font sizes, existing semantic colours, responsive layouts,
links, forms, CSRF and permissions. Scope styles to Admin paths and Global Pricing
Review, including Security and Programme Administration; ordinary programme pages
must retain their own styling. Reuse this stylesheet, not per-programme copies.

### Outstanding rollout and HOLDs

No production prices, settings, payments or migrations were changed. Still needed:
separate approval for precision005 and global review schema, live Admin/checkout
verification, reconciliation of missing FX and production country scope, approved
quarterly scheduling/publication, and remaining programme ledger/entitlement reviews
(including integer personal-wallet top-ups and legacy ZAR-based token fallback).
Do not claim all programmes' wallets have migrated to fractional entitlements.
Promotion administration remains a future audited extension, not a hidden bonus.
Folder Management, broader unrelated country architecture and Stage4 HOLDs remain.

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


## Country-price uniqueness correction - 30 November 2026

Production verification of ffd634da identified SQLSTATE23505 on
`subject_country_price_subject_id_country_code_key`. This supersedes earlier
claims that changed current prices could be stored as additional inactive/active
rows. The unique subject/country key includes inactive rows. The prior fixture
contained existing subject46 rows but omitted this production constraint, allowing
the faulty deactivate-and-insert writer to pass. This was a repository writer/test
defect, not grounds to remove the production key or add another pricing table.

The central writer now locks and updates an existing subject/country/product row
in place (including an inactive row), preserving its ID and incrementing its
`price_version` only when changed/reactivated. It inserts only missing slots and
refuses ambiguous pre-existing matches. Existing uniqueness is untouched. The
caller owns final COMMIT; a nested transaction rolls back the complete country
batch on validation or SQL failure, including any earlier updates/inserts. Admin
base-input history remains in the same outer transaction as the country update.

Original order/receipt local and ZAR amounts, price version snapshots, token
credits and balances remain unchanged; payment verification uses those stored
transaction terms, not updated current-price values. Price IDs stay valid. Old
country-row values are not appended as duplicate records; existing Admin input
history and quarterly approval snapshots are retained. Do not claim the current
price table itself contains a row for every former version. No new pricing table
or constraint/schema change is needed or authorised for this fix.

The local-number/FX methodology and exact R20 ZAR minimum/reverse conversion are
unchanged. Shared Admin CSS/layout are unchanged. Separate-product and quarterly
schema work remains pending its own review/approval; this correction does not
remove legacy uniqueness to enable those future features. All existing HOLDs and
production migration/price-publication approval gates remain in effect.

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


## Temporary RCM HOLD and PM month-end debtor management - 30 November 2026

**RCM development is temporarily on HOLD at the user's request. Prioritise PM
month-end processing.** Preserve all completed RCM and Global Pricing work; do not
resume RCM development under earlier autonomous authority until explicitly lifted.
Folder Management, broader country architecture and Stage4 HOLDs remain unchanged.

PM Tenant Ledger now starts with Debtors, then Charges, Payment, Fixed Charges,
Opening Balance, Letterhead and SOA. Debtors opens one collapsible work area within
the same ledger hub. Add Debtor and Edit open shared tenant fields there; Cancel
returns to the register and Close collapses the area back to the ledger. Opening
a posting action closes the debtor work area. The table shows Registered Debtor,
Account Number, right-aligned Outstanding Balance and Edit. Select the registered
name to open that debtor's existing ledger.

Reuse `bil_tenant`, `bil_tenant_identity`, the existing tenant validation/natural-
juristic representative controls, account-reference allocator and PM ledger reader.
Do not use the cross-programme `debtor` table or create another ledger/accounting
engine. Distinct new accounts are property-linked and receive stable references;
repeated creation of the same identity reuses its existing account. Cross-property
registered identities are not moved, copied or silently merged. Existing identity
uniqueness remains enforced. Detail edits preserve IDs, property/unit links,
existing reference/notes and financial rows. Incomplete representative details may
be repaired in debtor management without relaxing strict lease-selection validation.
Creating/editing a debtor never posts an opening balance, charge, payment or fixed
schedule and never rewrites saved lease/document snapshots or historic transactions.

Every GET/POST verifies the authenticated manager and authorised property/account;
CSRF and database duplicate guards remain active. Saves commit tenant and
representative together, roll back on failure and show meaningful errors. Only the
selected account receives a missing reference; do not backfill unrelated properties'
records from this workflow. Sensitive work-area responses are private/no-store.

Follow PM Tailwind/hub conventions: subject strip, title/Back, light visible field
and working-area borders, soft coloured buttons, one work area and table registers.
METSOA calculations, tariffs, existing SOA generation and PM Folder Management
application code remain unchanged. No new migration or production database action.

Test-only fixture compatibility now stubs the already existing PM folder module/
endpoint and resolves existing PM helper modules; this does not lift any HOLD or
change folder functionality. Existing shared tenant form fields were extracted to
one partial, with the representative JavaScript reused unchanged.

Verification:62 focused PM tests and11 subtests passed, covering debtor browser
Add/Edit/Close, representative toggle/repair, CSRF/property/manager isolation,
duplicate identity and replay protection, stable account references, unchanged
transactions/lease snapshots, failed-save rollback and existing ledger/posting/
opening/fixed-charge/correction/SOA/navigation behaviour. Four existing lease
register integration tests explicitly skipped because their prepared migration
worktree is unavailable. No migrations were executed to enable those tests.
The existing standalone Node harness could not run (Node CLI absent); equivalent
representative behaviour was verified in the browser using the original JS.
Python/Jinja syntax and diff checks pass. Live Windows/production confirmation
remains outstanding. No production records were modified; unrelated local work
remains preserved.


## RCM commercial authentication recovery - 30 November 2026

The latest user instruction authorises resuming RCM only to correct the failed
commercial authentication/payment continuation, using working ProTrade as reference.
The temporary HOLD otherwise remains: no broader RCM/Stage4, Folder Management or
unrelated country-architecture development. Preserve completed PM month-end work.

[Direct ProTrade/RCM trace](docs/rcm_shared_auth_payment_recovery.md) records the
confirmed divergence: RCM registration unconditionally sent every existing email
to Login even with correct credentials, whereas generic/ProTrade registration
checks those credentials and continues. A regression reproduced that exact detour
before the fix. Earlier existing-user browser coverage chose Sign In and missed
existing credentials submitted on registration. Do not assume a production email
was genuinely new without a trace; the new source diagnostics report only safe
created/existing handoff and canonical continuation, not credentials or quote data.

RCM registration now delegates credential verification and authenticated session/
role setup to the EXISTING shared `login()` handler for both new and existing
accounts. This supersedes the earlier RCM-only rule always forcing existing
registrants to another Sign In form: correct persisted credentials are sufficient,
account creation or a returned user ID alone is not. Preserve password checks,
legacy upgrades, inactive-account rejection, CSRF and database-driven permissions.
Bad credentials retry on the shared Sign In form with the canonical continuation.
RCM session rotation happens after credential validation; only its validated public
country/quote survives, never stale account IDs/roles. Non-RCM authentication and
all ProTrade payment/gateway/pricing code remain unchanged.

The existing RCM commercial adapter still owns home/order isolation, exact stored
subject46 monetary terms and entitlement, shared Paystack initialization/verification,
duplicate protection and verified home activation/wallet credit. Do not copy
ProTrade's trial/personal-wallet entitlements or introduce another gateway/auth
system. Global Pricing and PM code were not changed. No new migration is required.

Verification:41 RCM/global payment/browser tests,12 auth/security tests and24 shared
ProTrade/BudgetCash payment regressions passed (77). Browser journeys cover new
registration, existing registration credentials and existing Sign In through mocked
Paystack checkout and verified test home credit, without re-selecting country.
The reproduced detour now passes; wrong/inactive credentials, preserved amounts/
entitlement, strict continuations, changed-price rejection and replay safety pass.
Production live confirmation remains outstanding; no production prices, records,
migrations or real payment transactions were executed.

Existing private/no-store Sign In response protection also covers shared-login
responses returned from RCM registration, including invalid-credential retry forms.


## PM account lifecycle, opening corrections and branding history - 30 November 2026

Historical implementation at `5d352e48`: the base36 display and metadata-only
archive semantics below are superseded by the Customer/Debtor Code and PM
lifecycle standard recorded later. Opening corrections and branding remain valid.

PM debtor Account Number is now a six-character uppercase base36 encoding of the
existing positive PostgreSQL INTEGER tenant ID, zero-padded. This is an injective
mapping over the entire supported ID range (1..2147483647); the existing primary
key guarantees uniqueness, with no new sequence, pricing/account table or migration.
Newly created debtors receive it automatically when their ID is assigned; edits
and archival never change it. Existing long TR references remain untouched in
notes and continue resolving. Account lookup accepts the new compact number under
the same manager scope. Do not rewrite old transaction references or issued files.

Opening Balance now opens its current recorded amount/date, with Edit and Close.
Edit preloads the amount/date and uses the existing pm_soa_002 controlled correction
engine: required reason, signed scope/stale checks, original immutable entry,
linked reversal/replacement, actor/timestamp audit and retry protection. Save uses
that engine; the outstanding balance is read again from the existing ledger.
Original opening markers and duplicate-opening constraints remain intact. Repeat
corrections target the latest uncorrected replacement rather than the original.
No balance column is manually overwritten and no new posting engine was added.

The SOA letterhead/logo register is table-based with Select, Clear selection,
Edit and confirmed Delete. Editing creates a new branding version and records its
predecessor, preserving old text/images and private asset bytes. Selected versions
transfer selection only after a successful new save. Delete logically retires the
register entry and clears current selection; it never removes historical private
files or rewrites issued statements. Historical asset URLs remain ownership- and
integrity-checked. Image replacement reuses existing image/PDF validation and R2
storage; no folder-system work or public asset exposure is introduced.

Debtor Delete requires explicit confirmation and is limited to genuinely unused,
unlinked accounts. Under the existing account-allocation and row locks, scan PM
financial/legacy tenant links, recursive lease/draft/history snapshots and incoming
foreign keys (including unknown dependencies). Any recorded use blocks deletion
and offers Archive. Only an unused debtor and its owned representative rows may
be permanently deleted. Cross-manager/property actions remain forbidden. Failure
rolls back all deletion writes. A deleted current account returns to another owned
account or the property selection page, never a nonexistent ledger.

Archive is separate reserved tenant-note metadata, not the operational is_active
flag used by utilities. It retains IDs, references, all transactions, schedules,
lease records and document access. The register marks archived debtors; financial
rules/contracts/scheduled charges are not silently cancelled by archival. Deleting
an archived account is still blocked whenever it has recorded use. Keep METSOA,
tariffs, calculations and existing SOA generation unchanged.

No new migrations, production writes or physical historical-file deletions were
performed. Existing controlled-correction/branding schema prerequisites remain;
never auto-run migrations to enable a form. RCM/Stage4, Folder Management and
unrelated architecture HOLDs remain unchanged.

Verification:78 focused PM tests and11 subtests passed. Coverage includes six-
character uniqueness across10001 sample/boundary IDs and legacy/new manager-scoped
reference resolution; browser-confirmed cancel/accept deletion; blocked financial,
legacy schedule, historical draft, arbitrary/composite-key and representative
cascade dependencies; archival without ledger changes; repeated audited opening
corrections and legacy validation errors; versioned image/text branding, selection
clearing, confirmed removal and byte-identical retained historical assets. Existing
ledger, fixed-charge, correction, statement and navigation regressions pass.
Python/Jinja syntax and diff checks pass. Live production/Windows confirmation is
still outstanding; no production migration, record or historical file was changed.


## RCM Tokens and direct home payment confirmation - 30 November 2026

User live verification reached Paystack checkout at the correct R100 charge.
Preserve the working payment mechanism; this does not establish completed live
payment, home activation or wallet credit. Monetary amounts and token entitlement
remain dynamic authoritative country-price values, never hardcoded examples.

About now links to Tokens at the existing /retire/pricing route. Its heading is
Retirement Centre Management Tokens and Select Country retains the existing
subject46 country-selection destination. Keep alphabetical displayed-name ordering
and unsupported-country exclusions. RCM country prices display as bold plain text
in a table with right-aligned amounts: Price (your currency), Tokens included and
Paystack charge (ZAR). The same presentation partial supplies home confirmation.
Other programmes retain their existing price display and payment behaviour.

The authorised journey is About -> Tokens -> Select Country -> shared AIT account
registration/authentication if needed -> Register a Retirement Home -> Confirm and
Continue to Paystack -> verified payment -> commercial activation/home wallet.
The home form captures its name and displays the selected named country, local
price/currency, token entitlement and stored ZAR charge. Confirmation reuses the
existing owned-order checkout handler directly, without another country selector.
Direct unquoted home-page visits offer Select Country; old unquoted drafts retain
the existing review recovery endpoint. No home or operational membership is created
merely by a form submission; verified payment remains the activation/credit gate.

A user-bound signed confirmation expires after30minutes and must match the retained
validated session quote. Missing/tampered confirmations or a country/price change
in another tab require review before any new order/payment. Authoritative current
price/version is rechecked before creating the quoted order and again by existing
checkout. Submitted amounts/tokens never set payment authority. Preserve existing
reference locks, ownership isolation, payment snapshots and duplicate-credit guards.
Global Pricing calculations, one-to-one local amount/token entitlement, R20 ZAR
floor and ProTrade payment application code are unchanged. No migration, live price
publication, real payment or production record modification is part of this task.
All unrelated HOLDs remain unchanged.

Verification:54 focused RCM/payment/authentication tests and13 shared ProTrade/
BudgetCash payment regressions passed (67 total). Headless browser journeys cover
About/Tokens/country display, a new AIT account and both existing-account entry
paths, the home summary and direct mocked Paystack checkout without repeating
country selection, followed by verified test activation/credit. Tampered/missing
confirmation and stale-country tabs fail before creating an order; changed-price,
failed-payment and duplicate-credit regressions pass. Python/Jinja parsing and
patch formatting pass. Production live verification of the revised screens and
real payment completion remains outstanding; no real gateway payment was made.


## Reusable AIT Customer/Debtor Code and PM lifecycle standard - 30 November 2026

Customer/Debtor Code is the first three letters of the registered debtor name,
uppercase, followed by the complete decimal database ID padded to a MINIMUM of
three digits. Examples: Marelise1 -> MAR001; Marelise11 -> MAR011; Marelise12 ->
MAR012; Warner Beach Hospital25 -> WAR025; Graham123 -> GRA123; Graham1234 ->
GRA1234. Do not truncate IDs above999. PM preserves name letters (including accented letters), removes punctuation/
spacing for the prefix and pads short/letterless prefixes with X (Li -> LIX).
The fixed three-letter prefix plus the globally unique full PM ID prevents code
collisions. Assign once, persist and never rename the code when details change.
This is the reusable architectural standard; only PM is implemented by this task.

Prepared forward migration `pm_debtor_lifecycle_001` follows `pm_soa_004` and
requires `pm_tenant_002`. It adds customer_code, pm_archived_at, append-only
pm_lifecycle_history and creation-only pm_test_origin to bil_tenant; a unique
constraint, format/ID check and trigger enforce permanent automatic codes.
It backfills codes from each existing name/ID without changing IDs, TR bank
references, foreign keys, financial rows, issued documents or account balances.
The code appears in the active/archived register, ledger, account chooser and
newly generated SOA; original TR payment references remain separately visible.
Saved historic documents are never rewritten. Existing base36 aliases remain a
legacy reader only; they are no longer the assigned customer-code standard.

Archive is now a confirmed lifecycle action, removing the account from the active
Debtor Register. Archived Debtors opens a separate table within the same hub:
Registered Debtor, Debtor Code, Archived Date, Outstanding Balance, Ledger/Restore.
Close returns to the active register. Record actor, timestamp and local effective
date for archive/restore under row locks. Earlier archive markers have no known
date: display Not recorded (legacy archive), never fabricate a date.

Archive suspends both current PM fixed schedules and legacy recurring definitions.
Every existing PM automatic materializer checks archival status before inserting
or rewriting anything; fixed postings serialize on the debtor row and reject dates
inside recorded archive intervals. The operational is_active flag used by METSOA
is NOT changed. Preserve all historic ledger rows, lease/document records and debt.
Archived accounts retain manual payment collection, ledger and historical SOA
access. Restore requires confirmation, returns the account to the active register
and does NOT automatically resume schedules or catch up charges. Managers must
review and explicitly re-enable appropriate schedules; no debt is written off.

### Controlled PM test-data cleanup

Ordinary unused debtor deletion retains the existing conservative dependency guard.
Used-account deletion is Admin-only, limited to newly provisioned test debtors
with immutable Admin/manager/property/timestamp provenance assigned at INSERT.
There is no action to relabel a live or existing unverified account as test data.
Legacy used test accounts without trusted original provenance remain protected;
names, small balances and an Admin checkbox are not proof of historical test use.

Admin explicitly labels each simulated manual posting/correction as test data.
Only those unchanged rows receive per-record fingerprints in bil_pm_test_record.
Ordinary receipts, imports, bank allocations, automatic/metered postings, leases,
historical draft snapshots, statutory/shared records and unknown dependencies
block cleanup. Actual live financial records cannot be swept up by a debtor flag.
The review lists every discovered record/dependency before enabling deletion.
Recheck ownership/Admin permission, CSRF, immutable provenance, exact row hashes,
all incoming foreign keys including arbitrary/composite/cascade references, legacy
no-FK debtor aliases and historic draft JSON. A signed15-minute review, typed exact
code, reason and explicit browser confirmation are required. Changed records or
unrecognised links fail closed. Delete only eligible tenant, owned representative,
explicit simulation rows and their provenance links in ONE transaction, retaining
a separate bil_pm_test_cleanup inventory/actor/reason audit. Never cascade-delete
unknown/shared data, remove files, reset references/sequences or use manual SQL.
A failure rolls back identity, simulation rows and audit together.

### Deployment and preservation

The prepared migration has NOT been applied in production. Durable code assignment,
archive/restore and Admin test cleanup require that approved schema. Existing
ordinary create/edit, payment and read workflows remain compatible through
to_jsonb field discovery and stable legacy base36 display until the approved
schema supplies permanent codes, with a visible migration notice. Never run
startup DDL or a migration automatically. Deploy this
schema-dependent functionality in coordination with separately authorised migration.
No production debtor has been deleted or reclassified. RCM changes after5d352e48,
unrelated local work, opening-balance corrections, branding, METSOA calculations,
tariffs, other programmes and all unrelated HOLDs remain preserved.


Verification:125 focused PM tests and11 subtests passed on identity-guarded LOCAL
PostgreSQL TEMP tables. Coverage includes unique full-ID name codes, permanent
name-edit assignment and database guards; legacy references; confirmed archive/
restore, suspended current/legacy recurring paths, retained balances, payment
collection and actual historical SOA rendering; Admin-only creation/provenance,
reviewed simulation cleanup, protected bank/statutory/FK/historical dependencies,
stale/forged confirmations and complete cleanup rollback with audit preservation.
Browser tests verify archive/restore and test-deletion cancel/confirm flows and
one work area. Prepared migration backfill and transactional DDL rollback pass.
Existing financial corrections, branding, fixed/utilities/rent plans, navigation
and METSOA transfer regressions pass. A missing-migration regression confirms
ordinary creation/editing/payment-compatible ledger reads remain available while
new lifecycle actions fail closed. Python/Jinja parsing and diff checks pass.
These are automated local results, not live Windows/production verification.
The new production migration and any actual production deletion await separate
explicit approval; no production data, migration, payment or files were changed.


## RCM Bridge, home administration and free joining - 30 November 2026

**Scope-specific HOLD lift:** the user authorises post-payment/Bridge navigation,
home selection and existing dashboard access, and free association routing only.
Folder Management, broader country architecture, Stage4 and individual operational
modules remain on HOLD. Preserve PM, ProTrade, working Global Pricing and payments.

The user confirms WBH NPC successfully paid R100, commercially activated and holds
100 tokens in its own wallet. This supersedes older pending-live-payment notes for
that activation only. Codex has not queried/altered this production record, rerun
003/004 or initiated another real payment. New navigation/joining still needs live
verification after deployment and separately approved schema prerequisites.

[RCM recovery findings and schema dependencies](docs/rcm_bridge_membership_recovery.md)
record the source trace. Bridge personal-enrolment gating and membership-only RCM
entry excluded valid paid home founders. Generic RCM registration/Modes/Dashboard
Info could enter personal paid enrolment when no canonical RCM continuation was
provided. The exact live guardian URL is unknown; do not invent a production trace.
RCM now bypasses those personal commerce gates. Shared authentication is retained.
Generic RCM registration defaults to free joining; explicit /retire/register retains
the existing paid new-home flow. About Get Started restores the existing public
Register/Join hub; Tokens still has its existing destination.

Commercial administrators are verified from current organisation ownership, paid
owned order, home wallet activation and matching original credit terms. A global
Admin flag or user enrolment alone grants no home permission. Preserve any explicit
legacy pending/denied/disabled owner restriction. Entry merges verified owned homes
and authorised associations, deduplicates homes and opens a single destination or
an alphabetical selector. Request-scoped home context is revalidated on every URL.
Use existing dashboard/module placeholders; no operational module was implemented.
The purchasing founder can manage the commercial account and existing home approval
workflow without generating a Staff relationship or operational membership. All
future operational gates remain independent and require their existing capabilities.

Payment confirmation uses a spaced, wrapping action row with Commercial Account
and Continue to AIT Bridge. Commercial Account provides Open Retirement Home and
Bridge navigation. Dashboard exposes that home's wallet balance/account and only
schema-supported administration links. Private responses are no-store. Existing
paid orders/receipts, wallet balances and duplicate-credit protection are unchanged.

**Free:** individual AIT registration, joining, Staff, Resident, Guardian/Family
Representative association. **Paid:** new-home commercial registration and token
purchases. Joining never requires country selection, personal enrolment or Paystack.
Flow: Join -> shared registration/Sign In -> eligible home -> requested relationship
-> Waiting Room with consent -> home-specific administrator approval. Requested
relationship kinds reuse Stage3; Guardian maps to family_representative. Association
approval and any later relationship/Staff role grants remain separate explicit
actions; neither a request nor family association grants confidential resident access.

Prepare ONLY forward rcm_join_requests_005, parent rcm_commercial_payment_003:
new retirement_join_request intent/history with home/waiting/relationship uniqueness,
valid-kind check, FKs, server timestamp and lookup index. This is NOT a second
permanent membership. Existing retirement_membership remains canonical. Requests
are immutable through the application, repeat-safe and selected-home private;
legacy unscoped Waiting Room discovery remains valid. Existing review/authority
history is preserved. No existing table/financial row is modified by this migration.

Production prerequisites remain separately unverified: Stage2 full membership/role/
Waiting Room/review schema, nullable association-only status and identity uniqueness;
Stage3 relationship/role/event schema for relationship administration. The prepared
migration rejects incomplete foundation. Do not replay retired migration sources,
stamp past gaps or reconcile broader membership schema under this task. New free
joining fails clearly without schema and never falls back to payment. Paid home
navigation/wallet reads and existing authorised legacy navigation remain independent.
Production migrations require separate guarded preflight, backup and authorisation.
No production migration, debtor deletion or real payment was executed.


Verification:16 new local RCM integration/browser tests passed;54 existing RCM
payment/authentication tests;24 shared ProTrade/BudgetCash payment/Bridge regressions;
and the existing Stage2/Stage3 suites (21 and25 tests). All pass. Browser coverage
includes narrow-screen confirmation/action separation, Bridge -> single-home
Dashboard -> Commercial Account -> home navigation, and About -> Get Started ->
free guardian account/authentication -> home/relationship selection -> Waiting Room,
with no Paystack request in joining. Staff/Resident/Guardian requests, existing
account continuation, legacy generic guardian destinations and stale paid batons
are covered. Multiple homes, cross-user/home isolation, explicit legacy restriction,
association-only approval and separately explicit family relationship grant remain
secure. Missing schema fails without payment or partial identity persistence; legacy
read access survives pending nullable-status write cutover. Original receipts,
wallets, country prices and policy snapshots remain unchanged; repeated confirmation
cannot create another credit. Forward request-table DDL and rollback are tested on
TEMP tables only. Python/Jinja syntax and patch-format checks pass. These automated
local results do not establish live Windows/production joining. Production foundation
readiness and rcm_join_requests_005 remain separate approval dependencies.


## PM tenant SOA banking and read-only preflight - 1 December 2026

User-authorised scope: deploy the revised PM read-only preflight and add receiving
bank details to tenant SOA. Reuse bil_bank_detail, bil_property_payment_account and
bil_property.bank_detail_id; no new banking schema or migration. The existing
pm_bank_id_003 repairs bank ID generation only and was tested on local TEMP tables.
Banking Details from the Tenant Ledger supports capture/edit, portfolio account
reuse and an explicit per-property Tenant SOA receiving-account selection. Multiple
properties may share an account. New captures establish property-link provenance
without inferring rental/utilities purpose or changing the designated account.
Never expose/adopt unrelated managers' accounts through a global register or ID;
unlinked legacy rows without portfolio provenance remain hidden. Preserve existing
cross-portfolio/archived-account edit restrictions and legacy property bank links.

New statements show Account Holder, Bank Name, Account Number, Branch Code,
Account Type and Payment Reference in one table. Reference is the persisted permanent
debtor code, never recalculated from an edited name or replaced by a legacy alias.
Absent code schema shows a pending-reference notice; no migration is auto-run.
Preview/Print/PDF/Email reuse the statement content. Email reuses the standard AIT
mailer and existing durable PM Output duplicate-send receipts, with signed stale-
preview checks, CSRF and current property/tenant ownership. Saved historical PDFs
and lease snapshots are never regenerated or rewritten. Ledger arithmetic, METSOA,
tariffs, token charging and existing financial records remain unchanged.

The revised preflight was first published in 68144103964a5614ea178dcc0270c6905cb4bfb2.
Run scripts/pm_debtor_lifecycle_preflight.py --expected-commit with the exact final
deployed SHA. It verifies the live unit/property trigger/function rather than
blanket-rejecting it: the reviewed UPDATE OF property_id,sectional_unit_id trigger
is not invoked by the customer_code-only backfill. Preserve the trigger and its
integrity function. Identity, full ancestry/plan, schema/privilege/collision,
relationship consistency and SELECT-only code projection checks remain fail-closed.
The script is read-only and grants no migration approval. See
[preflight instructions](docs/pm_debtor_lifecycle_preflight.md) and
[SOA banking implementation and verification](docs/pm_soa_banking.md).

Verification: 76 focused tests passed; 3 older tests skipped. Coverage includes
local guarded TEMP PostgreSQL integration, actual PDF rendering and visual inspection,
headless print/email controls, and existing PM/shared Output regressions. Three older bank tests still require the absent external owner-stage2
worktree; the new self-contained suite covers the banking operations and ID repair.
Production preflight, production banking readiness, native Windows printing and real
email delivery remain unverified. No production migration or record was changed.
RCM, Folder Management and all unrelated functionality remain on HOLD.


## PM month-end workflow, Rent/METSOA Registers and SOA layout - 1 December 2026

**Completed production migration:** Production migration `pm_debtor_lifecycle_001` has
been successfully committed and verified by the user. **Do not rerun it.** No new
database migration or production write is required or executed by this work.

1. **Archived Debtors navigation:** Archiving a debtor returns to the active Debtor
   Register (`debtors=1`) under an active debtor context when available (hiding the
   archived-debtor ledger banner on the active register). Archived debtors remain
   accessible through Archived Debtors with preserved historical transactions,
   outstanding balances, historical statements, payment collection and Restore.
   No transactions are ever transferred between debtors.
2. **Permanent Debtor Codes:** PM displays the persisted permanent debtor code
   (`bil_tenant.customer_code`, e.g. `MAR014`) throughout Fixed Charges, Rent
   Register, Tenant Register/Selection, Tenant Ledger, SOA and payment references.
   Legacy `TR-...` references remain preserved internally in tenant notes and
   `tenant_reference.resolve()` for historical integrity.
3. **Debtor Receiving Bank Account:** Add/Edit Debtor now includes a Receiving Bank
   Account selector populated strictly from the manager's existing PM Banking
   Register (`bil_bank_detail` / `bil_property_payment_account` / `bil_property`)
   and persisted to the existing `bil_tenant.bank_detail_id` column. The same bank
   account may serve multiple debtors and properties within the manager's portfolio;
   cross-manager accounts are rejected. The standalone Banking Details button was
   removed from the Tenant Ledger. SOA automatically retrieves the debtor's assigned
   receiving bank account (including `Branch`) and falls back to the existing
   property-level receiving account (`bil_property.bank_detail_id`), preserving
   existing property banking associations and historical statements.
4. **Fixed Charges — Rent Register:** Lease remains the single source of rental
   amounts (no duplicate manual rent capture). Lease-to-debtor linkage in
   `lease_soa_rent_plan.py` now resolves Lease Kit drafts by explicit `tenant_id`,
   verified `identity_number`/`tenant_reference` when `tenant_id` was dropped,
   non-draft active statuses, and existing `bil_lease` records. Monthly rent
   schedules retrieve initial rent and scheduled lease increases (`adjustment_1..3`).
   The Rent Register displays **Month | Debtor Code | Rental Amount | Status | Action**
   and uses the shared atomic `lease_soa_posting.post_register_charge()` primitive
   to post a selected due month as `Rent Due`, mark it `Posted` (`Closed`), and
   prevent duplicate posting without enabling automatic posting merely because a
   lease exists.
5. **METSOA Register:** Existing METSOA calculations, tariffs and report layout
   remain completely unchanged. `lease_soa_metsoa_register.py` reuses the existing
   append-only `bil_utilities_capture_audit` (`kind='metsoa_register'`) table and
   shared `lease_soa_posting.post_register_charge()` primitive to implement
   **Generated METSOA -> METSOA Register -> Assign to Debtor -> Post to SOA -> Close**.
   The register displays **Month | Property | METSOA Amount | Assigned Debtor | Status | Action**,
   enforces active property-debtor assignment, atomically posts `Metro Charges` and
   closes the METSOA in one transaction, prevents duplicate posting, preserves the
   original METSOA and ledger linkage, and retains View / Print access. Corrections
   for both Rent and METSOA use the existing audited reversal mechanism in
   `lease_soa_corrections.py`.
6. **Statement of Account Layout:** `pm_soa_statement.html`, `pm_soa_bank_table.html`,
   `pm_soa_pdf_base.html` and `pm_soa_statement.css` match the supplied Access report
   (`rpt21NanSoa.pdf` / `01-06-2026-Soa.pdf`) across Preview, Print, PDF and Email:
   letterhead/logo + centered Statement of Account + issuer contact header;
   side-by-side **Details Section** and **Direct Payment Details** (with permanent
   debtor code as Reference); prominent bold centered balance callout handling
   debit (`Is Now Due`), zero and credit balances; **No. | Date | Details | Debit | Credit | Balance**
   transaction table with Opening Balance, running balance and right-aligned
   monetary columns; and `E&OE` (left) / page numbering (right) footer.

Verification: **153 passed, 26 subtests passed** on guarded local TEMP PostgreSQL
(`test_pm_month_end_workflow.py` plus full PM SOA banking, statement, debtors,
lifecycle, rent plan, METSOA transfer, fixed, ledger, corrections, branding,
navigation, recent, reminders, utilities and central utilities output suites).
Actual rendered PDF was inspected visually (`tmp/pm-soa-banking-review/statement.png`)
and matches the reference layout. Python and Jinja2 syntax checks and `git diff --check`
pass. No production database migration or write was executed.
RCM, Folder Management, ProTrade and unrelated functionality remain on HOLD.


## PM live-feedback follow-up: Rent Register linkage, Lease Deposit & simplified METSOA workflow - 1 December 2026

Follow-up after live verification on `2526d330` (Permanent Debtor Code `MAR014`, Opening
Balance and METSOA posting R13,422.94 confirmed working; Rent Register, Deposit and
METSOA workflow simplification addressed below). No database migration or production
write was added or executed; `pm_debtor_lifecycle_001` remains completed and must not
be rerun.

1. **Rent Register & Lease-to-Debtor Linkage (`lease_soa_rent_plan.py`, `pm_soa_rent_plan.html`):**
   - Accepts formatted ZAR rent/deposit values (`R 35,000.00`, `35,000.00`, `35000`),
     `YYYY/MM/DD` dates, derived duration from `commencement_date` + `expiry_date`,
     and ignores non-applicable adjustment placeholders.
   - Resolves Lease Kit drafts for an active debtor across explicit manager-approved
     lease links (`bil_utilities_capture_audit`, `kind='pm_rent_lease_link'`, never
     mutating signed lease drafts), exact `tenant_id`, and (where a draft's lessee is
     absent or points to an archived tenant) normalized identity number, debtor code /
     legacy reference, legal name, or email, preferring drafts with captured rent over
     blank drafts while never stealing drafts claimed by another active debtor.
   - When no draft auto-matches, displays unlinked/archived-lessee property drafts
     (lessee, monthly rent, deposit, period) with a one-click **Link Lease to `<debtor_code>`**
     action, and reports exact missing period fields when rent is present without dates.
2. **Lease Security Deposit (`lease_soa_rent_plan.py`, `pm_soa_rent_plan.html`):**
   - Retrieves `deposit_amount` from Lease Financial capture (`_amounts.deposit_amount` /
     `s1-28`) and displays **Lease Security Deposit** above the Rent Register.
   - Posts once atomically via `lease_soa_posting.post_register_charge()` as
     `Security Deposit` (deterministic key `PMDEPOSIT:{tenant_id}:{property_id}`),
     marks the deposit `Posted — Dxxxx` (`Closed`), prevents duplicate posting, and
     never auto-posts merely because a lease exists.
3. **Simplified METSOA Workflow (`lease_soa_metsoa_register.py`, `pm_metsoa_register*.html`, `pm_soa_metsoa.html`, `routes.py`):**
   - METSOA calculations, tariffs and report layout remain completely untouched.
   - Managers can now load a completed METSOA month directly inside Fixed Charges ->
     Utilities or the METSOA Register (`Load Completed METSOA (Month)`), with automatic
     recipient resolution and automatic debtor pre-assignment when a property has a
     single active debtor.
   - Assigning a debtor and posting `Metro Charges` to SOA + closing the METSOA now
     complete in a single click (**Select debtor -> Post to SOA**), while keeping
     separate `Assign`, `View / Print` and `Ledger` actions available.

Verification: **164 passed, 26 subtests passed** across all 19 focused PM suites on
guarded local TEMP PostgreSQL (`test_pm_month_end_workflow.py` + PM SOA rent plan,
METSOA transfer, banking, statement, debtors, lifecycle, fixed, ledger, corrections,
branding, navigation, opening, recent, reminders, utilities and central utilities output).
Python/Jinja2 syntax checks and `git diff --check` pass. Live Render verification is
pending deployment. RCM, Folder Management, ProTrade and unrelated functionality remain on HOLD.


## PM accounting workflow, SOA Finalisation, Direct Editing & Issuer/METSOA refinements - 1 December 2026

Focused corrections following live PM testing (`Capture -> Correct -> Review -> Finalise -> Lock`).
Reuses the existing `bil_utilities_capture_audit` table (`kind='soa_finalised'` and
`kind='ledger_edit'`, both <= 20 chars); **no new database migration was required or executed**,
and `pm_debtor_lifecycle_001` remains completed and must not be rerun.

1. **Rental Allowance (`lease_soa_posting.py`):**
   - Added **Rental Allowance** to `CREDIT_DESCRIPTIONS`, reducing the debtor's balance via a
     negative signed-rand credit stored as `kind='allowance'` (never treated as money received
     `kind='payment'`), while preserving all existing credit descriptions and historical rows.
2. **Registered Recipient Selection (`municipal_metsoa.py`, `utilities_output.html`, `metsoa_recipient_form.html`, `pm_metsoa_register_table.html`):**
   - Excluded archived debtors from active recipient dropdowns (`recipient_choices()`), and
     displayed permanent debtor codes consistently alongside names (e.g. `MAR014 — Marelise Van Der Merwe`).
   - Preserved read access to archived debtors for historical statements and debt collection.
3. **METSOA Posting Dates & Descriptions (`lease_soa_metsoa_register.py`):**
   - Retrieves the billing period from the original METSOA, posts with accounting date equal to
     the METSOA billing period end date (e.g. `2026-10-31`) and description `Metro Charges — October 2026`.
   - Retains the actual posting timestamp (`recorded_at` / `posted_at`) internally for audit.
   - Allows correcting the METSOA accounting date before SOA finalisation while locking calculated
     amounts against direct edits. METSOA calculations, tariffs and report layout remain unchanged.
4. **SOA Date Range & Opening Balance vs Balance Brought Forward (`lease_soa_statement.py`, `lease_soa_ledger.py`, `pm_soa_statement.html`, `pm_soa_statement.js`):**
   - Distinguishes original **Opening Balance** from accumulated **Balance Brought Forward**.
   - Avoids duplicating the original Opening Balance when it falls inside the selected period
     with no prior activity, orders Opening Balance first on its date, and clears stale optional
     From/To inputs when changing Month in the SOA period selector.
5. **SOA Issuer Details & Bank Name Formatting (`lease_soa_banking.py`, `lease_soa_branding.py`, `pm_soa_branding.html`, `pm_soa_brand_header.html`):**
   - Retrieves registered Issuer Name, Address, Telephone and Email strictly from selected
     letterhead configuration (including optional `Telephone` and `Email` fields on Simple
     Letterhead) and registered PM property owner/lessor records (`bil_owner_identity` /
     `_contracting_lessors`). Never substitutes login credentials (`current_user.name`/`email`).
   - Formats bank names cleanly for display (e.g. `fnb` -> `FNB`, `absa` -> `ABSA`, `standard bank` -> `Standard Bank`) while preserving Direct Payment Details and permanent debtor references.
6. **Direct Editing of Unfinalised Transactions & Separate Internal Audit (`lease_soa_corrections.py`, `pm_soa_ledger.html`, `routes.py`):**
   - Before SOA finalisation, ordinary transactions and the original Opening Balance can be
     edited directly in place (Date, Description, Amount, Direction), retaining original `id`
     and `ref`, recalculating running balances and SOA figures, and recording previous/corrected
     values, ref, actor and timestamp strictly internally in `bil_utilities_capture_audit`
     (`kind='ledger_edit'`) without cluttering the customer ledger or SOA.
   - Source-linked Rent, Deposit and METSOA entries block direct amount/description overrides
     (preserving source integrity) while allowing pre-finalisation accounting date corrections.
7. **SOA Finalisation & Locking (`lease_soa_finalisation.py`, `lease_soa_banking.py`, `lease_soa_posting.py`, `pm_soa_statement.html`, `routes.py`):**
   - Preview, Print, PDF and Email never lock transactions.
   - Explicit **Finalise SOA** action atomically preserves an immutable finalised statement
     snapshot (`bil_utilities_capture_audit`, `kind='soa_finalised'`), records finalisation date
     and responsible user, locks contributing transactions, blocks backdated postings/edits on
     or before `locked_through_date`, and routes post-finalisation corrections through the
     existing audited reversal + replacement mechanism dated after `locked_through_date`.

Verification: **168 passed, 26 subtests passed** across all 19 focused PM suites on guarded
local TEMP PostgreSQL (including `test_pm_month_end_workflow.py`, `test_pm_soa_corrections.py`,
`test_pm_account_lifecycle.py`, `test_pm_soa_statement.py`, `test_pm_soa_banking.py`,
`test_pm_soa_opening.py`, `test_pm_soa_rent_plan.py`, `test_pm_soa_metsoa_transfer.py`,
`test_pm_soa_debtors.py`, `test_pm_debtor_lifecycle_v2.py`, `test_pm_soa_fixed*.py`,
`test_pm_soa_ledger.py`, `test_pm_soa_branding.py`, `test_pm_soa_navigation.py`,
`test_pm_soa_recent.py`, `test_pm_soa_reminders.py`, `test_pm_soa_utilities.py` and
`test_pm_central_utilities_output.py`). Rendered SOA PDF visually inspected (`statement.png`).
Python/Jinja2 syntax checks and `git diff --check` pass. No production database migration or
write was executed. RCM, Folder Management, ProTrade and unrelated functionality remain on HOLD.


## PM Owner Short Name for SOA Issuer Header & In Account with - 1 December 2026

Focused presentation update reusing existing `bil_utilities_capture_audit` configuration
storage (`kind='owner_short_name'` and `kind='soa_short_name'`, both <= 20 chars) — **no
database migration required or executed**.

1. **Optional Owner Short Name (`owner_short_name.py`, `owner_management.py`, `owner_assignment_preview.html`, `assigned_owners.html`):**
   - Added optional **Short Name** field (max 100 chars, e.g. `Nanhoo` for Almond) and a
     **Use Short Name on SOA for this property** checkbox to Owner Setup.
   - Preserves all registered owners' full legal names (`bil_owner_identity.display_name`),
     ownership records, Lease details, banking details and historical finalised statements.
2. **SOA Short Name Selection & Display (`lease_soa_branding.py`, `pm_soa_branding.html`, `lease_soa_banking.py`, `pm_soa_statement.html`, `routes.py`):**
   - Added **SOA Issuer Short Name** selector on the property Letterhead / SOA Branding hub
     so managers can select or clear any active registered owner's Short Name for the SOA.
   - When selected (e.g. `Nanhoo`), displays consistently across Preview, Print, PDF and Email:
     - SOA header: **`NANHOO`**
     - In Account with: **`Nanhoo`**
   - When no Short Name is selected, retains the existing issuer name unchanged.
   - Historical finalised SOAs retain their immutable `issuer_snapshot` untouched.

Verification: Focused PM verification (**43 passed** across `test_pm_month_end_workflow.py`,
`test_pm_soa_branding.py`, `test_pm_soa_banking.py`, `test_pm_soa_statement.py` and
`test_pm_account_lifecycle.py`) including actual PDF and Email PDF text verification for
`NANHOO` / `Nanhoo` and immutable finalised SOA preservation. Python/Jinja2 syntax checks
and `git diff --check` pass. No database migration was added or run.
RCM, Folder Management, ProTrade and unrelated functionality remain on HOLD.


## PM SOA Print, PDF & Email Layout Consistency - 1 December 2026

Focused presentation update ensuring the Preview SOA layout (complete letterhead,
`In Account with`, repeated column headings, and per-page `E&OE` / `Page X of Y` footer)
prevails across Preview, Print, Download PDF and Email — **no database migration required or
executed**.

1. **Print Routed Through Shared PDF Renderer (`lease_soa_banking.py`, `pm_soa_statement.html`, `pm_soa_statement.js`, `pm_soa_statement.css`):**
   - Added `disposition=inline` support (with `X-Frame-Options: SAMEORIGIN`) on the signed
     `pm_soa_statement` PDF endpoint so clicking **Print Statement** fetches and prints the
     exact server-rendered PDF via a hidden iframe (falling back to opening the PDF tab if
     blocked), eliminating browser-generated date/time, browser page title, website URL,
     browser page numbering, site navigation and the AIT website footer.
   - Added cache-busting query versions (`v=20261201`) on `pm_soa_statement.css` and
     `pm_soa_statement.js`, and hardened `@page` / `@media print` CSS (including Chromium
     margin-box suppression and footer rules) for direct browser printing.
2. **Consistent Header, Letterhead Assets & Per-Page Footer (`pdf_render.py`, `lease_soa_banking.py`, `pm_soa_pdf_base.html`, `pm_soa_statement.html`):**
   - Embedded uploaded property logo and letterhead PNGs as inline base64 data URIs during
     server-side PDF rendering so authenticated assets render reliably without loopback HTTP
     cookie failures.
   - Configured per-page footers (`E&OE` left-aligned, `Page X of Y` right-aligned with top
     rule) in both `wkhtmltopdf` (`footer-left` / `footer-right` / `footer-line`) and
     WeasyPrint (`@page` `@bottom-left` / `@bottom-center` / `@bottom-right`), while hiding
     the static HTML preview footer in PDF output to prevent duplicate footers.
   - Enforced `thead { display: table-header-group; }`, `tfoot { display: table-row-group; }`,
     and `tr { break-inside: avoid; page-break-inside: avoid; }` so multi-page composite
     statements repeat transaction column headings on subsequent pages and keep closing
     totals at the end.
3. **Preservation:**
   - Accounting calculations, transaction records, Short Name configuration, banking details,
     finalisation functionality and historical finalised statements remain completely unchanged.

Verification: Focused PM verification (**44 passed** across `test_pm_month_end_workflow.py`,
`test_pm_soa_banking.py`, `test_pm_soa_statement.py`, `test_pm_soa_branding.py` and
`test_pm_account_lifecycle.py`) on guarded local TEMP PostgreSQL, including actual rendered
PDF inspection (`monthly_single_page.png`, `composite_page_1.png`, `composite_page_2.png`)
confirming single-page monthly (`Page 1 of 1`) and two-page composite (`Page 1 of 2`,
`Page 2 of 2`) output with `Statement of Account`, `NANHOO` letterhead, registered address/
phone/email, `In Account with: Nanhoo`, repeated transaction column headings on Page 2,
`E&OE` left / `Page X of Y` right footers, and absence of browser/site chrome.
Python/Jinja2 syntax checks and `git diff --check` pass. No database migration was added or
executed. RCM, Folder Management, ProTrade and unrelated functionality remain on HOLD.


## PM Meter Readings comparison row (Part 1) - 2 December 2026

Focused presentation and warning addition for Property Management Meter Readings (`Part 1`
only) reusing existing `bil_meter_reading` property-scoped queries — **no database migration
required or executed**.

1. **Reading Comparison Row (`utilities_capture.py`, `utilities_capture.html`, `pm_reading_comparison.js`):**
   - Added a compact read-only comparison row (`#reading-comparison-row`) inside the Meter
     Readings capture/edit form (`#utilities-capture`) displaying:
     - **Previous Reading Date**
     - **Previous Meter Reading** (with `kL`/`kWh` unit)
     - **Current Meter Reading**
     - **Calculated Consumption** (exact decimal subtraction `current - previous`)
   - Displays a visible amber alert (`#reading-comparison-warning`, `role="alert"`) whenever
     the entered current reading is **equal to or lower than** the previous reading, and adds
     the matching non-blocking backend post-save warning when a saved reading equals the
     preceding recorded reading (alongside the existing lower-reading warning).
   - Server-renders initial preview values (including Edit mode, excluding the edited record
     itself) and updates live in the browser when changing Meter, Reading Date, or Reading
     using property-scoped reading history (`#reading-history-data`).
2. **Preservation & Scope Holds:**
   - Existing reading capture, validation, duplicate-month confirmation, deletion, audit
     trails, historical records, `bil_consumption` calculations, and MAR (`kind='statements'`)
     remain completely unchanged.
   - **On HOLD:** Part 2 (Franchise control in Admin -> Security -> Bridge), Part 3 (PM
     navigation redesign), Part 4 (Global Token Wallet integration), plus existing RCM,
     Folder Management, ProTrade and unrelated holds.

Verification: Focused PM Meter Readings verification (**26 passed** across
`test_pm_reading_comparison_row.py`, `test_pm_reading_capture_success.py`,
`test_pm_reading_display.py`, `test_pm_decreasing_readings.py` and
`test_pm_utilities_capture.py`) on guarded local TEMP PostgreSQL, including Playwright
headless browser coverage of live previous/current/consumption updates, exact decimal
subtraction, equal/lower warnings, historical date switching, no-previous-reading handling,
and save persistence. Python/Jinja2 syntax checks and `git diff --check` pass. No database
migration was added or executed.


## Admin -> Security -> Bridge Franchise programme control (Part 2) - 2 December 2026

Small, surgical central configuration addition for `Part 2` only, reusing the existing
Global Franchise module (`app/franchisees.py`) and existing PostgreSQL `system_settings`
table (`key VARCHAR(255) PRIMARY KEY`, `value VARCHAR(255) NOT NULL`) — **no database
migration required or executed**, and **no Render environment variables introduced**.

1. **Central Franchise Participation Helpers (`app/franchisees.py`):**
   - Added shared helpers (`franchise_programme_settings`, `is_franchise_enabled`,
     `set_franchise_programme_enabled`) storing per-programme flags in `system_settings`
     as `franchise_enabled_<slug>` (`'1'` = ON, `'0'` = OFF).
   - Preserves the existing ProTrade (`slug='mechanic'`) configuration by defaulting
     `mechanic` to **ON** (`ProTrade` — `Business document preparation for trade clients.`)
     and all other programmes to **OFF** until explicitly changed by Administration.
   - Updated `programme_data()` to read active `auth_subject` rows filtered through the
     central Franchise participation flags (falling back cleanly to ProTrade when
     `system_settings` is absent or no explicit override exists), never granting programme
     access, altering enrolments/seats, or touching financial/token records.
2. **Admin -> Security -> Bridge Control (`app/admin/security/modules_control.py`, `templates/admin/bridge_modules_control.html`):**
   - Added a **Franchise** ON/OFF column against each active programme alongside existing
     **Show on Bridge** controls, enforcing Admin authorization (`is_admin()`) and CSRF.
   - Saving updates both Bridge visibility and central `franchise_enabled_<slug>` settings
     without affecting hidden system slugs (`admin_general`, `spv`, `tpx`, `sms`),
     existing programme access controls, franchise registrations, financial records, or
     token transactions.
3. **Scope Holds Preserved:**
   - **On HOLD:** Part 3 (PM navigation redesign), Part 4 (Global Token Wallet integration),
     and all existing RCM, Folder Management, ProTrade, and unrelated holds.

Verification: Minimum focused verification (**3 passed** in `0.67s` across
`test_admin_bridge_franchise_control.py` and
`test_franchisee_registration.py::FranchiseeTests::test_dashboard_menu_and_franchise_offerings_ignore_personal_enrolments`)
on guarded local TEMP PostgreSQL (`ait_local_db`), covering non-admin `403`, ProTrade default
ON / other programmes default OFF, toggling programmes ON/OFF in Admin -> Security -> Bridge,
immediate reflection in Global Franchise Available Franchise Programmes, and byte-identical
preservation of `franchise_registration`, `mech_shops`, `protrade_document`, `user_enrollment`,
and `franchise_license`. Python/Jinja2 syntax checks and `git diff --check` pass. No database
migration was added or executed.


### Part 2 live-verification follow-up - 2 December 2026

Follow-up after live production verification of `dfee28f0` — **no database migration
required or executed**, reusing existing `system_settings` and `app/franchisees.py`.

1. **Consistent Programme Display Names (`programme_name.html`, `franchisees.py`, `bridge_modules_control.html`, `bridge_dashboard.html`):**
   - Extended `programme_name(value, slug=None)` and shared `programme_display_name(slug, raw_name)`
     so legacy `billing` (`Billing`) renders consistently as **Property Management**, `retire`
     as **Retirement Centre Management**, and `mechanic`/`protrade` as **ProTrade** across
     Admin Bridge, user Bridge and Available Franchise Programmes without altering database
     slugs, routes or records.
2. **Global Franchise Tile Bridge Visibility (`franchisees.py`, `modules_control.py`, `bridge_modules_control.html`, `bridge/routes.py`, `modes/routes.py`, `bridge_dashboard.html`):**
   - Previously `bridge_dashboard.html` unconditionally included `franchisees/_bridge_tile.html`
     for non-admin users because Global Franchise is not an `auth_subject` row.
   - Added central `system_settings` flag `bridge_show_global_franchise` (default ON) with
     `is_global_franchise_bridge_visible()` / `set_global_franchise_bridge_visible()`, exposed
     as a dedicated **Franchise (Global Module)** row in Admin -> Security -> Bridge (`Show on
     Bridge` ON/OFF; Franchise column `N/A (Global Module)`), keeping global tile visibility
     separate from individual programme Franchise participation.
3. **ProTrade Default Recognition & Explicit-Setting Preservation (`franchisees.py`, `modules_control.py`, `bridge_modules_control.html`):**
   - Escaped SQL `LIKE` underscores in `franchise_programme_settings()` and widened ProTrade
     default-ON matching (only when no explicit `system_settings` entry exists) to cover
     `mechanic` / `protrade` slugs (case-insensitive) and `ProTrade` name, while strictly
     preserving any existing explicit `'0'`/`'1'` administrative setting without blindly
     resetting it and preventing the fallback from re-adding an explicitly disabled ProTrade row.

Verification: Minimum focused verification (**4 passed** in `1.02s` across
`test_admin_bridge_franchise_control.py` and
`test_franchisee_registration.py::FranchiseeTests::test_dashboard_menu_and_franchise_offerings_ignore_personal_enrolments`)
on guarded local TEMP PostgreSQL (`ait_local_db`), plus Python/Jinja2 syntax checks and
`git diff --check`. Part 3, Part 4 and all unrelated HOLD items remain preserved.


### Part 2 Bridge Franchise tile enrolment gating - 2 December 2026

Follow-up after live verification showing the Franchise tile still appeared on a Property
Management-only user's Bridge while Property Management Franchise participation was OFF.
Reuses existing `system_settings` (`bridge_show_global_franchise` + `franchise_enabled_<slug>`)
and existing user programme enrolments — **no new configuration settings, tables, or migrations**.

- Added `should_show_franchise_bridge_tile(enrolled_subjects)` in `app/franchisees.py` and
  wired `app/bridge/routes.py` and `app/modes/routes.py` so the user Bridge Franchise tile
  renders **only when BOTH**:
  1. Global Franchise Bridge visibility (`bridge_show_global_franchise`) is ON, **AND**
  2. At least one of the user's non-archived enrolled Bridge programmes has Franchise
     participation enabled (`is_franchise_enabled()`).
- Existing Franchise registrations, earnings, financial records and direct access to historical
  records remain completely unchanged.

Verification: Minimum focused verification (**4 passed** in `1.26s` in
`test_admin_bridge_franchise_control.py` on guarded local TEMP PostgreSQL `ait_local_db`),
explicitly confirming Bill (Property Management only, Franchise OFF -> tile hidden), Happiness
(ProTrade, Franchise ON -> tile visible), Global Franchise OFF (tile hidden for both users),
and preserved historical Franchise registration/activity access. Python syntax and
`git diff --check` pass. Parts 3 and 4 remain on HOLD.


## Admin styling polish & PM Navigation Redesign (Part 3) - 2 December 2026

Part 2 verified live in production (corrected Franchise logic preserved). Implemented
`Part 3` only — **no database migration required or executed**.

### A. Admin Styling Corrections
1. **Platform Modules Control (`bridge_modules_control.html`, `modules_control.html`):**
   - Moved **Save Changes** from the bottom to the top right directly below **Back**, both
     right-aligned, submitting the existing form via HTML5 `form="..."` attribute with all
     existing save functionality preserved.
2. **Admin Hub (`layout.html`, `bridge_dashboard.html`):**
   - Enabled `ait_admin.css` and `data-ait-admin="true"` on `#app-main` when rendering the
     platform Admin Hub (`platform_admin_bridge=True`), added the top teal color strip and
     bordered card container, and kept **General**, **Programs**, **Security**, and **API**
     in their existing 2x2 grid with all links and ordinary user Bridge styling preserved.

### B. PM Navigation Redesign
- **Property-First Flow (`property_management.py`, `routes.py`, `lease_management.py`, `pm_hub.html`, `menu.html`):**
  - `Bridge -> Property Management` (`/billing/dashboard`) now opens **Select Property**
    before exposing property management hubs (with a link to register/manage properties if
    needed).
  - Once a property is selected (validated against `manager_id == current_user.id` and
    retained in `session['pm_selected_property']` + URL `property_id`), displays the
    selected property name prominently with a **Change Property** button and the 5-item PM
    hub navigation routing to existing functionality:
    - **Property & Owner** (`billing_bp.property_owner`)
    - **Lease Hub** (`billing_bp.pm_lease_management`)
    - **Ledger Hub** (`billing_bp.tenant_accounts` with `workflow='ledger'`)
    - **Utilities Hub** (`billing_bp.utilities_hub`)
    - **Output** (`billing_bp.utilities_output` with `origin='hub'`)
  - Removed **Folders** from the PM navigation menu (`menu.html` / `pm_hub.html`) only;
    underlying folder routes/code remain untouched.
  - Updated Back links on `property_owner.html`, `lease_management.html`,
    `utilities_hub.html`, `pm_soa_ledger.html`, `tenant_accounts.html`,
    `utilities_output.html` (`origin='hub'`), and `property_portfolio.html` to preserve the
    selected property context. All calculations, registers, forms, financial records and
    manager isolation remain unchanged.

Verification: Minimum focused verification (**6 passed** in `1.45s` across
`test_part3_admin_styling_and_pm_nav.py` and `test_admin_bridge_franchise_control.py`) on
guarded local TEMP PostgreSQL (`ait_local_db`), plus Python/Jinja2 syntax checks across all
modified files and `git diff --check`. No database migration was added or executed.
**Part 4 (Global Token Wallet integration)** and all unrelated HOLD items remain on HOLD.


## PM 6-Tile Dashboard, Global Token Wallet & Utilities Token Charges (Part 4A) - 2 December 2026

Implemented `Part 4A` only — **no database migration required or executed** (reuses existing
`ait_token_wallet`, `ait_token_transaction`, `universal_token_tariff`, and
`bil_utilities_capture_audit` tables).

1. **PM Main Dashboard (`pm_hub.html`):**
   - Removed the duplicate horizontal menu bar from the PM main dashboard and displayed six
     equal-sized tiles in two rows (`md:grid-cols-3`, `h-full`):
     - Row 1: **Property & Owner**, **Lease Hub**, **Ledger Hub**
     - Row 2: **Utilities Hub**, **Output**, **Wallet & Tokens**
   - Retained the selected property banner, **Change Property**, and **Back** buttons using
     established AIT styling standards.
2. **Rent Reminder Placement (`pm_hub.html`, `property_owner.html`, `pm_soa_ledger.html`, `tenant_accounts.html`, `routes.py`):**
   - Removed the rent reminder block from the PM main dashboard and Property & Owner page.
   - Preserved rent reminders and rent posting within the **Ledger Hub** (scoped to
     `pm_soa_ledger` / `tenant_accounts`, with **Later** returning to `pm_soa_ledger`).
3. **Global Wallet & Tokens Integration (`payments/routes.py`, `wallet_topup.html`, `payments/success.html`):**
   - Connected the **Wallet & Tokens** tile directly to the existing manager-owned global
     Token Wallet (`/payments/wallet/topup/billing`), reusing existing wallet balance, token
     purchases, Paystack integration, transaction history, and central pricing. No separate
     PM wallet created.
   - Retains the manager's selected property in `session['pm_selected_property']` so returning
     via **Back** or Paystack success preserves the active property.
4. **Central-Priced Utilities Token Charges (`utilities_tokens.py`, `admin/general/routes.py`, `municipal_accounts.py`, `utilities_configuration.py`, `utilities_capture.py`):**
   - Uses `universal_token_tariff` (`program_slug='billing'`, editable in Admin -> Security ->
     Token Tariffs; 1 token = R1 in South Africa) with central tariff entries:
     - `meter_registration_per_meter` (initial: 10), `meter_registration_minimum` (initial: 20)
     - `municipal_reconciliation_per_bill` (initial: 10), `municipal_reconciliation_minimum` (initial: 20)
   - **Meter Registration:** 10 tokens/meter with a once-off minimum of 20 tokens per new
     property; additional meters attract 10 tokens each (after any unused minimum credit);
     editing existing meters and existing historical meters incur 0 tokens (no retrospective
     charging).
   - **Municipal Bill Reconciliation:** 10 tokens/bill with a once-per-month minimum of 20
     tokens per property (1 bill -> 20, 2 bills -> 20, 3 bills -> 30, 8 bills -> 80); reopening,
     editing, or repeating an already-charged reconciliation incurs 0 tokens.
   - **Always Free:** Meter reading capture/corrections, METSOA generation, all reports,
     preview, printing, PDF downloads, and emailing remain untouched and free.
   - Enforces advisory locks, manager isolation, sufficient-balance validation (HTTP 402 with
     atomic rollback), duplicate-charge protection via `bil_utilities_capture_audit`
     (`pm_token_meter` / `pm_token_recon`), and descriptive `ait_token_transaction` records
     capturing programme, property, activity, and billing period.

Verification: Minimum focused verification (**6 passed** in `3.04s` across
`test_part4a_pm_wallet_and_utilities_tokens.py` and `test_part3_admin_styling_and_pm_nav.py`)
on guarded local TEMP PostgreSQL (`ait_local_db`), covering 6-tile layout, rent reminder
placement, Wallet back-link property retention, meter registration (1st/2nd/3rd, edit,
pre-4A property, duplicate guard), municipal bill reconciliation (1/2/3/8 bills, edits,
replays, prospective central tariff changes), atomic 402 rollback on insufficient balance,
free meter readings at 0 balance, and cross-manager isolation. Python/Jinja2 syntax checks
and `git diff --check` pass. No database migration was added or executed.
**On HOLD:** Lease Hub token pricing, Ledger Hub token pricing, country-based architecture,
Folder Management, and all unrelated HOLD items.


## PM Lease Hub & Ledger Hub SOA Token Charges (Part 4B) - 2 December 2026

Implemented `Part 4B` only — **no database migration required or executed** (reuses existing
`universal_token_tariff`, `ait_token_wallet`, `ait_token_transaction`, and
`bil_utilities_capture_audit` tables from Part 4A).

1. **Central Token Tariffs (`utilities_tokens.py`, `admin/general/routes.py`):**
   - Added centrally configurable tariffs under `program_slug='billing'` (`Property Management`)
     in `universal_token_tariff`, auto-seeded and editable via Admin -> Security -> Token Tariffs:
     - `lease_new_agreement` (initial: 20 tokens)
     - `lease_renewal` (initial: 20 tokens)
     - `lease_addendum` (initial: 10 tokens)
     - `soa_finalisation` (initial: 10 tokens)
2. **Lease Hub Finalisation Charges (`utilities_tokens.py`, `lease_history.py`, `lease_snapshot.py`, `lease_history.html`, `lease_management.html`):**
   - **New Lease Agreement (20 tokens)** and **Lease Renewal (20 tokens):** Charged flat
     (irrespective of complexity or duration) atomically upon explicit **Finalise Lease** on
     Lease Output (`action='finalise_lease'`). Re-finalising, viewing, downloading, emailing,
     or regenerating an already-finalised lease remains free. Historical leases (`signed_original`
     or approved generations) are detected as historically finalised and are never retrospectively
     charged. Free **Start Lease Renewal** / **Start New Lease** draft controls appear on Lease
     Management once the active lease is finalised, preserving all existing leases and history.
   - **New Lease Addendum (10 tokens):** Pre-validates wallet balance before storage upload and
     deducts atomically in the publish transaction (`store()`, `kind='addendum_draft'`,
     `state='available'`). Failed storage uploads incur 0 tokens. Drafting, clause selection,
     previewing (`addendum_preview`), and viewing/downloading/emailing existing addenda remain free.
   - Insufficient balance returns HTTP `402` with a clear error message and atomic rollback.
3. **Ledger Hub SOA Finalisation Charges (`utilities_tokens.py`, `lease_soa_finalisation.py`, `lease_soa_banking.py`, `pm_soa_statement.html`):**
   - **Statement of Account (10 tokens per debtor per accounting month):** Charged atomically
     inside `lease_soa_finalisation.finalise()` upon successful finalisation of a debtor's SOA.
   - Regenerating, viewing, printing, PDF downloading, emailing, correcting, or re-finalising
     an already-charged or historically finalised (`soa_finalised`) accounting month remains free.
   - Routine ledger activities (debtor registration, rent posting, payment capture, fixed charges,
     adjustments/corrections, ledger enquiries) remain completely free.
   - Insufficient balance returns HTTP `402` with an inline alert banner and rolls back cleanly
     without locking or inserting `soa_finalised`.
4. **Global Wallet Integrity:**
   - Preserves manager-owned global wallet, advisory locks, `FOR UPDATE` balance checks,
     duplicate-charge receipts (`pm_token_lease`, `pm_token_addendum`, `pm_token_soa`),
     cross-manager isolation, and descriptive `ait_token_transaction` audit records.

Verification: Minimum focused verification (**7 passed** in `5.12s` across
`test_part4b_lease_and_soa_tokens.py` and `test_part4a_pm_wallet_and_utilities_tokens.py`)
on guarded local TEMP PostgreSQL (`ait_local_db`), covering new lease & renewal finalisation
(20 tokens), addendum finalisation (10 tokens), preview/draft/regeneration free, storage-failure
rollback, historical preservation, SOA finalisation (10 tokens per debtor per month, same-month
slice/regeneration free, second debtor charged, historical pre-4B month free), prospective central
tariff updates, HTTP 402 atomic rollback on insufficient balance, cross-manager isolation, and
all Part 4A Utilities & Dashboard checks. Python AST, Jinja2 template parse, and `git diff --check`
pass. No database migration was added or executed.
**Preserved on HOLD:** Country-based architecture, Folder Management, and all unrelated HOLD items.


## Comprehensive Post-Part-4B Regression & Financial Integrity Verification - 2 December 2026

Verified all four completed parts of the PM redesign (Parts 1, 2, 3, 4A, and 4B; starting from
`4661bf48`) against the guarded local PostgreSQL test database (`ait_local_db` only; no production
migrations executed).

### 1. Test Execution Summary
- **Comprehensive Suite (Groups A–F, 100 tracked test modules):**
  - `946` tests executed (`65/100` modules fully passing, `613` passed, `141` skipped by pre-existing
    environmental/browser guards, `107` failures, `85` errors).
- **Direct Parts 1–4B & Regression-Fix Re-Verification (`17/17` passed in `10.88s`):**
  - Part 1 (`test_pm_reading_comparison_row`: 3/3), Part 2 (`test_admin_bridge_franchise_control`: 4/4,
    `test_franchisee_registration`: 25/25), Part 3 (`test_part3_admin_styling_and_pm_nav`: 2/2),
    Part 4A (`test_part4a_pm_wallet_and_utilities_tokens`: 4/4), Part 4B
    (`test_part4b_lease_and_soa_tokens`: 3/3), plus verified fix
    (`test_circular_or_cross_property_bulk_reference_rolls_back_every_change`: 1/1).
- **Other Core Modules Passing Cleanly:**
  - Ledger/SOA/Debtors (`test_pm_soa_statement`, `test_pm_soa_banking`, `test_pm_soa_branding`,
    `test_pm_soa_corrections`, `test_pm_soa_debtors`, `test_pm_soa_fixed`, `test_pm_soa_fixed_page`,
    `test_pm_soa_metsoa_transfer`, `test_pm_soa_opening`, `test_pm_soa_rent_plan`, `test_pm_soa_utilities`,
    `test_pm_debtor_lifecycle_v2`, `test_pm_account_lifecycle`), Utilities/Readings/Output
    (`test_pm_utilities_readings`, `test_pm_utilities_output`, `test_pm_central_utilities_output`,
    `test_pm_reading_capture_success`, `test_pm_reading_delete`, `test_pm_reading_display`,
    `test_pm_reading_duplicate_confirmation`, `test_pm_decreasing_readings`,
    `test_pm_historical_reading_edits`, `test_pm_output_email_duplicates`, `test_pm_output_formatting`,
    `test_pm_output_reconciliation_totals`, `test_pm_bulk_meter_linking`,
    `test_pm_meter_exception_charges`, `test_pm_meter_exception_save_workflow`), Lease Hub
    (`test_pm_lease_addendum_selection`, `test_pm_lease_certificate_parties`, `test_pm_lease_sc_import`,
    `test_pm_lease_sc_pdf`, `test_pm_lease_sc_persistence`, `test_pm_lease_final_signatures`, etc.),
    Paystack & ProTrade (`test_budget_paystack_verification`, `test_protrade_paystack_security`,
    `test_protrade_output`, `test_protrade_quote_ledger`, `test_protrade_trade_quotes`,
    `test_protrade_mechanic_quotes`, `test_startup_lazy_imports`).

### 2. Failure Triage & Corrective Fix Applied
- **1 Genuine Regression Found and Fixed (`app/program_billing/utilities_configuration.py`):**
  - `charge_meter_registration()` previously ran before the bulk-meter circular/parent validation
    loop, causing invalid circular bulk-meter saves at zero wallet balance to return HTTP `402`/`503`
    instead of HTTP `400`.
  - **Fix:** Moved `charge_meter_registration()` after the bulk-meter validation and update loop
    (still inside the same atomic transaction prior to `db.session.flush()` / `commit()`).
    Re-verified with `test_circular_or_cross_property_bulk_reference_rolls_back_every_change` (PASS)
    and all 16 Part 1–4B tests (17/17 PASS).
- **Outdated Test Expectations (Intentional Parts 2–4B Behaviour — NOT Regressions):**
  - **Part 4A/4B Token Wallet Enforcement (`402 Insufficient tokens` / `503` missing TEMP wallet/audit
    tables in legacy fixtures):** `test_pm_portfolio_isolation`, `test_pm_utilities_capture`,
    `test_pm_utilities_configuration`, `test_pm_utilities_reconciliation`, `test_pm_utilities_statements`,
    `test_pm_municipal_accounts`, `test_pm_municipal_readings_pdf`, `test_pm_reconciliation_payments`,
    `test_pm_lease_addendum_pdf`, `test_pm_lease_addendum_workspace`, `test_pm_month_end_workflow`.
  - **Part 3/4A Navigation, 6-Tile Dashboard & Rent Reminder Placement:** `test_pm_navigation`,
    `test_pm_directory_layout`, `test_pm_property_management`, `test_pm_soa_reminders`,
    `test_pm_owner_identity_regressions` (missing `utilities_output` route stub in isolated fixture),
    `test_protrade_enrollment` (isolated `app` module stub incompatible with `app.franchisees` import).
- **Pre-Existing Unrelated Fixture Drift (Untouched by Parts 1–4B):**
  - `test_bridge`, `test_auth_bridge_redirects`, `test_pm_owner_config`, `test_budget_bridge_and_wallet`,
    `test_protrade_dashboard`, `test_protrade_document_tokens`, `test_protrade_pricing`,
    `test_protrade_debtor_business_scope`, `test_startup_enrollment_preservation`,
    `test_pm_lease_document_actions`, `test_pm_lease_lessee_persistence`, `test_pm_soa_ledger`,
    `test_pm_soa_display`, `test_pm_soa_navigation`, `test_pm_soa_recent`,
    `test_pm_municipal_metsoa`, `test_pm_output_pdf_failures`, `test_pm_meter_exceptions`.
  - None of these tests were weakened or altered.

### 3. Financial Integrity & Alembic Migration Status
- **Financial Integrity Confirmed:** No retrospective token charges; no duplicate deductions
  (PostgreSQL advisory locks + `FOR UPDATE` + durable `bil_utilities_capture_audit` receipts);
  no deductions on failed/invalid operations (including circular bulk-meter rejection & R2 storage
  upload failures); free activities remain 100% free; minimum registration (20 tokens once-off,
  10/additional meter), monthly municipal reconciliation (20 tokens min once/month, 10/bill:
  1→20, 2→20, 3→30, 8→80), new lease (20), lease renewal (20), new addendum (10), and SOA
  finalisation (10/debtor/month) all verified against central `universal_token_tariff`.
- **Alembic Migration Chain (`migrations/versions/`, 100 revisions, 22 pre-existing heads):**
  - **Zero new migrations introduced or required by Parts 1–4B.**
  - Parts 4A/4B reuse existing `ait_token_wallet`, `ait_token_transaction`, `universal_token_tariff`,
    and `bil_utilities_capture_audit` (`kind VARCHAR(20)` — all new kinds `12–17` chars; requires
    existing `pm_utilities_001` already deployed in production).
  - Pre-existing multi-head structure (22 heads across independent feature tracks) was preserved
    untouched; no migrations were executed.
- **Preserved on HOLD:** Country-based architecture, Folder Management, and all unrelated HOLD items.


## Post-Baseline Corrective Cleanup & Final Regression Reconciliation - 2 December 2026

Executed the approved limited corrective actions following the `cb6e7688` pre-Part-1 baseline
comparison (`HEAD` `809d8923`):

1. **Circular Import Cleanup (`pm_property_context.py`, `property_management.py`, `routes.py`):**
   - Extracted `PM_SELECTED_PROPERTY_KEY`, `remember_selected_property(property_id, user_id=None)`,
     and `clear_selected_property()` into dependency-safe leaf module
     `app/program_billing/pm_property_context.py` (no import of `routes.py` or `billing_bp`).
   - Re-exported the helpers in `property_management.py` and switched `routes.py` (`utilities_hub`,
     `tenant_accounts`) to import from `pm_property_context.py`, preserving selected-property
     retention, manager isolation, and navigation behaviour.
2. **Reusable Token Wallet Test Fixture (`tests/pm_token_test_fixture.py`):**
   - Created `install_pm_token_wallet_fixture(...)` provisioning isolated TEMP tables
     (`ait_token_wallet`, `ait_token_transaction`, `universal_token_tariff`, and optional
     `bil_utilities_capture_audit`) funded for chargeable PM operations without mocking or bypassing
     real atomic token charging.
   - Wired into `test_pm_utilities_configuration.py`, `test_pm_utilities_capture.py`,
     `test_pm_lease_addendum_pdf.py`, `test_pm_month_end_workflow.py`,
     `test_part4a_pm_wallet_and_utilities_tokens.py`, and `test_part4b_lease_and_soa_tokens.py`,
     preserving all dedicated zero-balance, HTTP `402` rollback, duplicate-charge, and historical
     protection assertions.
3. **Test Fixture Stub & Redesign Expectation Alignment:**
   - Updated the outdated fixture stubs in `test_pm_soa_navigation.py`, `test_pm_soa_recent.py`,
     `test_pm_metsoa_setup_safety.py`, `test_budget_bridge_and_wallet.py`, `test_protrade_enrollment.py`,
     and `test_pm_property_management.py`, and aligned the 3 redesign expectation tests
     (`test_pm_directory_layout.py`, `test_pm_property_management.py`, `test_pm_soa_reminders.py`)
     to the approved Parts 2–4B architecture while preserving all substantive security and financial
     assertions.
4. **Final Sequential Verification (Guarded Local `ait_local_db` Only, No Migrations):**
   - **Dedicated Parts 1–4B (`5` modules):** **16/16 PASSED** (`0` failures, `0` errors).
   - **35 Affected Modules (sequential):** Dropped from `107` failures / `85` errors (`192` total on
     `4661bf48`) to **`33` failures / `51` errors (`84` total)** — **`0` new failures or errors vs the
     `cb6e7688` pre-Part-1 baseline (`33` F / `53` E = `86` total)**, with 15 previously-green
     affected modules restored to 100% PASS and 2 baseline `test_pm_municipal_accounts` errors
     incidentally resolved by the TEMP audit fixture.

### Technical Debt on HOLD — Pre-Existing Pre-Part-1 Test Failures (`cb6e7688` Baseline)
The following pre-existing test failures/errors were confirmed on `cb6e7688` prior to Part 1 and
remain untouched on HOLD for a future maintenance exercise (`84` currently remaining on `HEAD`;
`86` on `cb6e7688`):
- **Auth / Bridge / Startup Fixtures:** `test_bridge` (`1` E non-unittest script),
  `test_auth_bridge_redirects` (`13` E `app.auth.rcm_context`),
  `test_startup_enrollment_preservation` (`4` E `operator_mode`),
  `test_budget_bridge_and_wallet` (`1` E `AuthPricing` in Paystack top-up mock).
- **ProTrade Legacy Fixtures/Tests:** `test_protrade_dashboard` (`10` E `mechanic_bp.protrade_output` stub),
  `test_protrade_debtor_business_scope` (`1` F), `test_protrade_document_tokens` (`1` F),
  `test_protrade_pricing` (`1` F).
- **PM Pre-Existing Failures/Fixtures:** `test_pm_owner_config` (`13` E `PM_OWNER_WRITES_APPROVED`),
  `test_pm_navigation` (`9` F), `test_pm_directory_layout` (`1` F), `test_pm_property_management`
  (`1` F `test_dashboard_bridge_and_five_item_menu_order`), `test_pm_lease_document_actions` (`1` F),
  `test_pm_lease_lessee_persistence` (`1` F), `test_pm_soa_display` (`1` F),
  `test_pm_utilities_configuration` (`2` F), `test_pm_utilities_reconciliation` (`4` F, `3` E),
  `test_pm_utilities_statements` (`5` F, `4` E), `test_pm_municipal_accounts` (`2` F, `1` E),
  `test_pm_municipal_metsoa` (`3` F, `1` E).
- **Preserved on HOLD:** Country-based architecture, Folder Management, and all unrelated HOLD items.


## PM Hub Navigation Principle, Property & Owner, Lease Hub & Collective Owner Name - 2 December 2026

Implemented approved live-verification refinements (starting from `7b5f2924`) — **no database
migration required or executed** (Collective Owner Name reuses existing `bil_utilities_capture_audit`
with `kind='collective_owner'`).

### 1. Approved PM Hub Navigation Principle
- The **six-tile PM Dashboard** is the central navigation board for Property Management.
- Within **Property & Owner** and **Lease Hub**:
  - Do not repeat the horizontal PM navigation menu.
  - Do not display **Change Property** (property switching happens on the PM Dashboard).
  - Retain and display the selected property information.
  - **Back** returns directly to the six-tile PM Dashboard, retaining the selected property.
  - **Close** closes the active workspace without leaving the hub.
  - Use **natural-width** action buttons (`inline-flex`), not equal-width buttons, following AIT styling.

### 2. Property & Owner (`property_owner.html`)
- Replaced permanently expanded form/table with three natural-width hub actions:
  **Create Property | Property Register | Close** (both workspaces closed by default; only one open at
  a time; **Close** returns to the clean hub; validation errors keep **Create Property** open).
- Renamed **My Properties** to **Property Register** with the explanatory note:
  *"Click on a property name, address or owner's name to view or edit the corresponding information."*
- Preserved all clickable edit fields, address/owner modals, Property Portfolio, Add Owner, Ledger, and
  Utilities actions.

### 3. Lease Hub & Collective Owner Name (`lease_management.html`, `lease_management.py`, `owner_short_name.py`, `lease_soa_banking.py`, `lease_capture_banking.html`, `lease_kit_view.html`)
- Renamed **Lease Management** to **Lease Hub** with simplified natural-width hub actions:
  **Data Capture | View Lease | Close** (removed Bank, Addendum, Output, and Signed Copy from the
  hub-level menu while preserving contextual access inside Data Capture → Banking and View Lease,
  without restructuring Data Capture or View Lease).
- Removed the **Existing drafts** block from the interface without deleting or interfering with draft
  records, recovery, renewals, or finalisation.
- Renamed **Select Property** to **Property Details**, removed the property dropdown (retaining the
  dashboard-selected property via `pm_selected_property`), enlarged/darkened field text with clear
  labels (Property Name, Saved Address, all Registered Owners), and added manual **Collective Owner Name**
  capture (`POST /billing/leases/property/<property_id>/collective-owner-name`, one per property,
  never auto-generated, editable/clearable, strictly manager- and property-isolated).
- Reused the saved **Collective Owner Name** automatically on Statements of Account (`issuer_details()`),
  preserving full registered legal owner names for formal leases and preserving existing SOA fallback
  behaviour whenever no collective name is captured.

Verification: Minimum focused verification (**4 passed** in `2.30s` in
`test_pm_hub_refinements_and_collective_owner.py`) on guarded local TEMP PostgreSQL (`ait_local_db`),
plus Python AST, Jinja2 template parse, and `git diff --check`. Zero migrations added or executed.
**Preserved on HOLD:** All unrelated HOLD items and pre-existing technical debt.


## AIT Design Standard (Reusable Principles) - 2 December 2026

Apply these nine reusable UI/UX design principles across Property Management hubs and future AIT modules:
1. **Main dashboard serves as the central navigation board.**
2. **Back is positioned at the top right.**
3. **Hub action buttons are left aligned with natural widths.**
4. **Close is right aligned on the action row** (visually separated from left-aligned action buttons, and disabled when no workspace/modal is open).
5. **Only one workspace is active at a time.**
6. **Saved editable information is displayed as clickable text where appropriate.**
7. **Editing takes place in a popup modal.**
8. **Successful saving closes the modal.**
9. **Avoid duplicate navigation buttons across hubs.**


## PM Hub Live-Verification Refinements (Follow-Up to `71189fc1`) - 2 December 2026

Implemented targeted follow-up UI refinements on `71189fc1` with **no backend, workflow, financial, token, SOA, or schema changes** (**no database migration required or executed**):
- **Common Menu Alignment (`property_owner.html`, `lease_management.html`):**
  - Left-aligned natural-width hub action buttons (`Create Property | Property Register` on Property & Owner; `Data Capture | View Lease` on Lease Hub).
  - Right-aligned **Close** on the far right of the same action row (`ml-auto`), visually separated from left actions, disabled whenever no workspace/modal is open, and closing the active workspace without leaving the hub.
  - **Back** remains at the top right and returns to the six-tile PM Dashboard while retaining the selected property.
- **Property & Owner (`property_owner.html`):**
  - Removed the `Actions` column and all row-level `Ledger` and `Utilities` navigation buttons from `Property Register` (`#my-properties-table`), retaining only three columns: **Property**, **Address**, and **Owners**.
  - Preserved all clickable editing links, address/owner edit modals, **+ Add Owner**, and **Property Portfolio**.
- **Lease Hub & Collective Owner Name (`lease_management.html`):**
  - Corrected the **Close** button (`#lease-hub-close`) so it closes any active workspace/modal and returns to the clean Lease Hub with **Property Details** visible (and stays disabled when idle).
  - Removed the permanently displayed Collective Owner Name `<input>` and `Save` button from **Property Details**.
  - Displayed saved Collective Owner Name as clickable text (or clickable `+ Add Collective Owner Name` when unset); clicking opens popup modal `<dialog id="collective-owner-modal">` with editable input, **Save**, and **Cancel**.
  - Successful save posts to existing `/billing/leases/property/<property_id>/collective-owner-name`, closes the modal automatically, updates the displayed clickable text, and returns to the clean Lease Hub; **Cancel** discards unsaved input and closes the modal.
  - Reuses existing storage (`owner_short_name.py`, `bil_utilities_capture_audit` `kind='collective_owner'`) and SOA integration (`lease_soa_banking.py:issuer_details()`) with full manager/property isolation preserved.

Verification: Minimum focused verification (**5 passed** in `5.91s` in `test_pm_hub_refinements_and_collective_owner.py`, including headless Chromium Playwright interactive tests for `Close` state and Collective Owner Name modal) on guarded local TEMP PostgreSQL (`ait_local_db`), plus Python AST, Jinja2 template parse, and `git diff --check`. Zero migrations added or executed.
**Preserved on HOLD:** All unrelated HOLD items and pre-existing technical debt.


## PM Live Production Verification Refinements (Follow-Up to `3e8c9d75`) - 2 December 2026

Implemented approved live-verification refinements with **no database migration required or executed**:
- **PM Dashboard (`pm_hub.html`):** Swapped **Ledger Hub** and **Utilities Hub** so Row 1 is `Property & Owner`, `Lease Hub`, `Utilities Hub` and Row 2 is `Ledger Hub`, `Output`, `Wallet & Tokens`, preserving tile styling, selected property context, and navigation.
- **Lease Hub (`lease_management.html`):** Removed the redundant **Create Lease** button, moved **Data Capture** and **View Lease** to the right directly below **Back** (preserving **Close**, **Property Details**, **Collective Owner Name** modal, renewal, and finalisation controls).
- **Data Capture — Premises & Property-Specific Unit Register (`property_units.py`, `lease_capture_premises.html`, `lease_capture_section.html`, `lease_certificate_view.py`, `lease_preview.py`, `lease_capture.js`):**
  - Added zero-migration property-specific Unit Register backed by append-only `bil_utilities_capture_audit` (`kind='property_unit'`) with manual unit identifiers, optional descriptions, add/edit modal accessible from Premises, case-insensitive duplicate prevention within the same property, and strict manager/property isolation.
  - Supports selecting a registered unit or whole-property leases without requiring unit registration, preserves existing captured `leased_portion_description`, and links unit metadata (`unit_id`, `unit_identifier`, `unit_description`) into `bil_lease_draft.items['_premises']`.
- **Data Capture — Commencement Date Picker (`lease_capture_section.html`, `lease_capture.js`):** Replaced the Commencement Date `<textarea>` with a standard `<input type="date">` picker supporting manual entry and calendar selection, preserving saved dates and existing expiry / 3-month renewal notice calculations (listening on both `input` and `change`).
- **Ledger Hub UI & Empty Notification (`tenant_accounts.html`, `pm_soa_ledger.html`, `pm_soa_debtors.html`):**
  - Renamed heading from `Tenant Ledger — [Property]` to `Ledger Hub — Tenant — [Property]`.
  - Removed redundant **Property & Owner**, **Lease Hub**, and **Utilities Hub** buttons; retained **Ledger Hub**, **Output**, and **SOA Branding**; preserved **Back** returning to the six-tile PM Dashboard with selected property retained.
  - Added clearly visible amber notification when no eligible tenant exists (`No tenant registered for [Property Name].` / *Please proceed to the Lease Hub to create a lease and register a tenant for this property.*) that disappears automatically once a registered tenant exists.
  - Displayed per-tenant unit identifiers in Ledger Hub and Debtor Register so multiple tenants occupying different units within one property remain independently identifiable.
- **Tenant Registration Root Cause & Fix (`tenant_register.py`, `lease_certificate_view.py`, `lease_history.py`, `lease_soa.py`):**
  - **Root cause:** Saving a new lessee in Data Capture → Parties wrote particulars only to `bil_lease_draft.items['_parties']['lessees']` without creating/linking a `bil_tenant` record (`tenant_id`), so View Lease displayed the draft JSON while `lease_soa.tenants_for()` found zero `bil_tenant` IDs and left Ledger Hub empty.
  - **Fix:** Added `register_or_reuse_from_lease()` called upon saving complete lessee particulars (`party_type`, `legal_name`, `identity_number`, `address`) in Data Capture → Parties (and idempotently on finalisation for legacy unlinked drafts). Registered tenants now appear in Ledger Hub immediately without requiring lease finalisation or finalisation tokens; incomplete/unsaved particulars never fabricate ledger accounts; edits, renewals, and finalisation reuse the existing `bil_tenant` by `(manager_id, party_type, normalized identity_number)` without duplicates while preserving historical tenants, leases, and ledger transactions. Token charging rules remain untouched.
- **Property Portfolio Moved to Output (`property_owner.html`, `utilities_output_reports.py`, `utilities_output.py`, `utilities_output.html`, `utilities_report_content.html`, `pm_utilities_output.js`):**
  - Removed **Property Portfolio** button from Property & Owner and added `Property Portfolio` to Output (`source='portfolio'`, `report='property_portfolio'`).
  - Reuses existing `portfolio_context()`, `portfolio_report.html`, and `build_portfolio_pdf()` with zero duplicated report logic, covers all active properties managed by the signed-in manager irrespective of selected property, supports standard Preview, Print, Download PDF, and Email, preserves manager isolation and `origin=hub` Back navigation, and remains free of token charges.

Verification: Focused verification (**10 passed, 0 skipped** in `6.88s` across `test_pm_live_refinements_part5.py` and `test_pm_hub_refinements_and_collective_owner.py`, including headless Chromium Playwright browser test) on guarded local TEMP PostgreSQL (`ait_local_db`), plus Python AST, Jinja2 template parse, and `git diff --check`. Zero migrations added or executed.
**Preserved on HOLD:** All unrelated HOLD items and pre-existing technical debt.


## Wallet Currency Determination & Country-Based Architecture Principle - 3 December 2026

Investigation only (starting `HEAD` `4f272707`; no payment routes, templates, pricing, financial logic, or schema modified).

### Current Implementation of the `R100.00 ZAR` Token Bundle
Verified in `app/payments/routes.py` (`wallet_topup`, `wallet_checkout`), `app/payments/country_prices.py` (`enabled_product_quote`, `selected_country`), `app/payments/paystack.py` (`COUNTRY_PRICE_SETTLEMENT_CURRENCY`, `create_paystack_transaction`), `app/models/auth.py` (`User`, `UserEnrollment`), and `templates/wallet_topup.html`:
- **Hardcoded default bundle and currency:** `wallet_topup(subject_slug)` hardcodes `bundle_tokens = 50 if subject_slug == "budget" else 100`, `base_unit_cents = 5000 if subject_slug == "budget" else 10000` (`100.00`), `currency = "ZAR"`, `currency_symbol = "R"`, `price_cents = base_unit_cents`, and `zar_price_cents = base_unit_cents`.
- **Not derived from a user-level registered country:** The `user` table (`User` model) has no registered `country_code` column; country codes exist only per-programme on `user_enrollment.country_code` (or transient session keys `country_code` / `pp_country`).
- **Secondary per-enrollment display override:** When a `user_enrollment` row exists for `(current_user.id, auth_subject.id)`, `wallet_topup()` reads `enrollment.local_currency` (or falls back to `get_quote_for_subject_country(auth_subject.id, country_code)`), keeps `price_cents = base_unit_cents` (`100.00` local units under the legacy `1 token = 1 local currency unit` rule), and converts `zar_price_cents` from the enrollment/quote ZAR-to-local ratio. Where no non-ZAR enrollment exists (or enrollment is `ZA`/`ZAR`), `R100.00 ZAR` is shown.
- **Dormant staged central product pricing hook:** `enabled_product_quote(subject_slug, 'wallet_topup', country)` overrides `currency`, `price_cents`, and `zar_price_cents` from `subject_country_price` **only** when the `product_code` column exists and Admin has published at least one active `product_code = 'wallet_topup'` row for that subject; otherwise it returns `None`.
- **Hardcoded Paystack settlement currency (`ZAR`):** Both `wallet_topup()` (`wallet_quotes[subject_slug]['currency'] = 'ZAR'`) and `wallet_checkout()` (`session["topup_currency"] = "ZAR"`) hardcode Paystack settlement to `ZAR` across all wallet top-ups (`COUNTRY_PRICE_SETTLEMENT_CURRENCY = "ZAR"`). When display `currency != 'ZAR'`, `templates/wallet_topup.html` explicitly shows `(You will be charged R<zar_price> ZAR)`.

### Future Country-Based Architecture Principle (ON HOLD)
- **Architectural principle:** In the future country-based architecture, the **user's registered country** (single canonical account-level country) will determine the applicable display currency and central token pricing configuration, replacing hardcoded currency defaults while keeping explicit, centrally governed settlement rules.
- **Status:** **ON HOLD — do not implement country-based architecture at this stage.**


## RCM — Shared Paystack Return Workflow Reference (ON HOLD) - 3 December 2026

Recorded as a reference for future **RCM** development; **RCM remains on HOLD** and should reuse the existing shared Paystack payment infrastructure rather than introducing an independent payment system.

Verified in `app/__init__.py`, `app/payments/paystack.py`, `app/payments/paystack_security.py`, and `templates/payments/success.html`:
- **Existing return route:** `GET /payments/paystack/success` (`paystack_bp.paystack_success`, mounted at `/payments/paystack`, rendering `templates/payments/success.html`).
- **Pending payment verification notification:** If synchronous callback verification raises or cannot complete immediately, `paystack_success()` rolls back `db.session`, logs the error, and flashes `"Payment verification is pending. Please check your wallet before retrying."` (`info`) inside the tile.
- **Payment acknowledgement:** Displays `"Thanks — payment received"` to acknowledge gateway return without treating return-page arrival as proof of settlement.
- **Background verification:** Displays `"We’re confirming your payment in the background. You’ll be redirected to your dashboard in a moment."` while `POST /payments/paystack/webhook` (`paystack_bp.paystack_webhook`, verified via HMAC-SHA512 `x-paystack-signature`) independently processes `charge.success` events asynchronously.
- **Automatic dashboard redirection:** For authenticated users, schedules a `5000 ms` (`5 s`) client-side redirect (`window.location.href`) to `target_url` (unauthenticated users receive a `"Sign in to Continue →"` link with `next=login_target`).
- **Manual Continue to Dashboard button:** Always renders an explicit `"Continue to Dashboard →"` link to `target_url` so navigation does not rely solely on JavaScript timers.
- **Distinguishing payment received vs. payment successfully verified:** Gateway redirect arrival (`"payment received"` / pending state) must never be conflated with verified settlement. Only after server-side Paystack API verification succeeds does `paystack_success()` confirm fulfillment (`"Payment verified and applied successfully!"`).
- **Server-side verification before credit or entitlement:** `paystack_security.verified_transaction()` verifies every reference server-side against `GET https://api.paystack.co/transaction/verify/<reference>` using the server's Paystack secret key, validating `status == 'success'`, exact `reference`, positive integer `amount`, 3-letter `currency`, production `domain == 'live'` on Render, and signed `order_token` (`URLSafeSerializer` binding `reference`, `email`, `subject`, `amount`, `currency`, `tokens`) **before** `fulfill_order()` grants wallet tokens, enrolment access, or RCM home entitlement (`fulfill_home_payment`).
- **Duplicate payment processing prevention:** `fulfill_order()` serialises by `reference` using `pg_advisory_xact_lock(hashtextextended('paystack-reference:' || reference, 0))` and checks `PaystackPayment.query.filter_by(gateway_reference=reference).first()` before recording payment or crediting entitlements, preventing callback/webhook race duplicates.
- **Appropriate return to originating programme:** `templates/payments/success.html` maps `subject` to the originating programme's destination (`billing_topup`, `cultural_fire`, `cultural_fire_topup`, `spv_investment`, `spv_registration`, `home`, `reading`, fallback `auth_bp.bridge_dashboard`). Future RCM integration should add RCM's authorised return destination to this shared return flow so users return cleanly to the originating RCM workspace.

**Preserved on HOLD:** Country-based architecture, RCM, Folder Management, and all recorded pre-existing technical debt.


## Ledger Hub — Rent Register Manual Pre-Due-Date Posting - 3 December 2026

Focused refinement on `8dcf8d47` (**no database migration required or executed**):
- **Removed due-date restriction on manual Post to SOA (`lease_soa_rent_plan.py`, `pm_soa_rent_plan.html`):**
  - Enabled **Post to SOA** for every unposted scheduled month in the Rent Register (`can_post = not ref`) and removed the `due > today()` rejection in `act()` so managers can manually post scheduled rent before its due date.
  - Retained the scheduled rent due date (`txn_date = due`, `month = YYYY-MM`) and existing lease rental amounts (`_amount_for_due`) in `bil_tenant_ledger`.
  - Preserved unscheduled-date rejection (`row is None` → 400), duplicate-posting protection (`already` check + advisory lock + unique `posting_key`), archived-debtor and finalised-SOA guards, and automatic `fixed.run_due()` behaviour.
  - Rent posting remains free of token charges.

Verification: Focused verification (**9/9 passed** in `7.84s` in `tests/test_pm_soa_rent_plan.py`, including `test_manual_post_before_due_date_retains_scheduled_due_date_amount_and_duplicate_protection`) on guarded local TEMP PostgreSQL (`ait_local_db`). Zero migrations added or executed.


## Lease Hub — Edit Owner's Representative Modal & Consistent Debtor Code Display - 3 December 2026

Focused refinements on `bd4f4e76` (**no database migration required or executed**):
- **Edit Representative modal under Lessors (`lease_capture_section.html`, `lease_certificate_view.py`, `lease_capture.js`):**
  - Added an **Edit Representative** button under **Data Capture → Parties → Lessors** opening popup modal `<dialog id="lessor-representative-modal">` to appoint an active registered owner or manually enter/edit the owner's representative (`signatory_name`, `signatory_identity_number`, optional `signatory_capacity`).
  - Saves atomically via `action='save_lessor_representative'` into existing `bil_lease_draft.items['_parties']['lessor']` (populating Certificate particulars, Cover, and Signature sections via existing `lease_certificate.py` and `lease_signing.py`) without altering registered owners (`bil_owner_identity` / `_contracting_lessors`) or lessee details (`_parties['lessees']`).
  - Rejects foreign/unauthorised `owner_id` values and incomplete entries; successful saving updates the display and closes the modal automatically.
- **Consistent Debtor Code display replacing internal Tenant Reference (`tenant_reference.py`, `tenant_register.py`, `lease_certificate_view.py`, `lease_kit.py`, `lease_capture_section.html`, `lease_capture.js`, `lease_kit_component.html`, `lease_signature_document.html`, `pm_soa_statement.html`):**
  - Added shared `display_debtor_code()` helper and replaced displayed internal `TR-...` (`Tenant Reference`) with the tenant's existing **Debtor Code** (e.g. `MAR014`, `MIN015`) across Lease Hub (Data Capture → Parties, Select Existing Tenant, View Lease Cover, Certificate, and Signatures), Ledger Hub, and SOA (Details Section + Direct Payment Reference).
  - Preserved internal `TR-...` references in `bil_tenant.notes` / draft snapshots and preserved existing permanent `customer_code` values untouched.

Verification: Focused verification (**7/7 passed** in `4.71s` in `tests/test_pm_lessor_rep_and_debtor_code.py`), plus Python AST, Jinja2 template parse, and `git diff --check`. Zero migrations added or executed.


## Lease Terminology (`LESSOR(S)` / `LESSEE(S)`) & Property Owner Synchronisation - 3 December 2026

Focused fixes on `d5a9b63b` (**no database migration required or executed**):
- **Lease terminology (`lease_certificate_parties.py`, `lease_certificate.py`, `lease_certificate_layout.json`, `lease_certificate_party_blocks.html`):**
  - Replaced `LESSORS` with `LESSOR(S)` and `LESSEES` with `LESSEE(S)` across Cover, Certificate, Full Lease, PDF output, and generated Word `.docx` documents (`LESSOR(S) — n`, `Recorded representative for Lessor(s)`, and rendered `<w:t>` nodes) without altering substantive lease clauses or locked master templates on disk.
- **Automatic owner synchronisation for unfinalised leases (`lease_kit.py`, `lease_kit_pdf.py`, `lease_certificate_view.py`, `lease_certificate.py`, `lease_certificate_parties.py`, `owner_management.py`, `lease_capture_section.html`, `lease_kit_view.html`, `lease_capture.js`):**
  - Added `is_lease_finalised_or_signed(items)` (covering `_lease_finalisation.finalised_at`, `signed_original` history/document records, and `signature_or_issuance_approved`), upgraded `developing_items(items, owners)` to sync `_contracting_lessors.identities` to current active registered owners' **full legal registered names** (`bil_owner_identity.display_name`, never Collective Owner Name or short name), and added `sync_unfinalised_leases_for_property()` called in `owner_edit`, `owner_assign`, and `owner_assignment_edit` before commit.
  - Applied `developing_items()` across Data Capture (Parties & Signing Particulars), View Lease (Cover, Certificate, Signatures, Full Lease), Word `.docx`, and PDF output so both newly saved owner changes and pre-existing unfinalised drafts stay synchronised.
  - When ownership changes on an unfinalised lease with an appointed representative, flags `_parties.lessor.representative_confirmation_required = True` (`capacity_confirmed = False`), displays an amber confirmation banner (`#lessor-rep-confirm-notice` / `#lease-rep-confirm-notice`), and withholds the unconfirmed representative from Cover, Certificate, Signatures, Full Lease, Word, and PDF without silently retaining or replacing them until explicitly confirmed via **Edit Representative → Save**.
  - Preserves debtor codes, tenant details, financial amounts, lease period, premises/units, banking snapshots, and all other captured data; finalised and signed leases remain completely untouched.

Verification: Verified with the **Dale** scenario on guarded local TEMP PostgreSQL (`ait_local_db`, no live production records touched): **5/5 passed** in `4.62s` (`tests/test_pm_lease_terminology_and_owner_sync.py` + `tests/test_pm_lessor_rep_and_debtor_code.py`) and **11/11 passed** in `6.11s` (`tests/test_pm_lease_certificate_parties.py`), plus Python AST, JSON, Jinja2 parse, and `git diff --check`. Zero migrations added or executed.
**Preserved on HOLD:** Country-based architecture, RCM, Folder Management, and all recorded pre-existing technical debt.


## Admin Hub — Lease Master Documents Facility (Residential Core Lease Master) - 3 December 2026

Approved implementation on `5a24dce9` reusing the existing private Cloudflare R2 infrastructure (`ait-lease-controlled-private`, prefix `private/leases/core-master/`) with **no database migration required or executed** and **no changes to existing legal content or active production versions**:
- **Authoritative Core Master documented:** Version 1 baseline `AIT_Residential_Core_Final_Review.pdf` (PDF, 9 pages, `100,272 bytes`, SHA-256 `3442a3a250ddd7fde1fabd6040409b338d0bbd302b6014a84073c3c0a196441c`) served from private Cloudflare R2 bucket `ait-lease-controlled-private` (v2+ stored as immutable sequential manifests under `private/leases/core-master/published/` with paired immutable `.docx` and `.pdf` objects under `objects/`).
- **Admin Hub integration & AIT styling (`templates/admin/index.html`, `templates/program_billing/lease_core_master.html`):**
  - Added the **Lease Master Documents** tile to the main Admin Hub linking to `/billing/admin/core-lease-master`.
  - Refactored `lease_core_master.html` onto `admin/admin_layout.html` with Back returning directly to Admin Hub (`admin_bp.index`) and platform-admin-only access (`require_admin()` + `Cache-Control: private, no-store`, `X-Content-Type-Options: nosniff`, `Referrer-Policy: same-origin` across all routes).
- **Full Master Lifecycle (`app/program_billing/lease_core_master.py`, `app/program_billing/lease_core_admin.py`):**
  - **Download Current Master (Word):** Returns paired `source_docx` for v2+ or `converted_word()` for v1.
  - **Upload Revised Master (Word-only + Auto PDF Conversion + Optional PDF Override):** `prepare(upload, override_pdf=None)` validates `.docx` via `lease_storage.validate_master()`, converts to PDF via `lease_certificate_render.render_pdf()` (or uses an optional uploaded `.pdf` override), extracts candidate clause headings via `extract_headings_from_pdf()`, and stages the immutable working copy without activating it.
  - **Preview Revised Master:** Added platform-admin-only `GET /billing/admin/core-lease-master/working/<working_id>/<kind>` (`pdf` inline in PDF.js viewer / `word` attachment) alongside pre-filled clause headings for administrator verification.
  - **Publish Approved Master:** Enforces explicit administrator approval (`approve_publication='1'`) and validated clause-heading index matching the revised document before writing an immutable sequential manifest (`published/<next>.json`) with `approved_by`, `approved_at`, `approval_confirmed=True`, and `headings`.
  - **Version History & Restore Previous Version:** Displays all immutable versions with `Open PDF`, `Download Word`, and explicit-approval **Restore** (`action='restore'`, `approve_restore='1'`), which publishes a new immutable sequential manifest referencing the target version's verified PDF (`legacy_source=True` when restoring v1), paired `source_docx`, and verified clause headings without overwriting or deleting any historical version.
- **Unfinalised Rollout & Historical Snapshot Protection (`app/program_billing/lease_core_master.py`, `app/program_billing/lease_history.py`):**
  - Added `is_historical(draft)` (supporting both `dict` and SQLAlchemy `RowMapping`; checking `_lease_finalisation.finalised_at`, `signature_or_issuance_approved`, `signed_original` / `signed_*` history entries, `bil_lease_document` `history-signed_original`, and non-draft status) and `freeze_snapshot(items, draft=...)`.
  - `pinned(draft)` / `core_for(draft)` automatically resolves `current()` for new and unfinalised leases without modifying captured lease particulars, while finalised, issuance-approved, and signed leases always resolve their exact historical `_core_master` snapshot (falling back to v1 `legacy()` if none recorded).
  - `lease_history.py` calls `freeze_snapshot()` atomically on `finalise_lease` and `signed_original` storage so the active master is permanently locked at transition without ever overwriting an already-frozen historical snapshot.

Verification: Focused verification on guarded local TEMP PostgreSQL (`ait_local_db`): **7/7 passed** in `3.02s` (`tests/test_pm_lease_core_master.py`) and **3/3 passed** in `3.10s` (`tests/test_pm_lease_terminology_and_owner_sync.py`), plus Python AST, Jinja2 template parse, and `git diff --check`. Zero migrations added or executed; no legal content altered; no revised master published.
**Preserved on HOLD:** Country-based architecture, RCM, Folder Management, and all recorded pre-existing technical debt.


## Core Lease Viewer & Unfinalised Master Resolution Fix (Follow-Up to `48b1350e`) - 3 December 2026

Investigated and resolved why existing unfinalised leases could still display Version 1 in the Lease Hub Core Lease viewer (**no database migration required or executed**):
- **Root causes identified and fixed:**
  1. **False historical classification on pending/failed signed uploads (`lease_core_master.py`, `lease_kit.py`, `lease_property_payments.py`):** `is_historical()`, `is_lease_finalised_or_signed()`, `lease_property_payments.signed()`, and `sync_unfinalised_leases_for_property()` checked `signed_original` / `history-signed_original` without requiring `state == 'available'`, meaning any pending/failed signed-copy upload attempt falsely locked an unfinalised draft as historical (v1) even while Output reported it as an unfinalised draft. All four checks now require `state == 'available'` (matching `lease_history.py:lease_finalisation_state`) and case-insensitive `'draft'` status checks.
  2. **Stale `_core_master` DB pins & silent fallback (`lease_core_master.py`):** `publish()` and `restore()` now invoke `sync_unfinalised_drafts_core_master()` to update `items['_core_master']` across all non-historical drafts without bumping optimistic-lock `version` or touching any captured lease particulars (while strictly skipping finalised, issuance-approved, and signed leases). `pinned(draft)` still resolves `current()` dynamically for unfinalised leases and now logs a warning if live R2 listing ever fails rather than silently swallowing exceptions.
  3. **Browser/viewer URL caching & version observability (`lease_kit.py`, `lease_kit_pdf.py`, `lease_preview.py`, `lease_history.py`, `lease_core_viewer.html`, `lease_kit_view.html`, `lease_history.html`, `lease_kit.js`, `lease_document_actions.js`):**
     - Added resolved master cache-busting query params (`core_v=<version>&core_h=<sha256[:12]>`) to `core_pdf_url`, `pdf_url`, and `action_documents()` (`Core Lease` and `Full Lease Agreement`) across View Lease, Preview, Print, Download, and Output.
     - Strengthened `kit_pdf` / `private_preview` response headers (`Cache-Control: private, no-store, no-cache, must-revalidate, max-age=0`, `Pragma: no-cache`, `Expires: 0`, plus diagnostic `X-Core-Master-Version`, `X-Core-Master-SHA256`, and `X-Core-Master-Mode` headers) and added explicit `Cache-Control: no-cache` / `Pragma: no-cache` headers in `lease_kit.js` and `lease_document_actions.js`.
     - Added a non-intrusive version indicator banner above the Lease Hub Core Lease viewer (`Residential Core Lease Master: Version X · Current published master` vs `Historical snapshot preserved (finalised, issuance-approved, or signed lease)`).
     - `build_pdf()` consumes the single request-resolved `context['core_master']` so View Lease, Preview, Print, and Download always serve the exact same master version.

Verification: Focused verification on guarded local TEMP PostgreSQL (`ait_local_db`): **11/11 passed** in `6.74s` (`tests/test_pm_lease_core_master.py` **8/8** + `tests/test_pm_lease_terminology_and_owner_sync.py` **3/3**), plus Python AST, Jinja2 template parse, and `git diff --check`. Zero migrations added or executed.
**Preserved on HOLD:** Country-based architecture, RCM, Folder Management, and all recorded pre-existing technical debt.


## Lease Hub & Lease Data Capture Layout and Workspace Refinements - 3 December 2026

Focused layout and navigation refinement on `64b8e46e` (**no database migration, no business-logic or validation changes**):
- **Lease Hub (`templates/program_billing/lease_management.html`):**
  - Removed the **Close** button (`#lease-hub-close`) and its unused state script while retaining **Data Capture**, **View Lease**, **Back**, **Property Details**, and the **Collective Owner Name** popup modal.
- **Lease Data Capture (`templates/program_billing/lease_capture_section.html`, `app/static/css/lease_capture.css`, `app/static/js/lease_capture.js`, `app/program_billing/lease_certificate_view.py`):**
  - Displayed the selected property heading as **`Property: <name>`** (`#capture-property-heading.capture-property-heading`) in a larger (`20px`), darker (`#0f172a`), bold (`700`) font.
  - Retained **View Lease** and **Back** in their existing top-right header positions and retained all seven existing coloured menu buttons (**Parties**, **Premises**, **Lease Period**, **Financial**, **Banking**, **Special Conditions**, **Signing**) as permanent workspace selectors.
  - Rendered the active section inside a distinct AIT workspace panel (`#capture-workspace.capture-workspace`) immediately below the permanent menu, with the workspace heading on the left and **Save** (or **+ Add SC** on Special Conditions) and **Close** (`#capture-close`) on the right.
  - Clicking **Close** collapses `#capture-workspace` (`?closed=1`), clears `aria-current="page"` on the menu, and leaves `Property: <name>` and all seven permanent menu buttons visible; clicking any section button replaces the open workspace (one workspace active at a time).
  - Protected unsaved changes via `#capture-unsaved-dialog` (**Save and Continue** supporting `capture_return='close'`, **Discard and Continue**, and **Continue editing**) when closing or switching sections.

Verification: Focused verification on guarded local TEMP PostgreSQL (`ait_local_db`): **6/6 passed** in `4.42s` (`test_pm_live_refinements_part5.PMLiveRefinementsPart5Tests.test_dashboard_tile_order_and_lease_hub_layout` + `tests/test_pm_hub_refinements_and_collective_owner.py`, including headless Chromium Playwright verification), plus Python AST, Jinja2 template parse, and `git diff --check`. Zero migrations added or executed.
**Preserved on HOLD:** Country-based architecture, RCM, Folder Management, and all recorded pre-existing technical debt.


## Simplified Lease Master Documents (Single Standard Core Lease Agreement) - 3 December 2026

Simplified **Lease Master Documents** on `ea63e00e` to reflect the principle that AIT maintains one standard Residential Core Lease Agreement while preserving immutable R2 version storage internally (**no database migration, no legal content changes, no deletion of historical records**):
- **Simplified Admin UI (`templates/program_billing/lease_core_master.html`, `templates/admin/index.html`, `app/program_billing/lease_core_admin.py`):**
  - Replaced multi-tab versioning UI with three clean menu buttons: **View Core Lease | Download Word | Replace Core Lease**, retaining **Back** to Admin Hub.
  - **Replace Core Lease** provides a simple 3-step workflow: (1) Upload revised Word document, (2) Automatically generate and display the PDF preview, (3) Confirm replacement.
  - Preserved existing staged revised documents in R2 (`private/leases/core-master/working/`) and added on-demand `ensure_working_preview()` so an already-staged revised Word document can be previewed and activated immediately without re-uploading.
  - Removed visible Version History, Restore Previous Version, manual clause-heading maintenance, SHA-256 hashes, and technical version terminology from the UI.
- **Automatic Clause-Heading Index Generation & Validation (`app/program_billing/lease_core_master.py`):**
  - Added `validate_headings()` and automatic extraction/validation during `publish()` so confirming a replacement automatically generates and validates the clause-heading index used by Special Conditions / Full Lease without manual entry.
- **Manager Core Lease Viewer (`templates/program_billing/lease_core_viewer.html`):**
  - Removed the visible version banner from the property manager's Core Lease viewer while keeping internal cache-busting (`core_v`/`core_h`) and anti-cache HTTP headers intact.
- **Internal Historical Protection Preserved:**
  - All historical published versions and objects remain immutable in private R2 storage; finalised, issuance-approved, and signed leases continue to resolve their exact historical Core Lease untouched, while all new and unfinalised leases automatically receive the active replacement without altering captured particulars.

Verification: Focused verification on guarded local TEMP PostgreSQL (`ait_local_db`): **8/8 passed** in `3.67s` (`tests/test_pm_lease_core_master.py`), plus Python AST, Jinja2 template parse, and `git diff --check`. Zero migrations added or executed.
**Preserved on HOLD:** Country-based architecture, RCM, Folder Management, and all recorded pre-existing technical debt.


## Lease Data Capture — Parties Sub-Workspaces (`Lessor(s)` | `Lessee(s)`) - 3 December 2026

Focused UI and navigation refinement on `2da2f8fb` (**no database migration, no Core Lease or business-logic changes**):
- **Two-button Parties hub (`templates/program_billing/lease_capture_section.html`, `app/static/css/lease_capture.css`, `app/static/js/lease_capture.js`, `app/program_billing/lease_certificate_view.py`):**
  - Opening **Parties** initially presents only two permanent selector buttons (**Lessor(s) | Lessee(s)**) with neither section open automatically (`hidden` on both `#party-lessors` and `#party-lessees`).
  - **Lessor(s)** displays only registered Lessor(s), identification/registration particulars, appointed representative, **Edit Representative** button, and applicable ownership/representative confirmation warnings (`#lessor-rep-confirm-notice`) — no Lessee information.
  - **Lessee(s)** displays only Debtor Code (`#tenant-payment-reference`), existing Lessee(s) with **Edit** and **Remove** actions (`#party-current-lessees`), **Select Existing Tenant** (`#select-tenant`), and **Add Lessee** (`#add-lessee`) — no Lessor information.
  - Both **Lessor(s)** and **Lessee(s)** buttons remain visible when either section is open; only one section displays at a time; **Save** and **Close** remain in their existing workspace header positions.
  - Preserved unsaved-change protection (`#capture-unsaved-dialog`, including `capture_return='party'` / `?party=lessors|lessees` Save-and-Continue and Discard-and-Continue flows) when switching between Lessor(s) and Lessee(s), switching Data Capture sections, or closing the workspace.
  - Applied `Lessor(s)` and `Lessee(s)` terminology consistently across headings, legends, and modal copy.

Verification: Focused verification on guarded local TEMP PostgreSQL (`ait_local_db`): **4/4 passed** in `6.13s` (`tests/test_pm_lessor_rep_and_debtor_code.py` including headless Chromium Playwright interactive check + `tests/test_pm_lease_terminology_and_owner_sync.py`), plus Python AST, Jinja2 template parse, and `git diff --check`. Zero migrations added or executed.
**Preserved on HOLD:** Country-based architecture, RCM, Folder Management, and all recorded pre-existing technical debt.


## Consolidated Admin Hub & One-Step Core Lease Replacement - 3 December 2026

Focused refinement on `ae397e08` (**no database migration, no legal content or captured-particulars changes**):
- **Part 1 — Consolidated Admin Hub (`templates/admin/index.html`, `app/admin/security/routes.py`, `templates/admin/modules_control.html`, `templates/admin/bridge_modules_control.html`, `templates/admin/promo_contacts.html`, `templates/admin/security/pricing.html`, `templates/admin/security/paystack_logs.html`, `templates/admin/security/sace_management.html`, `templates/admin/settings.html`, `templates/admin/programs.html`):**
  - Consolidated the Admin Hub and Security Administration boards into one Admin Hub in a uniform three-column tile grid (`grid-cols-1 md:grid-cols-3 gap-6`).
  - Moved all nine Security Administration tiles (**Platform Welcome Modules Control**, **Platform Bridge Modules Control**, **Voucher Management**, **Promo Contacts**, **Global Pricing Engine**, **Token Tariffs**, **My Invites / Comm Logs**, **Paystack Live Payments**, **SACE Management**) directly onto the main Admin Hub and removed the separate **Security** navigation tile.
  - Updated **Back** links across every consolidated administrative facility to return directly to the main Admin Hub (`admin_bp.index`) while preserving all existing routes, permissions, and security controls.
- **Part 2 — One-Step Core Lease Replacement (`app/program_billing/lease_core_master.py`, `app/program_billing/lease_core_admin.py`, `templates/program_billing/lease_core_master.html`):**
  - Retained the three navigation buttons (**View Core Lease | Download Word | Replace Core Lease**) and **Back** to Admin Hub.
  - Simplified **Replace Core Lease** to contain only **Choose Word File** and **Replace**, removing the staged document dropdown, staged Word download, separate preview step, confirmation checkbox, and multi-step publication workflow from the interface. Previously uploaded working copies are never exposed.
  - Added atomic one-step `lease_core_master.replace(upload)`: validates `.docx` format, auto-converts to PDF, validates PDF integrity, automatically extracts and validates the Special Conditions clause index, uploads immutable `.docx`/`.pdf` objects with read-back verification, writes an immutable sequential manifest, syncs all unfinalised non-historical leases automatically, displays a clear success flash message, and redirects back to **View Core Lease**.
  - On any validation, conversion, clause-index, or storage failure, no manifest is written and the existing active Core Lease remains unchanged. Finalised, issuance-approved, and signed leases continue to preserve their exact historical immutable R2 master snapshot.

Verification: Focused verification on guarded local TEMP PostgreSQL (`ait_local_db`): **9/9 passed** in `3.94s` (`tests/test_pm_lease_core_master.py`), plus Python AST, Jinja2 template parse, and `git diff --check`. Zero migrations added or executed.
**Preserved on HOLD:** Country-based architecture, RCM, Folder Management, and all recorded pre-existing technical debt.


## Direct PDF Upload for Core Lease Replacement - 3 December 2026

Focused change on `bc4bdccc` to Admin Hub → **Lease Master Documents** → **Replace Core Lease** (**no database migration, no legal content or captured-particulars changes**):
- **Direct PDF upload UI (`templates/program_billing/lease_core_master.html`, `app/program_billing/lease_core_admin.py`):**
  - Replaced **Choose Word File** with **Choose PDF File** (`input#core_pdf[name="core_pdf"][accept=".pdf,application/pdf"]`) and removed all obsolete Word upload and conversion instructions from the Replace Core Lease workspace.
  - Retained **View Core Lease | Download Word | Replace Core Lease**, **Back** to Admin Hub, and the single **Choose PDF File** + **Replace** form (no staging, dropdowns, confirmation checkboxes, or separate publication steps).
- **Direct PDF validation, clause indexing & R2 activation (`app/program_billing/lease_core_master.py`):**
  - Removed Word-to-PDF conversion from `replace(upload)`.
  - Validates the uploaded `.pdf` (`storage.validate_upload` + strict `_validate_pdf_bytes`), automatically extracts and validates the Special Conditions clause index, stores the PDF directly in immutable private R2 (`pdf_source='direct_pdf_upload'`, `source_docx=None`), activates immediately upon successful processing, automatically applies to all new and unfinalised leases, flashes a clear success message, and returns to **View Core Lease**.
  - **Download Word** continues using the existing PDF-to-Word facility (`lease_sc_pdf.converted_word`).
  - Any non-PDF, corrupt PDF, clause-index, or storage failure aborts before manifest write and retains the existing active Core Lease unchanged; finalised, issuance-approved, and signed leases preserve their exact historical master snapshot.

Verification: Focused verification on guarded local TEMP PostgreSQL (`ait_local_db`): **9/9 passed** in `3.86s` (`tests/test_pm_lease_core_master.py`), plus Python AST, Jinja2 template parse, and `git diff --check`. Zero migrations added or executed.
**Preserved on HOLD:** Country-based architecture, RCM, Folder Management, and all recorded pre-existing technical debt.


## Admin Hub Back Button Restoration - 3 December 2026

Minor navigation correction on `3911dc67` (**no Core Lease modifications, no database migrations**):
- **Consolidated Admin Hub (`templates/admin/index.html`):**
  - Added `{% block admin_back_url %}{{ url_for('auth_bp.bridge_dashboard') }}{% endblock %}` so `admin_layout.html` renders the standard AIT **Back** button in the top-right corner aligned with the **Admin Hub** heading, returning the administrator to the canonical Bridge/dashboard entry point (`/bridge`) while preserving the three-column tile layout and all administrative functionality.
- **Production verification recorded:** Direct PDF Core Lease replacement and retrieval confirmed working in production.

Verification: Flask/Jinja2 render check confirmed top-right **Back** link (`/bridge`) aligned in the header row with `<h1>Admin Hub</h1>` and all 17 tiles in the 3-column grid; `test_pm_lease_core_master.CoreMasterTests.test_consolidated_admin_hub_and_back_links` passed (**1/1** in `0.54s`).
**Preserved on HOLD:** Country-based architecture, RCM, Folder Management, and all recorded pre-existing technical debt.


## Property Management Pricing Redesign — Part 1: Admin Navigation - 4 December 2026

Focused navigation cleanup on `fa9b96a5` (**no database migrations, all existing administrative routes and permissions preserved**):
- **Distinguished Admin Dashboard from consolidated Admin Hub (`templates/auth/bridge_dashboard.html`):**
  - Renamed the administrator landing page (`/bridge`, `platform_admin_bridge=True`) heading from **Admin Hub** to **Admin Dashboard**.
  - Replaced the legacy 2×2 `General` / `Programs` / `Security` / `API` landing tiles with a single entry card into the consolidated **Admin Hub** (`url_for('admin_bp.index')`), preserving `data-ait-admin="true"`, `ait_admin.css`, `rcm_entry_available`, and banner notices.
- **Eliminated duplicate Security Administration navigation (`templates/auth/bridge_dashboard.html`, `templates/admin_general/index.html`):**
  - Removed the duplicate `Security` navigation tile from `/bridge` and updated General Admin's `Manage Programs & Visibility` tile (`templates/admin_general/index.html`) from `admin_bp.security_dashboard` to `admin_bp.bridge_modules_control`.
- **Consistent Back routing:**
  - **Admin Dashboard** (`/bridge`) → **Admin Hub** (`/admin/`) → individual facilities; Back from every facility returns to **Admin Hub** (`admin_bp.index`), and Back from **Admin Hub** returns to **Admin Dashboard** (`auth_bp.bridge_dashboard`).

Verification: Jinja2 template parse + `git diff --check` + focused tests `test_part3_admin_styling_and_pm_nav.Part3AdminAndPMNavTests.test_admin_platform_modules_control_save_button_top_right_and_admin_hub_styling` and `test_pm_lease_core_master.CoreMasterTests.test_consolidated_admin_hub_and_back_links` passed (**2/2**).
**Preserved on HOLD:** ProTrade, RCM, Folder Management, and wider country-based architecture.


## Property Management Pricing Redesign — Part 2: Central Pricing & Registration - 4 December 2026

Implemented on `c685a7e7` (**zero database migrations; ProTrade, BOQ, Franchise, RCM, Folder Management, and existing wallet balances preserved untouched**):
- **Reusable Central Three-Tier Pricing Architecture (`app/program_pricing.py`, `app/program_billing/pm_pricing.py`):**
  - Added an extensible `ProgrammePricingDefinition` registry activated exclusively for Property Management (`billing`), using exact `Decimal` arithmetic (never rounding fractional tariffs such as `37.50`).
  - Central tariffs stored in existing `universal_token_tariff` (`pm_basic_registration_fee=50`, `pm_comprehensive_registration_fee=75`, `pm_basic_complimentary_tokens=50`, `pm_comprehensive_complimentary_tokens=75`, `pm_basic_monthly_tokens=50`, `pm_comprehensive_monthly_tokens=75`, `pm_commercial_additional_rate_pct=50`, `pm_minimum_topup_tokens=50`) and centrally editable in Admin Hub → **Token Tariffs** (`/admin/tariffs`, `app/admin/general/routes.py`, `templates/admin/tariffs.html`), synchronised with `universal_signup_bonus` for `billing`.
- **Complimentary Token Discrepancy Identified & Fixed (`app/services/users.py`, `app/payments/paystack.py`):**
  - Root cause: `templates/program_billing/price.html` advertised `200 BIL Tokens`, `app/services/users.py` hardcoded `100` (`Registration Trial Bonus`) for non-Budget subjects while ignoring `SignupBonus('billing')`, and existing AIT users enrolling in PM later received `0`.
  - Fix: `grant_once_registration_complimentary_tokens()` grants the centrally configured Basic complimentary tokens (`50` by default) **at most once per eligible registration**, using row/advisory locks and never resetting or reducing existing wallet balances.
  - **Initial Registration Reconciliation Note (no unapproved surcharge added):** Because users do not select a tier at signup (every new account starts with 0 properties/meters → Basic), initial registration remains at the Basic baseline (`50` local / `50` complimentary tokens) with no automatic 25-local surcharge or supplementary 25-token top-up upon Utilities activation until explicitly approved.
- **Minimum Wallet Top-Up (`app/payments/routes.py`):**
  - Updated `wallet_topup` and `wallet_checkout` for `billing` to enforce `minimum_topup_tokens` (default `50` tokens, 1 token = 1 local currency unit, server-verified FX/quote scaling).
- **Pre-Commit Utilities Pricing Notice (`app/program_billing/municipal_accounts.py`, `templates/program_billing/municipal_accounts.html`):**
  - Opening Utilities Hub does not trigger reclassification; registering a municipal account or meter triggers Comprehensive classification. Before committing the first municipal account/meter on a Basic client portfolio, the form displays the exact monthly tariff change and requires explicit acknowledgement (`confirm_utilities_pricing=yes`).

Verification: Python AST + Jinja2 parse + `git diff --check` + `tests/test_pm_pricing_redesign_part2.py` (**3/3 passed** on guarded local TEMP PostgreSQL `ait_local_db`).
**Preserved on HOLD:** ProTrade, RCM, Folder Management, and wider country-based architecture.


## Property Management Pricing Redesign — Part 3: Zero Transaction Charges, Commercial Weighting & Safeguards - 4 December 2026

Implemented on `8d7ffc45` (**zero database migrations executed; live monthly wallet deduction engine intentionally held inactive pending approved schema migration and policy decisions**):
- **3A — Discontinued all transaction-based PM token deductions (`app/program_billing/utilities_tokens.py`, `app/program_billing/routes.py`):**
  - Removed separate token deductions for meter registration, municipal reconciliation, lease finalisation (new & renewal), lease addenda, SOA finalisation, and legacy statement unlock (`billing_unlock`), while preserving manager-ownership `403` isolation and leaving all historical `ait_token_transaction`, `bil_utilities_capture_audit`, and `bil_statement_payment` rows untouched for audit purposes.
- **3B & 3C — Commercial Weighting & Client Portfolio Identification (`app/program_billing/pm_pricing.py`):**
  - Groups active manager properties by canonical legal ownership set (`bil_property_ownership` + `bil_owner_identity`), accommodating single-owner multi-property portfolios, joint ownership, and multiple tenants without ever using Collective Owner display names for billing identity.
  - Exact `Decimal` weighting: first independent client at 100% (`50.00` Basic / `75.00` Comprehensive), every additional independent client at 50% (`25.00` Basic / `37.50` Comprehensive). Verified against Dale (`50.00`), Almond (`75.00`), Commercial Dale+Almond (`87.50`, retained `37.50`), and the 5-client Commercial example (`175.00`).
- **3D — Monthly Charging Safeguards Gate (`evaluate_monthly_billing_safeguards`):**
  - Audited existing wallet schema: `ait_token_wallet.balance` and `ait_token_transaction.amount` are currently `INTEGER` columns and cannot store exact fractional tariffs (`37.50`, `87.50`) without rounding.
  - **Required migrations & policy approvals before activating live monthly auto-deductions:**
    1. Widening migration: `ait_token_wallet.balance` and `ait_token_transaction.amount` from `INTEGER` to `NUMERIC(12, 2)` (lossless cast preserving all existing integer balances and audit history).
    2. New idempotent monthly billing ledger table `pm_monthly_billing_charge` with `UNIQUE (manager_id, billing_month)` and advisory/row-level locks for duplicate and concurrency protection, plus stable first-client anchor recording.
    3. Explicit policy sign-off on: monthly billing anchor date, insufficient-balance handling (soft grace/warning without ever deleting or compromising user records), mid-month Basic→Comprehensive upgrade timing, inactive/archived client portfolio treatment, and initial registration reconciliation.

Verification: Python AST + `git diff --check` + `tests/test_pm_pricing_redesign_part3.py` (**4/4 passed** in `1.69s` on guarded local TEMP PostgreSQL `ait_local_db`).
**Preserved on HOLD:** ProTrade, RCM, Folder Management, and wider country-based architecture.


## Property Management Pricing Redesign — Part 4: Unified Pricing Display & Admin Activity Register - 4 December 2026

Implemented on `d5c7836b` (**zero database migrations; ProTrade, BOQ, Franchise, RCM, Folder Management, and Happiness's setup untouched**):
- **4A — Unified Pricing Display Synchronised with Central Pricing Configuration:**
  - **Public Pricing Page (`app/program_billing/routes.py`, `templates/program_billing/price.html`):** Displays the three-tier model (**Basic** without Utilities Management, **Comprehensive** including Utilities Management, **Commercial** weighted pricing for multiple independent client portfolios), 1 token = 1 local currency unit, minimum 50-token top-up, and automatic usage-based classification while preserving the working country selector and local registration quote. Removed obsolete pay-as-you-go, 200 BIL token, and per-statement copy.
  - **Registration Page (`app/auth/routes.py`, `templates/auth/register.html`):** Displays synchronised Property Management pricing and once-off complimentary token summary without requiring tier selection.
  - **Global Token Wallet (`app/payments/routes.py`, `templates/wallet_topup.html`):** Removed obsolete transaction-based copy for `billing`; displays user's current classification, independent client count, calculated monthly tariff, client-by-client calculation basis (including Commercial retained portion), and minimum 50-token top-up selector.
  - **PM Dashboard (`app/program_billing/property_management.py`, `templates/program_billing/pm_hub.html`):** Added compact **Pricing Classification** summary panel with expandable calculation basis and link to Wallet & Tokens.
- **4B — Read-Only Admin Activity Register (`app/program_billing/pm_pricing.py`, `app/admin/general/routes.py`, `templates/admin/pm_activity_register.html`, `templates/admin/index.html`):**
  - Added platform-admin-only `GET /admin/pm-activity-register` (linked from consolidated Admin Hub, Back returning to `admin_bp.index`) displaying: Registered User, Current Pricing Classification, Independent Client Count, Property Count, Active Tenancy Count, Registered Meter Count, Municipal Bills Processed (reporting month), and Calculated Monthly Tariff.
  - Explicitly notes counts are for administrative monitoring only (no separate charges) and excludes lease generation counts, addendum generation counts, and total token consumption statistics.

Verification: Python AST + Jinja2 parse + `git diff --check` + `tests/test_pm_pricing_redesign_part4.py` (**2/2 passed** in `1.62s` on guarded local TEMP PostgreSQL `ait_local_db`).
Post-Part-4 regression hardening: made read-only pricing lookups (`load_programme_tier_config`, `pm_pricing_config`) non-mutating (`seed=False` by default) and savepoint-isolated (`begin_nested()`) so optional pricing lookups on PM Dashboard or partial schemas can never abort a PostgreSQL transaction (`25P02`). Comprehensive regression run across Parts 1–4 + Core Lease Master + PM Dashboard/Lease Hub + Terminology & Owner Sync passed (**23/23** in `9.59s`).
**Preserved on HOLD:** ProTrade, RCM, Folder Management, and wider country-based architecture.


## PM Local Currency Pricing Correction (Independent of `subject_country_price`) - 4 December 2026

Focused local currency display correction on `2b98966e` (**no changes to `subject_country_price`, country pricing architecture, Paystack settlement, registration/complimentary token allocation, monthly deductions, or database schema**):
- **Distinction between independent pricing mechanisms:**
  - `subject_country_price` remains an independent mechanism holding fixed country-specific local currency amounts and ZAR settlement payloads for programmes that use it.
  - **Property Management (`billing`) pricing is completely independent of `subject_country_price`**: the numerical tariff configured in **Admin → Token Tariffs** automatically represents the identical numerical amount in the user's local currency (**1 token = 1 local currency unit**, with no exchange-rate conversion, purchasing-power adjustment, or country multiplier applied to PM tariffs: e.g., Basic `50` = `R50` / `£50` / `₹50`, Comprehensive `75` = `R75` / `£75` / `₹75`, Additional Basic `25` = `R25` / `£25` / `₹25`, Additional Comprehensive `37.50` = `R37.50` / `£37.50` / `₹37.50`). Payment settlement currency conversion remains a separate checkout/payment-processing concern.
- **Corrected across all five PM surfaces (without hardcoding ZAR):**
  - Shared helpers `currency_symbol_for()`, `format_local_amount()`, `country_currency_map()`, and `resolve_pm_local_currency()` (`app/program_pricing.py`, `app/program_billing/pm_pricing.py`) resolve local currency from `ref_country_currency` / `user_enrollment` only (falling back to neutral `local currency units` when no country/currency is selected).
  - **PM Public Pricing Page (`app/program_billing/routes.py`, `templates/program_billing/price.html`):** Removed `get_quote_for_subject_country()` / `subject_country_price` dependency; displays exact 1:1 local currency amounts dynamically from Admin tariffs upon country selection.
  - **Registration Page (`app/auth/routes.py`, `templates/auth/register.html`):** Displays tokens and 1:1 local currency equivalents for the selected country (or neutral local units).
  - **PM Dashboard (`app/program_billing/property_management.py`, `templates/program_billing/pm_hub.html`):** Displays monthly tariff and client portfolio breakdown in tokens and 1:1 local currency equivalents.
  - **Global Token Wallet PM display (`app/payments/routes.py`, `templates/wallet_topup.html`):** Resolves PM display currency independently of `subject_country_price` (adding `INR` `₹` support and neutral fallback when unresolved) while keeping Paystack ZAR settlement logic untouched.
  - **Admin Token Tariffs (`templates/admin/tariffs.html`):** Explicitly documents the independent 1 token = 1 local currency unit rule (`R50`/`£50`/`₹50`, `R75`/`£75`/`₹75`, `R25`/`£25`/`₹25`, `R37.50`/`£37.50`/`₹37.50`).

Verification: Python AST + Jinja2 parse + `git diff --check` + `test_pm_pricing_redesign_part2`, `test_pm_pricing_redesign_part3`, and `test_pm_pricing_redesign_part4` (**10/10 passed** in `2.67s` on guarded local TEMP PostgreSQL `ait_local_db`).
**Preserved on HOLD:** ProTrade, RCM, Folder Management, and wider country-based architecture.


## PM Registration Country Persistence Correction - 4 December 2026

Investigated and corrected the Property Management registration country persistence defect (evidenced by User 656 selecting United Kingdom `GB` yet persisting `country_code = 'ZA'`, `local_currency = 'ZAR'` in `user_enrollment`, causing Global Token Wallet to display `R50` instead of `£50`):
- **Root causes identified:**
  1. `register_decision()` (`app/auth/routes.py`) activated new `billing`/`metro_billing` enrollments via `mark_loss_enrollment_free()` (`app/auth/pricing_helpers.py`), which hardcoded `COALESCE(country_code, 'ZA')` and `COALESCE(local_currency, 'ZAR')` onto newly inserted `user_enrollment` rows whose `country_code` and `local_currency` were `NULL`.
  2. `templates/auth/register.html` lacked a hidden `country_code` form input, and `POST /register` (`app/auth/routes.py`) fell into the generic `subject_country_price` quote path with a silent `"ZA"` / `"ZAR"` fallback instead of resolving PM currency from `ref_country_currency` without defaults. Validation re-renders also dropped `country_code`.
  3. `pm_hub_page()` and `wallet_topup()` passed `session["country_code"]` into `resolve_pm_local_currency()`, which previously checked `country_code` before persisted `user_enrollment`, allowing stale session values to override a user's persisted enrollment country/currency in subsequent sessions.
- **Focused fix implemented (zero database migrations; free registration + 50 complimentary tokens, PM tariffs, `subject_country_price`, Paystack settlement, monthly deductions, and existing production users including User 656 untouched):**
  - Added `activate_pm_enrollment(enrollment_id, country_code, local_currency)` in `app/auth/pricing_helpers.py`, resolving currency strictly from `ref_country_currency` and never silently defaulting `country_code` to `'ZA'` or `local_currency` to `'ZAR'` (leaving `mark_loss_enrollment_free()` intact for non-PM subjects).
  - Updated `app/auth/routes.py` (`start_registration`, `register` GET/POST, `register_decision`), `templates/auth/register.html`, `app/program_billing/routes.py`, and `templates/program_billing/price.html` to carry `country_code` deterministically from Public Pricing through Registration (hidden input + validation retry + session/query baton) into `activate_pm_enrollment()`, completely independent of `subject_country_price`.
  - Added `prefer_enrollment=True` to `resolve_pm_local_currency()` (`app/program_billing/pm_pricing.py`) and enabled it on PM Dashboard (`app/program_billing/property_management.py`) and Global Token Wallet (`app/payments/routes.py`) so subsequent sessions always honor the user's persisted `user_enrollment` country and currency.
- **Focused verification (`tests/test_pm_registration_country_persistence.py` + `part2`/`part3`/`part4`, 14/14 passed in `6.83s` on guarded local TEMP PostgreSQL `ait_local_db` with empty `subject_country_price`):**
  - South Africa (`ZA`): `user_enrollment` persisted `country_code='ZA'`, `local_currency='ZAR'`, `status='active'`, 50 complimentary tokens; fresh subsequent session displayed `R50` on PM Dashboard and Global Token Wallet.
  - United Kingdom (`GB`): `user_enrollment` persisted `country_code='GB'`, `local_currency='GBP'`, `status='active'`, 50 complimentary tokens; fresh subsequent session (and stale-session test) displayed `£50` (`£50 GBP`) and NOT `R50`.
  - India (`IN`): `user_enrollment` persisted `country_code='IN'`, `local_currency='INR'`, `status='active'`, 50 complimentary tokens; fresh subsequent session (and stale-session test) displayed `₹50` (`₹50 INR`) and NOT `R50`.
  - No-country registration: persisted `country_code = NULL`, `local_currency = NULL` (no silent `ZA`/`ZAR` default) and displayed `local currency units`.
**Preserved on HOLD:** ProTrade, RCM, Folder Management, and wider country-based architecture. Existing production user records (including User 656) were NOT modified.


## Property Management — Geographical & Municipal Expansion Policy, Public Pages and Registration - 5 December 2026

Implemented as one focused update (**zero database migrations; existing PM pricing calculations, wallet accounting, Paystack settlement, monthly billing activation, existing eThekwini tariffs/records, existing user records, and other programmes untouched**):
- **Agreed PM Geographical & Municipal Expansion Policy:**
  - **Current launch geography:** Property Management public pricing and registration are fixed to **South Africa (`ZA`)** and **ZAR** (`1 token = R1`). The underlying international country and currency architecture (`ref_country_currency`, `resolve_pm_local_currency`, `activate_pm_enrollment`) is retained intact for future country expansion.
  - **Municipal coverage:** Automated municipal tariff calculations, reconciliation, and METSOA are currently configured for **eThekwini Municipality** only. Users in **Other Municipality** can register freely and use Property Management (properties, owners, tenants, leases, rental accounts, payments, statements, and manual utility charges captured directly in tenants' ledgers).
  - **Expansion model:** AIT welcomes enquiries from other municipalities and countries; users can assist in expanding automated municipal billing coverage by providing sample municipal accounts and applicable tariff schedules.
  - **Classification rule:** Capturing independently calculated utility charges directly in a tenant's ledger (`bil_tenant_ledger`) does **not** trigger Comprehensive classification (only registered meters or municipal accounts trigger Utilities Management / Comprehensive).
  - **Multi-property flexibility & unsupported-municipality protection (`app/program_billing/pm_municipality.py`):**
    - Registration municipality (`ethekwini` or `other`) is persisted without schema changes via `user_enrollment.price_version` (`pm-tariff:ethekwini` / `pm-tariff:other`) and carried in session (`pm_municipality`).
    - Registration municipality never permanently restricts a manager to one municipality across all properties: managers can switch a property's municipality context on Utilities Hub (per-property session override `pm_property_municipalities`), and existing properties with configured meters or municipal accounts retain eThekwini automated utilities. *(Note: `bil_property` currently has no dedicated `municipality` column; cross-session per-property municipality persistence for mixed-municipality portfolios will require a separately approved migration if desired later.)*
    - Server-side and UI guards (`utilities_hub`, `metsoa`, `metsoa_pdf`, `consumption_review`, `municipal_metsoa.build`, `utilities_reconciliation.reconcile`, `utilities_configuration.save`) prevent eThekwini tariff calculations, reconciliation, and METSOA from being applied to properties set to an unsupported municipality.
- **Public Pages & Registration Updates:**
  - **About (`/billing/about`, `templates/program_billing/about.html`):** Replaced intro copy with the approved four-paragraph **Why Choose Property Management?** statement; removed outdated claims, unsupported guarantees, AI extraction, Apex Court ruling references, and prepaid meter trap copy; retained **See Pricing & Enroll**.
  - **Pricing & Wallet (`/billing/price`, `app/program_billing/routes.py`, `templates/program_billing/price.html`):** Simplified page to fixed South Africa / ZAR, Select Municipality dropdown (`eThekwini Municipality`, `Other Municipality`), single prominent **FREE REGISTRATION — 50 complimentary tokens** banner, three clean equally aligned pricing cards (**Tier 1 — Basic / R50/month**, **Tier 2 — Comprehensive / R75/month**, **Tier 3 — Commercial / Weighted monthly tariff**), unified benefit/automatic-tier note + **1 token = R1**, and **Register & Get Started** CTA.
  - **Registration (`/register`, `templates/auth/register.html`, `app/auth/routes.py`, `app/auth/pricing_helpers.py`):** Restored simple registration form (`Register`, subtitle **Property Management**, Full name, Email, Password, Register button, short login guidance and password requirement); removed orange PM Pricing block; preserved `ZA`/`ZAR`, municipality continuity, free registration, once-off 50 complimentary tokens (with duplicate prevention), and all other programmes' registration flows.
- **Focused Verification:** Python AST + Jinja2 parse + `git diff --check` + `tests/test_pm_public_pages_and_registration.py`, `tests/test_pm_pricing_redesign_part2.py`, and `tests/test_pm_pricing_redesign_part3.py` (**12/12 passed** in `6.09s` on guarded local TEMP PostgreSQL `ait_local_db`).
**Preserved on HOLD:** ProTrade, BOQ, Franchise, RCM, and Folder Management.


## Property Management — Dynamic Central Pricing & Direct Bridge-to-Dashboard Navigation - 5 December 2026

Implemented as one focused update starting from `2afd0160` (**zero database migrations; existing pricing rules, commercial weighting, Token Wallet accounting, Paystack integration, monthly billing activation, existing user/property/financial records, municipality configuration, and other programmes untouched**):
- **Central Dynamic Pricing Requirements:**
  - All Property Management tariff amounts (**Basic monthly**, **Comprehensive monthly**, **Commercial additional-client %**, **complimentary registration tokens**, and **minimum wallet top-up**) MUST be read dynamically from the existing central Admin Token Tariffs configuration (`universal_token_tariff` and `universal_signup_bonus` via `app/program_pricing.py:load_programme_tier_config` / `pm_pricing_config`).
  - Removed the hardcoded fallback tariff literals (`'R50'`, `'R75'`, `50`) from `templates/program_billing/price.html` and added `universal_signup_bonus` fallback in `load_programme_tier_config()` when `pm_basic_complimentary_tokens` is absent from `universal_token_tariff`, so Admin Token Tariffs edits automatically propagate across `/billing/price`, complimentary token grants, Commercial weighted calculations, and Global Token Wallet.
  - South Africa (`ZA`) and `ZAR` remain fixed for PM public pricing/registration; no new tariff tables or pricing configurations were introduced.
- **Agreed PM Navigation Flow (`About PM → Pricing & Wallet → Register → Bridge → PM Dashboard`):**
  - **Registration:** Successful free PM registration grants once-off complimentary tokens from central config and redirects to Bridge (never to checkout or Token Wallet).
  - **Bridge (`app/bridge/routes.py`, `app/modes/routes.py`):** Clicking the Property Management tile on Bridge (and any direct `/checkpoint?subject_slug=billing` hit) now validates enrollment and routes directly to `/billing/dashboard` (six-tile PM Dashboard), eliminating intermediate checkpoint screens while preserving other programmes' Bridge/checkpoint flows.
  - **Six-Tile PM Dashboard (`app/program_billing/property_management.py`, `templates/program_billing/pm_hub.html`):** Always displays the six existing tiles (**Property & Owner**, **Lease Hub**, **Utilities Hub**, **Ledger Hub**, **Output**, **Wallet & Tokens**) directly on arrival from Bridge without an intermediate property-select gate screen.
    - New users with zero properties can immediately open **Property & Owner** to create their first property or **Wallet & Tokens** to view their wallet.
    - Existing users select/switch registered properties inline from the dashboard with strict manager/property isolation and Back-to-Bridge navigation preserved.
    - Removed the redundant `Pricing Classification` block (`#pm-pricing-summary`) and `View Wallet & Pricing Breakdown` link from the PM Dashboard; **Wallet & Tokens** remains the dedicated access point for wallet and pricing information, and checkout only occurs when a user deliberately initiates a token purchase.
- **Focused Verification:** Python AST + Jinja2 parse + `git diff --check` + `tests/test_pm_dynamic_pricing_and_navigation.py` and `tests/test_pm_public_pages_and_registration.py` (**8/8 passed** in `6.93s` on guarded local TEMP PostgreSQL `ait_local_db`), verifying dynamic central tariff adjustments (`65`/`95`/`80`/`40%`/`60`), full About → Pricing → Register → Bridge → PM Dashboard navigation, new/existing user access and property isolation, Wallet & Tokens access, and BudgetCash navigation preservation.
**Preserved on HOLD:** ProTrade, BOQ, Franchise, RCM, and Folder Management.


## Global AIT Geographical Reference Architecture (`Country → Province → Municipality → Property`) - 5 December 2026

Implemented as one focused update starting from `0c568f8f` (**Alembic migration `geo_ref_001` created and verified locally for upgrade/downgrade; NOT executed against production; application remains pre-migration compatible until `geo_ref_001` is applied in production**):
- **Reusable Global Geographical Reference Architecture (`app/models/geo.py`, `app/geo_service.py`, `app/geo_reference_data.py`):**
  - Reused existing global country/currency reference table `ref_country_currency(alpha2)` (never duplicated country storage).
  - Introduced three reusable platform reference tables:
    1. `ref_province` (`id`, `country_code` FK → `ref_country_currency.alpha2`, `code`, `short_code`, `name`, `is_active`, timestamps; unique `(country_code, code)` and `(country_code, name)`).
    2. `ref_municipality` (`id`, `province_id` FK → `ref_province.id`, `parent_municipality_id` nullable self-FK → `ref_municipality.id` linking Local municipalities to their District, `official_code` unique, `name`, `municipality_type` in `metropolitan`/`local`/`district`, `category_code` in `A`/`B`/`C`, `is_selectable_for_property`, `is_active`, timestamps; DB CHECK constraint guaranteeing Districts are never property-selectable).
    3. `ref_municipality_billing_config` (`id`, `municipality_id` unique FK → `ref_municipality.id`, `general_pm_available`, `automated_billing_supported`, `billing_engine_key`, `notes`, timestamps; DB CHECK constraint enforcing `automated_billing_supported = false OR billing_engine_key IS NOT NULL`).
  - Added nullable FK `bil_property.municipality_id` → `ref_municipality.id` (`ON DELETE RESTRICT`, indexed, declared `db.deferred` on `BilProperty` in `app/models/billing.py` for zero-downtime pre-migration production safety). Country and Province are derived through the municipality relationship rather than duplicated on `bil_property`.
- **Authoritative South African Reference Data (`app/geo_reference_data.py`):**
  - Sourced directly from the National Treasury of South Africa Municipal Money API (`https://municipaldata.treasury.gov.za/api/cubes/municipalities/facts` cross-checked against `demarcation_changes/facts`), using official Municipal Demarcation Board (MDB) demarcation codes (35 disestablished pre-2016 codes excluded; zero invented names, codes, or hierarchy links).
  - Populates all **9 South African provinces** and all **257 active municipalities**: **8 Metropolitan (`A`)**, **44 District (`C`, structural-only, `is_selectable_for_property = false`)**, and **205 Local (`B`, each linked to its valid parent District, `is_selectable_for_property = true`)** — **213 property-selectable municipalities** total.
- **Updated Municipality Expansion Policy & Safeguards (`app/geo_service.py`, `app/program_billing/pm_municipality.py`):**
  - **Public Pricing (`/billing/price`) & Registration (`/register`):** Removed the temporary municipality dropdown from Pricing & Wallet and municipality forwarding from registration (`app/auth/routes.py`, `app/auth/pricing_helpers.py`, `templates/auth/register.html`, `templates/program_billing/price.html`). South Africa / ZAR, dynamic Admin Token Tariffs, and `About PM → Pricing & Wallet → Register → Bridge → PM Dashboard` remain unchanged.
  - **Property-Level Municipality Assignment (`app/program_billing/property_management.py`, `templates/program_billing/property_owner.html`, `templates/program_billing/property_edit.html`, `GET /billing/api/geo/municipalities`):** Both **Create Property** and **Edit Property** display **Country** (South Africa, fixed), **Select Province**, and dynamically filtered **Select Municipality** (Metropolitan and Local only; Districts never selectable) immediately before Property Name. Each property saves its own `municipality_id` independently, supporting multi-municipality portfolios under one manager, and displays Municipality in the Property Register.
  - **Utilities Hub Integration (`app/program_billing/routes.py`, `templates/program_billing/utilities_hub.html`, `app/program_billing/pm_municipality.py`):** Removed the temporary Utilities Hub municipality dropdown and session/`price_version` storage. Utilities Hub resolves municipality permanently from `bil_property.municipality_id`. Unsupported municipalities display *"Automated municipal billing is not yet available for this municipality. Utility charges calculated independently may be captured in the Ledger Hub."* while preserving full Ledger Hub functionality and server-side guards blocking eThekwini tariffs, reconciliation, and METSOA.
  - **Automated Billing Activation Safeguard:** Automated municipal billing is enabled ONLY when BOTH `ref_municipality_billing_config.automated_billing_supported = true` AND `billing_engine_key` is registered in `app/geo_service.py:VERIFIED_BILLING_ENGINES` (currently `{"ethekwini_za_v1"}` for `ETH` / eThekwini only). Flipping a database flag alone without a verified engine implementation cannot activate automated billing.
- **Alembic Migration (`migrations/versions/geo_ref_001.py`):**
  - Revision `geo_ref_001`, `down_revision = None`, `branch_labels = ("geo_reference",)` (compatible with AIT's multi-head branch model; depends on existing `ref_country_currency` and `bil_property`).
  - Conservative backfill: sets `bil_property.municipality_id` to `ETH` ONLY for existing properties with existing `bil_muni_account`, `bil_meter`, or `bil_municipal_payment` records; leaves unidentified properties `NULL` for explicit confirmation in Edit Property.
  - Verified locally on `ait_local_db` (`upgrade geo_ref_001` → `downgrade geo_reference@base` → re-`upgrade geo_ref_001`): `Almond` (id=22) and `Dale` (id=32) backfilled to `ETH`; `Almdal` (id=33) left `NULL`.
  - **Production execution requirement:** Do NOT run before deployment review and DB backup. After deploying application code, run `alembic -c migrations/alembic.ini upgrade geo_ref_001` (rollback: `alembic -c migrations/alembic.ini downgrade geo_reference@base`). Pre-migration compatibility is maintained via `full_geo_ready()` and `db.deferred` until executed.
- **Focused Verification:** Python AST + Jinja2 parse + `git diff --check` + local Alembic upgrade/downgrade/re-upgrade verification + `tests/test_geo_reference_architecture.py` and `tests/test_pm_dynamic_pricing_and_navigation.py` (**5/5 passed** in `6.60s` on guarded local TEMP PostgreSQL `ait_local_db`).
**Preserved on HOLD:** ProTrade, BOQ, Franchise, RCM, and Folder Management.


## Property Management — International Access, Complimentary Token Unification & Interface Refinements - 5 December 2026

Implemented as one focused update starting from `1c97f7ef` (**zero new database migrations executed; completed production migration `geo_ref_001` preserved untouched**):
- **Production `geo_ref_001` Confirmed Applied:** 9 provinces, 257 municipalities, 257 billing configs, 213 selectable municipalities, eThekwini sole automated engine, existing production properties 26 & 27 assigned to eThekwini.
- **About (`/billing/about`) & Pricing (`/billing/price`) Interface & International Availability:**
  - Darkened body, descriptive, and tile text (`text-slate-800`, `text-slate-700`) while retaining font sizes and card styling.
  - Aligned both pages on the same navigation pattern: primary orange CTA (**See Pricing & Enrol** on About; **Register & Get Started** on Pricing) stacked top-right directly below the Back button; removed redundant bottom button areas; preserved login guidance.
  - Updated About copy to reflect international availability of Property Management (core property, owner, tenant, lease, ledger, statement and output tools independent of automated municipal billing; automated municipal billing introduced progressively with eThekwini currently supported in SA; manual utility charges supported globally; welcomes sample accounts/tariffs).
  - Restored global country selector (`ref_country_currency`) on `/billing/price` defaulting to South Africa (`ZA`), dynamically displaying local currency (`ZAR`/`BWP`/`GBP`/`INR`, etc.) and 1 token = 1 local currency unit tariffs directly from Admin config (zero `subject_country_price`/FX/PPP dependency), carrying the selected `country_code` through Registration, Enrolment, Bridge (`app/bridge/routes.py`), PM Dashboard, and Global Token Wallet (no hardcoded `ZA`, no province/municipality selector on `/billing/price`).
- **Complimentary Registration Tokens — Single Source of Truth (`app/program_pricing.py`, `app/admin/general/routes.py`, `templates/admin/tariffs.html`):**
  - **Root cause of previous 100-token display:** Production's `universal_signup_bonus` row for `billing` had been seeded with the legacy `SignupBonus` default of `100` (`app/models/billing.py:583`), and because `load_programme_tier_config()` ran read-only (`seed=False`) before `pm_basic_complimentary_tokens` existed in production's `universal_token_tariff`, it fell back to `universal_signup_bonus.billing = 100`.
  - **Fix:** Established `universal_signup_bonus` (`program_slug = 'billing'`) as the **single source of truth** via `get_global_complimentary_tokens('billing')`, used identically by `/billing/price` and `grant_once_registration_complimentary_tokens()`. Removed silent fallback to `100` or hardcoded `50`, and ignored retired PM tariff keys. Preserved once-only grant locking and existing wallet balances/transactions.
  - **Admin `/admin/tariffs` simplification:** Removed retired keys (`pm_basic_registration_fee`, `pm_comprehensive_registration_fee`, `pm_basic_complimentary_tokens`, `pm_comprehensive_complimentary_tokens`) from the UI and active PM pricing logic (legacy DB rows left physically intact); retained only the 4 active PM settings (`pm_basic_monthly_tokens`, `pm_comprehensive_monthly_tokens`, `pm_commercial_additional_rate_pct`, `pm_minimum_topup_tokens`) and simplified the explanatory header.
- **Property & Owner — International Geographical Capture (`app/geo_service.py`, `app/program_billing/property_management.py`, `templates/program_billing/property_owner.html`, `templates/program_billing/property_edit.html`):**
  - Create Property defaults Country to the user's enrolled country (`user_enrollment.country_code`, fallback `ZA`) while allowing each property to choose its own country independently.
  - South African properties retain `Country → Province → Municipality` (Metro/Local only, Districts excluded). Countries without populated province/municipality data (e.g., Botswana `BW`) allow property creation and address capture without requiring a South African province/municipality (`municipality_id = NULL`).
  - **Schema finding & pending approval:** Inspected `bil_property` (`information_schema.columns`) — no existing reusable property-level country column exists. Application code is schema-ready (`property_country_column_exists()`) and strictly NEVER infers a saved property's country from session or enrollment. Persisting country independently for non-municipality properties (e.g., Botswana) requires an approved follow-up migration (`geo_ref_002`) adding nullable `bil_property.country_code VARCHAR(2) REFERENCES ref_country_currency(alpha2)` (with `ETH`/municipality backfill from `ref_province.country_code`).
- **Utilities Hub — Manual Utility Charge Flow (`app/program_billing/routes.py`, `templates/program_billing/utilities_hub.html`, `app/program_billing/pm_municipality.py`):**
  - Preserved all eThekwini automated utilities and server-side guards for unsupported properties.
  - Added **Manual Utility Charge** (`Date | Utility Description | Amount | Post to Ledger`) on Utilities Hub for unsupported municipalities and countries, delegating directly to existing `lease_soa_posting.post()` (`bil_tenant_ledger` — zero parallel ledger, full duplicate/authorisation/finalisation safety, never creates meters/accounts or triggers Comprehensive classification).
- **Focused Verification:** Python AST + Jinja2 parse + `git diff --check` + `tests/test_pm_international_and_refinements.py`, `tests/test_geo_reference_architecture.py`, and `tests/test_pm_dynamic_pricing_and_navigation.py` (**7/7 passed** in `10.08s` on guarded local TEMP PostgreSQL `ait_local_db`).
**Preserved on HOLD:** ProTrade, BOQ, Franchise, RCM, and Folder Management.


## Property-Level Country Persistence — Alembic Migration `geo_ref_002` - 5 December 2026

Implemented as one focused update starting from `229bb3d4` (**migration `geo_ref_002` created and verified locally for upgrade, backfill, downgrade and re-upgrade; NOT executed against production; completed production migration `geo_ref_001`, pricing config, wallet balances, and Paystack untouched**):
- **Alembic Migration (`migrations/versions/geo_ref_002.py`):**
  - `revision = "geo_ref_002"`, `down_revision = "geo_ref_001"`, existing branch `geo_reference` (no new tables).
  - Extends `bil_property` with nullable `country_code VARCHAR(2)`, FK `fk_bil_property_country_code` → `ref_country_currency.alpha2` (`ON DELETE RESTRICT`), and index `ix_bil_property_country_code`.
  - **Existing property backfill:** Populates `bil_property.country_code = upper(p.country_code)` strictly via `bil_property.municipality_id → ref_municipality → ref_province.country_code` (assigning `'ZA'` to production properties 26 & 27). Leaves properties without a confirmed municipality `NULL` (never inferred from manager enrolment or session).
  - **Reversible downgrade:** `alembic -c migrations/alembic.ini downgrade geo_ref_001` cleanly removes index, FK, and `country_code` while preserving `geo_ref_001`, `municipality_id`, and all property/financial records.
  - **Zero-downtime pre-migration compatibility:** `bil_property.country_code` continues to be accessed via schema-checked SQL (`app/geo_service.py:property_country_column_exists()`) so deploying before running `geo_ref_002` in production cannot fail `INSERT INTO bil_property`.
- **Application Consistency Hardening (`app/program_billing/property_management.py`):**
  - Explicitly rejects inconsistent `country_code` + `province_id` / `municipality_id` combinations (HTTP `400`) when a selected country has no populated province/municipality reference data (e.g., submitting `country_code='BW'` with SA province/municipality on Create or Edit Property), while continuing to default Create Property to the user's enrolled country, allow multi-country portfolios under one manager, retain SA `Country → Province → Municipality`, preserve country assignments across sessions, and retain eThekwini automated utilities and manual utility charges for unsupported municipalities/countries.
- **Local Migration & Focused Verification:**
  - Local `ait_local_db` cycle (`upgrade geo_ref_002` → `downgrade geo_ref_001` → re-`upgrade geo_ref_002`): `Almond` (22) → `ETH` / `ZA`, `Dale` (32) → `ETH` / `ZA`, `Almdal` (33) → `NULL` / `NULL`.
  - Automated tests (`tests/test_geo_ref_002.py`, `tests/test_pm_international_and_refinements.py`, `tests/test_geo_reference_architecture.py`): **6/6 passed** (`OK` in `10.69s`) on guarded local TEMP PostgreSQL, including simulated production properties 26 & 27 backfill (`ZA`), unassigned property (`NULL`), FK restriction, downgrade/re-upgrade, SA/Botswana CRUD & editing, inconsistent-combination rejection, fresh-session persistence, manager isolation, eThekwini automated utilities, and Botswana manual utility charge posting.
- **Exact production migration command (after deployment & DB backup):**
  - `alembic -c migrations/alembic.ini upgrade geo_ref_002` (rollback: `alembic -c migrations/alembic.ini downgrade geo_ref_001`)
**Preserved on HOLD:** About page pastel backgrounds, Token Wallet redesign, Admin Platform Token Tariffs redesign, Monthly token billing activation, ProTrade, BOQ, Franchise, RCM, and Folder Management.


## Interface Refinements — About Pastel Tiles, Transactional Token Wallet & Dynamic Admin Tariffs Hub/Workspace - 6 December 2026

Implemented as one focused update starting from `3a7220f1` (**zero database migrations; production `geo_ref_001` & `geo_ref_002`, pricing calculations, commercial weights, complimentary token grants, wallet balances/transactions, Paystack settlement, and all PM functional modules preserved untouched**):
- **About Property Management (`/billing/about`, `templates/program_billing/about.html`):**
  - Applied four distinct soft pastel backgrounds with matching subtle borders and dark readable text (`text-slate-900` / `text-slate-800`), preserving approved wording, font sizes, responsive two-column grid, and top-right stacked **Back** + **See Pricing & Enrol** CTA:
    - Properties, Owners & Leases: light blue (`bg-blue-50 border-blue-200`)
    - Tenant Ledger, Statements & Outputs: light green (`bg-emerald-50 border-emerald-200`)
    - Automated Utilities: light amber (`bg-amber-50 border-amber-200`)
    - Other Municipalities & Countries: light lavender (`bg-purple-50 border-purple-200`)
- **Simplified Transactional Token Wallet (`/wallet/topup/<subject_slug>`, `templates/wallet_topup.html`):**
  - Removed repeated PM pricing policy explanations, independent client counts, and client-by-client calculation basis copy.
  - Replaced with two clean pastel transactional blocks across the page:
    - **Block A — Available Balance (`bg-emerald-50 border-emerald-200`):** Prominent token balance; for PM (`billing`) ONLY, dynamically displays Current Classification and Applicable Monthly Tariff in tokens (no active monthly deduction or due date while monthly billing remains inactive; never displayed on unrelated programmes).
    - **Block B — Purchase Tokens (`bg-purple-50 border-purple-200`):** Dynamically displays minimum wallet top-up, applicable currency, editable token quantity with live payable-amount calculation, necessary Paystack ZAR settlement disclosure for non-ZAR currencies, and existing checkout form/validation.
  - Preserved the full **Transaction Ledger** below both blocks, including historical `+100` complimentary credits unchanged.
- **Reusable Admin Platform Token Tariffs Hub & Workspace (`/admin/tariffs`, `app/admin/tariff_workspace.py`, `app/admin/general/routes.py`, `templates/admin/tariffs.html`):**
  - **Architecture:** Follows AIT's Hub and Workspace pattern — initially renders a clean hub (`Platform Token Tariffs`, top-right `Back to Admin Hub`, single dynamic `Select Programme` dropdown) with no open workspace; only one programme workspace opens at a time (`?programme=<key>`).
  - **Dynamic discovery & scalability:** `discover_tariff_workspaces()` builds the programme list dynamically from `auth_subject`, `universal_token_tariff`, `universal_signup_bonus`, and active `ProgrammePricingDefinition` registrations (zero hardcoded programme list; canonicalises legacy slug aliases such as `culturalfire` → `cultural_fire` and `protrade` → `mechanic` without mutating DB storage). Any future AIT programme appears automatically.
  - **Unified workspace & storage preservation:** Combines each programme's complimentary registration allocation (`universal_signup_bonus`) and active tariffs (`universal_token_tariff`) into one compact `Setting | Current Value | Update` table with human-readable labels, visible input borders, and **zero technical database keys** in the visible UI. Keeps `universal_signup_bonus` and `universal_token_tariff` separate in PostgreSQL, keeps the four retired PM keys hidden and untouched in DB, protects audited `protrade` tariffs as read-only with a link to audited ProTrade Pricing, and exposes shared non-programme settings under **Global Platform Settings** (`__global__`).
  - **Controls & security:** `Save` validates and atomically updates ONLY the selected programme's editable settings, rejects cross-programme tampering, displays a concise confirmation, and keeps the workspace open; `Close` returns to the clean hub; `Back to Admin Hub` returns to `admin_bp.index`; existing admin-only access guard preserved.
- **Focused Verification:** Python AST + Jinja2 parse + `git diff --check` + `tests/test_interface_refinements.py`, `tests/test_pm_international_and_refinements.py`, and `tests/test_pm_dynamic_pricing_and_navigation.py` (**8/8 passed** on guarded local TEMP PostgreSQL) + live Chromium browser verification across desktop (`1280x800`) and mobile (`390x844`) viewports on isolated local server (`127.0.0.1:5099`) followed by mobile card padding/wrapping polish.
**Preserved on HOLD:** Global Live User Activity Notifications, Monthly token billing activation, ProTrade, BOQ, Franchise, RCM, and Folder Management.


## Global AIT Live User Activity Notifications - 6 December 2026

Implemented as one focused global AIT update starting from `aee82509` (**zero database migrations; no background workers, WebSockets, or SMTP/email; PM pricing, Token Wallet, monthly token billing, Admin Platform Token Tariffs, geographical architecture, Paystack/SMTP, and all existing programme functionality preserved untouched**):
- **Reusable Global Architecture & Zero-Migration Storage (`app/admin/user_activity_notifications.py`):**
  - Reuses existing `core_audit_event` (`entity_type = 'ait_user_activity'`, `organization_id = NULL`) with three distinct indexed actions: `ait_activity_user_registration` (`New User Registration`), `ait_activity_user_login` (`User Login`), and `ait_activity_programme_enrolment` (`Programme Enrolment`).
  - Reuses existing `system_settings` for global notification preferences (`ait_user_activity_notif_settings`, default `registration=ON`, `login=ON`, `enrolment=ON`, `sound=OFF`) and per-administrator read watermarks (`ait_user_activity_read:<admin_id>`). Marking all as read advances the admin's watermark and **never deletes** underlying `core_audit_event` records.
  - All writers are strictly savepoint-isolated (`begin_nested()`) and wrapped in `try/except` so notification storage errors can never interfere with registration, login, or enrolment.
  - Strictly sanitises API payloads (never exposes passwords, tokens, session IDs, emails, or payment data) and omits unavailable country/programme fields rather than guessing.
- **Canonical Event Hooks & Duplicate Prevention:**
  - **New User Registration:** `app/services/users.py:_ensure_or_create_user_from_session` and `app/auth/routes.py:finalize_user_after_payment` (deduped permanently per `user_id`).
  - **Successful User Login:** `app/auth/routes.py:login` and existing-user auto-login in `app/auth/routes.py:register` (never called on failed logins, page refreshes, session renewals, or initial new-user registration auto-login; 15-second double-submit dedupe window per `user_id`).
  - **Programme Enrolment:** `app/auth/pricing_helpers.py` (`activate_pm_enrollment`, `mark_loss_enrollment_free`), `app/utils/enrollment.py` (`ensure_free_enrollment`, `ensure_trial_enrollment`, `settle_user_enrollment_paid`), `app/program_sace/access.py:ensure_endorsement_enrollment`, and `app/auth/routes.py` (`register_decision` org-billed path & `finalize_user_after_payment`), each guarded by prior-status check + permanent `(user_id, subject_id)` deduplication.
- **Admin-Only Security, Endpoints & Settings Workspace (`app/admin/__init__.py`, `app/admin/general/routes.py`, `templates/admin/index.html`, `templates/admin/user_activity_notifications.html`, `app/__init__.py`):**
  - Strictly restricted via `is_authorised_platform_admin()` (authenticated platform administrators only — excludes anonymous visitors, ordinary users, programme managers, franchise operators, subject admins, and auditors). Non-admins receive HTTP `403` JSON from `/admin/api/user-activity` and `/admin/api/user-activity/mark-read`, redirect from `/admin/user-activity-notifications`, and zero bell/toast/script markup in rendered HTML.
  - Skips `/admin/api/user-activity` polling in `log_site_hit()` to avoid polluting `site_hit`.
  - Admin Hub tile **User Activity Notifications** opens `/admin/user-activity-notifications` with 4 toggles (`New user registration`, `Successful user login`, `New programme enrolment`, `Notification sound`), **Save | Close**, and top-right **Back** (`admin_bp.index`). Disabling an event suppresses live pop-ups without disabling authentication or activity recording.
- **Global Bell, Recent Activity Panel & Live Top-Right Pop-ups (`templates/partials/navbar.html`, `templates/partials/admin_activity_notifications.html`, `templates/layout.html`, `app/static/js/admin_activity_notifications.js`):**
  - Shared AIT navbar renders the admin-only bell, unread count badge, and compact **Recent User Activity** dropdown (**Mark All as Read | Close**) with offline activity visible immediately on next login.
  - Top-right non-blocking pastel pop-ups auto-dismiss after ~6 seconds without stealing focus or reloading the page: light green (`bg-emerald-50 border-emerald-200`) for registrations, light blue (`bg-blue-50 border-blue-200`) for logins, and light lavender (`bg-purple-50 border-purple-200`) for enrolments.
  - Lightweight 30-second cursor-based (`after_id`) polling pauses in hidden tabs (`document.hidden` / `visibilitychange`), deduplicates live pop-ups and read state across browser tabs (`localStorage` + `BroadcastChannel`), and plays an optional gentle Web Audio tone with autoplay-block protection.
- **Focused Verification:** `git diff --check` + `tests/test_admin_user_activity_notifications.py` (**7/7 passed**) + `tests/test_interface_refinements.py` (**3/3 passed**) on guarded local TEMP PostgreSQL + live Chromium desktop (`1280x800`) and mobile (`390x844`) verification confirming non-admin invisibility/403, offline unread counts, Mark All as Read without deletion, all 3 pastel live pop-ups with zero focus disruption and ~6s auto-dismiss, toggle-off suppression with continued recording, and clean mobile bell/panel/toast fit.
**Preserved on HOLD:** Monthly token billing activation, ProTrade, BOQ, Franchise, RCM, and Folder Management.


## Property Management Monthly Token Subscription Architecture - 6 December 2026

Implemented as one focused update starting from `2eb399a5` (**migrations `ait_sub_001` & `ait_sub_002` created and locally verified for upgrade, fractional-truncation downgrade guard, clean downgrade, and re-upgrade; NOT executed in production; global monthly subscription activation defaults to OFF**):
- **Alembic Migrations (Branch `ait_subscriptions`, `migrations/versions/ait_sub_001.py`, `migrations/versions/ait_sub_002.py`):**
  - **`ait_sub_001`** (`down_revision = None`, `branch_labels = ('ait_subscriptions',)`): verifies existing values fit within `NUMERIC(12,2)`, losslessly widens `ait_token_wallet.balance` and `ait_token_transaction.amount` from `INTEGER` to `NUMERIC(12,2)` (preserving all balances, historical `+100` credits, IDs, and FKs), and adds composite index `ix_ait_token_transaction_wallet_created` on `(wallet_id, created_at, id)`. Guarded `downgrade()` refuses truncation if any fractional values exist.
  - **`ait_sub_002`** (`down_revision = 'ait_sub_001'`): adds programme-extensible internal billing-control tables `ait_program_subscription` (`UNIQUE(user_id, program_slug)`) and `ait_program_subscription_period` (`UNIQUE(subscription_id, period_key)`, `UNIQUE(period_reference)`, `UNIQUE(wallet_transaction_id)`, plus `ck_ait_sub_period_paid_consistency` strictly distinguishing paid vs unpaid periods). Activated exclusively for Property Management (`program_slug = 'billing'`); `ait_token_transaction` remains the sole user-facing financial ledger.
- **Reusable Subscription Engine (`app/program_subscriptions.py`, `app/models/subscriptions.py`, `app/program_billing/pm_pricing.py`):**
  - **Billing timezone:** `Africa/Johannesburg` (`SAST`, UTC+02:00, no DST). Calendar-month anniversary cycle preserves `anniversary_day` across 29/30/31 month-ends and leap years.
  - **Commencement & anchor rules:** Registration remains free with once-off `universal_signup_bonus` allocation. Subscription commences on first property creation (never on registration/login/dashboard exploration). Zero balance does not restrict access while the current paid period is active. Commercial first-client anchor (`anchor_client_key` + `anchor_history_json`) selects deterministic replacement if archived and prevents temporary removal/reactivation tariff gaming or cycle resets. Mid-cycle classification/portfolio changes apply at next renewal (no pro-rata charges or refunds).
  - **Immutable Franchisee-ready snapshots:** Every `ait_program_subscription_period` freezes `tariff_tokens`, `standard_total_tokens`, `retained_margin_tokens`, `config_snapshot_json`, and per-client `portfolio_snapshot_json` (`full_client_tariff`, `ait_deduction`, `franchisee_margin`) to support future Franchisee client SOAs without implementing Franchisee billing now.
  - **Insufficient balance, grace, read-only enforcement & two-tier restoration:** Never permits negative balances or partial deductions. Provides 7-day renewal reminder and 7-calendar-day grace period (full access with concise reminder), followed by server-enforced read-only suspension (`billing_bp.before_request` blocks operational mutations while preserving reads, statements, Preview, Print, Download, Token Wallet, Purchase Tokens, and Paystack callbacks). Approved two-tier restoration: paying during the 7-day grace period retains original `anniversary_day`; paying after suspension deducts 1× current monthly tariff only (zero accumulated arrears) and establishes a fresh calendar-month cycle anchored to the restoration day (`billing_trigger = 'restoration'`).
  - **Concurrency safety:** Uses `SELECT ... FOR UPDATE` on both subscription and wallet rows + guarded relative SQL debit (`balance = balance - :amt WHERE id = :wid AND balance >= :amt`) + DB uniqueness constraints; hardened `app/program_culturalfire/helpers.py:charge_tokens` with `with_for_update()`.
- **Hybrid Renewal Processing (Zero Paid Workers):**
  - `flask run-pm-subscriptions` CLI command (`app/cli.py`, `app/__init__.py`).
  - Secret-guarded `POST /payments/internal/cron/pm-subscriptions` (`app/payments/routes.py`, disabled with HTTP `503` unless `AIT_SUBSCRIPTION_CRON_SECRET` >= 16 chars is configured; `hmac.compare_digest` check against `X-AIT-Cron-Secret`; secret never logged or returned).
  - Real-time hooks on first property creation (`app/program_billing/property_management.py`), post-commit verified Paystack `billing_topup` credit (`app/payments/paystack.py`, without altering Paystack verification/settlement logic), and on-demand PM access/wallet evaluation.
- **Wallet, Ledger Output & Admin Workspaces:**
  - Extended light green Available Balance block in `templates/wallet_topup.html` with Next Subscription Date, Subscription Status, upcoming-vs-paid tariff distinction, and concise Monthly subscription due shortfall box.
  - Upgraded Token Wallet Transaction Ledger to reconciled `Date | Description | Credit | Debit | Balance` with Date Range selection, Opening Balance, Total Credits, Total Deductions, Closing Balance, and reusable **Preview** (`/payments/wallet/ledger/<slug>/preview`), **Print**, and **PDF Download** (`/payments/wallet/ledger/<slug>/pdf`, ReportLab).
  - Extended Admin **PM Activity Register** (`/admin/pm-activity-register`) with Applicable Monthly Tariff, Available Token Balance, Commencement Date, Last Successful Deduction, Next Renewal Date, Subscription Status, and Outstanding Shortfall.
  - Added Admin Hub tile & workspace **PM Monthly Subscriptions** (`/admin/pm-subscriptions`, default **OFF**) with pre-activation administrative preview, prospective commencement for existing property owners (zero retrospective billing even across disable/re-enable cycles), and manual **Run Due Renewals Now** trigger.
- **Exact production migration command (after deployment & DB backup):**
  - `alembic -c migrations/alembic.ini upgrade ait_sub_002` (rollback: `alembic -c migrations/alembic.ini downgrade ait_sub_001` or `downgrade ait_subscriptions@base` when no fractional rows exist).
- **External scheduling configuration required for daily automatic renewals:** Configure a free daily scheduler (e.g., GitHub Actions cron or Render Cron) to call `POST https://<domain>/payments/internal/cron/pm-subscriptions` with header `X-AIT-Cron-Secret: <secret>` (matching Render env var `AIT_SUBSCRIPTION_CRON_SECRET`, >= 16 chars) once daily (e.g., `00:15 SAST` / `22:15 UTC`), OR run `flask run-pm-subscriptions` daily. Deploying the endpoint alone does not create an automatic schedule.
- **Focused Verification:** Local Alembic cycle (`upgrade ait_sub_002` → `downgrade ait_sub_001` → guarded fractional downgrade rejection → clean `downgrade ait_subscriptions@base` → re-`upgrade ait_sub_002`) + **23/23 automated tests passed** (`tests/test_pm_monthly_subscription.py` including 4-thread PostgreSQL concurrency test, `tests/test_interface_refinements.py`, `tests/test_admin_user_activity_notifications.py`, `tests/test_pm_dynamic_pricing_and_navigation.py`, `tests/test_pm_international_and_refinements.py`).
**Preserved on HOLD:** Monthly subscription production activation (remains OFF), Franchisee client billing, WhatsApp notifications, ProTrade, BOQ, RCM, and Folder Management.


## PM Administrative Interface Refinements - 6 December 2026

Implemented as one focused update starting from `036270a0` (**production migrations `ait_sub_001` & `ait_sub_002` verified applied; monthly subscription activation remains OFF; zero database migrations**):
- **Widened PM Administrative Workspaces Only (`templates/layout.html`, `templates/admin/admin_layout.html`, `templates/admin/pm_activity_register.html`, `templates/admin/pm_subscription_control.html`):**
  - Added optional container class blocks (`outer_container_classes`, `admin_outer_classes`) preserving exact existing defaults (`max-w-6xl`, `max-w-3xl`, `max-w-7xl`) on every other AIT/Admin page.
  - Widened `/admin/pm-activity-register` and `/admin/pm-subscriptions` exclusively to ~95% desktop width (`w-[95%] max-w-[95vw]`, `max-w-none`), slightly increased and darkened table typography (`text-[15px] text-slate-900`, header `text-slate-800`), retained pastel summary blocks, classification badges, and top-right **Back** button, and froze the **Registered User** column (`sticky left-0`) during horizontal scrolling.
- **Clickable Registered User Read-Only Tariff Breakdown (`app/program_billing/pm_pricing.py`, `app/admin/general/routes.py`, `templates/admin/_pm_tariff_breakdown.html`):**
  - Made registered user names clickable (`?user_id=<uid>`) in both `/admin/pm-activity-register` and `/admin/pm-subscriptions`, opening a single read-only **Tariff Breakdown** panel within the existing workspace with a **Close** button returning cleanly to the register.
  - Uses `get_pm_user_tariff_breakdown()` delegating directly to `get_pm_subscription_state()` / `classify_manager_portfolio()` (zero duplicated tariff calculation logic), displaying each independent client portfolio, properties, registered meter count, municipal account count, Basic/Comprehensive classification, classification reason (including explicit notice if no registered owner is linked yet), full standard tariff, Commercial weighting percentage, actual AIT monthly tariff, and bold Total row.
  - Aligned `pm_admin_activity_register()` to consume `get_pm_subscription_state()["summary"]` so Activity Register, Monthly Subscriptions preview, and Tariff Breakdown always share the exact same anchor and tariff output.
- **Commercial Classification Verification (Bill — Almond & Dale):**
  - Verified under the approved pricing rules (`app/program_billing/pm_pricing.py:classify_manager_portfolio`): a portfolio qualifies for Comprehensive iff any property in that portfolio has `>= 1` registered meter (`bil_meter`) or `>= 1` registered municipal account (`bil_muni_account`), and properties are grouped into independent clients by registered legal owner set (falling back to `unassigned_property:<id>` if a property has no registered owner rows linked yet). Both Almond and Dale qualify as Comprehensive (`75.00` at 100% + `37.50` at 50% = `112.50` tokens) when each has registered meters/municipal accounts and distinct (or unlinked) owner records; the new clickable Tariff Breakdown exposes the exact per-portfolio meter/account counts, owner linkage, and classification reasons live in production.
- **Focused Verification:** `git diff --check` + **12/12 automated tests passed** (`tests/test_pm_monthly_subscription.py` including `test_09_admin_registers_wide_sticky_and_clickable_tariff_breakdown` and `tests/test_interface_refinements.py`) + live Chromium `1440x900` verification confirming `1344px` (`93.3%`) wide workspace on both PM registers, frozen Registered User column on horizontal scroll, accurate `150.00` / `112.50` Tariff Breakdown & Close, and unaffected `672px` Admin Hub width.
**Preserved on HOLD:** Monthly subscription production activation (remains OFF), Franchisee client billing, WhatsApp notifications, ProTrade, BOQ, RCM, and Folder Management.


## Property Management Commercial Growth Incentive (Franchise-Gated) - 6 December 2026

Implemented as one focused update starting from `ceb15541` (**zero new database migrations; production migrations `ait_sub_001` & `ait_sub_002` untouched; monthly subscription activation remains OFF**):
- **Approved Final Pricing Policy (`app/program_pricing.py`, `app/program_billing/pm_pricing.py`, `app/franchisees.py`):**
  - **Supersedes first-client weighting:** Removed first-client 100% / additional-client 50% weighting, billing-anchor priority, and registration-order dependency from tariff calculations while preserving existing DB columns (`anchor_client_key`, `anchor_history_json`) and historical records without migration.
  - **Franchise-gated Commercial qualification:** Commercial discount eligibility is determined automatically and enforced server-side via `app/franchisees.py:get_user_franchise_eligibility()` reusing the existing Franchise registration table (`franchise_registration` / legacy `ait_franchisee_registration` fallback) and central programme eligibility (`system_settings` key `franchise_enabled_billing`). Qualifying for Commercial requires **BOTH**:
    1. An active (Approved, non-suspended) Franchise registration applicable to Property Management (`is_franchise_eligible == True`), AND
    2. At least the configured minimum number of genuine registered independent client portfolios (`qualifying_client_count >= pm_commercial_qualifying_clients`, default `3`).
  - **Ordinary PM users:** Pay **100%** of their combined applicable Basic (`50`) and Comprehensive (`75`) tariffs, irrespective of the number of independent clients managed (1 client: Basic/Comprehensive; 2+ clients: `Standard Multi-Client`, 0% discount).
  - **Qualifying Franchisees:** Receive the configured Commercial discount (`pm_commercial_discount_pct`, default `50%`) across their **entire combined monthly tariff**, including the first client (e.g., 3 clients @ `200.00` combined standard → Ordinary PM user pays **`200.00`**, Qualifying Franchisee pays **`100.00`**, Potential Franchisee margin **`100.00`**; 3 Comprehensive @ `225.00` → **`112.50`**). Uses exact `Decimal` arithmetic with deterministic cent-level residual allocation so `sum(client.ait_charge) == total_ait_charge` for all percentages.
  - **Anti-gaming protection:** Only properties with registered legal owners (`owner_assigned = True`) count toward `qualifying_client_count`. Unassigned properties collapse into a single non-qualifying bucket (`counts_toward_commercial = False`), preserving initial single-property capture while preventing unassigned properties, temporary owner unlinking, or multi-property single-owner portfolios from triggering Commercial.
- **Dynamic Admin Token Tariffs (`/admin/tariffs`, `app/admin/tariff_workspace.py`, `app/admin/general/routes.py`):**
  - Retired `pm_commercial_additional_rate_pct` into `PM_RETIRED_TARIFF_ACTIONS` (historical DB row preserved, hidden from UI and ignored by pricing engine).
  - Added two dynamically seeded `universal_token_tariff` keys (`ON CONFLICT DO NOTHING`, zero migrations): `pm_commercial_qualifying_clients` (**Commercial qualifying client count**, default `3`, min `2`) and `pm_commercial_discount_pct` (**Commercial discount percentage**, default `50%`, `0..100`). Property Management workspace displays the exact 6 settings in order.
- **Subscription Engine & Immutable Snapshots (`app/program_subscriptions.py`):**
  - Changes in Franchise status (activation, suspension, reinstatement, or PM Franchise toggle) or qualifying client count take effect at the **next monthly renewal** only (zero immediate refunds, pro-rata adjustments, or historical snapshot rewrites).
  - Persists `pricing_policy_version = "commercial-growth-incentive-v2-franchise"`, Franchise eligibility flags, `commercial_qualifying_clients`, `commercial_discount_pct`, `combined_standard_tariff`, `commercial_discount_amount`, `actual_ait_deduction`, `potential_franchisee_margin`, and per-client allocations inside `config_snapshot_json` & `portfolio_snapshot_json`.
- **Confidentiality & UI Updates (`templates/program_billing/price.html`, `templates/program_billing/municipal_accounts.html`, `templates/wallet_topup.html`):**
  - Public `/billing/price` displays **Basic and Comprehensive only** (zero Commercial pricing rules, thresholds, discounts, or Franchisee margins), retaining country selector, 1:1 local currency display, and complimentary registration offer.
  - Token Wallet (`/payments/wallet/topup/billing`) restricts Commercial discount, threshold, and potential Franchisee margin details exclusively to eligible Franchisees; ordinary PM users see only their standard classification and tariff.
  - Updated `templates/program_billing/municipal_accounts.html` to remove retired `50% Commercial additional-client rate` wording.
- **Administrative Registers, Tariff Breakdown & Landscape Activity Register Outputs (`templates/admin/_pm_tariff_breakdown.html`, `templates/admin/pm_activity_register.html`, `templates/admin/pm_activity_register_preview.html`, `templates/admin/pm_subscription_control.html`, `app/admin/general/routes.py`):**
  - Updated `_pm_tariff_breakdown.html` to columns `Client | Properties | Meters | Municipal Accounts | Classification | Reason | Standard Tariff | Discount | AIT Charge`, displaying Franchise eligibility & Commercial threshold badges, per-row discount `%`, total discount amount in tokens (not `%`), and removing `Weight` / `Anchor`.
  - Renamed `Reporting Month` → **`Municipal Bill Reporting Month`** and added admin-only **PM Activity Register Output** (**Preview** at `/admin/pm-activity-register/preview`, **Print** in landscape, **PDF Download** at `/admin/pm-activity-register/pdf` via ReportLab `landscape(A4)`, and **Email** at `POST /admin/pm-activity-register/email` via shared `app/utils/mailer.py:send_standard_report_email`), with consistent pastel badges across both registers and outputs.
- **Almond & Dale Classification Investigation (Local DB Read-Only Finding):**
  - Inspected `ait_local_db` without mutating any records: `Dale` (`property_id = 32`) has 0 linked `bil_meter` rows and **1 linked `bil_muni_account` row** (`id = 93`, `account_number = '70134280012'`, `rates_amount = 1538.67`, `arrears_amount = 181261.99`, `owner_address = '19 Dale Road, howardene, durban 4001'`). Under the automatic rule (`meter_count > 0 or account_count > 0`), that linked municipal account classifies Dale as Comprehensive rather than Basic. No records were modified or overridden by property name.
- **Focused Verification:** `git diff --check` + **23/23 PM pricing/subscription/interface tests passed** (`tests/test_pm_commercial_growth_incentive.py` 6/6, `tests/test_pm_monthly_subscription.py` 9/9, `tests/test_interface_refinements.py` 3/3, `tests/test_pm_international_and_refinements.py` 2/2, `tests/test_pm_dynamic_pricing_and_navigation.py` 3/3) + **52/52 server/DB Franchise tests passed** (`tests/test_admin_bridge_franchise_control.py` + `tests/test_franchisee_registration.py` non-adhoc-SSL tests).
**Preserved on HOLD:** Monthly subscription production activation (remains OFF), Franchisee client billing/SOAs, automatic scheduling, WhatsApp notifications, ProTrade, BOQ, RCM, and Folder Management.


## Global AIT Franchisee Client Management - 6 December 2026

Implemented as one focused, programme-independent update starting from `802922c7` (**migration `franchise_client_001` created and locally verified for upgrade, guarded downgrade across all 3 tables, clean downgrade, and re-upgrade; NOT executed in production; monthly subscription activation and Franchisee client billing activation both remain OFF**):
- **Alembic Migration (`migrations/versions/franchise_client_001.py`, branch `franchise_client_billing`):**
  - Independent branch (`down_revision = None`, `branch_labels = ('franchise_client_billing',)`) with strict PostgreSQL preflight checks verifying `user`, `franchise_registration`, `ait_program_subscription`, and `ait_program_subscription_period` exist before applying additive DDL (`SET LOCAL lock_timeout = '5s'`, `statement_timeout = '30s'`).
  - Creates `franchise_client_code_seq`, `franchise_billing_profile`, `franchise_client_account`, and `franchise_client_transaction` (ORM models in `app/models/franchise_client.py`, exported from `app/models/__init__.py`).
  - Enforces strict three-way financial separation (AIT Token Wallet vs Franchisee Client Account vs Programme Debtor Account) and DB-level ownership, programme, and currency isolation via composite FK `(client_account_id, franchisee_user_id, program_slug, currency_code)` referencing `franchise_client_account`.
  - Prevents duplicate monthly postings (`uq_fc_tx_monthly_period_id`, `uq_fc_tx_monthly_period_key`), duplicate payment submissions (`uq_fc_tx_idempotency`), and double reversals (`uq_fc_tx_correction_role`, `uq_fc_tx_correction_group`, mirroring `pm_soa_002`).
  - Guarded `downgrade()` refuses to drop tables if ANY rows exist in `franchise_client_transaction`, `franchise_client_account`, or `franchise_billing_profile`.
  - **Exact production migration command (after deployment & DB backup):** `alembic -c migrations/alembic.ini upgrade franchise_client_001` (rollback when empty: `alembic -c migrations/alembic.ini downgrade franchise_client_billing@base`).
- **Programme-Independent Franchisee Billing Engine (`app/franchise_client_billing.py`, `app/program_subscriptions.py`):**
  - Pluggable `FranchiseProgrammeAdapter` registry integrated initially with Property Management (`billing`), ready for ProTrade (`mechanic`/`protrade`) without duplicating financial accounts, ledgers, payments, SOAs, or reporting.
  - Global activation switch `franchise_client_billing_control` in `system_settings` defaults to **OFF** and records prospective `activated_at` when enabled so reconciliation never generates retrospective charges from periods paid prior to activation.
  - **Paid-period-only lifecycle:** Fail-safe post-commit hook (`_try_post_franchise_client_charges`) runs strictly after AIT Token Wallet subscription debit commits on `is_paid = TRUE` periods (`commencement`, `renewal`, grace settlement, or post-suspension `restoration`). Reads solely from frozen `ait_program_subscription_period.portfolio_snapshot_json` (never recalculates historical tariffs; zero charges during unpaid grace or suspension). Interrupted postings recover cleanly via idempotent `reconcile_missing_franchise_client_charges()`.
  - **Auto-synced Client Register:** Derives clients from registered PM owner portfolios (`owner_assigned = True`) using immutable canonical `client_key` and sequence-generated `account_code` (`FR-xxxx-PM-xxxx`), using collective owner display name for presentation where configured and marking departed portfolios `inactive` while preserving full historical accounts and ledgers.
  - **Payments, Credit Balances, Reversals & Banking Profile:** Append-only immutable payment capture (`eft`, `cash`, `card`, `other`) with `idempotency_key` duplicate submission protection, partial payments, legitimate credit balances, `pm_soa_002`-aligned reversals/replacements, and access-controlled Franchisee banking details redacted from `__repr__` and logs. Never touches `ait_token_wallet` or `bil_tenant_ledger`.
- **Global Franchise Dashboard, Standard Output & Admin Oversight (`app/franchisees.py`, `app/franchise_output.py`, `templates/franchisees/`):**
  - Extended `/franchisees/opportunities` with programme selector and hub areas: **Client Register**, **Client Accounts** (ledger, payment capture, reversal, client contact, banking details shortcut), **Activity Register**, **Financial Summary**, **Output** (`/franchisees/client-output`), and **Close**, preserving all existing ProTrade Franchise functionality unchanged.
  - Individual **Client Statement of Account** reconciles `Opening + Debits - Credits = Closing`, includes Franchisee contact & configured banking details, supports **Preview**, **Print**, **Download PDF** (ReportLab), and duplicate-protected **Email** with editable recipient, and strictly hides Commercial discounts, Franchisee margins, AIT Token Wallet balances, and internal AIT charges.
  - Monthly **Franchisee Financial Summary** distinguishes receivables from cash collected (`Actual Net Cash Position = Payments Received - Actual AIT Subscription Deductions`) and supports Preview/Print/PDF/Email alongside landscape A4 **Activity Register** output.
  - Extended `/admin/franchisees` (`templates/franchisees/index.html`) with read-only **Franchisee Client & Financial Oversight** across all registered Franchisees.
  - Server-side access control blocks ordinary users (`403`), enforces strict cross-Franchisee isolation (`403`), and blocks suspended Franchisees from financial mutations (`403`) while retaining authorised read-only access to historical accounts and SOAs.
- **Focused Verification:** Local Alembic cycle (`upgrade franchise_client_001` → guarded downgrade rejection on billing profile, client account, and transaction → clean downgrade → re-`upgrade franchise_client_001`) + `git diff --check` + **71/71 automated tests passed** (`tests/test_franchise_client_management.py` 4/4, `tests/test_pm_commercial_growth_incentive.py` 6/6, `tests/test_pm_monthly_subscription.py` 9/9, `tests/test_admin_bridge_franchise_control.py` 29/29, `tests/test_franchisee_registration.py` 23/23 non-browser tests).
**Preserved on HOLD:** Monthly subscription activation (remains OFF), Franchisee client billing activation (remains OFF), automatic scheduling, ProTrade pricing changes, BOQ, RCM, Folder Management, and WhatsApp notifications.


## Global User Activity Notification Privacy Hardening - 7 December 2026

Implemented as an urgent global security and privacy fix starting from `ac780242` (**zero database migrations; both monthly subscription activation and Franchisee client billing activation remain OFF**):
- **Root Cause (Server-Side Exposure + Stale Session Leakage + Client Cache/Multi-Tab Persistence):**
  1. `app/admin/user_activity_notifications.py:is_authorised_platform_admin()` previously delegated to `app/utils/roles.py:is_admin()`, which trusted `session["is_admin"]` and `session["role"] == "admin"` (and unverified `user.role`/`user.is_admin`) without re-verifying the authenticated `current_user` against an active entry in `auth_approved_admin`.
  2. Multiple alternate sign-in and session-hydration paths (`/register` existing-user auto-login, `/register/decision`, `/reenrol`, `/adv-math/register`, SACE HOME auth, `/tutor/register`, `/home/teacher/register`, `/bridge` learner branch, and `refresh_bridge_session`) switched `current_user` without clearing prior `session["is_admin"]` / `session["role"]` keys from a previous Admin session in the same browser. Furthermore, `check_admin()`, `login()`, and `refresh_bridge_session()` queried `auth_approved_admin` without checking `active`, and `templates/partials/navbar.html` gated the `Admin` link directly on raw `session` keys.
  3. Consequently, **notification data was exposed through live server responses** (rendered bell/panel/JS in HTML and `200 OK` JSON from `/admin/api/user-activity`) whenever stale admin session keys persisted after account switching, compounded by missing `Cache-Control: private, no-store` on Welcome (`/`) and authenticated HTML responses and client-side JS that ignored `401`/`403` responses without tearing down DOM, `localStorage`, or cross-tab state.
- **Server-Side Authority & Session Hygiene (`app/admin/user_activity_notifications.py`, `app/admin/__init__.py`, `app/admin/general/routes.py`, `app/__init__.py`, `app/auth/session_utils.py`, `app/auth/routes.py`, `app/public/routes.py`, `app/bridge/routes.py`, `app/program_adv_math/routes.py`, `app/program_sace_home/auth.py`, `app/subject_home/routes.py`):**
  - Hardened `is_authorised_platform_admin()` to fail closed and verify on every request that `current_user` is authenticated, matches `session["user_id"]` and `session["email"]` if present, is an active row in `"user"`, and has an **active** row in `auth_approved_admin` (`LOWER(CAST(active AS TEXT)) IN ('1', 'true', 't')`) — never granting access from stale session keys, Franchise registrations (`FR-xxxx`), `auth_subject_admin`, controllers, auditors, or programme roles.
  - Added `clear_auth_session_privileges(session)` and invoked it across `/login`, `/register` existing-user auto-login, `/register/decision`, `/reenrol`, `_complete_signup_and_login`, `/adv-math/register`, SACE HOME auth, `/tutor/register`, and `/home/teacher/register`; cleared stale admin keys in `/bridge` learner branch and `refresh_bridge_session`; added active checks to `check_admin()`, `login()`, and `refresh_bridge_session()`; deleted prior `remember_token` on non-remembered `/login`.
  - Added `Cache-Control: private, no-store, no-cache, must-revalidate, max-age=0`, `Pragma: no-cache`, `Expires: 0`, and `Vary: Cookie` on authenticated HTML/JSON responses, Welcome (`/`), `/logout`, and all `/admin/api/user-activity*` and `/admin/user-activity-notifications` responses (both `200` and `403`).
- **Templates & Client-Side Lifecycle (`templates/partials/navbar.html`, `templates/layout.html`, `templates/partials/admin_activity_notifications.html`, `app/static/js/admin_activity_notifications.js`):**
  - Strictly gated the navbar `Admin` link, notification bell, panel, toast container, and `admin_activity_notifications.js` behind `current_user.is_authenticated and is_platform_admin`; bound `data-admin-actor` to the verified platform admin ID.
  - Scoped `localStorage` cursors by admin actor ID, added `cache: "no-store"` and `redirect: "manual"` on fetches, verified `data.admin_actor`, and implemented immediate `teardownNotifications()` (stopping polling, aborting in-flight fetches, wiping DOM/memory/`localStorage`, and broadcasting `session_ended` across tabs) on Sign Out/Sign In submission, `401`/`403`/redirect/actor-mismatch responses, `BroadcastChannel`/`storage` signals, `pageshow` bfcache restores, and window `focus`.
- **Focused Security & Browser Verification:** `git diff --check` + **9/9 server/security tests passed** (`tests/test_admin_user_activity_notifications.py` covering platform admin, ordinary PM/PT users, active PM Franchisee Bill `FR-0001`, active ProTrade Franchisee Happiness `FR-0002`, programme admins, controllers, auditors, deactivated admins, unauthenticated visitors, stale session flags, Admin logout → Bill login, and `/register` auto-login switch) + **10/10 regression tests passed** (`tests/test_franchise_client_management.py`, `tests/test_pm_commercial_growth_incentive.py`) + **real multi-tab Chromium (Playwright) verification** confirming Admin visibility, instant multi-tab teardown on Sign Out and direct account switch to Bill/Happiness, zero bell/JS/polling/storage for unauthorised users, and `403` + `no-store` on direct endpoint fetches.
**Preserved on HOLD:** Monthly subscription activation (remains OFF), Franchisee client billing activation (remains OFF), PM/PT pricing, Franchisee financial workflows, Token Wallet, Paystack, and notification event recording.


## Global Administrator Access-Control Verification & Hardening - 7 December 2026

Completed platform-wide administrative access-control audit and remediation starting from `26faeef4` (**zero database migrations; monthly subscription activation and Franchisee client billing activation remain OFF; automatic subscription scheduling remains on HOLD**):
- **Confirmed Vulnerabilities Identified & Remediated:**
  1. **Blanket `/admin/billing/*` guard bypass (`app/admin/__init__.py`):** Removed `if request.path.startswith('/admin/billing/') and current_user.is_authenticated: return None`, which previously allowed ANY authenticated user (without even stale admin session flags) to directly access `/admin/billing/tenants` (all tenants platform-wide), `/admin/billing/tenant/soa`, `/admin/billing/ledger`, `/admin/billing/ledger/charge`, `/admin/billing/ledger/payment`, and other billing admin routes. All `/admin/*` routes now pass through `@admin_bp.before_request` enforcing `is_authorised_platform_admin()` (`403` JSON on `/admin/api/*`, `403` on non-GET writes and authenticated tariff probes, `302` redirect to Welcome on GETs, all with `Cache-Control: private, no-store` and `Vary: Cookie`).
  2. **Centralised DB-verified `is_admin()` (`app/utils/roles.py`, `app/admin/user_activity_notifications.py`):** Replaced the stale-session-trusting `app/utils/roles.py:is_admin(user=None)` with delegation to `is_authorised_platform_admin()` / `is_user_authorised_platform_admin(user)` (active `"user"` + active `auth_approved_admin` row in DB). This centrally hardened `admin_bp`, `/admin/franchisees*` (`app/franchisees.py`), `/admin/vouchers`, `/admin/promo-contacts*`, `/admin/bridge_modules_control`, `/admin/billing/tariffs*`, `/admin/retire/pricing`, `/mechanic/admin/pricing`, `/mechanic/admin/vat`, and `/mechanic/admin/boq-preparation`.
  3. **Direct stale-session admin checks removed:** Replaced remaining raw `session.get("is_admin") or session.get("role") == "admin"` checks with `is_authorised_platform_admin()` in `app/payments/pricing_review.py` (`/payments/pricing/review`), `app/payments/routes.py` (`/payments/pricing`, `/payments/pricing/base`), `app/admin/security/routes.py` (communication logs, Paystack logs, global pricing, SACE engagement history), `app/admin/programs/home/routes.py` & `app/admin/programs/reading/routes.py` (learner registers, email updates, certificate resend/preview), `app/admin/programs/loss/routes.py`, `app/admin/loss/routes.py`, `app/subject_loss/routes.py`, and `app/admin_general/routes.py`.
  4. **Unauthenticated maintenance/diagnostic routes locked down:** Guarded `/fix-sace`, `/_debug/routes` (`app/public/routes.py`), `/__routes`, and `/__blueprints` (`app/__init__.py`) with `is_authorised_platform_admin()` (`403` for unauthorised callers).
- **Historical Exposure Assessment:** Prior to `26faeef4`, any user carrying stale `session["is_admin"]` / `session["role"]` flags could access all `is_admin()`- and session-guarded admin endpoints, and prior to this commit any authenticated user could directly reach `/admin/billing/*` (excluding tariff sub-routes which checked `is_admin()`). Existing DB access tables (`visit_log`, `site_hit`) execute in `before_request` without recording HTTP status codes, methods, query strings, or response bodies, and local `ait_local_db` only holds a historical snapshot through `2026-09-15` (showing zero `/admin/*` hits for Bill `uid=521` in that snapshot, while recording historical `/admin/billing/*` hits for `uid=462` in June 2026). Live production access logs after `2026-09-15` are not accessible locally, so historical exposure in production cannot be ruled out from available records alone. No historical logs were modified or deleted.
- **Focused Verification:** `git diff --check` + **34/34 automated tests passed** (`tests/test_global_admin_access_control.py` 2/2 testing 9 unauthorised personas × 41 GET + 17 POST admin endpoints with zero DB mutations + Platform Admin & Bill authorised access; `tests/test_admin_user_activity_notifications.py` 9/9; `tests/test_franchise_client_management.py` 4/4; `tests/test_pm_commercial_growth_incentive.py` 6/6; `tests/test_pm_monthly_subscription.py` 9/9; `tests/test_admin_bridge_franchise_control.py` 4/4).
**Preserved on HOLD:** Monthly subscription activation (remains OFF), Franchisee client billing activation (remains OFF), automatic subscription scheduling, PM/PT pricing, Franchisee financial workflows, Token Wallet, Paystack, Folder Management, BOQ, and RCM.


## Final Security Investigation & Global Security Audit Logging - 7 December 2026

Completed starting from `9e96edca` (**zero database migrations required; monthly subscription activation and Franchisee client billing activation remain OFF; automatic subscription scheduling remains on HOLD**):
- **Historical User 462 Read-Only Local Snapshot Investigation:**
  - Confirmed `user_id = 462` does not exist in `"user"`, `user_enrollment`, `bil_property`, `ait_token_wallet`, `user_roles`, `lca_run`, `mech_shops`, or `core_audit_event` in the local snapshot (`ait_local_db`, logs covering `2025-11-14` to `2026-09-15`).
  - Confirmed all **876** `visit_log` / `site_hit` entries for `user_id = 462` (`2026-05-30 16:59:20` to `2026-06-07 08:16:30`) originated exclusively from `ip_hash = 12ca17b49af22894` (`sha256("127.0.0.1")[:16]`, localhost loopback) on the same Windows Chrome (`148.0.0.0`/`149.0.0.0`) development host shared with `user_id = 1` (approved admin) and `user_id = 521` (Bill).
  - Confirmed chronological navigation flowed directly through the historical June 2026 PM interface (`/payments/start` → `/payments/success` → `/dashboard/info/billing` → `/billing/dashboard` → `/billing/property/7/hub` → `/admin/billing/ledger` [32], `/admin/admin/billing/metsoa` [18], `/admin/billing/tenant/soa` [19], `/admin/readings/*`), matching the legacy PM routing that originally prompted the now-removed `/admin/billing/` bypass. No historical logs were altered or deleted; production remains to be checked independently by the platform owner via provided read-only SQL queries.
- **Global Security Audit Logging (`app/admin/security_audit.py`, `app/__init__.py`, `app/admin/__init__.py`, `app/auth/routes.py`):**
  - Reused existing `core_audit_event` with `entity_type = 'ait_security_audit'` (zero schema migration; preserves `ix_core_audit_event_action`, `ix_core_audit_event_created_at`, and all pre-existing `ait_user_activity` / historical records without duplicating live admin notifications).
  - Runs in `@app.after_request` to record actual final HTTP response status codes alongside `timestamp`, `request_ref`, `user_id`, `programme`, parameter-normalised `route`, `http_method`, `http_status`, `auth_outcome` (`allowed` / `denied` / `failed`), `event_category`, DB-verified `verified_admin`, `stale_admin_flag`, and privacy-preserving 16-char SHA-256 `ip_hash`.
  - Distinguishes failed HTTP `200` logins and unauthorised `302` redirects (`auth_outcome = 'denied'`) from genuine authorised access, detects stale admin session flags, ignores ordinary page navigation and routine authorised `200` notification polling, strictly excludes credentials/tokens/cookies/bodies/query strings/raw IPs/bank details, and fails safely via savepoint isolation without ever interrupting transactions.
- **Admin Security Workspace — Security Audit Log & Output (`app/admin/security/routes.py`, `templates/admin/security/dashboard.html`, `templates/admin/security/audit_log.html`, `templates/admin/security/audit_log_preview.html`):**
  - Extended `/admin/security` with the **Security Audit Log** tile and `/admin/security/audit-log` (+ `/preview` and landscape A4 ReportLab `/pdf`), restricted strictly to active DB-verified platform administrators (`Cache-Control: private, no-store`).
  - Supports filtering by Date From/To, User ID, Programme, Security Event, Authorisation Outcome, and HTTP Status, newest-first pagination, View Register, Preview, Print, Download PDF, Close, and Back.
- **Legacy Fixture Update & Focused Verification:**
  - Updated `tests/test_pm_admin_landing.py` isolated AST fixture to verify the real DB-backed `auth_approved_admin` guard (including rejecting an ordinary authenticated user carrying stale admin session flags) without weakening production security.
  - `git diff --check` clean + **28/28 focused tests passed** (`tests/test_global_security_audit_logging.py` 3/3, `tests/test_pm_admin_landing.py` 4/4 incl. Chromium check, `tests/test_global_admin_access_control.py` 2/2, `tests/test_admin_user_activity_notifications.py` 9/9, `tests/test_franchise_client_management.py` 4/4, `tests/test_pm_commercial_growth_incentive.py` 6/6).
**Preserved on HOLD:** Monthly subscription activation (remains OFF), Franchisee client billing activation (remains OFF), automatic subscription scheduling, PM/PT pricing, Franchisee financial workflows, Token Wallet, Paystack, Folder Management, BOQ, and RCM.


## PM Automatic Monthly Subscription Scheduling - 7 December 2026

Completed automatic daily scheduling preparation for Property Management monthly subscriptions starting from `14439e4a` (**zero database migrations; both `pm_monthly_subscription_control` and `franchise_client_billing_control` activation switches remain OFF; zero paid infrastructure provisioned**):
- **Shared Idempotent Scheduling Engine (`app/program_subscriptions.py`):**
  - Reused the existing global subscription engine (`run_pm_monthly_subscription_sweep`) across scheduled cron triggers (`POST /payments/internal/cron/pm-subscriptions`), CLI (`flask run-pm-subscriptions [--dry-run]`), and Admin manual execution (**Run Due Renewals Now** and **Dry Run Preview**).
  - Target daily execution schedule: **00:15 SAST** (**22:15 UTC on the preceding day**, cron expression `15 22 * * *`).
  - Added non-blocking PostgreSQL session advisory lock (`pg_try_advisory_lock(hashtextextended('ait_pm_monthly_subscription_sweep', 0))`, with thread-lock fallback) so overlapping scheduled and manual runs cleanly return `outcome = 'already_running'` (`skipped_due_to_lock = True`) with zero duplicate deductions.
  - Added read-only `dry_run=True` preview mode (works safely while activation is OFF or ON with zero wallet, subscription, period, or Franchisee client-ledger mutations).
  - Integrated post-sweep idempotent Franchisee client charge reconciliation (`reconcile_missing_franchise_client_charges(program_slug='billing')`), respecting `franchise_client_billing_control` (OFF by default) and safely recovering any interrupted post-activation paid-period client postings without duplicates.
  - Recorded compact latest-run status JSON (`<= 250` chars, fitting `system_settings.value VARCHAR(255)` with zero schema change) under `pm_monthly_subscription_schedule_status` and added `get_pm_scheduling_status()`.
- **Cron Endpoint, CLI & Admin Monitoring (`app/payments/routes.py`, `app/cli.py`, `app/__init__.py`, `app/admin/general/routes.py`, `templates/admin/pm_subscription_control.html`):**
  - Updated `POST /payments/internal/cron/pm-subscriptions` (secret-authenticated via `X-AIT-Cron-Secret` against `AIT_SUBSCRIPTION_CRON_SECRET >= 16` chars; returns `503` unconfigured, `403` invalid, `200` valid, never echoes secrets) to accept optional `?dry_run=1` / `{"dry_run": true}` and set `Cache-Control: private, no-store, max-age=0` on all responses.
  - Added `--dry-run` flag to `flask run-pm-subscriptions`.
  - Extended `/admin/pm-subscriptions` with the concise **Automatic Daily Scheduling & Execution Status** card (verifiable cron secret status, SAST/UTC schedule, Franchisee client billing switch status, last execution timestamp/trigger/outcome, examined, renewed, insufficient/grace/suspended counts, Franchisee charges reconciled, and error indicator) plus a safe **Dry Run Preview** button alongside **Run Due Renewals Now**.
- **Focused Verification:** `git diff --check` clean + **25/25 focused tests passed** (`tests/test_pm_subscription_scheduling.py` 6/6, `tests/test_pm_monthly_subscription.py` 9/9, `tests/test_pm_commercial_growth_incentive.py` 6/6, `tests/test_franchise_client_management.py` 4/4).
**Preserved on HOLD:** Live monthly subscription activation (OFF), live Franchisee client billing activation (OFF), paid Render Cron Job provisioning (pending platform owner choice between \$0 scheduled HTTPS trigger vs ~\$1/mo Render Cron Job), ProTrade pricing, Folder Management, BOQ, RCM, and Paystack settlement.


## Native Render Cron Job & Approved Infrastructure Architecture - 7 December 2026

Recorded approved production infrastructure decisions and finalized native Render Cron Job readiness starting from `dd454a46` (**zero database migrations; both `pm_monthly_subscription_control` and `franchise_client_billing_control` remain OFF**):
- **Approved Production Infrastructure Stack:**
  - **Render Web Service** — application processing.
  - **Render PostgreSQL** — structured data and financial records.
  - **Render Cron Job (`ait-subscription-scheduler`)** — automatic subscription processing (approved; do NOT introduce GitHub Actions or external scheduling providers for subscription processing).
  - **Cloudflare R2** — preferred long-term document and file storage architecture.
  - **GitHub** — source code and version control.
  - **Paystack** — payment processing.
  - **Zoho** — email delivery.
- **Native Render Cron Job (`ait-subscription-scheduler`):**
  - Service type: Render Native Python **Cron Job** (Starter instance, `512 MB RAM / 0.5 CPU`, minimum **USD \$1.00/month**).
  - Repository / Branch: `Ait-Platform/ait_platform`, branch `main`.
  - Build command: `pip install -r requirements.txt` (Playwright/Chromium and persistent disk NOT required).
  - Execution command: `flask run-pm-subscriptions` (currently executes PM processing only; exits `0` cleanly when disabled/completed and exits `1` if `errors > 0` so Render alerts on failures).
  - Schedule: `15 22 * * *` (daily **22:15 UTC** = **00:15 SAST**).
  - Minimum required environment variables: `DATABASE_URL` (Render PostgreSQL Internal Database URL), `FLASK_APP=wsgi:app` (enforces `create_app(operator_mode=True)` so zero boot-time migrations or DDL repairs run), `FLASK_DEBUG=0` (overrides repo `.flaskenv`), `SECRET_KEY` (shared with Web Service), and `PYTHON_VERSION` (matching Web Service). `AIT_SUBSCRIPTION_CRON_SECRET`, Paystack, R2, Zoho, and Playwright env vars are NOT required.
  - Multi-programme extensibility: `app/program_subscriptions.py` is already structured per-`(user_id, program_slug)` with `ACTIVE_SUBSCRIPTION_PROGRAMMES`; when ProTrade or other programmes are later authorised, the same single `ait-subscription-scheduler` Cron Job can orchestrate all authorised programmes with zero additional paid Render Cron Job services.
  - Admin monitoring (`templates/admin/pm_subscription_control.html`, `app/program_subscriptions.py`): displays `Native Render Cron (ait-subscription-scheduler): flask run-pm-subscriptions`, renders CLI runs as **Native CLI (Render Cron)**, and displays `HTTP Cron Endpoint: Disabled (Native CLI)` cleanly when `AIT_SUBSCRIPTION_CRON_SECRET` is omitted.
- **Cloudflare R2 & Render Persistent Disk (Approved Long-Term Policy — ON HOLD):**
  - **Cloudflare R2** is the preferred long-term document and file storage architecture for AIT.
  - The remaining Render persistent disk will ONLY be removed after a separate dedicated review confirms that:
    1. All required files have been migrated.
    2. Existing documents remain accessible.
    3. File privacy and access controls are preserved.
    4. No active application functionality depends on the persistent disk.
    5. Necessary backups and recovery procedures are available.
  - R2 migration and persistent disk removal remain strictly **ON HOLD**; no files were migrated or deleted.
**Preserved on HOLD:** Live PM monthly subscription activation (OFF), live Franchisee client billing activation (OFF), comprehensive PM regression (awaits production scheduler setup & verification), R2 migration & persistent disk removal, ProTrade pricing, Folder Management, BOQ, RCM, and Paystack settlement.


## Confirmed Production Checkpoint & Comprehensive PM Regression - 7 December 2026

Completed starting from `49d5c6b7` (**zero database migrations; both `pm_monthly_subscription_control` and `franchise_client_billing_control` remain OFF; stopped before commercial activation**):

### 1. Confirmed Production Scheduler Checkpoint
The platform owner has configured and verified the native Render Cron Job in production:
- **Service:** `ait-subscription-scheduler` (`Python 3.13.4`, Region: Oregon [US West], Compute: `0.5 CPU / 512 MB RAM`).
- **Command & Schedule:** `flask run-pm-subscriptions` at `15 22 * * *` (daily **00:15 SAST** / **22:15 UTC**).
- **Verified Production Manual Execution:** **7 December 2026, 11:56:38 SAST** — Outcome: `Skipped — Activation OFF`, Errors: `0`, Token deductions: `0`, Franchisee charges: `0`, existing wallet balance unchanged. Independently checked in **Admin Hub → PM Monthly Subscriptions → Automatic Daily Scheduling & Execution Status**.
- **Activation Protection:** Both **PM Monthly Subscription Activation** and **Franchisee Client Billing Activation** remain **OFF**.
- **Remaining Production Check:** Confirm the first unattended overnight `00:15 SAST` (`22:15 UTC`) execution before any commercial activation decision.

### 2. Permanent Regression Testing Policy
- **During development:** Run focused tests relevant to the changes plus directly affected shared-component tests; avoid repeatedly running unrelated programme tests; commit and push completed, verified development stages.
- **At programme completion:** Run the comprehensive regression for that programme, include all shared components used by that programme, and run compatibility smoke tests for other affected programmes.
- **Before major platform releases:** Run the comprehensive platform-wide regression.
- **Reusable test groups (avoid unnecessary test duplication):**
  - **Group A — Property Management:** Properties, owners & collective names, geo/international (`test_geo_ref_*`), leases/addenda/renewals (`test_pm_lease_*`), tenants/debtors/ledgers/SOAs (`test_pm_soa_*`, `test_pm_debtor_*`), meters/readings/municipal accounts/reconciliation/METSOA/arrangements/outputs (`test_pm_utilities_*`, `test_pm_municipal_*`, `test_pm_metsoa_*`, `test_pm_reading_*`, `test_pm_tariff_*`), hub & navigation.
  - **Group B — Commercial Billing & Subscriptions:** `test_pm_monthly_subscription.py`, `test_pm_subscription_scheduling.py`, `test_pm_dynamic_pricing_and_navigation.py`, and shared wallet/tariff verification.
  - **Group C — Franchisee:** `test_franchisee_registration.py`, `test_franchise_client_management.py`, `test_pm_commercial_growth_incentive.py`, `test_admin_bridge_franchise_control.py`.
  - **Group D — Shared Platform:** `test_global_admin_access_control.py`, `test_admin_user_activity_notifications.py`, `test_global_security_audit_logging.py`, `test_pm_admin_landing.py`, `test_pm_admin_template_paths.py`, `test_part3_admin_styling_and_pm_nav.py`, `test_interface_refinements.py`, `test_contact_email_security.py`, `test_password_reset_email_security.py`, `test_request_log_redaction.py`, `test_debug_sendmail_removed.py`, `test_home_operator_startup.py`, `test_home_logging_security.py`.
  - **Group E — ProTrade Compatibility (smoke):** Enrollment, shop register, unified price lists, debtor foundation, mechanic quotes, quote/invoice register, BOQ catalogue, document tokens, output, Paystack security.
  - **Group F — Other Programme Compatibility (smoke):** BudgetCash bridge/wallet/output/Paystack, LOSS email security, SACE/Reading shared entry checks.
- **Environment rule:** Local PostgreSQL PM suites (`test_pm_lease_*`, `test_pm_soa_*`, `test_pm_utilities_*`, `test_pm_metsoa_*`) require `PM_LEASE_TEST_DATABASE_URL` pointing to `localhost/ait_local_db` (all runs strictly isolated in `pg_temp`, zero live/production mutations).

### 3. Permanent Shared Commercial Architecture (Standard for Future AIT Programmes)
- **3.1 Global Token Wallet:** One global wallet per registered user (`ait_token_wallet`), one authoritative token transaction ledger (`ait_token_transaction`), shared token purchases & payment processing, Decimal-safe (`NUMERIC(12,2)`) calculations, no separate programme-specific wallets, central Admin tariff management (`universal_token_tariff` / `universal_signup_bonus`), preserving programme and transaction references for reporting.
- **3.2 Shared Subscription Engine (`app/program_subscriptions.py`):** All future subscription-based programmes must reuse the existing subscription architecture supporting programme-specific tariffs, independent programme activation controls, authorised complimentary registration tokens, monthly subscription periods, automatic token deductions, renewal reminders, insufficient balance handling, grace periods, read-only restrictions after grace expiry, automatic restoration following sufficient verified top-up, immutable subscription & tariff snapshots, duplicate deduction protection, financial transaction integrity, and Admin monitoring/reporting. Programme-specific rules belong in adapters & configuration rather than duplicating the engine. PM (`billing`) is the first implemented programme; other programmes must never be activated without explicit platform owner approval.
- **3.3 Shared Automatic Scheduler:** Maintain one native Render Cron Job (`ait-subscription-scheduler`) for AIT subscription processing. Future programmes reuse this scheduler via authorised programme dispatch without creating separate paid Cron Jobs unless technically necessary and explicitly approved, preserving independent activation controls, execution reporting, and failure isolation.
- **3.4 Global Franchisee Architecture:** Reuse existing Franchisee registration, approval, and programme eligibility (`franchise_registration` + programme switches) so one registered Franchisee can participate in multiple authorised programmes without duplicate registration. Each programme independently defines eligible client identity, standard tariff, commercial qualification threshold, commercial discount, and activity measurements. Commercial benefits require valid, active, approved Franchisee eligibility for that programme; commercial discount rules remain confidential to authorised Franchisees and platform administrators.
- **3.5 Shared Franchisee Client Management (`app/franchise_client_billing.py`):** Future programmes reuse Client Register, Client Accounts, Activity Register, Financial Summary, Output, Banking Details, payment recording, SOAs, outstanding balances, Preview/Print/PDF/Email, and Admin oversight with strict user/programme/client isolation and strict 3-way financial separation: (1) AIT Token Wallet transactions, (2) Franchisee client financial transactions, and (3) programme-specific operational financial records. Franchisees collect client payments independently; AIT deducts applicable subscription tokens from the Franchisee's wallet; no unnecessary commission payout or duplicate payment-processing architecture.
- **3.6 Programme-Specific Commercial Rules:**
  - **Property Management (implemented, activation OFF):** Independent registered owner portfolios determine client identity; Basic (50) and Comprehensive (75) classifications; approved PM Commercial Growth Incentive (`3+` qualifying clients + active PM Franchisee → 50% discount on combined standard tariff).
  - **ProTrade (future implementation — ON HOLD):** Independent business clients determine commercial client identity; proposed monthly subscription model covering multiple quotations, invoices, and statements rather than per-document charges; activity monitoring for management/reporting without arbitrary extra service charges; reuses shared wallet, subscription engine, scheduler, and Franchisee Client Management. Final PT tariffs and classifications require separate approval before implementation.

### 4. Comprehensive PM Regression Outcome & Defect Corrected
- **Genuine Production Defect Identified & Corrected (`app/program_billing/municipal_accounts.py`):**
  - `page()` called `utilities_activation_impact(current_user.id, property_id, session=db.session)` without importing `current_user` at module scope (only locally inside `may_review_unassigned`/`lookup`), causing `NameError: name 'current_user' is not defined` on municipal account page renders and validation re-renders.
  - Added top-level `from flask_login import current_user`, removed redundant local imports, and guarded `utilities_activation_impact` inside a savepoint (`begin_nested()`) so production pricing impact renders reliably while isolated fixtures without tariff tables degrade safely.
  - Re-verification across core municipal accounts, utilities capture, readings, reconciliation, METSOA, and exceptions jumped from failing on account render to **179/200 passing** (remaining 21 are obsolete submenu/harness assertions).
- **Obsolete Test Harnesses Updated (zero valid assertions weakened):**
  - `tests/test_pm_admin_template_paths.py`, `tests/test_pm_tariff_management.py`, `tests/test_pm_municipal_arrangements.py`, `tests/test_pm_admin_landing.py`: aligned isolated parent/child fixtures with DB-verified `auth_approved_admin` hardening (`14439e4a`) and read-only `SAVEPOINT` emissions (`test_pm_tariff_management.py` `31/31` PASS; 12 municipal tariff suites `99/109` unique tests PASS).
  - `tests/test_pm_property_management.py`, `tests/test_part3_admin_styling_and_pm_nav.py`: enabled `app.geo_service` resolution inside isolated package stubs and aligned PM Hub tile order (`Utilities Hub` before `Ledger Hub`) and single-menu navigation.
  - `tests/test_pm_international_and_refinements.py`, `tests/test_interface_refinements.py`: reset cached `g._login_user` between test clients (`2/2` and `3/3` PASS) and aligned non-admin POST `/admin/tariffs` expectation with stricter `403`.
- **Preserved on HOLD:** Production PM Monthly Billing Activation (**OFF**), Franchisee Client Billing Activation (**OFF**), PT commercial redesign, BOQ, RCM, Folder Management, Cloudflare R2 migration, Render persistent disk removal, historical security log investigations, and new programme development.


## PM Regression Closure & Clean Test Baseline - 7 December 2026

Completed starting from `645b193a` (**zero database migrations; both `pm_monthly_subscription_control` and `franchise_client_billing_control` remain OFF; stopped before commercial activation**):

### 1. Standardised Local Test Environment & Prerequisite Rules
- **PostgreSQL (`PM_LEASE_TEST_DATABASE_URL`):** All local PostgreSQL suites MUST run strictly against `localhost` / `127.0.0.1` database `ait_local_db` using session-scoped `pg_temp` tables (never staging or production). `scripts/run_regression.py` automatically resolves `PM_LEASE_TEST_DATABASE_URL` (falling back to `.env` `DATABASE_URL`) and aborts with exit code `2` if the resolved host is non-local or the database is not `ait_local_db`.
- **Node.js (23 PM JavaScript UI `.cjs` scripts):** Resolved with zero new installations or production dependencies by auto-detecting Playwright's bundled runtime at `.venv/Lib/site-packages/playwright/driver/node.exe` (`Node.js v24.15.0`) whenever `node` is absent from system `PATH`. All **23 / 23** `.cjs` UI tests now execute and pass in ~1.3s.
- **WeasyPrint (Windows GTK3 Environmental Blocker):** Local Windows Python lacks native GTK3/Pango/Cairo DLLs (`weasyprint_available = False`), while WSL Ubuntu (`/usr/bin/python3`) does not have `weasyprint` installed and Docker Desktop daemon is not running. Production runs Linux on Render where WeasyPrint GTK3 libraries are installed natively; **do not alter production PDF architecture**. Affected Windows tests (`test_pm_lease_kit_viewer.py` non-ReportLab kit PDFs, `test_pm_metsoa_bulk.py` 1 PDF, `test_protrade_document_tokens.py` 1 PDF) must be verified on Linux/Render (or Linux container with `libpango-1.0-0 libharfbuzz0b libpangoft2-1.0-0 libcairo2` + `weasyprint`) using `python scripts/run_regression.py --files tests/test_pm_lease_kit_viewer.py tests/test_pm_metsoa_bulk.py tests/test_protrade_document_tokens.py`.

### 2. Permanent Multi-Group Regression Runner (`scripts/run_regression.py`)
- Executes Groups **A–F** independently or combined, deduplicating inherited `unittest.TestCase` methods (honouring explicit `load_tests` and otherwise running only `test_*` methods declared directly on classes defined in each module, with `pytest` fallback for standalone function tests).
- Reports prerequisite status, formally tracked superseded suites, separate **Unique / Passed / Failed / Skipped / Blocked / Duration** columns per group, optional `--json` report export, and non-zero exit on any active failure or blocked test.
- Standard commands:
  - List groups & files: `.venv\Scripts\python.exe scripts\run_regression.py --list`
  - Commercial Billing + Franchisee + Shared Platform: `.venv\Scripts\python.exe scripts\run_regression.py --groups B C D --workers 2`
  - Full Property Management (Group A): `.venv\Scripts\python.exe scripts\run_regression.py --groups A --workers 2`
  - Targeted files: `.venv\Scripts\python.exe scripts\run_regression.py --files tests\test_pm_monthly_subscription.py tests\test_pm_subscription_scheduling.py`
  - Full platform baseline: `.venv\Scripts\python.exe scripts\run_regression.py --groups all --workers 2`

### 3. Superseded Legacy Test Suites (Formally Retired, Preserved for History)
- `tests/test_part4a_pm_wallet_and_utilities_tokens.py` (Group B, legacy per-action PM utilities token charges — retired in favour of monthly subscriptions). **Replacement coverage:** `tests/test_pm_monthly_subscription.py`, `tests/test_pm_subscription_scheduling.py`, `tests/test_pm_commercial_growth_incentive.py`.
- `tests/test_part4b_lease_and_soa_tokens.py` (Group B, legacy per-action PM lease/SOA token charges — retired in favour of monthly subscriptions). **Replacement coverage:** `tests/test_pm_monthly_subscription.py`, `tests/test_pm_subscription_scheduling.py`.
- `tests/test_pm_folder_diagnostics.py` (Group A, 4 skipped tests — explicitly marked `@unittest.skip('Temporary diagnostics belong to the retired picker; no longer loaded by PM')`).

### 4. Genuine Application Defect Fixed & Test Baseline Cleanup
- **Genuine Production Defect Fixed (`app/program_billing/lease_management.py`):**
  - `render_pm_template()` called `get_pm_subscription_state(current_user.id, evaluate_due=False, session=db.session)` inside `try ... except Exception:` without a nested savepoint (`begin_nested()`). Any SQL error inside that optional subscription-banner lookup (such as a partial schema or transient DB error) poisoned the outer PostgreSQL transaction with `SQLSTATE 25P02` (`InFailedSqlTransaction`), causing subsequent queries (including `require_pm_user()`) to fail with `503 Service Unavailable — Property Management access could not be verified`.
  - Wrapped the optional `get_pm_subscription_state()` lookup in `with db.session.begin_nested():` (when supported by `db.session`), immediately resolving 11 failing tests across `test_pm_live_refinements_part5.py` (5/5 PASS), `test_pm_lessor_rep_and_debtor_code.py` (3/3 PASS), and `test_pm_lease_terminology_and_owner_sync.py` (3/3 PASS) while protecting production transactions.
- **Confirmed `municipal_accounts.py` Fix:** Verified `test_pm_municipal_accounts.py` **33/33 PASS** and `test_pm_account_corrections.py` **5/5 PASS** + `test_pm_account_existing_meter.py` **8/8 PASS**.
- **Clean Deduplicated Baseline Across Groups A–F:**
  - **Group B — Commercial Billing:** **33 / 33 PASS**, 0 FAIL, 0 SKIP, 0 BLOCKED (`44.9s`; updated obsolete pricing/registration assertions in `part2`, `part3`, `part4`, `public_pages_and_registration` against approved commercial rules).
  - **Group C — Franchisee:** **39 / 39 PASS**, 0 FAIL, 0 SKIP, 0 BLOCKED (`39.5s`).
  - **Group D — Shared Platform:** **114 / 114 PASS**, 0 FAIL, 0 SKIP, 0 BLOCKED (`46.5s`; fixed synthetic AST/stub drift in `test_auth_bridge_redirects.py`, `test_startup_enrollment_preservation.py`, `test_startup_lazy_imports.py`).
  - **Group A — Property Management:** **1,063 / 1,300 PASS**, 233 FAIL, 4 SKIP (retired picker diagnostics), 0 BLOCKED (`23/23` JS UI tests PASS; all active core PM flows — municipal accounts, tariffs, sewerage discharge, METSOA surcharges/substitutes, registration country persistence, live refinements Part 5, lessor representative/debtor codes, lease SC/addendum persistence, bank register, lease standard — PASS; remaining 233 failures are fully classified across newly un-skipped historical Stage-2 owner/lease worktree suites, obsolete pre-6-tile/pre-Ledger-Hub/pre-sewerage UI assertions, isolated synthetic stub drift, and 4 Windows WeasyPrint GTK3 PDF checks — zero unexplained failures and zero genuine application defects).
  - **Group E — PT Compatibility:** **88 / 104 PASS**, 16 FAIL, 0 SKIP, 0 BLOCKED (`71.7s`; fixed `test_protrade_pricing.py` admin guard; remaining 16 are 1 Windows WeasyPrint GTK3 blocker in `test_protrade_document_tokens.py` + 15 verified pre-existing PT UI/fixture items — zero PM regressions).
  - **Group F — Other Programmes:** **54 / 68 PASS**, 14 FAIL, 0 SKIP, 0 BLOCKED (`11.8s`; fixed `test_budget_bridge_and_wallet.py` 11/11, `test_budget_output_and_navigation.py` 11/11, `test_sace_entry.py` 4/4, LOSS 28/28; remaining 14 are verified pre-existing Reading viewer CSS border checks in `test_reading_application_viewer.py` — zero PM regressions).
- **Preserved on HOLD:** Production PM Monthly Billing Activation (**OFF**), Franchisee Client Billing Activation (**OFF**), first unattended overnight `00:15 SAST` Render Cron verification, PT commercial redesign, BOQ, RCM, Folder Management, Cloudflare R2 migration, Render persistent disk removal, and Paystack/Zoho changes.


## MAR Edit Reconciliation Cross-Month Statement Date Correction - 8 December 2026

Completed starting from `d78311cd` (**zero database migrations; both billing activation switches remain OFF**):
- **Cross-Month Statement Date Editing (`app/program_billing/utilities_capture.py`):**
  - Removed the artificial `old['period'] != values['period']` HTTP `409` block in `save_statement()`, allowing legitimate statement date corrections across billing months in **Edit Reconciliation** (e.g., correcting a mistakenly captured `2026-12-07` statement to `2026-11-30`).
  - Automatically updates `bil_municipal_statement.period` (`statement_date.strftime('%Y-%m')`) while updating the existing record in place (`WHERE id = :r`), preserving the record ID, `account_id`, amounts (`arrears`, `balance`, `due`), `due_date`, optimistic-lock `version` increment, `bil_utilities_capture_audit` trail, and append-only `bil_muni_payment` payment history.
  - Retained duplicate `(account_id, period)` validation (`409` on edit conflict plus PostgreSQL unique constraint) and confirmed **View Register** (`statements(p)`) and **Output** (`utilities_output.py` / `metro_reconciliation`) immediately reflect the corrected date and billing month.
- **Focused MAR Verification (`39/39 PASS` via `scripts/run_regression.py`):**
  - `tests/test_pm_utilities_capture.py` (`12/12`), `tests/test_pm_reconciliation_payments.py` (`10/10`), `tests/test_pm_mar_layout.py` (`5/5`), `tests/test_pm_mar_bulk_review.py` (`1/1`), `tests/test_pm_utilities_output.py` (`11/11`).


## PM Regression Test Suite Cleanup & Clean Baseline - 8 December 2026

Completed starting from `8438607a` (**zero application feature changes, zero database migrations, both production billing activation switches remain OFF; PT and other programme cleanup remain ON HOLD**):

### 1. Exact Reconciliation & Files Removed (`36` files deleted via `git rm`; NO archive folders — Git history provides full recovery)
- **Group A — `34` genuinely obsolete/superseded PM test files removed (`214` retired tests: `169` prior failures, `41` redundant/historical-stage passes, `4` retired picker skips):**
  - **Retired picker / folder diagnostics (1 file):** `tests/test_pm_folder_diagnostics.py` (4 skipped retired picker diagnostics).
  - **Historical pre-6-tile navigation & layout (2 files):** `tests/test_pm_navigation.py`, `tests/test_pm_soa_navigation.py` (retired 5-item nav bar and pre-Ledger-Hub SOA nav).
  - **Historical Stage-2 owner config (1 file):** `tests/test_pm_owner_config.py` (superseded pre-GA owner feature-flag setup).
  - **Retired pre-Core-Lease / pre-Kit-Viewer / Stage 1–5 lease workflow, inline Part A, Word/HTML certificate, banking diagnostics, and migration-lineage suites (28 files):** `tests/test_pm_lease_viewer.py`, `tests/test_pm_lease_presentation.py`, `tests/test_pm_lease_user_journey.py`, `tests/test_pm_lease_final_verification.py`, `tests/test_pm_lease_simplified.py`, `tests/test_pm_lease_form1.py`, `tests/test_pm_lease_first_save.py`, `tests/test_pm_lease_menu_links.py`, `tests/test_pm_lease_navigation_pages.py`, `tests/test_pm_lease_live_preview.py`, `tests/test_pm_lease_part5_offline.py`, `tests/test_pm_lease_parties_structured.py`, `tests/test_pm_lease_parties_simplified.py`, `tests/test_pm_lease_database_workflow.py`, `tests/test_pm_lease_owner_reuse.py`, `tests/test_pm_approved_certificate.py`, `tests/test_pm_html_certificate.py`, `tests/test_pm_lease_capture_sections.py`, `tests/test_pm_lease_kit.py`, `tests/test_pm_lease_html_architecture.py`, `tests/test_pm_lease_final_signatures.py`, `tests/test_pm_lease_banking_diagnostics.py`, `tests/test_pm_lease_banking_selection.py`, `tests/test_pm_bank_id_generation.py`, `tests/test_pm_lease_workflow.py`, `tests/test_pm_lease_migration_lineage.py`, `tests/test_pm_soa_migration_command.py`, `tests/test_pm_model_compatibility.py`.
  - **Retired inline-Part-A multi-tenant / register fixtures (2 files — active passing subclasses `test_pm_tenant_002_address.py` and `test_pm_lease_tenant_page_selection.py` cleanly decoupled onto `test_pm_lease_snapshot.py`):** `tests/test_pm_lease_multiple_tenants.py`, `tests/test_pm_parties_tenant_register.py`.
- **Group B — `2` superseded legacy per-action token test files removed (`65` retired tests):**
  - `tests/test_part4a_pm_wallet_and_utilities_tokens.py`, `tests/test_part4b_lease_and_soa_tokens.py` (per-action PM utilities/lease/SOA token deductions retired in favour of monthly subscriptions).
- **Retained base-fixture / active files reconciled (`20` obsolete historical-stage test methods pruned inside `7` retained files; `44` valid tests updated for isolated synthetic stubs or current approved behaviour — zero valid active tests removed):**
  - Pruned obsolete historical-stage methods only (retaining base fixtures and all valid active tests): `test_pm_property_lease_master.py` (`−8`), `test_pm_lease_premises_offline.py` (`−4`), `test_pm_lease_foundation.py` (`−3`), `test_pm_lease_history.py` (`−2`), `test_pm_owner_operations.py` (`−1`), `test_pm_property_management.py` (`−1`), `test_pm_utilities_statements.py` (`−1`).
  - Fixed valid retained tests for stale isolated stubs / approved UI & policy changes: `test_pm_lease_kit_viewer.py` (missing `lease_clause_index` stub), `test_pm_lease_lessee_persistence.py` & `test_pm_lease_addendum_pdf.py` (`lease_property_units` stub + debtor code display), `test_pm_lease_amounts_offline.py` (`lease_property_banking` stub), `test_pm_lease_document_actions.py` (`existing_property_accounts` & `scalar` stubs), `test_pm_lease_property_payments.py` (`pm_bank_register_002` + historical allocation flag setup without affecting `test_pm_bank_edit.py`/`test_pm_bank_register.py`), `test_pm_lease_snapshot.py` (`Lease Hub` heading & `_core_master` pinning), `test_pm_central_utilities_output.py` (`portfolio_context` stub), `test_pm_soa_display.py` & `test_pm_soa_recent.py` (current Ledger Hub buttons & empty-state wording), `test_pm_metsoa_setup_safety.py` (7-item Utilities submenu & graceful invalid-month fallback), `test_pm_tariff_authority.py` (DB `CHECK` constraint atomic rollback trigger), `test_pm_municipal_metsoa.py` (`S05` tier, verified sewerage discharge contract, Output link), `test_pm_metsoa_explicit_selection.py` (Output link + PDF endpoint), `test_pm_metsoa_allocation.py` / `test_pm_metsoa_schedule_b.py` / `test_pm_metsoa_estimate_policy.py` / `test_pm_metsoa_report_status.py` (commit `44948560` retired HTTP `use_current_tariffs` checkbox while preserving `build()` + template/PDF verification), `test_pm_municipal_arrangements.py` (`db` binding in AST `utilities_hub`), `test_pm_annual_tariff_activation.py` (hidden Verified row check), `test_pm_accounts_hub.py` (duplicate-meter validation trigger), `test_pm_meter_reading_filter.py` (visible alert locator + `item_id=99`), `test_pm_linked_meters_output.py` (`showDirectoryPicker` init, 9-row folder register, Output PDF route matcher), `test_pm_output_save_period.py` (`AITDirectories.get` write-permission mock).
- **Temporary regression artifacts removed:** Deleted temporary root output `tmp_muni_test_result.txt` and temporary PM regression logs/folders under `tmp/` (`lease-final-verification`, `lease-user-journey`, and 16 `tmp/pm_*.txt` logs). Preserved and enhanced permanent `scripts/run_regression.py` (`SUPERSEDED_SUITES` cleared; added `SERIAL_PDF_SUITES` so Playwright Chromium METSOA PDF suites run sequentially under `--workers > 1` without contending on `metsoa_pdf_capacity.browser_slot()`).

### 2. Replacement Test Coverage
- **Property Management Navigation & 6-Tile Hub:** `test_pm_dashboard_routing.py`, `test_pm_hub_refinements_and_collective_owner.py`, `test_pm_property_management.py`, `test_part3_admin_styling_and_pm_nav.py`.
- **Owners & Collective Names:** `test_pm_owner_operations.py`, `test_pm_owner_identity_regressions.py`, `test_pm_hub_refinements_and_collective_owner.py`, `test_pm_lease_terminology_and_owner_sync.py`.
- **Standard Core Lease, Lease Kit Viewer, Data Capture, Premises/Units, Amounts, Parties, Addenda, Signed Copies & Bank Register:** `test_pm_lease_standard.py`, `test_pm_lease_core_master.py`, `test_pm_lease_kit_viewer.py`, `test_pm_lease_document_actions.py`, `test_pm_lease_lessee_persistence.py`, `test_pm_lease_premises_simple.py`, `test_pm_lease_amounts_simple.py`, `test_pm_lease_amounts_offline.py`, `test_pm_lease_period_offline.py`, `test_pm_lease_cover_review.py`, `test_pm_lease_addendum_pdf.py`, `test_pm_lease_addendum_workspace.py`, `test_pm_lease_history.py`, `test_pm_lease_property_payments.py`, `test_pm_bank_register.py`, `test_pm_bank_edit.py`, `test_pm_live_refinements_part5.py`, `test_pm_lessor_rep_and_debtor_code.py`.
- **Tenants, Ledger Hub & SOA:** `test_pm_soa_recent.py`, `test_pm_soa_display.py`, `test_pm_soa_posting.py`, `test_pm_soa_finalisation.py`, `test_pm_debtor_register.py`, `test_pm_month_end_workflow.py`, `test_pm_tenant_002_address.py`, `test_pm_lease_tenant_page_selection.py`.
- **Monthly Subscriptions & Commercial Pricing (replacing retired `test_part4a`/`test_part4b`):** `test_pm_monthly_subscription.py`, `test_pm_subscription_scheduling.py`, `test_pm_dynamic_pricing_and_navigation.py`, `test_pm_pricing_redesign_part2.py`, `test_pm_pricing_redesign_part3.py`, `test_pm_pricing_redesign_part4.py`, `test_pm_commercial_growth_incentive.py`.
- **Local Folder Storage:** `test_pm_directory_register.py`, `test_pm_linked_meters_output.py`, `test_pm_output_save_period.py`, plus all 23 Node.js `.cjs` UI tests.

### 3. Final Active Test Inventory (`scripts/run_regression.py --list`)
| Group | Files | Composition | Status |
|---|---|---|---|
| **A — PM** | `183` | `160` Python, `23` JS (`.cjs`) | Active — Cleaned Baseline |
| **B — Commercial Billing** | `7` | `7` Python | Active — Cleaned Baseline |
| **C — Franchisee** | `4` | `4` Python | Active — Cleaned Baseline |
| **D — Shared Platform** | `16` | `16` Python | Active — Cleaned Baseline |
| **E — PT Compatibility** | `14` | `14` Python | ON HOLD |
| **F — Other Programmes** | `6` | `6` Python | ON HOLD |
| **Superseded Legacy Suites** | `0` | — | Permanently retired to Git history |

### 4. Final Cleaned Regression Results (`scripts/run_regression.py`)
- **Full Run (`--groups A B C D --workers 2`) + Targeted Post-Fix Re-Verification (`5` files: `test_pm_lease_property_payments.py`, `test_pm_bank_edit.py`, `test_pm_bank_register.py`, `test_pm_metsoa_historical_reports.py`, `test_pm_metsoa_bulk.py` — `17/17 PASS`):**
  - **Group A — PM:** **`1,067 / 1,067` PASS**, `0` FAIL, `0` SKIP, `0` BLOCKED (`183` files; `23/23` JS UI tests PASS; exact reconciliation: `1,300` prior baseline + `1` MAR test in `8438607a` − `214` deleted in 34 files − `20` pruned in 7 retained files = `1,067`).
  - **Group B — Commercial Billing:** **`33 / 33` PASS**, `0` FAIL, `0` SKIP, `0` BLOCKED (`7` files, `40.4s`).
  - **Group C — Franchisee:** **`39 / 39` PASS**, `0` FAIL, `0` SKIP, `0` BLOCKED (`4` files, `33.0s`).
  - **Group D — Shared Platform:** **`114 / 114` PASS**, `0` FAIL, `0` SKIP, `0` BLOCKED (`16` files, `39.8s`).
  - **Combined Active PM + Commercial + Franchisee + Shared Total:** **`1,253 / 1,253` PASS**, `0` FAIL, `0` SKIP, `0` BLOCKED.

### 5. Outstanding Environmental Limitations
- **WeasyPrint GTK3 on Windows:** Native GTK3/Pango/Cairo libraries are unavailable on Windows development hosts (`scripts/run_regression.py` auto-detects and reports `WeasyPrint=UNAVAILABLE (Windows GTK3)`). **Group A (PM) has zero WeasyPrint failures** (PM PDFs use Playwright Chromium and ReportLab/PyPDF). The sole Windows WeasyPrint GTK3 blocker in the repository is `tests/test_protrade_document_tokens.py` (Group E — ON HOLD).
- **Playwright Chromium Single-Slot METSOA PDF Lock:** `app/program_billing/metsoa_pdf_capacity.py:browser_slot()` enforces a single concurrent Chromium PDF render slot across workers. `scripts/run_regression.py` now automatically runs `SERIAL_PDF_SUITES` sequentially even under `--workers > 1` so local regression runs never encounter false `503` contention.

### 6. Permanent Test Suite Maintenance Policy
1. **Retire obsolete tests immediately upon intentional architecture/workflow retirement:** When a feature, pricing model, route, or UI layout is formally superseded, delete the obsolete test file (or obsolete method inside a shared fixture file) in the same change set and ensure active replacement coverage passes.
2. **No archive directories for dead tests:** Never create `tests/archive/` or keep permanently failing/skipped legacy suites in the active tree; rely on Git history (`git log -- <path>`) for historical recovery.
3. **Never delete valid tests merely because they fail:** Investigate every failure honestly; separate genuine application bugs from stale synthetic stubs or formally retired workflows before making any test edit.
4. **Preserve shared base fixtures cleanly:** Before deleting any test file, check reverse imports across `tests/` and decouple active subclasses onto a retained base fixture.
5. **Use `scripts/run_regression.py` as the permanent single runner:** Always run focused suites during development (`--files ...`), programme + shared groups (`--groups A B C D --workers 2`) at programme completion, and keep local PostgreSQL (`localhost/ait_local_db`) strictly isolated via `pg_temp`.


## ProTrade Monthly Subscriptions & Franchisee Integration — Stage 1 Complete - 8 December 2026

Completed starting from `2a039af5` (**no production migrations executed; both PT billing activation switches remain OFF; PM remains closed and unchanged**):
- **Retired Obsolete Unguarded Debug Routes (`app/program_mechanic/routes.py`):**
  - Permanently removed `/mechanic/debug_graham`, `/mechanic/fix_quotes`, and `/mechanic/fix_wallet`. Verified absent from `mechanic_bp` URL map and returning `404` for both unauthenticated and authenticated requests (GET and POST).
- **Independent Business Identity Migration (`migrations/versions/protrade_business_identity_023.py`):**
  - Additive, non-destructive PostgreSQL migration (online guard + lock/statement timeouts; **not executed on production**) creating `protrade_business` (`id`, `user_id`, `business_name`, `registration_number`, `tax_number`, `contact_email`, `contact_phone`, `is_archived`, `created_at`, `updated_at`) and nullable `mech_shops.business_id` FK (`ON DELETE RESTRICT`).
  - Performs a conservative 1-to-1 backfill for every existing `mech_shops` row without auto-merging similar business names, preserving every existing shop, debtor, quote, invoice, SOA, and financial record untouched.
  - Guarded `downgrade()` refuses destructive rollback if any `protrade_business` groups multiple shops.
  - Zero-downtime compatibility: `ProTradeBusiness` added to `app/models/mechanic.py`; `mech_shops.business_id` is read/written only when `business_identity_schema_ready()` detects migration `023`, so existing deployments and pre-migration schemas continue running cleanly without `UndefinedColumn` errors.
- **Stage 1 Classification & Shop Grouping (`app/program_mechanic/pt_pricing.py`, `app/program_mechanic/routes.py`, `templates/program_mechanic/dashboard.html`):**
  - Canonical `program_slug = 'mechanic'` (matching `auth_subject`, `franchise_enabled_mechanic`, and `universal_signup_bonus`).
  - Reuses shared `TierTariffConfig` & `TierTariffConfig.allocate_commercial_charges()` (`app/program_pricing.py`) and `get_user_franchise_eligibility()` (`app/franchisees.py`) — zero duplicate wallet, discount, or Franchisee logic.
  - Independent business grouping: multiple trades or branches explicitly linked to the same `protrade_business` count as **1 independent client**; unrelated businesses with similar names stay separate; debtors never count as subscription clients; strict `user_id` isolation enforced on shop-to-business linking.
  - **Active BOQ Comprehensive rule:** Comprehensive (`75` tokens/month default) is determined strictly by **active BOQ functionality** (at least one active shop under the business with `trade == 'boq'`), **not** historical BOQ quotes or documents; non-BOQ businesses classify as Basic (`50` tokens/month default).
  - Exact Decimal Franchisee Commercial Growth Incentive verified for all 7 approved portfolio examples (`1 Basic -> 50`, `2 Basic -> 100`, `3 Basic -> 75`, `2 Basic + 1 Comprehensive -> 87.50`, `3 Comprehensive -> 112.50`, `4 Basic -> 100`, `100 Basic -> 2,500`), with ordinary users and suspended/disabled Franchisees paying `100%`.
  - Shop Setup modal (`dashboard.html`) and `onboarding_process()` support explicitly registering a brand-new independent business (even in an already-used trade) or linking an additional trade/branch to an existing owned business without altering legacy shop edit flows.
- **Approved for Stage 3 (not yet implemented):** `protrade_subscription_documents_024.py` (widening `protrade_document` for `tokens = 0, token_transaction_id = NULL` subscription-mode SOAs and BOQ sections).
- **Focused Stage 1 Verification (`19/19 PASS` via `scripts/run_regression.py`):**
  - `tests/test_protrade_business_identity.py` (`8/8 PASS`), `tests/test_protrade_shop_register.py` (`5/5 PASS`), `tests/test_pm_commercial_growth_incentive.py` (`6/6 PASS`).


## ProTrade Monthly Subscriptions & Franchisee Integration — Stage 2 Complete - 8 December 2026

Completed starting from `d1b50002` (**no production migrations executed; both PT billing activation switches remain OFF; PM remains closed and unchanged; Paystack settlement unchanged**):

### 1. Stage 1 Hardening & Production Migration Procedure (`migrations/versions/protrade_business_identity_023.py`, `app/models/mechanic.py`)
- Added database-level enforcement preventing cross-user business linking:
  - Composite unique constraint `uq_protrade_business_id_user` on `protrade_business(id, user_id)`.
  - Composite foreign key `fk_mech_shops_business_same_user` on `mech_shops(business_id, user_id) -> protrade_business(id, user_id) ON DELETE RESTRICT` (blocks cross-user SQL `UPDATE`/`INSERT` and referenced business deletes with PostgreSQL `IntegrityError`, while permitting nullable `business_id`).
- Verified in isolated PostgreSQL tests (`tests/test_protrade_business_identity.py` `11/11 PASS`): full `upgrade -> guarded downgrade -> re-upgrade` cycle, database-level `IntegrityError` blocking cross-user linking, controlled regrouping & ungrouping of existing shops preserving all debtors/quotes, and pre/post-migration zero-downtime compatibility.
- **Production Migration Command (DO NOT RUN UNTIL AUTHORISED):**
  - Command: `flask db upgrade protrade_business_identity_023`
  - Prerequisites:
    1. Verified PostgreSQL backup/snapshot of production database prior to execution.
    2. Confirm `flask db current` is at `protrade_output_email_022`.
    3. Deploy application code containing zero-downtime `business_identity_schema_ready()` guards first.
    4. Execute online against verified PostgreSQL (migration enforces `SET LOCAL lock_timeout = '5s'` and `SET LOCAL statement_timeout = '30s'`).
    5. Confirm post-upgrade 1-to-1 backfill parity (`SELECT COUNT(*) FROM mech_shops WHERE business_id IS NULL` = `0`) and zero lost shop/debtor/document records.

### 2. Shared Pricing Registry & Central Admin Tariffs (`app/program_pricing.py`, `app/program_mechanic/pt_pricing.py`, `app/admin/tariff_workspace.py`, `app/admin/general/routes.py`)
- Generalised `ProgrammePricingDefinition` and `load_programme_tier_config()` to support per-programme action keys while keeping `active_programme_pricing_slugs() == ("billing",)` truthful while PT monthly subscription activation remains OFF.
- Registered ProTrade (`program_slug='mechanic'`, label `ProTrade`) in `app/program_pricing.py` and connected `pt_pricing.py` directly to `load_programme_tier_config('mechanic')` (single source of truth; added `resolve_pt_local_currency()` using `ref_country_currency` + `user_enrollment` independent of `subject_country_price`).
- Extended central Admin Tariffs (`/admin/tariffs?programme=mechanic`) displaying **ProTrade** with editable central settings:
  - Complimentary registration tokens: `50` (`universal_signup_bonus`, `program_slug='mechanic'`)
  - Basic monthly tariff: `50` (`pt_basic_monthly_tokens`)
  - Comprehensive monthly tariff: `75` (`pt_comprehensive_monthly_tokens`)
  - Franchisee qualifying clients: `3` (`pt_commercial_qualifying_clients`, unit `Clients`, min `2`)
  - Franchisee commercial discount: `50%` (`pt_commercial_discount_pct`, unit `%`, range `0–100`)
  - Minimum token purchase: `50` (`pt_minimum_topup_tokens`, unit `Tokens`, min `1`)
- Preserved legacy audited `protrade` transaction tariffs (`quote`, `invoice`, `soa`, `boq_section`) read-only inside the ProTrade Admin Tariffs workspace until authorised commercial activation.

### 3. ProTrade Public Pages, Simplified Registration, Bridge Routing & Wallet
- **About (`templates/program_mechanic/about.html`, `templates/program_mechanic/help_modal.html`):** Replaced outdated mechanic/vehicle-only and AI license-disk intake descriptions with ProTrade following PM's four pastel-coloured functional sections (**Business and Shop Management**, **Trade-specific Price Lists and Quotations**, **Invoices and Statements of Account**, **Multi-trade Bill of Quantities (BOQ)**).
- **Pricing (`templates/program_mechanic/price.html`, `app/program_mechanic/routes.py:price_page`, `app/protrade_pricing.py`):** Implemented PM's two-card layout (**Basic — 50 tokens monthly**, **Comprehensive — 75 tokens monthly**) retrieving all prices dynamically from central Admin Tariffs with 1:1 country/local currency switching, zero Franchisee discount disclosure, and a clear pre-activation disclosure distinguishing proposed monthly tariffs from currently applicable transaction charges (`protrade_prices.tokens`) so unlimited usage is never advertised as already active.
- **Simplified Registration & Direct Bridge Routing (`app/auth/pricing_helpers.py`, `app/services/users.py`, `app/auth/routes.py`, `templates/auth/register.html`, `app/bridge/routes.py`):**
  - Free ProTrade registration (full name, email, password, country selection persisted via `activate_pt_enrollment()` to `user_enrollment`).
  - `50` complimentary starting tokens, centrally configurable via Admin Tariffs (`universal_signup_bonus`), granted strictly once via `grant_once_registration_complimentary_tokens()` — existing AIT users receive zero duplicate complimentary tokens.
  - Removed obsolete once-off registration pricing and hardcoded `100`-token references for ProTrade.
  - Bridge routes active ProTrade enrollments directly to `/mechanic/dashboard` while preserving pending-enrollment lock protection.
- **Wallet (`app/payments/routes.py`, `templates/wallet_topup.html`):** Aligned `/payments/wallet/topup/mechanic` and `/payments/wallet/checkout` with PM's Wallet & Tokens design: global `AitTokenWallet`, unified transaction ledger (`build_wallet_ledger_statement()`), 1:1 local currency display (`resolve_pt_local_currency()`), and dynamic minimum top-up validation (`pt_minimum_topup_tokens`, default `50`), with server-side quote scaling and Paystack settlement left untouched.

### 4. Focused Stage 1 & Stage 2 Verification (`70/70 PASS` via `scripts/run_regression.py`)
- `tests/test_protrade_business_identity.py` (`11/11 PASS`)
- `tests/test_protrade_stage2_public_tariffs_wallet.py` (`5/5 PASS`, registered in `GROUP_E_FILES`)
- `tests/test_protrade_shop_register.py` (`5/5 PASS`), `tests/test_protrade_paystack_security.py` (`7/7 PASS`), `tests/test_protrade_enrollment.py` (`3/3 PASS`)
- Directly affected shared/PM suites: `tests/test_interface_refinements.py` (`3/3`), `tests/test_pm_pricing_redesign_part2.py` (`3/3`), `tests/test_pm_public_pages_and_registration.py` (`5/5`), `tests/test_pm_dynamic_pricing_and_navigation.py` (`3/3`), `tests/test_pm_registration_country_persistence.py` (`4/4`), `tests/test_pm_commercial_growth_incentive.py` (`6/6`), `tests/test_pm_international_and_refinements.py` (`2/2`), `tests/test_auth_bridge_redirects.py` (`13/13`).
- **HOLD:** Stopping after Stage 2 awaiting platform owner authorisation before Stage 3.


## ProTrade Monthly Subscriptions & Franchisee Integration — Stage 3 Complete - 8 December 2026

Completed starting from `67b30403` (**no production migrations executed; both PT billing activation switches remain OFF; PM activation settings and functionality unchanged; Paystack gateway & settlement logic unchanged; Franchisee Client Management integration and automatic scheduler dispatch remain for Stages 4 and 5**):

### 1. Generalised Shared Subscription Engine & ProTrade Adapter (`app/program_subscriptions.py`)
- Generalised the existing shared monthly subscription engine using `ProgrammeSubscriptionAdapter` (`register_subscription_adapter`, `get_subscription_adapter`) with zero parallel subscription engine, reusing global `AitTokenWallet`, `ait_token_transaction`, `ait_program_subscription`, `ait_program_subscription_period`, exact `Decimal` arithmetic, `FOR UPDATE` row locks, and DB uniqueness guards.
- Registered canonical programme slugs:
  - `billing` — **Property Management** (`pm_monthly_subscription_control`, 100% preserved behaviour, interfaces, transaction descriptions, and Franchisee post-commit hook).
  - `mechanic` — **ProTrade** (`pt_monthly_subscription_control`, defaults to **OFF**, independent of PM activation).
- Implemented full PT subscription lifecycle via the shared engine:
  - First qualifying independent business triggers commencement when PT activation is ON (`commence_pt_subscription_on_first_business()` wired post-commit in `onboarding_process()`).
  - Dynamic Admin tariffs (`Basic` 50 / `Comprehensive` 75 tokens monthly; eligible Franchisees with 3+ independent businesses receive configured discount on entire combined tariff; ordinary users pay 100%).
  - Existing PT operators commence prospectively when activated (never backdated, zero retrospective or pro-rata charges).
  - Calendar-month anniversary renewals (with 29/30/31 and leap-year clamping preserving `anniversary_day`), 7-day advance renewal reminder, 7-day grace period, server-enforced read-only suspension after grace expiry, and automatic restoration after sufficient verified wallet top-up (1 prospective cycle, re-anchored `anniversary_day`, zero arrears).
  - Portfolio/classification changes apply prospectively at the next renewal only.
  - Activation guard (`pt_subscription_schema_ready`) refuses turning PT monthly billing ON unless both shared subscription tables (`ait_sub_001`/`ait_sub_002`) and `protrade_subscription_documents_024` are applied.

### 2. Approved Document Migration (`migrations/versions/protrade_subscription_documents_024.py`, `app/models/mechanic.py`)
- Additive, non-destructive PostgreSQL migration (`down_revision = 'protrade_business_identity_023'`, online guard + `lock_timeout='5s'` / `statement_timeout='30s'`; **not executed on production**):
  - Alters `protrade_document.token_transaction_id` to `nullable=True` (retaining `UNIQUE` for non-NULL paid wallet transaction IDs).
  - Updates `ck_protrade_document_charge` to enforce `kind IN ('quote','invoice','soa','boq_section') AND ((tokens > 0 AND token_transaction_id IS NOT NULL) OR (tokens = 0 AND token_transaction_id IS NULL))`.
  - Preserves all historical paid documents, wallet transactions, immutable snapshots, PDF records, and the `protrade_document_immutable` trigger untouched.
  - Guarded `downgrade()` refuses rollback if any subscription-covered (`tokens = 0` or `token_transaction_id IS NULL`) document exists.
- **Production Migration Commands (DO NOT RUN UNTIL AUTHORISED — IN EXACT ORDER):**
  1. Confirm verified PostgreSQL production backup/snapshot and deploy Stage 3 application code first.
  2. Confirm `flask db current` is at `protrade_output_email_022`.
  3. Run independent business identity migration:
     `flask db upgrade protrade_business_identity_023`
  4. Run subscription-covered documents migration:
     `flask db upgrade protrade_subscription_documents_024`
  5. Post-upgrade checks:
     - `SELECT COUNT(*) FROM mech_shops WHERE business_id IS NULL` -> `0`
     - Confirm `protrade_document.token_transaction_id` is nullable and `ck_protrade_document_charge` permits `(tokens = 0, token_transaction_id IS NULL)` while preserving every historical paid row.

### 3. Retirement of All Six Legacy Transaction Charging Locations & Transition Safety (`app/protrade_documents.py`, `app/program_mechanic/routes.py`, `app/protrade_statements.py`)
- Gated all six charging sites cleanly behind `pt_activity_covered_by_subscription()`:
  1. Non-mechanic quotations (`boq-quote:*`, `kind='quote'`)
  2. Mechanic quotations (`mechanic-quote:*`, `kind='quote'`)
  3. Invoice conversion (`invoice:*`, `kind='invoice'`)
  4. Debtor Statements of Account (`soa:*`, `kind='soa'`)
  5. BOQ sections and complete BOQ output (`boq-section:*`, `kind='boq_section'` — preserving `require_paid_sections` integrity)
  6. Legacy Debtors Schedule (`POST /mechanic/generate_debtors_schedule`)
- When PT activation is **ON**: zero separate token deductions (`ProTradeDocument` stored with `tokens = 0, token_transaction_id = NULL`, duplicate key protection and immutable snapshots preserved).
- When PT activation is **OFF**: retains exact legacy transaction-based charging (`10`/`25`/`generate_schedule` tokens).
- **No-Double-Charging Transition Guard:** `pt_activity_covered_by_subscription()` also checks `has_active_paid_subscription_coverage()` (`ait_program_subscription_period` with `is_paid = TRUE` covering `today`), ensuring a user who already paid for a monthly subscription period is never double-charged per transaction if PT activation is subsequently toggled OFF before that paid period expires.

### 4. Server-Side Suspension Protection, Wallet & Dashboard Presentation, and Restoration Hook
- Added `@mechanic_bp.before_request` (`enforce_pt_subscription_readonly_guard()`) in `app/program_mechanic/routes.py` plus `SubscriptionSuspended` (`HTTP 402`) enforcement inside `charge_document()` and `statement_page()` (`app/protrade_statements.py`):
  - Existing records, document Output previews/PDFs, Wallet, and token purchases remain accessible (`GET`).
  - Operational data creation and modification (`POST/PUT/PATCH/DELETE`) are strictly blocked server-side during suspension (`402` JSON for API calls; warning flash + redirect to `/payments/wallet/topup/mechanic` for browser forms).
- Updated `/payments/wallet/topup/mechanic` (`app/payments/routes.py`, `templates/wallet_topup.html`) and `/mechanic/dashboard` (`templates/program_mechanic/dashboard.html`) following PM's Wallet & subscription status presentation (classification, applicable monthly tariff, renewal date, status badge, shortfall/grace/suspended/7-day renewal notices without duplication).
- Reused the verified post-commit top-up restoration hook (`try_restore_subscription_after_topup` called from `app/payments/paystack.py` for both `billing_topup` and `mechanic_topup`, without modifying Paystack gateway or settlement logic).

### 5. Focused Stage 3 & PM Compatibility Verification (`58/58 PASS` via `scripts/run_regression.py`)
- `tests/test_protrade_stage3_subscriptions.py` (`5/5 PASS`, registered in `GROUP_E_FILES`)
- `tests/test_protrade_business_identity.py` (`11/11 PASS`), `tests/test_protrade_stage2_public_tariffs_wallet.py` (`5/5 PASS`), `tests/test_protrade_shop_register.py` (`5/5 PASS`), `tests/test_protrade_paystack_security.py` (`7/7 PASS`)
- PM & Franchisee compatibility: `tests/test_pm_monthly_subscription.py` (`9/9 PASS`), `tests/test_pm_subscription_scheduling.py` (`6/6 PASS`), `tests/test_pm_commercial_growth_incentive.py` (`6/6 PASS`), `tests/test_franchise_client_management.py` (`4/4 PASS`).
- **HOLD:** Stopping after Stage 3 awaiting platform owner authorisation before Stage 4 (Franchisee Client Management integration).


## ProTrade Monthly Subscriptions & Franchisee Integration — Stage 4 Complete - 9 December 2026

Completed starting from `7b74c8c4` (**no database migrations added or executed; no production financial mutations; both PT billing activation switches remain OFF (`pt_monthly_subscription_control` OFF, `pt_franchise_client_billing_control` OFF); PM activation settings and Franchisee compatibility preserved; Stage 5 Activity Register redesign and Stage 6 scheduler integration remain on HOLD**):

### 1. ProTrade `FranchiseProgrammeAdapter` & Independent Activation Control (`app/franchise_client_billing.py`, `app/program_subscriptions.py`)
- Registered ProTrade under canonical programme slug `mechanic` (`program_label="ProTrade"`, `code_prefix="PT"`) using the existing `FranchiseProgrammeAdapter` — zero parallel tables or financial engines, reusing `franchise_client_account`, `franchise_client_transaction`, `franchise_billing_profile`, and `franchise_registration`.
- **Independent Business Client Identity Guard:** `_pt_list_portfolios()` derives PT Franchisee clients exclusively from permanent `protrade_business` identities (`pt-biz:<id>`), grouping multiple shops and trades under a single independent business client while excluding shop debtors. Both `_pt_list_portfolios()` and `post_franchise_client_charges_for_period()` explicitly exclude temporary pre-migration `pt-shop:<id>` identifiers so permanent financial client accounts are never created from temporary shop IDs.
- **Independent PT Franchisee Client Billing Control (Default OFF):**
  - Generalised activation control helpers per programme (`get_programme_franchise_client_billing_control`, `is_programme_franchise_client_billing_enabled`, `set_programme_franchise_client_billing_enabled`) with explicit PT wrappers (`get_pt_franchise_client_billing_control`, `is_pt_franchise_client_billing_enabled`, `set_pt_franchise_client_billing_enabled`) stored under `pt_franchise_client_billing_control`, completely independent of PM's `franchise_client_billing_control`.
  - Updated `post_franchise_client_charges_for_period()` and `reconcile_missing_franchise_client_charges()` to evaluate the activation switch for the period's own `program_slug`, preventing unpaid grace/suspension charges, duplicate postings, and retrospective charges across toggles.
  - Enabled `post_franchise_charges=True` on the ProTrade `ProgrammeSubscriptionAdapter` in `app/program_subscriptions.py` (safe no-op while `pt_franchise_client_billing_control` is OFF) and made `pt_pricing` imports in `app/program_subscriptions.py` lazy so isolated Franchisee registration tests remain decoupled from `app.program_mechanic.routes`.
- Updated `authorised_franchise_programmes_for_user()` to expose `client_billing_supported: True` for `mechanic` and added `get_authorised_client_account()` + `pt_business_identity_schema_ready()`.

### 2. Programme Isolation Across Shared Franchisee Routes & Output (`app/franchisees.py`, `app/franchise_output.py`)
- Removed all hardcoded `'billing'` (PM) assumptions from:
  - `POST /franchisees/clients/<account_id>/payment` (resolves programme from the authorised account; rejects cross-programme mismatch with `403`).
  - `POST /franchisees/clients/<account_id>/reverse/<tx_id>` (resolves programme from the authorised account; validates `expected_account_id` to prevent cross-account/cross-programme reversals with `403`).
  - `POST /franchisees/clients/<account_id>/contact` (resolves programme from the authorised account).
  - `POST /franchisees/billing-profile` (validates requested/authorised programme instead of hardcoding `'billing'`, allowing PT-only Franchisees to save Banking Details cleanly).
  - `GET/POST /franchisees/client-output` (resolves programme dynamically, enforces `expected_program_slug` on `build_client_soa`, binds signed preview tokens to `program_slug`, and enforces user + programme isolation).
- Extended shared Franchisee Output (`app/franchise_output.py`, `templates/franchisees/client_output.html`, `templates/franchisees/_client_register_document.html`) to support all four outputs with Preview, Print, ReportLab PDF, and duplicate-protected Email:
  1. Individual Client Statement of Account (`soa`, showing Franchisee banking details with strict confidentiality — zero AIT deductions, commercial discounts, or Franchisee margins).
  2. Monthly Franchisee Financial Summary (`financial_summary`).
  3. Franchisee Client Register (`client_register`, `render_franchise_client_register_pdf`).
  4. Preserved existing ProTrade Client Activity Report (`activity_register` for `mechanic` via `activity_document.html` + `render_pt_legacy_activity_pdf`, with legacy `/franchisees/output` retained intact until Stage 5 redesign).

### 3. Six-Tile ProTrade Franchisee Dashboard (`templates/franchisees/opportunities.html`)
- Aligned ProTrade (`selected_programme == 'mechanic'` when `franchise_client_001` schema is ready) with the established PM six-tile layout: **Client Register**, **Client Accounts**, **Activity Register**, **Financial Summary**, **Output**, and **Available Franchise Programmes**, retaining the Programme Switcher, Franchisee Register, Banking Details, and Back navigation.
- Added `#franchise-pt-client-register` displaying Client Code, Business Name, Associated Shops & Trades, Basic/Comprehensive Classification, Standard Monthly Tariff, Contact Info, Account Balance, and Status.
- Preserved PM's Client Register, Client Accounts, Activity Register, Financial Summary, Output, and isolated pre-migration fallback cleanly.

### 4. Focused Stage 4 & Shared Franchisee Verification (`59/59 PASS` via `scripts/run_regression.py`)
- `tests/test_protrade_stage4_franchisee.py` (`4/4 PASS`, registered in `GROUP_E_FILES`): verifies independent business identity (`pt-biz:*`), multi-shop/multi-trade single-client grouping, debtor exclusion, pre-migration `pt-shop:*` exclusion, independent PM/PT activation controls (both OFF by default, zero retrospective/grace/duplicate charges), ALL 6 approved Financial Summary examples (`2 Basic: 100/100/0`, `3 Basic: 150/75/75`, `2 Basic + 1 Comprehensive: 175/87.50/87.50`, `3 Comprehensive: 225/112.50/112.50`, `10 Basic: 500/250/250`, `100 Basic: 5000/2500/2500`) plus ordinary-user & dynamic-tariff checks, full/partial/credit payments & append-only reversals, PT-only Banking Details save, strictly confidential PT Client SOA + Client Register + Financial Summary + preserved PT Activity Output (Preview/PDF/Email), programme switching, cross-Franchisee `403`, cross-programme `403`, and suspended read-only vs write `403`.
- Shared Franchisee & PM/PT compatibility: `tests/test_franchise_client_management.py` (`4/4 PASS`), `tests/test_franchisee_registration.py` (`25/25 PASS`), `tests/test_admin_bridge_franchise_control.py` (`4/4 PASS`), `tests/test_pm_commercial_growth_incentive.py` (`6/6 PASS`), `tests/test_protrade_stage3_subscriptions.py` (`5/5 PASS`), `tests/test_protrade_business_identity.py` (`11/11 PASS`).
- **HOLD:** Stopping after Stage 4 awaiting platform owner authorisation before Stage 5 (PT monthly Activity Register redesign and Admin monitoring).


## ProTrade Monthly Subscriptions & Franchisee Integration — Stage 5 Complete - 9 December 2026

Completed starting from `1fca6fd7` (**no database migrations added or executed; no production financial mutations; both PT billing activation switches remain OFF (`pt_monthly_subscription_control` OFF, `pt_franchise_client_billing_control` OFF); PM activation settings, PM Admin workspaces, and Render Cron Job scheduler dispatch remain unchanged; Stage 6 scheduler integration remains on HOLD**):

### 1. Monthly Independent-Business Activity Measurement (`app/program_mechanic/pt_activity.py`)
- Built strictly read-only ProTrade monthly activity measurement (`measure_pt_monthly_activity`) grouped by independent business (`protrade_business`, `pt-biz:<id>`) with SAST (`Africa/Johannesburg`) reporting-month boundaries defaulting to the current month and clickable per-business shop & trade breakdowns.
- Accurately separates:
  - **Completed quotations** (`protrade_document` `kind='quote'`, unique `document_key`) vs **Open draft quotations** (`protrade_boq_quotes.is_draft IS TRUE` for non-BOQ trades and `mech_job_cards.is_draft IS TRUE AND status = 'Quote'`).
  - **Completed invoices** (`kind='invoice'`) and **Completed debtor statements** (`kind='soa'`).
  - **Completed multi-trade BOQs** (`protrade_boq_quotes` where `lower(trade) = 'boq'` meeting `require_paid_sections` completeness across all assigned items/sections, attributed to completion month `MAX(section_receipt.created_at)`) vs **Draft/in-progress BOQs** vs **Individual BOQ sections** (`kind='boq_section'`). Ordinary single-trade construction quotations stored in `protrade_boq_quotes` (`trade != 'boq'`) are never counted as multi-trade BOQs.
  - **Repeated output exclusion:** `protrade_output_email` logs and repeated Preview/Print/Download/Email actions never inflate completed document counts.
  - **Historical token audit preservation:** `historical_tokens_used` (`SUM(protrade_document.tokens)`) is preserved read-only per shop and business; measurement never deducts tokens or mutates financial records.
- Surfaces immutable paid-period snapshots (`ait_program_subscription_period` where `program_slug='mechanic' AND is_paid=TRUE`) distinctly from live projected charges.

### 2. Franchisee Monthly Activity Register & Landscape Output (`app/franchise_client_billing.py`, `app/franchisees.py`, `app/franchise_output.py`, `templates/franchisees/`)
- Wired the ProTrade `FranchiseProgrammeAdapter` (`_pt_build_activity_rows`) directly to `measure_pt_monthly_activity()`.
- Updated the Franchisee Dashboard (`area='activity'&programme='mechanic'` in `templates/franchisees/opportunities.html`) with reporting month selector, `#franchise-pt-activity-table` (Business Name, Associated Shops & Trades, Classification, Completed Quotations, Invoices, Debtor Statements, Multi-Trade BOQs, Standard Monthly Tariff, AIT Deduction, bold Totals), and single-workspace clickable business shop/trade breakdown (`#franchise-pt-business-breakdown`) with `Close` button and strict user isolation.
- Updated shared Franchisee Output (`app/franchise_output.py`, `templates/franchisees/client_output.html`, `templates/franchisees/_pt_activity_document.html`) with ReportLab landscape A4 PDF (`render_pt_franchise_activity_register_pdf`), Preview, Print (landscape A4), Download PDF, and duplicate-protected Email.

### 3. Admin Hub — PT Activity Register & PT Monthly Subscriptions (`app/admin/general/routes.py`, `app/program_subscriptions.py`, `templates/admin/`)
- Added **PT Activity Register** and **PT Monthly Subscriptions** tiles to `templates/admin/index.html` following PM's established Admin Hub design.
- **Admin PT Activity Register (`/admin/pt-activity-register`, `/preview`, `/pdf`, `/email`):**
  - Strictly platform-admin protected; reporting month selector, wide readable table with bold totals (Registered User, Franchisee Status distinguishing Ordinary User vs Active/Suspended PT Franchisee, Independent Businesses, Shops & Trades, Basic Clients, Comprehensive Clients, Quotations, Invoices, Debtor Statements, Multi-Trade BOQs, Standard Monthly Tariff, Commercial Discount, AIT Monthly Deduction), clickable user drill-down (`templates/admin/_pt_tariff_breakdown.html`) with `Close` button, and Landscape Preview / Print / ReportLab PDF (`render_pt_admin_activity_register_pdf`) / Email.
- **Admin PT Monthly Subscriptions (`/admin/pt-subscriptions`):**
  - Strictly platform-admin protected; displays Registered User, Franchisee status, Independent Businesses, Basic/Comprehensive counts, Standard Combined Tariff, Applicable Franchisee Discount, Expected Monthly Deduction, Global Wallet Balance, Projected Shortfall, Commencement/Renewal/Grace dates, Subscription Status, and **Actual Completed Deductions (Immutable Paid Period Snapshots)** alongside live projections, plus clickable portfolio & paid-snapshot drill-down with `Close` button and bold totals.
  - **Independent Activation Controls & Prerequisite Enforcement:** Provides independent switches for **PT Monthly Subscription Billing** (`pt_monthly_subscription_control`, default **OFF**) and **PT Franchisee Client Billing** (`pt_franchise_client_billing_control`, default **OFF**). Both refuse activation (`RuntimeError` / disabled controls) until required migrations (`ait_sub_001`, `ait_sub_002`, `franchise_client_001`, `protrade_business_identity_023`, `protrade_subscription_documents_024`) AND zero active unlinked shops (`business_id IS NULL`) are satisfied.
  - **Dry Run Preview, Manual Sweep & Scheduler Monitoring:** Generalised `run_programme_monthly_subscription_sweep()` (`run_pt_monthly_subscription_sweep`) with programme-specific advisory lock and strictly read-only `dry_run=True` simulation (zero wallet, subscription, period, or client-ledger mutations). Added `get_pt_scheduling_status()` displaying last execution, outcome, examined users, renewals, insufficient balances, grace periods, suspensions, reconciliations, and errors — accurately indicating **Automatic PT Scheduler: Not Yet Connected (Pending Stage 6)** without modifying Render Cron Job dispatch.

### 4. Focused Stage 5 & Compatibility Verification (`60/60 PASS` via `scripts/run_regression.py`)
- `tests/test_protrade_stage5_activity_admin.py` (`3/3 PASS`, registered in `GROUP_E_FILES`): verifies SAST monthly boundaries, multi-shop independent business grouping & drill-down, draft vs completed quote/BOQ separation, multi-trade BOQ vs single-trade quote vs BOQ section accuracy, repeated output exclusion, historical token preservation, Franchisee & Admin isolation, Admin Hub tiles, landscape PDF/Preview/Email outputs, Dry Run zero-mutation safety, scheduler status ("Not Yet Connected — Pending Stage 6"), independent activation controls, prerequisite enforcement, and immutable paid-period snapshots.
- Regression compatibility: `tests/test_protrade_stage4_franchisee.py` (`4/4 PASS`), `tests/test_protrade_stage3_subscriptions.py` (`5/5 PASS`), `tests/test_franchise_client_management.py` (`4/4 PASS`), `tests/test_franchisee_registration.py` (`25/25 PASS`), `tests/test_pm_monthly_subscription.py` (`9/9 PASS`), `tests/test_pm_subscription_scheduling.py` (`6/6 PASS`), `tests/test_pm_admin_landing.py` (`4/4 PASS`).
- **HOLD:** Stopping after Stage 5 awaiting platform owner authorisation before Stage 6 (shared automatic scheduler integration).


## ProTrade Monthly Subscriptions & Franchisee Integration — Stage 6 Complete - 9 December 2026

Completed starting from `c90194fd` (**no database migrations added or executed; no live Render configuration modified; no production financial mutations; no additional paid services; all PM and PT billing activation switches remain OFF (`pm_monthly_subscription_control`, `franchise_client_billing_control`, `pt_monthly_subscription_control`, `pt_franchise_client_billing_control`); Stage 7 regression & repository cleanup remain on HOLD**):

### 1. Shared Multi-Programme Subscription Scheduler Dispatcher (`app/program_subscriptions.py`)
- Added `run_all_programme_subscription_sweeps()` dispatching deterministically across `registered_subscription_programmes()` (currently PM `billing` and PT `mechanic`, extensible to future registered adapters without separate paid Render Cron Jobs).
- **Independent Isolation & Safeguards:**
  - Independent programme activation switches (`pm_monthly_subscription_control` vs `pt_monthly_subscription_control`) and independent Franchisee Client Billing switches (`franchise_client_billing_control` vs `pt_franchise_client_billing_control`).
  - Independent PostgreSQL session advisory locks (`SWEEP_ADVISORY_LOCK_KEY` vs `PT_SWEEP_ADVISORY_LOCK_KEY`) and per-lock-key fallback thread locks, plus resilient unlock rollback recovery so an aborted SQL transaction never leaves an advisory lock stuck.
  - Per-user and per-programme transaction rollback isolation: an unhandled exception or SQL error in one programme rolls back cleanly, records an isolated `completed_with_errors` status for that programme only, and never blocks or aborts other programmes.
  - **Missing PT Migration Protection:** Hardened `run_programme_monthly_subscription_sweep()` so missing PT migrations (`protrade_business_identity_023`, `protrade_subscription_documents_024`, or unlinked active shops) never interfere with PM execution — PT safely skips with `disabled` / `dry_run_disabled` (when OFF) or `schema_not_ready` ("Skipped — Prerequisites Not Ready", when force-ON while prerequisites are unmet) with `errors = 0` and zero mutations while PM executes normally.
  - Per-programme execution stats persist independently in `system_settings` (`pm_monthly_subscription_schedule_status` vs `pt_monthly_subscription_schedule_status`).

### 2. Unified CLI Command & PM Backwards Compatibility (`app/__init__.py`, `app/cli.py`)
- Added `flask run-programme-subscriptions` (with `--dry-run` and optional repeatable `--programme <slug>` filter defaulting to all registered programmes) in both `app/__init__.py` (`create_app()`) and `app/cli.py` (`register_cli()`).
- Preserved `flask run-pm-subscriptions` (with `--dry-run`) and `/payments/internal/cron/pm-subscriptions` 100% unchanged for existing PM scheduler compatibility.
- Prints per-programme `PROGRAMME[<slug>]: ...` summaries plus the aggregate summary; exits `0` when all executed programmes succeed or skip safely (OFF / `schema_not_ready` / `already_running`), and exits `1` only when at least one programme reports execution errors (after allowing all healthy programmes to finish and commit cleanly).

### 3. Connected PT Admin Scheduler Monitoring (`app/program_subscriptions.py`, `templates/admin/pt_subscription_control.html`)
- Updated `get_pt_scheduling_status()` to report `automatic_scheduler_connected = True`, `automatic_scheduler_status_label = "Connected — Shared Render Cron"`, `scheduler_service_name = "ait-subscription-scheduler"`, and `scheduler_command = "flask run-programme-subscriptions"`.
- Connected the `Automatic Daily Scheduling & Execution Status` panel on `/admin/pt-subscriptions` to show the shared Render Cron metadata (`ait-subscription-scheduler`, `flask run-programme-subscriptions`, `00:15 SAST (daily)` / `22:15 UTC` / `15 22 * * *`), emerald connected badge, and per-run execution outcomes (`Native CLI (Render Cron)`, examined, renewed, insufficient/grace/suspended, Franchisee reconciled, errors).
- Left PM's `/admin/pm-subscriptions` template untouched.

### 4. Production Render Cron Job Update Instructions (Manual — Apply After Deployment)
Retain the single existing Render Cron Job **`ait-subscription-scheduler`** (no new paid services; keep schedule `15 22 * * *` UTC / `00:15 SAST`, branch `main`, Python `3.13.4`, region Oregon, 0.5 CPU / 512 MB RAM, existing environment variables):
1. Deploy the Stage 6 commit on `main`.
2. In Render Dashboard -> **`ait-subscription-scheduler`** -> **Settings** -> **Command**:
   - **Current command:** `flask run-pm-subscriptions`
   - **New command:** `flask run-programme-subscriptions`
3. Save changes and trigger one manual run (both PM and PT billing switches remain OFF) to verify safe execution (`outcome: disabled`, `errors: 0`, `paid: 0`) appears independently in both **Admin Hub -> PM Monthly Subscriptions** and **Admin Hub -> PT Monthly Subscriptions** (`Last Execution (Native CLI (Render Cron))`).

### 5. Focused Stage 6 & Compatibility Verification (`67/67 PASS` across 10 files via `scripts/run_regression.py`)
- `tests/test_protrade_stage6_scheduler.py` (`4/4 PASS`, registered in `GROUP_E_FILES`): verifies safe OFF + `--dry-run` via `flask run-programme-subscriptions`, preserved `flask run-pm-subscriptions`, invalid `--programme` rejection, `create_app()` CLI registration, independent PM/PT activation & Franchisee client charge reconciliation, idempotent repeat execution, connected `/admin/pt-subscriptions` monitoring, bi-directional failure & SQL rollback isolation, independent PostgreSQL advisory locks, and missing PT migrations (`023`/`024`) never interfering with PM execution.
- Shared & compatibility suites: `tests/test_pm_subscription_scheduling.py` (`6/6 PASS`), `tests/test_protrade_stage5_activity_admin.py` (`3/3 PASS`), `tests/test_protrade_stage4_franchisee.py` (`4/4 PASS`), `tests/test_protrade_stage3_subscriptions.py` (`5/5 PASS`), `tests/test_pm_monthly_subscription.py` (`9/9 PASS`), `tests/test_franchise_client_management.py` (`4/4 PASS`), `tests/test_franchisee_registration.py` (`25/25 PASS`), `tests/test_admin_bridge_franchise_control.py` (`4/4 PASS`), `tests/test_startup_lazy_imports.py` (`3/3 PASS`).
- **HOLD:** Stopping after Stage 6 awaiting platform owner approval before Stage 7 (PT regression and repository cleanup).


## ProTrade Monthly Subscriptions & Franchisee Integration — Stage 7 Complete (Final Regression, Cleanup & Production Readiness) - 9 December 2026

Completed starting from `c1727b24` (**no database migrations executed; no production financial mutations; no live Render configuration changes; no additional paid infrastructure; all four PM and PT commercial activation switches remain OFF; Folder Management, R2 migration, persistent disk removal, RCM, and unrelated programme development remain on HOLD**):

### 1. Scheduler Status Correction (`app/program_subscriptions.py`, `templates/admin/pt_subscription_control.html`)
- Updated `_save_sweep_schedule_status()`, `_parse_last_run_status()`, and `get_pt_scheduling_status()` to persist `sh` (the UTC timestamp of the last clean non-dry-run `trigger="cli"` execution dispatched via `run_all_programme_subscription_sweeps`) and preserve it across subsequent manual Admin or `--dry-run` executions.
- Accurately distinguishes all three states:
  1. **Shared scheduler implementation ready** (`automatic_scheduler_implemented = True`).
  2. **Render configuration / live execution pending** (`render_configuration_pending = True`, `automatic_scheduler_verified = False`, amber badge: **`Implementation Ready — Render Update Pending`** — never displayed as operational before actual shared CLI execution).
  3. **Live shared scheduler execution verified** (`automatic_scheduler_verified = True`, `render_configuration_pending = False`, emerald badge: **`Verified — Shared Render Cron Active`** with verified SAST timestamp, only after a clean non-dry-run `flask run-programme-subscriptions` execution completes).

### 2. Group E Failure Resolution & PDF Dependency Audit
- **Resolved all 16 baseline Group E failures + 8 fixture/admin-guard items across the full ProTrade suite (zero genuine application defects; zero assertion weakening; all legacy transaction-pricing tests preserved intact while PT subscription activation remains OFF):**
  - `tests/test_protrade_price_list.py` (`2` obsolete pre-Unified-Price-List text assertions `'Trade: General Mechanic'` / `'Trade: Panel Beater'` updated to selected `<option>` in the Unified Price List Trade Category selector).
  - `tests/test_protrade_debtor_foundation.py` (`1` obsolete pre-cleanup menu assertion updated to current `['Tokens', 'Output', 'Help']`).
  - `tests/test_protrade_debtor_business_scope.py` (`1` outdated template code `WORK-001` updated to Unified Price List `WORK-STD-001`).
  - `tests/test_protrade_document_tokens.py` (`1` outdated email mock `app.utils.mailer.send_pdf_email` updated to `app.utils.mailer.send_standard_report_email`, verifying exact `pdf_bytes`).
  - `tests/test_protrade_pricing.py` (`1` obsolete `/mechanic/help` price-table check updated to verify `/mechanic/help` `Admin Hub` notice + updated `12` / `22.50` values on `/mechanic/admin/pricing`).
  - `tests/test_protrade_boq_time.py`, `tests/test_protrade_vat.py` (added `auth_approved_admin` table/seed for hardened platform-admin checks while preserving `403` non-admin checks).
  - `tests/test_protrade_number_inputs.py` (supplied `current_user` / `is_platform_admin` in minimal layout fixture).
  - `tests/test_protrade_debtor_reuse.py` (updated `WORK-001` -> `WORK-STD-001` and added `ProTradeBoqItem` to isolated module stub).
- **PDF Dependency / Windows WeasyPrint GTK3 Investigation:**
  - Confirmed **zero ProTrade or PM tests are blocked on Windows** (`Blocked = 0` across all 1,517 tests).
  - The previously misattributed `test_protrade_document_tokens.py` `503` failure was an outdated email mock target, not PDF generation — `app/utils/pdf_render.py` already routes Windows local execution cleanly through `wkhtmltopdf`, while ProTrade Activity Registers and Franchisee Statements/Registers/Summaries use ReportLab directly and PM METSOA uses Playwright Chromium.
  - Production PDF architecture (native WeasyPrint on Linux/Render + ReportLab) was **not modified**. Remaining environmental limitation: local Windows hosts lack GTK3/Pango/Cairo DLLs (`WeasyPrint=UNAVAILABLE (Windows GTK3)` in `scripts/run_regression.py`), so the Linux-only `weasyprint` branch in `app/utils/pdf_render.py` / `app/program_billing/lease_kit_pdf.py` is exercised on Linux/Render.

### 3. Repository Cleanup & Retired Suites (Recoverable via Git History)
- **Retired obsolete ProTrade test suites (`git rm`):**
  - `tests/test_protrade_dashboard.py` — synthetic SQLite stub asserting retired 6-button pre-redesign menu and pre-shop-first `MechClient` register. Shared ORM stub models extracted cleanly to non-test support module `tests/protrade_test_models.py` (referenced by `tests/test_protrade_shop_register.py`). **Replacement coverage:** `tests/test_protrade_dashboard_cleanup.py`, `tests/test_protrade_shop_register.py`, `tests/test_protrade_debtor_foundation.py`, `tests/test_protrade_business_identity.py`.
  - `tests/test_protrade_dashboard_support.py` — obsolete pre-cleanup 5-button menu test. **Replacement coverage:** `tests/test_protrade_dashboard_cleanup.py` (`6/6 PASS`).
- **Removed temporary tracked root dev logs & obsolete one-off PT patch script (`git rm`):** `audit.log`, `error.log`, `out.log`, `update_pt_routes.py`.
- **Retained ON-HOLD Folder Management suites untouched outside active Group E:** `tests/test_protrade_local_folders.py` (17 skipped) and `tests/test_protrade_main_directory.py` (15 skipped), explicitly `@unittest.skip`-annotated pending future authorised Folder Management work.
- **Updated `scripts/run_regression.py`:** Relabelled Group E to `E — ProTrade` and registered all **48 active ProTrade test files** (Stages 1–6 plus all operational, trade, price list, debtor, quote, invoice, VAT, BOQ, output, Paystack, and legacy transaction-token suites).

### 4. Comprehensive Final Regression Results (Groups A–E via `scripts/run_regression.py --groups A B C D E --workers 2`)
| Group | Files | Unique Tests | Passed | Failed | Skipped | Blocked | Duration |
|---|---:|---:|---:|---:|---:|---:|---:|
| A — PM | 183 | 1,067 | 1,067 | 0 | 0 | 0 | 689.1s |
| B — Commercial Billing | 7 | 33 | 33 | 0 | 0 | 0 | 39.6s |
| C — Franchisee | 4 | 39 | 39 | 0 | 0 | 0 | 33.5s |
| D — Shared Platform | 16 | 114 | 114 | 0 | 0 | 0 | 40.5s |
| E — ProTrade | 48 | 264 | 264 | 0 | 0 | 0 | 162.8s |
| **TOTAL (Groups A–E)** | **258** | **1,517** | **1,517** | **0** | **0** | **0** | **965.5s** |

- **PM & Shared Baseline Preserved Exactly:** Groups A + B + C + D = `1,067 + 33 + 39 + 114 = 1,253 / 1,253 PASS` (exact preservation of the closed PM baseline).
- **Group F — Other Programmes:** Outside Stage 7 scope (6 files untouched).

### 5. Final Production Deployment Checklist (ProTrade Monthly Subscriptions & Shared Scheduler)
Execute in strict order ONLY when authorised by the platform owner:

1. **Pre-Deployment Backup & Alembic Revision Verification**
   - Confirm a fresh, verified Render PostgreSQL backup/snapshot exists before any schema DDL.
   - Deploy the Stage 7 `main` commit to the Render Web Service and confirm healthy startup with all four commercial switches still **OFF**.
   - In the Render Web Service Shell, inspect current Alembic revision and `alembic_version.version_num` column width:
     - `flask db current` — confirm ProTrade branch is at `protrade_output_email_022` (and shared heads include `ait_sub_002` and `franchise_client_001`).
     - Confirm `alembic_version.version_num` is at least `VARCHAR(64)` (since `protrade_subscription_documents_024` is 35 characters); if currently `VARCHAR(32)`, widen once safely via `ALTER TABLE alembic_version ALTER COLUMN version_num TYPE VARCHAR(64);`.
2. **Ordered ProTrade Production Migrations (Additive, Non-Destructive)**
   - Step 2a: `flask db upgrade protrade_business_identity_023`
   - Step 2b: `flask db upgrade protrade_subscription_documents_024`
3. **Post-Migration Verification**
   - Verify zero unlinked active shops: `SELECT COUNT(*) FROM mech_shops WHERE business_id IS NULL;` -> `0`.
   - Verify `protrade_business` populated conservatively (`1` business per existing shop; no unrelated businesses auto-merged) and composite FK `(business_id, user_id) -> protrade_business(id, user_id)` exists.
   - Verify `protrade_document.token_transaction_id` is nullable, `ck_protrade_document_charge` accepts `(tokens = 0, token_transaction_id IS NULL)`, and all historical paid `protrade_document` rows & wallet balances are unchanged.
   - Open **Admin Hub → PT Monthly Subscriptions** and confirm zero prerequisite warnings (`prerequisites.ready = True`).
4. **Existing Business Grouping Review**
   - Review existing operators' shops (including Happiness's shops) in ProTrade Shop Profile: where multiple shops/trades belong to the **same** independent legal business, intentionally link them to the same `protrade_business` record so they count as one subscription client; keep genuinely independent businesses separate.
5. **Render Shared Scheduler Command Change (Single Cron Job — No Additional Paid Service)**
   - In Render Dashboard → **`ait-subscription-scheduler`** → **Settings → Command**:
     - Change `flask run-pm-subscriptions` -> **`flask run-programme-subscriptions`**
     - Keep schedule `15 22 * * *` UTC (`00:15 SAST`), branch `main`, Python `3.13.4`, region Oregon, 0.5 CPU / 512 MB RAM, existing environment variables.
6. **Manual Shared Scheduler Verification (All 4 Billing Switches OFF)**
   - Trigger one manual run of `ait-subscription-scheduler` with all four activation switches OFF (`pm_monthly_subscription_control`, `franchise_client_billing_control`, `pt_monthly_subscription_control`, `pt_franchise_client_billing_control`).
   - Confirm exit code `0`, `errors: 0`, `paid: 0`, zero wallet deductions, and zero Franchisee client charges.
   - Confirm **Admin Hub → PM Monthly Subscriptions** records `Last Execution (Native CLI (Render Cron))` -> `Skipped — Activation OFF`.
   - Confirm **Admin Hub → PT Monthly Subscriptions** records `Last Execution (Native CLI (Render Cron))` -> `Skipped — Activation OFF` AND badge transitions from **`Implementation Ready — Render Update Pending`** to **`Verified — Shared Render Cron Active`**.
   - Confirm the first unattended overnight `00:15 SAST` run completes cleanly for both programmes.
7. **Live Operational Acceptance (Before Any Commercial Activation)**
   - Verify ProTrade public About, Pricing (dynamic tariffs + local currency + accurate pre-activation notice), and Free Registration (50 complimentary tokens once only, no duplicate grants).
   - Verify Admin Tariffs (`mechanic` / ProTrade: 50 complimentary, 50 Basic, 75 Comprehensive, 3 qualifying clients, 50% Franchisee discount, 50 minimum top-up).
   - Verify existing ProTrade operational flows (Shops, Price Lists, Debtors, Quotations, Invoices, SOAs, BOQs, Output Preview/Print/PDF/Email, Wallet & Tokens).
   - Verify Franchisee 6-tile ProTrade Dashboard (Client Register, Client Accounts, Monthly Activity Register, Financial Summary, Output, Programme Switcher) and Admin PT Activity Register / PT Monthly Subscriptions (including Dry Run Preview).
8. **Commercial Activation Prerequisites (Separate Explicit Approval Required)**
   - Do **not** toggle ON any of the four activation switches until Steps 1–7 are signed off and explicit platform owner authorisation is granted for each independent switch (`pm_monthly_subscription_control`, `franchise_client_billing_control`, `pt_monthly_subscription_control`, `pt_franchise_client_billing_control`).
- **STATUS:** ProTrade Monthly Subscriptions & Franchisee Integration development (Stages 1–7) is **COMPLETE** and clean on `main`. Stopping here pending platform owner deployment & activation decisions.


## ProTrade: Project BOQ (Measure, Cost and Consolidate) — 9 December 2026

Introduced the new measurement-based construction costing workspace **Project BOQ** within ProTrade while preserving existing BOQ functionality untouched as **Standard BOQ** (`Standard BOQ | Project BOQ`). All four PM and PT commercial activation switches remain **OFF**; zero production migrations executed; Standard BOQ, PM, Paystack, Render Cron, Folder Management (HOLD), RCM (HOLD), Cloudflare R2 (HOLD), and Render disk removal (HOLD) remain untouched.

### 1. Navigation & Interface Architecture
- **Two-Option BOQ Entry:** Distinct **`Standard BOQ | Project BOQ`** mode switcher added on `templates/program_mechanic/dashboard.html` (outside `menu.html` and `#client-register-table`, preserving existing dashboard contracts) and inside `templates/program_mechanic/project_boq/hub.html`.
- **Clean Working Hub (`templates/program_mechanic/project_boq/`):** Six non-linear workspaces — **`Project Details | Measurements | Activities | Costing | Summary | Output`** — with at most one working area open at a time, `Back` returning to ProTrade Dashboard, `Close` returning to the clean hub, visible borders, dark readable typography, spreadsheet-style capture, and select-on-focus numeric inputs (`protrade_number_inputs.js`).

### 2. User-Defined Project Hierarchy (`protrade_project_boq`, `protrade_project_node`)
- Completely user-defined, flexible tree (`Project -> Block -> Level -> Component`, with optional `shape_reference` and `component_category`) without predefined building shapes, compulsory floor structures, or linear workflows.
- Supports both multi-block/multi-level developments (e.g. `Almond -> Block A..D -> Level 1..2 -> Foundation (ABCDE), Retaining Walls, Columns, Beams, Slab`) and simple flat projects with Components attached directly to the project without Blocks or Levels.
- Allows adding, renaming, revisiting, and deleting nodes at any time.

### 3. Measurement Calculation Rules (`app/program_mechanic/project_boq.py`)
- Default dimensional units: metres (`m`), square metres (`m²`), cubic metres (`m³`); `quantity` defaults to `1`.
- Automatic formulas (exact `Decimal` precision internally; rounded only for presentation):
  - `Linear = Quantity × Length`
  - `Area = Quantity × Length × Width`
  - `Volume = Quantity × Length × Width × Height/Depth`
- Supports direct `Area` and direct `Volume` capture for irregular shapes or externally calculated quantities, explicitly marked as `Direct` vs `Calculated` (`area_source`, `volume_source`).
- No arbitrary small row limit; deleting a measurement row with dependent costing items triggers an explicit server-side warning requiring `confirm_delete=yes`.

### 4. Comprehensive Construction Activity Catalogue (`app/program_mechanic/project_boq_catalog.py`)
- Non-compulsory checklist covering 11 component/trade groups (`foundation`, `retaining_wall`, `column`, `beam`, `slab`, `masonry`, `roofing`, `finishes`, `plumbing`, `electrical`, `general`), including all 21 specified foundation activities (Site clearing, Setting out, Manual/Mechanical trench excavation, Machine hire, Removal of excavated material, Soil compaction, Imported filling, Soil treatment, Blinding concrete, Foundation concrete, Reinforcement steel, Binding wire, Formwork, Concrete pumping, Waterproofing, Drainage, Backfilling, Labour, Transport, Testing and inspection).
- Suggests relevant activities per component category, provides full catalogue access, and allows custom user-defined activities. Only selected activities enter the Costing schedule; no hardcoded prices, allowances, or formwork sides.

### 5. Linked Costing, Dependency Handling & Automatic Recalculation
- Measurement schedule is the single source of truth; changing any measurement automatically recalculates every linked costing item and all 7 consolidated summary levels without recreating the costing schedule.
- Seven calculation modes supported:
  1. `linear` (`Qty × Length`)
  2. `area` (`Qty × Length × Width` or Direct Area)
  3. `volume` (`Qty × Length × Width × Height/Depth` or Direct Volume)
  4. `volume_allowance` (`Volume × user-defined allowance`, e.g. `kg/m³` steel)
  5. `surface_sides` (`Linear × Height × user-defined sides`)
  6. `activity_dimensions` (activity-specific width/depth/length so trench excavation dimensions remain independent of foundation concrete dimensions)
  7. `manual` (user-entered quantities such as Hours/Days; untouched by measurement edits)
- Reuses unified Price List (`protrade_boq_items` / `mech_catalog_parts`) read-only for rate lookup alongside manual entry; supports `combined` and `split` (`material + labour`) rates without duplicating labour/machinery.
- Unpriced or missing-parameter items are explicitly flagged `Incomplete / Unpriced` and excluded from completed totals (never silently treated as completed zero-cost items).

### 6. 7-Level Consolidation & Selective Reporting
- Automatic live consolidation at **Measurement, Component, Level, Block, Project, Activity, and Material** levels with drill-down; incompatible units or differing material specifications (e.g. `Concrete 25MPa` vs `Concrete 30MPa`) are never merged.
- Selective reporting across **7 scopes** (`project`, `block`, `level`, `component`, `measurement`, `activity`, `material` + optional block filter) × **5 report types** (`Measurement Schedule`, `Detailed BOQ`, `Cost Summary`, `Material Schedule`, `Activity Schedule`).
- Standard AIT Output (**Preview | Print | Download PDF | Email**): ReportLab PDFs render Landscape A4 for wide schedules (`Measurement Schedule`, `Detailed BOQ`) and Portrait A4 for summaries; Email reuses signed tokens and `protrade_output_email` duplicate-send protection.
- **Immutable Issued Snapshots (`protrade_project_boq_issue`):** Issuing freezes measurements, quantities, rates, and totals into an immutable JSON snapshot guarded by PostgreSQL trigger `protrade_project_boq_issue_immutable` (`BEFORE UPDATE OR DELETE`). Later working BOQ edits never retroactively alter issued snapshots.

### 7. Commercial, Isolation & Security Integration
- Both Standard BOQ and Project BOQ fall under the existing **Comprehensive** subscription (`75` tokens/month; no new tier, no separate Project BOQ charges, no wallet deductions while PT commercial switches remain OFF).
- `app/program_mechanic/pt_pricing.py` (`classify_pt_operator_portfolio`) checks active (non-archived) Project BOQs alongside `trade == 'boq'` shops; businesses using both still count as one Comprehensive client, and archiving reverts non-BOQ businesses to Basic (`50` tokens/month).
- Registered on `mechanic_bp` (`app/program_mechanic/project_boq_routes.py`), inheriting `@mechanic_bp.before_request` (`enforce_pt_subscription_readonly_guard`) so suspended subscriptions keep GET/Preview/PDF read access while server-side blocking POST mutations (`402`/redirect).
- Strict user/business ownership enforcement at both route level (`404` on foreign access) and database level (composite FK `(business_id, user_id) -> protrade_business(id, user_id)`).
- Pre-migration production safety: `project_boq_schema_ready()` detects missing tables cleanly and displays a non-crashing notice until migration `025` is applied.

### 8. Database Migration Requirements (NOT Executed on Production)
- **New Additive Revision:** `migrations/versions/protrade_project_boq_025.py` (`revision = "protrade_project_boq_025"`, `down_revision = "protrade_subscription_documents_024"`).
- **Tables Created (6 isolated tables; zero alterations to existing tables):** `protrade_project_boq`, `protrade_project_node`, `protrade_project_measurement`, `protrade_project_activity`, `protrade_project_cost_item`, `protrade_project_boq_issue` (plus trigger `protrade_project_boq_issue_immutable` and guarded `downgrade()` refusing rollback if immutable issued snapshots exist).
- **Ordered Production Migration Chain (only after backup & platform owner authorisation):**
  1. `flask db upgrade protrade_business_identity_023`
  2. `flask db upgrade protrade_subscription_documents_024`
  3. `flask db upgrade protrade_project_boq_025`
- Verify `alembic_version.version_num` is widened to at least `VARCHAR(64)` before running `024`/`025`.

### 9. Focused Verification Results (`48/48 PASS`, 0 Failed, 0 Skipped, 0 Blocked, 48.3s)
Executed via `scripts/run_regression.py --files` (focused scope only; full A–E regression intentionally not run):
- `tests/test_protrade_project_boq.py` (`7/7 PASS`, registered in `GROUP_E_FILES`): migration `025` upgrade/guarded downgrade/re-upgrade + composite FK, Almond hierarchy + flat project, 5-row Foundation schedule + Direct capture + delete warning, 21 foundation activities + multi-trade catalogue + custom activity, **Almond Foundation AB `15 m -> 20 m` exact recalculation (`23,400.00 -> 31,200.00`, Concrete `12,600 -> 16,800`, Steel `1,800 -> 2,400`, Formwork `9,000 -> 12,000`, separate Trenching `3,600 -> 4,800`, Manual Machine Hire unchanged at `4,000.00`, 25MPa vs 30MPa non-merging)**, 5 report types × selective scopes + Landscape/Portrait PDFs + duplicate-email block + immutable issued snapshots + DB trigger, cross-user `404` isolation, Comprehensive classification (`50 -> 75 -> 75 -> 50`), read-only suspension guard, and all 4 switches OFF with zero wallet deductions.
- Compatibility suites: `tests/test_protrade_dashboard_cleanup.py` (`6/6 PASS`), `tests/test_protrade_debtor_foundation.py` (`10/10 PASS`), `tests/test_protrade_boq_trade.py` (`2/2 PASS`), `tests/test_protrade_boq_quantity.py` (`7/7 PASS`), `tests/test_protrade_business_identity.py` (`11/11 PASS`), `tests/test_protrade_stage3_subscriptions.py` (`5/5 PASS`).


## ProTrade BOQ Navigation & Costing Presentation Refinements — 9 December 2026

Completed starting from `6c453e40` following confirmed production application of `protrade_project_boq_025` (all six tables created, immutable snapshot trigger active, production baseline preserved: 8 shops, 8 businesses, 5 historical documents, 50 historical tokens). **Zero database migrations introduced; all four PM & PT commercial activation switches remain OFF; Gunicorn/hosting/startup, PM, RCM, Folder Management, R2 migration, Render disk removal, and broader country architecture untouched.**

### 1. BOQ Placement, Common Shop Identity & Navigation Principles
- **Governing principle:** *One shop, two costing methods, one price list and one Comprehensive subscription.*
- **ProTrade Dashboard ([templates/program_mechanic/dashboard.html](templates/program_mechanic/dashboard.html)):** Moved the entire **Bill of Quantities (BOQ)** selection block (`#protrade-boq-mode-bar`) from below the Client Register to **immediately below Shop Setup (`#protrade-shop-setup-bar`) and immediately above the Client Register (`#client-register-table`)**, keeping both options immediately accessible regardless of registered shop count.
- **Two Costing Method Selections:**
  - **Standard BOQ** — *Simple costing — enter quantities and rates directly.*
  - **Project BOQ** — *Detailed costing — enter measurements and calculate quantities and costs automatically.*
- **Common Shop Context:** BOQ remains a single trade in Shop Setup (no separate Standard BOQ vs Project BOQ shop types). Entering either workspace preserves the selected shop (`shop_id` + `session["active_shop_id"]`, strictly ownership-validated with `404` on foreign IDs) without requiring duplicate shop registration.
- **No Redundant Mode Switching:** Removed the redundant `Standard BOQ | Project BOQ` mode switcher inside `templates/program_mechanic/project_boq/hub.html`. Each workspace displays a clear heading (`Standard BOQ` badge on BOQ Debtor Register; `ProTrade — Project BOQ` on Project BOQ Hub), contextual actions, `Back` returning to ProTrade Dashboard with `shop_id` preserved, and existing `Close` behaviour.

### 2. Independent Costing Presentation ("Calculate once, present at the required level of detail")
Both **Project BOQ** (`app/program_mechanic/project_boq.py`, `project_boq_routes.py`, `_tab_output.html`, `output_preview.html`) and **Standard BOQ** (`app/protrade_output.py`, `output.html`, `output_document.html`, `protrade_output.js`) support three presentation choices through existing Output (Preview, Print, PDF Download, Duplicate-Protected Email, and Immutable Issued Snapshots) with **zero schema changes**:
1. **Summary BOQ — Client Presentation (`summary_client`):** Lump-sum amounts per component or work section (`Description | Amount`, Portrait A4). Strictly excludes measurements, dimensions, BOQ codes, individual material rates, labour rates, allowances, and internal calculation formulas.
2. **Detailed BOQ — Client Presentation (`detailed_client`):** Individual work activities with actual recorded quantities, units, applicable combined client rates, and amounts (`Description | Unit | Quantity | Rate | Amount`, Portrait A4). Strictly excludes confidential internal material/labour rate breakdowns, measurement dimensions, and internal formulas.
3. **Internal Working Copy (`internal_working`):** Clearly marked **`INTERNAL WORKING COPY — NOT FOR CLIENT DISTRIBUTION`** in UI, Print, PDF header/footer, and email caution notice. Retains full supporting details (hierarchy, measurement references, dimensions/supporting measurement schedule, calculation methods/allowances, material + labour rate breakdowns, manual items, and totals; Landscape A4 for Project BOQ working schedules).
- All presentation formats reconcile to the exact same underlying total for the selected scope, do not mutate captured quantities/rates/costs, preserve previously issued snapshots immutably (storing `presentation` inside existing `snapshot_json`), and reject tampered presentation tokens.

### 3. Focused Verification Results (`74/74 PASS`, 0 Failed, 0 Skipped, 0 Blocked, 75.0s)
Executed via `scripts/run_regression.py --files` (focused scope only; full A–E regression not run):
- `tests/test_protrade_project_boq.py` (`9/9 PASS`): includes `test_08` (Dashboard placement `Shop Setup → BOQ → Client Register`, exact explanations, shop context preservation, redundant switcher removal, foreign `shop_id` `404`) and `test_09` (illustrative **R900.00 Foundations** verification: `Excavation R150 + Concrete R350 + Reinforcement R150 + Formwork R100 + Labour R150 = R900.00`, confirming exact R900 reconciliation across Summary, Detailed, and Internal presentations, strict exclusion of confidential internal details from client outputs, Landscape/Portrait PDFs, duplicate-protected Email, immutable frozen Summary snapshot, and zero token deductions).
- `tests/test_protrade_output.py` (`24/24 PASS`): includes Standard BOQ **R900.00 Foundations** verification across `summary_client`, `detailed_client`, and `internal_working` presentations, confidentiality exclusion, signed token presentation tamper rejection (`400`), and full existing Preview/Print/PDF/Email/Playwright compatibility.
- Compatibility suites: `tests/test_protrade_dashboard_cleanup.py` (`6/6 PASS`), `tests/test_protrade_debtor_foundation.py` (`10/10 PASS`), `tests/test_protrade_boq_trade.py` (`2/2 PASS`), `tests/test_protrade_boq_quantity.py` (`7/7 PASS`), `tests/test_protrade_business_identity.py` (`11/11 PASS`), `tests/test_protrade_stage3_subscriptions.py` (`5/5 PASS`).


## ProTrade Unified BOQ and Simplified Project Workspace ? 9 December 2026

This section supersedes the earlier two-entry Standard BOQ / Project BOQ navigation decisions above. Governing architecture: **One shop. One BOQ. One price list. One costing source. Multiple levels of presentation.** Starting HEAD: `5d94b6d2cb86cb560e847da6808a0beebe4dd524`.

- Dashboard provides one **Open BOQ** entry above Client Register, preserving the selected BOQ shop and existing business identity, debtor relationships and unified price list. Existing internal route/table names remain compatible.
- Main BOQ hub has **New Project | Project Register** with no automatically opened form. Saving opens the new project. Project Register lists saved name, code, location, dynamically recalculated cost and status; clicking a name reopens the durable project, including after a fresh authenticated session. Archived projects remain available through Show Archived.
- Active project hub presents **Project Information | Project Structure | Measurements / Activities | Costing | Output**. Project Structure offers **Add Block | Add Level | Add Component | Show Register**, displaying just the chosen form or hierarchy. Retains editing, rename, archive/restore and deletion controls, with explicit confirmation for hierarchy deletion. Components may be directly under the project or a block/level.
- Reusable workspace design: persistent main menus and visible shop/project context, one selected working area, on-demand registers, top-right Back to the preceding hub, right-aligned Close to the corresponding clean hub, unsaved-change protection, readable outlined inputs and wide schedules. Saved project shop identity overrides stale session context; an explicit mismatched shop/project URL is rejected.
- One existing Project BOQ engine supports measurement-linked activities, direct quantity ? rate, item lump sums and component lump sums within the same project. Quick Direct Costing creates a component/work section as needed without requiring blocks, levels or measurements. All entries use existing activity/cost tables and Decimal consolidation. Server guards reject component lump sums alongside individual items, reject individual activities alongside a component lump sum, and reject identically named duplicate direct items. No duplicate Standard BOQ records are generated for presentations.
- Output retains Summary BOQ, Detailed BOQ and **INTERNAL WORKING COPY ? NOT FOR CLIENT DISTRIBUTION**, selected scopes, measurement/material/activity reports, Preview, Print, PDF, signed duplicate-protected Email and immutable issued snapshots from `5d94b6d2`. All three presentations use the same costing state. Foundations automatically consolidates excavation 150 + concrete 350 + reinforcement 150 + formwork 100 + labour 150 = **R900**, without recapture. Combined project example adds Painting R900 and Gate Motor R1,200 = **R3,000**, reconciled across presentations.
- Existing Standard BOQ quotations are available read-only in Project Register (latest 50 for the selected context) with existing Output and Debtor Register links. Existing contextual debtor access continues to provide drafts and earlier records. No conversion, duplication, deletion or financial snapshot rewrite is performed by this change.
- **Safeguards:** no migration introduced or executed on production; existing applied `protrade_project_boq_025` and immutable snapshot trigger unchanged. Local isolated tests exercise existing migrations only. Comprehensive remains 75 tokens/month when activated; no new tier/presentation charge or duplicate deduction. All four commercial switches remain OFF by default; activation configuration, legacy transaction charging, subscription scheduler and financial processing were not changed. No production settings were written or production runtime state independently reverified in this task.
- **Focused verification:** `scripts/run_regression.py --files` across Project BOQ (10), Output (24), dashboard cleanup (6), debtor foundation (10), BOQ trade (2), BOQ quantity (7), business identity (11), Stage 3 subscriptions (5): **75/75 passed, 0 failed/skipped/blocked**, 97.93s on guarded `localhost/ait_local_db`. After final shop-context and register-control refinements, affected Project BOQ/dashboard suites: **16/16 passed**, 18.63s. Includes saved-project reauthentication, one-area rendering, hierarchy capture, direct/detailed combined costing, anti-double-counting, R900 presentations, recalculation, isolation, historical access, PDF/preview/email mocks, immutable snapshots and commercial guards. `git diff --check` passed. Full regression intentionally not run.
- **Live verification still required:** deployed Windows/browser interaction and layout, actual browser/native print dialog and printer output, real email delivery, and production smoke verification. Automated PDF/print markup and mocked email checks do not establish physical printing or external delivery. Local WeasyPrint GTK is unavailable; existing platform PDF fallback and ReportLab tests passed; Linux/Render rendering was not independently exercised.
- PM, RCM, Franchise financial functionality, shared scheduler, Folder Management (HOLD), R2 migration, Render persistent disk removal, country architecture, Gunicorn/hosting and the separate Render memory investigation remain unchanged. Unrelated pre-existing working-tree files are excluded from the commit.


## ProTrade Dashboard BOQ Row Placement - 10 December 2026

Supersedes the earlier above-register BOQ placement only. Removed the separate
Bill of Quantities block above Client Register. Each BOQ shop now has Open BOQ
directly below Bill of Quantities in its Service cell, using that row's shop_id
with the existing mechanic_bp.project_boq_hub endpoint. Price List and Debtor
Register markup and navigation remain unchanged. No other application behaviour
changed.

Focused verification: dashboard cleanup suite **7/7 passed**, including two BOQ
shops, a non-BOQ shop, foreign-shop exclusion, row-specific shop_id regardless of
active selection, Service-cell placement and unchanged Action links. Existing
Project BOQ navigation assertion updated to the row placement; that larger suite
was not run because it exercises migrations. Existing BOQ route reviewed: explicit
shop_id is ownership-validated and sets the active shop. git diff --check passed.
No migrations or full regression run. New BOQ placement was verified in rendered
HTML; deployed Windows visual interaction and end-to-end BOQ navigation were not
live-tested. Unrelated working-tree files remain excluded.


## ProTrade Direct Shop BOQ Hub - 10 December 2026

Supersedes the intermediate New Project / Project Register landing page. Open BOQ
resolves the selected owned shop directly to its existing BOQ hub. When multiple
projects exist, the oldest active project opens by default (oldest archived if all
are archived). The heading identifies the open project and a visible notice directs
users to Project Information for separate saved projects, archived records and
historical Standard BOQ access. No project is merged, relinked, renamed or discarded.
Unlinked owned projects retain access in the saved-record listing; no shop is
silently assigned to them. Existing explicit project URLs remain supported.

Shop Setup POST now initialises one empty BOQ using existing tables, inside the
shop-save transaction and after business identity is resolved. An owned-shop row
lock serialises repeat saves; any existing project, including archived records,
prevents automatic creation. GET navigation does not initialise or mutate records.
Earlier BOQ shops without projects can initialise by saving Shop Setup. Missing
schema retains shop registration with an explicit warning rather than claiming a
BOQ was created. No schema migration was added.

The six existing menu buttons and five clean-hub summary indicators are retained.
Back is right-aligned beside the heading and returns directly to ProTrade Dashboard
with shop_id. Each menu opens its existing single working area below the menu;
heading-level Close returns to the same clean BOQ hub and project. Saved-project
access now sits within Project Information. Costing, Output, issued snapshots,
PDF/email handlers and financial processing were not changed.

Verification: five direct-hub checks exercise actual route bodies and templates,
all six workspaces and Close, six menu buttons/five indicators, default selection,
multiple and archived projects, unlinked access, stale sessions and ownership.
Initialisation checks include actual isolated localhost/ait_local_db temporary
tables, idempotence, archived preservation and foreign-shop rejection. Dashboard
cleanup (7) and Shop Register (5) also passed: **17 focused checks passed**.
Existing migration-based Project BOQ navigation assertions were updated but that
suite was not executed. git diff --check passed. Full regression was not run.

**Verification execution exception:** the legacy BOQ trade compatibility suite
(2 passing checks) was inadvertently executed and invokes existing migration
helpers against isolated local temporary tables. This did not follow the user's
no-migrations test constraint; no production or persistent schema was changed.
Remaining verification excluded migration-based suites. No production database
access, rollout or commercial activation was performed. Live deployed Windows
layout/navigation, native printing and real email delivery were not verified.
Unrelated working-tree files remain excluded.


## ProTrade Combined Project Setup - 10 December 2026

Combines Project Information and Project Structure into one **Project Setup** main
menu item. The hub now has five main actions; its five summary indicators remain.
Project Setup contains **Project Information | Add Block | Add Level | Add Component
| Show Register**, displaying one selected capture/register area and one
right-aligned Close in the workspace heading. Close returns to the clean BOQ hub.
Earlier project_info / structure links remain compatible aliases. Separate saved
projects, archived projects and historical access remain under Show Register.

Capture is simplified to Project Name, read-only automatic Project Code and Location;
Block Name only; Block selection and Level Name; or applicable parent and Component
Name selection. Existing project codes remain unchanged. Blank codes display the
stable BOQ-<zero-padded project ID> value and persist on explicit Project Information
Save; GET navigation does not write records. Hidden linked shop, business identity,
debtor and Notes / Scope values are preserved on save rather than cleared or relinked.
No existing project codes are rewritten in bulk.

Component Name uses the existing category labels plus Custom Component. Standard
choices save the matching name/category so existing suggested-activity lookup works
automatically. Custom Component reveals a required custom-name field and retains
existing name-based suggestion inference. No activities or costs are silently added.
Blocks/levels remain optional: a component can attach directly to its project or an
owned block/level. Shape references remain available for component measurement work;
existing block/level references are preserved when omitted from simplified rename
forms. Existing hierarchy records, categories, measurements, costing and outputs
are retained; no migration, commercial change or other-programme change was made.

Focused verification: direct-hub/setup suite **9/9 passed** and dashboard cleanup
**7/7 passed** (**16/16 total**), including actual route/template dispatch, all five
setup choices, single heading Close, blank and legacy project codes, preserved hidden
fields and shape references in isolated localhost/ait_local_db temporary tables,
all category suggestions, invalid category/parent and foreign-project rejection,
optional flat components, and Custom Component show/hide/required behaviour in
headless Chromium. git diff --check passed. Existing migration-based Project BOQ
menu assertions were aligned but that suite was not run. No database migrations or
full regression were executed. Deployed Windows visual acceptance, native printing
and real email were not tested in this focused task. Unrelated working-tree files
remain excluded.


## ProTrade BOQ Register and Row Workspaces - 10 December 2026

The main BOQ menu is now **Project Setup | BOQ Register | Output**. Existing shop
and project resolution, separate saved projects and the five clean-hub indicators
remain. Setup, component, combined activity and Output workspaces have heading-level,
right-aligned Close returning to BOQ Register. Register itself can close to the hub.

Block and Level are captured once through Project Setup. Successful block/level
creation opens the freshly calculated BOQ Register automatically. Its columns are
**Block | Level | Components | Activities | Total**, with a row for each saved level,
a separate row for components directly under a block, and a project-root row for
simple jobs without blocks/levels or with directly attached components. Legacy
levels without blocks remain accessible. No hierarchy is generated or rewritten
while browsing. Each component contributes to its saved parent's row once, using
exact existing component totals and the existing money formatter.

Component opens capture and saved-component selection for that row. It reuses the
category/custom component form, carries the saved parent as a hidden context and
retains component shape references. Activity opens one combined workspace containing
the existing activity checklist, measurement schedule and costing forms. When a row
has multiple components, visible component links stay within that row; records and
costing are kept separate. Shop/Block/Level are displayed and carried forward, not
selected again. Direct costing is fixed to the selected component. Invalid parent,
component or cross-row context is rejected. Existing save redirects with component_id
infer its saved row, retaining context after save/deletion and on older links.

Register totals are recalculated on every load from the existing calculation state;
after saving, Close returns to the refreshed register. Calculation functions,
price-list lookup, output generation, historical records, immutable snapshots and
financial processing remain unchanged. The combined workspace exposed a pre-existing
Jinja dictionary-key collision in the full activity catalogue (grp.items); explicit
key access now renders the same catalogue correctly.

Focused checks: direct-hub/register suite **12/12 passed**, dashboard cleanup
**7/7 passed**, **19/19 total**, with git diff --check passing. Checks include the
three main buttons, saved Block A / LGF and GF rows, empty and populated row totals,
row-parent capture, optional root jobs, rejected foreign/cross-row contexts, single
Close and preserved record behaviour. Actual measurement saves in isolated
localhost/ait_local_db temporary tables use the unchanged calculation functions:
2 x 3 x 1 x 0.5 at R100 = R300, then length 4 = R400; Close shows the updated register.
Headless Chromium verifies the combined forms, adding a measurement row, fixed
component context and no script errors. Existing migration-based Project BOQ menu
assertions were aligned but that suite was not run. No migrations or full regression
were executed. Deployed Windows visual acceptance, native print and real email
remain unverified. Unrelated working-tree files are excluded.


## ProTrade Permanent Shop BOQ Register and Small Modals - 10 December 2026

Open BOQ now lands directly on **BOQ - [Shop Name] Register**, using the owned shop
and existing project resolution. The heading uses the shop name; the selected
project stays identified separately, with no merging of saved projects. Main menu
contains only **Project Setup | Output**, with Back top-right to ProTrade Dashboard.
The register stays visible during Setup, Output and the unchanged Activity workspace.
There is no intermediate clean hub or BOQ Register menu button.

Register columns are **Block | Level | Component | Activities | Total**. Components
have their own rows, Activity links and existing recalculated component totals.
Block and Level names appear once per group as edit buttons. Contextual + Add
Component, + Add Level and + Add Block buttons open a shared small native dialog.
A project-root Add Component row retains simple jobs without blocks or levels;
block-direct components and earlier levels without a block remain accessible.
Grand Total uses the existing full project summary, without a new costing source.

Add/edit dialogs use existing protrade_project_node columns and authenticated,
project/user-scoped create/update routes. They carry saved parent IDs rather than
asking for another Block/Level selection. Component choices include existing
catalogue categories and Custom Component; existing custom names, category
associations and component shape references are retained. Catalogue editing derives
the matching name/category server-side and rejects invalid choices or foreign nodes.
Saving commits through existing routes and redirects to the refreshed register,
closing the dialog. Block/Level edits preserve omitted shape references. No schema
change or migration was necessary, introduced or executed.

Project Setup now contains project information only. Separate saved projects,
archived projects and historical documents remain reachable through the collapsible
Saved projects and historical documents area, loaded explicitly via show_saved=1.
Activity links pass shop_id, project_id, parent_id and component_id. Activity workspace
templates, measurement/costing save handlers, calculation functions, price lists,
Output generation and historical/immutable snapshot handling were left unchanged.

Focused verification: direct-hub/register/modal suite **13/13 passed**, dashboard
cleanup **7/7 passed**, **20/20 total**; git diff --check passed. Covers direct shop
register heading, exactly two menu buttons, persistent register during workspaces,
grouped names, per-component rows and Grand Total, optional root jobs, exact Activity
context, stale sessions and rejected foreign/cross-row access. Headless Chromium
checks block editing, fixed-parent level/component capture, catalogue/custom choices,
and real route-body add/edit submissions through an isolated HTTP adapter with
mocked persistence; each save refreshes the register with its modal closed. Local
PostgreSQL temporary-table checks also verify catalogue edits, preserved hidden
values/shape references, and unchanged measurement-save/calculation refresh from
R300 to R400. Existing migration-based navigation assertions were aligned but that
suite was not run. No full regression or production database operations were run.
Live deployed Windows visual acceptance, native printing and real email remain
unverified. Unrelated working-tree files remain excluded.


## ProTrade Structural Modal Simplification - 10 December 2026

Block add/edit dialogs show Block Name only. Level add/edit dialogs show Level Name
only, with a datalist of existing level names that also accepts arbitrary new text.
Parent context remains hidden and fixed. Component-only controls are hidden and
disabled for Block/Level submissions. Modal-scoped hidden styling prevents Tailwind
block display classes from exposing hidden component controls.

Removed Shape Reference from the shared structural modal, including the component
dialog. Dependency review found shape_reference stored/loaded in hierarchy records
and copied into component/block summaries; measurement calculations use separate
measurement references and dimensions. Existing update SQL preserves shape_reference
when the field is omitted (CASE WHEN :update_shape), so no stored shape or measurement
references are cleared. Existing legacy forms and server field support remain.
Component catalogue/custom capture and activity association otherwise stay unchanged;
Activity workspace, calculation logic and save handlers were not modified.

Removed the Saved projects and historical documents section from the permanent
register. No records, historical snapshots, project routes or database data were
deleted. Existing explicit saved-project URLs still resolve with ownership checks.

Focused checks: direct-hub/register/modal **13/13 passed**, dashboard cleanup
**7/7 passed**, **20/20 total**; git diff --check passed. Chromium checks enforce
one visible name field for Block/Level even with block display styling, saved level
suggestions and free entry, disabled/omitted component fields, no structural shape
field, and unchanged catalogue/custom modal saves. Existing local temporary-table
checks confirm stored shape values survive omitted-field edits and measurements
still recalculate. Saved-section absence and explicit active/archived/unlinked
project access are checked without record changes. No migrations or full regression
were run. Deployed Windows visual acceptance remains unverified. Unrelated
working-tree files remain excluded.


## ProTrade Simplified Activities Workspace - 10 December 2026

Clicking Activity now hides the BOQ Register while the existing row workspace
continues to show its selected Block, Level and Component context. Close restores
the register through the existing context-preserving route. Project Setup and
Output still retain register visibility. Measurements and Costing templates,
calculation functions and save handlers are unchanged.

Replaced Suggested Checklist, inline custom capture and the expanded catalogue
interface with Category and dependent Activity dropdowns, a catalogue Unit display,
Add Activity and an Add Custom Activity modal. Category defaults to the component's
existing inferred/explicit category; the original full catalogue supplies the
options for every category. Selected catalogue codes are omitted from available
choices; Add is disabled when none remain. Units come directly from catalogue data
and remain authoritative in the unchanged server save handler, along with its
original default calculation basis. No catalogue records or financial data changed.

Existing selected activities, including custom records and their saved units, now
appear in an Activity | Unit | Remove register. Remove uses the existing owned
activity deletion route. Custom capture retains name, unit, calculation basis and
optional material specification in a small modal, using the existing authenticated,
CSRF-protected add route and fixed component context. Custom calculation basis
defaults to manual. No historical records are converted or rewritten.

Focused verification: direct-hub/activities suite **15/15 passed** and dashboard
cleanup **7/7 passed**, **22/22 total**; git diff --check passed. Chromium verifies
component category defaults, category-filtered activity choices, catalogue units,
selected-code omission and custom-modal capture/cancel. Actual add-route body checks
verify server-authoritative catalogue units/calculation modes, duplicate-code
protection, custom-unit capture and foreign component/project rejection. Existing
selected records/Remove controls, retained context, hidden register and Close
restoration are verified. Existing measurement-save/calculation and modal tests
also pass. No migrations or full regression were run; full regression is deferred.
Deployed Windows visual acceptance, native print and real email were not tested.
Unrelated working-tree files remain excluded.


## ProTrade Shop Setup BOQ Currency Query Fix - 10 December 2026

The supplied production log shows POST /mechanic/onboarding/process failing with
UndefinedColumn because initialise_shop_boq selected nonexistent mech_shops.currency.
Removed that column assumption. New BOQs now obtain currency through the existing
resolve_pt_local_currency(user_id, prefer_enrollment=True, session) resolver, using
the same ZAR fallback as the existing project-create route. Currency resolution
occurs only when creating a missing BOQ; existing and archived BOQs return unchanged.
Ownership validation, shop-row locking and caller-owned transaction remain intact.
No production schema change or migration is needed.

Corrected the isolated shop fixture to omit currency, matching the model and supplied
production failure. Tests verify initialisation without that column, use of a
resolved non-ZAR currency (BWP), repeat-save idempotence, archived preservation and
foreign-shop rejection. The earlier fixture incorrectly included the column and
therefore failed to detect this defect.

Focused checks: direct-hub/BOQ suite 15/15 and Shop Register suite 5/5, **20/20 passed**;
git diff --check passed. No migrations, full regression or production database writes
were run. Production Shop Setup must be retried after the code deploys; live success
has not been verified in this task. Unrelated working-tree files remain excluded.


## ProTrade BOQ Activity Register and Unified Price List - 10 December 2026

New BOQ activity selection now adapts the existing Unified Price List through
app.protrade_boq_catalog.quotation_catalogue, category_options, work_items_for and
the existing selected_price_list shop resolver. No new catalogue or rate store was
created. The project-specific activity catalogue is no longer an activity-selection
source; its existing component labels and captured historical records remain.
The existing costing rate picker now uses the same canonical adapter, including
unsplit combined rates, split material/labour rates and genuinely missing rates
rather than converting missing values to zero.

Category | Activity | Unit are dependent dropdowns. The selected catalogue unit is
automatic but editable using canonical/registered units. Permanent existing Price
List codes are reused unchanged, including its custom and legacy codes. New custom
definitions are managed through Edit Unified Price List, not duplicated in BOQ.
The activity-add endpoint accepts only an owned shop's canonical category/code and
captures that shop's current rates/source into the existing activity/cost tables.
Linear/area/volume units use the existing corresponding quantity modes; other units
start in manual mode. Unit overrides do not perform a rate conversion. Existing
component lump-sum double-count guards and code duplicate protection remain, with
an owned component lock serialising concurrent adds. Successful Add returns to the
fresh BOQ Register immediately.

The grouped hierarchy remains. Each saved activity code now has a separate register
row, Cost link and sum of its existing evaluated costing amounts. Grand Total still
uses the full unchanged project consolidation. Code clicks open a category reference
modal from the same shop's Unified Price List and highlight the selected code.
Earlier codes absent from the current list appear as explicitly labelled saved BOQ
activities in the modal; they are not renamed, converted, discarded or recatalogued.
Existing captured quantities/rates and issued historical snapshots are not repriced.

Cost hides the Register and opens the existing Measurements and Costing forms for
the selected saved activity, with owned project/component/activity context verified.
Cost rows are filtered to that activity; other component rows cannot be updated by
a scoped save. Measurement forms retain the existing component measurement store,
explicitly shared with its linked activities. Calculation functions and form layout
are unchanged; only scope/navigation, the scoped subtotal and suppression of unrelated
Quick Direct entry were added. Saves and deletes retain valid activity scope; Close
restores the full Register. Earlier component-costing links remain compatible.

Focused verification: BOQ direct-hub/integration 18/18, dashboard cleanup 7/7 and
Shop Register 5/5: **30/30 passed**; git diff --check passed. Tests use the actual
canonical assembler with shop-owned overrides, template/custom codes and combined
versus split rates; verify selection/units, duplicate prevention, invalid source
rejection, immediate register redirect and highlighted reference modal in Chromium.
Scope checks verify filtered costing, unchanged full register totals, foreign and
cross-row rejection and actual PostgreSQL temporary-table saves that update only
the chosen activity even when other cost IDs are posted. Existing measurement
recalculation, saved-record preservation and folder-independent shop checks pass.
No migrations, production database writes or full regression were run. Full
regression and deployed Windows visual/print/email acceptance remain deferred.
Unrelated working-tree files remain excluded.

## ProTrade BOQ Unit-Driven Costing and Register Cleanup - 10 December 2026

Supersedes the horizontal activity Cost workspace described above. Register activity
rows display only the clickable permanent activity code; the existing category
reference modal and saved legacy-code references remain. Cost has its own Action
column. Register columns wrap within the available width.

Cost opens one compact vertical activity costing form. Hours, Days, Each, Loads,
kg, t and other count units use direct quantity times an editable rate. Sum uses a
lump sum amount (manual quantity one). m, m2 and m3 support direct quantities plus
an optional length/width/height calculator that explicitly applies its result to
the direct quantity. New activities start in direct/manual capture, including
spatial units; new Sum rows initialise quantity one. Existing records retain their
saved units, rates, quantities, sources and linked calculation modes on load.

The existing owned-shop Unified Price List adapter still supplies initial combined
or material/labour rates and the editable rate picker. No catalogue/rate store or
schema was added. Irrelevant parameters are hidden without clearing their stored
values. Advanced linked modes retain linear/area/volume, volume allowances, sides
and activity-specific dimensions. Shared component measurements remain available
in an optional vertical advanced section for spatial/linked work; their existing
save/recalculation contract is unchanged. The client shows a live quantity/total;
server Decimal calculations remain authoritative. Scoped Save now returns to the
fresh Register with updated totals; Close returns without saving. Earlier
unscoped component workspaces and their direct-entry controls remain compatible.

Focused verification: `scripts/run_regression.py --files
 tests/test_protrade_boq_direct_hub.py --json tmp/boq_unit_checks.json`:
**19/19 passed**, zero failed/skipped/blocked, guarded localhost/ait_local_db.
Coverage includes all requested units, direct and dimensional totals, editable
combined/split rates, parameter visibility, existing linked capabilities, code-only
register/action cells, unchanged full consolidation, exact scoped quantity/rate
saves in PostgreSQL temporary tables, cross-row/user/shop rejection and existing
measurement recalculation. Headless Chromium verifies no script errors and no
horizontal overflow in the compact workspace at 375px. `git diff --check` passed.
No migrations or production database writes were run. Full regression is deferred
as requested; deployed Windows visual acceptance remains unverified. Unrelated
working-tree files are excluded.

## ProTrade BOQ Measurements and Costing Refinements - 10 December 2026

The activity workspace now separates the Measurements & Costing heading from the
activity code/description. Close is right-aligned alongside the heading; the
existing dashboard Back link is explicitly positioned at the hub's top-right.
Scoped costing uses semantic form cards with compact two-column input rows,
collapsing to one column on narrow screens. Save stays left; Total, Pricing Status
and Remove form one right-aligned group. Missing totals use a dash, with the reason
shown once in Pricing Status. Direct capture has one editable Quantity; linked
modes show their calculated quantity instead. Calculation-source controls remain
hidden until advanced work is selected or an existing linked mode requires them.
Material Group is hidden for non-material work without clearing saved grouping.

Description / Specification now has a searchable dependent dropdown plus + Custom.
Relevant descriptions come from the existing owned-shop Unified Price List,
filtered by category and unit. Custom text saves through the existing authenticated,
activity-scoped cost-item description field. Saved descriptions are reusable across
that shop's BOQs for the same category, activity code and unit, using the existing
cost records as the source; no separate dictionary, duplicated Price List entries,
schema migration or automatic repricing was introduced. Existing descriptions not
in the current Price List remain selectable. The lookup joins owned project,
activity, component and shop identities and never offers another shop's entries.

Numeric inputs, calculator results, quantities and totals display two decimal
places. Presentation formatting retains original numeric strings separately;
unchanged saved quantities/rates/parameters and dimensional products are submitted
at full precision. Explicit edits are likewise calculated before display rounding.
Optional shared measurement inputs follow the same precision-preserving display
contract; the authoritative server Decimal engine and existing save rules remain.

Focused verification: `scripts/run_regression.py --files
 tests/test_protrade_boq_direct_hub.py --json tmp/boq_refinement_checks.json`:
**21/21 passed**, zero failed/skipped/blocked, guarded localhost/ait_local_db.
Includes separate headings/Close/Back, dependent search and custom selection,
saved custom-description updates, saved-entry reuse across projects with foreign
shop/user exclusion in real PostgreSQL temporary tables, preservation of hidden
material groups, two-decimal and rounding-edge presentation with exact submitted
values, amended Price List rates, all unit modes, advanced calculations, scoped
saves, existing measurement recalculation and unchanged consolidation. Chromium
checks two-column layout and no horizontal overflow at 800px, 375px and 320px.
`git diff --check` passed. No migrations or production writes ran. Full regression
is deferred as requested; deployed Windows visual acceptance remains unverified.
Unrelated existing working-tree files remain excluded.

## ProTrade BOQ Simplified Price List Costing - 10 December 2026

Select from Price List is now the standard activity costing entry point. The
searchable owned-shop selector displays Description | Unit | Rate and automatically
copies the chosen description, unit and current combined/effective split rate into
local costing capture. Unit, quantity, description and rate can be amended without
writing back to the Unified Price List. A manual unit amendment requires an explicit
rate-confirmation checkbox; both adding and saving enforce confirmation server-side.
Changing the selection uses that selected item's own unit/rate basis. Missing rates
remain unpriced until entered, rather than becoming a zero rate.

+ Add Item saves another existing-table cost item beneath the same owned activity
ID and code, then restores its activity costing workspace for further capture.
+ Custom handles unavailable items. An untouched initial manual capture slot with
no quantity, description, measurement, parameters, specification or notes is filled
using its original ID; captured and advanced rows are not replaced or deleted.
Unamended split rates retain their material/labour snapshot; amended effective rates
are stored locally as combined rates. No duplicate catalogue or migration was added.
The existing component lock and lump-sum overlap guard apply to additions.

Captured items appear in a compact Description | Unit | Qty | Rate | Total | Remove
register. Selecting a description opens its retained editor; existing calculation
options, measurements, allowances, sides, split rates and dimensional functionality
remain available there. The former Advanced linked calculation checkbox is removed
from the standard flow. Live item totals and the activity subtotal update together;
the existing server Decimal consolidation aggregates every saved item into its
activity total and full main Register total. Removing one item does not cascade away
other items under a direct activity; parent cleanup occurs only after its last item.
Two-decimal presentation and original precision preservation remain, including
unit-driven Sum capture and optional m/m2/m3 dimensional calculations.

Focused verification: `scripts/run_regression.py --files
 tests/test_protrade_boq_direct_hub.py --json tmp/boq_price_workflow_checks.json`:
**22/22 passed**, zero failed/skipped/blocked, guarded localhost/ait_local_db.
Chromium verifies selectable description/unit/rate, automatic capture, Custom,
mandatory confirmation, dimensional capture, retained advanced editing, precise
numeric submission and no horizontal overflow at 800px/375px/320px. Real PostgreSQL
temporary tables verify initial-slot ID preservation, multiple items under one code,
combined/split snapshots, unit/rate overrides, custom sums, R60 activity and main
Register aggregation, invalid/foreign source and owner rejection, unchanged Price
List values, atomic unit-confirmation rejection and sibling-safe removal. Existing
measurement recalculation, saved records and scope checks remain passing.
`git diff --check` passed. No migrations or production database writes ran. Full
regression remains deferred as requested; deployed Windows visual acceptance remains
unverified. Unrelated existing working-tree files are excluded.

## ProTrade BOQ Item Costing and Dynamic Unified Price List - 11 December 2026

The Cost workspace header is BOQ - [Shop Name] Item Costing; other main Register
headings remain unchanged. Earthworks is a separately selectable component stored
through the existing component category field. Its activities use the existing
Unified Price List rather than another component catalogue. The Activity reference
modal shows Code and Activity only, with no Unit column or duplicated code rows.
The Measurements & Costing capture area has a light blue background.

Capture now presents Item Code (read-only), searchable/free-entry Description,
independent Unit, Quantity, Rate and calculated Total. There is no separate Select
from Price List control. Existing descriptions retrieve their permanent code and the
chosen unit's current rate; an unpriced unit stays blank until entered. A new code
is assigned on successful saving, so the preview truthfully says Generated on save.
Unit IDs UNIT-001 through UNIT-014 are permanent append-only identifiers in
app/program_mechanic/boq_dynamic_prices.py. Legacy Hour and existing Hours labels
retain their own identifiers; identifiers are not derived from activity position.
Two-decimal presentation, dimensional capture, sums, rate confirmation, multiple
items, advanced calculations, existing records and main Register aggregation remain.

Transaction capture and scoped costing amendments now create/update the existing
protrade_boq_items table in the same database transaction as the cost item. New
normalised descriptions receive the next unused ActivityCode-001/002/003 child
code under the authenticated shop. Existing matching descriptions reuse their
permanent codes, including earlier Price List codes rather than renaming them.
Each Item Code has a separate existing-table row per unit, retaining the other
units' rates. Shop-row locks precede component/cost locks, serialising code assignment
and duplicate checks. Database uniqueness covers code/unit and normalised captured
description/unit; project, activity, component, shop and user ownership are rechecked.
Captured rates update the current Unified Price List. No historical rate locking,
rate-version store, parallel Price List or duplicate catalogue was introduced.
Existing issued Output snapshots and the authoritative calculation engine remain.

The existing Unified Price List assembler, manual editor and Output now retain all
unit variants under the same code. Child items are excluded from the activity-code
selector/reference list and included in costing descriptions. Captured code/source
identity remains attached through the existing price_list_source reference.

**Required migration: protrade_dynamic_prices_026**, after protrade_project_boq_025.
The forward-only migration adds activity_code and unit_id to protrade_boq_items,
backfills permanent IDs for existing units without changing codes/rates/IDs,
replaces code-only uniqueness with code/unit uniqueness, expands allowed units and
adds the captured-description duplicate guard. No new pricing table is created.
Apply this migration before using/deploying the new ORM-backed Price List release.
BOQ readiness checks now detect missing dynamic columns and display a migration
notice. **Production migration was NOT executed or authorised by this task.** Follow
the production identity/approval protocol above before any production execution.

Focused verification: scripts/run_regression.py --files across BOQ direct hub
22/22, dynamic pricing/migration 2/2, Output 24/24 and Unified Prices 5/5:
**53/53 passed**, zero failed/skipped/blocked, 44.23s. Report:
tmp/boq_dynamic_final_checks.json. Guarded localhost/ait_local_db tests apply the
real migration only to temporary tables, preserve legacy identity/rates, verify
GEN-P03-001/002/003 generation, case/space duplicate prevention, independently
retained Hour/Day rates, latest rate updates on add/edit, source spoof rejection,
shop/user isolation and canonical multi-unit assembly. Chromium verifies new heading,
single searchable description, code retrieval, permanent unit IDs, light blue
capture, unit-driven calculations, precision and responsive layout. Existing Output,
quotation preservation, scoped saves, consolidation and removal checks pass.
git diff --check passed. No production writes or full regression ran. Full regression
and live Windows acceptance remain deferred. Unrelated working-tree files excluded.


## ProTrade 026 Render execution cursor correction - 11 December 2026

The user reported ProgrammingError SQLSTATE 42601 during manual production
execution. Local PostgreSQL reproduction identified the first failed migration
statement as ALTER TABLE protrade_boq_items ADD COLUMN activity_code VARCHAR(50).
That SQL is valid. The supplied execution wrapper's fingerprint function called
conn.execution_options(stream_results=True), which mutates a SQLAlchemy 2
Connection in place. Subsequent DDL was incorrectly sent through a PostgreSQL
server-side cursor (DECLARE ... CURSOR FOR ALTER TABLE), causing the syntax error.
Earlier focused migration tests passed because they did not exercise this wrapper.

The actual migration now defensively disables streaming before DDL; its schema,
unit backfill and revision ancestry are unchanged. The corrected operational entry
point is scripts/protrade_dynamic_prices_026_execute.py. Its fingerprint uses
per-statement streaming options and closes the cursor before DDL. It pins the
corrected migration's normalised source hash, avoids application startup, uses only
the deployed service's assigned DATABASE_URL, and retains configured/driver host,
login/effective/active role, database/schema/port, DDL ownership/privilege, all-head
ancestry and exact single-revision plan guards. It verifies original price rows
and unrelated heads before commit and schema/revision readiness after commit.
The user has already confirmed backup completion; no backup waiver is inferred.

Manual Render command after deploying this correction:
python scripts/protrade_dynamic_prices_026_execute.py

Read-only pending-revision check:
python scripts/protrade_dynamic_prices_026_execute.py --verify-only

Both paths first use SET TRANSACTION READ ONLY to verify 025 ancestry, 026 pending
and absence of partial 026 columns. --verify-only performs no migration or writes.
The default path rechecks under locks, then executes only 026 transactionally.
Neither changes roles, uses historical credentials, stamps revisions or runs
unrelated migrations. Do not use the earlier inline execution command.

Production revision status remains UNVERIFIED BY AGENT: no connected Render tool
or production database connection was available. The failure report does not alone
prove rollback; obtain the read-only command's output before claiming production
remains at 025. No production migration or production SQL was executed by the agent.

Focused local verification: tests/test_protrade_boq_dynamic_prices.py, **4/4 passed**
on guarded localhost/ait_local_db, including the leaked-streaming reproducer,
corrected real DDL, precision/identity preservation, non-leaking operational
fingerprint, actual Alembic 025-to-026 execution, rollback to 025 with no partial
columns, preservation of an unrelated head, and successful local commit to 026.
Report: tmp/boq_026_fix_checks.json. git diff --check passed. Full regression and
production verification remain deferred. Unrelated working-tree files excluded.

## ProTrade BOQ Alphabetical and Activity-Scoped Selections - 11 December 2026

Component, Activity, Description and Unit choices now sort alphabetically by their
displayed names. Component category choices and legacy component selectors sort at
render time; activity choices and their unit lists sort on dependent updates.
Activity references and row component navigation also sort by displayed name.
Description suggestions/specifications and unit dropdowns sort without changing
permanent IDs or saved selections. Placeholder and Custom actions remain anchored.
Existing registers and calculation data are not reordered or rewritten.

Item Costing uses activity_price_options after the existing authenticated shop
Price List lookup. Only rows whose parent_activity_code matches the selected
Activity Code, or the activity's own unassigned legacy code, are selectable within
its category. Unrelated unassigned legacy rows no longer bypass the filter. The
same rule validates submitted item sources, and saved specification suggestions
are filtered server-side to the current activity/category and owned shop. Saved
legacy source-code labels and current descriptions remain visible in the retained
editor even when those sources are no longer offered for new capture.

Free-entry descriptions still save automatically through the existing Unified
Price List capture helper, with permanent activity child codes, unit-specific
rates and duplicate protection. Code lookup now restricts unassigned legacy rows
to their own Activity Code. Typing a description matching an unrelated legacy row
therefore creates/reuses the current activity's item without changing the unrelated
row or borrowing its permanent code. No parallel catalogue, schema change or new
migration is introduced; existing migration 026 and its execution safeguards remain
unchanged. Calculations, precision, ownership checks and Output logic are retained.

Focused verification: scripts/run_regression.py --files
 tests/test_protrade_boq_direct_hub.py tests/test_protrade_boq_dynamic_prices.py
 --json tmp/boq_selection_checks.json: **27/27 passed**, zero failed/skipped/blocked,
11.70s on guarded localhost/ait_local_db. Chromium checks component/activity/unit/
description alphabetical order, preserved activity-unit updates, activity references,
scoped suggestions and saved legacy labels. PostgreSQL checks reject unrelated and
foreign sources, create permanent child codes for new descriptions, reuse normalised
names without duplicates and preserve unrelated legacy rates/codes. Existing scoped
saves, totals, calculations, source isolation and migration cursor checks pass.
git diff --check passed. No production writes or full regression ran. Full regression
and live Windows acceptance remain deferred; unrelated working-tree files excluded.

## ProTrade BOQ Editable Description Dropdown and Submit Confirmation - 11 December 2026

Description capture is an editable searchable combobox with an always-visible
arrow button and an alphabetically ordered listbox. The existing server-side
Activity Code/category and authenticated shop filter remains the source of its
choices; unrelated items are not exposed. Users can select with the mouse or
Arrow Up/Down and Enter, dismiss with Escape/Tab/outside click, or type a new
description without selecting an existing option. ARIA expanded/active-option
states track the listbox. Selecting an existing description retains automatic
Item Code and unit-rate retrieval; new descriptions continue through the existing
Unified Price List capture helper and permanent-code generation.

Supersedes the earlier amended-unit rate-confirmation requirement. Removed the
Confirm rate for amended unit checkbox from new capture and retained editors,
its JavaScript state/required handling, and its server validation on add/save.
+ Add Item confirms the entered unit, quantity and rate; Save remains the explicit
submission for existing item amendments. Registered-unit/identifier checks,
non-negative numeric validation, activity/shop ownership, allowed Price List
sources, permanent Item Codes and separate per-unit rates remain enforced.
Existing calculations, precision, measurements, records and Output logic remain.
No schema change or new migration is required.

Focused verification: scripts/run_regression.py --files
 tests/test_protrade_boq_direct_hub.py tests/test_protrade_boq_dynamic_prices.py
 --json tmp/boq_dropdown_checks.json: **27/27 passed**, zero failed/skipped/blocked,
12.02s on guarded localhost/ait_local_db. Chromium checks visible arrow, scoped
alphabetical choices, typed filtering, mouse/keyboard selection, Escape dismissal,
free entry, absence of confirmation controls, valid submission after unit amendment,
precision and responsive layout. Real PostgreSQL checks amended add/save without
confirmation flags, permanent-code reuse/creation, separate per-unit latest rates,
foreign-source rejection and unchanged existing calculations/consolidation.
git diff --check passed. No production writes or full regression ran. Full regression
and live Windows acceptance remain deferred. Unrelated working-tree files excluded.

## ProTrade BOQ Item Register Editing in Blue Capture - 11 December 2026

Each Item Register row now has explicit Edit and Remove actions. Edit loads the
selected authenticated activity's item into the existing blue capture block,
including its description, stored Item Code, unit, full-precision quantity/rates
and applicable calculation settings. + Add Item becomes Save Changes with Cancel.
Cancel resets capture to add mode without sending a request or changing saved
register values. The separate per-item editing forms/blocks below the register
are removed. Calculation options and optional shared component measurements now
sit inside the blue edit flow; earlier unscoped component workspaces remain compatible.

The existing costing save route handles edit submissions with a strict single-item
editing_item_id/cost_item_id scope. It rechecks project, component, activity, user
and shop ownership, validates numeric values, registered units and linked measurement
ownership, then updates that existing cost record rather than inserting another.
The permanent Item Code is resolved from the saved owned Price List source on the
server, not accepted from the browser. Description amendments retain that code and
update its existing Unified Price List unit variants. A newly used unit creates only
its missing rate variant; repeated saves upsert it without duplicate cost/price rows.
Descriptions belonging to another Item Code in the activity are rejected rather than
silently merging permanent identities. Other captured items and existing notes remain.

One capture calculator now serves add/edit, including direct quantities, sums,
optional dimensions, linked linear/area/volume, volume allowances, sides,
activity-specific dimensions and material/labour rates. Two-decimal formatting keeps
unrounded saved values/parameters for submission. The form sends only the active
item through the existing field contract; other rows are not submitted for editing.
Saving returns to refreshed Item Costing, and the existing server calculation engine
updates the item/activity/main Register totals. No calculation engine, Output or
schema migration changes were introduced.

Focused verification: scripts/run_regression.py --files across BOQ direct hub
22/22, dynamic pricing/edit/migration 5/5 and Output 24/24: **51/51 passed**, zero
failed/skipped/blocked, 38.06s on guarded localhost/ait_local_db. Report:
tmp/boq_inline_edit_checks.json. Chromium verifies explicit row actions, loading into
the blue form, retained codes, Save/Cancel modes, absence of old editors, precise
single-item payloads, Cancel restoration, unit/dimensional/advanced calculations and
800px/375px/320px overflow checks. PostgreSQL verifies unchanged item IDs/counts,
rename/unit updates with retained codes, exact activity-total changes, repeat-save
duplicate prevention, preserved other-unit rates/notes/parameters, conflict rejection
and cross-shop/multi-row/foreign-measurement rejection. Existing Output checks pass.
git diff --check passed. No production writes or full regression ran. Full regression
and live Windows acceptance remain deferred; unrelated working-tree files excluded.


## ProTrade BOQ Shared Measurement Engine - 11 December 2026

The agreed architecture is **Capture once -> Reuse measurements -> Calculate
quantities -> Apply rates -> Produce BOQ**. Preserve the existing Block -> Level ->
Component -> Activity -> Item Costing hierarchy, legacy metre-based measurements,
manual costing, advanced calculations, records, issued snapshots and shop isolation.

New geometry lives in the shared Geometry & Measurements Register on existing
block/level/component nodes. Capture dimensions in millimetres and compute using
Decimal precision; format inputs and results to two decimals without rounding
stored inputs. Rectangle, right-triangle, circle and line sections retain permanent
section IDs. Geometry inheritance keeps a permanent structural UUID across levels,
reuses current parent measurements and permits explicit additions, deductions,
modifications and height-reference overrides. Saved identity/node/parent cannot be
reassigned; stale revisions are rejected. Missing dimensions/targets, height
inconsistencies, unreviewed overlaps and invalid net quantities produce warnings.

Keep gross, declared overlaps, deductions and net separate. Gross is the default
quotation quantity; no automatic overlap or deduction reduction. Net requires
explicit overlap review and complete inputs. Sections currently stitch declared
quantities, not a spatial union; shared boundaries, alignment and overlaps need
review. Do not claim coordinate-based overlap detection or infer missing geometry.
Floor-to-floor, underside-of-slab, underside-of-beam and finished-ceiling heights
are independent explicit references. FAR area classifications and configurable
exclusions remain independent of construction quantities; no statutory exclusions
or site-area ratios are assumed.

Cost items explicitly reuse compatible ancestor/component geometry through m,
m2 or m3 metrics; linked quantities and activity/project totals resolve live.
Descriptions/rates still use the existing Unified Price List with permanent codes
and independent unit rates. Geometry saving never changes rates. Output discloses
quantity basis, gross/overlap/deduction/net and applicable warnings; existing issued
snapshots stay immutable. Show Block defaults to All Blocks and filters only rows,
keeping all Register columns and the full-project Grand Total. Item Code is absent
from visible capture, remains automatic/in the Item Register, and Description
spans the capture width.

The pure engine and component extension contract are in
app/program_mechanic/boq_measurement_engine.py. Persistence, ownership and cost
bindings are in boq_geometry.py. Register component calculators with explicit
required specifications; never invent engineering values. Progressively develop
Earthworks, Foundations, Columns, Beams, Floor slabs, Retaining walls and Roof level
against actual BOQs. Their specialised concrete/steel/formwork/waterproofing/
drainage/etc. calculations remain pending; the common geometry foundation is
available now. Coordinate/polygon union and drawing import are future extensions.
See docs/protrade_measurement_engine.md for exact semantics and extension scope.

Migration **protrade_geometry_027**, after protrade_dynamic_prices_026, adds only
the shared geometry and geometry-cost-link tables, indexes, constraints and scope/
identity triggers. No existing measurement, price or financial rows are rewritten.
Existing BOQ remains usable before migration; new geometry capture is gated.
Provide docs/protrade_geometry_027_render.sql (complete PostgreSQL transaction,
revision tracking, identity/revision guards and rerun protection), separate
verification SQL in docs/protrade_geometry_027_verify.sql and the guarded manual
Render Shell script scripts/protrade_geometry_027_execute.py. Follow the verified
production protocol above; the deployed service and SQL editor remain distinct
connection contexts. Do not weaken identity guards or use SET ROLE. Production
execution remains paused and requires separate authorisation/current backup.
No production connection or migration is part of this task. Full regression is
deferred until progressive measurement-engine development is complete.

Focused verification completed: 59/59 checks passed via scripts/run_regression.py
--files tests/test_protrade_boq_geometry.py tests/test_protrade_boq_direct_hub.py
tests/test_protrade_boq_dynamic_prices.py tests/test_protrade_output.py. This covers
local PostgreSQL schema/ownership/revision/rerun/rollback and live quantity helpers,
engine precision/inheritance/FAR/warnings, Chromium capture/filter/mobile checks,
and existing Price List/Output. Python compilation and git diff --check passed.
No full regression, production migration or live Render/browser verification was
performed. Local rehearsal is not a restored-production-database rehearsal.


## ProTrade Migration 027 Verification Correction - 11 December 2026

The prior 027 execution wrapper/manual SQL incorrectly counted all pg_constraint
rows and required 16. Local PostgreSQL 17.5 met that count; PostgreSQL 18 also
catalogues NOT NULL as contype=n. An actual isolated local PostgreSQL 18.1 run
confirmed 31 entries: 16 traditional constraints (5 CHECK, 8 FK, 2 PK, 1 UNIQUE)
and 15 NOT NULL entries (10 geometry, 5 cost-link). The original migration DDL is
correct and remains unchanged. The six required indexes are unchanged.

Do not raise the blanket expected count or ignore NOT NULL verification. The
canonical migrations/sql/protrade_geometry_027_verify.sql now verifies the exact
16 traditional constraint names/types/definitions, FK references/deletion actions,
validation/enforcement/deferral, and the complete 16-column nullability matrix.
On PostgreSQL 18+ it additionally checks exactly one validated/enforced single-
column NOT NULL entry for each of the 15 required columns. Unexpected, missing,
weaker, unvalidated or unenforced constraints remain failures. The Render wrapper
executes this canonical SQL and pins its source hash. Both the complete Render
SQL and separate post-execution SQL embed the same verification, checked by tests.
All identity, hostname, revision-plan, unrelated-head, transaction and source
safeguards remain intact. No SET ROLE, stamping, grants or production repair was
performed. This correction needs no new migration revision or schema change.

Focused checks passed 11/11 on local PostgreSQL 17.5 and 11/11 on isolated local
PostgreSQL 18.1 (both loopback databases named ait_local_db). They run the actual
Alembic upgrade and wrapper verification, confirm the PostgreSQL 18 catalogue
count discrepancy, exercise successful commit/read-only verification, reject
missing/weaker/replaced/unvalidated/extra constraints and relaxed nullability,
and verify transactional rollback, existing fixture data and unrelated real
Alembic head preservation. Complete manual migration/revision/verification SQL,
rerun, failure rollback, separate verification queries, pinned sources and local
URL rejection before connecting are checked. The temporary PostgreSQL 18 cluster
is stopped after testing. No production connection or execution and no full
regression. This was not a restored-production-database rehearsal.

After deployment the corrected operator command remains:
python scripts/protrade_geometry_027_execute.py --backup-confirmed
It includes post-migration verification and uses the verified deployed-service
connection protocol above. Production state is not assumed from the reported
failure; preflight must verify it. See docs/protrade_geometry_027_verification_fix.md
for the precise comparison, test evidence and execution instructions. Complete
Render SQL: docs/protrade_geometry_027_render.sql. Separate verification SQL:
docs/protrade_geometry_027_verify.sql. Production execution remains with the user.


## ProTrade Contextual Measurements and Foundation Take-off - 11 December 2026

The current workflow supersedes the earlier main-menu Geometry & Measurements
entry. Keep only Project Setup and Output on the main BOQ menu. Access Measurements
from the relevant Block, Level or Component. Hide the BOQ Register whenever a
workspace opens; Close restores it, retaining the block filter and scroll context
in project-scoped session storage. Invalid/foreign measurement-node context is
rejected. Context-free old measurement links return to the Register.

Keep technical geometry/section IDs internal and permanent. Display editable
references such as AB, BC, CD, EA and B1, including inherited-section selections.
Show results first and keep inheritance, height references, FAR classifications,
exclusions and section operations under contextual options. Preserve unknown saved
JSON fields and existing measurements; do not recreate records to simplify the UI.

Foundation / Footings is the first enabled component take-off. Capture rectangular
trench layout segments and column-base counts/dimensions in mm. Derive excavation,
concrete, reinforcement, formwork and backfill only from sufficient explicit inputs.
Concrete needs its own dimensions unless the user chooses the measured segment
length. Reinforcement needs each bar group's count, length and specified kg/m;
never invent a density, kg/m3 allowance, bar spacing, cover or lap/bend length.
Formwork needs explicit formed length, height and faces. Backfill needs excavation,
concrete and entered other displaced volume (including explicit zero if none).
Bar counts and formed faces are whole numbers. Missing specifications/dimensions
remain incomplete; negative residuals/net and inconsistent volumes are flagged.

Keep Gross, Overlap, Deductions and Net separate. Gross is the quotation default;
overlap sections are declared, not automatically detected/deducted. Net requires
review and complete measurements. Gross backfill is the physical excavation less
known displacement before declared overlap adjustments. Include separate trench
and column-base quantities so one activity cannot automatically borrow the other's
concrete/excavation/steel/formwork/backfill totals. The concise summary shows totals,
with the trench/base breakdown expandable. FAR remains independent.

Ordinary items such as TLB hire use the simple unit/quantity/rate form, hiding
measurement controls. Applicable items may automatically use a unique compatible
captured quantity; explicit item descriptions take precedence over the activity.
Multiple layouts require selection, and ambiguous descriptions/blinding layers are
not guessed. Keep manual override and existing manually entered items on edit.
Existing advanced calculations remain available where applicable. Retain permanent
Item Codes, the existing Unified Price List and unit-specific rate updates. Live
measurement changes recalculate quantities/activity totals/Output without changing
prices. Incomplete linked quantities never silently use a manual fallback.

Migration 027 and its schema/identity/verifier guards remain unchanged. No new
migration is required. Store per-item quantity choices in the existing geometry
JSON cost_quantities map alongside the existing cost-link association/basis. This
map is server managed; geometry capture cannot overwrite it. Changes increment
the existing revision and stale saves fail. Preserve shop/project/user ownership,
level inheritance, records, snapshots and existing Output.

Automatic spatial overlap detection, coordinate closure/union and drawing import
remain OUTSTANDING; measured sections and declared overlaps require review. More
detailed foundation engineering and other components remain progressive against
actual BOQs. Do not infer missing structural specifications. See
docs/protrade_measurement_engine.md for formulas, scope and remaining work.
Production has not been accessed or changed. Full regression remains deferred.


Focused verification completed: 71/71 unique checks passed across BOQ direct hub,
shared geometry, foundation measurements, dynamic prices, Output and migration 027
verification. Final affected save/navigation suites passed 15/15 after ensuring
Save reopens the saved layout/results. Coverage includes rectangular trench/base
formulas, multiple bar groups, missing specifications, separate trench/base scope,
manual override/hire simplicity, ambiguous sources, explicit overlap/net review,
precision, inherited changes, live costing totals, kg/t conversion, reserved JSON
binding preservation, stale/foreign-scope rejection, filter restoration and mobile
width. Python compilation and git diff --check passed. No full regression or
production verification/execution was performed. Migration 027 DDL, source hashes,
execution wrapper and PostgreSQL scripts have not changed.


## ProTrade Level Footprint and Segment Register - 11 December 2026

Click the Level name (for example Block A / LGF) to open its footprint workspace.
Keep the separate Edit Level action and existing contextual Measurements access.
There is one workspace open; Close restores the BOQ Register and its saved filter/
scroll context. No new main-menu entry is introduced. Reuse the Level's existing
assigned Component and Activity records; do not create another construction or
price catalogue. The footprint screen does not add component records implicitly.

Footprint labels ABCDE generate AB, BC, CD, DE and EA, including the closing edge.
Use distinct labels; comma/space-separated labels such as A1, B1, C1 are supported.
Persist shared segment lengths in mm once at Level scope. Each segment retains a
permanent internal ID; readable references are displayed. Changing labels retains
removed segments and their measurements in the existing JSON for safe restoration;
unchanged or restored references retain their IDs and dimensions. Do not silently
delete old activity dimensions or recode existing geometry.

Use migration 027's existing protrade_boq_geometry JSON footprint object. Its
segments hold length_mm and signed optional x_mm/y_mm. Its activities map uses
existing activity IDs, server-verified component ownership and applicable dimension
profiles; activity dimensions refer to permanent segment IDs and contain widths/
thicknesses/depths, never copies of the shared length. Keep cost_quantities and
unknown saved JSON intact. Save is transactional with the existing optimistic
revision; project locking prevents duplicate new footprints from stale tabs.
Legacy geometry capture rejects editing a footprint and directs it to its Level,
so segment lengths cannot acquire a second source of truth. Existing non-footprint
measurements remain unchanged and accessible.

For Foundation / Footings -> Concrete Strip Foundations, display Segment, Length
(mm), Width (mm), Thickness (mm), Volume (m3), and Total. Calculate each row as
length x width x thickness / 1e9 with Decimal precision on the server. Supported
foundation trench/volume activities use Depth; surface activities use Width/Area;
linear activities use Length. Only adapt segment columns within this workflow.
Column bases, formwork face schedules, hire/manual units and other construction
components are not newly developed by this task; retain their existing Item
Costing/measurement paths. Do not assume dimensions or engineering specifications.

Switching activities retains their independent captured widths/thicknesses/depths
and immediately reuses current shared lengths. Preserve unsaved activity drafts
until Save. Highlight absent/zero required dimensions and leave the affected row
and overall activity total incomplete; do not price a partial subtotal. Numerical
displays use two decimals while raw capture precision is retained. Directional
X/Y dimensions allow signs and remain separately captured for later footprint
area/closure work. No area, orientation, right angles, vector length or closure is
inferred from labels or scalar lengths. No new spatial overlap calculation.

Existing Item Costing can select the exact captured activity quantity from the
Level footprint, with gross as default. Validate the activity/component identity
as well as project/user/shop ownership and compatible units when binding. A shared
length edit recalculates dependent captured activity quantities and their linked
BOQ totals through the existing engine; rates, Unified Price List and Output paths
remain intact. An item's activity cannot borrow another activity's captured sizes.
No historical rate locking or new catalogue is added.

Scope is restricted to this footprint/segment workflow. Migration 027, its SQL,
identity/source guards, other records, inheritance and FAR infrastructure are
preserved. No schema migration or production operation is required or authorised.
Full regression remains deferred. Test this workflow before adding more components.
See docs/protrade_measurement_engine.md for capture semantics and limitations.


Focused verification for the footprint workflow: 77/77 unique checks passed across
footprints, direct BOQ hub, shared geometry, existing foundation take-off, dynamic
prices, Output and migration-027 verification (scripts/run_regression.py --files).
The new checks cover closing-segment generation, exact Decimal volumes, missing
sizes, signed X/Y and precision-preserving save, activity switching, responsive
capture, live shared-length updates, local PostgreSQL save/reload, archive/restore
of segment identities, stale/duplicate/foreign-scope rejection, unchanged old
geometry and exact activity-to-cost bindings. Python compilation and git diff
--check passed. Existing migration files, execution wrapper and PostgreSQL scripts
are unchanged. No additional component, production operation or full regression.


## ProTrade BOQ Five Workflow Fixes - 11 December 2026

For BOQ shops the dashboard Action cell now contains Open BOQ and Debtor Register;
Open BOQ replaces Price List and is absent from the Service cell. Other shops retain
Price List and Debtor Register. Do not remove Unified Price List access from its
existing activity-management/costing paths or change non-BOQ shop behaviour.

The Register has no repeated Measurements links. Block and Component names open
contextual measurements; Level names open their footprints. Separate Edit actions
retain name/category editing. Keep activity codes on the component row, with
Activity and Cost side by side in the Action cell. Multiple activity codes remain
on that component row with correctly paired actions and preserved activity IDs.
The component total remains aggregated; Grand Total remains the whole project.

Clicking an activity code opens its activity_measure workspace, not the reference
modal. Resolve the owned component/activity and parent Level server-side. Use saved
footprint segments and the selected activity's applicable measurement columns;
prefer its uniquely saved footprint if multiple records exist. Hide component/
activity selectors and footprint-setup controls in this activity-specific view.
Lengths and directional dimensions come from the saved Level footprint and cannot
be overwritten by an activity save. Save accepts dimensions for that selected
activity only and returns to that activity's register. Quantities remain ready for
existing Item Costing through the activity_ID binding. Close restores the Register
and stored filter/scroll context. If no Level footprint exists, direct the user to
capture it; retain existing component/manual measurement paths without inventing
quantities or developing additional component calculations.

New, previously unsaved template activity definitions receive shop-scoped component
codes such as FND-001 (Foundation / Footings), EWK-001, COL-001, BM-001 and SLB-001.
Use the existing Unified Price List as the permanent definition/reservation store;
no second catalogue, code table or migration. Serialise allocation with the owned
shop lock before the component lock. Scan existing shop codes/activities for the
next sequence, materialise once, and reuse the definition/source for repeated adds.
Retain its row even if a BOQ activity is deleted so a permanent code is not recycled.
Existing persisted Price List codes and previously registered legacy template codes
remain established and unchanged; never recode existing activities, price items,
cost sources, footprint activity IDs or issued snapshots. Initial costing keeps the
canonical owned source and current rates. New captures retain independent units and
existing Price List update behaviour.

Scope is only these five workflow fixes. Migration 027/schema/verification and
production scripts are unchanged. No production operation or full regression is
authorised/performed. Existing calculations, manual costing, records, shop isolation
and measurement infrastructure remain preserved.


An existing generated component definition selected for a different component type
resolves that target component's canonical code; its original Price List row and
all earlier associations remain unchanged. Reuse an existing target definition
rather than issuing a duplicate. Unclassified legacy saved codes remain established.

Focused verification: 80/80 unique BOQ checks passed across workflow fixes, footprint,
hub, geometry, foundation take-off, dynamic prices, Output and migration-027
verification. The final affected allocation/workspace suite also passed 3/3 after
checking cross-component definition reuse. Coverage includes dashboard placement,
contextual names/no Measurements links, component-row codes and paired actions,
activity-specific saved-segment capture, read-only shared dimensions, activity-only
save/Costing availability, code reservations/reuse/non-recycling, established
codes/rates/source preservation and shop isolation. Python compilation and git
diff --check passed. No schema changes, production operation or full regression.

## ProTrade BOQ Three Workflow Corrections — 11 December 2026

This section supersedes the preceding separate Edit actions and generic-code
preservation rules only within the correction scope below. Block, Level and
Component names open their contextual workspace, which contains Save Name. Do not
restore separate Edit links. Close restores the Register context.

Permanent component coding convention:

| Component | Prefix |
| --- | --- |
| Earthworks | EWK |
| Foundation / Footings | FND |
| Columns | COL |
| Beams | BEM |
| Floor slabs | SLB |
| Retaining walls | RTW |
| Roofing | ROF |

| Foundation code | Activity |
| --- | --- |
| FND-001 | Trench excavation |
| FND-002 | Concrete strip foundations |
| FND-003 | Column bases |
| FND-004 | Reinforcement |
| FND-005 | Formwork |
| FND-006 | Backfilling |

Reserve these six numbers regardless of capture order; additional Foundation
activities start at 007. Other component sequences start at 001, padded to at
least three digits. Use owned shop locks and the existing Unified Price List
definitions/reservations; never create a parallel catalogue or recycle codes.
The new BEM, RTW and ROF prefixes supersede BM, RET and ROOF for new definitions.
Preserve already established non-generic codes, including GEN-P03. The same
definition can be reused across levels; a code must not describe different work.

Existing generic BOQ-STD activities require the explicit data-only repair described
in docs/protrade_boq_code_convention.md. Map actual component category (or exact
recognised component name) and activity description. Foundation aliases are
explicit, not inferred specifications. Unclassified descriptions, semantic code
collisions, duplicate activities in one component and ambiguous Price List parent
references abort the transaction for review. Preserve activity IDs, measurement
bindings, costing rows/source IDs, Item Codes, rates, quantities, Output snapshots
and unrelated shops. Only activity codes and unambiguous Price List parent-code
metadata are corrected; reserve missing definitions in the existing Price List.
The owned Costing source remains selectable after correction. No schema or Alembic
revision change is required. Production repair has NOT been executed.

Use scripts/protrade_boq_code_repair.py --plan for a read-only reviewed plan. Its
explicit --apply --backup-confirmed mode is for an authorised operator after a
current backup and successful verified service-identity/ancestry checks. It reuses
the production protocol, checks configured/driver host and actual login/runtime
role, and retains every Alembic head. No SET ROLE, credential fallback or stamping.
The complete manual Render SQL and separate verification SQL are supplied beside
the procedure. Do not run either production write path without authorisation.

Clicking an activity code opens its scoped segment measurement register directly:
saved footprint segment references and shared lengths, applicable dimensions,
automatic quantities, Save and Close. No generic geometry or intermediate screen.
Without saved segments show an inline missing-footprint notice, not fabricated
measurements. Activity saves preserve shared lengths and other activity captures;
quantities continue into existing Costing. Develop no additional components here.
Full regression remains deferred; use focused BOQ checks and local PostgreSQL only.

Focused verification for the three corrections: 85/85 unique checks passed
across code convention, workflow fixes, hub, footprints, foundation measurements,
dynamic prices, geometry, Output and migration-027 verification. Local PostgreSQL
covered complete data repair, idempotency, collision/ambiguity rollback and
unrelated Alembic heads. The exact 10,234 x 600 x 250 mm segment displays 1.54 m3.
Python compilation and git diff --check passed. No production operation, permanent
schema change or full regression was performed.


## ProTrade BOQ unit capture and name editing ? 12 December 2026

This instruction supersedes the earlier contextual name-click workspaces. Block,
Level and Component names open the existing modal for name-only editing with
Save and Cancel. Do not submit category, geometry, dimensions, footprint or
activity edits from that modal. Creation retains its existing component choices.

The Register shows clickable activity codes without descriptions, retains the
reference modal infrastructure, and places Cost in its own action column. Activity
codes open the compact vertical unit costing form. Keep scoped measurement capture
inside that activity workflow, including access to existing segment infrastructure.
Hours, Days, Each, Loads, kg and t use quantity times rate; Sum uses a lump sum;
m, m? and m? allow direct quantity or the optional dimensional calculator. Reuse
Unified Price List defaults with editable rates and automatic totals. Preserve
advanced saved calculation modes, source bindings, precision and shop ownership.
Save returns to the Register with recalculated totals; Close restores the Register.
Main Register Back returns to the ProTrade Dashboard.

No schema changes, migrations or production database operations. All testing is
on HOLD by the latest user instruction; no focused checks or full regression
were executed for this change. Existing records and measurement infrastructure
are retained. Browser layout and live workflow verification remain pending.


## BOQ Component dropdown and activity code correction (12 December 2026)

Supersedes earlier name-only Component editing and numeric activity-code formats.
Edit Component reuses Add Component's alphabetical dropdown, defaulting to the
saved name; existing custom names remain editable via Custom Component. Save
updates the same node; never recreate activities or costing associations. Block
and Level editing remain name-only.

Use exactly six alphanumeric characters plus a hyphen: GEN-P03 (existing General
Works convention), EWK-E01, FND-F01, COL-C01, BEM-B01, SLB-S01, RTW-R01 and
ROF-R01. Foundation sequence remains FND-F01 trench excavation, FND-F02 concrete
strip foundations, FND-F03 column bases, FND-F04 reinforcement, FND-F05 formwork,
FND-F06 backfilling; additional Foundation definitions begin at FND-F07. Reserve
these first six regardless of capture order. Stop exhausted two-digit sequences
for review rather than increasing the format length or recycling codes.

Pending Python/SQL generic-code repair paths and their source hashes use the new
format. Preserve all identity, ancestry, locking, collision, duplicate, financial,
geometry and record-preservation guards. Reuse canonical Unified Price List
definitions; retain original Item Codes, activity IDs and source associations.
Existing non-generic numeric codes require explicit review and are not silently
renumbered by this generic-only repair. No repair was executed; no production
access or schema change. All testing, including focused checks, remains on HOLD.


## BOQ activity modal, measurements and navigation (12 December 2026)

Supersedes earlier activity-code-to-Item-Costing navigation and the full Activity
workspace. Each saved activity's Activity action opens a simple component-specific
dropdown modal, defaulting to that saved activity, with Save and Cancel. Components
without activities use the same modal to select their first activity. Resolve the
corresponding permanent code through the existing shop-owned catalogue allocator.
Save changes an existing activity in place, retaining its ID, saved measurement
unit, costing rows/source associations and captured measurements. Reject duplicate
component targets; an unchanged saved selection does not rewrite any records.

Activity codes open activity-specific measurement capture. Metric activities retain
the scoped segment workflow; non-geometric activities show simple quantity capture
for their existing manual costing rows. Quantity-only saving updates quantities
without changing rates, Price List sources, calculation modes or geometry bindings.
Saved calculated/linked quantities remain derived. Cost alone opens Item Costing.

Back and Close from activity workspaces return to the BOQ Register. Only main
Register Back returns to the ProTrade Dashboard. Cancel/Escape in the activity
modal restores the Register. Preserve register context and existing infrastructure.
No schema changes or production repairs. All testing remains on HOLD; no focused
checks, browser checks or full regression were run for these changes.


## BOQ Register activity-code selection (12 December 2026)

Supersedes activity-code navigation to measurement/quantity pages. Move the existing
Activity Reference exclusively to clickable activity codes in the BOQ Register.
The modal lists codes and descriptions from the selected Component's catalogue,
retains/highlights its saved activity, and permits selection with Save and Cancel.
Reuse the owned component activity-update route and permanent code allocator;
update the saved activity in place without recreating records, measurements or
costing/source associations. Reject duplicate targets and foreign shop context.

Remove the separate non-geometric quantity page and quantity-only save branch.
Old non-geometric measurement links return to the Register. Cost continues to open
the selected activity's Item Costing workspace. Preserve scoped metric measurement
routes and their infrastructure for the existing contextual costing integration.
Item Costing no longer contains Activity Reference. Existing Activity dropdown
behaviour and Register/Close/Back navigation otherwise remain unchanged.

No schema changes or production repairs. All testing remains on HOLD; no focused
checks, browser verification or full regression were run for this change.


## BOQ complete Component Activity catalogue (12 December 2026)

Activity opens the existing Save/Cancel modal with the complete checklist for the
selected Component, including definitions not previously assigned or saved. Apply
the same merge to every registered component category: reuse the comprehensive
component checklist plus that user's shop-owned Unified Price List activity
definitions. Exclude child costing items; do not limit the dropdown to registered
activities. Keep the saved selection and existing in-place update/duplicate guards.

Use stable source keys for dropdown choices so a legacy code and an unsaved
checklist definition sharing that code cannot select the wrong description.
Resolve the selected definition through the same complete catalogue on Save,
then retain the existing permanent component-code allocator. Catalogue browsing
is read-only and creates no reservations or records. Item Costing's rate catalogue
is unchanged; no other workflow, schema or production data repair is in scope.
Existing activity IDs, costing/source associations and measurements remain intact.
All testing remains on HOLD; no focused checks or full regression were run.


## BOQ Unified Price List retrieval correction (12 December 2026)

The deployed 15524e77 merge was incomplete. Earthworks exists in
COMPONENT_CATEGORIES but has no entries in ACTIVITY_CATALOGUE; the grouped checklist
omits empty categories entirely. The older quotation adapter enumerates broad
trade categories and misses saved component definitions under other trades. A
saved GEN-P03 option can remain visible even when no applicable options loaded;
it is not evidence of an Earthworks catalogue.

Activity selection now reads every root activity definition directly from the owned
shop's Unified Price List (protrade_boq_items, activity_code IS NULL), independent
of project assignments. Map permanent component code prefixes, including legacy
BM/RET/ROOF, then recognised component trade keys. Resolve component metadata with
canonical keys and exact display-name aliases, including Earthworks (an exact
standard name takes precedence over stale generic metadata); unknown
metadata must not silently become General Works. Use the same retrieval and
mapping for the Register reference, Activity modal and Save validation. Preserve
source keys, IDs, component-code allocation and costing associations. Costing's
existing rate reader and the modal layout are unchanged.

Do not manufacture checklist alternatives when the Unified Price List has no
applicable definitions. Empty/unmapped selected Components report a warning while
retaining the saved activity. Unclassified broad-trade definitions without a
recognised component code need explicit mapping; do not infer it from descriptions.
Earthworks' fallback checklist definitions are confirmed missing in repository
source. Actual production definition counts and component metadata remain
unverified: read-only local inspection found the local table lacks activity_code
(UndefinedColumn, SQLSTATE 42703); local schema changes were not attempted. No
production connection or catalogue data repair was performed. No schema changes.
All automated testing remains on HOLD; live verification is still pending.

The existing component-code allocator uses the same resolved mapping when saving;
otherwise old generic metadata could turn an Earthworks selection into a General
Works code. Its pending repair source hash was refreshed; no repair was executed.


## BOQ predefined Unified Price List definitions (12 December 2026; partial)

Supersedes the prohibition on predefined alternatives within this authorised
population task. Reuse BOQ_WORK_ITEMS in app/protrade_boq_catalog.py under its
boq:component namespace and the existing work_items_for interface. This namespace
keeps non-BOQ trade defaults and Costing's price reader unchanged. Reuse the
established component descriptions/units; do not create another definition store
or schema. Both Activity and Activity Reference merge these predefined entries
with owned saved definitions. Browsing never writes prices or project records.

Predefined definitions for Foundation, Columns, Beams, Slabs, Retaining Walls,
Roofing, Masonry, Finishes, Plumbing, Electrical and General Works are populated.
Foundation reserves FND-F01 through FND-F06 in the agreed sequence and continues
with the additional existing checklist definitions at FND-F07. General Works
retains GEN-P01 through GEN-P05. Other standard component prefixes use their
component letter and two-digit sequence. Keep definition order append-only so
future additions cannot renumber existing defaults. Existing records are never
recoded, overwritten or repriced. Conflicting established meanings stop selection
for review. Custom allocation reserves all predefined codes before choosing a
new number. The pending repair allocator hash has been refreshed; no repair ran.

Default entries have no rate. The existing allocator materialises a definition
in the owned Unified Price List only when selected, preserving matched saved
rates/source IDs. No production SQL population is required for these code-backed
Unified Price List defaults; no zero-price seed or automatic production write.

EARTHWORKS PENDING: the exact agreed EWK-E01 through EWK-E08 descriptions and
units are absent from AGENT.md, repository documentation/code and this thread.
The user has been asked for the eight entries. Do not invent an agreed list or
claim all twelve Components are complete until it is supplied and populated.
All testing remains on HOLD. No tests, migrations or production operations ran.


## BOQ Earthworks catalogue and explicit costing Unit (12 December 2026)

Supersedes the earlier Earthworks-pending note and predefined default Units. The
user supplied these exact definitions; they are now registered in the existing
Unified Price List BOQ_WORK_ITEMS infrastructure with Code and Description only:

| Code | Description |
| --- | --- |
| EWK-E01 | Site clearing |
| EWK-E02 | Topsoil stripping |
| EWK-E03 | Bulk excavation |
| EWK-E04 | Cut and fill |
| EWK-E05 | Removal of surplus material |
| EWK-E06 | Filling and compaction |
| EWK-E07 | Plant and equipment hire |
| EWK-E08 | Ground levelling |

Apply Code/Description-only predefined definitions to all twelve standard
Components. Retain Foundation's FND-F01 through FND-F06 sequence and established
component-specific codes. Activities describe the work; Units determine costing
calculations. Both Activity and Activity Reference use the shared definitions
independently of project assignments, costing records and captured prices.

Activity selection does not assign a Unit, create an initial costing row, save a
rate or materialise a unit-bearing Price List reservation for a predefined
definition. New activity storage uses an empty legacy unit field until explicit
Item Costing capture supplies its first Unit; no schema change is required.
Existing activity edits retain their saved Unit and all costing/source links.

Keep the Item Costing Unit dropdown with a required Select Unit placeholder for
new entries. The server requires the posted Unit and never falls back to a Price
List or activity Unit. Edit restores each saved item's Unit, rates, quantities and
calculation settings; switching activity definitions does not rewrite them. Use
the selected Unit for the existing quantity/rate, Sum and dimensional calculations.
Rate lookup matches the selected Unit without borrowing another Unit's source.

The initial explicit costing Unit fills only an empty activity compatibility field
for existing measurement infrastructure; never replace an earlier saved activity
Unit. Preserve original price rows, records, snapshots and measurements. The
allocator source hash was refreshed; no pending repair executed. No production SQL
population is required for these code-backed Unified Price List definitions.
No schema changes or production operations. All testing remains on HOLD; no tests
or live browser verification were run for this change.


## BOQ Item Costing Capture/Register workspace (12 December 2026)

Item Costing uses the normal full workspace width and established neutral styling.
Its default working area is a compact Item Register with Description, Unit, Qty,
Rate, Total, Edit and Remove columns and the existing Activity Total. Do not force
the desktop register into vertical cards or constrain capture to a narrow column.

Add Item and Edit open the blue capture block and hide the Item Register. Cancel
closes capture and restores the register. Only one working area is visible. Keep
explicit Unit selection for new items and restore all saved calculation settings,
Units, rates, quantities, source bindings and precision for Edit. Existing advanced
measurement infrastructure remains within capture; do not restructure catalogues.

Successful Save/Save Changes returns to this activity's refreshed Item Register
and Activity Total, rather than closing the entire costing workspace. The scoped
existing save routes acknowledge success only after commit. Client submission
retains input and displays errors on failure, preserving drafts for correction.
Prevent simultaneous submissions. An uncertain/network outcome is not success:
retain the draft and require reloading the register before another submission.
Cancel after an uncertain result refreshes the Item Register. Close continues
to return to the BOQ Register. Retain authentication, ownership, CSRF and existing
price/cost validation and duplicate protections. No catalogue or financial logic
changes. Catalogue restructuring, migrations and all testing remain on HOLD.
No automated tests, live browser checks or production data operations were run.


## BOQ shared foundation measurement capture (12 December 2026)

Measurement in the BOQ workspace opens a Block/Level-scoped Capture/Register area.
Show the saved Measurement Register by default. Capture/Edit opens one blue input
area, hiding the register and scope selector; Save returns to the refreshed
Measurement Register, Cancel discards the draft and returns to that register, and
Close/Back returns to the BOQ Register. Failed saves retain capture and display
the error; uncertain outcomes require reloading before another submission.

Use migration 027's existing protrade_boq_geometry table and JSON object under
foundation_capture. No new table, column or migration is needed. Preserve its
permanent structural ID, owned project/user/Level context and optimistic revision.
Lock the owned project to serialise initial capture; one shared foundation capture
per Level is created through this workflow. Recheck the Level belongs to the
selected Block and user/project on every save. Stale revisions/foreign scope fail.
Unknown stored JSON fields and archived side/group records remain preserved.

Capture an explicit mm/cm/m measurement unit, footprint point labels, signed FFL,
signed slab top level and slab thickness. All numeric dimensions and levels use
that unit and the same declared datum. Saved units remain fixed to prevent silent
reinterpretation. Decimal values are retained without display rounding, with up
to 18 decimal places. Reuse footprint_references for ABCDE -> AB, BC, CD, DE, EA,
including distinct multi-character labels. Retain stable side UUIDs when labels
are removed/restored; do not recode existing measurement references.

If a Level already has a saved legacy footprint, select/reuse it (automatically
when unique). Its labels, lengths and segment IDs are referenced read-only; do not
copy lengths into another persistent source or modify the old footprint/activity
dimensions. Multiple existing footprints require explicit selection. Check the
source revision before save. Without an earlier footprint, capture sides directly
in the new shared schedule. Preserve source identity on subsequent edits.

Each side captures length, foundation width/thickness, signed start/end bottom
levels and whole-number step count. Continuous starts inherit the preceding side's
end level by stable reference, including the closing side if selected; clearing
continuity permits an explicit override. This is adjoining-side elevation
continuity, not automatic inheritance from another floor's FFL.

Support actual step positions from side start and signed step heights. Editable
estimates distribute positions evenly and use the entered start/end difference
over the entered step count; they remain visibly labelled estimates and manually
editable. Do not invent a missing level, spacing or engineering specification.
Warn when captured step heights do not match end/start levels or a level change
has no step schedule; do not derive a volume or silently repair the measurements.

Optional column footing groups capture identical-entry count, length/width/
thickness and optional signed bottom. Piling/auger groups capture type, count,
diameter/depth and optional signed cutoff/toe levels. Keep stable group IDs and
archive removed saved groups rather than destroying their records.

This is capture only: no diagrams, volumes, activity quantities, cost links, price
changes or Output integration. Exclude foundation_capture records from the legacy
geometry quantity evaluator and costing pickers; keep existing simple Item Costing
and all old geometry/calculations unchanged. Preserve references for separately
authorised subsequent activity integration. Generic geometry editing cannot write
this reserved capture namespace. Catalogue restructuring, migrations and all
testing remain on HOLD. No tests, compilation checks, browser verification,
migrations or production database operations were run. Migration 027 SQL, its
execution/source guards and all existing migration files are unchanged.


## BOQ Item Costing navigation correction (12 December 2026)

The main BOQ menu contains Project Setup and Output only. Remove Measurement
from that menu. Cost opens Item Costing choices: Direct Costing and Measurement.
Direct Costing opens the existing Item Register/Capture workflow; Measurement
opens the existing shared foundation Measurement Register/Capture workspace.
Render only the selected workspace, hiding the choices until it closes.

Close within Direct Costing or Measurement returns to Item Costing choices for
the same owned Component and Activity. Item Costing's own Close returns to the
BOQ Register. Direct saves/edits/removals return to the Direct Costing register;
measurement saves return to the same nested Measurement register. Capture Cancel
and validation/error handling remain unchanged. The existing contextual Capture
measurements link uses the same nested Measurement navigation.

Retain Block, Level, Component and Activity through navigation. Derive Block/Level
from the owned Component and reject mismatched supplied context. Hide the existing
measurement scope selector while entered from Item Costing so its context cannot
silently switch. Validate optional return Component/Activity belong to the saved
Level before accepting navigation context; do not change what measurements save.
Components without an Activity inside a Block/Level do not silently open another
Level's measurements. Legacy standalone measurement URLs remain supported.

Navigation/layout only: no changes to measurement capture validation/storage,
calculations, costing writes or records. Catalogue restructuring, migrations and
all testing remain on HOLD. No automated tests, compilation checks, browser
verification or production data operations were run.


## BOQ simplified one-side foundation capture (12 December 2026)

Remove Existing Level footprint, Footprint point labels, Generate Sides and the
lengthy explanation from Measurement capture. Retrieve the saved geometry source
automatically: retain an existing source association, use the unique Level
footprint, or match a new Reference to one unambiguous Level footprint. Do not
guess when multiple geometry sources match; retain input and report ambiguity.
Keep source revision checks and existing geometry lengths/segment IDs read-only
without duplicating or modifying them. If no earlier geometry exists, allow a
manually entered side Reference and Length without fabricating a polygon.

Retain Measurement Unit, Finished Floor Level, Top of Slab Level and Slab Thickness
as common Block/Level information. Capture one side at a time: Reference (AB),
Length, Foundation Width, Foundation Thickness, Point A Bottom Level, Point B
Bottom Level and Number of Steps. Use Add Side/per-side Edit in the Measurement
Register; Save closes capture and displays the updated register. Merge only the
selected side into the saved schedule, retaining all other sides, stable IDs,
steps, common information and optional footing/piling groups. Footprint schedules
may be captured incrementally; do not require uncaptured sides to be completed
together. Preserve removed geometry references in the existing archive fields.

Use plain level labels throughout; remove signed-level terminology while keeping
positive/negative numeric inputs. Inherit Point A from the unambiguous adjoining
side's Point B where available; the user can clear inheritance and override.
Resolve adjacency through existing footprint references or a unique shared point
for simple two-point references, never through arbitrary partial-register order.
Missing/ambiguous adjoining values require an explicit override.

Keep actual step schedules, editable estimate formulas, consistency warnings,
column footings, grouped identical entries and piling/auger capture unchanged.
Keep Save/Cancel/Close, scoped Item Costing navigation, ownership, stale-revision
checks and retained error input. No volume, pricing or costing calculation changes.
Migrations, catalogue restructuring and all testing remain on HOLD. No tests,
compilation checks, live browser verification or production operations were run.


## BOQ six-field strip foundation concrete estimation (12 December 2026)

Supersedes strip-side inheritance and step input controls. Keep common Block/Level
Measurement Unit, FFL, Top of Slab and Slab Thickness. Strip capture contains only
Reference, Length, Width, Thickness, Depth at Start Point and Depth at End Point.
Endpoint depth inputs accept positive and negative values. Remove inheritance
checkboxes, step inputs/generation and step explanations from this strip UI.
Preserve historical step/inheritance JSON and existing measurements unchanged;
new explicit endpoint-depth fields do not overwrite that earlier capture.

For strip concrete estimation only, use raw Decimal quantities:

- Level Difference = abs(Depth at End Point - Depth at Start Point).
- Estimated Transition Allowance = Level Difference + 2 * Foundation Thickness
  when depths differ; zero when depths are equal.
- Estimated Effective Foundation Length = Original Horizontal Length + Allowance.
- Horizontal Concrete Volume = Original Horizontal Length * Width * Thickness.
- Estimated Additional Transition Volume = Allowance * Width * Thickness.
- Estimated Total Concrete Volume = Horizontal Volume + Transition Volume.

Convert each volume to m3 using the selected measurement unit (divide by 1e9
for mm, 1e6 for cm, or 1 for m). Calculate totals before rounding; display volumes
to two decimal places. Label transition/effective/total quantities Estimated and
state they serve concrete estimation, not structural design measurements.

Keep original_horizontal_length as an immutable server-managed snapshot in each
side's existing geometry JSON. For an earlier capture without this snapshot,
preserve its stored manual length or resolve its existing geometry length at the
first new save, then retain that value. Editing dimensions/depths or recalculating
allowances cannot replace it. Adjusted length is derived only; never write it
into measured lengths or existing source geometry. Preserve snapshots on Remove
and restoration. Existing source revisions/ownership checks remain enforced.

The supplied example is the expected calculation, not an executed test:
AB original 28,240 mm, width 900 mm, thickness 250 mm, depths -900/-500 mm yields
difference 400 mm, Estimated Allowance 900 mm, Estimated Effective Length 29,140 mm,
Horizontal Volume 6.354 m3, Estimated Additional Volume 0.2025 m3 and Estimated Total
6.5565 m3, displayed as 6.56 m3. Equal endpoint depths give zero allowance.

Save closes capture and displays the Measurement Register with Edit and Remove.
Remove archives the selected side under retired_sides, retaining common fields,
optional footing/piling groups, IDs, original length and historical metadata.
Recheck context and optimistic revision before removing; stale/foreign requests
fail. Keep the existing scoped Item Costing navigation and failed-save drafts.

No changes to excavation, brickwork, column footings, piling, overlap deductions
or costing integration. The isolated estimates remain excluded from existing
geometry costing pickers/evaluation and do not change BOQ financial totals.
No schema changes. Migrations, catalogue restructuring and all testing remain
on HOLD. No tests, compilation checks, live browser verification, migrations or
production operations were run.


## BOQ measurement defaults and contractor overrides (12 December 2026)

Supersedes the read-only saved Length field and frozen-value overwrite during
strip saving. The contractor can correct AB from 20,240 to 21,981 mm (or amend
other captured dimensions/depths) without confirmation or inheritance controls.
Auto-population supplies editable defaults; it is not compulsory inheritance.

For a new Reference such as BC, resolve its actual point labels using existing
geometry (including multi-character labels), and copy previously captured depths
for B/C where available. Prefer the most recently saved matching point when
known; otherwise require an unambiguous stored value rather than guessing. Copy
Width and Thickness from the preceding saved entry, with adjoining/last-entry
fallback for older captures. Never overwrite an already saved side's dimensions
or depths with defaults from a different side. Every populated numeric input
remains editable; editing the current field prevents a later automatic refresh
from replacing the entered Length. Store the last saved side reference server-side.

Keep current measured horizontal_length separate from the existing immutable
original_horizontal_length first-recorded snapshot and from all estimated
foundation adjustments. Preserve earlier snapshots and records. Capture and
register estimates use the amended current horizontal geometry, not the initial
audit snapshot. Existing original snapshots are not repriced or rewritten.

If the side references a saved Level footprint, update only that segment's
length_mm in the same transaction as its shared foundation capture. Recheck both
revisions and existing geometry validation; retain the permanent segment ID, all
activity-specific width/thickness/depth dimensions, quantity overrides, links and
unknown JSON. Existing linked quantities recalculate through the existing engine
on read. Do not rewrite activity-specific overrides, rates or issued snapshots;
do not add links from the isolated transition estimates into Costing.

Retain all strip concrete rules: absolute endpoint difference, zero allowance
for equal depths, otherwise difference + 2 * thickness, separate horizontal and
Estimated transition volumes and total in m3. Only current physical length can
update shared geometry; adjusted Estimated length never overwrites it. New side
defaults are copies, so later edits to their source entry do not force changes
onto saved contractor values. Column footings, piling, archived measurements,
Remove, navigation, CSRF, ownership and optimistic revision guards are preserved.

No migrations or catalogue restructuring. All testing remains on HOLD: no tests,
compilation checks, live browser verification or production data operations ran.


## BOQ flexible measurement references and register (12 December 2026)

Place Add Side and Register together at the right of the Measurement workspace.
Register toggles all saved measurements and their calculation displays; remove
the Saved sides and footing groups expandable heading. Add Side opens the blue
capture and hides the register. Save restores the updated visible register.
Cancel restores it, and Register can return from capture without showing two
working areas. Preserve existing Close navigation and retained save-error input.

Foundation strip references are independent: allow AB, BC, AC, DE, EF, GH and
other unique references without requiring a continuous or closed footprint.
Keep existing footprint metadata and geometry records; do not extend a closed
legacy footprint with arbitrary edges or delete sides outside its perimeter.
Use optional matching geometry for defaults/stable source links only. Unmatched
or ambiguous source edges permit independent capture instead of forcing a
geometry selection or polygon closure.

Recognise shared endpoints across all saved sides, regardless of capture order
or orientation. Support ordinary two-point labels and existing multi-character
labels, with explicit separators when needed. Unrelated/unknown points remain
fresh editable inputs. Retain preceding-entry Width/Thickness defaults and all
contractor overrides; copied endpoint values never force updates onto other saved
sides. No inheritance checkbox or extra confirmation control.

Prevent duplicate references and reversed endpoints, including AB/BA and
A1-B1/B1-A1, with client feedback and a server check under the existing owned
project lock. Editing an existing side is explicit; Add cannot silently overwrite
it. Check saved Level captures for the same undirected reference. Preserve old
records, IDs and archived sides; never merge or delete legacy duplicates silently.

Existing geometry links are optional per-side JSON references within migration
027. Validate their owned Level scope and source revision. Where an existing edge
is linked, an explicit horizontal-length correction can update that edge using
the established validator, preserving activity-owned dimensions and overrides.
Keep current horizontal geometry and first-recorded snapshots separate from
Estimated foundation adjustments. Every side retains the same independent
absolute-depth-difference, allowance and volume formulas and rounding rules.
No overlap deduction, automatic polygon closure or new costing integration.
Columns, piling, grouping, removal/archive behavior and financial records remain
unchanged. No schema changes. Migrations, catalogue restructuring and all testing
remain on HOLD; no tests, compilation checks, live browser verification or
production operations were run.


## BOQ Foundation to Slab capture and quantity report (12 December 2026)

Measurement toolbar: right-aligned Add Side, Add Footing, Add Pile, Register and
Generate Report. Common Information, Side, Footing and Pile each have one blue
capture mode; footing/pile saves must not require a strip Reference. Clear hidden
strip controls before opening other capture modes. Save closes capture and loads
the updated register; retain errors/drafts on failure. Keep scoped Close/Cancel
navigation and only one capture/register/report working area visible.

Provide Edit/Remove for common Block/Level information and every side/footing/pile
group. Common information cannot be removed while active measurements depend on
it. Reject removal when geometry/cost links, inherited records or explicit saved
measurement references depend on the entry. Archive removals and common records
in migration 027 JSON; never physically delete measurements or source geometry.
Recheck authenticated shop/project/Block/Level, CSRF and optimistic revision.

Grouped column footings capture Reference, Quantity, footing Length/Width/
Thickness, Depth below FFL, column Length/Width and editable column Height. Derive
footing bottom as FFL minus entered Depth (or retain an earlier explicit bottom
level). Derive column height to slab underside: Slab Top minus Slab Thickness
minus footing bottom minus footing thickness. Manual height overrides persist
and do not change when common levels are edited. Missing/negative derived heights
remain Measurement Required. Group footing volume = count * L * W * T; column
volume = count * column L * column W * height, converted to m3.

Grouped piles/augers capture Reference, Quantity, Diameter and Depth; preserve
legacy cutoff/toe metadata. Drilling length = count * depth in m. Nominal pile
concrete = count * pi * diameter^2 * depth / 4 in m3. Do not assume overbreak or
structural reinforcement. Keep grouped quantities separate from financial costs.

Generate Report reads freshly saved measurements, not unsaved drafts, for the
selected owned Block/Level. The Foundation to Slab report contains individual
quantities and consolidated totals by material/unit, displayed to two decimals
from unrounded Decimal calculations. Report strip horizontal concrete separately
from Estimated transition concrete using the existing allowance rule. Original
horizontal geometry and first-recorded snapshots remain separate from estimated
adjustments; no overlap deductions or geometry closure is inferred.

Report column footing concrete, column concrete to slab underside, nominal pile
concrete and drilling length. Foundation brickwork uses horizontal side length
and mean endpoint height from foundation top to slab underside. Require an
explicit endpoint basis (shared-datum levels or depths below FFL), common levels
and brickwork thickness; show brickwork in m2 and m3 separately. Never invent wall
thickness, brick size or brick count. Ground slab volume uses explicit floor area
in m2 and captured slab thickness only; reuse an unambiguous explicit stored area
where available. Do not substitute FAR, infer area from scalar perimeter lengths,
or duplicate a Level slab across multiple capture records.

Common Information also stores editable report inputs: floor area, brickwork
thickness/depth basis and reinforcement per strip/footing/column/pile/slab category.
Steel uses either total bar counts * entered bar length in m * specified kg/m, or
an explicitly entered Estimated kg/m3 allowance applied to complete concrete
quantities. Allow multiple bar specifications; do not assume bar sizes, spacing,
density, laps, cover, requirements or allowance defaults. Label all allowances
and transition quantities Estimated, not structural design specifications.

Missing, invalid, ambiguous or incomplete inputs display Measurement Required.
Incomplete material totals retain that label and show a separate known subtotal,
never a misleading complete zero/partial total. No excavation rows or charges:
TLB hire remains the separate existing mechanism. No rates, pricing, token charges
or costing integration. Reuse existing geometry JSON; no schema migration needed.
Preserve existing records, contractor overrides, activity dimensions and snapshots.
Migrations, catalogue restructuring, overlap deductions and all testing remain
on HOLD. No tests, compilation checks, live browser verification, migration or
production data operations were run.


## BOQ simplified Foundation to Slab report (12 December 2026)

Supersedes the quantity-only report restrictions for this specific report. Keep
Item Costing unchanged: report quantities and prices never post financial items.
Generate Report reloads the owned Block/Level saved capture and Level geometry,
using the existing shop-scoped Unified Price List loader. Only missing information
opens Additional Measurements, with Save & Generate Report and Cancel. Save
retains input on failure; downstream requirements are requested if an earlier
missing value reveals them. Reuse saved inputs on later generation. Store report
settings in migration 027 foundation_capture JSON; no table/schema change.

Additional information includes missing dimensions/common datum, slab boundary
and diagonals, triangle layout when lengths leave reflection ambiguity, explicit
Estimated kg/m3 reinforcement allowances, BRC mesh reference, mesh overlap percent
and missing material rates. Common Information edits expose the saved additional
inputs, diagonal removal, triangle turns and rate overrides for later amendment.
Retain explicit bar specifications and category allowances. Slab steel allowances
exclude separately counted BRC mesh; a contractor may explicitly enter zero.
Never infer structural reinforcement requirements, mesh specifications or rates.

Slab geometry uses current physical lengths and available saved Level segments,
not estimated adjusted foundation lengths. Use the saved ordered footprint or an
unambiguous single closed side cycle. Otherwise request ordered boundary points.
Triangulate about the first boundary point, requesting missing radial diagonals.
The first triangle fixes an arbitrary reflection; subsequent left/right turns
are explicit where required. Validate triangle inequalities, noncrossing boundary,
positive enclosed area and consistency of all available diagonals. Invalid saved
geometry blocks generation with Measurement Required and directs correction in
the Measurement Register/Common Information. Do not overwrite original geometry
with report diagonals or silently select among inconsistent shapes. Retain an
explicit contractor floor-area override; validate available geometry before using
it, and reuse an unambiguous saved explicit area when no ordered geometry exists.

Calculate each saved side's horizontal and Estimated transition concrete separately
using the established endpoint-difference rule. Apply entered steel allowances to
each side/group's unrounded concrete quantity. Preserve grouped footing/column
height overrides and piling cylinder calculations. Brickwork ends at slab underside
using explicit endpoint datum and wall thickness. Ground slab volume uses area and
saved thickness. BRC mesh quantity is area * (1 + entered overlap percent / 100),
labelled Estimated. Charge no trench digging or drilling in this material report;
retain drilling length as quantity-only detail because TLB hire already covers it.

The full-width primary report has Description | Unit | Quantity | Rate | Total.
Consolidate by material and unit (each row is its material subtotal), with Grand
Total and an optional measurement quantity breakdown. Decimal calculations retain
unrounded quantities and amounts; only display rounds to two places. Retrieve
compatible-unit material rates from the owned Unified Price List, automatically
using only one exact description match; otherwise require explicit specification
selection or a contractor-entered rate override. Do not substitute labour rates
or assume a missing rate is zero. Persist selected source keys and overrides;
selected source rates refresh on read while explicit overrides remain authoritative.

Additional saves require CSRF, authenticated shop/project/Block/Level ownership,
the shared project lock and unchanged capture/source geometry revisions. Validate
only server-derived requirement paths; preserve unknown JSON, records, IDs,
original horizontal snapshots, activity overrides and existing costing associations.
Return from reports to refreshed saved measurements to avoid stale edit revisions.
Migrations, catalogue restructuring, foundation overlap deductions and all testing
remain on HOLD. No tests, compilation, browser verification, migrations or
production data operations were executed for this change.


## BOQ two-field Additional Measurements (12 December 2026)

Supersedes the preceding report's diagonal/triangle and expanded additional-input
workflow. Additional Measurements contains only Slab area (m2), supplied from the
drawing, and Foundation brickwork thickness (mm), across the full workspace width,
with Save & Generate Report and Cancel. Open it only when one of those values is
missing; prefill the known value and permit amendment. Save the entered area in
floor_area_m2 and convert brickwork millimetres to the capture's saved mm/cm/m unit
using Decimal arithmetic. Validate positive values. Preserve all other saved JSON,
including diagonals, orientations, depth basis, specifications, source links and
contractor overrides. Those fields are not requested by Additional Measurements.
Do not triangulate or require polygon closure for this report.

Use editable estimating defaults only where no saved override/specification exists:
foundation-related concrete steel allowance 80 kg/m3 for strips, footing groups,
columns and piles; BRC mesh Ref. 193 with 10 percent overlap. Default slab steel is
BRC mesh only; retain separately specified slab reinforcement when already saved.
Preserve explicit zero allowances/overlap, entered allowances and specified bars.
Common Information exposes the estimating allowances, mesh reference and overlap
for amendment; opening it shows effective defaults without altering storage until
Save. Label defaults and resulting allowance quantities Estimated, not structural
specifications. Slab concrete is drawing area * saved slab thickness; mesh is area
* (1 + overlap percent / 100). Retain existing concrete transition/group formulas.

Foundation brickwork uses saved horizontal foundation lengths, thickness and
endpoint levels to slab underside, plus entered wall thickness. Use saved side
wall-thickness overrides first. Retain an explicit saved below-FFL depth basis;
otherwise the original signed endpoint levels use the shared datum. Missing saved
levels/dimensions remain Measurement Required in the report and are corrected in
the existing measurement capture, never by expanding Additional Measurements.

Retrieve compatible-unit material rates automatically through the existing owned
Unified Price List loader. One exact material-description match is usable; mesh
matches its saved/default numerical reference and BRC/mesh description. Multiple
applicable sources are flagged Ambiguous rate; absent/unpriced sources show Rate
Required. Preserve already selected source keys and explicit rate overrides;
never assume zero or substitute labour rates. Missing rates do not reopen the
additional-input form, and incomplete totals/Grand Total remain explicitly marked.
Keep the full-width Description | Unit | Quantity | Rate | Total report, material
subtotals and Grand Total, using unrounded Decimal arithmetic and two-place display.

Retain ownership, CSRF, project locking and capture/source revision checks on the
two-field save. No source geometry, historical measurements, costs or catalogue
records are rewritten. No trench/drilling charge or automatic Item Costing posting.
Testing, migrations, catalogue restructuring, foundation overlap deductions and
Item Costing integration remain on HOLD. No tests, compilation checks, browser
verification, migrations or production data operations were executed.


## BOQ editable report rates and available-width layout (12 December 2026)

Supersedes repetitive missing-rate warnings in the Foundation to Slab report.
Retain the two-field Additional Measurements workflow and all existing measurement
formulas. The report expands the BOQ shell to its available width and reduces
nested measurement/costing padding only while the report is visible; other capture
and register views retain their layout. Keep the five Description | Unit | Quantity
| Rate | Total columns, inline numeric rate editing, material subtotals, Grand Total,
Save and Close, and a collapsible measurement breakdown. Use one concise estimating
disclaimer; incomplete saved measurements still show Measurement Required.

Rate precedence is saved contractor override, selected/unambiguous compatible-unit
Unified Price List material rate, then an explicitly labelled Provisional estimate:
Concrete R1,800/m3, Foundation brickwork R2,500/m3, BRC mesh Ref. 193 R65/m2, and
Reinforcement steel R22/kg. The mesh provisional rate applies only to Ref. 193;
another saved mesh specification requires its applicable price-list/override rate.
Ambiguous price-list matches are never chosen arbitrarily. Do not overwrite saved
specifications, selected sources or explicit zero rates. Label each rate Unified
Price List, Contractor override or Provisional estimate without repeating warnings.

Return raw unrounded quantity/rate strings alongside formatted values. Live totals
use exact decimal mantissas/scales with integer arithmetic, never binary floating
point or rounded quantity cells. Round half-up only for two-decimal display; retain
the raw rate while editing and saving, including existing higher-precision rates.
Keep missing quantities incomplete rather than adding a misleading partial total.

Save only edited report rates in existing foundation_capture.report_inputs.rates
JSON on the owned Block/Level capture. Preserve source keys and unrelated JSON;
never update the Unified Price List, measurement dimensions, BOQ cost items or
financial totals. Validate nonnegative finite rates, existing bounds/precision,
server-derived material keys, CSRF, ownership, project locking and capture/source
revisions. Retain edits/errors on failed Save; report uncertain outcomes truthfully
and require reopening before retry. Close returns to refreshed measurement register.

Testing, migrations, catalogue restructuring, foundation overlap deductions and
Item Costing integration remain on HOLD. No tests, compilation checks, browser
verification, migrations or production data operations were executed.


## BOQ consolidated Foundation to Slab simplification (13 December 2026)

Routine Common Measurements exposes Measurement Unit and Slab Thickness only.
Treat slab top as the local reference datum (zero for new captures); do not expose
separate FFL/Slab Top or Strip Endpoint Depth Basis fields. Preserve existing stored
FFL, slab-top and depth-basis metadata. Adapt old absolute endpoint levels using
slab_top - bottom_level; adapt below-FFL depths using slab_top - FFL + depth. An
absent legacy slab top retains the previously used zero datum. Do not apply abs()
to a level: an above-slab bottom or missing FFL must not become a fabricated depth.
Show unavailable/invalid physical depths for explicit correction.

New/edited side depths are positive downwards from slab top, tagged per side with
depth_reference=slab_top. Keep the original fields/datum in legacy_depths when an
existing entry is explicitly edited. Do not convert untouched entries in storage.
Use the same adapter for adjoining-point defaults and retired side retrieval;
all defaults remain editable. New/edited footing bottom depths also use slab top,
with legacy depth metadata preserved. Derived column height is depth below slab
top minus slab thickness minus footing thickness; manual heights stay authoritative.
Preserve all lengths, original geometry, step metadata, grouped entries and IDs.
Foundation transition rules remain unchanged; brickwork endpoint heights are depth
below slab top minus slab thickness minus foundation thickness.

Remove reinforcement-basis dropdowns, bar capture, ordered boundary and diagonal
inputs from routine capture. A collapsed Edit estimating allowances section exposes
separate strip/footing/column/pile kg/m3 allowances and mesh reference/overlap only.
Use 120 kg/m3 for new/default strip estimates, retaining existing saved contractor
allowances/specifications. Other element defaults remain 80 kg/m3 until separately
revised. Retain BRC Ref. 193 and 10 percent overlap as editable slab defaults.
An explicit allowance edit preserves saved bar groups while making the entered
allowance authoritative; unchanged saved specifications are not rewritten. Slab
area remains supplied from the drawing. Preserve hidden geometry/catalogue data.

The report has one reinforcement note: Conservative reinforcement allowances have
been included for budgeting purposes to minimise the risk of underestimating
material costs. Actual reinforcement requirements shall comply with the structural
engineer's specifications. Any reduction in material requirements may result in a
saving to the contractor.

Common Block/Level Register columns are Block/Level | Unit | Slab Thickness | Edit
| Remove. Removing displayed columns never deletes saved sides or levels. Arrange
Add Side (blue), Add Footing (teal), Add Pile (purple), Register (slate grey), Generate
Report (green) in one horizontal row, with equal heights, natural widths and spacing.
Use responsive sizing without introducing horizontal scrolling.

Remove Unit columns from the report and collapsed measurement breakdown; put units
in descriptions. Keep wider inline rate fields and raw-decimal totals. Remove
duplicate Close controls while the report is visible and repetitive estimate text.
Save always writes a server-calculated report snapshot, even with unchanged rates,
into append-only report_history in the existing capture JSON; preserve older
snapshots, quantities, rate origins, overrides and source/measurement revisions.
Show Report saved successfully and remain on the report. Close returns to the
measurement workspace in the retained Block/Level/Component/Activity context.
Retain CSRF, ownership, project locking, optimistic revisions and failed-save drafts.

Make the existing component Total amount in the BOQ Register a link to the existing
owned component-scoped detailed costing report. Retain Cost for capture/editing;
no extra action button or duplicated cost. Close a report opened from that amount
back to the BOQ Register. Measurement report estimates remain separate from Item
Costing, activity totals and the Unified Price List; never automatically post them.

Testing, migrations, catalogue restructuring, foundation overlap deductions and
automatic Item Costing integration remain on HOLD. No tests, compilation checks,
browser verification, migrations or production data operations were executed.


## BOQ shared point/run network and compact register (13 December 2026)

Project Setup and Output appear exclusively on the main BOQ Register. Hide that
menu inside Item Costing, its choices, measurement, direct costing and other internal
workspaces. Preserve existing Back/Close ownership/context navigation.

Rename Add Side to Add Run, retaining blue. Accept AB / ABCDEF, or separated labels
such as A1,B1,C1. Generate one positive slab-top depth input per new point and one
horizontal length per consecutive segment; width/thickness are common to the entered
straight run. Existing points show their shared depths without recapture. Save each
segment with its own stable ID, original length and physical measurements. Reject
repeated run points, existing segments and reversals across the entire owned Level.
Never silently split the length of an old opaque reference: editing such a legacy
entry requires explicit two-point endpoint mapping while preserving its identity.

Persistent points reuse migration-027 foundation_capture JSON: measurement_points
on the Level's first active shared capture stores uppercase point references and
canonical depths in millimetres. No table or schema migration is required. Aggregate
all active Level captures, adapt legacy datums with the established conversion, and
compare observations before choosing a depth. Conflicting/missing/above-slab depths
are flagged in Shared Points and connected rows; no last-write-wins resolution.
An explicit central point Edit resolves the depth for every connected segment via
point_depth_overrides, preserving original endpoint fields and recording previous
observations. Keep independent point storage after segment removal. Case-insensitive
point uniqueness and undirected segment uniqueness apply within Block/Level only.

Central edits and run saves retain shop/project/Block/Level ownership, CSRF, the
shared project lock and optimistic revisions for every participating capture; run
length saves also recheck source geometry revisions. Mixed saved units are converted
with unrounded Decimal arithmetic. Preserve legacy endpoint metadata, measured
horizontal geometry, first-recorded lengths, source segment IDs, activity overrides,
archived entries and report histories. A length edit updates only its matching
shared geometry segment using the existing validator, in the same transaction.
Do not revive compulsory inheritance, migrate records or rewrite other activities.

Show compact segment rows: Segment | Length | Width | Thickness | Start Depth |
End Depth | Edit | Remove. Keep shared-point editing in a compact collapsed register.
Remove calculation/volume/cost blocks beneath measurement rows. Footing and piling
registers also show measurement fields and actions only; their references open
isolated calculation/cost reports. Each segment reference opens a read-only scoped
report with horizontal/transition concrete, depth difference/allowance/effective
length, steel, brickwork and material costs. Footing reports include footing/column
quantities; pile reports include drilling length and nominal concrete. Close returns
to Measurement Register with the selected context. Edit rates through the existing
consolidated report, retaining provisional estimates and contractor overrides.

Generate Report uses hydrated shared point depths and original segment lengths,
counting each undirected segment once. Existing duplicates remain visible/flagged
for correction and are excluded from duplicate charging, never deleted/merged.
Conflicting shared depths leave dependent quantities Measurement Required. Scoped
reports exclude unrelated segments, slab/mesh and category-wide specified bars that
have no explicit matching entry reference; never allocate unspecified bars by guess.
Consolidated calculations, supplied slab area, shared rates, overrides, Save/report
snapshot behavior and reinforcement disclaimer remain intact. No excavation charge,
new cost posting or automatic Item Costing integration is introduced.

Testing, migrations, catalogue restructuring, overlap deductions and automatic
Item Costing integration remain on HOLD. No tests, compilation checks, browser
verification, migrations or production data operations were executed.


## BOQ inline shared-point conflict resolution (13 December 2026)

Supersedes directing a contractor away from Add Run/Edit to resolve point conflicts.
Within the existing blue capture area, show the conflicting point's existing depths
in millimetres, a blank Correct Depth field in the selected measurement unit, and
an explicit Confirm correct depth checkbox. Do not preselect a depth or confirmation.
Changing the entered correction clears its confirmation. Request correction only
for conflicting points; retain read-only shared depths for consistent existing
points and normal depth capture for new points. Shared Point Edit uses the same
inline conflict controls when its saved observations conflict.

Require entered depth and explicit boolean confirmation on both client and server.
Accept correction keys only for currently conflicting points in the selected run;
stale revisions or changed conflicts require reloading. Use the same central point
resolution path for inline and standalone edits, preserving old endpoint fields,
point observation history, mixed-unit Decimal conversion and all connected records.
Update canonical point depth and every connected endpoint override before evaluating
the run. Current quantities/cost reports recalculate from resolved shared depths;
historical report snapshots, rates and contractor overrides remain unchanged.

Run/segment validation, duplicate/reversed-segment protection, source geometry
validation and central corrections are one transaction under the existing owned
project lock and Level/capture revision guards. Any failed run save rolls back the
corrections as well. Successful Save returns to Measurement Register; its freshly
hydrated depths clear resolved warnings automatically. Cancel performs no write.
Do not change current layout, colours, menus, calculations or report functionality.

All existing HOLDs remain: no testing, migrations, catalogue restructuring, overlap
deductions or automatic Item Costing integration. No tests, compilation checks,
browser verification, migrations or production data operations were executed.


## BOQ explicitly saved Foundation report integration (13 December 2026)

Lift the costing-integration HOLD only for explicit Save of the consolidated
Foundation to Slab report. Do not automatically post measurement edits, entry
reports or other activities. All migrations, catalogue restructuring, overlap
deductions and testing remain on HOLD; other Item Costing integration remains held.

Successful report Save now requires complete quantities/rates and resolved report
warnings. Sum unrounded quantity_raw * rate_raw with Decimal arithmetic. Retain an
immutable snapshot and a single report_posting pointer in existing migration-027
foundation_capture JSON, recording snapshot ID, exact amount, Foundation component,
Block/Level and saved time. Repeated saves replace that pointer; append history,
never sum snapshots. One active posting per owned Block/Level regardless of activity
count. Supersede another capture's pointer while retaining its history if necessary.
Old saved reports are not retroactively posted: the next explicit Save performs
integration. No production repair or migration is authorised or executed.

Select the owned Foundation / Footings component beneath that Level. Prefer its
existing saved association, otherwise the explicitly selected Foundation component
or the single unambiguous Foundation candidate. Do not attach the report to an
Earthworks/other component, guess between Foundation candidates, or create nodes.
If missing/ambiguous, explain that the report must be saved from the appropriate
Foundation / Footings component. Preserve the original authenticated shop/Level
ownership, CSRF, project lock and capture/source revision checks. Keep unchanged-rate
Save and Report saved successfully; refresh the page's project-total display.

Project-state consolidation adds exactly one read-only saved-report line to the
associated component, Level, Block, project, activity/material summaries and Output.
It is not inserted into protrade_project_cost_item or repeated for each activity;
exclude it from direct Item Register edit/remove controls. Use the existing Output
pipeline and financial formatting. Posted amount comes from the saved snapshot,
not live measurement/rate recalculation; edits take effect financially only after
the next successful report Save. Preserve already issued Output snapshots.

The Foundation Total amount opens an authenticated saved-report viewer showing
original stored rows/rates/totals and breakdown, with Close to the BOQ Register.
Do not regenerate the saved report during retrieval. Cost retains the existing
measurement/direct-capture choices. Other component Total links remain unchanged.
Protect the posted common record and component/Level/Block association from deletion
or reclassification that would silently orphan the charge.

Preserve direct costing, including the existing R6,000 Earthworks/TLB charge; never
rewrite, delete, subtract, absorb or copy direct items into the report. The report
contains no excavation/drilling charge. Before posting, inspect direct work in the
same Level: Foundation, column, slab, piling and explicit foundation brickwork
material/combined/unspecified charges that may overlap block Save with item IDs and
an explanation. Clearly separate labour-only/formwork/plant work, zero/uncaptured
placeholders, Earthworks and unrelated components remain separate. Do not silently
infer that an ambiguous combined direct charge is non-overlapping. Relevant future
direct-cost writes use the same project lock and overlap guard so duplicates cannot
be introduced after posting; failed writes roll back and retain existing records.

All measurements, point histories, original geometry, rate origins/overrides,
contractor allowances and previous report histories remain preserved. No tests,
compilation checks, browser verification, migrations or production data operations
were executed. This narrow saved-report integration is the only lifted HOLD.


## BOQ simplified Output and Outstanding Items (13 December 2026)

Use BOQ Output heading with Close top-right. Default the existing Cost Summary
report type to its Summary BOQ client presentation, Entire Project scope and All
Blocks. Retain all existing report types and presentation choices. Use wide
selectors; show only the applicable Block/Level/Component/legacy-reference target
or Activity/Material value, disabling irrelevant fields. Apply the optional Block
filter consistently to project Output as well as activity/material scopes. Keep
Preview | Print | Download PDF | Email on one row using existing Output routes.
Print opens the standard preview print view; no alternate report generator. Show
recipient/subject/message only after Email is selected, retaining signed email
claims, CSRF and duplicate-send safeguards. Keep Issue Frozen BOQ and immutable
issued history inside one collapsible section.

Source investigation identified two disconnected paths: Output read physical
measurements only from protrade_project_measurement, ignoring migration-027 shared
foundation JSON; and every incomplete direct placeholder was counted even where
its component's work was already represented by a complete posted foundation
report. Do not require duplicate direct costing to clear such warnings.

Keep all direct rows in the editor and database. Exclude only incomplete, empty,
unlinked Foundation/Column/Slab placeholders covered by the Level's saved report
from consolidated warning/cost-item lists. Explicit descriptions/specifications,
measurement/geometry links, entered dimensions and meaningful quantities remain
real outstanding work. No priced amount is removed: the predicate requires an
incomplete item, whose amount is None. Keep the posted charge and Earthworks/TLB
amounts unchanged. Do not hard-code R139,136.10, rewrite rates, repost, or repair
production data; existing financial amounts remain the source of project totals.

Output warning counts now identify actual outstanding records with Block, Level,
Component, Activity, Issue and Fix. The authenticated Outstanding Items Register
opens the relevant direct or shared measurement workspace, or main Register for a
missing Foundation component. Recompute from current records so resolved warnings
clear. Flag shared-point conflicts, duplicate segments, missing posted reports and
measurement/report-input revisions newer than the posted charge with a concrete
correction instruction. Historical issued warnings open current diagnostics without
altering frozen history. A stale report charge stays included until explicit Save;
never silently recalculate its amount to clear a warning.

Attach foundation measurement rows to the shared Output payload only, never to
legacy cost-quantity evaluation. Include original strip horizontal lengths, grouped
footing/column dimensions, piling and supplied slab area, with correct unit conversion
and separate supporting quantities. Do not duplicate legacy references or reversed
JSON segments. New saved report snapshots retain output_measurements in their
existing JSON history. Older unchanged saved captures can supply their original
physical rows using snapshot revision evidence. If those measurements have changed,
retain the saved calculation quantities, flag the missing/stale physical snapshot
and require explicit review/Save rather than guessing old dimensions.

For Output only, expand a saved financial charge into its original material rows
using the saved raw quantities/rates, allowing correct material/activity filtering
and detailed schedules. Replace the lump-sum representation rather than adding to
it; expand only when the material sum exactly equals the posted amount. Otherwise
retain the saved lump sum. Never reprice the charge.

Preview, standard printing, PDF, Email and newly issued frozen reports consume the
same corrected payload, including the already-posted single financial charge.
Preserve Summary/Detail client confidentiality and the Internal Working Copy's
measurement/rate detail. Existing issued snapshots, report history, measurements,
calculations, rates and contractor overrides are not rewritten. Keep raw monetary
arithmetic and the project total unchanged unless a later explicit costing Save
changes it. No migrations, automated tests, compilation checks, browser/print/email
verification or production data operations were executed. All remaining HOLDs apply.


## LGF superstructure measurements - Stage 1 (13 December 2026)

Extend the existing owned Block/Level measurement system, without changing the
completed Foundation to Slab workflow or BOQ totals. Add LGF Superstructure
Measurements to Item Costing choices for an existing scoped LGF activity. Close
returns to those choices; retain the selected Block, LGF, Component and Activity.
Accept LGF / Lower Ground Floor naming equivalents only; never create or advance
to another floor. Normal foundation Measurement remains its separate unchanged
workspace. Project Setup/Output remain exclusive to the main Register.

Migration 027's existing protrade_boq_geometry JSON supports a separate
superstructure_capture record at that same LGF Level; no migration is required.
Use a fresh permanent structural UUID, existing owner/Level scope and revisions.
This is a snapshot copy, not an inherits_id relation or live foundation binding.
Exclude Stage 1 records from generic geometry evaluation and cost pickers; reject
injection through the generic geometry editor. Do not add prices, cost rows, Output
quantities, postings or new incomplete-cost warnings for this measurements-only stage.

First capture asks Use existing foundation footprint? Yes / No. Yes retrieves owned
foundation points, each original horizontal segment length, drawing slab area and
active grouped column quantities/section dimensions on the same Block/LGF. Convert
source mm/cm/m values exactly into millimetres; retain source IDs/revisions and an
immutable foundation_snapshot. Recheck all source versions on the initial Save.
Do not silently choose among conflicting duplicate source lengths: import a blank
length flagged as requiring capture. No starts fresh. Subsequent edits affect only
the saved superstructure copy; do not reimport over contractor amendments or modify
foundation points, lengths, depths, groups, rates or report history.

Capture floor-to-floor height, suspended slab thickness (default 170 mm, editable)
and supplied slab area (m2). Show height to slab underside as floor-to-floor height
minus suspended thickness. Require positive height/thickness with height greater
than thickness. Preserve grouped column section length/width and quantity defaults;
foundation-column height is retained as source audit metadata, not mistaken for the
new superstructure height. Derive superstructure column height to the new slab
underside; an optional explicit group height override remains editable/authoritative.
No concrete volume, steel, formwork or junction calculation is introduced.

Each grouped column requires one unique case-insensitive position reference per
column. Reuse footprint points or add explicit interior point references; never
invent positions or merge columns at the same point. Inherited groups may remain
visibly Positions required until edited. Only assigned column points can be beam
endpoints. The contractor selects each connection; there is no assumed beam count
or pre-generated 13-segment arrangement. Retrieve the known horizontal distance for
the selected pair, otherwise require it; capture beam width and depth separately.
Reject duplicate/reversed beams and same-point connections.

Stage 1 keeps one editable local distance per undirected point pair. Copied footprint
segments and matching beams share that distance, so an explicit length amendment
stays consistent within the superstructure copy. Do not infer diagonal distances
from paths, floor area or assumed geometry. Preserve previous distances/entry values
in local history. Protect points/column groups used by beams from accidental removal;
archive removed groups, beams, footprint segments and unused points rather than
altering their foundation originals. Row identities remain permanent.

Use the standard single blue Capture/Register design: Footprint & Heights, Add
Columns, Add Beam, Register; Save restores the updated register, Cancel discards
only the draft, and failed/uncertain saves retain truthful errors. Keep the register
to physical measurements and actions, with no material calculations or costing.
Use existing authentication, shop/project/Block/Level/activity ownership, CSRF,
project locking, request size/number bounds and optimistic revisions. No production
data operations or migrations were executed. No automated tests, compilation,
browser verification or full regression ran. Detailed concrete, reinforcement,
formwork, junction/overlap deductions and additional costing integration remain
on HOLD for review; all other remaining HOLDs stay in place.


## Foundation structural layout and independent level inheritance (13 December 2026)

Supersedes the compulsory individual LGF position capture in Stage 1 above.
Start from 1021b75b. The existing Item Costing measurement choices now expose
Footprint & Structural Layout for an owned activity on any existing Block/Level.
Retain one blue Capture/Register working area and scoped Close navigation.

Maintain two distinct networks in the existing measurement-only
superstructure_capture JSON: footprint points/segments/distances (for example
A, B, C, D, E and AB, BC, CD, DE, EA), and structural column references/beam runs
(C1 through C10 or further as required). Structural references never become
footprint points merely because their names or physical locations coincide.
An explicit optional link such as C1=A permits exact measured-length reuse.
Legacy Stage 1 references remain readable with separate structural identities.
Do not infer distances from path sums, slab area, assumed spacing or geometry.

At initial capture select Foundation layout (alignments only) or Floor measurements.
Copy an explicitly selected owned source Level in the same Block, or start fresh.
Fresh capture offers editable A-E points and AB, BC, CD, DE, EA segments with blank
lengths; never replace the contractor's imported footprint with these defaults.
Available sources include existing foundation measurements and saved structural
layouts. Grouped foundation footings supply their existing count and column
section measurements without recapture; assign distinct sequential C references.
Editing reference assignments on a copied foundation group keeps its count and
dimensions authoritative and read-only. No original foundation record is written.
Optional footprint links remain editable independently from those dimensions.

Continuous runs need endpoints and one centre-to-centre length, e.g. C1-C5;
intermediate column spacing is not compulsory. Group transverse connections such
as C1-C6, C2-C7 with one common length. Reuse an exact linked footprint distance
or a known structural distance; require manual capture for an unknown length.
Reject duplicate/reversed connections and inconsistent grouped lengths. Linked
length amendments remain consistent inside this local copy and preserve history.
Foundation alignments do not require beam width/depth or floor-height capture.
Floor beam sections remain editable measurement fields.

LGF and subsequent existing Levels can independently copy both networks from
the selected source. Preserve an immutable source_snapshot and source IDs/revisions,
rechecking source versions on first Save under the owned project lock. Later
edits never reimport over the contractor's copy or mutate the preceding Level.
Floor column references may remain blank; no compulsory per-column position or
spacing capture is introduced. Existing assigned references used by beams remain
protected against removal. Copying never creates or advances to another Level.

Keep these records excluded from generic geometry costing and Output evaluation.
No beam charge, cost item, report posting, quantity takeoff or new costing warning
is generated. Preserve foundation measurements, rates, saved reports/postings,
direct costs, BOQ totals and existing Output. Use the existing migration-027 JSON;
no schema change, migration, production operation or financial repair is authorised.

Verification for this change is manual source/diff review only. No automated tests,
compilation checks, browser/Windows, printing/email verification or database
operations were run. All other HOLD items remain unchanged.


## Simplified structural column capture (13 December 2026)

Start from 68935f26. Supersedes the editable height-override and optional-link
controls and blank-reference capture described above. Column capture contains
only Group Reference, Quantity, Column Length, Column Width, editable Column
References and read-only calculated Column Height, followed by Save | Cancel.

Generate C1 through C10 for the first quantity-10 group; subsequent groups
continue beyond the largest active C number. Preserve existing/custom references
when opening a group, append references when quantity grows, and validate the
count and case-insensitive uniqueness on Save. The server generates references
when none are supplied, using the same sequential rule. Do not require separate
individual column-position capture. Subsequent-floor snapshot copying retains
the saved references without renumbering.

Reference edits rename the same ordinal columns atomically: update their active
beam endpoints, structural distance keys and structural-point metadata together.
Keep beam IDs, measured lengths, links and histories. Reject duplicates, merged
measured connections and quantity reductions that would remove a beam endpoint.
Retain the existing project lock, ownership and optimistic-revision protection.

Floor Column Height displays floor-to-floor height minus slab thickness; foundation
layout displays the existing inherited foundation column height when available.
Do not capture a new override. Preserve stored legacy overrides and their history
without overwriting them from the simplified form. Existing foundation group
counts and dimensions remain authoritative during reference assignment.

Remove optional-link capture and omit link changes from column Save. Preserve
existing links, including during reference renames, and retain exact linked-length
reuse and its consistency validation. No foundation measurements, source snapshots,
saved calculations, financial postings, BOQ totals or Output paths are rewritten.

Manual source/diff review only; no automated tests, compilation checks, browser
verification, migrations or database operations were run. All other HOLDs remain.


## Foundation navigation and layout (13 December 2026)

Start from 8771c350. Item Costing offers only Direct Costing | Measurement.
Footprint & Structural Layout belongs in the Shared Foundation Measurements
menu alongside Add Run, Add Footing, Add Pile, Register and Generate Report.
Its link retains the owned project/shop/Block/Level/Component/Activity context;
the legacy standalone foundation workspace still requires an activity-scoped
Measurement workspace to access structural capture.

Both the main Back and workspace Close follow the same parent navigation:
Footprint & Structural Layout -> Measurement -> Item Costing -> BOQ Register
-> ProTrade Dashboard. Direct Costing also returns to Item Costing. Keep the
existing contextual save redirects and unsaved-draft warning behaviour.
Place the main Back at the far right of the same non-wrapping header row as
BOQ ? [business name] Item Costing; allow the title to wrap within its own
available width, without pushing Back onto another row. The foundation action
menu can wrap to keep all six actions readable on narrow screens.

Navigation/template layout only. Do not alter measurement capture, inheritance,
saved records, calculations, report postings, financial consolidation or Output.
The user-reported current R139,136.10 remains sourced from existing financial
records; never hard-code or repost it. No database verification or writes were
performed. Manual source/diff review only: no migrations, automated tests,
compilation checks or browser verification. All other HOLDs remain unchanged.


## Measurement single-workspace menu (13 December 2026)

Start from 901e030b. Apply One menu, one active workspace at a time.
The page title and heading are BOQ - [Shop Name] Measurement for scoped
Measurement/structural layout and the legacy standalone foundation page.
Retain the far-right Back and the established Measurement -> Item Costing ->
BOQ Register -> ProTrade Dashboard hierarchy. Render scoped Measurement and
Footprint & Structural Layout directly, without the enclosing Item Costing card,
its heading/context block or redundant Close button.

The clean Measurement menu contains seven actions: Footprint & Structural Layout,
Add Run, Add Footing, Add Pile, Shared Points, Register and Generate Report.
Keep the existing activity-scope requirement for structural capture in the legacy
standalone foundation page. Shared Points is a dedicated menu workspace, not an
expandable table within Register. Start with all data panels hidden; show the
register only after selecting Register. Do not auto-open a table on page load.

Use one visibility controller for the menu, scope controls, context label,
capture, points, register and report panels. Opening any workspace hides the
menu and all unrelated tables. Workspace Close and capture Cancel return to the
clean Measurement menu; report Close reloads the fresh menu, retaining the
existing stale-record safeguards after explicit report Save. Shared point edits,
register edits and entry reports also use this isolated working area.
The structural layout's own capture menu likewise hides during capture/Register,
with no automatic register display; its Close returns to clean Measurement.

Preserve every existing capture action, shared-point correction, calculation,
validation, Save/Cancel, source/revision check, report Save and Output path.
No measurement records or stored financial amounts are modified by navigation.
The user-reported R139,136.10 remains sourced from existing saved costs; no
hard-coded total, repricing or reposting. Verification is manual source/diff review
only. No migrations, automated tests, compilation checks, live browser/database
verification or production data operations ran. All other HOLDs remain unchanged.


## Workspace button colours, headings and immediate Back (13 December 2026)

Start from 826512e5. Presentation/navigation only. Item Costing's Direct Costing
choice uses light green (#dcfce7), Measurement uses light blue (#dbeafe), both
with dark text (#0f172a) and visible borders. Preserve both existing destinations.

Use BOQ - [Shop Name] followed by the actual active workspace name in the main
heading and browser title: Item Costing, Direct Costing, Measurement, Footprint,
Footprint & Heights, Column References, Add Beam Run, Register, Shared Points,
Add Run, Add Footing, Add Pile, Common Information or the selected report.
Footprint is the structural-layout menu's page heading; retain the descriptive
Footprint & Structural Layout menu label. Opening Footprint starts at its menu;
capture is opened by selecting Footprint & Heights rather than automatically.

Keep one far-right main Back beside the heading, using the shared presentation
controller in boq_workspace_header.js. Root Footprint returns to Measurement;
its capture actions/Register return to Footprint. Editing from Register returns
to that Register. Measurement's register/points/actions return to Measurement;
edits or entry reports opened from Register/Shared Points return to that parent.
Retain Item Costing -> BOQ Register -> ProTrade Dashboard. Preserve the existing
scoped URLs, ordinary anchor fallback and unsaved-change protection. Back and
the structural Close respect pending/uncertain saves; refresh stale data before
restoring an explicitly selected Measurement register/points parent when needed.

Maintain one menu, one active workspace: menu buttons and unrelated panels stay
hidden during capture/Register/report views. Existing Measurement Close/Cancel
still return to its clean menu; structural Cancel returns to its clean Footprint
menu. Keep Save payloads, measurement inheritance, validation and financial
calculations unchanged. No stored records, financial amounts or Output are edited.
The user-reported R139,136.10 is still read from saved costs; no repricing,
hard-coded total or reposting. Manual source/diff review only; no migrations,
automated tests, compilation checks, browser/database verification or production
data operations ran. All other HOLDs remain unchanged.


## Foundation column retrieval and Beam Alignment (14 December 2026)

Start from 8318fcea. Foundation Column References retrieves the owned Level's
existing foundation footing groups, quantities and column sections automatically.
Display these measurements read-only with editable references, not a new-group
recapture form. Generate C1-C10 for ten columns and continue sequentially for
additional groups. Retain already assigned references, permanent row IDs, links
and beam associations. Generate missing legacy assignments on explicit Save.

Use source capture/group IDs to import each group once. Recognise an earlier
identical manual copy only through an unambiguous matching group label/count/
section; reject conflicting or duplicate source associations instead of guessing.
Do not restore intentionally archived structural groups automatically. Block new
manual foundation groups through the column endpoint. Column References Save
rechecks all current source versions and local revisions under the existing
owned project lock, imports missing groups and saves reference changes atomically.
It can initialise the foundation structural copy directly without recapturing
the footprint or footing dimensions. No GET performs a write. Do not overwrite
previously saved structural-copy dimensions from a later source edit.

Foundation layout uses Beam Alignment instead of Add Beam Run. Show Alignment
Type (continuous longitudinal / grouped transverse), dependent From Column and
To Column dropdowns, a list of staged pairs with Edit/Remove, and one common
centre-to-centre length. Longitudinal alignment records its two end columns
without requiring intermediate spacing; transverse pairs share one measured
length. Remove paired columns from both dropdowns within that group. Edit,
Remove and Cancel Pair Edit restore appropriate available references. A new
alignment group starts with all column references available again, while excluding
already saved connections and their reverse. Preserve known exact length reuse,
manual unknown-length capture and common-length consistency validation.

Apply the same checks on the server: registered endpoints, no self/duplicate/
reversed connections, no repeated endpoint within one pairing group, one endpoint
pair for a continuous longitudinal alignment, and a positive common measured
length. Save stable alignment/group IDs, type, pairs, measured distances and history
in the existing measurement-only JSON. Register provides Edit/Remove. Retain old
saved metadata; new foundation alignments capture no beam width/depth,
reinforcement, formwork or costs. Ignore injected section dimensions at foundation.
Actual floor layouts retain Add Beam Run and its required beam section fields.

Foundation/floor use the saved network role; an uninitialised layout with local
foundation footing groups defaults to Foundation. Both networks and their saved
alignments remain available for independent snapshot inheritance into later Levels,
without creating floors, binding live source values or charging alignment work.
Maintain one menu, one active workspace, context headings, immediate Back,
Save/Cancel, authentication, CSRF and ownership/revision protections.

Original foundation captures, financial snapshots/postings, calculations, BOQ totals
and Output are not rewritten. The user-reported R139,136.10 remains sourced from
existing saved costs; no hard-coded total or reposting. Manual source/diff review
only; no migrations, automated tests, compilation checks, browser/database
verification or production data operations ran. All other HOLDs remain unchanged.


## Foundation workspace corrections and live routing diagnosis (14 December 2026)

Start from d372fb3b. The requested read-only live investigation was performed
before implementation. Render's ait_platform service Events page identified
d372fb3b7835604ce23bfbc612be58973e0a2179 as its last successfully deployed
commit, live on 14 December 2026 at 06:55 as displayed by Render. This was not
a missing deployment. The refreshed Almond workspace used the existing
cost_workspace=superstructure route, showed R139,136.10, and still opened
Column References as a new quantity-1 group with section defaults 220/220.
Add Beam Run remained disabled. No live form was saved and no database command ran.

Root cause: the shared route served both foundation and floor layouts without
explicit foundation context. Both server context and JavaScript preferred the
saved legacy floor/default role, so the new foundation retrieval/pairing branches
were bypassed. Missing assigned references then disabled the beam button.
Do not treat a successful Git push as live functional verification.

Foundation Measurement's structural-layout link now carries layout_scope=foundation.
Resolve the view scope consistently for GET and POST: explicit owned-workspace
scope first, then the existing canonical Foundation component classification for
older links, then the saved role/default for other callers. Validate the original
owned shop/project/Block/Level/Component/Activity tuple before saving. Permit
layout_scope=floor for actual floor capture; retain Add Beam Run there.
Pass the resolved scope through a hidden field and save redirect. The transient
_workspace_role is validation context only and must never be persisted. Preserve
existing saved network_role, dimensions, source snapshots and all original records;
a navigation visit never reclassifies or repairs production data.

Use the resolved server role in the template and JavaScript, including column/
alignment actions, heights and Register. Foundation Column References shows
retrieved source groups with read-only quantity/section/height and editable
references. Display one group directly; use Foundation Footing Group dropdown
when several exist. Retain drafts for other groups while switching. Retrieve
source data through existing ownership, unit conversion, source-group deduplication,
source revision and local optimistic-revision checks. For the user's Almond case,
the expected source is FT01, quantity 10, column section 220 x 220 mm, with C1-C10;
none of those project-specific values is hard-coded into application logic.

Beam Alignment opens the existing dependent-pairing/group-length workspace using
retrieved column references immediately, without a separate recapture prerequisite.
If references have not yet been saved, explicit alignment Save imports/verifies
them and saves the alignment in the same transaction. Require source-version
checks for this path too. Preserve group-local availability, Edit/Remove,
known-length reuse, inheritance and no foundation beam-section/cost capture.

Footprint & Heights uses light-green Add Segment and light-red Remove Segment
buttons with dark text and borders. Each Remove Segment is right-aligned alongside
its own From/To/Length fields, with a responsive two-column layout on narrow screens.
Only the draft changes until Save; Add/Remove mark the draft dirty. Version the
changed structural script URL so matching template/data and updated handlers load
together after deployment.

Keep one menu, one active workspace, current headings and immediate-parent Back.
Financial calculations, report posting, saved costs and Output paths are unchanged.
R139,136.10 was observed live before this change; no total was hard-coded or reposted.
Verification of the new implementation is manual source/diff review only. No
migrations, automated tests, compilation checks, production writes, or live
verification of the newly changed workflow were performed. Existing remaining
HOLDs, including unrelated programme and folder work, remain unchanged.


## Footprint-linked structural alignment (14 December 2026)

Start from 72a6934d. Foundation Beam Alignment uses the existing saved footprint
boundary rather than compulsory longitudinal/transverse classification. Capture
Footprint Point | Column Reference | Segment | Inherited Length (mm).
Use a saved explicit footprint point sequence when available; otherwise follow
connected saved segments from the first segment in its recorded direction. Reuse
a source declaration only when its boundary edges are still present in this copy.
Never alphabetise labels, invent dimensions or select a branch by guess. Branched
or disconnected boundaries require correction in Footprint & Heights. Mark the
first point Start and show a read-only closing row using that same point/column.
If a closing segment has no saved length, show Measurement Required; never derive
its distance from other sides, floor area or assumed geometry.

Each footprint point has an optional column-reference dropdown. Exclude references
already assigned to other points, restore them when unassigned, and mirror the
starting selection in the closing row automatically. No point is required to have
a column. Preserve existing explicit links where unambiguous; do not invent column
positions. List remaining unassigned columns and retain Additional Alignment for
subsequent/internal connections in its own isolated workspace. Additional pairing
still reuses known lengths and captures a common unknown length without requiring
classification; retain legacy saved type metadata without imposing it on capture.

Inherited lengths in the four-column capture are read-only and come from server
geometry, not submitted client values. Optional actual structural lengths are
separate inputs per segment for column-centre offsets. Store inherited and actual
measurements separately; actual measurements take precedence for structural reuse
and survive linked-distance refresh without changing footprint lengths. A segment
only establishes a structural connection when both its endpoint columns are
assigned. Do not bridge over an unassigned footprint point or infer spacing.

Keep footprint_alignment as a stable, independently editable measurement record
inside the existing structural JSON, with ordered assignments, source segment IDs,
span measurements, connections and history. Do not regenerate, replace or remove
existing beam groups when saving this map. Register provides map Edit/Remove;
removal archives it and releases only its managed links. Preserve known measured
distances/history. Column-reference edits carry the map and existing beam/link
associations together; removing a referenced column requires explicit unassignment.
Additional alignment saves reject duplicates/reversals including mapped perimeter
connections, while retaining edit access to earlier saved records.

Initial explicit Save can retrieve missing owned foundation column references and
save the map atomically with existing source-version, project-lock and local
revision checks. Subsequent-floor source copying includes the map and actual
lengths as an independent snapshot; edits remain local. No GET writes, migrations,
new beam dimensions, reinforcement, formwork or foundation costing are introduced.
Preserve one menu, one active workspace, contextual headings, immediate Back and
Save/Cancel. Actual superstructure Add Beam Run remains available in floor scope.

Original foundation captures, calculations, saved costs/postings, BOQ totals and
Output are unchanged. Do not hard-code or repost the user-reported R139,136.10.
Verification is manual source/diff review only: no automated tests, compilation,
migrations, live browser/database verification or production data operations ran.
All other HOLDs remain unchanged.


## Complete inline structural alignment (14 December 2026)

Start from fa3c16e4. Retain the existing perimeter capture, Start/closing row,
saved sequence, optional assignments, read-only inherited lengths and separate
perimeter centre-offset measurements. Directly below its perimeter table add
Additional Column Connections:
From Column | To Column | Reference Segment | Inherited Length (mm) | Add.

From Column contains remaining unassigned columns. Account for perimeter
assignments, earlier independent alignment groups and both endpoints of staged
additional connections. To Column continues to offer all registered references,
including perimeter/previously accounted columns, subject only to self/duplicate/
reversed-connection restrictions. A column accounted as a target also leaves the
From list but remains a valid target. Remove restores its availability when no
other assignment/connection still accounts for it. Edit temporarily releases the
row, retains its stable identity and supports Update or Cancel Edit; do not lose
another pending edit or silently discard unfinished connection inputs on Save.

Each connection explicitly selects its own saved reference segment, retrieving
that segment's length into the read-only inherited-length cell. Manual / No
reference segment enables positive manual length capture in that cell. Do not
copy a length into another row, assume equality or infer a reference from column
labels. The supplied C3/C8 etc. examples are illustrative, not application defaults.
Persist each connection's permanent ID, endpoints, reference segment ID/label,
inherited/manual length and history inside footprint_alignment.additional_connections.
Keep perimeter spans and all older beam/alignment records unchanged.

Validate submitted endpoints, remaining From availability, unique IDs and undirected
connection uniqueness on the server, including perimeter/legacy connections.
Recognise unchanged existing From assignments when later rows use them as targets.
Always obtain an inherited length from the owned current segment, ignoring a
client-supplied inherited amount. Reject unavailable reference segments with a
manual-capture correction path. Use the existing source-version, project lock,
ownership, CSRF and optimistic-revision safeguards, saving perimeter and additional
connections atomically only on explicit Save.

Structural reuse prioritises a connection's selected reference/manual measurement
over an unrelated direct footprint distance between its endpoints. Local source
length edits refresh that reference measurement with history; missing sources are
flagged rather than guessed. Preserve copied actual superstructure amendments as
separate actual lengths. Reference renames/removal guards, Register and snapshot
inheritance include these connections. Retain the existing independent alignment
editor for prior records and keep one menu, one active workspace throughout.

No original foundation measurement, financial calculation/posting, BOQ total or
Output path is rewritten. No hard-coded example values or equal-length assumptions.
Manual source/diff review only: no migrations, automated tests, compilation checks,
live browser/database verification or production data operations were run.
All other HOLDs remain unchanged.


## Grouped Measurement workflow and automatic references (14 December 2026)

Start from 5251e620. Measurement's menu is a left-aligned responsive grouped
layout with consistent pale coloured buttons, dark text and visible borders:
Footprint -> Footprint & Heights; Foundations -> Add Foundation Run,
Add Column Footings, Add Pile; Columns -> Column Groups, Column References;
Beams -> Perimeter Alignment, Additional Column Connections; Foundation Depths;
Register; Generate Report. Foundation Depths replaces the Shared Points display
name only; keep its canonical point store, units, conflict controls and API intact.

Column Groups retrieves existing source footing groups and provides their existing
Edit capture, preserving source IDs and group dimensions/quantities. Column
References retrieves the same source associations; never create a second group to
assign references. Structural links enter their requested capture directly with
the owned project/shop/Block/Level/Component/Activity and explicit foundation scope.
Perimeter Alignment and Additional Column Connections open the same combined
capture; the latter focuses its inline connection section. Do not recapture or
separate the perimeter and connection records. Hide optional centre-offset inputs
in a collapsed Adjust Inherited Lengths section, retaining all saved/draft values.

Remove the separate Additional Alignment menu entry. Existing independent groups
remain editable/removable from Register through a compatibility editor labelled
Beam Alignment; do not convert, duplicate, discard or silently merge those records.
One menu, one active workspace remains mandatory. Direct captures hide unrelated
menu buttons/tables. Back and Close return to the immediate parent, including a
source group/depth/register parent for edits. Structural captures entered from
Measurement return there on explicit Save. Refresh reports/uncertain saves before
restoring the appropriate parent so stale revisions cannot be reused.

New footing groups default to FT01, FT02... and piles PL01, PL02..., continuing
beyond active and archived references within the owned Level. Display the defaults
in capture; generate a missing new reference on the server too. Preserve an
existing group's reference when its submitted value is blank. Permit explicit
edits while rejecting case-insensitive duplicates across active captures in the
same Level under the existing project lock. Retain legacy unchanged references,
stable UUIDs and existing associations; never renumber saved groups automatically.

Column references continue to generate/retrieve C1, C2... from saved quantities.
Column-group labels come from their source footing references. New foundation
runs default to the next uncaptured saved footprint segment, derive the run
reference from its endpoint labels and retrieve an unambiguous saved length in
the selected unit without floating-point conversion. When no legacy footprint segment applies, reuse the same Level's saved structural
footprint segment and guard its ID/revision on explicit run Save. Never write that
structural source through the legacy footprint adapter. Leave uncertain source
lengths blank for review and preserve explicitly edited lengths. Beam references
remain derived from column connections; do not invent another reference capture.

Footprint & Heights preselects the existing same-Level owned source when present,
retaining the explicit source choice and first-Save version checks. No source is
selected from another Level by guess, and no navigation operation writes data.
Capture once, retrieve and reuse; preserve every existing measurement/calculation
action, ownership/revision/CSRF safeguards, inheritance and Save/Cancel behaviour.

Financial calculation, saved report/posting, costing and Output paths are unchanged.
The user-reported R139,136.10 is not hard-coded, recalculated or reposted by this
workflow change. Manual source/diff review only: no migrations, automated tests,
compilation checks, live browser/database verification or production operations
were run. All other HOLDs remain unchanged.


## Complete Perimeter foundation runs (14 December 2026)

Start from d162b1eb. Add Foundation Run offers Manual Run and Complete Perimeter.
Retrieve the owned Level's saved footprint sequence, including its closing edge,
using the established footprint sequence resolver. Keep uncertain lengths blank;
never infer dimensions or silently choose a branching/disconnected boundary.
Retrieve saved foundation lengths and each segment's individual width/thickness,
with exact unit conversion. Reuse canonical shared depths and retain the existing
explicit depth-conflict resolution. New segments require their missing dimensions.

Existing segments offer Update Existing | Cancel. Match endpoints in either
orientation, update the original record/side identity and retain its associations;
never append a duplicate. Preserve individual sections unless explicitly edited
and confirmed. Enforce confirmation for width/thickness changes on the server as
well as in capture. Manual new runs retain duplicate/reversed-pair protection.
Ambiguous duplicate saved records require review rather than automatic merging.
Legacy opaque references retain explicit endpoint mapping through Edit.

Save all selected segments atomically under the existing owned-project lock and
original network/source revision guards. Reuse the established segment validator,
shared depth propagation, history and source-geometry safeguards. Skip unchanged
segments rather than rewriting their snapshots/revisions. Successful run Save and
Cancel return to the clean Measurement menu; one active workspace remains in force.

No calculation formulas, costing, saved financial records or Output code changed.
No migrations, automated tests, compilation, live browser/database verification or
production data operations were performed. Verification was manual source/diff
review only. All other HOLDs remain unchanged.


## Foundation Run final refinement (14 December 2026)

Start from 1a9e1cef. Reusable design principle:
**Capture once, retrieve everywhere, confirm only when changing.**

Foundation Run uses a widened active workspace with one six-column table:
Segment | Length (mm) | Width (mm) | Thickness (mm) | Start Depth | End Depth.
Display dimensions/depths in mm with exact conversion to each original record's
stored unit. Do not change saved units or formulas. Remove repeated shared depth
summaries and all per-row section-confirmation controls. Retrieve saved segment
lengths and canonical foundation depths read-only. Enforce saved segment length
protection server-side too; new segments retain manual capture of missing values.
Missing shared depths are captured in the table and synchronised at both uses of
a point. Resolve saved depth conflicts through the existing Foundation Depths
workspace, preserving its explicit correction safeguards.

Keep width/thickness editable per segment. Always label the action Save. Only when
existing section dimensions differ numerically, request one confirmation listing
each segment, dimension, previous value and proposed value in mm. Cancellation
retains the draft without writing. No confirmation for unchanged dimensions or
new segments. Retain server-side section-change confirmation validation, locked
atomic saves, original identities/associations, revision guards, duplicate and
reversed-pair protection. Save and Cancel return to Measurement; widening applies
only while Foundation Run is active. Costing, formulas and Output remain unchanged.

No migrations or automated tests. Source/diff review performed. The authenticated
live baseline was inspected before push: the old layout and R139,136.10 were
visible; no measurements were saved during verification. Deployment verification
results are recorded separately below. All other HOLDs remain unchanged.


Live verification follow-up: Render automatically deployed d6ef74c0. The live
Almond Complete Perimeter showed all five saved edges including closure, six
columns, non-settable saved length/depth fields, editable section dimensions and
Save | Cancel. The total remained R139,136.10. Native Chrome inspection revealed
an inherited main/outer page width constraint; lift it only while Foundation Run
is active so desktop tables use the available viewport. Keep horizontal scrolling
on smaller screens. No saved measurements were changed during these checks.


Final live verification: Render reported af01ba92 live. Native Chrome inspection
confirmed the widened active capture, five saved perimeter edges including the
closing edge, six requested columns, retrieved read-only lengths/depths, editable
width/thickness, Save | Cancel, and Cancel returning to the clean Measurement
menu. Horizontal scrolling remains available in a narrowed desktop window.
The live BOQ total remained R139,136.10. A temporary width draft was discarded.
Automatic approval review rejected the attempted Save click because it could
persist a changed live measurement. The summary-confirmation and successful Save
redirect paths were therefore source-reviewed rather than submitted live; the
confirmation precedes POST and cancellation returns without writing. No live
measurement changes, migrations or automated tests were performed.


## Foundation Run and Column Footing reuse (14 December 2026)

Start from ea745061. Reusable design principle:
**Capture once, retrieve everywhere, confirm only when changing. Ask only for information the system does not already have.**

Add Foundation Run defaults to Complete Perimeter when an established footprint
is available. Rename Manual Run to Additional Foundation Run for internal runs.
Display retrieved segment lengths and canonical shared depths as plain read-only
text; show capture inputs only for missing/new measurements. Retain editable
per-segment sections, the existing change-summary confirmation, source/revision
guards, closing edge, duplicate/reversed-pair protection and menu navigation.

Add Column Footings retrieves the existing owned-Level groups before presenting
new capture. Open a saved group in place with a group selector and an explicit
New Footing / Column Group choice. Keep existing IDs, references, quantity and
column dimensions; generate references only for genuinely new groups. Never add
a second footing or column record to edit an existing group. Reject cross-record
group-ID duplicates as well as duplicate references under the existing project lock.

Keep the established column count as the inheritance/reference quantity. Store an
optional footing_count in the existing JSON only on explicit Save; default it to
the column count for individual footings. A deliberate adjustment can represent
shared footings or zero footings for pile-supported columns without renumbering
columns or multiplying their costs. Existing records without footing_count use
the original count for both quantities. Retain the existing volume and derived
height formulas; feed footing quantity only into footing volume and its Output
quantity display. Column volume/references continue using established column count.
No saved costs, financial totals or historical Output snapshots are rewritten.

Foundation Depths remains authoritative for established shared points. Footings
can explicitly link to a known point; retrieve its canonical depth in their saved
unit and propagate later authoritative corrections to linked footings only.
Hydrate linked depths for display/Output from the same catalogue. Independent
footing depths remain independent and are never guessed from unrelated perimeter
points. Conflicts must be resolved in Foundation Depths. Guard footing Save with
the loaded network revisions and reject missing/conflicting linked depths.

Retrieve saved footing dimensions/depth and column dimensions. Calculate column
height to slab underside using the existing applicable-depth/slab/footing-thickness
formula and retain the explicit manual override. Summarise and confirm existing
measurement changes once on Save; no prompt for unchanged values or new groups.
Normal Foundation Depth edits confirm only a changed depth; keep explicit conflict
resolution confirmation. Save and Cancel restore the immediate parent menu.

Verification: manual source/diff review only. No migrations, automated tests,
compilation, database writes or live Save verification. The previously observed
R139,136.10 is not hardcoded or reposted. Live Save verification remains outstanding;
all other HOLDs remain unchanged.


## Shared Level Heights register (14 December 2026)

Reusable design principle:
**Foundation Depths controls measurements below the ground-bearing slab. Level Heights controls vertical measurements above it. Capture once, retrieve everywhere, confirm only when changing.**

Measurement offers Level Heights alongside Foundation Depths in the same clean
single-workspace flow. The shared register is scoped to the authenticated owned
project and Block, keyed by permanent saved Level node IDs. Show Level, editable
descriptive Level Name, From, To, Floor-to-Floor Height, Slab Thickness, calculated
Height to Slab Underside and Edit. Dimensions are mm and exact Decimal arithmetic
calculates floor-to-floor minus slab thickness. Construction convention: Level 1
Foundation (Foundations to GF slab top); Level 2 Ground Floor (GF to FF slab top);
Level 3 First Floor (FF to next slab top); continue sequentially above it.

Existing levels initially remain unassigned to construction numbers. Show their
saved name and ID; require explicit association verification before mapping or
remapping. A register description is an alias, not a rename of the saved node.
Never infer that legacy LGF, creation order or alphabetical order identifies a
construction interval. Preserve node IDs, components, activities and costs. Add
Level explicitly creates one new child Level only, with no components or costing;
reject duplicate names/numbers and preserve independent descriptions.

Root cause of hidden heights (source investigation): boq_superstructure.js
commonFields omits floor-height/slab fields in Foundation layout mode; its Register
also suppresses their table. boq_superstructure.validate_layout returns before
handling these fields in Foundation mode. Those presentation/workflow branches
do not remove previously stored measurements. Level Heights retrieves current
superstructure_capture fields, common_history when current values are missing,
foundation slab thickness with exact saved-unit conversion, and legacy geometry
heights dictionaries, including measurements attached to components of the Level.
Legacy slab thickness can be recovered from its saved floor-to-floor and underside
heights. Show provenance and conflicting observations; never overwrite conflicting
sources or treat missing measurements as engineering defaults. Original records
and histories remain untouched when registering recovered measurements.

Store the register in the existing protrade_boq_geometry JSON under level_heights
at the Block node. No schema change. Exclude this metadata from generic geometry
costing/inheritance selectors and reject edits through the generic geometry API.
All writes require authentication, owned project/shop/Block checks, CSRF, the
existing project lock, and source/registry revision checks. Confirm only actual
changes to recovered/saved measurements or established register associations;
keep prior register entries in history. Save returns to the Level Heights register;
Cancel returns there without writing; Back/Close returns to Measurement.

Above-ground structural workspaces retrieve the mapped Level's shared height and
slab thickness; do not recapture them in Footprint & Heights. Guard explicit saves
against changed shared revisions. New generic measurement drafts retrieve shared
height references; new wall/column sections can use slab underside and slab
sections can retrieve slab thickness. Existing generic layouts keep their saved
measurement snapshots until explicitly edited. Select an applicable saved beam
to retrieve its underside where needed; never assume every wall is under a beam.
Connected structural columns retrieve their applicable clearances per column;
unknown beam depth remains Measurement Required and existing manual overrides
are retained. Total beam depth is measured from slab top: use floor height minus
max(slab thickness, total beam depth), without subtracting slab thickness twice.
The reusable applicable resolver exposes column/wall clearance, underside and
slab thickness; Foundation interval measurements remain with Foundation Depths.

Optional layout inheritance explicitly selects another owned Level in the same
Block and stores a measurement-only snapshot: footprint, structural references,
connections, beams and area. Reuse the established source-copy workflow and
revision guards. Never copy cost items, postings, rates or saved financial Output.
Later level measurements remain independently editable. Register edits do not
rewrite existing foundation records, generic costing links or financial snapshots.
Detailed superstructure costing remains deferred pending workflow review.

Verification: manual source/diff review only. No migrations, automated tests,
compilation, app startup, database changes or live Save verification were run.
Existing R139,136.10 was not recalculated or reposted. Saved values will be
retrieved in the register on opening it; live recovery/deployment and live Save
verification remain outstanding. All other HOLDs remain unchanged.


## Storey-driven Level Heights (14 December 2026)

Start from 7df3a6c2. This supersedes the previous one-based Foundation convention.
**Number of storeys determines construction levels. Level 0 is Foundation & Plinth. Slab top is the fixed datum. Capture once, retrieve everywhere, confirm only when changing.**

Project Setup captures Number of Storeys per owned Block. Four storeys generate
Level 0 Foundation & Plinth, Level 1 Ground Floor, Level 2 First Floor, Level 3
Second Floor and Level 4 Third Floor. New Block capture offers the same value.
Only explicit Save creates missing Level nodes. Keep every existing node ID,
name, parent, component, activity, measurement, inheritance link and financial
record. Display names are register aliases; never automatically rename saved nodes.
Use the existing measurement JSON register at the Block, with convention_version
2 and number_of_storeys, rather than adding a schema field or migration.

Internally reconcile previous explicitly saved construction mappings, unambiguous
floor names and foundation measurement/component evidence before generation.
Never infer storey positions from alphabetical/creation order or arbitrarily
merge duplicates. Ambiguous/conflicting associations stop generation without
writing and preserve all records. A former LGF foundation node can retain its
identity while the missing Ground Floor node retrieves the known above-slab
measurements from that source. Retain the prior convention/measurements in register
history when the user explicitly saves the new block setup. This is ordinary
user-initiated capture, not an automatic production migration or page-load write.

Level Heights shows only Level | Name | Height to Slab Top (mm) | Slab Thickness
(mm) | Edit. Remove IDs, association selectors/checkboxes, underside fields and
repeated explanation. Level 0 displays Foundation Depths and its retrieved
ground-bearing slab; its below-slab measurements stay in Foundation Depths.
Storey heights are relative to the preceding slab top, never cumulative or measured
from foundation bottoms. Compute underside/connected-beam clearances internally
with the existing slab/top and total-beam-depth conventions. Above-ground consumers
start at Level 1; Level 0 never supplies a storey column/wall height.

Recovery distinguishes ground-bearing foundation slabs from suspended slabs.
Retrieve the foundation_capture slab in its saved unit for Level 0, and saved
floor-height/suspended-slab or legacy generic height pairs for Level 1. Include
applicable prior storey measurements, keeping original sources untouched. Do not
mix a foundation slab thickness with a suspended slab default or assume all slabs
are equal. The user-reported existing measurements are Level 0 slab 100 mm and
Level 1 height 2870 mm / slab 170 mm; retrieve these from their saved sources, not
application constants or project/name-specific defaults. Missing/conflicting
measurements remain unresolved rather than being guessed or silently overwritten.

Common Values explicitly applies common height and slab thickness to storeys only,
with individual per-field overrides retained. Individual Edit sets/clears an
override by comparison with its common value. Common values can seed newly added
storeys, but never Level 0. Confirm once only when changing saved values; filling
missing measurements does not need confirmation. Retain exact numeric comparisons,
source and node-association snapshots, owned-project locking, CSRF, revision guards,
transactional creation and uncertain-save handling. Save/Cancel return to the
register; Back/Close returns to Measurement.

Regeneration reuses verified IDs and measurement-only inherited snapshots; never
creates duplicate levels or copies costs. Reducing a storey count rejects exclusion
of populated levels or saved measurements. Unused empty nodes are retained and can
be reused if the count increases again; no generation operation deletes nodes.
Manual deletion rejects managed levels and populated Blocks/Levels, including
measurements and component descendants. Manual level creation in a managed Block
must use Number of Storeys; reject duplicate names. Existing report/posting
protection remains in force. Serialize ordinary node add/update with the same
project lock to protect association verification.

Verification: manual source/diff review only. No migrations, automated tests,
compilation, application startup, database changes or live Save verification.
The user-reported R139,136.10 was not recalculated or reposted; financial formulas,
saved costing and Output paths remain intact. Recovery is source-driven; the live
100 / 2870 / 170 values and live Save remain to be verified. Superstructure costing
and all other HOLDs remain unchanged.


## BOQ Project Setup ? central building structure (14 December 2026)

Starting from `68bc044c`, Project Setup retains Project Information and owns the
Block Register: Block | Description | Storeys | Basements | Edit, with Add Block
and Close. Storeys includes basements. Generate Level 0 Foundation & Plinth,
then deepest basement through shallower basements, Ground Floor and upper floors
in construction order. Validate Storeys 1?199 and Basements 0?Storeys. Names stay
editable in Project Setup only. The wider workspace uses the existing measurement
JSON registry; no schema migration or automatic page-load write is authorised.

**Project Setup establishes the building. Measurement defines its dimensions. Costing establishes its value. Output reports the results.**

**Capture once, retrieve everywhere, confirm only when changing.**

The Block Register is the sole structure writer. BOQ Register, Measurement, Item
Costing and Output retrieve its canonical names/order through shared project
state; Level Heights captures dimensions only. Retire independent Add Block and
Add Level controls and reject their stale write endpoints. Register Block/Level
links return to their corresponding Project Setup editor. Back/Cancel returns to
the parent register; existing-value changes receive one summary confirmation.

Preserve permanent node IDs, raw historical node names, component parents,
measurements, source associations, inherited layout snapshots and costs. Display
names are aliases in the block register. Basement edits preserve each physical
storey's identity and dimensions while changing its construction number. Retain
previous structure metadata in history. Reject duplicate block/level names,
conflicting associations and exclusion of any populated/measured level. Retain
empty excluded nodes for reuse, prevent new capture against inactive levels and
never delete populated levels. Generated levels inherit measurements only, never
costs. Preserve project locks, ownership, CSRF and concurrent-source guards.

Legacy LGF reconciliation must use saved source evidence, never its name alone.
Verify foundation footing records, structural column source links (or unique
reference/quantity/dimension matches), foundation-only beam alignment, distinct
recovered ground-bearing/suspended slab measurements, above-slab height and a
separate existing GF identity. Preserve LGF as the foundation identity and reuse
GF for above-slab dimensions only when that evidence is unambiguous. Other
ambiguous/conflicting legacy associations remain explicit diagnostics and block
saving rather than guessing or reparenting components.

Read-only live investigation found Almond Block A LGF contains Earthworks,
Foundation / Footings and Slabs & Floors, plus a separate empty GF level. The
former all-components-must-look-like-foundations check rejected this mixed LGF.
The live Level Heights preview recovered ground slab 100 mm and above-slab
height/slab 2870 / 170 mm. The live BOQ total was R139,136.10. These are observed
saved values, not defaults or hardcoded project-specific logic. No live Save was
performed; the original unsaved Project Setup input was left untouched.

Verification for this change: manual source/diff review, no automated tests,
compilation, application startup, migrations or database writes. Financial
formulas/posting and historical Output are unchanged. Live Save verification is
still outstanding. Superstructure costing and all other HOLDs remain unchanged.


### Project Setup template rendering correction (14 December 2026)

The deployed Block Register mobile CSS contained an opening brace immediately
followed by an ID selector. Jinja interpreted those adjacent characters as its
comment opener and raised Missing end of comment tag, causing Project Setup GET
to return HTTP 500. Keep whitespace between CSS block braces and ID selectors
in inline Jinja templates. Corrected only that delimiter collision; no structure,
measurements, financial calculations or Output changes. Manual source/diff review
only; no migrations or automated tests. Live page and Save verification remain
outstanding; all HOLDs remain unchanged.


## BOQ Component / Item / Cost workflow (14 December 2026)

Build on `71d98187` and retain `79e45068`'s Project Setup template correction.
The user-facing hierarchy is Project > Block > Level > Component > Item > Cost.
Activity is displayed as Item; existing database tables, field/endpoint names,
codes, permanent IDs and catalogue associations remain intact. Project Setup
continues to own Blocks and Levels. New Components require an established Level;
legacy project/block-direct components remain visible without moving their data.
Reject duplicate Component names within the same parent under the project lock.

**Component identifies the construction category. Item identifies the work. DC or MM determines its cost.**

**Capture once, retrieve everywhere, confirm only when changing.**

The BOQ Register has Block | Level | Component | Item | Cost | Total. Show one
row per saved Item, with its existing cost total, followed by Component, Level,
Block and Project totals using the existing exact accumulators. Do not sum the
subtotal rows into financial calculations. Component capture uses the existing
catalogue dropdown and + Custom; Item capture depends on its owned Component's
catalogue mapping. + Item adds rather than silently selecting/replacing the first
saved Item. Existing Item edits retain IDs; reject catalogue replacement once an
Item has saved cost lines. Existing unknown mappings remain explicit warnings.

Cost opens Direct Costing (DC) or Measurement Method (MM), reusing the established
capture, quantity/rate, group-count and geometry-link paths. Cost rows beneath an
Item are called Cost Lines. Extend the BOQ catalogue with Windows & Glazing,
Doors & Frames, Waterproofing & Insulation and External Works & Completion;
materialise only upon explicit selection through the existing shop-scoped Unified
Price List mechanism. Add no default prices or production catalogue backfill.
Custom Item definitions continue through the existing Unified Price List editor.

Offer catalogue-matched Items from the immediately preceding construction level
in the same Block as explicit choices, not automatic copies or costs. Existing
measurement inheritance stays independent. Same-level sibling Component geometry
is available for deliberate reuse in costing; retain owned-project filtering,
unit compatibility and Item-specific takeoff ownership checks. MM offers the
existing shared Item measurement workspace and Apply Rates path, with validated
Item context returning to its Measurement menu on Save/Close. Existing grouped
quantities support identical items without copying costs between levels.

Unresolved: an opening's association to a particular wall is not established by
its Component name. No automatic window/door-to-wall deduction or new detailed
superstructure formula is authorised by this change. Existing shared geometry,
group counts, explicit deduction sections and gross/net costing links remain
available. Do not guess wall/opening matches, recalculate saved costs, fabricate
engineering specifications or lift the detailed superstructure formula HOLD.
Unmatched prior-level catalogue Items remain on their original levels rather than
being recoded to a new definition. Legacy direct Components are retained, not
reparented or deleted.

Verification: manual source/diff review and whitespace checks only. No automated
tests, migrations, application startup, database writes or live Saves were run.
The previously observed Almond total was R139,136.10; this task has not performed
live total/Save verification. Foundation formulas, saved costing, shop isolation,
Unified Price List ownership and historical Output remain unchanged. All other
HOLDs remain unchanged.


## Editable working BOQ and BOQ-only rate register (14 December 2026)

Starting from `eb8291ed`, remove the saved-cost Item-selection restriction added
in that change. The working BOQ remains editable after Save: existing Item IDs,
measurements, cost-line IDs, quantities, rates and DC/MM links stay available for
explicit changes. Use the established calculation engine and existing update
paths rather than adding replacement costs on every edit.

**Save does not mean finalise. The working BOQ remains editable. Historical documents preserve previous versions.**

**Capture once, retrieve everywhere, confirm only when changing.**

Expose Remove Item and Remove Component in their existing working workspaces.
Item removal deletes only its owned cost lines and Item; existing cascading
geometry-cost links are removed, not unrelated shared measurements. Component
removal preserves its geometry IDs by retaining measurements at its existing
parent Level/Block, so sibling costs and inheritance retain their sources. Legacy
root Components with measurements but no parent require explicit association
review; do not invent a destination or delete shared measurements. Preserve
Project Setup's exclusive Block/Level authority and populated-level protections.

Foundation report snapshots are historical evidence, not locks on component
names/categories. Removing their owning working Component archives the current
report_posting pointer and removes that working charge, retaining level geometry
and immutable report_history. Editing/regenerating a foundation report continues
to use its existing revision-checked replacement pointer and dated history. Keep
validation against duplicate/overlapping direct material charges and reports;
show a concise inline error rather than treating an ordinary saved record as
finalised. Preserve genuine stale-edit, ownership, unit and duplicate validation.
Previously generated PDF bytes and historical Output retrieval are unchanged.

Only BOQ shops (`trade=boq`) use the simplified Unified Price List: Component |
Item | Unit | Material Rate | Labour Rate | Total Rate. Reuse protrade_boq_items,
existing component catalogue keys, permanent codes, Units and shop locks. New
codes are allocated from the existing component prefix/letter sequence under the
owned shop lock, including reserved catalogue and saved Item codes. Expose no
Quantity or Amount-at-Quantity field; preserve old stored quantities on edits.
New definitions use the schema-required quantity default internally. Retain
existing combined-only rates exactly unless split rates are explicitly supplied;
do not fabricate a material/labour split. Other trade Price List screens and
contracts remain unchanged. Unclassified legacy BOQ trade rates remain accessible
through Other saved trade rates without backfill or recoding.

+ Custom opens a small modal in the current Item/Price List workspace. Save
creates only the owned shop's catalogue definition and rates, returns its real
source ID/code, selects it automatically in the Item dropdown and keeps the BOQ
open. Selecting/saving the Item uses the existing owned Item route; it does not
silently copy quantity or cost rows. Existing Component custom capture remains
inline. Capture errors appear inside the active form; no unnecessary change
confirmation is added to Item selection. Keep CSRF, authentication, source
validation, duplicate checks, exact rate parsing and uncertain-save messages.

Verification: manual source/diff and whitespace review only. No migrations,
automated tests, compilation, application startup, production database changes or
live Saves were run. Live Save, costing recalculation, modal and historical PDF
verification remain outstanding. Legacy parentless shared-measurement associations
remain an explicit removal blocker; no associations were guessed. All other
HOLDs remain unchanged, including detailed superstructure formulas.


Rate retrieval includes both existing Component definitions and saved child cost
specifications in the owned shop's Price List and costing picker. Preserve their
parent Item codes, Units, source IDs and combined-only rates; do not duplicate
legacy rows in the picker or reset their stored quantities. Overlap checks are
scoped to the edited Component's Level, so an unresolved overlap elsewhere does
not lock unrelated working edits. Component removal also stops with an inline
association error if retaining its geometry at its established parent would
collide with an existing structural identity; never merge or replace those rows.


## BOQ Select / Calculate / Cost / Accumulate (15 December 2026)

Starting from `d71437b2`, Project Setup opens the existing per-Block/Level
measurement workspaces for footprint, foundation runs, footings, piles, columns,
beam relationships, Foundation Depths, Level Heights and shared measured elements.
Reuse their existing tables, permanent IDs, capture forms, validators and history.
Do not require an Item or a completed preceding Level/Component to capture shared
measurements. Structural capture without an Item verifies the owned Block/Level
and active-level association directly. Preserve the older owned Item route for
compatibility. One menu / one active workspace still applies; closing measurement
capture returns to Project Setup. Existing Level and sibling Component generic
layouts are editable there without moving their saved node associations.

**Project Setup owns the measurements. The calculation engine supplies the quantities. Costing applies the rates.**

**Select ? Calculate ? Cost ? Accumulate.**

**Capture once, retrieve everywhere, confirm only when changing. Save does not mean finalise.**

Cost in the Register opens the existing costing interface directly. Remove the
DC/MM choice, retain Description | Unit | Quantity | Rate | Total and inline
Edit/Remove. Keep direct quantity/rate capture, including plant hire. Retrieve
owned Unified Price List rates; identify unsourced rates as provisional. Working
volume quantities display three decimals while preserving calculation precision.
Older measurement costing links lead into Project Setup rather than establishing
another measurement workspace or engine.

Use the existing geometry engine and geometry-cost links for explicit individual,
grouped and All element selections. Store selected permanent source element IDs
in the existing geometry JSON cost_selections map, keyed by owned cost-line ID;
no migration or new costing store. Re-evaluate selected sections through the same
geometry engine on read, so source changes update linked calculated quantities
and the existing Item/Component/Level/Block/Project accumulators. If a selected
identity disappears or measurements are missing, show an incomplete quantity,
never substitute another element or silently switch to all elements. Validate
selections, units, owned scope and Item-specific takeoffs on Save. Reject element
coverage already charged in another linked cost for the same Item/unit, including
individual/group overlap. Editing excludes the existing cost line from that check.
Manual quantities and unclassified legacy duplicate coverage require explicit
review; do not infer their physical scope.

Foundation capture is exposed as a read-only element view through its existing
hydrator and the existing rectangular geometry formulas. Runs retrieve saved
length/width/thickness; footing and column groups retrieve dimensions/counts and
existing derived below-slab column heights. Where one saved structural source
association supplies exactly one reference per column and individual footing,
expose those actual column references for individual/group selection. Otherwise
retain the known footing group rather than inventing physical references or
shared-footing associations. Unknown counts are not defaulted to one. Floor-role
structural layouts expose actual column references with the existing Level Height
and beam-clearance calculation, and beam connection references with their saved
lengths/dimensions. Foundation beam alignments supply no beam costing quantities.
These are derived read views, not additional measurement records. Their editing
and generic inheritance are rejected by the generic saver; use their dedicated
Project Setup capture. Preserve cost selection metadata during source edits.

Blockers: actual strip-to-footing intersections, applicable end allowances,
slab-area/outline associations and wall-to-opening associations are not proven by
matching names or lengths. Existing generic addition/deduction/overlap capture
remains available for explicitly established geometry, but do not fabricate these
links or represent a gross capture as verified net geometry. Foundation/structural
source views offer gross quantities only; net quantities stay unavailable without
verified overlap capture. Existing aggregate Foundation-to-Slab postings still
require explicit reconciliation before individual material charges can coexist;
never silently discard their other charges or double count them. Detailed
superstructure formulas and all unrelated HOLDs remain unchanged.

The supplied CD example is a conditional arithmetic reference, not application
constants or verification of saved site relationships: (28.240 - 4 x 1.200 +
2 x 0.250) x 0.600 x 0.250 = 3.591 m3; at R1,800/m3 this is R6,463.80.
One footing is 1.200 x 1.200 x 0.250 = 0.360 m3. This requires each stated
footing overlap to cover the strip's full width and applicable concrete depth,
and those end allowances to be established. The current source-driven gross
calculator cannot establish those intersections from the example alone.

Verification: manual source/diff and whitespace review only. No migrations,
automated tests, compilation, application startup, production database changes or
live Saves were run. Live selection, Save, source-change recalculation, financial
totals and historical-document verification remain outstanding. Original saved
records/costs, shop isolation, historical report snapshots/PDFs and Output are not
rewritten by navigation or these derived views.


## Almond working reset and scoped BOQ Register (15 December 2026)

Starting from `e7d43a19`, the user explicitly authorises a working-cost reset only
for Almond, project_id=1 / shop_id=8. This does not authorise migrations or any
other programme/project/shop changes. Verify the deployed service's assigned
connection against the production identity protocol above; never use the local
SQLite-configured environment, substitute credentials or change roles to pass.

**Reset costing, not building data. Project Setup ? Select Block, Level and Component ? Select Item ? DC.**

Replace the long Register with dependent Block | Level | Component dropdowns and
only the selected Component's Item | DC | Total | Remove register, with + Item
and Close. No automatic first Component selection. Add Component remains an
option within its dropdown and uses the existing owned capture. Register links,
Item Save/Cancel/Remove, costing Back/Close and explicit URLs retain the selected
Component and therefore its established Level/Block. Session storage supplements
explicit context but does not define ownership. Output continues to use the full
consolidated project state, independently of the visible register selection.
Retain Project Setup | Output as the main menu and the single five-column costing
interface. Item edits/removal remain working operations, not finalisation.

`scripts/boq_reset.py --plan` is a read-only production identity/ancestry and
association preflight. `--apply` is the separately explicit data operation already
authorised in this task; it repeats preflight under owned shop/project locks in a
single serializable transaction. Before clearing, it writes a durable private
backup in existing geometry JSON under working_boq_backup, verifies its read-back
SHA-256, and stores exact PostgreSQL JSON row text for affected/project records,
measurements, geometry, catalogue rates and immutable issue snapshots. No new
table, migration, app startup or secondary calculation engine is used. Backup
geometry is excluded from measured-element loading and generic editing. Keep its
ID/checksum in the execution record; do not publish its private financial payload.

Reset removes only owned project 1 cost links and cost lines, and archives selected Items.
Archive current aggregate foundation report_posting pointers into their existing
superseded history while retaining immutable report_history and source records.
Remove only deleted cost IDs from geometry cost metadata. Keep every Block, Level,
Component and Item node, legacy measurement and geometry identity/parent/source: Component
nodes can be shared measurement anchors and must not be cascaded away merely to
clear register selections. The new register leaves these available but unselected;
without active Item selections/cost lines/current aggregate charges the working total is zero.
Record legacy Components without an established Level as unresolved anchors,
retain them, and never invent a replacement measurement association.

Before commit, verify exact preservation of nodes, legacy measurements, historical
issues, original geometry identities/measurements/relationships/report_history,
all catalogue rows and other projects/shops. Geometry data may differ only by the
explicitly planned removal of cost metadata and archival of current charge
pointers; compare it with the exact precomputed expected JSON. Roll back on any
scope, ownership, association, source-change, identity or preservation failure.
Verify zero cost rows/active Item selections and no current aggregate charges before commit and
repeat read-only verification after commit. Do not repeatedly run an uncertain
reset or delete measurement records to force success.

Preparation source/diff review only; no automated tests or migrations. Live UI
inspection confirmed deployed e7d43a19 and Almond's then-current R140,831.15. The
local DATABASE_URL identifies a SQLite file and was not used for database work.
Production reset/backup completion must be recorded only after verified execution.
All unrelated HOLDs remain unchanged.


Item IDs may own saved takeoff dimensions. Archive their working selection in a
separate working_boq_state field beside the immutable backup payload; do not
delete these IDs. Explicitly choosing the same catalogue Item reactivates that
identity and its measurements without restoring old cost rows. New Items remain
independent. Item removal after reset retires the selection while preserving its
measurement anchor. A subsequent deliberate Cost Save is always included in
working totals, even from a stale tab; never hide charged Items. The reset is not
repeated when the working register is already clear. This is selection visibility,
not another measurement or costing engine.


### Almond reset execution ? initial rollback (15 December 2026)

Read-only production preflight verified 8 owned nodes, 4 geometry records, 2 Item
selections, 1 cost line and 2 shop catalogue records, with no unresolved Component
anchors. The initial apply transaction verified its backup read-back but then hit
PostgreSQL's ambiguous `unknown - unknown` operator error in the JSON transformation.
The transaction rolled back completely: the repeated preflight had the identical
fingerprint `15e4d99f92027584b02361813ac5948642d9e3d1b6c13083abaab308eadb341d`
and original counts. That rolled-back backup is not a completed durable backup.
Read-only SQL diagnosis established the missing parentheses around the JSON arrow
operand. Correct only that expression, evaluate all planned geometry transforms
in read-only preflight, and expose SQLSTATE/message diagnostics without dumping
private record parameters. No register redesign, migrations or automated tests.
Reset completion remains pending until the subsequent guarded commit is verified.


### Almond reset completed and database-verified ? 15 December 2026

The user explicitly renewed execution authority starting from `05c24dcb`. After
the documented initial rollback, deployed correction `47d346ca` was confirmed in
the authenticated Render shell. Its read-only preflight successfully evaluated
all planned geometry transforms and reproduced the original pre-reset fingerprint.
The guarded `python scripts/boq_reset.py --apply` then COMMITTED and its subsequent
read-only verification passed. Do not repeat the reset for this completed request.

Durable private backup: `protrade_boq_geometry.id=6`, backup ID
`e92cfb45-40ee-4053-b080-a5c4d429fe9b`, verified SHA-256
`67f3b0501205aee03c6bba68b0c65c24286925a8080091258f68dbb1bba848d9`.
The backup payload and exact PostgreSQL row text were read back and checked before
cost clearing. The earlier backup ID emitted during the failed transaction was
rolled back and is NOT the completed backup.

Committed results for Almond only (project 1 / shop 8): working total `0.00`,
zero cost lines, zero geometry-cost links, zero active Item selections and no
current aggregate foundation charges. Preserve all 8 building/Component nodes,
all 4 original geometry records, both Item identities as inactive measurement
anchors, both shop catalogue rate records and all source relationships. Geometry
count is now 5 solely because of the private backup record. Existing legacy
measurement-table row count remains zero; captured building data lives in the
retained geometry records. Foundation report_history remains unchanged, with the
removed current charge pointer appended to the existing superseded history.
No unresolved Component-to-Level anchors were reported.

Before commit, exact expected-JSON comparison verified preservation of every
original geometry identity, parent, structural ID, dimensions, relationships and
historical report data, allowing only the planned working charge/cost metadata
changes. Exact node, Item, legacy measurement, project-header, historical-issue,
catalogue and other-project preservation checks passed. Post-commit read-only
preflight repeated identity/ancestry checks and confirmed 8 nodes, 2 retained Item
identities, 0 cost lines, 0 active selections, 5 geometry rows (including backup)
and 2 shop catalogue rows. Post-reset snapshot fingerprint:
`21f651a610757aadbd68d920803642509d30b733b397aa5c731063229dcf2a7f`.

Live browser navigation reached the BOQ Register window after commit, but final
visual confirmation could not be captured: Computer Use repeatedly reported
`could not capture accessibility state for browser window 66506`, including the
fresh window-binding recovery and screenshot fallback. Therefore database reset
and preservation are verified; final browser presentation is NOT claimed verified.
No further UI input was issued after recovery failed. No redesign, migrations,
automated tests or application startup were performed; all unrelated HOLDs remain.


### Component-dependent Items and foundation segment DC (15 December 2026)

**The Item determines what we are costing. The segment determines which measured element we are costing.**

**Select → Calculate → Cost → Accumulate.**

Component changes in the Item modal refresh its heading, catalogue choices, save
target, custom Item category and Cancel context together, clearing the previous
Item identity. Reuse the existing exact Component-to-catalogue resolver; Foundation
/ Footings must use foundation Items, independently of an older saved category.
Do not retain stale Item choices while changing Component scope.

Concrete strip foundation DC retrieves saved foundation run references from the
selected Level. Show Select, Segment, Quantity (m³), Rate and Total, with Select
All and immediate previews. Evaluate selected runs through the existing geometry
engine and persist through its existing cost bindings; no second calculation
engine, new measurement store or measurement capture inside costing. Existing
TLB and other Item costing interfaces remain in place. Retain reusable descriptions,
shop-owned applicable prices, split material/labour rates and selection context.
Manual rate overrides are identified as provisional; segment saving does not
rewrite catalogue rates.

Save selected segments in one owned transaction, serialised against existing
costing writes. Recheck source revisions and duplicate element coverage. Update
an existing individual segment cost rather than inserting another charge. Reuse
an untouched initial Item cost slot; preserve grouped and unlinked legacy costs
for review through Existing Cost Lines. Block overlapping aggregate foundation
charges and Component lump sums. Source-linked quantities continue to retrieve
changed measurements through the established calculation engine.

Unresolved calculation relationship: existing foundation capture does not establish
per-run footing overlap deductions or end allowances. The selector explicitly
labels the available quantities as gross and flags those missing relationships.
Do not infer them from group quantities, footprint proximity, the user's CD
example or unrelated depth-transition allowances. Verified net strip costing
remains blocked by those missing Project Setup relationships; no hardcoded
lengths, footing counts, allowances or rates were introduced.

Source/diff review only for this change. No migrations, automated tests,
application startup, database changes or register reset were performed. Live Save,
rate retrieval and costing verification remain outstanding. Historical documents,
Project Setup records and all unrelated HOLDs remain unchanged.


### One cumulative BOQ register and Add Item flow (15 December 2026)

**One register. One Add Item button. One costing interface.**

The working register displays all active Items across the project with Block,
Level, Component, Item, DC, Total and Remove. Keep it visible during Item
selection and DC. Use the unfiltered project state for its rows and totals,
independently of the selected Item's costing state. No saved costing is cleared,
recreated or recalculated using a different formula by this presentation change.
In particular, preserve Almond's existing TLB hire and trench excavation labour;
the user-reported R6,500 total is not a replacement value to write or hardcode.

A single Add Item modal selects Block, Level, Component and Item in dependency
order. Retain the previous selection within the scoped project session. Retrieve
the full existing component catalogue, including FND-F02 / Concrete strip
foundations under Foundation / Footings. Clear downstream selections when their
parent changes. Show existing Components plus applicable catalogue categories;
reuse an established Component or create its missing working selection as part
of the Item transaction, without a separate Add Component step. Validate owned
Block/Level ancestry and active Level, catalogue membership and Component mapping
on the server. Serialize selection against project costing and reuse existing
Item IDs instead of adding duplicates. Project Setup remains authoritative for
Blocks, Levels and measurements.

Continue to DC uses the existing costing interface. Strip foundation DC retains
the saved segment selector and original run identities/measurements; quantities
remain clearly labelled gross, with unresolved footing deductions and end
allowances unchanged. No example segment references, dimensions or rates are
hardcoded. Successful individual, grouped/legacy and strip-selector costing Save
returns to the cumulative register with selected Component context.

Verification for this change is source and diff review only. Live retrieval of
Almond's AB, BC, CD, DE and EA segments, live Save and confirmation of the
user-reported R6,500 total remain outstanding. No database writes, register resets,
migrations, automated tests or application startup were performed. Existing
measurements, shop rates, historical documents and all unrelated HOLDs remain.


### Simplified foundation Item Costing (15 December 2026)

**One active workspace at a time. Capture once, retrieve everywhere. Select → Calculate → Cost → Accumulate.**

Leave the established Add Item modal unchanged. During DC, hide the cumulative
register and show only the selected Item Costing workspace. Successful costing
Save and foundation Cancel return to the cumulative register with context intact.
Widen DC and use a fixed-layout, full-width foundation table without a horizontal
scroll wrapper: Select, Segment, Volume (m³), Rate (R), Total (R). Retrieve the
saved footprint sequence, including closure; keep additional saved runs after it.
Never hardcode AB, BC, CD, DE, EA or their dimensions.

All segments open unselected. Retain Select All, independent rate adjustments and
immediate selected totals. Prefer a saved segment rate, then an applicable owned
shop/Item price. Otherwise reuse the existing foundation report's provisional
concrete rate of R1,800/m³ through a shared constant; do not create or overwrite
a catalogue rate. Preserve saved descriptions and split rate provenance internally.
Adjusting a rate does not implicitly select a segment.

Remove Description, Rate Source and Existing Cost Lines from foundation DC.
Retain the short note: Gross quantities — footing deductions pending. Essential
missing-measurement and duplicate-coverage validation remains in the workspace.
Do not fabricate footing deductions or end allowances. The existing gross-volume
calculation engine, source bindings, transactional saves and duplicate protection
remain unchanged. Existing grouped/unlinked charges are not silently replaced.

Source/diff review only; live Save, rendered layout and the user-reported R6,500
working total remain unverified. No database writes, migrations, automated tests,
resets or application startup were performed. Preserve existing TLB and excavation
costing, measurements, relationships, historical documents and unrelated HOLDs.


### Standard structural Basic Cost per Level (15 December 2026)

**Capture the building measurements once. Calculate the basic structural cost of each level automatically. Add additional items as required.**

**Standard costing templates, not fixed measurements or prices.**

The BOQ Register presents Block, Level, Basic Cost, Additional Cost and Total.
Calculate Basic Cost opens a scoped review for each independent active Level;
Additional Cost opens its existing Item/DC register. Retain the unchanged Add Item
modal. Derive both totals from existing costing state, not a second ledger. Surface
unmapped legacy costing as unresolved rather than silently discarding its total.
Existing individual structural costs remain in Additional Cost pending explicit
reconciliation; no existing costs or IDs are moved or deleted automatically.

Level 0 uses the existing Foundation to Slab engine, saved source revisions,
shop prices, established provisional rates and rate overrides. Display measured
details and provisional/estimated bases before Save. Save reuses the existing
report posting transaction: it replaces the current Level charge while preserving
historical snapshots and additional direct costs. A missing Foundation component
may be established during successful posting, after validation; ambiguous multiple
Foundation components require reconciliation. No cost is posted merely by opening
the calculation. Missing measurements are directed to Project Setup.

Retain templates for Level 0 strip concrete, footings/columns, foundation brickwork,
ground-bearing slab, reinforcement and BRC mesh; upper Levels list columns, beams,
walls, suspended slab, reinforcement and formwork. Templates are category definitions,
not assumed dimensions/specifications. Existing Foundation to Slab budget allowances
remain unchanged and visibly provisional. Gross footing overlap deductions and
end allowances remain unresolved and are identified; do not substitute unrelated
transition-concrete calculations for verified overlaps.

Implementation blocker: the existing Foundation to Slab engine does not provide a
verified complete upper-floor wall/opening, suspended slab, reinforcement or formwork
take-off. Upper-Level review retrieves available gross column/beam quantities through
the existing geometry engine and exposes the missing template rows. Upper-Level
aggregate Save remains disabled rather than fabricating quantities or introducing
unverified detailed superstructure formulas. A legacy Level without a verified
construction-level association is also blocked. No Level renaming or migration.

Reconciliation: existing costed structural Items must be reviewed before saving a
foundation aggregate. Strengthen the existing overlap guard to include geometry-linked
costs even when their manual placeholder quantity is zero, and recognise separately
named reinforcement/steel/mesh. Preserve unrelated earthworks TLB and excavation
labour. Multiple Foundation components require an explicit established owner. No
production reconciliation or removal was performed during implementation.

Source/diff review only. No automated tests, migrations, resets, database writes or
application startup were performed. Live Basic Cost Save/replacement, price retrieval,
Output and the existing working total remain unverified. Existing records, measurements,
historical reports, shop isolation and all unrelated HOLDs remain unchanged.


### Automatic preliminary Basic Cost per Level (15 December 2026)

**Capture measurements once in Project Setup, retrieve automatically, calculate immediately and refine later.**

This instruction supersedes the earlier incomplete-estimate Save block. Retain
the five-column BOQ Register and existing Add Item/DC workflows. Present the
standard Foundation & Plinth name as Plinth Level (Level 0) in the convention,
Level Heights projection and shared structure. Preserve every ID, association,
stored historical label and custom descriptive name; no bulk rename or migration.

Basic Cost opens immediately for an owned, active Block/Level. Level 0 reuses the
existing Foundation to Slab report quantities/rates and its visibly estimated
reinforcement/mesh allowances. Upper Levels retrieve existing column/beam geometry,
explicit slab area and Level Heights thickness, plus applicable saved brickwork
geometry. Reuse the geometry section calculator for user-entered temporary
rectangular dimensions. Do not infer steel schedules or formwork contact faces.
Retrieve unambiguous applicable shop rates; reuse established foundation concrete,
brickwork and steel provisional rates through shared constants. Other missing
rates remain pending and may be entered temporarily.

Allow temporary quantity, dimensions, deduction and rate overrides. Blank overrides
retrieve source values; missing rows are explicitly pending and excluded from the
preliminary calculated subtotal, rather than blocking Save. Input validation still
rejects invalid values and deductions greater than gross quantities. Temporary
inputs are saved as estimate overrides and never overwrite Project Setup or the
Unified Price List. Recalculate reloads source data while retaining unsaved overrides
in the scoped browser session. Missing upper-level quantities can inherit the
preceding level's saved preliminary net quantity/rate, with local source measurements
and individual overrides taking precedence. Identify inherited values as provisional.

Store each current estimate and its retained prior snapshots in the existing owned
geometry JSON store under basic_cost/basic_cost_history, excluded from measurement
geometry evaluation. This is costing metadata, not another measurement engine.
Save serialises on the existing project lock and checks source/estimate revisions
and the calculated source/rate fingerprint. Keep a stable component owner and
protect its association. No costing is saved by merely opening or recalculating.

Reconciliation preserves original structural cost records and old Foundation to
Slab postings. Classify identified structural charges into Basic Cost and retain
additional plant, excavation/labour, windows, doors, services and finishes separately.
Represent the new saved Basic Cost as a transparent reconciliation adjustment:
saved structural target minus existing structural charges. Include this adjustment
through the established cost evaluator and rollups/Output, so recalculation replaces
the target instead of adding another full structural charge. Additional DC values
are neither credited nor removed. When estimate rows remain incomplete, retain
known structural charges as the minimum target rather than losing their value.
The adjustment may be a credit when a complete recalculation is lower. Preserve
source-linked costs, price records and report history; no automatic deletions or
register resets. Existing foundation aggregate overlap checks remain for workflows
without a preliminary Basic Cost reconciliation.

Unresolved: foundation footing deductions/end allowances, beam/slab and column/slab
intersections, wall openings, reinforcement specifications and formwork contact
faces require verified relationships or explicit temporary inputs. Deduct only
verified applicable quantities; identify gross/preliminary results. An unresolved
legacy construction-level association is reported and uses an explicitly temporary
upper-level estimate template without renaming its saved Level. Conflicting slab
areas remain pending. Automated material/specification assumptions are not added.

Verification was source/diff review only. No automated tests, migrations, application
startup, production data writes or resets were performed. Live preliminary Save,
replacement/reconciliation, inheritance, price retrieval, PDF/Output and financial
totals remain unverified. Historical documents remain untouched. All unrelated
HOLDs remain unchanged.


### Substructure and superstructure register structure (15 December 2026)

Establish the register structure first; address constituent calculations separately.
Retain Project Setup and Output, and show two dependent Block/Level dropdowns using
the existing Project Setup structure. Reuse the same display for every Block.
Restore the previous valid scope per project/shop browser session; otherwise open
the first established Block/Level. Scope navigation is GET-only and must not create
or update Blocks, Levels, measurements or costing. Keep the Add Item modal and
existing DC records accessible; Close additional costs returns to the selected scope.

For verified Level 0, display Strip foundations, Column footings, Foundation columns,
Foundation brickwork and Ground-bearing slab under Substructure. For verified Levels
1 onwards, display Columns, Beams, External walls, Internal walls and Suspended slab
under Superstructure. An unresolved construction-level association is reported rather
than inferred from a descriptive name or silently remapped.

Use Constituent Part and Cost (R), followed by Basic Cost, Additional Cost and Level
Total. Retrieve existing Basic/Additional/Level totals from the existing register
summary, the Block total from its existing summary, and the project grand total
from the existing project summary. Do not add quantity, rate, overlap or apportionment
calculations. Retain access to the existing Basic Cost breakdown through its total.

Individual constituent costs currently show a dash for pending allocation. Existing
aggregate material reports and preliminary reconciliation targets do not establish
verified separate costs for all constituent parts, particularly external/internal
walls. Do not fabricate allocations or display false zero costs. This presentation
change leaves existing total amounts, original costing records, provisional inputs,
additional DC charges, measurement associations, rates and report history untouched.
Legacy costing associations remain flagged and included in existing project totals.

Source/diff review only. No migrations, automated tests, resets, application startup
or production data changes were performed. Live dependent selection, layout and
financial totals remain unverified. Existing calculation and measurement-association
issues remain outstanding; all unrelated HOLDs remain unchanged.


### Clickable constituent costing (15 December 2026)

**Capture once, retrieve everywhere, calculate automatically and allow editing at any time.**

Every verified Substructure/Superstructure constituent links to an owned Block/Level
workspace using a stable constituent key. Hide the main register there. Display
Description, Unit, Quantity, Rate and Total as calculated results first. Edit exposes
temporary dimensions, quantities, deductions and rates; recalculate previews on input.
Save and Close return to the same Block/Level. Temporary edits never silently alter
shared Project Setup measurements. The shared-measurement Edit link explicitly
confirms the shared impact before opening the established Project Setup capture;
retain its existing measurement Save/confirmation workflow rather than introducing
another source-measurement API or bypassing confirmation.

Foundation constituent reports filter the existing Foundation to Slab engine's
explicit emitted work categories, including their associated reinforcement/BRC mesh.
Do not change formulas, rates, source IDs or ordinary whole-foundation reports.
Upper concrete constituents retrieve their established geometry; associated steel
and formwork remain explicitly provisional where specifications are unavailable.
External/Internal walls retrieve only explicitly named matching measurement groups;
never split an unclassified wall total by assumption. Existing applicable whole-level
rate overrides are retained; whole-level material quantities are not apportioned.

Persist constituent entries beneath the existing basic_cost snapshot, retaining
independent overrides, priced rows and replacement amounts. Saving a constituent
replaces that entry and preserves every other entry. Source/price fingerprints,
source revisions, estimate revision and the project lock protect concurrent saves.
Retain the existing saved-history snapshots and cost reconciliation engine. Once
constituent entries exist, Basic Cost opens their summary rather than overwriting
individual allocations through the former whole-level editor.

Basic Cost is the sum of saved constituent amounts plus any explicitly identified
legacy structural balance pending reconciliation. Do not guess where an existing
aggregate belongs or erase it on the first partial constituent Save. Retain that
balance while constituents remain unallocated/incomplete; release it when the full
constituent breakdown has been established. The balance is displayed in the register
and summary, not concealed within an arbitrary constituent. Original structural
cost records remain intact and are credited through the existing Basic Cost adjustment,
preventing duplicate charging. Additional DC costs remain separate and unchanged.
Level/Block/Project totals continue through established rollups and Output.

Outstanding: gross footing deductions/end allowances, structural intersections,
opening deductions, unclassified wall associations, steel/formwork specifications
and legacy aggregate allocation. These are flagged without blocking preliminary
Save; valid temporary inputs remain available. No production reconciliation,
measurement changes or historical document regeneration was executed.

Source/diff review only. No migrations, automated tests, application startup or
production resets/data writes were performed. Live constituent Edit/Save/replacement,
shared-measurement confirmation, allocation reconciliation, totals and Output remain
unverified. All unrelated HOLDs remain unchanged.


### Common rates and inherited superstructure retrieval (15 December 2026)

**Capture once, retrieve everywhere ? applicable to both measurements and rates.**

Use the existing shop-owned Unified Price List as the common pricing source for
all Basic Cost constituents, Blocks and Levels. Resolve material identity and Unit
instead of requiring each constituent description to equal a price description.
Concrete uses m3, steel kg, brickwork m3, BRC mesh m2 and formwork m2. Prefer the
explicit project-to-UPL source association, then an unambiguous applicable saved
price. Retain the established provisional fallbacks of R1,800, R22, R2,500 and R65
respectively. Formwork has no invented fallback. Multiple differing saved choices
are flagged and require selection in Common rates. Preserve individual Edit rate
overrides and legacy saved DC rates. The strip selector also retrieves the same
common concrete source for new rates without overwriting saved individual rates.

Expose Common rates under Edit in the constituent workspace. Its small editor
selects an existing applicable UPL item or captures a missing common price through
the established UPL saver. Confirm the shop-price impact and project-wide Basic
Cost recalculation before applying. Reuse existing source IDs and catalogue codes;
record project source mappings, not a parallel price list. Reject stale common-price
previews. Serialize shop/project changes and update UPL prices, source mappings and
all saved Basic Cost rate calculations in one transaction. Retain explicitly entered
individual rate overrides, stored net quantities, provisional flags and legacy
reconciliation balances. Recalculation replaces current targets and retains earlier
snapshots; it never inserts duplicate charges or changes additional DC costs. Preserve
old source/rate details in the common-rate history. Shop price edits affect future
retrieval by other projects, but this action recalculates only the selected project.

Fix retrieval: Basic Cost previously read only local saved floor rows and missed
explicit Level Heights layout snapshots, while exact description pricing missed
common material rates. Retrieve the owned local floor capture or its explicitly
associated snapshot; fill only missing fields from matching saved source identities.
Recover column quantity/dimensions through source footing-group IDs, retain saved
column references and overrides, and use applicable Level Heights/beam clearances.
Retrieve exact connected beam lengths/dimensions, slab areas/thicknesses and inherited
source fields without altering captured records or assuming intermediate spacing.
Fix modern grouped-beam normalisation so a supplied pairs list does not evaluate
missing legacy a/b fields. Saved floor heights remain usable where the central
height register is incomplete, without renaming or re-associating any Level.

Reuse existing section/geometry/legacy measurement evaluators for quantities. For
explicitly classified wall groups, retrieve geometry or legacy measurement rows
without counting both; apply the applicable known Level height only where a wall
height is genuinely missing and no unresolved explicit height reference exists.
Keep external/internal role ambiguity, opening/structural deductions, source count
conflicts and missing specifications flagged. Do not invent beam dimensions, wall
thicknesses, reinforcement schedules, formwork faces or unknown rate values. Known
individual measurements and independent Level overrides take precedence over sources.

Source/diff review only. No migrations, automated tests, application startup,
production writes or resets were performed. Live source retrieval, common-price
confirmation, atomic recalculation, individual override retention, totals and Output
remain unverified. Existing historical documents and all unrelated HOLDs remain.


### Provisional column steel and formwork (15 December 2026)

Column reinforcement defaults to an editable provisional allowance of 200 kg per
m3 of column concrete. Use the effective revised/net column concrete quantity so
steel recalculates with concrete edits. Engineer-specified steel input takes priority
over allowances and generic revised quantities. Retain existing specified bar schedules
and explicit source allowances; do not replace mixed specified/estimated schedules
with an assumed aggregate allowance. Foundation column reports use the 200 default
only where no column allowance or specified bars exist; other foundation steel
scope defaults remain unchanged.

Calculate column formwork from each retrieved column/group using Number x
2 x (Width + Depth) x Height, with proper mm-to-m conversions and the applicable
column clear height. Preserve differing group dimensions and heights. Retrieve
known uniform dimensions as editable placeholders; a temporary dimension change
uses the other retrieved dimensions rather than requiring recapture. Concrete
dimension overrides also update dependent column formwork. A concrete quantity-only
override does not imply a new perimeter/height; retain measured formwork or use its
own quantity/dimension override. Deduct only explicitly entered applicable formwork
area and reject deductions greater than gross area.

Add R450/m2 as the established provisional common formwork fallback, reusable
project-wide through the existing common-rate resolver/editor. Concrete R1,800/m3
and steel R22/kg remain their established fallbacks; applicable saved common prices
and individual rate overrides retain precedence. No Price List records are inserted
merely by opening a workspace.

Results remain read-only until Edit. Expose provisional steel allowance, revised
quantity, engineer-specified steel, temporary dimensions, deductions and rate fields
there. Server and immediate previews follow the same precedence/dependencies.
Save uses the existing constituent replacement, reconciliation and historical
snapshot flow, preserving register layout and additional DC costs. Do not change
shared source dimensions or height records when saving estimate overrides.

The user's Ground Floor example (1.3068 m3 concrete; 261.36 kg steel; 23.76 m2
formwork; R18,794.16 total at the stated rates) is a reference calculation, never a
hardcoded quantity or saved charge. Source/formula review is consistent with the
requested arithmetic. Live source retrieval, Edit/Save, replacement, deductions,
engineer-quantity priority, cumulative totals and Output remain unverified.
No migrations, automated tests, application startup, production writes or resets
were performed. Existing measurement associations/deductions and unrelated HOLDs
remain outstanding.


### Automatic beam downstand costing (15 December 2026)

Beam constituent costing reuses the column Edit/Save/Close workflow and existing
common rates: concrete R1,800/m3, steel R22/kg and formwork R450/m2 as provisional
fallbacks, with saved applicable prices/individual overrides retaining precedence.
Retrieve owned beam groups and exact column-pair lengths, including perimeter
alignments and additional connections. Do not assume intermediate spacing, section
dimensions or unmeasured junction allowances. Display available lengths/dimensions
in the measured breakdown and flag only unavailable values/associations.

Saved beam depth is overall depth from slab top. Calculate depth below slab as
max(overall depth minus applicable slab thickness, 0). Concrete is Length x Width x
Depth below slab. Steel is effective net beam concrete x editable provisional
200 kg/m3. Formwork is Length x (Width + 2 x Depth below slab), including soffit
and sides. Convert mm correctly and aggregate actual runs without forcing common
cross-sections. Uniform sections can reuse aggregate known length as an Edit
placeholder; different sections retain their individual source measurements.

Temporary beam height/depth fields explicitly mean depth below slab, so never
subtract slab thickness again from those inputs. Changing temporary beam dimensions
recalculates dependent steel/formwork; quantity-only changes do not imply different
contact dimensions. Engineer-specified steel quantities and explicit quantity/rate
overrides retain precedence. Allow explicit junction-volume and formwork-area
deductions and reject deductions exceeding their measured quantity.

Count repeated/reversed identical column pairs once. Conflicting duplicate beam
sections remain flagged for review rather than selecting arbitrary dimensions.
An alignment without a measured beam section retains its known length and pending
width/depth; it does not acquire invented costs. Flush beams have zero downstand
concrete, with soffit/slab formwork overlap flagged for an explicit deduction.
Existing temporary beam depths without a stored slab basis are flagged for review;
new beam entries record their below-slab basis.

Save replaces only the selected Block/Level beam constituent entry, using existing
revision checks, historical snapshots and reconciliation rollups. Preserve completed
column entries, additional DC costs and captured measurements. Existing column
clearance calculations continue to use overall beam depth; this change does not
rewrite column measurements or previously saved column costs.

Source/diff review only. No migrations, automated tests, application startup,
production data writes or resets were performed. Live perimeter/additional-run
retrieval, slab exclusion, Edit/Save/replacement, deductions, cumulative totals and
Output remain unverified. Junction overlaps, missing section dimensions and other
unresolved associations remain flagged; all unrelated HOLDs remain unchanged.


### Common rate retrieval correction (15 December 2026)

Fix retrieval rather than creating another pricing system or repeatedly capturing
rates. Source review found two causes: the Edit input value contained only a saved
individual override, leaving the retrieved common rate as a placeholder; and common
lookup reused catalogue-filtered options with restrictive aliases, excluding some
owned UPL rows and annotated material/Unit descriptions.

Read common prices directly from the authoritative protrade_boq_items rows, joined
to the authenticated shop and project owner. Catalogue/trade presentation must not
hide a saved rate. Preserve source IDs as the first lookup authority when a project
association already exists; validate ownership, Unit and finite non-negative rate.
Resolve combined or material-plus-labour totals from that same UPL record. Normalise
Unit whitespace, Unicode superscripts and equivalent notation, plus material names.
Recognise steel/rebar and mesh names correctly, without misclassifying steel mesh
as kg steel. Reuse a sole/equivalent applicable saved rate despite description
annotations. Multiple differing applicable prices still require a source selection;
never silently choose one or overwrite a valid individual override. Established
provisional defaults remain clearly marked only where no applicable UPL price is
resolved. No automatic source-row insertion occurs on opening a workspace.

Populate the Edit rate input with its effective rate on opening. An unchanged common
value must not become an individual override merely because the form is saved.
Retain explicit existing overrides; differing entered rates are overrides. Use common
rate clears that override and retrieves the current source rate. Draft restoration
and empty-field blur also restore the source value without requiring recapture.

Retain the existing confirmed common-rate/project-wide recalculation transaction.
When changing a selected existing UPL source, update its rate in place with scoped
ownership checks, retaining its ID, code, description, trade, Unit and associations;
a catalogue classification is not required merely to edit that saved source's rate.
Preserve earlier rate/history snapshots, constituent overrides, saved costs until
explicit Save/recalculation, additional DC charges and historical documents. Missing
price capture still uses the existing UPL saver. No new pricing table or price store.

Verification is source/diff review only. No migrations, automated tests, application
startup, database changes or resets were performed. Production data-specific source
ambiguities, live opening/Edit/Save, common-rate recalculation, totals and Output
remain unverified. All other HOLDs remain unchanged.


### Almond measurement retrieval investigation ? access blocker (15 December 2026)

The user requires actual saved Almond / Block A / Ground Floor measurements before
another retrieval fix. Do not describe a source-code hypothesis as a verified live
root cause or apply speculative association changes. Preserve all measurements,
existing costs, rates, register layout and historical documents.

Read-only environment checks found the desktop process DATABASE_URL points to
SQLite and repository dotenv points to localhost/ait_local_db. Neither is the
verified deployed production service connection. No alternate database, role or
credentials were substituted. No Render API credential or CLI was available in
the inspected configured environment. Both computer-use entry points failed to
initialise with "Node runtime not found; install Node or set NODE_REPL_NODE_PATH";
the CUA entry point first reported an inactivity kernel reset, then the same Node
runtime failure on retry. Production browser/service-shell access was not established.
The actual retrieval failure therefore remains UNVERIFIED.

Prepared scripts/boq_measurement_trace.py for the authenticated deployed service
shell: python scripts/boq_measurement_trace.py. It accepts only the service-assigned
DATABASE_URL matching the production identity protocol and verifies actual driver
hostname, login/effective role, database, schema and port. Establish a repeatable-read
READ ONLY transaction before inspecting records. Verify Almond project 1 / shop 8
and owner, then output owned Block/Level/Component IDs, catalogue Item associations,
source geometry IDs/revisions, foundation/layout/footprint/heights, explicit inherited
snapshots, legacy dimensions and costing measurement links. Include saved preliminary
measurement overrides to distinguish true retrieval from prior temporary values.
Exclude reset backup payloads, rates, monetary values and historical reports. End
with rollback; there is no write, reset, migration or role-changing path. Emit the
deployed commit to establish the inspected version. This script was not executed
against production and no trace result or diagnosis is claimed.

Next required evidence is the trace JSON from the assigned Render service shell.
Compare Ground Floor's actual associations and source paths against Columns,
Beams and External Walls. Only then fix proven links/retrieval and explicitly name
truly missing dimensions. No runtime retrieval or calculation logic was changed
for this blocked investigation. No migrations, automated tests, application startup,
production writes or resets were performed. All other HOLDs remain unchanged.


### Production-diagnostic constituent retrieval correction (15 December 2026)

**Capture once, retrieve everywhere, calculate automatically.**

The user supplied the read-only production trace (deployed commit 44ac4b5d) and
explicitly confirmed its findings. Ground Floor node 6 / Block 1 has saved column
source quantities/dimensions with empty overrides: 10 x 220 x 220 x 2700 mm,
1.30680 m3 concrete, 261.36000 kg steel and 23.760 m2 formwork. Its beam source
already retrieves eight alignments totalling 86,160 mm, with blank section width
and depth. Therefore beam failure is missing section capture, not missing lengths.
External-wall failure was the calculator's dependency on named masonry groups;
it did not join the existing perimeter/Level height. Internal wall records and
slab steel/formwork quantities were absent in the diagnostic. These are user-supplied
production findings; direct browser access remained blocked by the Node runtime.

Beam Edit shows Reference, retrieved Length, Width and Overall Depth. Retrieve
local or explicitly inherited layout connections, including perimeter and additional
pairs, through the established layout adapter. Capture missing common width/depth
once, with individual section overrides. Retrieved lengths are not recaptured;
changing them uses Project Setup. Shared captures are explicitly confirmed and
saved into existing superstructure_capture records using the existing beam validator
and source identities. Permit incomplete sections for preliminary capture. Preserve
group IDs; per-pair dimensions on an existing grouped run remain specific overrides,
read by beam quantity and column-clearance adapters. Never write foundation alignment
sources merely to measure a subsequent floor. Existing column costs remain snapshots
until explicitly recalculated/saved.

External walls now join the declared perimeter sequence and applicable Level height.
Use local footprint or the explicitly linked same-Block layout source; never guess
another Level. Request missing thickness, retain retrieved lengths/heights, and
expose simple Wall Reference / Length / Height / Thickness controls. Internal walls
retrieve established wall records and allow Add Wall capture. Persist these as
standard owned wall sections in existing geometry records, with established component
roles and stable section IDs. Preserve other sections, source histories and declared
deduction operations; inherited wall sources use the existing resolver and are edited
through Project Setup to preserve their inheritance. New perimeter-length and Level-
height modes reuse their sources; actual height overrides remain independent.

Known opening/structural deduction sections are applied through existing section
quantities. Incomplete deduction dimensions, unmeasured openings and unresolved
structural intersections remain flagged, not invented. Standard geometry and layout
records remain the measurement sources; costing snapshots contain priced results,
not another parallel measurement register. Source updates and constituent replacement
occur under the same project transaction/revision checks. Roll back both if costing
validation fails. Shared measurement writes require explicit confirmation even when
the capture only fills previously missing dimensions.

Suspended slab concrete retains its existing area/thickness calculation. Provisional
steel uses the established structural allowance of 200 kg/m3, editable in Edit and
superseded by engineer-specified quantities. Formwork starts from retrieved slab
soffit area. Explicit deductions remain available; no unverified beam-soffit union,
opening dimensions, slab-edge faces or engineered reinforcement schedule is assumed.
Common rates and the Unified Price List retrieval are unchanged.

Simplify the main workspace to Description / Unit / Quantity / Rate / Total and
Edit / Save / Close. Put relevant measurement registers and common-rate controls
inside Edit. Remove repeated visible temporary-dimension fields and per-row rate
links. Retain prior estimate dimension overrides internally, identify them in the
single collapsible Calculation breakdown, and permit an explicit clear action.
Consolidate provisional flags, formulas, unresolved deductions, source details and
legacy reconciliation there. Retrieve/recalculate retains unsaved measurement and
rate controls in the scoped browser draft. Existing constituent replacement, legacy
balance protection, additional DC charges, rollups and historical documents remain.

No migrations, automated tests, application startup, production data writes or resets
were executed. Verification is source/diff review against the user's production
trace. Live new capture/retrieval, confirmation, Edit/Save atomicity, deductions,
column-cost preservation, totals and Output remain unverified. Missing beam widths/
depths, missing wall thicknesses/internal lengths and unresolved engineering/overlap
associations are requested explicitly. All unrelated HOLDs remain unchanged.


### Flexible BOQ measurements and integrated working costing (16 December 2026)

**Capture once, retrieve everywhere, calculate automatically and allow editing at
any time. Save means retain, not lock. Every level may have a different structural
arrangement.**

The simple constituent register and Description / Unit / Quantity / Rate / Total,
Edit / Save / Close workflow remain authoritative. Measurement editing belongs
inside the selected constituent. Reuse the existing foundation captures, structural
layout records, generic geometry sections, Level Heights, quantity evaluators and
Unified Price List. The adapters below extend existing JSON records; no new tables,
migration, parallel measurement store or second costing engine is required.

Each owned Block/Level can keep its own layout, actual beam/wall lengths, column
sections/heights, wall sections/openings and slab area/thickness. Independent level
arrangement retains the current layout locally and disables source backfill. Explicit
wall perimeter/height links can be restored independently; editing a linked length
or height creates a local actual override. An inherited wall edit materialises its
resolved sections on the existing child identity and detaches the child only; the
parent and original associations are not edited. Footprint geometry remains available
through its existing Project Setup editor. Extensions need no preceding-level costing
or original-footprint containment. New beams still require real registered endpoint
columns; do not invent a support or measurement relationship.

Constituent Edit retrieves existing groups/segments and permits new column groups,
beam connections, external/internal walls, opening/deduction sections, foundation
runs and footing/column groups. Source units and stable IDs remain intact. Foundation
Depth changes use the established shared-point resolver, including all connected
foundation/footing observations. Independent footing depths detach only their changed
shared-depth link. Column count revisions preserve independent footing counts, append
sequential references, and retain/revalidate beam associations; a reduction with live
references requires reassignment rather than orphaning them. Missing dimensions remain
missing and are requested explicitly; Save does not require engineering completeness.

Existing elements have New / Existing retained / Altered / Removed status. Absent
legacy status retains prior behaviour. Retained/removed elements stay in source records
and histories but are excluded from new-work constituent quantities. Remove is reversible
through the status control; it does not erase referenced building records. Retained
openings remain applicable deductions from chargeable walls. Altered scope, contact
faces, junctions and structural overlaps require reviewed deductions. Do not invent
net scope or apportion a combined engineer bar schedule across retained/new elements;
flag mixed schedules for an engineer-specified net quantity. Allowances remain provisional.

Saving shared measurements requires explicit confirmation and replaces the selected
working allocation atomically. Project Setup measurement/height saves refresh existing
saved constituent allocations through the same evaluator in the source transaction.
Preserve explicit quantity/rate/engineering overrides, additional DC records and issued
reports. Keep snapshots in existing basic_cost_history. Retain a previously saved amount
when an unresolved source makes recalculation incomplete; flag the reconciliation.
Do not redistribute legacy unallocated balances when a priced constituent is revised
or removed. Unallocated whole-level legacy charges remain preserved for association
review rather than guessed into constituents. Preceding-level preliminary quantity
reuse is explicit/optional and never requires preceding costing to be completed.

Verification for this change is source/diff, Python/Jinja syntax and Pyflakes inspection only.
Pyflakes reports the pre-existing superstructure loop-variable shadow warning; no
undefined names were reported after review.
Node is unavailable for JavaScript syntax/browser verification. No application startup,
automated tests, migrations, production writes or resets were performed. Live integrated
capture, inheritance/detachment, status changes, shared confirmation, source-save
recalculation, cumulative totals and Output remain unverified. Reassigning live beam
supports and allocating mixed engineer schedules remain explicit relationship checks.
All unrelated HOLDs remain unchanged.


### Unified structural measurement and costing schedules (16 December 2026)

**The user defines the structure. AIT counts, measures, calculates and costs it.
Capture once, retrieve everywhere. Never lock working measurements or costing.**

Use a common individual-element schedule within the existing constituent workspace.
Support strip foundations, piles, augered piles, footings, rafts, columns, beams,
ground-bearing/suspended slabs, cantilevers, retaining walls and concrete stair
flights/landings at any active Level. Project Setup structural menu entries and
legacy foundation-register Edit/Remove links open these same schedules. Retain
Footprint, Foundation Depths and Level Heights as source geometry/datums. Do not
request an element quantity upfront: Add captures one element; the schedule counts
its rows. Generate references automatically and retain permanent source identities.
Existing grouped captures are exposed as individual members without changing their
original group quantities/IDs or existing geometry cost-link targets.

The source adapter reads original foundation/layout records and explicitly classified
generic sections. Store individual overrides on the original groups/member keys,
beam pair dimensions or existing section records. New elements use standard owned
protrade_boq_geometry sections and existing inherits_id/structural_id relationships;
no extra measurement table or parallel measurement store is introduced. Independent
new geometry is not constrained to the footprint. Inheritance is optional, owned and
scoped to the same Block, uses existing identity/cycle validation, and must not copy
measurements into an already populated schedule and charge them again. Editing an
inherited child retains resolved measurements locally, preserving the parent.

Extend boq_measurement_engine using its existing rectangle, circle and right-triangle
primitives. The same structural profile calculation supplies schedule quantities,
standard geometry volumes and constituent costing. Browser previews call the existing
server evaluator read-only; they do not maintain a second browser quantity engine or
persist preview measurements. Retain the existing common Unified Price List and rate
overrides. Excavation has no invented fallback rate; retrieve an applicable owned price
or allow explicit rate capture. Known legacy strip/footing/pile allowances, ground-slab
mesh and specified bar schedules are retained. New engineering allowances remain
provisional/editable; an engineer-specified quantity takes precedence.

Beams select real column references and centre-to-centre lengths. Retrieve exact saved
lengths where available; never infer spacing between intermediate columns. Keep explicit
beam depth/slab relationship: overall including a coincident slab, depth below slab,
or a separate beam without slab overlap. Subtract slab thickness once only. Source
column heights use declared connected beam sections/level datums; missing depth bases
or independent beam levels require actual clear height rather than a guessed deduction.
Shared versus actual column height remains editable. A one-footing-per-column legacy
group can reuse its established member order for changed footing-thickness clearances;
do not infer the support allocation for shared/pile-supported groups.

Wide schedules expose Add / Edit / Remove with Save / Close and the existing simple
Description / Unit / Quantity / Rate / Total costing table. Keep allowances, formed
faces, mesh/excavation options and net deductions under each element's specifications.
Remove retains the source as removed construction and remains reversible. Keep retained
construction out of new-work costs. Confirm shared changes, replace working constituent
allocations, recalculate dependent saved allocations and preserve additional DC costs,
legacy reconciliation balances and immutable issued reports. Working Save never finalises.

Schema requirement: none; existing JSON records, geometry identities and cost snapshots
are reused. Unresolved dependencies reported before implementation: no spatial-coordinate
model exists for automatic intersection unions; actual support/contact faces, excavation
coverage and complex stair geometry require explicit measurements/relationships. Named
junction deductions are checked once across a Level, including reversed pair keys; they
are not proof of a geometric intersection. Keep gross/unverified overlaps visible and
do not invent footing deductions, end allowances, stair winders/curves or reinforcement
allocation for mixed retained/new engineering schedules. Straight stair flights use
measured waist prisms and right-triangle step prisms; zero steps represents a landing.

Verification is source/diff, Python/Jinja syntax and static lint inspection. No automated
tests, application startup, migrations, production data changes or resets were executed.
Node/browser runtime remains unavailable; live individual overrides, inheritance, preview,
shared Save, dependent totals, legacy association reconciliation and Output remain
unverified. All unrelated HOLDs remain unchanged.


### Structural schedule precision and construction classification (16 December 2026)

Display calculated quantities, rates and amounts to two decimal places. Preserve
full Decimal precision for calculation, accumulation, request payloads and saved
snapshots. Initial rendering and structural previews format decimal values on the
server; browser edit controls retain the original decimal string, show two places
when idle and restore full precision on focus. Never save rounded display text in
place of the original unedited quantity/rate. Historical issued reports are unchanged.

Structural classifications are New, Existing, Alteration and Demolition. Keep the
classification dropdown available without first opening Edit. Read legacy retained
as Existing and altered as Alteration without a migration; internal removed records
remain soft removals, not demolition instructions. Preserve original dimensions,
source IDs, structural references and all classifications' captured work scope.

New uses the full measured construction quantities. Existing retains measurements
and excludes them from new-work quantities/costs. Alteration uses only explicitly
specified concrete, steel, formwork, mesh and excavation work quantities. Demolition
uses only specified demolition/removal quantities, with their own applicable Unified
Price List rates; never substitute concrete/steel rates or infer removal volume from
demolition volume. Missing scope/rates remain visibly pending. Blank unrelated scope
is excluded once some work is specified; an entirely unspecified scope is not a
full-element estimate. Do not apply full source engineering schedules, preceding-level
quantity fallbacks or old lump construction quantity overrides to changed classifications.
Keep individual rate overrides and archive previous costing in the existing history.
Retain original full-construction override values as inactive metadata while a scoped
classification applies; they are not charged or replaced with rounded display values.

Scoped construction must not regain old full-construction charges through incomplete-
estimate minimums or common-rate recalculation. Credit identifiable legacy charges
using established constituent associations; preserve unallocated legacy balances for
review instead of guessing their ownership. Shared classification/work-scope Save and
constituent replacement remain atomic. Preview uses the same allocation/legacy-balance
math as Save and displays constituent, Level, Block and Project totals immediately;
Save updates the existing working allocations and dependent totals without duplicating
additional DC costs or rewriting issued reports.

No schema change, migrations, automated tests, application startup, production resets
or direct production database writes were performed. Verification is source/diff,
Python/Jinja syntax and static lint inspection. Live dropdown/Save persistence, preview
rollups, restored scope drafts and Output remain unverified because the browser/Node
runtime is unavailable. All unrelated HOLDs remain unchanged.


### Automatic structural formwork (16 December 2026)

Use the existing structural profile calculator, one element at a time, then aggregate
one formwork quantity/cost per constituent. Retrieve the common Unified Price List
formwork rate; preserve individual rate/quantity overrides. Keep full Decimal precision
internally and the established two-decimal display. Shared measurement changes reuse
the existing dependent recalculation/replacement path; do not append duplicate charges.

Automatic rectangular column formwork is 2 x (L + W) x H; retain the existing shape
perimeter calculation for circular/right-triangle sections. Beam formwork is
L x (W + 2 x depth below slab). Resolve the saved beam depth basis once and reuse
that exposed depth in formwork: never subtract slab thickness again. Cantilever beam
formwork adds exposed end area W x exposed depth, with an editable exposed-end count
(default one, explicitly provisional). A cantilever schedule's existing thickness is
its exposed section depth; a cantilever method selected on the Beam schedule uses
that schedule's already resolved depth basis.

Suspended slabs default to soffit area plus edge length x slab thickness. Retrieve
edge length from the saved local footprint (including its closing segment), the explicit
owned same-Block layout source or the element's actual shape dimensions. Do not infer
a perimeter from area. Gross perimeter exposure is provisional until junction/contact
deductions are verified. An explicit exposed-edge length, including zero, takes priority.
For an independent area with no verified outline, include the known soffit only and
flag the unresolved edge quantity. Preserve an existing outline association on a
formwork-only Save; changing the slab area clears that association. Derived perimeter
values are read from their source, not stored as a second measurement register.

Footings default to perimeter x thickness provisionally where shuttering is required.
Strip foundations default to L x thickness x shuttered-side count (provisional default
two); use zero sides or No formwork when cast against ground. Preserve explicit saved
methods and manual quantities. No formwork suppresses element-level area overrides and
junction deductions while retaining their saved values. Area overrides apply before
formwork deductions, once only. Keep original dimensions, quantities and permanent IDs.
Existing retained structures remain excluded; Alteration/Demolition retain their explicit
work-scope rules rather than receiving full new-work formwork. Display per-element
formwork in the calculation breakdown, with unresolved faces/junctions marked provisional.

No schema change, migrations, automated tests, application startup, production resets
or database writes were executed by the agent. Verification is source/diff, Python/Jinja
syntax and static lint review. Browser/Node access remains unavailable; live formwork
Save, linked-perimeter reuse, source-change recalculation, totals and Output remain
unverified. All unrelated HOLDs remain unchanged.


### Level register and opening schedules (16 December 2026)

Capture openings once. Retrieve them for window and door costing and automatically
deduct them from the associated walls.

Levels 1 onwards show Columns, Beams, External walls, Internal walls, Suspended slab,
Windows, Doors and Concrete stair flights / landings. Keep substructure at Level 0;
specialised schedules remain addressable and existing allocations remain included in
totals. Preserve the existing + Item catalogue/DC workflow and every saved record.

Window/door schedules extend the existing owned geometry sections, with permanent
section IDs, generated references, a same-Block/Level wall key, individual width/height,
specification and supply/install rate. No new table or parallel quantity engine.
Retrieve unambiguously matching shop Unified Price List per-item specifications/rates;
leave missing or ambiguous rates for explicit capture. Never infer an opening type or
wall link from unclassified deductions. Reuse typed opening sections and uniquely
resolvable legacy wall references; report unresolved, grouped or inherited associations.
Grouped legacy openings are preserved rather than silently split into invented records.

Opening classification supports New and Existing; soft removal retains measurement
history. Existing openings exclude supply/install costing but still deduct physical
width x height x associated wall thickness. Removed schedule entries no longer deduct.
Wall adapters exclude typed opening sections from generic deductions and apply each
owned opening ID once. Perimeter wall keys remain stable when measurements are saved.
Validate deductions against the associated wall, not another wall's volume. Unclassified
legacy deductions remain in their original calculation and must be reconciled before
adding a potentially identical opening. No guessed thickness or spatial overlap.

Opening changes reuse server-side previews and the existing confirmed shared-measurement
Save, revision guard, constituent replacement, dependent recalculation and cumulative
rollups. Preserve individual source measurements, rate overrides and issued reports.
Preview rollups include affected saved wall allocations. Decimal calculations retain
full precision; opening dimensions/rates and calculated totals display two decimals.
Legacy direct Windows/Doors component costs reconcile through the existing Basic Cost
credit path, rather than accumulating another full charge. Unclassified legacy costs
or deductions require association review; do not delete or invent their relationships.

No schema change, migrations, automated tests, app startup, production writes or resets.
Verification is static Python/Jinja syntax, lint and diff review. Node/browser runtime
is unavailable: live Add/Edit/Remove, Save, wall recalculation, total reconciliation and
Output remain unverified. All unrelated HOLDs remain unchanged.

Inherited opening geometry resolves through the existing geometry evaluator. Editing
materialises only the owned child sections and preserves parent records and source
metadata. Missing legacy opening references receive stable sequential schedule
references; unverified wall links still require explicit same-level selection.


### Individual net-area wall schedules (16 December 2026)

The professional supplies the measurements. The user captures them. AIT calculates
and costs them. Never deduct twice from a supplied net measurement.

External and Internal walls use Reference | Net Area | Thickness | Construction |
Edit | Remove in the existing wide constituent workspace. New/perimeter placeholder
rows default to Direct Net Area. Existing saved wall sections without an explicit
area basis remain Calculated Area: never relabel previously captured gross areas as
net. Keep lengths, heights, section IDs, counts, perimeter/height relationships and
historical records when switching basis. Calculated Area remains available under
individual Edit; detailed deductions and working controls belong in Calculation
Breakdown. Preserve Edit | Save | Close and the common brickwork rate/override path.

Explicit supplied net area is the total area of that schedule row, including any
legacy group represented by the row; do not multiply it by group count again. The
existing section quantity engine calculates net area x thickness / 1000 for cubic
metres. Zero area is valid; missing area/thickness remains identified. Existing or
retained/removed walls are excluded from new-construction costing. The standard
confirmed source Save updates owned geometry sections and replaces/recalculates
working constituent/level/block/project costs; issued reports remain unchanged.

Store the explicit wall area basis and supplied net area as metadata on existing
geometry sections. No table/schema change or separate measurement register. Linked
windows/doors retain their measurements and supply/install costing but do not deduct
from direct net-area walls. Unassociated legacy structural/opening deductions are
retained, flagged and not reapplied to supplied net areas. In mixed schedules they
require an explicit calculated-wall association; never allocate them by assumption.
Calculated-only legacy schedules retain their existing deduction treatment.

Saved/JSON costing amounts can be decimal strings. Restore Decimal at the Basic Cost
aggregation/reconciliation boundaries before addition; retain full precision and
two-decimal display. The reported Decimal + str production exception has no supplied
stack trace; the arithmetic boundary is corrected but its precise live origin and
resolution are not verified by a production run. Do not claim a reproduced live fix.

No migrations, automated tests, application startup, production writes or resets.
Verification is Python/Jinja syntax, static lint and diff review; Node/browser runtime
is unavailable. Live wall Add/Edit/Remove, net/calculated switching, Save, deduction
reconciliation, cumulative totals and Output remain outstanding. All unrelated HOLDs
remain unchanged.


### Supplied net wall area only (16 December 2026)

This supersedes the optional Calculated Area interface above. Both wall schedules
expose only Reference | Net Area (m2) | Thickness (mm) | Construction | Edit | Remove,
with Add and the existing Edit | Save | Close costing actions. Happiness captures
the contractor/architect's supplied net brickwork area. Remove area-basis, calculated
area, length, height, deduction and repeated measurement controls from wall capture.
Retain the existing wide workspace and two-decimal display with full internal precision.

Only explicitly supplied net areas drive the new area x thickness / 1000 calculation.
Retrieve the common brickwork rate, retain rate overrides and recalculate immediately.
Never deduct columns, beams or openings from supplied net areas. Existing retained
walls remain excluded from new construction costing. Preserve permanent references,
source geometry, relationships, legacy calculation metadata, saved costs and issued
reports. Legacy derived/gross areas must not appear as confirmed net areas: display
the supplied area as missing until entered. Preserve legacy calculations internally
until an explicit supplied net measurement replaces their working cost. A blank
legacy net-area field must not clear previously stored geometry or calculation metadata.
Entering a net area explicitly switches the existing section to direct net costing;
no separate measurement store, schema change or duplicate cost allocation.

Keep legacy inheritance settings internally without adding another wall capture field.
The shared costing script tolerates the intentionally absent optional controls.
No migrations, automated tests, application startup, production writes or resets.
Verification is static Python/Jinja syntax, lint and diff review; live browser Save,
source preservation, totals and Output remain unverified. All unrelated HOLDs remain
unchanged.


### Wall area edit and Save (16 December 2026)

Ask only for information AIT does not already have.

Existing wall Edit focuses and exposes Net brickwork area only. Retain saved reference,
thickness and construction classification; clicking/keyboard activating their existing
values allows an explicit correction without additional capture fields. New walls keep
the existing individual schedule. Never require Done before Save: read the live inputs,
including the active field, with full precision.

Wall area, thickness and rate fields accept decimal comma or point using decimal text
inputs. Browser number-input sanitisation must not erase a comma value before capture.
Normalise the decimal separator on both client and server, preserve raw precision behind
two-decimal display, reject ambiguous mixed/grouped separators, negative/nonfinite values
and changed new-work rows missing net area or thickness. Keep unchanged legacy geometry.
Save validates the latest snapshot independently of preview completion. Pending wall
previews must not disable Save; cancel/invalidate them before posting so a stale preview
cannot overwrite Save feedback. Other structural schedule preview safeguards remain.

Known wall quantities contribute to the preliminary subtotal when another wall lacks
measurements; an unknown quantity must not null every measured wall. Continue using
the existing per-section quantity engine, common brickwork rate, confirmed shared-source
Save and replacement/dependent rollups. Do not invent missing values or deduct again
from supplied net area. The acceptance identity is 8.00 m2 x 110 mm / 1000 = 0.88 m3;
at R2500.00/m3 the charge is R2200.00. This is a verification example, not hardcoded data.
Keep missing-input/invalid-value errors meaningful; remove generic wall preview status,
reconciliation explanations and redundant measurement warnings from normal capture.

No schema change, migrations, automated tests, application startup, production writes
or resets. Static Python/Jinja syntax, lint and diff review only. Browser/Node runtime
remains unavailable; live decimal-comma entry, active-field Save, source preservation,
recalculation, cumulative totals and Output remain unverified. All unrelated HOLDs
remain unchanged.


### Shared schedule layout and routine Save (16 December 2026)

Save means Save. Users may revise working measurements and costs at any time without
unnecessary confirmation.

All constituent capture schedules use the available workspace width, with minimum
usable input/select widths, room for specifications and a horizontal overflow fallback
only when the viewport genuinely cannot fit the schedule. Keep row Edit and Remove
adjacent without wrapping. Preserve the existing measurement fields and six-column
wall capture; no unrelated redesign. Remove the opening/capture Total column, retaining
individual calculations internally. Keep the costing table and its constituent total.
Do not repeat Constituent/Level/Block/Project totals beneath it; cumulative totals remain
in the BOQ Register, with existing calculation/rollup APIs unchanged.

A routine Save is the user's instruction to retain measurements and recalculate/replace
affected working costs. Do not show the blanket shared-measurement confirmation or a
confirmation merely for opening Project Setup. The existing measurement Save intent
flag is sent directly; ownership, concurrency tokens, validation, atomic replacement,
dependent recalculation, source/history preservation and issued reports remain intact.

Retain selective confirmation when removing saved elements, changing inheritance or
independence relationships, or revising a source explicitly inherited by another saved
geometry schedule. Discover those dependencies using authenticated project geometry
links, not assumptions about matching names/dimensions. Only changed dependent rows
(or applicable common controls) prompt; numeric formatting and equivalent construction
status aliases do not. New unsaved rows can be discarded without a routine Save prompt.
Existing confirmed common-rate/project-wide recalculation safeguards remain applicable.

No schema changes, migrations, automated tests, application startup, production writes
or resets. Verification is Python/Jinja syntax, static lint and diff review. Browser/Node
runtime remains unavailable: live responsive layout, routine/destructive/dependent Save,
cumulative totals and Output remain unverified. All unrelated HOLDs remain unchanged.


### Windows/Doors active Save, count and desktop width (16 December 2026)

The source-level Save failure is the opening schedule's pending/invalid-preview lock:
Save was disabled while its unbounded fetch displayed Calculating. Windows/Doors did
not share the active-edit Save path already provided to walls. An unresolved request
therefore left no way to retain current rows. Fix the dependency, not the measurements:
opening Save reads every current row (including disabled saved values and the focused
input), does not require Done or a successful preview, cancels stale preview work, and
validates/recalculates on the existing authoritative server Save path. Preview requests
have a bounded timeout, clear pending state, show a meaningful failure and leave Save
available. Preserve uncertainty/revision guards and replacement costing. The original
production request stall itself has not been observed/reproduced by the agent; do not
claim an upstream service/database cause without evidence.

Window/door dimensions and individual rates accept decimal comma or point in decimal
text inputs, normalised on client and server with full precision retained. Count
individual new items for the costing quantity; retain Existing/retained items and wall
links while excluding their construction charge. Display the aggregate per-item rate
as the mean where individual rates vary, but use the exact sum of individual costs for
the final amount, avoiding rounding through an average rate. Keep aggregate quantity
and rate read-only; rates are edited on the individual opening records. Four new items
at R1500.00 each mean quantity 4 and R6000.00; this is not hardcoded application data.

Reuse the same owned geometry sections/IDs and Basic Cost reconciliation; do not
append a second charge on repeated Save. Canonicalise an old geometry wall key only
when it resolves to the same owned wall. Preserve unresolved saved wall associations
without silently clearing them; new/reassigned links must select a valid local wall.
Never deduct openings again from supplied net brickwork areas. Existing historical
reports and measurements remain unchanged.

The actual layout restriction is in layout.html: outer_container_classes defaults
to max-w-6xl and page_wrap_classes to max-w-3xl. A wider inner card cannot override
those parents. Override those existing blocks locally in basic_cost.html; do not
change global layouts or other programs. On desktop the eight opening columns use
proportional widths and fitting inputs/selects with Edit/Remove together, no forced
minimum table/specification width and no horizontal overflow. Keep the small-screen
overflow fallback and existing capture columns, without reintroducing a Total column.

No schema change, migrations, automated tests, app startup, production writes or
resets. Verification is static Python/Jinja syntax, lint and diff review only. Browser/
Node runtime remains unavailable: live desktop layout, preview timeout, decimal-comma
entry, active Save, BOQ reconciliation and Output remain unverified. All unrelated
HOLDs remain unchanged.


### Simplified staircase arrangements (17 December 2026)

Use the existing structural schedule/geometry sections and quantity primitives. New
whole-staircase arrangements are metadata on the same permanent sections, not another
measurement store. Existing individual flight/landing records retain their identities,
dimensions, classifications, costs and histories; never infer a complete staircase or
convert legacy flights automatically. New/explicitly revised arrangements capture only
retrieved floor-to-floor height, intermediate landing count, tread depth, preferred
riser height, staircase width and waist thickness. Retrieve the selected Level Height
by owned node identity. Only capture a height override when that source is genuinely
missing; an established slab-top height remains authoritative.

Generate intermediate landing rows and flights = landing count + 1. Landing length,
width and thickness are independent required measurements, not inferred from stair
width/waist. Default landing elevations are H x index / flight count, with explicit
overrides. For the equal-rise default, choose a whole common riser count per flight
using ceil(H / flights / preferred riser), then calculate actual uniform riser height
from H / total risers. Straight flights require at least two risers. Treads = risers -
1 because the upper landing/slab supplies the last surface; run = treads x tread depth,
and sloping length = sqrt(run squared + rise squared). Flight riser counts, tread,
width, waist, run and slope may be adjusted to architectural specifications. Flag
inconsistent landing/riser/slope arrangements rather than describing them as uniform.
The 20-landing/10000-riser bounds are input/computation guards, not engineering approval.

Reuse the existing straight waist-slab and right-triangle step-volume primitives,
plus intermediate landing slabs only. Do not add starting/ending floor passages.
Formwork includes measured flight soffits and riser faces, and provisional landing
soffit/edge faces. Flight side/contact faces and landing/slab junctions need verified
specifications/deductions; do not invent them. Keep provisional reinforcement (existing
200 kg/m3 allowance) editable; engineer-specified steel and specified formwork take
precedence. Keep concrete/formwork deductions editable, applying each once.

Only Concrete, Reinforcement and Formwork show by default, using the common Unified
Price List rates and existing overrides. Retain relevant nonzero legacy mesh, excavation or demolition/removal
scope when present; hide unrelated zero/Pending materials. Keep details/engineering
controls collapsed, Add/Edit/Remove per staircase, and Save/Close. Save captures active
inputs without Done, replaces working constituent costs, recalculates dependents and
shows the existing hub's success flash. Preserve record ownership, revision guards,
historical issued reports and all existing costing reconciliation.

Stairwell deductions need an explicitly measured opening area and selected owned slab.
Never infer a void from flight lengths/widths or assume slab area is gross. The user
selects Already included in slab net area, Deduct from selected gross slab, or leaves
the association unresolved for preliminary costing. Shared void references identify
one deduction across staircases; conflicting areas require correction. Existing tagged
slab deductions are retained and not applied twice. An explicit opening perimeter adds
known inner-edge formwork; never infer it from area. Existing retained stairs can still
define a physical void. Missing/untagged legacy opening associations remain unresolved.
Changes to these separately maintained slab quantities retain selective confirmation.

No schema change, migrations, automated tests, application startup, production writes
or resets. Static Python/Jinja syntax, lint and diff review only. Browser/Node runtime
is unavailable: live generated rows, overrides, Save notification, dependent slab
deductions, totals and Output remain unverified. All unrelated HOLDs remain unchanged.


### Compact vertical staircase capture (17 December 2026)

Simplify the interface, not the calculation engine. Staircase capture is a compact
vertical stack of retrieved floor-to-floor height, intermediate landing count, tread
depth, preferred riser height, staircase width and waist thickness. Generate landing
cards with Length | Width | Thickness only. Do not show landing-height override or
flight-engineering fields in the main capture. Keep references, classifications and
Add/Edit/Remove functionality, with Save | Close and the existing successful-save flash.
There is no Continue step in the staircase workspace; do not change the unrelated
generic Add Item/DC modal or its other trade workflows.

Use regular block/card layout for staircases instead of the shared capture table's
1000px minimum width. Landing/advanced fields and calculated arrangements must wrap
vertically without a horizontal scrolling wrapper. Keep other constituent schedules
unchanged. Move landing-height overrides, flight adjustments, allowances, specified
quantities, junction deductions, stairwell/slab associations, rate controls and detailed
arrangements under closed optional Advanced settings. Keep calculation messages in
Calculation Breakdown, with only meaningful validation errors exposed when needed.

The main staircase costing table shows only Concrete, Reinforcement and Formwork.
Preserve any nonzero legacy additional material charges in the existing evaluator and
show their figures in the collapsed breakdown rather than silently dropping them.
Do not change flight/landing geometry, automatic generation, uniform-riser checks,
full-precision calculations, editable engineering allowances, source associations,
opening de-duplication, cost replacement, cumulative totals or issued reports. Keep
all metadata, including optional advanced values, in the same existing Save payload.
Starting/ending passages and already-accounted stairwell openings remain excluded
by the existing engine.

No schema changes, migrations, automated tests, application startup, production writes
or resets. Verification is static Jinja syntax and source/diff review; no calculation
engine changes. Browser/Node runtime remains unavailable: live vertical layout, generated
landing fields, advanced edits, Save notification, cumulative totals and Output remain
unverified. All unrelated HOLDs remain unchanged.


### Staircase paired layout and Save visibility (17 December 2026)

Centre the staircase workspace at approximately 75% desktop width, full width on small
screens. Pair fields in row order: floor-to-floor height / intermediate landings;
tread / preferred riser; staircase width / waist thickness. Landing dimensions remain
in one Length | Width | Thickness row. Keep the existing costing table underneath and
optional advanced settings unchanged; no new capture fields or formula changes.

The user clarified that the staircase did save and there was no error: it did not show
the result/acknowledgement clearly. Do not report a reproduced persistence/calculation
exception. The existing success notice used the generic eight-second auto-dismiss
flash; the prior six-row main form also placed results further below the capture.
Use the existing post-commit flash path with a BOQ-specific persistent success category
and exact text Saved successfully. Queue it only after commit succeeds. Other programmes'
ordinary flash timing and appearance remain unchanged; users can dismiss the BOQ notice.
The calculator, historical documents and cost replacement/rollups remain unchanged.

Harden active-edit capture by re-reading each current common/landing/flight/advanced
control before serialising the existing staircase metadata payload, rather than relying
only on input-event updates to hidden JSON. Do not require Done, clear stored optional
measurements, promote unchanged legacy flights or introduce another save mechanism.
Existing model hydration retrieves saved dimensions when reopened; preserve level-height
associations, decimal comma/point input, precision, allowances and opening de-duplication.

No migrations, automated tests, application startup, production writes or resets.
Verification is static Python/Jinja syntax, lint and diff review. JavaScript syntax
verification through Node was attempted but unavailable (Node runtime not found).
Live two-column layout, reopened dimensions, active-edit Save and persistent receipt
remain unverified by the agent; successful persistence was reported by the user.
All unrelated HOLDs remain unchanged.


### Construction Cost Analysis, independent inheritance and remaining trades (17 December 2026)

Capture once, retrieve everywhere. Ask only for information AIT does not already have.
Project Setup remains the sole authority for Block/Level identities. Upper-level
measurements and charges must not be generated by viewing a register or report.
The user explicitly selects a preceding Level and schedules before copying/costing.

Cost Analysis sits beside Project Setup and Output. Show selected Project/Block/Level
floor areas, saved Basic and Additional costs, combined costs, cost per m2, costing
stage and outstanding components. Use full Decimal precision and two-decimal display.
Sum applicable costs once and divide by combined known floor areas. Include Plinth
costs in combined Block/Project costs, but never count Level 0 as another floor area.
Individual Level rates do not invent a share of foundation costs. Missing applicable
floor areas prevent an overall rate; missing components/provisional engineering remain
explicitly incomplete, never a completed building rate. Stage describes cost coverage,
not unrecorded/uncertified physical site progress. Retain unallocated legacy charges
and identify their association issues rather than omitting costs or inventing levels.

Add Cost Analysis to existing Output/report types, Preview, PDF, email and immutable
snapshot generation. It is an internal construction-cost report, not a client quote
presentation. Reuse the current ReportLab and snapshot paths; issued historical
reports load their frozen analysis and never recalculate it. Existing issue report_type
is a varchar and snapshot_json stores report data: no schema/migration is needed.

Inheritance makes independent owned measurement copies, not a live shared parent and
not copied charge records. Restrict sources to preceding construction levels in the
same authenticated Block/Project. Copy selected columns, beams, external/internal walls,
slabs, windows, doors, stairs and trade schedules using their existing adapters. Preserve
references, specifications and individual rates; create new owned section identities.
Use destination level heights, coincident slab thickness, existing destination outlines
and selected quantity sources where applicable. Keep genuinely manual dimensions and
net areas; never scale contractor-supplied net wall areas or engineer schedules by an
unverified ratio. Review inherited specifications when geometry changes. Resolve copied
wall/opening/slab relationships by explicit references, not cross-Level database IDs.
If a measured trade source has no corresponding destination reference, copy its known
quantity as an independent supplied value, not a live pointer into the preceding floor.

Retain existing virtual Project Setup snapshots when materialising an independent
layout. Populated owned destination schedules require editing, not a second inherited
copy; do not overwrite captured records. Preserve unrelated/additional work. Recalculate
selected costs through the same calculate/evaluate/allocation engine and reuse replacement
posting, dependent refresh and history. Do not inherit absolute aggregate quantity
overrides as fresh geometry or automatically price unselected upper schedules. Users
can add/remove/edit independent destination elements, including extensions, afterward.
Unresolved construction-level/wall/slab associations must be reported without guessing.

Electrical, Plumbing and Finishes use Reference | Description | Unit | Quantity | Rate |
Construction | Edit | Remove. Store these non-geometric item schedules as metadata in
existing owned geometry sections; do not create new tables, a second quantity engine
or a second pricing store. Generate references, count/cost supplied quantities and
retrieve unambiguous item/unit rates from the shop Unified Price List. Bound prices
follow the existing source until an individual override is entered. Normalise unit
identities and decimal comma/point inputs; retain full precision. Contractor quantities
and specifications remain editable. Existing retained/removed work is not charged as
new. Unknown electrical points, pipe lengths, finishes or rates are never invented.

Quantity reuse is explicit: retrieve floor/slab net area after known stairwell openings,
supplied net external/internal wall areas (including physically retained walls where
new finishes apply), or owned matching saved trade measurements. Do not substitute
gross wall geometry for a supplied net finish area or assume two wall faces. Derive
quantities on the destination level when a valid local source exists. Missing sources
remain identifiable; pending values do not silently erase previously saved charges.

Keep Additional Cost for miscellaneous/plant/specialist/uncovered work. Prevent known
Basic/Additional duplicates in both Save directions using owned component/category,
item/unit and stable Unified Price List source identities. Require explicit reconciliation
of a matching existing charge rather than deleting or charging it again. Ambiguous
manual legacy descriptions still require review; no speculative semantic matching.
Existing TLB, labour, foundation calculations, rates, IDs and Output remain intact.

No schema changes, migrations, automated tests, application startup, production writes
or resets. Verification is Python/Jinja syntax, static lint and diff review; new/changed
adapter modules lint clean. project_boq.py retains three pre-existing unused-import/
local lint findings, outside this task. Browser/Node runtime is unavailable; live Save,
inheritance/independence, duplicate rejection, Cost Analysis arithmetic/area selection,
PDF/issued history and Output remain unverified. All unrelated HOLDs remain unchanged.


### Electrical, Plumbing and Finishes capture refinement (17 December 2026)

Use the relevant component schedule heading and Reference | Description | Unit |
Quantity | Rate | Construction | Edit | Remove. Reuse the controlled UNIT_IDS
registry, searchable Description choices and existing owned Unified Price List
+ Custom modal/save endpoint. Scope selectable prices by authenticated shop and
component category, sort alphabetically and preserve explicit saved source links.
New supplied descriptions are retained through the existing price-list saver;
individual rate overrides must not rewrite established common rates. Quantity and
rate accept decimal comma/point and retain precision; use the existing schedule
sum and Basic Cost replacement evaluator. Existing/removed work is not charged.

Do not repeat Contractor Quantity selectors. Preserve established quantity-source
links internally until the user edits the quantity, which makes it a supplied
independent quantity. Ask only for missing information. Manual service schedules
must not traverse unrelated slab, staircase and wall retrieval on every preview.
The prior retrieval loop overwrote the requested trade with internal_walls;
retain separate variable identities. Service measurements do not alter another
structural schedule: do not recalculate every saved structural constituent when
saving independent service items. That path could reject/roll back a service Save
on unrelated unresolved geometry. Preserve cross-cost duplicate checks and owned
price/schedule history. Source review establishes these failure paths, not which
one occurred in the reported production session; no runtime traceback is available.

Save captures active edits without Done. Issue Saved successfully only after the
transaction commits. Close/Back cancel pending preview timers/requests and return
directly to the selected Block/Level register. Remove structural controls and hide
Calculation Breakdown/reconciliation messages for these non-structural schedules;
retain meaningful missing-item/quantity/rate validation. Do not change the register.

No schema changes, migrations, automated tests, production writes or resets.
Python/Jinja syntax, targeted lint and diff review only; Node is unavailable.
Live Save, Close timing, category isolation, + Custom, inheritance and acceptance
arithmetic remain unverified in the application. All unrelated HOLDs remain unchanged.


### Cost Analysis filtering, current rate and BOQ contrast (17 December 2026)

Retain the permanent Block/Level breakdown table. Both selectors submit on change;
Block changes clear the preceding Level. Entire Project ignores stale Level filters
and restores every Block/Level; All Levels restores the selected Block. Validate
owned Block/Level relationships. The prior Level selector had no change handler,
so it did not refresh without Apply. Remove Apply rather than adding another filter.

Use saved costs and existing floor-area retrieval only. The old denominator added
every upper-floor area before considering whether that Level had any saved cost,
which diluted the current rate with uncosted floors. Include a Level's area only
when it has a non-zero saved working cost. Combine corresponding floor costs and
Plinth costs from the same costed Blocks; Plinth never adds floor area. Plinth-only
Blocks remain in scope totals but cannot supply a floor rate. Missing areas on
costed floors or unallocated non-zero legacy charges prevent a misleading rate.
Do not use a partial set of known slab areas as a complete Level area. Level-only
rates do not invent an allocation of Plinth costs. Display the actual numerator
and denominator separately from complete saved scope totals.

Use Preliminary Construction Cost with a neutral background. Replace lengthy
outstanding component descriptions with Incomplete / Not yet costed links to the
same Block/Level register. Preserve the complete breakdown, meaningful association
errors, saved measurements/costs, inherited relationships and historical snapshots.
Reuse the same analysis builder in new Output previews/PDFs; historical reports
retain their issued values. Costing coverage is not physical construction progress.

Load the shared BOQ-only readability stylesheet on costing, register, analysis,
measurement/report and price-list pages. Darken text, labels, values and muted
explanations while preserving white action text, existing sizes/layouts and bold
totals. Do not alter other programmes or rewrite historical issued documents.

No migrations, automated tests or production writes/resets. Verification is static
Python/Jinja syntax, targeted lint and diff review only. Live filtering, desktop
contrast and current-rate/Output verification remain outstanding. Pic 2 was not
attached in this turn; the existing permanent breakdown structure is retained.
All unrelated HOLDs remain unchanged.


### Service schedule Save, row retention and recovery (17 December 2026)

Electrical, Plumbing and Finishes retain every visible row across Done and Add.
Done changes edit state and refreshes capture; Add appends rather than rebuilding.
Save always captures the entire service schedule, including disabled/completed and
active rows. Reuse the existing quantity-times-rate calculation and replacement
posting. Existing retained/removed work remains excluded. No routine service Save
confirmation is needed. Show Successfully saved only after successful commit.

Root cause established in source: calculation_token hashed the complete rendered
service model, including the live Unified Price List. + Custom commits a description
and changes that model; the next preview/Save then rejected its own old token as
stale. Service tokens now identify the owned Project/Block/Level/component scope;
existing geometry source revisions and Basic Cost revisions still reject concurrent
measurement/cost edits. Do not weaken those checks or bind Save validity to changes
in the selectable catalogue. Cache newly captured descriptions within a multi-row
Save, so repeated use of the same new description reuses its price instead of
attempting a duplicate insertion. Category/shop isolation remains enforced.

Retain quantities, units and entered rates when a description is edited; retrieve
applicable defaults when an existing description is actually selected. Preserve
individual overrides. Save new descriptions through the existing Unified Price List.
Preserve entered data on failure in the form and a per-user/project/schedule session
draft. Restore only against the same saved revision/source set; never automatically
overwrite a newer saved schedule. Clear the draft only after confirmed Save. Keep
actual server validation errors visible through preview refresh. Database failures
return an actionable reason and log reference; retain full exceptions in server
logs, never expose connection details/SQL. Idempotent replacement and revision
guards permit service retry without duplicate charges.

Close cancels scheduled previews and returns to the selected Block/Level register.
Register/service requests skip Output-only foundation measurement/report rebuilding,
which was performed on every return despite not contributing to register costs.
The full default Output path remains unchanged. Never bypass linked quantity/cost
calculation or return stale cached totals in order to claim instant navigation.
Live Close timings remain unverified.

The read-only, identity-guarded scripts/boq_measurement_trace.py now includes
service_recovery: current service rows, section history, owned saved descriptions
and legacy Additional Cost service rows. It never restores, deletes or charges data.
The user reports Electrical entries but no Plumbing schedule in the diagnostic from
deployed e4914ed2; that commit predates this new diagnostic section. Previously
unpersisted row quantities cannot be reconstructed from descriptions/rates alone.
Do not claim Plumbing recovery until actual current/history/draft data is verified.
Confirm the updated diagnostic commit is deployed before requesting another run.

No migrations, resets, automated tests or production data changes. Python/Jinja
syntax, targeted lint and diff review only. Live Save, reopening, draft recovery,
Close timing and production Plumbing recoverability remain outstanding. All
unrelated HOLDs remain unchanged.


### Wall register, separate capture and linked Finishes (17 December 2026)

Capture once, retrieve everywhere. Separate capture from register. Ask only for
information not already available.

Internal/External Walls open a compact read-only register. Add/Edit opens one
separate capture workspace and hides the register/cost summary. Capture Reference,
Net Area, Thickness, Construction and independent Plastering/Painting face selections
(Neither / One Face / Both Faces). Keep a narrower page and numeric controls with
the established dark fonts. Save persists and returns to the refreshed wall register;
Cancel restores the original row without writing. Back from capture returns to the
wall register. Repeated edits remain allowed. Show Successfully saved after commit.
Remove routine confirmations and hide Calculation Breakdown in the normal wall view.
Preserve meaningful validation and failed-Save values; avoid a preview hiding the
actual Save error. Never require incomplete, unrelated perimeter placeholders to
be completed in order to save the selected wall.

Store plaster_faces/paint_faces as metadata on the same wall sections, defaulting
to zero for legacy walls. Preserve existing geometry, IDs, thickness, classification,
net/gross distinction and section history. Inherit these selections as independent
owned copies with the existing wall adapter. Never convert a legacy calculated/gross
area to supplied net area without the user entering the supplied measurement.
Supplied net areas receive no further column/beam/window/door deductions.

Finishes retrieves linked External/Internal wall plastering and painting quantities
from supplied net areas times the selected faces, through the existing geometry
primitive. Explicit finish selections specify finishing work independently of the
brickwork classification (new painting can apply to retained brickwork); Finishes
retains its own New/Existing classification and quantity/rate overrides. Existing
retained Finishes remain excluded. Neither is the default, so no old retained wall
receives a new finishing charge automatically.

Reuse the owned service schedule, Unified Price List and Basic Cost replacement
posting; do not introduce another measurement/pricing/cost engine or schema. Link
finish sources by wall category and finish type within the same Level, retaining
owned item records even when faces are later deselected. Deselecting all faces
produces zero quantities and removes the related working charge, without deleting
history. A zero quantity does not require an invented rate. Retrieve a rate only
from an unambiguous applicable m2 Price List match; permit missing rates to be
captured/saved through the existing shop/category saver and reused. Existing common
rates are not overwritten by individual overrides. Preserve explicit supplied
Finishes quantity overrides until the user changes them.

Wall Save refreshes affected Finishes in the same Level and transaction, including
new linked finish items where selected. Do not rebuild or change unrelated Levels.
Brickwork remains in Walls; finishing costs remain in Finishes. Detect matching
manual/Additional finish work and require reconciliation instead of adding duplicate
charges or replacing professional quantities by assumption. Ambiguous price matches
remain missing, not guessed. Preserve unmatched destination finish links during
explicit inheritance, especially where the destination footprint differs.

No schema changes, migrations, resets, automated tests or production operations.
Verification is static Python/Jinja syntax, targeted lint and diff review. Node and
live browser verification remain unavailable. Live register/capture layout, Cancel,
Save, face quantities, rate reuse and affected-total verification remain outstanding,
as requested. Historical issued reports and unrelated HOLDs remain unchanged.


### Standard constituent capture and navigation (17 December 2026)

Register → Add/Edit → Capture → Save → Updated Register.

Apply the same workflow to structural, wall, window/door, staircase, service and
legacy constituent editors. Individual workspaces must not expose Inherit schedule,
Independent or preceding-Level quantity inheritance controls. Preserve their saved
metadata internally; do not clear existing associations simply because the controls
are removed. Explicit Inherit schedules remains on the main BOQ Register.

Use the existing row editors and calculation/capture APIs inside one shared capture
container. Add/Edit hides the register, Add button and schedule count. Move the actual
controls with their permanent keys rather than cloning controls or making another
measurement engine. Staircase landing/flight state and advanced settings stay with
the original controls. Register rows are read-only; rates/working adjustments remain
available during capture. Keep the established separate wall capture implementation
and standardise its Back/Save behaviour with the other constituent workspaces.

Save includes active and completed row values, persists through the existing guarded
replacement posting and dependent recalculation, then reloads the same constituent
register with an empty capture area. Show the existing green persistent Saved
successfully message only after commit. Remove redundant Close; Back always opens
the main BOQ Register with the selected Block/Level. Do not redirect Save to the main
BOQ Register. Retain entered values and the actual validation/database error on
failure; preview success must not erase a Save error. Keep full database exceptions
in logs with a safe error reference, not SQL/connection details in the user interface.

Cancel performs no persistence write: discard a newly added row or restore the
complete pre-edit snapshot, including decimal precision, quantity/rate overrides,
construction classification and staircase state. Return controls to the register
and hide capture. Reset decimal input caches as well as displayed values. Empty/
legacy staircase payloads must restore their original representation without treating
null as a new engineered arrangement. Preserve saved legacy Independent flags when
no such control is displayed. Do not allow a second capture or cancellation midway
through persistence.

Use existing user/project/workspace-scoped browser drafts to retain failed edits;
restore only against the same Basic Cost/source revisions. Clear the draft only
when Save is confirmed. Keep revision/ownership/duplicate-cost safeguards. Routine
working edits and retained Remove revisions need no repeated Save confirmation;
retain confirmation for changes to separately maintained slab/junction relationships
or genuinely shared measurement sources. Remove is persisted through the same Save
path, with the prior row restored on failure; historical measurement records remain.

No schema changes, migrations, resets, automated tests or production operations.
Static verification: Python/Jinja parsing, targeted Python lint, diff review and
JavaScript syntax-structure parsing with modern operators normalised for the installed
legacy parser. This is not browser/runtime verification. Live Add/Edit, Save/Cancel,
Back, green receipts, failed-edit retention, source independence and affected totals
remain outstanding. All existing HOLD instructions remain unchanged.


### Compact service capture and validation investigation (17 December 2026)

Electrical, Plumbing and Finishes use the same compact two-column capture layout
as Walls. Keep the actual keyed row controls in the shared capture container so
field values, decimal precision and source identities are not lost by cloning.
Show Reference, searchable Description with + Custom, controlled Unit, Quantity,
Rate and Construction. Add starts with clean values and the next unique reference.
Hide the register, Add/count header, costing summary and Edit/Remove headings during
capture. Save returns to the updated constituent register with the green Saved
successfully receipt only after commit; Cancel restores the previous row. Failed
Saves keep entered values and the server's actual error.

Source investigation found that service validation used one generic Description/
Unit error for four different conditions (missing description, description over 255,
missing unit, unit over 20), without identifying the offending row. The existing
Unified Price List accepts descriptions up to 4000 characters. Reuse that limit,
including the service + Custom modal, and allow exact established catalogue labels
without truncating/reinterpreting them. Return reference/field-specific validation
instead of describing a populated over-length value as missing. New capture and
+ Custom use the controlled unit registry; retain stored legacy unit identities.
Map known canonical unit variants into valid dropdown choices without rewriting
legacy Price List units. Changing Unit retrieves an applicable price and does not
carry a bound rate from an incompatible unit. Individual overrides remain editable.
Normalise whitespace for new Price List descriptions and prevent same-category/unit
duplicates through the existing owned saver. Preserve alphabetical retrieval and
shop/category isolation.

This is NOT a verified root cause for the reported production Plumbing rejection.
The user supplied repeated HTTP 400 access logs for project 1 / Block 1 / Level 6,
latest 17 December 2026 11:10:48 UTC (13:10:48 SAST), but no response body, exact item
values or submitted payload. Internal Walls reportedly returned 200 and Plumbing
calculations appeared before Save. Service preview and Save both call the same
merge validator; a successful preview with an unchanged payload must not be blamed
on a guessed missing field or length. Walls apply a separate net-area patch adapter;
service Save additionally saves descriptions/rates through the Unified Price List.
Do not assert that the observed HTTP 400 incident is resolved from source review.

Focused diagnostics now record the owned scope, preview/Save phase, active row key,
submitted row references, Description/Unit presence and lengths, and exact rejecting
field/reason. Normal requests use info logging; rejected fields/reasons use warnings.
Do not log descriptions, quantities or rates. These diagnostics identify whether a
current capture or another submitted row failed and distinguish capture rejection
from Price List persistence rejection. Keep actual validation text in the response;
do not bypass validation, discard old rows, reset records or invent missing values.

Computer-use skill initialisation was attempted for read-only live access and failed
with Node runtime not found. No authenticated production payload was inspected and
no production data was changed. Production deployment/version and subsequent live
Save verification remain outstanding; do not request another diagnostic run before
confirming the updated code is deployed. The precise runtime rejection remains
unresolved until the response/targeted diagnostic evidence is available.

No schema changes, migrations, resets or automated tests. Static verification is
Python/Jinja parsing, targeted Python lint, diff review and JavaScript syntax-structure
parsing with modern operators normalised for the installed legacy parser. No live
form, Save, rate retrieval or totals verification is claimed. Preserve all saved
measurements, costing, inheritance, issued history and existing HOLD instructions.


### Service item capture and register persistence (17 December 2026)

Electrical, Plumbing and Finishes share one item-oriented adapter over the existing
service sections, price saver, Basic Cost calculator and replacement posting.
The register is saved text only: Reference | Description | Unit | Quantity | Rate |
Total | Edit | Remove. No input boxes, placeholder rows, duplicated cost summary or
normal Calculation Breakdown. Capture is a separate compact two-column workspace
with searchable Description, + Custom, controlled Unit and independent working edits.

Add creates a local draft and unique reference only. It must not append an item to
the register or persist a section. Save submits one explicit upsert operation with
one item key and its values; validate only that selected item, plus reference and
cross-cost duplicate checks. Preserve every unselected section and stored rate.
Recalculate the constituent through the same engine and replace its allocation,
updating Level/Block/Project totals. Show Saved successfully only after commit and
reload the updated register with capture cleared. Save of a custom description uses
the existing owned Unified Price List in the same transaction; the separately explicit
+ Custom Save retains its price definition for future selection.

Edit loads the selected stable key and updates the same section. Cancel discards
the local draft without saving. Back returns to the main BOQ Register with the
current Block/Level. Failure keeps all entered values and actual server validation
text. Older whole-register browser drafts are preserved separately for recovery,
but must not be imported as saved items or empty rows. Source revisions and ownership
checks still protect stale/concurrent requests. Old public whole-register payloads
must reopen the workspace; internal explicit inheritance/wall-link adapters retain
the existing bulk path.

Root cause established in the capture/persistence code: Save serialised and validated
the entire register, so an unrelated empty placeholder could reject a populated item.
Remove reused the same merger and validated Description/Unit even for a row marked
removed. The merger also required all known rows to remain present. This prevented
real per-item deletion. In Finishes, removing a generated row without retaining its
source suppression allowed wall-face enrichment to generate a replacement.

Remove now targets only the selected owned section, archives its prior item state,
and physically removes that section from the working register. It does not validate
unrelated rows, delete prices, modify another Level, or add another item. Suppress
only the removed derived finish source where no other active source item remains.
Retain deleted references in the existing metadata history so the next Add does not
reuse a deleted identity. An intentionally empty schedule has zero working cost;
it must not retain the last removed charge merely because no rows remain.

Filter genuinely empty manual placeholders from register/calculation/validation,
without deleting/resetting their underlying records. Never hide a meaningful
description, price/finish link, non-zero rate, malformed financial value or referenced
non-empty measurement as an empty placeholder. Preserve partial financial records
for explicit editing/reconciliation. Unselected valid item data stays unchanged;
this protects PB01 and its user-reported R4500.00 while other items are saved/removed.
Do not hardcode that reference or amount. Persisted item rates are retained on
unrelated item operations; choosing/editing an item's price remains explicit.

No schema changes, migrations, resets, automated tests or production operations.
Verification is source tracing, Python/Jinja syntax, targeted lint, diff review and
JavaScript syntax-structure parsing using normalised modern operators for the legacy
parser. Live single-item Save/Edit/Remove, PB01's production amount, rate reuse,
face-source suppression and cumulative totals remain unverified. Historical issued
reports, measurements, rate records, inheritance and existing HOLDs are preserved.


Service register follow-through: normal service models now expose only owned saved
items, never unsaved derived candidates. Wall Save explicitly requests/materialises
its selected derived finish links through the existing internal bulk adapter. Merely
opening a register or Add must not generate an item. Generated finish references
also respect archived/deleted references. Preview and Save use the same selected-item
validation; Remove uses key/ownership checks without requiring Description or Unit.
The legacy shared row-edit controls are no longer used by service workspaces.


### Urgent shared service calculator return correction (17 December 2026)

Confirmed source cause of the Plumbing unpacking failure at the Basic Cost review
calculate() call: boq_service_schedules.calculate returned from inside its row loop.
When no valid rows remained (including an empty or placeholder-only schedule), it
fell through and returned None. With multiple valid rows it returned prematurely
after the first row. Electrical and Finishes use the same service delegate and
therefore had the identical defect. This was introduced in the previous item-workflow
change; syntax/lint checks did not detect the incorrect control-flow indentation.

Move the existing return after the loop. Initialise total/issues/details once,
process all valid rows, then return the same three-value result for every schedule,
including a valid zero-cost result when empty. Do not add a None fallback or mask
the unpacking exception. Keep placeholder filtering, stored item rates, records,
selected-item Save/Remove, inheritance and the agreed capture/register UI unchanged.
This correction changes no measurements, rates, schemas, layouts or production data.

Verification is source tracing of the caller/delegate, manual indentation/control-flow
review, Python syntax parsing, targeted lint and diff review only. No automated tests,
application startup, migrations, resets or production operations. Live Plumbing,
Electrical and Finishes retrieval/Save and multi-item total verification remain
outstanding. All existing HOLD instructions remain unchanged.


## BOQ processing and suspended slab schedules (17 December 2026)

Use the reusable BOQ Please Wait modal for foreground saving, inheritance,
recalculation and report generation. Prevent repeat submissions and dismiss on
completion; retain actual validation errors and entered data on failure. Report
download initiation is not proof of an operating-system file save.

Individual slab schedule elements own their concrete, reinforcement and formwork
quantities. Aggregate quantity snapshots must not replace the sum after Add, Edit
or Remove; retain individual engineering allowances/deductions and rate overrides.
Deduplicate by structural identity, never equal area. Add preserves the original;
Edit revises its identity; Remove excludes only that element. Save replaces the
constituent allocation and refreshes cumulative/Cost Analysis totals through the
existing engine. Existing snapshots remain in Basic Cost history.

Code trace: the structural adapter already iterates all slab rows, but the later
evaluate_rows step accepted old aggregate quantity/dimension overrides, masking
the schedule sum. Slab rows now use schedule-owned quantities in both preview and
persistence. Production First Floor records and live browser behaviour remain
unverified. No migrations, resets or automated tests were performed; all HOLDs
remain unchanged.


## Local structural capture and costing (18 December 2026)

Capture once, calculate locally, validate and save once, retrieve everywhere.

Structural schedules calculate browser previews from the existing measured-element
formulas without calculation POST requests. Server validation, full-precision
recalculation, transaction persistence, replacement allocations and dependent totals
remain authoritative on Save. Missing dimensions remain missing; never substitute
fixed project measurements or prices. Keep engineering allowances, explicit
quantities, deductions, construction classifications and slab-opening identities.
Display two decimals only; retain unrounded inputs and server Decimal arithmetic.

Columns and beams support a positive whole schedule quantity for identical elements
using existing JSON measurements; legacy expanded members default to one each.
Beam endpoint links are optional; validate both endpoints when supplied. Overall
beam depth uses retrieved slab thickness once. Additional slab entries remain
independent of the inherited original. Advanced specifications stay collapsed.
Save returns to the updated constituent register with Saved successfully only after
commit; Back retains the selected BOQ level. Failures retain entered measurements.

The earlier production delay remains unconfirmed. This authorised workflow removes
structural preview requests rather than claiming a server-delay diagnosis. Local
syntax/lint and source review only: no automated tests, migrations, production
writes or resets. Live browser/server parity and Save verification remain pending.
All existing HOLD instructions remain unchanged.


## Individual columns and consecutive beam runs (18 December 2026)

Individually referenced columns and beams count once; do not request a Quantity
for new individual entries. Preserve prior explicitly grouped quantities internally
rather than silently changing saved measurements or costs. Retrieve column heights
from Project Setup, preserving actual per-column height overrides.

Add Beam Run selects an ordered sequence of owned level column references and
creates consecutive individual connections. Reuse known centre-to-centre lengths;
request only missing distances. Common width and overall depth apply once per run;
individual dimensions may override them. Retrieve slab thickness and resolve depth
below slab once. Reject existing/reversed connections locally and on Save. Do not
hardcode a grid, column count, dimensions or rates. Cancel discards staged segments;
Save uses existing schedule records and the existing transaction/replacement engine.

Sum completed element/material quantities even when another element is incomplete.
Label the result Partial total and retain missing-element diagnostics; do not report
a partial estimate as completed construction. Unknown engineering schedules remain
unresolved. Browser and server follow the same partial aggregation rule. Preserve
independent floor layouts, issued history, common rates and shop isolation.

Latest main verified before implementation. Syntax/lint and source checks only; no
automated tests, migrations, production writes or resets. Live beam-run Save,
reopening, partial totals and Cost Analysis verification remain outstanding.
All existing HOLD instructions remain unchanged.


## Permanent BOQ constituent workspace standard (18 December 2026)

Use one shared Add | Generate | Close menu. Back stays at the top right and
returns to the selected Block/Level BOQ register. One active workspace and one
shared Close: Close discards unsaved capture through its established cancel path,
or closes the report, restoring the menu and saved compact register.

Add/Edit capture uses the existing controls and identities. Present saved register
values as dark read-only text, not disabled boxes. Keep dimensions compact,
engineering details collapsed and individual height overrides unchanged. Default
column height comes from Project Setup without repeated shared-height controls.
Save persists, replaces affected costs and returns to the updated register with
Saved successfully. Failures retain entered values and actual validation errors.

Generate retrieves saved measurements/rates through the existing server evaluator,
persists replacement constituent costs and opens the costing report. Use source
revision comparison to flag regeneration after measurement/common-rate changes.
Capture remains local; no service or structural preview requests during entry.
Preserve inheritance, shop ownership and issued historical documents. No new
calculation engine or storage schema is introduced by workspace presentation.

Syntax/lint/source checks only; no automated tests, migrations, production data
changes or resets. Live Generate, Close, Save/reopen and cumulative report
verification remain outstanding. All existing HOLD instructions remain unchanged.


## Project Setup and Generate authority (19 December 2026)

Capture once, retrieve everywhere, calculate on Generate.

Project Setup exposes the existing per-Block/Level footprint and individual
column, beam-run, wall and slab schedules. Keep the existing ordered perimeter,
irregular-outline area and explicit level overrides; do not create a second
footprint or infer an area from bounding dimensions. Preserve all legacy source
identities and inheritance associations. Conflicting saved footprint/geometry
associations require review, never automatic consolidation or recapture.

Level Heights accepts clear headroom, projection below slab and slab thickness;
floor-to-floor height is their sum. Persist these in the existing level register
JSON. Recover existing floor-to-floor/slab measurements without guessing their
headroom/projection split. Common values respect individual overrides; column
height defaults account for the declared projection and individual saved heights.
No level identities, previous floors or engineering deductions are rewritten.

Add/Edit Save now retains measurements only and does not replace financial
allocations or recalculate dependent costs. Existing costs remain until Generate.
Generate retrieves saved inputs and common rates through the existing engine and
saves replacement costing; source revision changes flag regeneration. Capture has
no local or server costing loop. Shared Close restores the menu/register. Keep
common rates visible in the constituent workspace from the existing source.

Existing beam runs select any ordered registered column sequence, reuse known
centre distances and request only missing ones; angled and straight spans use
the measured lengths without inferred coordinates. Common sections retain span
overrides, slab thickness is retrieved, and reversed/duplicate pairs are rejected.
No Almond arrangement or dimensions are hardcoded.

Source/syntax/lint review only; no automated tests, migrations, production writes
or resets. Live footprint associations, legacy height splits, Generate/Save,
inheritance and Cost Analysis verification remain outstanding. All HOLDs remain.


## Separate Save, Retrieve and Generate (19 December 2026)

Save captures. Retrieve displays. Generate calculates.

Save persists measurement records only, uses Saving... Please wait., prevents
repeat submission and returns to the parent register with Saved successfully
after commit. On failure keep all capture values and show the actual error.
Retrieve loads the measurement adapter and retained report rows; do not invoke
the constituent costing calculator or evaluate replacement prices on GET.
Generate invokes the selected constituent calculator once, uses Calculating...
Please wait., persists replacement costing and updates aggregate totals. It does
not require an open capture row. Keep existing costs until explicit regeneration.

The shared working-revision hook marks retained allocations requires_regeneration
instead of running project-wide recalculation. Project Setup, Level Heights and
inheritance use that hook. Costing history and issued reports are not rewritten.
Show Outdated - regenerate in constituent registers and Cost Analysis. Exclude
Basic Cost records from measurement revision signatures to avoid changes to one
calculated cost invalidating another merely through its financial revision.
Legacy project-wide source signatures conservatively invalidate potentially
affected allocations; precise cross-component dependency associations require
verified data and must not be guessed.

Confirmed unnecessary work: GET called calculate(), legacy measurement saves
called project-wide refresh/recalculate_dependents(), inheritance recalculated
inside a loop and again project-wide, and constituent state loaded Output support
for unrelated report quantities. These paths are removed from Save/Retrieve.
Fixed two validation conflicts: measurement-only Save checked override keys
against an empty calculated-row set, and service Generate required an active
upsert/remove capture. Save no longer performs duplicate adapter retrieval.

Production timing is unmeasured; no claim is made that the exact live delay was
reproduced. Existing measurement adapters still validate geometry/associations,
and state aggregation of retained costs remains necessary. Live Save/Generate,
legacy source associations and output verification remain outstanding. Syntax,
lint and source review only; no automated tests, migrations, production writes
or resets. All existing HOLD instructions remain unchanged.


## Non-merging Master Structural Register (19 December 2026)

Capture once, assign applicable levels, retrieve everywhere and calculate only
on demand. The Master Register is a Block-owned index in the existing Level
Heights registry JSON, not a replacement for existing geometry or costing records.
Keep all source geometry, section, group, member, level and cost associations.
Expose Master Structural Registers through Project Setup for the existing concrete
structural schedule types. Ordinary level schedules use the same adapters/engine.

Only group resolved live inheritance using a verified parent chain with matching
structural identity and permanent section/member IDs. Equal references, dimensions,
beam labels and independent-copy source-level provenance are insufficient. Show
other occurrences separately and associate them explicitly, at most one occurrence
per master and level. Never write a common dimension over differing source values.
Existing measurements remain level values; explicit numeric overrides are stored
on the index. New elements store common dimensions once plus independent level
assignments/overrides. Master identities never replace source IDs.

Y/N masks applicability in selected constituent generation. N does not delete,
retire, change construction status or physically rewrite the source occurrence.
Keep old costs until explicit Generate. New columns retrieve destination heights;
beams retrieve destination slab thickness. Validate per-level references, endpoint
ownership and reversed connections. Conflicting or unavailable sources are errors,
never silently matched, consolidated or discarded. Existing grouped quantities and
engineering specifications remain internal; new individuals count once.

Save persists only index metadata after ownership, registered-level, revision and
duplicate checks, then marks retained costs outdated. Generate resolves only the
selected level/constituent and uses existing calculation/replacement costing.
Master-managed entries are edited through the index/level overrides; ordinary
constituent Edit/Remove must not accidentally materialise or alter master rows.
Manual associations preserve member dimensions and source status. Keep the shared
Add | Generate | Close pattern and the unified price source.

No migration, automated tests, production connection or production writes were
performed. Verification is source tracing, syntax parsing, targeted lint and diff
review. Production identity/mapping, independent-copy counterpart confirmation and
live Master Save/Generate/override verification remain outstanding. Brickwork wall
and service schedules retain their existing level-specific workflow; this index
uses the concrete structural profiles, not a second calculation engine.
All existing HOLD instructions remain unchanged.

Master Remove stages N for all levels and requires Save; it never deletes source
records. Explicit unlink removes only index membership and restores the source
occurrence as independently available. Association edits remain revision-guarded,
and an unchanged Save does not invalidate retained costs.


## Master Structural Register presentation (20 December 2026)

Right-align BOQ action buttons consistently: Add | Generate | Close, Save, row
actions and Back. On the Master Structural Register, keep Back at the top right,
use a wide responsive wrapper and compact readable dimension/level columns.
Only Constituent is a permanent dropdown; choose the target level inside Generate.
Display differing dimensions as Varies with their individual level values, never
as an inferred common measurement. Preserve dynamic Y/N columns and existing
Edit, Remove, Associate and override semantics. This convention governs layout,
not identity matching, data merging, calculations or production changes.

This page-only change was reviewed through template/JavaScript syntax and diff
checks. No automated tests, migrations, production operations or resets. Live
layout verification and production mapping remain outstanding.


## Master Register shared styling and applicable levels (20 December 2026)

Master Structural Register presentation reuses layout.html containers, the shared
BOQ readability stylesheet and the established BOQ card, border, spacing and
Tailwind utility classes. Do not add a separate page-specific style system. Keep
Back, Add | Generate | Close, Save and row actions right-aligned.

Replace separate floor columns with one Applicable Levels multi-select. Retrieve
the saved per-level booleans (falling back to explicit source membership) and offer
All Levels, None and individual/multiple selections. Register selection changes
open the existing capture workspace and require Save; Close discards staged
choices. Store the same existing Y/N map and preserve source members, status and
level overrides. Level association/override controls remain available without
repeating the applicability selector for every level. Generate remains scoped
to its separately selected target level. No automatic matching or merging.

Scope: this page and its presentation script only. Template/JavaScript syntax and
diff checks, no automated tests, migrations, resets or production data repairs.
Live interaction verification and production mapping remain pending.


## Strip foundations: declared footing intersections (20 December 2026)

Capture once, retrieve everywhere, calculate net quantities and cost once.

Strip Master Register Footings capture stores per-level declarations in the
existing Master JSON. Retrieve effective saved footing dimensions and stable
source references; manual groups create separate Footings master measurements
with the explicit grouped quantity. Keep individual groups/overrides independent.
Do not recapture or duplicate existing footings, rename source IDs or automatically
assume spatial placement, orientation, corner ownership or vertical coincidence.

Default intersection length is the declared footing dimension along the strip;
width is limited by strip/footing width; thickness is the lesser concrete
thickness. These are assumptions until explicitly confirmed. Partial intersections
and depth differences use editable declared intersection dimensions. Compute
Count x intersection length x width x thickness in mm cubed / 1e9. Only confirmed
intersections enter the existing concrete deduction input before the normal
concrete/reinforcement evaluation. Unconfirmed or changed footing-source
declarations retain gross concrete and are labelled provisional.

A unique junction reference owns a deduction once per level. Reject repeated
confirmed references across active strips, and collisions with legacy named
deductions. A matching existing deduction on the same strip is retained once only
when its volume agrees. Different references do not establish spatial disjointness:
the user confirms corner/partial-region allocation; no automatic detection is
claimed. Footing concrete remains costed separately at full volume using the
existing Footings calculator. Removing an association does not delete a footing.

Strip formwork defaults to zero for casting against excavated ground. Preserve
explicit shuttered sides, measured formwork and junction overrides. Existing
saved costs remain until explicit Save. Strip Master Generate now returns an
unsaved report; Save revalidates source revisions and updates replacement BOQ
costs; Close discards the report and returns to the register. Other constituent
workflows remain unchanged. Use only Description | Unit | Quantity | Rate | Total,
hide true zero-value rows and keep the one preliminary engineering note. Missing
measurements/rates remain visible; prevent saving an incomplete misleading report.

No schema migration is needed: associations and manual footing groups reuse
existing owned geometry JSON and existing calculation/cost allocation engines.
No automated tests, migrations, resets or production data repairs were run.
Syntax/lint/source/diff review only. Live source relationships, corner allocations,
modal Save/reopen, preview-without-persistence and BOQ Save verification remain
outstanding. All existing HOLD instructions remain unchanged.

The strip BOQ workspace and Master Register share the same unsaved strip report
renderer. Source dimension/datum and native revision signatures are retained with
confirmation; source changes clear effective confirmation in both capture and
Generate. Replacing a separately registered manual footing group with an existing
source requires explicit exclusion of that manual group first, avoiding duplicate
full-volume costing. No production mappings or geometric intersections are inferred.


## Simplified intersecting footings modal (20 December 2026)

Keep capture simple; manage calculation complexity internally.

The modal heading identifies the strip. Show only Number of footings, Length,
Width and Thickness as primary inputs. Retain optional collapsed intersection
adjustments and existing additional groups. Do not show level, source/junction
references, confirmation checkboxes or Add Group. Resolve the existing applicable
level from context; never apply a modal edit to other floors automatically.

Retrieve bound footing dimensions, or dimensions from a single unambiguous saved
source/group. Do not associate unrelated records merely because dimensions match.
Ambiguous or missing source identities remain provisional; Save must not create
duplicate physical footing measurements to repair an unresolved association.
Keep source IDs and stable junction references internally. Existing custom/verified
intersection dimensions remain unchanged unless explicitly adjusted.

Save confirms a complete preliminary estimate without a separate checkbox. The
existing default intersection dimensions and deduction validation remain in use.
Keep unresolved source/junction relationships unconfirmed and gross quantities
retained. An internally detected junction already allocated to another active
strip is flagged provisional, never deducted again or silently re-referenced.
Save | Cancel stay right-aligned; successful Save closes the modal and restores
the register with the existing success notification. Failure retains all inputs.

Only modal presentation and its preliminary-association handling changed. No
automated tests, migrations, resets or production data repairs. Syntax/lint and
diff review only; live Save/reopen and production mapping remain outstanding.


## Directly editable Master Structural Registers (20 December 2026)

The register is the capture workspace. Edit directly, save measurements and
calculate only on demand. Avoid unnecessary forms and repeated capture.

Use right-aligned Add | Save | Generate | Close. Add creates a client-side row,
not a persisted placeholder. References, dimensions and Applicable Levels are
editable in the register. Existing differences remain per-level values; use inline
level overrides rather than replacing them with an inferred common dimension.
Engineering/stair flight/landing overrides remain inline and retain their source
structure. There is no routine Edit/Associate capture workspace. The four-input
Footings modal remains the specific exception and uses saved strip measurements.
Save register changes before opening it.

Save changed rows atomically in one revision-guarded transaction and one existing
Master JSON write. Keep entered rows on error and report real reference/endpoint
conflicts inline. Save changes metadata/measurement overrides only, marks retained
costs outdated and never runs the costing engine. Do not resend unchanged footing
intersection declarations through the bulk Save or implicitly reconfirm them.
Generate stays disabled while measurements are unsaved and uses saved records
only. Report Generate/Save separation and historical Output remain unchanged.

Remove requires confirmation. Unsaved new rows are discarded locally; saved/source
rows are retired from the working index and masked N, preserving physical source
records, IDs, dimensions, associations and old costs. Close returns to the parent
workspace with Block/Level context, confirming discard only for unsaved changes.
Close within Generate/report restores its parent register.

Reference edits use level aliases on the index. Keep physical geometry/member
keys and canonical beam endpoint identities stable; virtual master columns use
their existing Master IDs for canonical identity. Resolve display aliases before
beam duplicate checks, including reversed connections. Never identify independent
elements by equal reference/dimensions. Only already verified inheritance groups
are presented together; selecting a level occupied by an independent counterpart
is a real conflict requiring clarification, not automatic association or merging.
Preserve unchanged associations for inactive historical levels.

Verification is source review, syntax/lint and diff checks only. No automated
tests, migrations, production writes, resets or data repairs. Live inline Save,
reference/beam alias interoperability, grouped records, Footings modal and
Generate verification remain pending. Production mapping remains outstanding.
All existing HOLD instructions remain unchanged.


## ProTrade Project Setup entry (20 December 2026)

The BOQ shop action on the ProTrade Dashboard is Project Setup and opens the
existing shop-scoped Project Setup form directly. Its page heading is Project
Setup. Preserve the existing form, fields, buttons, navigation functionality and
Debtor Register access. This entry change does not authorise calculations,
historical data work, migrations, production changes or redesign.


## Direct Dashboard to Master Register navigation (20 December 2026)

The ProTrade BOQ-shop Project Setup action opens the existing Master Structural
Register directly, bypassing rendered Project Setup and Measurement pages. Resolve
the authenticated shop and its existing project through the established shop
resolver, then use the requested registered block or the first registered block
in its existing order. Never hardcode shop/project/block names or IDs. If no
block exists, retain the existing Project Setup entry to establish it. Do not
create or repair records during navigation. Dashboard-origin Master Back and
Close return to that shop on the ProTrade Dashboard, including after constituent
changes. Preserve other entry contexts, intermediate pages, Debtor Register,
measurements, calculations and register functionality. Navigation only; no
automated tests, migrations, historical changes, resets or production repairs.


## Simple and fast Master Register capture (20 December 2026)

Data capture must be fast and simple. Calculations run only when explicitly
requested through Generate.

Remove repeated Level overrides disclosures and Specifications / level overrides
controls. Keep saved engineering data and differing level values intact; display
existing differences as labelled editable values in their dimension cells, never
flatten them into an assumed common measurement. Keep the four-input Footings
modal and right-aligned actions. Close hides the active register/report on this
page, preserving unsaved in-memory edits; Add reopens register capture. Back
returns to the shop on the ProTrade Dashboard.

Master loading and Save use a measurement-only hierarchy state, selected-kind
schedules and required column/footing/height/explicit-inheritance dependencies.
Resolve only selected section geometry and its verified ancestors. Reuse raw
models and floor snapshots within the request; never run project totals, costing,
report support, historical reconciliation or quantity takeoffs during retrieval.
Save validates and writes measurements only; mark existing costs outdated with
in-place metadata flags, without loading or copying costing/history payloads.
Default full BOQ/Generate calculation paths remain unchanged.

Source review found the prior Master path called the complete project-state
calculator despite include_output_support=False, repeatedly evaluated project-wide
geometry and floor concrete/formwork while assembling rows, retrieved unrelated
column sections, and copied saved cost/history JSON to flag staleness. These
were unnecessary processing paths, not production-profiled timing measurements.
Live database latency, long inheritance chains and large schedules still require
production timing and browser verification. No automated tests, migrations,
resets, production writes or historical repairs are authorised by this change.


## Master Register row editing, draft footings and Calc (20 December 2026)

Saved/source rows display read-only values with right-aligned Edit | Remove.
Edit enables that row inline; Add creates an editable unsaved row. No separate
edit form. Keep dimensions and verified associations intact on Save.

Intersecting Footings opens for edited/new strip rows without a prior register
Save. Use the current unsaved dimensions. Modal Save stages only its changed
level declarations in the row draft, closes the modal and preserves every other
unsaved row. Register Save persists all drafts in the existing atomic guarded
measurement transaction, including internal junction validation/manual footing
records. Modal Cancel changes nothing. Validation failures retain drafts.

Calc Y/N is independent of level applicability and construction status. New
elements default Y. Preserve explicit saved level exclusions and construction
classifications; mixed level flags display Varies until explicitly changed. N
retains geometry, dimensions, column connections and physical overlap sources,
but excludes that element from generated quantities and costs. Never hardcode
reference exclusions. Engineer aggregate schedules require verified allocation
when Calc excludes only some elements; do not prorate or reapply full-schedule
quantities. Old aggregate quantity overrides must not reinstate excluded work.
Save remains measurement-only and marks costs outdated. Generate uses saved Calc
flags and the existing replacement costing path. Close and Back retain their
established navigation. No automated tests, migrations, resets, production
repairs or historical document changes. Live row edit, combined footing Save,
Calc regeneration and cumulative-cost verification remain outstanding.


## Master Register selection and read-only standard (20 December 2026)

Registers open read-only. Edit enables capture. Save stores measurements.
Generate calculates.

Initial Dashboard entry has no implicit constituent or level. Show Select
Constituent and Select Level with distinct light blue/green borders. Do not load
a default constituent measurement inventory before selection. Generate also
requires an explicit destination level.

Applicable Levels sits alongside Constituent, outside the table, supporting All
Levels, None and multiple individual selections. In read-only mode it filters
visibility only; do not write row associations or dirty drafts when filtering.
Edit activates only its selected row and loads that row applicability into the
top control, labelled with its reference. In this editing context level changes
affect that row only. Add explicitly creates an editable row using the chosen
filter levels, or asks for applicable levels when none were selected. Keep
differing dimensions, masks, source IDs and independent associations intact.

Saved references, dimensions, Footings and Calc render as plain read-only values.
Only Edit enables their controls; no separate row editing form or Applicable
Levels table column. Switching the editing row preserves all existing drafts.
Register Save persists measurements only and reloads saved rows read-only.
Close ends inline editing while retaining unsaved drafts on the page; Back keeps
the Dashboard destination. Keep right-aligned Edit | Remove and main actions.
No calculations during retrieval, selection, editing or Save. No automated
tests, migrations, resets, production writes or historical repairs. Live
selection/filter isolation, row applicability Save and Generate checks pending.


## Master Register reference cleanup and preliminary Save (21 December 2026)

Use Reference as the heading and show the row identity once. Remove secondary
level/connection descriptions and Column connections controls. Keep saved
endpoint identities, per-level aliases and all relationships internally;
reference editing remains inline and source IDs are never renamed or merged.

Save accepts incomplete preliminary dimensions, unassigned rows and incomplete
beam endpoint relationships. Unassigned rows have no level costing coverage.
Do not require full costing dimensions or invent endpoints to save measurements.
Preserve real duplicate/reference/source-identity checks. Blank display aliases
reuse the automatically retrieved/generated row reference. Retain entered drafts
on every failed Save. No quantity or costing calculation during capture/Save.

The old browser branch replaced all non-JSON rejection bodies with the generic
Save failed (HTTP 400), hiding the actual validation response. Parse server
JSON or HTML error detail and display it as text. Master-scoped BadRequest
responses, including CSRF rejection before the view, return the actual
description as JSON; never bypass CSRF. Log rejected validation reasons without
the submitted measurement payload. The specific production rejection remains
unverified until its response/log reason is obtained; do not assert that it was
CSRF or missing dimensions without that evidence.

Keep read-only rows, inline Edit, styling and right-aligned actions. No automated
tests, migrations, resets, production changes or historical repairs. Syntax/lint
and source review only; live preliminary Save/error-response verification pending.


## Almond Block A one-off beam capture preparation (21 December 2026)

Prepared scripts/almond_block_a_beams_capture.py and its manual Render commands
in docs/almond_block_a_beams_capture.md. NOT EXECUTED. The user explicitly requests
preview before execution and will run it manually in the authenticated service
shell. Use only the recorded production identity and assigned DATABASE_URL.

Capture the user-declared 15 pairs on the four verified storeys, Calc Y, 60
occurrences. Reuse the existing measurement-only inventory/column aliases and
Master JSON; keep source IDs and independent level differences. Do not merge
independent same-label elements. Missing dimensions remain blank, and unresolved
column registration is visible in the preview. Mask superseded applicability
instead of deleting source records. Exclude requested pairs from Plinth/Roof.

The read-only preview file contains the affected register preimage and a source/
measurement fingerprint. Execution requires that reviewed ready plan, re-verifies
identity, locks the project and performs one revision-guarded registry update
with pre-commit preservation checks. Print verification and missing measurements
after commit. Receipts make unchanged repeats non-writing. Refuse stale plans,
ambiguous duplicate sources, identity or level-association mismatches. No
calculations, costs, Generate, migrations, tests or production execution were
performed during preparation. Production preview and capture remain pending.


### Beam capture level selection correction (21 December 2026)

The user reports five registered storeys, with the fifth intended as Roof. Remove
the one-off script's rigid four-storey/no-basement gate. Resolve Ground, First,
Second and Third Floor individually by authoritative registered names/aliases
and actual node IDs, checking unique ownership, Project Setup node association,
active status and non-Plinth/non-Roof identity. Do not select targets merely
because their level numbers are 1-4. Exclude Fourth Floor/Roof and Plinth.
Preview reports all registered IDs, original node names, registered names and
numbers plus configured counts, without altering configuration. Unknown or
ambiguous target associations remain blockers. Use a fresh v2 preview file; old
plans fail the script-source fingerprint guard. Capture has not been executed;
production level associations still require the user's read-only preview.


### Explicit Almond beam supersession plan (21 December 2026)

The user explicitly supersedes the old beam arrangement. Script v3 creates exactly
15 authoritative active Master references, each applicable to the four individually
verified floors with Calc Y (60 occurrences). Retire/mask every superseded beam
occurrence without deleting source records or merging independent source IDs.
Preserve old Master dimensions, member keys and connections; keep preimages and
source occurrences in the protected preview backup file. Preserve non-beam Master
items byte-for-byte in JSON comparisons and all other geometry/cost records.

Reuse each field only from verified endpoints on that floor when all supplied
values agree. Leave missing/conflicting fields blank and list provenance/warnings.
Unverified same-label beam dimensions are not guessed. Superseded beam association
duplicates are resolved by deactivation, not by arbitrary selection/merging.
Unresolved column identity or level configuration still blocks the plan. Preview
requires 15 unique active Master references, 60 occurrences and no duplicate active
beams, with zero active beams on excluded levels. Existing inactive IDs remain
stored and do not count as active references. Inactive source masks must skip
missing-member validation; active invalid source associations still fail.

Do not execute any existing rejected preview. Use a new v3 read-only preview after
deployment. Old plans fail source/version guards. No capture, calculation, costing,
migration, automated test or production repair was executed during preparation.
Production preview and its actual associations still require user verification.


## One Master input per dimension (21 December 2026)

One input per dimension. Capture once, retrieve everywhere.

Remove per-floor dimension labels and repeated per-level input boxes from all
Master schedules. Read-only cells show the shared saved value or Varies. Edit
shows one control per dimension, based on the row's selected Applicable Levels.
Differing saved values show an empty Varies placeholder; merely opening Edit,
changing level selection or saving another field must never flatten differences.

Track explicitly edited dimensions separately from saved measurements. Build
per-level measurement overrides only on Save for the final Applicable Levels
selection. Unchanged fields and unselected levels keep all saved dimensions,
source IDs, connections and Calc settings. New unassigned preliminary elements
may retain shared drafts without costing coverage; existing source rows require
a selected destination for dimensional edits. Structured stair flight overrides
remain saved internally, changed only when that dimension is explicitly entered.
Footing capture reads the same current dimensional draft without saving early.
Save failures keep drafts. Save stays measurement-only and Generate separate.
No migrations, resets, production writes or automated tests. Syntax review only;
live edit/level selection, varied dimensions and Save checks remain outstanding.


## Persistent Master Level Selection (21 December 2026)

The selected level remains unchanged until the user deliberately changes it.

Keep Level Selection independent of the row's Applicable Levels. Edit must never
replace the selected floor(s) with the row's applicability. Use a separate
Applicable Levels control for deliberate row applicability edits, shown only
while that row is being edited. Level Selection controls displayed dimension/Calc
values and edit destinations, not applicability. Persist explicit selection after
Save and constituent navigation without writing it into measurement records.

Dimension drafts retain their destination level IDs when entered, so switching
levels or rows does not redirect prior edits. Calc Y/N updates only selected
levels. N on an already excluded Fourth Floor stores the Calc flag without
enabling applicability, adding dimensions or creating a beam occurrence. Show
excluded rows in the selected-level context so their exclusion remains editable.
Preserve all other floor dimensions, flags, applicability and source associations.
Save is measurement-only; no automatic calculations or costs. No migrations,
resets, production data changes or automated tests. Syntax checks only; live
selection persistence and Fourth Floor exclusion verification remain pending.


## Simplified Master capture selectors (21 December 2026)

The user selects where to work, enters measurements and saves. The system
manages associations internally.

Retain only Constituent and Level Selection in the capture header; remove the
separate Applicable Levels selector. Select Constituent, select Level(s), Edit,
enter dimensions, Save. Edit/Add require an explicit level selection and never
replace or reset it. Save retains that context. One dimension input remains,
with Varies for differing untouched values. Only explicitly edited dimensions
and Calc flags are saved to their recorded selected destination levels.

Preserve existing row applicability, source memberships, connections and other
floors internally. Add assigns a new row to the explicitly selected levels;
editing an excluded row does not silently enable it or create an occurrence.
Do not derive applicability changes from filtering or opening Edit. Keep all
saved costs unchanged and Generate separate from measurement Save. This
supersedes the earlier temporary row Applicable Levels capture control.
No migrations, resets, production changes or automated tests. Syntax checks
only; live capture/selection preservation remains outstanding.


## Master inline Costing and consolidated BOQ (21 December 2026)

Capture and cost within the Master Structural Register. Consolidate in the BOQ Register. Produce documents through Output.

This supersedes the earlier Master Generate workflow. Main actions are Add | Save | Costing | Close. Costing explicitly calculates saved measurements for one selected constituent and level through the existing adapters/common rates, in an inline workspace with Edit | Save | Close. Edit changes costing rates; measurement capture stays in the register. Close restores the selected capture context. Preview never posts costs; Save uses the existing locked, revision-guarded constituent replacement allocation. Missing/partial measurements block posting, preserving existing costs. Calc exclusions and construction scope remain authoritative. Omit irrelevant zero costing lines. BOQ Register is a consolidated summary of constituent, level, block and project costs, including retained additional costs. Output remains unchanged.

Source review identified the old Generate hand-off assembling placeholder GET rows for a subsequently calculated POST, and redirecting away for most constituents. The inline flow obtains revision metadata directly and explicitly calculates a preview, without scraping placeholder HTML. Master column retrieval also preserves an explicitly saved height instead of replacing it with a level default. No migrations, data resets or automated tests. Live browser, quantities and posting verification remain pending. All other HOLDs remain.


## Master saved-cost retrieval and continue workflow (21 December 2026)

Capture once, retrieve everywhere. Cost, save and continue.

Both workspace action groups sit below Back on the selection row. Keep the
constituent and level visible in costing, with their destination fixed while
that workspace is open. Successful costing Save restores the measurement
register immediately, retaining constituent/level and refreshing Saved Cost: R...
from the committed snapshot. A current saved costing opens from its retained
rows without a takeoff calculation; unchanged Save simply continues capture.
Changed measurement revisions or relevant common-rate signatures flag recosting. Explicit
Costing calculates only when no current snapshot is available; Save retains the
existing guarded replacement allocation. Older snapshots compare retained source
rates with current common rates. Rate changes between retrieval and posting
reject Save rather than posting under stale rate metadata. Output is unchanged.

Source investigation traced Master Save to the block-owned registry's
master_structural_register items, including per-level overrides and stable
source members. Retrieval inventories owned source geometry and applies those
member identities/level masks; selection chooses displayed dimensions without
rewriting associations. The confirmed Close defect was client visibility:
measurement Close called restore(), then immediately set register.hidden=true
and save.hidden=true. It made every constituent's rows disappear without any
HTTP request, deletion or change to saved records. Remove that hiding step;
Close ends inline editing while keeping the register and drafts. A second
context defect ignored initial_level_id in the client selector; restore that
explicit navigation level when selected_levels is absent. Persist deliberate
selection in the page URL and carry it through Save and constituent navigation.
No recapture, source reassociation, duplicate records or data repairs are needed
for these visibility/context corrections. The specific live First Floor slab
records have not been independently inspected; do not claim missing records or
a verified live recovery.

Python/JavaScript/template syntax and source review only. No migrations, data resets or
automated tests. Live Close/reopen, First Floor slab retrieval, rate staleness
and save/continue verification remain pending. All other HOLDs remain.


## One active Master workspace (21 December 2026)

One active workspace, one heading, one set of action buttons.

Enforce hidden workspace/action groups with a Master-scoped display:none
!important rule, so flex utilities cannot show the inactive actions. Narrow
both selectors to 14rem and keep actions right-aligned on the same desktop row
below Back. The level menu opens over the register without moving that row.
Measurement has Add | Save | Costing | Close; costing has Edit | Save | Close.
Switch the single main heading to Item Costing - Block / Level / Constituent,
restoring the measurement heading on Close or successful Save. Keep Saved Cost
and the short Update required indicator. Do not repeat costing subheadings or
long recosting narratives. Missing dimensions/rates retain a concise visible
status and existing server posting protections.

The requested actual Ground Floor / First Floor suspended-slab record trace is
BLOCKED, not completed: the authenticated Render dashboard showed the previous
commit live, but browser automation reported ambiguous terminal/address-bar
focus. Automatic approval review rejected shell submission to prevent sending
diagnostic command text to browser search. No successful production identity
query or application-record query has been observed. Do not infer the cause of
the R261,344.66 saved cost with absent measurements, or claim a data recovery.
The earlier Close/selection source fixes did not establish that live root cause.

Prepared scripts/boq_slab_retrieval_trace.py for the authenticated deployed
service shell: python scripts/boq_slab_retrieval_trace.py --project-id 1 --block-id 1
(the project/block context observed in the affected browser URL). It reads the
canonical identity table in the protocol section above, checks configured and
actual driver identity plus runtime identity in a read-only transaction before
querying owned records. It reports registered level identities, Master slab
member/mask/override associations, saved slab costs, layout dimensions, section
records and footprints. It imports no Flask application, runs no calculators,
rolls back and offers no write/repair mode. Never use local .env, historical
credentials or a role substitution. Actual production output must be reviewed
before deciding on a retrieval correction; any production repair needs approval.

Syntax/source review only; no automated tests, migrations, resets, production
data repairs, or changes to calculation/Output engines. Render connection or
manual read-only trace and live UI verification remain outstanding. All other
HOLDs remain.


## Master Save and explicit level preservation (22 December 2026)

Save must never retire records or remove level associations unless explicitly instructed by the user.

Normal Master Save submits dimension/alias/Calc patches with their recorded
edit_levels; it does not submit whole-record retirement, member or level-mask
snapshots as replacement authority. Server Save rejects retirement/reactivation
and member unlink/replacement, preserves existing applicability, merges changed
override fields and verifies untouched-level maps before persistence. Existing
retired items need a separate reviewed recovery; filtering never reactivates
them. Remove confirms the selected named levels and sends an explicit
exclude_levels operation; it masks only those occurrences, retains every source
member and dimension, and leaves the master and other levels intact. Validation
checks beam identities without normalising other saved connection records.
Reference aliases retrieve in their selected-level context. Footing draft capture
continues to use the full in-memory item; only the register Save serialises patches.

Source review found a destructive global Remove path: the browser set retired=true
and every level mask false; ordinary server Save accepted that flag and exposed
an unguarded unlink path. Per-level override dictionaries were also replaced
wholesale, discarding omitted fields. These paths are corrected across Master
constituents. The production diagnostic output has not been supplied in this
chat or located in the workspace, so the exact SL1 production sequence and
verified existing thicknesses remain unconfirmed. Do not present source findings
as a verified forensic account of production records. Automatic review also
blocked switching to the existing browser diagnostic tab; no new production
queries or repairs were performed. The diagnostic output was requested from
the user while independent Save corrections proceeded.

All constituent costing POSTs now reject incomplete/partial quantities or rates
before replacing saved costs, including non-Master legacy paths. Explicit Calc N
remains authoritative; quantities/costs are never regenerated by measurement Save.
Existing costs and Output are retained.

### SL1 recovery preparation - execution HOLD

The user-declared targets are SL1 Ground Floor 170 m2 and First Floor 414 m2.
Prepared scripts/boq_slab_recovery_preview.py; it has no repair/execution mode.
It requires the actual diagnostic file, verifies the production identity protocol
using the service-assigned DATABASE_URL, and reads a repeatable-read/read-only
snapshot without Flask startup or calculators. It writes a new private preimage
backup of the project geometry, costs and context with fsync/read-back and a
fingerprint before producing any proposal. Existing backup/preview files cannot
be overwritten. The enhanced trace includes exact Master association history
and registered level names so prior applicability and removed source members
can be reviewed.

Preview resolves both floors by authoritative registered names/node ownership,
requires one historical/current applicable SL1 identity per exact captured area,
and validates source membership without merging same-label masters. It refuses
ambiguous identities, unverified inheritance, conflicting current areas, claimed
source duplicates, stale diagnostic revisions and retirement changes that would
expose other levels. It proposes only the two verified occurrences, preserving
Calc flags, unrelated levels, relationships and all costs. It retrieves positive
existing thickness evidence from the matched capture, registered level and
current override; missing/conflicting thickness is left for manual confirmation.
There is no blanket reactivation, source deletion, recapture or recosting.

After deployment, the preview-only command is:

```bash
python scripts/boq_slab_recovery_preview.py --project-id 1 --block-id 1 --diagnostic /tmp/actual-slab-diagnostic.txt --backup /tmp/sl1-preimage-20261222.json --preview /tmp/sl1-preview-20261222.json
```

Use new filenames if those paths already exist. This command has NOT been run.
A concrete backed-up production preview still requires the diagnostic evidence
and verified read-only execution. Production recovery execution remains on HOLD
pending preview approval. No migrations, resets, automatic recosting or automated
tests; source and syntax checks only. Live Save/isolation/Calc/cost preservation
verification remains pending. All other HOLDs remain.


## SL1 supplied diagnostic evidence (22 December 2026)

The user has now supplied a diagnostic excerpt, superseding the earlier missing-
evidence status. It begins mid-registry and omits the production identity header,
project/owner context, owning registry revision and registered-level thicknesses.
Treat it as user-supplied production evidence, not independent identity verification.

Confirmed retrieval cause: suspended-slab Master
88bd0353-dbd5-45e7-9107-079c8f0d665c / SL1 still contains area_m2=170 on level
6 (GF) and area_m2=414 on level 9 (First Floor), but retired=true and every
level mask is false. The captured areas are retained, while retirement/masks
suppress their retrieval. This state matches the former global Remove/Save
retirement path; the excerpt does not identify the initiating UI event/user.
The Master has members={} now; this alone does not prove that source members
were deleted. Do not invent or recreate member associations.

The supplied First Floor saved-cost record 22, revision 32, retains
amount_exact=261344.6600. Ground Floor saved-cost record 8, revision 55, has
amount_exact=0 and null calculated/source quantities, despite old inherited
quantity fields. That is evidence of an incomplete zero-cost snapshot; it is
not evidence of a recoverable earlier exact charge. Preserve both saved costs
and history as supplied, with no automatic recosting or financial repair.
Neither local floor capture nor SL1 in this excerpt provides those floors'
slab thickness. Other floors' 170 mm, LGF values, historical cost quantities
and legacy 170.33 m2 areas cannot supply missing SL1 dimensions by inference.

The recovery preview now accepts a complete diagnostic or the actual partial
excerpt. For an observed retired Master, a proposal may target that exact ID
when its supplied capture/association fields still exactly match the verified
live owned preimage and the two declared areas. This handles preserved disabled
capture without requiring an omitted historical applicable snapshot. It does
not select arbitrary retired same-label rows. The excerpt's source/cost node IDs
and revisions must also match the live snapshot, with owning registry identity,
registered floor names and fresh full backup independently obtained read-only.
Any mismatch remains a blocker. Existing history and unrelated fields are copied
unchanged. There remains no repair/execution mode.

The evidence-based outline changes only retired to false and levels.6 / levels.9
to true on this one SL1 ID; preserve all area overrides, members={}, calc_levels
(including level 6 true and the absent explicit level 9 key), other level flags,
all other retired slabs and all costs. Registered-level thickness evidence must
be retrieved in the verified live preview; missing/conflicting values require
manual confirmation. Recovery execution remains on HOLD pending backed-up live
preview approval.

An exact read-back-verified copy of the supplied text and an offline JSON/Markdown
outline were created under output/sl1_recovery_evidence_20261222 for review;
these private evidence files are not committed. This is a backup of supplied
evidence, NOT a current production preimage backup. The live preview tool was
not executed and no production identity/query/write was performed in this turn.
Only source/syntax review and processing of the actual user-supplied diagnostic
were performed; no automated tests, migrations, resets or recosting. All HOLDs
remain.


## Master Save acknowledgement and independent Calc retrieval (22 December 2026)

Prioritise fixing Save before any production recovery. Recovery execution remains
on HOLD; this change performs no recovery or production data repair.

Source trace: the browser records a Calc change as a Boolean in calc_levels for
each explicitly selected level, includes those destinations in edit_levels, and
serialises only calcDirty keys. Server staging validates Boolean values and
merges those flags independently of applicability. The register previously
rendered Calc as false whenever levels[level] was false, before consulting the
explicit saved calc_levels value. This made a persisted N-to-Y edit appear lost
after retrieval. Explicit saved Calc now takes precedence in register display.
An excluded occurrence is labelled separately; setting Calc Y does not enable
that level, reactivate a retired record or restore recovery-held associations.
No live request or production transaction was executed to reproduce this issue;
these findings are from the shared browser/server Save and retrieval paths.

Reference aliases now have their own per-level dirty set and editing an existing
reference no longer mutates its shared master label in memory. Alias patches
include only destinations where Reference was actually entered. Area, Thickness
and other dimension drafts retain their entry-time level IDs and are materialised
into selected-level override patches. Stair structures are submitted only for
levels with dimensional drafts, rather than being silently normalised during
Calc/reference-only edits. Explicit blank column-height overrides are persisted
as entered instead of being silently discarded. Preserve all other level maps,
members, source records, relationships and saved cost values.

After the guarded registry UPDATE, Save reads back the complete owned registry
from PostgreSQL and compares it with the staged measurement index inside the
transaction. Any discrepancy rejects/rolls back the request. Only after that
read-back and successful commit may the server flash Saved successfully and
return saved=true, persisted=true with the registry revision. The browser requires
both acknowledgements before accepting Save and reloading the retained selected
constituent/level. An unchanged submission reads back existing stored values and
reports No changes to save, rather than falsely claiming a new write. Empty
submissions are rejected. SQLAlchemy/database failures return an unconfirmed-save
error with drafts retained, without logging submitted measurements or claiming
rollback proves an uncertain commit did not occur. Measurement Save still only
marks cost metadata outdated and never recalculates or replaces financial values.

Shared across all Master constituent registers. Source and Python/JavaScript/
template syntax review only; no automated tests, migrations, resets, automatic
recosting or production recovery. Live N-to-Y/reopen, field persistence, excluded-
level independence and failure-path verification remain pending. All HOLDs remain.


## System-managed Master construction destinations (22 December 2026)

The system manages the construction hierarchy. The user captures measurements and costs items.

This supersedes multi-level capture selection and the temporary selected-level
Remove/exclusion action. Use one Level Selection dropdown. Strip foundations,
Column footings, Foundation columns, Foundation brickwork and Ground-bearing
slab offer only the unique active registered construction level 0 (Plinth),
automatically selected. Ground-bearing slab has no alternative floor, All/None
controls or exclusion prompts. Columns, Beams, external/internal Walls, retaining
walls and Suspended slab offer active registered superstructure levels (>0).
Other specialised constituent policies remain unchanged. Never identify Plinth
or a storey from a hardcoded database ID, display-name guess or list position.
A missing/ambiguous registered Plinth or unresolved hierarchy requires Project
Setup confirmation; selection must not create or repair hierarchy records.

Level Selection is retrieval only: navigate to the chosen owned registered
level and load its source inventory without any costing/takeoff calculation.
Show its measurement rows rather than every block row with fallback values.
Do not change a row's membership, masks, Calc, retirement or dimensions on
selection. Save dirty measurements before switching levels; never redirect
existing drafts into a different selected destination. Keep the selected
constituent/level after successful Save and costing Save/Close. The backend
independently enforces the constituent hierarchy and the exact selected level
against edit_levels; stale or forged capture destinations are rejected.

Measurement Save persists explicit field/alias/Calc patches only, retains the
existing read-back/commit acknowledgement, and marks retained costs outdated
without recalculating or replacing amounts. Calc Y/N includes/excludes quantities
from costing only and never enables/disables an association. Saved-record Remove
and all exclusion prompts are removed; Cancel can discard a genuinely unsaved
new draft only. Server Save rejects exclusion, retirement and unlink requests,
preserving all historical associations and other-level data. Initial registration
of an already saved source binds only the destination actually edited, rather
than copying every member of an inherited cross-level display group. Validation
runs on that destination; unrelated floors must not block a legitimate Save or
be normalised as a side effect. Costing Save accepts cost edits only and rejects
measurement_capture / measurements_only payloads in the Master costing workspace.
Its existing revision/rate/completeness/duplicate protections remain in force.

Source review found the picker offered all block levels, filtering only hid
retired rows, capture validation processed unrelated levels, and initial source
registration could submit an entire multi-level source group after one-level
edits. Selecting a level also failed to refresh Add's disabled state. These
shared paths are corrected. Existing saved dimensions, member IDs, relationships,
retired records, level masks and cost snapshots are not reassigned, activated,
removed, reset or financially repaired by this change.

Foundation brickwork and external/internal walls were not exposed by the old
concrete-only Master profile list. Master capture now reads their existing owned
foundation sides/geometry sections through a measurement-only masonry adapter.
Foundation brickwork height resolves the existing mean endpoint height to slab
underside in saved units; it does not invent missing depths. Existing wall
section/area quantity primitives and common brickwork rates provide costing,
with Master field/Calc overlays. Unmeasured perimeter placeholders are never
promoted into Master source identities or added as duplicate work alongside
explicit Master walls. No alternative financial engine/storage schema is added.
Incomplete or partial masonry costing remains blocked from replacing saved costs.
Output and issued documents remain unchanged.

Source and Python/JavaScript/template syntax review only; no automated testing,
migrations, resets, automatic recosting, production data writes or recovery. Live
Plinth auto-selection, per-constituent level choices, Save/reopen, masonry costing
and other-level preservation still require verification. Historical association
corrections and production recovery remain on HOLD pending a verified backed-up
preview and approval. All other HOLDs remain.


## Common prices and individual costing allowances (22 December 2026)

Common material prices, individual constituent allowances.

Master Item Costing retains its Description | Unit | Quantity | Rate | Total
layout and Edit | Save | Close controls. Edit exposes the provisional reinforcement
allowance beside its description in kg/m3. Quantity, amount and total update from
the selected constituent's Calc-included net concrete volume. Costing Save stores
the allowance in that existing level/constituent's Basic Cost overrides only;
it never changes source dimensions, per-element allowances, another constituent
or another level. Engineer-specified source quantities and saved quantity overrides
are protected. Mixed saved allowances show Varies until deliberately replaced;
an unchanged allowance never replaces the original measured steel total.
Reinforcement allowances remain provisional estimates subject to engineering
specifications. Incomplete/partial measurement guards remain in force.

Reuse boq_common_rates.resolve, the existing owned basic_rates association and
common-rate endpoint. Existing Unified Price List source selection and fallback
prices remain unchanged until deliberately edited. New confirmed prices are
stored in basic_rates.prices alongside its sources, scoped to the project;
never rewrite shared shop UPL rows to achieve a project-only edit. There is one
confirmed project rate for each material, including concrete, steel, formwork,
brickwork and mesh. Additional established common material categories remain.
Changing a Rate in inline Edit explicitly confirms the project-wide effect
before sending the authenticated/CSRF-protected rate request. Reject stale
expected prices and require confirmed=true on the server. Cancel preserves the
previous rate. No additional menu or workspace is introduced.

The common-rate endpoint no longer recalculates saved costs. It changes the
confirmed common prices and marks affected saved constituents Update required,
retaining rows, quantities, amounts, allowances, timestamps and histories.
An explicit item costing preview/Save uses the confirmed price; old item rate
overrides do not supersede a deliberately changed common price. Unchanged legacy
prices and overrides remain retrievable. Common price registry revisions are
excluded from measurement revision comparison; affected materials have their
own rate-version checks. Common-rate changes do not modify another project,
additional costs, measurements or issued Output documents. Costing edits preserve
other saved override fields unless deliberately changed through their own flow.

Source review found the old common-rate endpoint rewrote shop UPL prices and
recalculated saved amounts, while inline Edit only submitted local rate overrides
and did not expose reinforcement allowances. These paths now use confirmed
project prices and scoped provisional allowances. Syntax/source review only;
no automated tests, migrations, resets, production access or recovery. Live rate
confirmation/cancellation, cross-item Update required, allowance Save/reopen and
other-level preservation require verification after deployment. Production
recovery and all other HOLDs remain in force.


## Individual Item Costing rates (22 December 2026)

Standard rates are the starting point. Saved rates belong to the individual costing.

This supersedes the previous instruction to apply Item Costing rate edits across
the project. Master Item Costing has Rates | Edit | Save | Close. Rates toggles a
compact Material | Unit | Rate table in the same inline workspace, containing
only materials relevant to the selected Block, Level and Constituent. There is
no project-wide rate request or confirmation in this workflow. Existing common
rate resolution supplies starting prices for new costing only. Existing saved
row rates are retrieved and pinned into that individual costing's overrides,
including legacy snapshots whose prices were not explicit overrides. Neither a
new standard price nor an old project-price flag overrides those saved prices.
Different saved rates for the same material show Varies until deliberately edited.

Edit exposes provisional reinforcement kg/m3 and applicable net quantity
Deduct parameters alongside the existing five-column costing table. Deductions
are costing inputs only; they never change captured dimensions, source records,
Calc settings, member identities or level associations. Do not expose deductions
for excluded work, scoped alterations, engineer-specified quantities or schedule-
owned totals. Source completeness/partial quantity guards remain. Reinforcement
allowances remain provisional and subject to engineering specifications.

Rates, allowances and deductions update the draft through the existing Decimal
cost evaluator's read-only inline preview. Preserve input focus, reject stale
preview responses, disable Save while previews/invalid inputs are pending, and
ignore responses after Close. Preview rolls back and never writes costs or
measurements. Net concrete changes update dependent provisional reinforcement;
individual material rate changes update the selected costing's amounts and total.

Save validates the owned selected destination, measurements and saved-cost
revision, then stores quantities, local rates, allowances, deduction overrides
and total together in that level's existing constituent allocation. It replaces
the corresponding BOQ cost, preserves other constituents/levels/blocks and all
legacy override fields, and performs no common-price write, other-item recosting
or financial reconciliation. Standard price changes alone do not require an
individual saved costing to be repriced. Close returns to the measurement
register with the selected constituent/level retained; uncommitted costing drafts
have no persistence side effects. Existing common-price administration is not
invoked by Item Costing. Preserve existing project standard records and costs.

Source and Python/JavaScript/template syntax review only; no automated tests,
migrations, resets, production repairs or recovery. Live relevant-rate filtering,
new-versus-saved rate retrieval, parameter preview, Save/reopen and isolation
across blocks/levels/constituents remain to be verified after deployment. All
other HOLDs, including production recovery, remain in force.


## Master shared measurements and explicit costing saves (23 December 2026)

Capture once, retrieve everywhere.
Save measurements separately from costing.
Calculate while editing; persist only on Save.

Master Constituent includes Storey Heights and Foundation Depths. These are
measurement-only registers with Add | Edit | Save | Close and no Costing action.
Storey Heights retrieves the existing registered level_heights entries, their
floor-to-floor heights and slab thicknesses, and displays height to slab underside
as height minus slab thickness. Add completes measurements on an existing level;
it never creates, retires, renames or reassociates construction levels. Save
patches one existing level's dimensions/history, preserving every other field,
level, hierarchy identity and individual constituent override. Missing or
ambiguous associations require Project Setup review, not an automatic repair.

Foundation Depths retrieves the existing Plinth foundation measurement network
and canonical measurement_points, displaying depths in mm below the top of the
ground-bearing slab. New reference points use that same existing capture store;
never create a second register or a replacement for a retired capture. Duplicate
references are rejected. Save updates one canonical point and its history only;
no foundation runs, member IDs, source dimensions or level associations are
rewritten. A deliberately saved canonical point is marked authoritative for
future retrieval, with converted shared depths supplied transiently to dependent
runs. Explicit side point_depth_overrides and manual/member depth/height overrides
remain in force. Multiple conflicting historical depth observations remain blocked
pending a verified recovery preview and approval; no indiscriminate resolution.

Shared height/depth Save verifies source revisions (and registered node signatures
for heights), reads back the updated owned record before acknowledging persistence,
and commits only measurement changes. A deliberately saved shared slab thickness
is retrieved in the foundation capture's existing units where no individual slab
override applies. Existing floor-height/slab-thickness override flags remain
respected. Shared source revisions are retrieved when a constituent is next
costed; no shared Save posts, replaces, reprices, marks up or automatically
recalculates saved financial rows. Historical association corrections and
production recovery remain on HOLD.

Item Costing no longer displays Deduct controls. Edit exposes applicable direct
net quantities, including zero, while retaining individual Rates and provisional
reinforcement allowances. Direct net_quantity is distinct from original source
and calculated quantities and legacy deduction inputs. It replaces the final net
quantity once; retained deductions are never subtracted from that override again.
Concrete net changes update dependent provisional steel using its allowance.
Deliberately changing a steel allowance clears that row's direct-net override
and reactivates its volume dependency; the null reset is retained in saved
settings. Engineering-source/scoped/excluded/schedule-owned and incomplete source
guards remain; missing measurements must not be converted to valid zero costs.
Existing deductions and all other archived overrides are preserved internally.

Numeric input only changes drafts and requests rollback-only costing previews.
Preview updates existing value nodes, not the active input, preserving focus and
Edit mode. Enter in numeric/text measurement inputs cannot submit forms or Save.
The strip intersection field no longer opens its editor in response to typing a
digit or changing a number; use its explicit editor interaction. Measurement and
costing endpoints require their explicit Save intent, and only the corresponding
Save click sends that intent. Shared Save is also click-only. No input/change
handler posts persistent costs or measurements. Reject stale previews and ignore
responses after Close. Costing Save still replaces only the owned Block/Level/
Constituent allocation; individual rates and all other costs remain unchanged.

Use one Saved successfully status inside the active tile directly below action
buttons, dismissed after four seconds. Measurement reloads carry a short-lived
same-tab acknowledgement; costing and shared Save show it directly. Suppress the
old persistent global boq_saved flash in these Master views and do not append a
second confirmation to Saved Cost. Keep any necessary Update required indicator
only beside Saved Cost, not duplicated in the costing status area.

Source and Python/JavaScript/template syntax review only; no automated testing,
migrations, resets, production access, data repairs or recovery. Live shared
retrieval, override retention, direct-zero costing, allowance dependencies,
no-double-deduction, focus/Edit retention, explicit Save and timed confirmations
remain to be verified after deployment. All other HOLDs remain in force.


## Storey Add, datum and Close navigation (23 December 2026)

Close closes the active workspace. Back returns to the parent page.

This supersedes the earlier restriction that Storey Heights Add only completes
measurements on an existing level. Add now prepares a new storey draft; explicit
Save creates exactly one appended level through Project Setup's existing
configure_storeys mechanism. Its append_only option requires an established,
verified structure, unchanged basements, a count increase of exactly one and
complete existing saved level associations. Do not reactivate retained levels,
fill historical association gaps, rename or reassign existing nodes. Existing
level entries are passed through unchanged, and Save checks both their full
measurement dictionaries and prior node signatures before committing. Invalid
new dimensions, duplicate names and stale sources roll back the whole append.
No migration, extra level store or alternative hierarchy-creation mechanism is
introduced. Subsequent constituent retrieval uses the same updated hierarchy,
so a new storey is available to applicable superstructure constituents without
changing their existing measurements, Calc settings or saved costs.

Storey Heights overrides both outer and inner layout width constraints to match
the Master Structural Register. Use HTML entities/JavaScript Unicode escapes for
punctuation; do not display literal question marks as separators or missing-value
markers. Normal datum guidance is neutral text. Genuine structure-review blockers
remain visible as neutral actionable notices and still block unsafe writes;
validation/save errors alone use the red alert area.

Ground-bearing slab top is the display datum, 0 mm. Plinth has no floor-to-floor
height or underside height; foundation depths are captured separately. Top
elevation is calculated, never stored as a replacement for measured dimensions.
For superstructure storeys it is the cumulative upper slab top from datum; for
basements, the nearest basement storey's upper slab top is datum and successively
lower tops subtract the intervening basement heights. Missing upstream heights
leave dependent elevations unknown rather than inventing zero. These calculations
only update displayed values while editing and never rebase saved geometry.

Roof parapet_height_mm, lift_enclosure_height_mm and stairwell_enclosure_height_mm
are separate optional measurements in each existing level's shared JSON entry,
labelled as distinct heights above that level's slab. Do not combine them into a
floor-to-floor height, slab thickness or cumulative structural top elevation.
Existing dimensions/override flags are retained when only a roof parameter is
edited. Existing blank measurements stay blank until explicitly supplied. Saving
a genuinely changed floor/slab measurement retains the existing shared retrieval
and individual-override protections. No automatic costing or financial updates.

Item Costing Close restores its measurement register, retaining Constituent and
Level. Measurement Register Close clears the active constituent/level and returns
to a clean Master Structural Register for the same Block; that clean view shows
selection controls without a leftover measurement table, Saved Cost or action
bar. Storey Heights and Foundation Depths Close always leave the active workspace
and return to that clean Master, including when an unsaved draft was open. Drafts
are not saved by Close. Back on all these tiles returns to the ProTrade Dashboard.
Close and Back have separate destinations and never invoke costing Save.

Source and Python/JavaScript/template syntax review only; no automated testing,
migrations, resets, automatic recosting, production access or recovery. Live Add/
Save, existing-ID/dimension preservation, constituent level availability, datum/
roof presentation, width and each Close/Back transition remain to be verified
after deployment. Production recovery and all other HOLDs remain in force.


## Minimal Storey Heights register (23 December 2026)

Capture only what is necessary. Calculate everything else internally.

Storey Heights displays only Level | Floor-to-floor (mm) | Slab thickness (mm) |
Top elevation (mm) | Action. Remove its Select/radio column, Registered levels
label, explanatory datum/roof prose and top Edit button. Its top-right actions
are Add | Save | Close. Put an explicit Edit button beside every existing level,
including Plinth and Fourth Floor. Edit opens just that row's applicable measured
fields inline; top Save saves that row independently. Complete or close the
active draft before editing a different row. New-storey Add/Save continues through
the established append-only Project Setup mechanism. Foundation Depths retains
its separate existing selection and editing workflow.

Top elevation remains calculated cumulatively with Plinth at datum zero; missing
upstream heights remain unknown. Plinth has no floor-to-floor height. Typing
recalculates display values while preserving focus; it never submits or persists.
Keep underside calculations and existing parapet, lift enclosure and stairwell
enclosure measurements internally, without showing their columns or resetting
their values. Storey Save sends only the row identity/new-storey intent, name and
the two visible measured fields; omitted hidden measurements remain untouched
in the existing saved JSON record. Do not silently correct Fourth Floor or any
other existing dimensions, override flags, level IDs or relationships. Preserve
all costs; this UI simplification performs no costing or recovery.

Template syntax and JavaScript source review only; the JavaScript parser was
unavailable in this session. No automated tests, migrations, resets, automatic
corrections, recosting or production data access. Live row Edit/Save, hidden-data
preservation and cumulative elevation display remain to be verified after
deployment. Production recovery and all existing HOLDs remain in force.


## Individual Pricing and Composite Costing (23 December 2026)

Pricing establishes individual item costs. Costing consolidates the entire project.

Master Structural Register has Costing | Back together at the top right, including
its shared measurement tiles. The measurement actions are Add | Save | Pricing |
Close. Pricing is the existing inline constituent-costing workspace, renamed
Item Pricing - [Block] / [Level] / [Constituent], retaining Rates | Edit | Save |
Close, local rates, quantity/allowance editing, preview and guarded explicit Save.
Keep its existing endpoint, IDs and evaluator integrations; this is not another
price engine or storage mechanism. Item Pricing Close still restores the selected
measurement register. Master Back still returns to the ProTrade Dashboard.

Header Costing opens the existing project BOQ Register route with its composite
presentation flag. Show the complete project's registered Blocks and Levels,
saved constituent prices, Basic Cost, Additional Cost, Level Totals, Block Totals
and Project Grand Total. Constituent breakdowns retrieve basic_constituents from
saved Basic Cost snapshots, retaining existing structural balances and outdated
indicators. Reuse register_summary and the original cumulative project state's
level/block/project summaries. Do not use a selected constituent or remembered
Block/Level picker to restrict this whole-project presentation. The ordinary
Block/Level BOQ Register remains available to existing callers. Output, Project
Setup and Cost Analysis continue to use their established navigation and routines.
Composite Costing Back validates the originating Block against the owned project
and returns to that Block's clean Master Structural Register; never accept an
arbitrary external return URL.

Saved-price and double-counting verification here is source review: saved_records
reads the existing owned basic_cost JSON, state_lines rejects duplicate Level
associations and contributes only saved Basic Cost minus already covered structural
charges. register_summary separates that reconciled Basic Cost from Additional
Cost and exposes the saved constituent allocations as a breakdown. The composite
view displays those allocations without adding them again to Basic Cost, Level,
Block or Project totals. Block-level charges are displayed from existing direct
component summaries and already included in the established Block/Project totals.
Charges without Level associations remain identified as already included, not
extra charges. Project Grand Total comes from cumulative_state's existing summary,
never from summing formatted display strings or constituent breakdown rows.

Composite navigation performs no geometry, measurement, hierarchy, rate or cost
writes and invokes no constituent recost/save operation. No new calculations,
financial snapshots, duplicate register records, migrations or reconciliations
are introduced. Existing saved prices, Additional Costs, structural relationships
and Output documents remain unchanged.

Python and template syntax checks plus JavaScript source review only; the
JavaScript runtime/parser is unavailable in this session. No automated testing,
migrations, resets, automatic recosting, production database access or recovery.
Live saved-price retrieval, totals reconciliation, Costing/Back navigation and
Output verification remain pending after deployment. All existing HOLDs remain.


## PM Almond owners and redundant lease review (24 December 2026)

Capture once, retrieve everywhere.

This authorisation is Property Management only: Almond property_id=26, including
its historical Almond House display name. ProTrade remains on HOLD. Preserve all
three registered owners, their stable identity/assignment IDs and every genuine
charge, payment, deposit, municipal account, meter reading, reconciliation and
historical document. No migrations, automated testing or unrelated changes.
Production deletion remains on HOLD pending review of a verified backed-up preview.

Property & Owner reads the registered identity from bil_owner_identity; do not
replace it with the legacy property/company registration number or infer a missing
personal ID. For Almond, reopen an owner from a fresh manager/property/assignment-
authorised read, compare the submitted expected identity before editing, and read
back persisted fields before success. Personal ID/passport and company/trust
registration fields have distinct labels. A recognised company registration
format cannot be saved as an individual's personal ID. Keep creator/manager
identity-write restrictions and assignment isolation. A creator mismatch remains
read-only rather than granting cross-manager identity editing. An Almond edit
synchronises only its unfinalised draft owner snapshots; preserve signed/finalised
leases. It does not remove or replace the other two owners.

Appointing a registered individual as Almond's representative retrieves the fresh
saved full legal name and personal ID under a shared row lock; stale browser text
does not override the registered identity. A company/trust identity is not itself
a natural-person representative. Correct missing/company-format personal IDs in
Property & Owner first, or explicitly capture a manual representative. Successful
confirmation clears the ownership-change representative warning against the full
current owner set. This does not assert legal signing capacity or modify the
registered owners. No identity values are hardcoded or fabricated.

Almond/Marelise MAR014 is the preferred existing lease/debtor. Reuse its newest
associated owned editable draft when no draft was explicitly requested, and order
it first in the common property tenant source used by Ledger/SOA/METSOA. Validate
the property manager, property identity, saved debtor code and lessee association.
Explicit historical MAR012 selections remain available pending cleanup review;
never alias its finances to MAR014, silently merge accounts or hide genuine data.
Other properties/managers retain their existing selection behaviour. Blank/new
lease flows and explicitly requested authorised drafts remain explicit.

When editing an existing Almond lease, preserve its original authorised tenant ID
and saved permanent code even if identity particulars change or financial links
exist. Reject identity collisions, missing property linkage and missing codes;
never insert a replacement debtor as an edit fallback. Complete first-time new
capture still uses existing registration rules. Existing MAR012/MAR014 records
are neither deleted, archived nor reassociated by these source fixes.

Source findings: the registered owner query reads the current identity directly,
the representative endpoint accepted stale nonblank submitted name/ID fields,
and existing-lease identity edits could create another debtor when the original
had external/financial links. The actual production reason for Sunjithlall
Nanhoo's company-number display is NOT yet established. The current environment
has no assigned PostgreSQL connection matching the verified production protocol;
no production application records, personal IDs or dependencies were queried.
Do not claim that production identities, account IDs or backups were verified.

Use scripts/pm_almond_cleanup_preview.py and the runbook
[Almond owner and cleanup preview](docs/pm_almond_owner_and_cleanup_preview.md)
from the authenticated deployed Render shell. It reads verified identity parameters
from the existing protocol section above, validates configured and actual driver/
session identities before any application read, uses repeatable-read READ ONLY,
and rolls back. It must not start the application or invoke migrations. Verify
property 26/name/manager and the real MAR012/MAR014 records, then create a private
scoped relational backup, hash manifest and review-only cleanup report. Include
current/older owner identity observations and the declared/composite-FK dependency
graph, property JSON/audit stores and all financial/utility dependencies. Preserve
outside-scope rows and flag them rather than sweeping them into cleanup. Store
backups outside repository/web roots, never commit personal/financial snapshots.
Original PDF/R2 bytes are not fetched or altered; undeclared references and backup
coverage still require review. There is no production deletion mode, deletion SQL,
financial transfer or repair execution in this task.

Actual backed-up production preview and actual root-cause verification remain
pending the verified service connection and diagnostic output. Python/template
syntax and source review only; JavaScript runtime/parser unavailable. No automated
tests, migrations, production writes or deletion were performed. All other HOLDs
remain, including production deletion until the exact preview/IDs are approved.


## PM Almond MAR012 conditional removal authorisation (24 December 2026)

The user confirms the owner ID correction is working. Preserve those corrected
owner details and all three owner identities/assignments; no further owner repair
is requested. Almond property_id=26 has one current tenant, Marelise: retain
MAR014 and remove the redundant MAR012 test lease/account after verified review.
ProTrade remains on HOLD; no migrations, automated testing or unrelated changes.

This supersedes the previous requirement for a separate preview approval before
any cleanup. The scoped MAR012 cleanup is now authorised if production identity
is verified, affected records are securely backed up and dependencies are clear.
Preserve genuine financial transactions, deposits, municipal accounts, readings
and reconciliations; reassociate a genuine record with MAR014 only where its
ownership/purpose is verified. Check retained postings and source/transaction
references to prevent duplicate charges. Matching names, dates or amounts alone
are insufficient financial mapping evidence. Stop and report ambiguous financial
associations before any deletion. Never use a blind tenant-delete/cascade route,
transfer unknown balances or delete genuine records to force a clean result.
No additional approval is needed for a fully verified, unambiguous scoped cleanup.

Reuse scripts/pm_almond_cleanup_preview.py for the identity-verified read-only
snapshot and backed-up dependency report. Its status now distinguishes the user's
conditional cleanup authorisation from the outstanding verification/dependency
review; it remains preview-only and does not issue writes or deletion SQL. A
listed financial dependency requires review, rather than proving that the record
is ambiguous or that the user has not authorised preservation/reassociation.
Keep all verified identity parameters in the existing production protocol section.

After the actual cleanup, verify Lease Data Capture, View Lease, Ledger, SOA and
METSOA retrieve MAR014 as Almond's sole current tenant, with its existing tenant/
lease/draft IDs and permanent debtor code preserved. Verify existing MAR014 edits
do not create another lease or code. Do not create production test records. Until
cleanup is verified, do not hide MAR012 or alias its financial history to pretend
it has been removed. Existing identity-preserving edit guards remain unchanged.

Execution status in this session: BLOCKED BEFORE PRODUCTION RECORD INSPECTION.
The configured connection was not the verified PostgreSQL service and no
authenticated Render shell was available. No connected Render/database tool was
exposed; the directory lists Render as not installed, and browser/desktop tools
could not initialise their runtime. No production identity was successfully
verified, no application records were queried, and no backup, dependency review,
financial reassociation or deletion was executed. No financial ambiguity is
claimed to have been found. Actual cleanup and live MAR014-only/edit verification
remain pending verified production access. This is an access blocker, not a new
request for cleanup approval. Only the preview status/runbook and this instruction
record changed; no application selection/filtering or financial code was changed.
Python syntax/source review only; no automated tests or migrations were run.


## PM Almond Special Conditions import facility (24 December 2026)

Capture once, retrieve everywhere. Import SC sits beside + Add SC and Close in
the Special Conditions register. This facility is restricted on every request to
the authenticated manager, Almond property 26 and the explicitly selected saved
MAR014 / Marelise lease. Preserve its draft ID, tenant/debtor identity, all owners,
Core Lease, Certificate and financial records. No new lease/debtor is created.
Signed/finalised leases stay read-only; existing issuance and signature holds apply.

Accept Word DOCX and searchable PDF through the existing bounded private upload
validator. Resolve explicit SC headings and numbering, Word automatic lists and
subclauses into shared paragraph/table/image blocks. Preserve wording, merged Word
table structure and embedded images; preserve unedited PDF tables as source image
crops alongside extracted cells. Individual clause editing changes text leaves
without removing images or table structure. Merged PDF tables require source
revision to change their contents. Reject scanned PDFs needing OCR, unresolved
annotations/tracked changes, unsupported drawings/fields or ambiguous content
rather than silently dropping wording or graphics. Review the extracted preview
against the original source; PDF reading order and heading detection need review.

Preview performs no source upload or database persistence. Replacement requires
an explicit checkbox and button, a short-lived server-signed preview bound to
manager/property/draft/version/source/content and unchanged lease version. Reuse
the existing particulars schema guard, private immutable R2 upload/read-back and
row/version locks. Update only the selected draft SC JSON and source attachment;
retain prior structured conditions, source references and filed PDFs in history.
Do not delete legacy SC fields. An explicit active-import selector supersedes old
SC sources consistently in View Lease, Full Lease, Word/PDF Output and clause
indexes, avoiding duplicated headings. Later deliberate PDF filing can supersede
the active import while retaining its history. Embedded PDF-rendering resources
allow only validated PNG/JPEG data; network and local-file requests stay blocked.

Implementation only: no current document was imported or previewed, no application
or production records were accessed, and no migrations, automated tests, data
deletions or resets were run. Python/Jinja syntax and source/diff review only;
JavaScript execution and live Word/PDF import/rendering remain unverified. The
revised reviewed document will be supplied later. Commit/push and the resulting
Render deployment are authorised. ProTrade and all unrelated HOLDs remain.


## PM Lease Certificate rows and View Lease actions (24 December 2026)

The shared current Certificate presentation separates Bank, Branch, Branch Code
and Account Type into individual rows, retaining Account holder and Account
number as separate rows. Remove the redundant combined Selected account display.
Separate Duration (months) and Expiry Date; use the existing normalized duration
in months without changing stored periods, dates or calculations. View Lease,
Full Lease and generated Certificate PDFs use the same presentation schema.

Place Addendum | Output | Signed Copy in a second, right-aligned menu row directly
below the View Lease document selectors, above document content. Remove their
former placement below the document. Preserve selected draft/property links and
existing actions, Special Conditions, Core Lease, Certificate data and finances.

This is a presentation-only change. Python/Jinja syntax and diff checks only;
no automated tests, application execution, migrations, resets, data deletion or
production record changes. Live layout/PDF pagination remain unverified. Commit,
push to origin/main and the resulting Render deployment are authorised. ProTrade
and all other HOLDs remain unchanged.


## PM MAR014 SC import persistence investigation (24 December 2026)

Source trace establishes two distinct import paths. The register importer updates
bil_lease_draft.items on the selected existing ID. The historical Output Word
importer instead created a new continuation draft and copied the old filed-PDF
selector, updating only structured clauses. That path could leave the original
selected lease unchanged and cause its continuation to display the previous PDF.
This is a verified code defect; it is not yet verified as the cause of the user's
specific production attempt. Do not claim the live failure is proved from code.

Both MAR014 import entry points now publish through the same selected-row update,
source attachment/history, active-import selector and commit/read-back path. No
MAR014 continuation is inserted. Preserve other properties' established workflows.
Show Imported successfully only after commit and a fresh-transaction read confirms
the replacement and source on the same draft ID. Return its ID/version in the
receipt; the register client checks these against the selected lease and refuses
unexpected redirects. Preview also identifies its target draft/version. Log only
scoped provenance IDs/hashes, never contractual wording or financial particulars.
Existing Data Capture, View Lease, Full Lease and Output all read the saved
_supplementary_conditions and honor its active import over preserved filed PDFs.

Heading formatting must not prepend an SC number already present in the saved
heading. Share this rule across import preview, HTML/PDF and Word output; never
delete or rewrite clause text, subclauses, tables or images to hide duplication.
No automatic import, record transfer, historical recovery or data repair occurs.

Production evidence remains required: this workspace's DATABASE_URL is not the
verified PostgreSQL service and no connected Render shell is available. No actual
production records, request logs or revised source document were inspected. Use
scripts/pm_almond_sc_trace.py in the authenticated deployed Render shell with
--draft-id from the selected MAR014 URL and --expected-commit matching the full
deployed SHA. It independently checks the existing protocol identity before any
application query, runs a read-only repeatable-read transaction and rolls back.
It reports scoped draft IDs/versions, SC hashes/counts, old continuation ancestry,
active SC selectors and attachment provenance, without clause wording or repairs.
Do not run it against another database or weaken identity checks to get results.

Only Python/Jinja syntax and source/diff review are performed locally; no automated
tests, application execution, migrations, resets or production changes. Refresh,
sign-out/return and browser import/PDF verification remain pending verified access
and the actual failure evidence. Commit/push and resulting Render deployment are
authorised. ProTrade, production recovery and all other HOLDs remain unchanged.


## PM source-adaptive SC import and continuous lease pagination (24 December 2026)

The importer must adapt to the document, not the document to the importer.
Choose File -> Preview -> Replace & Save is the complete workflow. The deliberate
Replace & Save click supplies confirmation for the signed, version-bound preview;
there is no additional checkbox. Preserve the selected Almond MAR014 draft ID,
manager/property isolation, existing source history and all non-SC/financial data.
Replace the active structured SC, never append conditions or create another lease.
No Almond document is to be imported on the user's behalf.

Confirmed source-code failures: the extractor rejected routine header/footer text,
required prescribed SC headings and content after a first heading, and limited
imported headings to 200 characters. The editor and availability checks likewise
required a heading plus body, making unheaded or heading-only source entries
unusable. The parser/editor now accept these source-native structures. Preserve
original wording, sequence and displayed numbering; do not manufacture SC numbers
or headings. Existing manual Add SC rules remain separate. Shared HTML/PDF/Word
and heading indexes honor original source titles/references. Collapse only exact
repeated heading labels, retaining original heading blocks/source bytes; never
deduplicate repeated contractual obligations or rewrite clause wording.

Ignore routine Word running text/PAGE fields and identifiable repeated PDF margin
headers/footers and page counters. Preserve embedded margin graphics. Cached Word
field results, ordinary automatic list restarts, text boxes and legacy embedded
images/table merges are read without requiring document reformatting. Preserve
substantive tables and images, including PDF vector regions/labels as source
images. Merged PDF table cell editing and vector-image text editing limitations
must be reported in preview, along with ambiguous columns/text-box reading order.
Hyperlink wording is preserved; non-retained import link destinations are flagged.
Never silently omit substantive content: report and stop for unsupported notes,
unresolved revisions, OLE/charts/SmartArt, unmappable symbol/graphic elements,
unavailable images, substantive running text that cannot be placed safely, PDF
annotations/forms/attachments or scanned-only sources needing OCR. Bounds and
private-file validation remain. No OCR or replacement wording is generated.

The same committed SC JSON remains authoritative for Data Capture, View Lease,
Full Lease and Output; preserve existing active-import precedence over old filed
PDFs. After commit and fresh-transaction verification, set a scoped one-time
success receipt. The matching selected SC tile displays Imported successfully
below its buttons and dismisses it; no duplicate global success toast or preview
success claim. Refresh/login retrieval uses database values, not browser memory.

Confirmed pagination defect: the assembly excluded the cover and restarted its
counter after cover_pages. Number every page of the assembled lease Page N of T,
from Cover through Certificate, Core, SC/annexures and Signatures. Use a separate
bottom band on assembled copies, retain source page content sizes and links/
outline destinations, and leave original component files and saved documents
untouched. Viewing Full Lease and its Output PDF use this same numbering pass.

Verification is Python/Jinja syntax and source/diff review only. No automated
tests, app execution, document import, migrations, resets or production writes
were performed. Browser/JavaScript execution, actual source extraction, PDF
rendering and production refresh/sign-in checks remain unverified. The specific
production attempt still needs the identity-verified provenance trace recorded
above; do not claim its root cause was established from unavailable records.
Commit/push to origin/main and resulting Render deployment are authorised.
ProTrade, production recovery and all other HOLDs remain unchanged.


## PM Full Lease PDF resource use and exact email artifact (24 December 2026)

Investigate kit.pdf?component=lease without changing captured lease data or
requiring SC reimport. Source inspection confirms resource amplification: each
HTML component was rewritten through pypdf, cloned again into a full PdfWriter,
serialized and reopened by MuPDF, then copied into a second complete document
for numbering. SC base64 images were duplicated into HTML; Email regenerated the
whole lease independently. The synchronous heading-index fingerprint also copied
historical SC snapshots into a large serialized string. These are verified code
paths, not proof of a particular production worker's exit reason.

Render components sequentially into private scratch files using the existing
renderer. Use WeasyPrint 66's disk image cache and request-local image references,
not large inline base64 copies. Resolve only registered saved PNG/JPEG images,
validate them, and fail rather than publish a PDF missing registered images.
Never fetch arbitrary URLs/local files, downsample/rewrite saved images, or alter
SC JSON/source attachments. Native MuPDF insertion retains component content,
resources, links, fields and source outline references in this exact sequence:
Cover -> Certificate -> Core Lease -> Special Conditions -> Signatures, with
existing map annexures retained at the SC boundary. Preserve active imported SC
precedence over older filed PDFs. Number the assembled document Page N of T,
including Cover, by extending each page's bottom crop/media bounds without a
second full page/resource tree; original source files remain unchanged.

Use the separate lease-only nonblocking thread/OS generation slot, following the
existing PM capacity-guard pattern without modifying METSOA or other programmes.
A busy service returns controlled 503/Retry-After instead of queueing concurrent
memory-heavy renders. Do not increase Gunicorn/Render timeouts or worker counts.
Keep temporary image caches, scratch files and derived review PDFs outside web
and repository roots with private ownership/permissions. The derived review cache
is short lived (30 minutes), bounded (64 MiB/file, 256 MiB/cache), validated before
atomic publication and keyed to authenticated user, property, selected draft/
version, actual rendered particulars/SC, Core identity and renderer revision.
Only expired derived cache files and abandoned scratch directories are pruned;
never delete stored leases, source uploads, financial records or R2 history.
No database schema or saved-lease migration is involved.

Open PDF/download and the viewer serve the validated cached file. Its signed
email token binds user/property/draft/component/input key and PDF checksum.
Email reauthorises the current context and reads exactly that file, verifying its
checksum; it never rebuilds a replacement attachment. Changed, missing or expired
artifacts require reopening the PDF. Opening a cached PDF renews its short-lived
retention so its full email-token window remains usable. Preserve the established
shared mail sender
and existing issuance/signature policy. Compatibility build_pdf callers use the
same artifact. Keep heading-index functionality on its existing Index/Retry Index
path; PDF Open/Email no longer synchronously rebuild or persist that index before
delivery. Stream its fingerprint and exclude historical import snapshots that do
not affect the current lease. Protect SC/annexure page ranges from administrative
preface/text cleanup; only identifiable old pagination is removed there.

Safe stage logs include run/PID, component, elapsed time, RSS/peak memory, cgroup
memory/oom counters where available and exception type/stack locations, without
contract wording, email addresses or credential/provider exception text. Stages
cover context loading, fingerprinting, component rendering/merging, pagination,
validation/publication and email artifact lookup. Correlate the last begin/end stage
with Render WORKER TIMEOUT, SIGKILL/OOM or traceback/worker-exit logs to identify
the actual incident; a 502 alone does not distinguish these causes. Production
log excerpt supplied by the user shows History returning 200 at 13:16:27 UTC
on 24 December, followed by an instance restart and Gunicorn starting with one
worker, four threads and timeout 120. It contains no failing kit.pdf request, OOM
marker, WORKER TIMEOUT, merge traceback or worker-exit reason. It confirms the
restart, not that PDF generation or OOM caused it; deployment/platform restarts
are not excluded. Leave the existing 120-second timeout unchanged. A verified
Render shell remains unavailable; the configured DATABASE_URL was not the verified
PostgreSQL service. No production records, source documents or saved PDFs were
inspected. Do not claim OOM/timeout/merge
failure was observed or that live generation succeeded without that evidence.

Verification: Python syntax and source/diff checks only. No app execution, PDF
rendering/merging, email delivery, automated tests, migrations, resets, reimport,
recapture or production data writes were performed. Actual rendering, memory/
latency, pagination and exact-email live verification remain pending. Update,
commit/push to origin/main and resulting Render deployment are authorised.
ProTrade, production recovery and all other HOLDs remain unchanged.


## PM confirmed 512 MiB PDF OOM: isolated stages and immediate diagnostics (24 December 2026)

Production Render OOM above the 512 MB plan limit after 91aa838a is explicitly
confirmed by the user. This supersedes the preceding unclassified-restart status.
The exact allocation operation is not yet established: the user reports no prior
Lease PDF begin/end/failed entries before termination. Do not claim a measured
production peak or name a precise operation without an emitted trace.

Source review identifies remaining overlap in 91aa838a: rendering and merging
were interleaved inside an open cumulative MuPDF document; subsequent WeasyPrint
renders coexisted with that tree and native heaps remained in the web worker.
The slot was acquired after heavy lease context loading; four request threads
could hydrate SC history before contending for it. PDF context loaded historical
_sc_import_versions snapshots although only current conditions were needed.
These are concrete memory-amplifying paths, not a measured attribution of OOM.

Acquire the lease-only nonblocking, thread/OS guard before PDF Open/Email context
loading. Permit same-thread nested use for compatibility calls, while preventing
parallel rendering across Gunicorn threads/workers. PDF-only SELECT projection
omits _sc_import_versions before transfer/deserialization, not from saved JSON;
it is restricted to the read-only PDF/Email endpoints and must never feed Save.
Default Almond draft selection reads only selected-party identity data. Preserve
all draft IDs, level/party associations, source history, current SC and finances.

Prepare all components sequentially as private temporary files before merging.
Run each HTML render in a fresh short-lived Python process, without Flask/wsgi or
database startup. Only one child runs at a time. Renderer, native font/image and
allocator heaps disappear on process exit. Save images by bounded base64 chunks;
pass file references, not binary document objects. Preserve WeasyPrint stylesheet
origin/order, original image bytes, SC wording/formatting and active-source rules.
Use separate fresh native processes for merge, pagination and PDF validation;
merge one source file at a time, retaining the required Cover -> Certificate ->
Core -> SC/annexures -> Signatures order. Number in place Page N of T, including
Cover, release each page's text/native cache before continuing, and preserve
protected SC wording, graphics, links and fields. Annexure rendering is isolated
too. The web worker does not load WeasyPrint or merged/native document trees.

Use live Linux cgroup/working-set headroom and a child allocation guard within
the confirmed 512 MiB ceiling. Stop an isolated child before exhausting service
memory, report controlled failure, and preserve valid artifacts. Child-only
address-space growth limits follow renderer import; parent monitoring samples
RSS/peak and container memory while the stage runs. Kill orphan renderers if the
Gunicorn parent exits. Internal bounded work windows remain below the unchanged
120-second service timeout; do not raise that timeout or change the subscription.
Actual fit/success under 512 MB remains a live verification requirement.

The missing-diagnostic code gap is that checkpoints used app.logger.info while
the app factory/wsgi do not enable INFO or wire a dedicated PDF INFO handler;
Flask/root defaults can filter them before any flush. New request diagnostics
report the effective logger level. PDF checkpoints now bypass logger levels and
queues via synchronous writes to stderr plus explicit flush. Child checkpoints
also flush/fsync a private progress journal before each operation. Records are
immediately tagged LEASE_PDF / LEASE_PDF_CHILD and include parent/child/run/stage,
RSS, peak RSS, container usage and active operation, never source wording or
recipient/credential values. Checkpoints distinguish imports, CSS/HTML parsing,
HTML layout, PDF writing, image verification/dimensions, each component merge,
and each page's text extraction/redaction/stamping and final save. Nested stage
tracking returns to the active parent after image callbacks, preserving the first
failing operation. Peak/exit summaries are emitted even on controlled termination.

Validation happens before publication. Generated files are immutable and named
by input key plus PDF checksum; publish with a no-overwrite hard link, then swap
only the manifest pointer atomically. A failed render, resource stop, validation
or pointer update cannot overwrite the previous valid PDF/manifest. Do not prune
valid artifacts before successful publication. Only subsequent expired derived
cache/scratch housekeeping is allowed; never delete source uploads or saved data.
Open PDF and Email continue to verify/reuse the same validated artifact; do not
serve a stale artifact for changed lease inputs or regenerate Email attachments.

Verification is Python syntax and source/diff review only. No app startup, child
execution, PDF generation, memory benchmark, email, automated tests, migrations,
resets, reimports, production queries or production writes were performed. The
precise production allocation and successful end-to-end generation remain pending
the new immediately flushed trace and live verification. Commit/push to
origin/main and resulting Render deployment are authorised. ProTrade, production
recovery and all other HOLDs remain unchanged.


## PM reuse existing PDFs before rendering (24 December 2026)

Trace the conversion path before attributing OOM to Word conversion. Historical
commit e226b55c removed on-demand Word certificate conversion from the legacy
Certificate PDF endpoint in favour of the shared HTML Lease Kit renderer.
Commit a4870f54 added direct retrieval of filed Special Conditions PDFs. Neither
commit by itself proves the production OOM operation. Current Full Lease does
not call lease_certificate_render/Word/LibreOffice: Core comes from its verified
stored PDF; cover, certificate and signatures use HTML rendering. Native Word
conversion remains in explicit Core authoring/staged-preview operations, outside
Full Lease Open/Email. Do not invoke it while assembling an existing lease.

The remaining unnecessary path was active imported SC: its saved structured
clauses were HTML-rendered even when the original uploaded source was already a
PDF. Reuse that original only after verifying selected property/draft/manager,
active source document, availability, verification marker, storage scope, size
and checksum, and equality of current clauses with the recorded import proposal
hash. Select only provenance scalars from import history; never load historical
clause/image snapshots into a PDF request. If clauses have changed, render the
current saved clauses rather than substitute stale original wording. DOCX import
also uses saved clauses; no reimport or repeated native Word conversion occurs.
No historical metadata, source file or lease record is rewritten by retrieval.

Assemble Cover -> Certificate -> existing Core PDF -> current SC -> Signatures,
with existing applicable annexures and one continuous page numbering pass. The
original PDFs remain unchanged. Repeated Open reuses the matching validated
artifact; Email attaches that exact artifact and never initiates conversion.
Changed inputs require a new artifact; failed generation cannot replace the
previous valid file. Immediate source-reuse/render-choice checkpoints distinguish
this path from HTML layout, merge and pagination. Preserve subscription and the
existing service timeout. Precise production OOM attribution and successful live
512 MiB generation remain pending emitted diagnostics and live verification.

Authorised verification: Python syntax and diff/source review only. No renderer,
app, automated tests, production queries/writes, migrations, resets, reimports or
recapture. Commit/push to origin/main and resulting Render deployment authorised.
All existing HOLDs, including ProTrade and production recovery, remain in force.


## PM confirmed PDF allocation-guard regression (25 December 2026)

Production diagnostics supplied by the user identify cover.render / allocation_limit,
MemoryError, child returncode 1, memory.current 472825856 bytes, limit 536870912
bytes, and oom/oom_kill both zero. This is the new controlled allocation failure;
it does not establish that rendering exceeded the container limit. The earlier
Full Lease OOM remains a separate confirmed incident.

The defective calculation was growth = limit - (current - inactive_file) - 64 MiB,
followed by rejection if growth < 24 MiB. It therefore demanded 88 MiB working-set
headroom after renderer imports, although the parent used a different admission
threshold and a 24 MiB running reserve. Raw supplied headroom is 64045056 bytes
(61.08 MiB); before inactive_file credit the growth value was -3063808 bytes.
Passing that formula would require at least 28229632 bytes of inactive_file credit.
That scalar was not in the supplied excerpt, so do not invent its observed value
or claim the exact intermediate budget was logged. The explicit application
MemoryError branch is in this guard; the new diagnostics record all decision
operands and a rejection reason before raising.

The implementation also translated this physical/container-growth estimate into
RLIMIT_AS = current VmSize + growth. RLIMIT_AS controls virtual address mappings,
not resident allocations or aggregate container memory. Font/native mappings may
reserve address space without equivalent resident use; an artificial address cap
can raise MemoryError independently of the real container ceiling. Remove this
application-imposed virtual cap; leave inherited OS limits and the Render plan
unchanged. Record VmSize, RSS, peak RSS and aggregate container charge separately.
Do not add parent and child RSS to memory.current, which already includes both.

Use one consistent 24 MiB actual-container safety reserve for worker admission,
child checkpoints and parent monitoring. Compare the unchanged smaller of the
512 MiB plan ceiling and numeric cgroup limit against full memory.current; do not
subtract inactive file cache as if its reclaim were guaranteed. At the supplied
usage, this check admits work with 61.08 MiB remaining instead of demanding an
additional 88 MiB budget. It does not assert that the entire document will fit.
Keep the parent 100 ms monitor, controlled child termination before the reserve
is consumed, child checks before/after imports and expensive operation boundaries,
sequential short-lived workers and the nonblocking thread/OS generation guard.
Sampling cannot guarantee protection against every instantaneous native spike;
actual render peaks and successful live generation still require verification.

Retain immediately flushed allocation budget/rejection diagnostics with headroom,
reserve, actual container limit/usage, and distinct resident/virtual values. Retain
existing verified PDF retrieval (including unchanged imported SC), one-component
individual generation, file-based sequential assembly and continuous numbering.
Failed generation must preserve valid PDFs; Email continues to use the exact
validated artifact. No lease records, uploaded originals or saved content change.

Verification: Python syntax and source/diff review only. No app/renderer execution,
automated tests, migrations, resets, reimports, production queries/writes, timeout
increase or subscription change. Commit/push to origin/main and resulting Render
deployment authorised. ProTrade, production recovery and all other HOLDs remain.


## PM browser lease PDF architecture — Stage 1 only (25 December 2026)

Stage 1 implementation is authorised: browser generation of individual Cover,
Certificate, Special Conditions and Signatures using pdfmake; unchanged stored
Core retrieval; verified reuse of unchanged uploaded SC. Stage 2 Full Lease
assembly/continuous pagination and Stage 3 durable component/completed-document
storage and output integration remain on HOLD until separately authorised after
live visual review. Do not interpret Stage 1 as authority to implement either.
No AI, native Word conversion or server PDF rendering runs in the new path.

Read-only component-pdf, component-pdf.json and component-source.pdf endpoints
reuse authenticated property/draft context and registered document semantics.
Exclude historical import snapshots from their read-only draft projection;
retrieve only scoped import-proposal hash scalars when needed. This projection
must never feed measurement/lease Save. No saved rows, snapshots or source files
are changed. Source retrieval verifies selected lease ownership, current source
metadata, private storage scope, size and checksum. Core retains the established
historical/current master selection and returns the existing PDF bytes unchanged.
Do not attribute the previously unverified Core failure to a presumed cause.

SC compares all saved clauses against the recorded original proposal hash.
A second proof may ignore editor-only block edit journals/heading selector and
no-op table-modified markers, but headings, wording, sequence, tables, images and
layout metadata must still match the original complete proposal hash. Genuine
edits render current saved content locally. Missing proof is an explicit review
error, not permission to substitute stale source wording. DOCX-imported saved
clauses render locally; no Word conversion or reimport. Preserve existing legacy
SC review requirements rather than silently omit or rewrite their content.

Vendor pinned pdfmake 0.2.20 and Liberation Sans 2.1.5 regular/bold/italic/bolditalic
fonts under app/static/vendor/lease-pdf-stage1, with MIT/OFL license files, source
URLs and checksum manifest. Verify npm tarball integrity before extraction.
Liberation is the production Docker font family supplying the Arial fallback;
embed it to avoid machine-specific fonts. Existing Jinja documents remain the
reference for field order, approved literal statements, tables, borders, spacing,
source-layout SC headings and signature/witness particulars. The explicit browser
layout adapter does not rewrite contract wording. Fonts/layout/pagination fidelity
is prepared for live visual review, not claimed pixel-identical or proven live.

The browser fetches only the selected component recipe and generates it in a
short-lived Worker. No Full Lease assembler or automatic upload is present.
Unknown SC elements fail rather than silently disappear. Read-only recipe hashes
are scoped to authenticated user/property/draft/component and actual relevant
component inputs, source PDF identity and renderer/font version. They exclude the
general draft version and unrelated components/history. Reauthorise and compare
fingerprints after local work before presenting/downloading a result.

Generate once, retrieve thereafter: retain checksummed individual PDF Blobs in a
bounded browser IndexedDB cache, separate from directory-handle assignments.
Re-read authenticated metadata before cache access, recheck byte hashes, keep
user/property/draft scopes separate, and regenerate only missing/changed entries.
Browser eviction/quota failure permits generation/download with an honest retention
message; durable cross-device retention belongs to Stage 3. No folder rollout or
permission prompts. Release worker, preview objects and canvas on leaving.

Retain the existing Output menu, individual rows, Email actions, source-upload
controls and document history. Individual Open PDF and View Lease selections use
Stage 1 browser review and download. Existing legacy email/full-lease paths remain
unchanged; they are not newly integrated browser storage/output and must not be
represented as sending these browser review bytes. Use the existing vendored
PDF.js runtime for local individual page preview; load only the requested page.
No continuous Full Lease numbering or compiled document has been introduced.

The stopped memory/cache-accounting and SC patches from the previous task remain
paused, unstaged and outside this commit. Do not include them or unrelated work.
Verification is Python/JavaScript/Jinja syntax and source/diff inspection only,
without application startup, rendering, automated tests, production queries,
migrations, resets, reimports or data writes. A temporary checksum-verified Node
binary is used only with --check; do not commit the temporary tool. Commit/push
to origin/main and resulting Render deployment are authorised for Stage 1.
Stop after Stage 1; all other HOLDs, including ProTrade and recovery, remain.


## PM browser lease PDFs — Stage 2 assembly and simplified Output (25 December 2026)

The user confirms Stage 1 successfully verified live and authorises Stage 2 only.
This lifts the preceding Stage 2 HOLD for browser assembly and Output Open/Download.
Stage 3 durable storage and email integration remain on HOLD. Stop after Stage 2
for live review. Do not change View Lease, the verified Stage 1 component renderer,
its fingerprint calculation or individual review routes. Keep stopped memory/cache
patches and unrelated changes unstaged and outside this commit.

Output shows Full Lease Agreement only, with Open PDF and adjacent Download PDF.
Remove the individual component/SC controls from Output; Data Capture and View
Lease remain their existing homes. Preserve all underlying leases, source PDFs,
Addendum/Signed Copy records, finalisation controls and document-history routes;
no historical records are deleted or rewritten. Email remains visible but disabled
for this new assembled artifact until Stage 3 is separately authorised. Do not
send a different legacy server-rendered document under its new assembly identity.
Output must not call the retired rendering path as an Open/Download fallback.

Vendor pinned pdf-lib 1.17.1 with its MIT license, source URL, npm tarball integrity
and file checksum manifest. Assemble locally in a short-lived Worker in precisely
Cover -> Certificate -> Core Lease -> Special Conditions -> Signatures order.
Use existing Stage 1 authenticated recipes and checksummed PDF Blobs; reuse the
same user/property/draft/component/fingerprint keys in the existing bounded
IndexedDB cache. Generate only changed or missing components using the unmodified
Stage 1 worker. Core and unchanged uploaded SC are retrieved through the verified
read-only source endpoint without conversion. No AI, server PDF rendering, Word
conversion, upload, email send or database write occurs in this new path.

Fetch component metadata sequentially to avoid multiplying server context memory.
Assert all five components have the same authenticated user/property/draft, and
recheck fingerprints before assembly publication and before exposing a cached
artifact. The assembly fingerprint binds ordered component fingerprints plus a
versioned assembly/numbering policy. Scope the final artifact to that user and
lease. Use one in-flight promise per Output tab and an origin-wide browser Web
Lock where supported; recheck cache after waiting. Cache eviction/quota failure
allows an honest local download fallback, never another lease's document.

Copy PDF pages directly with pdf-lib; do not rasterise, scale, reflow or rewrite
source legal wording, fonts, images, tables or graphics. Keep original source
objects unchanged. Validate all sources, cumulative page counts, five section
ranges and the serialized output before retaining newly created component/final
Blobs. Reject encrypted, interactive/signed-field or protected-signing PDFs that
cannot safely be assembled rather than flatten or invalidate them silently.
Preserve earlier valid cached PDFs if generation or verification fails.

Continuous Page X of Y includes every page from Cover onward. Add a 28-point
(approximately 9.9 mm) footer band outside each page's previous visible area,
accounting for 0/90/180/270-degree rotation, cropped origins and PDF UserUnit.
Original visible content retains its coordinates, scale and page orientation.
Paint/stamp only in the newly added band; do not mask original legal content or
guess that an imported footer is blank. Source footers/page labels remain intact.
The assembled visible page extent is therefore slightly taller; it is not a
forced A4 resize. Printer Fit may scale the taller sheet, so page geometry and
printing remain live-review matters. Unsupported page bounds/units fail clearly.
No extra pages are inserted. Determine Y from actual copied pages, not an assumed
23-25 count. New numbering uses an embedded standard PDF font; existing body fonts
are copied unchanged.

Open PDF and Download PDF share the exact same assembled Blob/object URL/checksum,
including repeated actions in the tab and verified retained retrieval. Download
requests are not proof that a file was saved. Revoke temporary URLs/terminate
workers on leaving; restore fresh authorised Output after browser back-cache
navigation. No component regeneration is triggered just by switching actions.
Durable retrieval across devices and emailing these exact stored bytes belong
only to Stage 3 and have not been implemented.

Verification: JavaScript and Jinja syntax plus source/diff review only. No app or
PDF execution, automated tests, migrations, production queries/writes, resets,
reimports, subscription upgrade or timeout change. Commit/push to origin/main and
resulting Render deployment are authorised. Full Lease assembly, page numbering,
Open/Download equality and browser live behavior await the user's Stage 2 review.
All other HOLDs, including ProTrade and production recovery, remain unchanged.


## PM browser lease PDFs — Stage 3 private storage and email (25 December 2026)

Stage 3 is explicitly authorised: upload the completed browser Full Lease to the
existing private document store and reuse the exact stored PDF for Open, Download
and Email. This lifts the preceding Stage 3 HOLD for this workflow only. Stage 2
live visual verification, A4 printing and continuous pagination remain outstanding
and MUST NOT be described as completed. Store visual_review=pending and retain
not-verified signature status; storage does not approve, finalise or sign a lease.
No AI, server-side PDF rendering, merging or Word conversion enters the new path.

Keep View Lease and the verified Stage 1 renderer/fingerprint revision unchanged.
The simplified Output table remains Full Lease Agreement / Email / Open PDF /
Download PDF; enable Email without adding another output workspace. Check durable
storage before requesting component PDFs or local assembly, including on another
device with an empty browser cache. Mirror the exact Stage 1 component input
schema using its existing digest/revision/source-proof helpers; bind the ordered
component fingerprints and existing Stage 2 policy version into the same assembly
fingerprint as the browser. Exclude history bookkeeping/general draft version so
storing a document or recording mail does not invalidate an unchanged PDF.

Use the existing bil_lease_document table and lease-history JSON ledger with
kind browser_full_lease (item_key history-browser_full_lease), existing immutable
private R2 key construction, conditional upload and size/checksum read-back.
Publish through lease_history.store with continuation=True, using a FULL locked
draft, never the PDF-only projection. Only the new read-only metadata context may
omit import-history snapshots. Preserve all other draft values, financial data,
SC source records, Core selection, signed originals and previously valid PDFs.
No schema migration, token charge or production repair is introduced.

Existing source declares a 10*1024*1024-byte (10 MiB) limit in the upload adapter,
R2 transport and bil_lease_document size check. Keep it unchanged. Bound browser
uploads and request/file reads, report actual client PDF size when over limit,
and refuse rather than resize/recompress content or raise the limit. No actual
production document size or live database constraint was measured in this task.
Validate PDF syntax/unencrypted page tree and actual page count against the
five contiguous section ranges and authenticated component manifest. Validation
is not rendering or proof of legal/visual accuracy. Browser-generated PDF uploads
remain not-verified review documents, with no implicit issuance approval.

Serialize same-input uploads with a scoped PostgreSQL transaction advisory lock
on a dedicated coordination connection; it must survive existing store commits
and release automatically on return/failure. Re-read authoritative fingerprints
and full ownership-checked draft under coordination. Reuse existing available
versions; never overwrite them or insert duplicate completed records for retries.
An uncertain attempt remains pending and unavailable until immutable private bytes
match its recorded scope, size and hash. Explicit retry may confirm only this
feature's matching pending record. If the object is definitely absent, retry the
same reserved key only for identical bytes; a different-byte retry may mark only
that scoped pending attempt failed before appending a new immutable version.
Never retire, reactivate or repair unrelated/historical records. Unknown provider
errors preserve the pending attempt and report unconfirmed storage. No file is
deleted. If inputs change mid-upload, preserve the saved historical version and
require reopening Output for the new current document.

Return Stored successfully only after private read-back and available/verified
metadata have been committed and re-read. Open/Download retrieves the canonical
stored bytes and checks their server digest/size, including when another client
won publication. Cache only those canonical bytes for subsequent actions; do not
retain ephemeral email tokens in IndexedDB. Scope every metadata/file access to
authenticated manager/property/draft/current fingerprints. Earlier saved versions
remain available through existing document-history routes without regeneration.

Email uses the existing lease_history document token/form and shared
send_standard_report_email service. The protected document token binds the stored
record/checksum, and the existing resolver retrieves its exact private bytes;
no renderer or replacement attachment is called. Nothing is sent on Open,
Download, upload or selecting Email: the user must confirm Send Email. Preserve
existing durable nonce-based duplicate-attempt protection, recipient validation,
CSRF and truthful submission/uncertain-outcome messages. Do not claim delivery
from provider acceptance. No actual email was sent during implementation.

Verification is Python/JavaScript/Jinja syntax and source/diff review only. No
application/PDF execution, automated tests, production queries/uploads/mail,
migrations, resets, reimports, subscription change or timeout increase. Commit/
push to origin/main and Render deployment are authorised. Stage 3 live storage,
retrieval, email and cross-device checks remain pending, along with Stage 2 visual,
A4 printing and pagination checks. Stopped memory patches, ProTrade, production
recovery and all other HOLDs remain unchanged and outside this commit.


## PM Full Lease presentation — A4 pagination v2 (26 December 2026)

The user confirms the 27-page Full Lease opens successfully. This confirms opening,
not completion of A4 printing, legal/visual review, pagination or email-delivery
verification. Authorised scope is the preparation modal, original Core footer
counter suppression on the assembled copy, and global numbering in existing A4
margins. Preserve browser generation, immutable storage, retrieval, shared email,
all sources/history and every other HOLD. Leave View Lease and the Output table
layout unchanged.

Use the exact title Preparing the Full Lease Agreement… in a centred native
modal/card with a labelled progress indicator and current preparation stage.
Show it on Output and in the gesture-opened waiting preview tab so neither shows
an unstyled top-left loading message. Close/remove automatically on readiness or
failure; report errors in the existing tile status. Prevent duplicate actions
while preparing, retaining the existing in-flight promise, Web Lock and scoped
server upload lock. Native modal dismissal does not start or duplicate generation.
No extra menus, permanent output rows or permission prompts are introduced.

Replace pdf-lib-1.17.1-footer-band-v1 with
pdf-lib-1.17.1-a4-pagination-v2 in both browser and authoritative storage manifests.
Version the browser assets consistently. Only the assembled fingerprint changes:
reuse unchanged Stage 1 component PDFs, create one new completed assembly, and
retain its canonical stored bytes thereafter. Preserve prior stored v1 PDFs and
history. Do not delete/reset caches or change the Stage 1 renderer revision.

Remove the old 28-point added footer band. Do not grow MediaBox/CropBox, translate,
scale, rasterise or crop existing legal content. Require source visible and media
bounds to be nominal A4 (within one point for normal PDF rounding), including
landscape orientation, cropped origins and UserUnit. Non-A4/unsupported geometry
fails explicitly instead of silently resizing wording or graphics.

Before assembly, inspect components sequentially in the browser with the existing
PDF.js runtime. Text extraction identifies only standalone original Core footer
pagination (Page N, Page N of M, Final review | Page N), in the bottom margin,
matching the Core's local page index and total where supplied. Require one safely
isolated recognised counter per Core page. Never infer bare clause numbers,
rewrite legal phrases, or apply the rule to SC/other components. Check text boxes,
including rotated wording, against the isolated footer and verify a clean border
around its suppression region. Paint only this administrative footer region on
the copied assembled Core page. This is visible presentation suppression, not
secure content-stream redaction; original Core bytes and all legal text remain
unchanged. No source, history file or saved component PDF is rewritten.

Use small offscreen footer probes only to check placement, never as output pages.
Process one page at a time and release PDF.js tasks/canvases. Find one common clear
position for the new centred 8-point Page X of Y counter across all pages, preferring
a baseline 24 points above the original bottom edge, then 30/36/18 points when
necessary. Check the complete counter footprint against actual rendered content;
only the authorised Core counter suppression regions may be ignored. If no common
clear margin exists, stop with a review message rather than obscure content.
Preserve original standard A4 dimensions and use the source viewport transform
for precise placement on rotated/cropped pages. Copy vector pages/fonts/images;
only browser margin analysis uses a small raster surface. Continuous numbering
still includes Cover through Signatures and adds no pages.

All this analysis runs locally on authenticated retained/source PDF bytes.
No server-side rendering, conversion, migration, data reset, source reimport,
automatic recosting or unrelated programme change. No production PDF was fetched,
rendered or modified during implementation. Python/JavaScript/Jinja syntax and
source/diff checks only; no automated tests or application/PDF execution. Commit/
push to origin/main and Render deployment authorised. Live modal behavior, safe
Core-counter detection, new margin placement and actual A4 printing remain to be
reviewed. Stage 3 storage/email verification and all other outstanding checks must
not be claimed complete. Stopped memory patches remain outside this commit.


## PM preparation hang — bounded cached footer proofs, pagination v3 (26 December 2026)

The user reports Email/Open/Download hanging at Checking existing page margins
following 58441466. Source comparison with working 620a8fea isolates the regression
to the new shared analyzePresentation await before the working pdf-lib assembler.
V2 performed four full PDF.js display-intent renders per page (at least 108 for
27 pages) plus Core border renders, despite small canvas clipping. It awaited
render/text/loading/cleanup promises without a phase deadline. The bounded assembly
worker had not started, so its timeout could not release this stage or the modal.

The vendored PDF.js PDFPageProxy.render selects requestAnimationFrame scheduling
for display intent; InternalRenderTask._scheduleNext explicitly calls window.
requestAnimationFrame. Open pre-opens/focuses the waiting tab while the analysis
runs in the original Output tab. Browser background-tab animation-frame suspension
can therefore leave that await pending indefinitely. Email/Download share the same
repeated/unbounded render path, even when tab visibility differs. This is a
source-confirmed blocking dependency and unnecessary work introduced by v2, not
an observed server OOM or failure in storage/SMTP. No live browser stack trace was
captured; do not claim which exact production await/page was sampled. Reference:
https://developer.mozilla.org/en-US/docs/Web/API/Window/requestAnimationFrame

Restore the working browser assembly/storage/email path without restoring the
extra footer band. Use source-verified fixed central footer positions for generated
Stage 1 templates: 16 mm body bottom margin, right-aligned fixed branding, portrait
A4. Do not render these components to rediscover their margins. The assembler
checks their expected template geometry before applying the established footer
positions. Core can never use the template shortcut.

For imported Core and unchanged uploaded SC, verify footer positions once for
that exact PDF checksum/pagination policy and cache a checksummed footer proof
in the existing bounded user/property/draft/component IndexedDB store. Reuse that
proof when other lease fields change but these source PDFs do not. Keep proof
Blobs distinct from PDF component keys; no new handle store or source-file writes.
First verification uses one clipped footer-strip render per imported page with
intent=print. The vendored print path uses Promise scheduling instead of display
animation frames. Sample all candidate positions and Core border checks from this
one buffer; remove the repeated full display renders entirely. Core text extraction
still isolates its original administrative page counter, never clause numbers or
legal wording. Suppress that counter only on the assembled copy. Retain the A4
page bounds and original legal content; no reflow, scaling or added band.

Bound imported document loading, page/text access and footer rendering with named
phase deadlines and cancellation. Bound cleanup so a failed decoder cannot trap
finally. Keep an overall imported-footer verification window. Add a per-action
browser preparation watchdog, worker abort/rejection and abortable Web Lock wait.
An abort must reject the awaited work, not merely terminate a worker leaving its
promise unresolved. Each retry receives a fresh AbortController; do not leave the
page permanently tied to an aborted signal. Preserve the single in-flight action,
centred progress modal and automatic close on ready/error. On failure show a
meaningful tile message, close the waiting preview and re-enable actions. No
Render/service timeout or subscription setting changes.

Bump browser, worker and authoritative storage pagination policy to
pdf-lib-1.17.1-a4-pagination-v3 and version asset URLs consistently. This invalidates
affected derived assemblies/proofs without deleting valid stored v1/v2 PDFs or
history. Stage 1 renderer/input fingerprints remain unchanged, so component PDFs
are reused. Once a v3 completed PDF is verified/stored, Open/Download/Email still
retrieve those exact canonical bytes without footer verification or regeneration.
Unknown footer geometry fails explicitly rather than cover legal content.

Verification: Python/JavaScript/Jinja syntax plus source/diff inspection only.
No app/PDF execution, automated tests, production queries, storage writes, emails,
migrations, resets, reimports or subscription changes. Modal retry behavior,
background-tab preparation, footer proofs, A4 printing, pagination and live email
remain for live review; do not claim them proven. Update/commit/push to origin/main
and Render deployment authorised. Full Lease addition to Utilities Output remains
pending. ProTrade, production recovery, stopped memory patches and all other HOLDs
remain unchanged and outside this commit.


## PM — current Core publication and Full Lease Utilities Output (26 December 2026)

The current unsigned working lease resolves the latest authorised published Core
PDF. Finalisation/payment alone must not force an old Core into the current review
copy. Signed originals, issuance-approved agreements and non-draft agreements
retain their exact historical Core pin. Preserve saved pins, source objects,
completed PDF history and all lease particulars. A failed current-publication
lookup must fail explicitly rather than silently substitute an older saved Core.
Repository inspection identified finalisation-based pinning and silent registry
fallback as stale-source paths; no production lease metadata or Admin upload was
queried in this task, so the affected production branch/version requires live
confirmation. No historical agreement or production data repair is authorised.

Use the corrected Admin Core PDF unchanged. Supersede the previous Core counter
detection/suppression instruction: do not extract or mask original Core counters.
Pagination policy is pdf-lib-1.17.1-a4-pagination-v4 throughout browser, worker,
footer proofs and authoritative stored manifest. Invalidate derived assemblies
once while preserving historical PDFs and reusable individual components. Keep
continuous global numbering in a verified clear original A4 footer; never cover,
resize or rewrite legal content. Retain bounded verification, cancellation,
preparation modal, single in-flight operation and retry after failure.

Full Lease Agreement is now explicitly authorised in Utilities Output. Use the
same browser assembly/controller, component fingerprints, canonical private
stored PDF and existing shared Email form as Lease Output. Preview, Print,
Download and Save Report use those canonical bytes. Do not introduce a server
renderer, conversion path or duplicate PDF engine. Scope lease choices to the
selected property and authenticated manager. With multiple leases, require an
explicit valid lease selection; selection changes clear the prepared preview and
disable its actions. Hide irrelevant account, meter and period filters.

Reuse the existing isolated PDF print adapter and AITDirectories saver. Register
Full Lease Agreement centrally as a create-on-save report destination; selection,
retrieval and folder browsing must not create folders. Preserve stable assignment
keys and historical files. Renew permission from the Save click, validate the
stored PDF, and report a folder save only after the shared writer closes. A
requested browser download or opened email form is not confirmation of a saved
file or sent email. Failures must close preparation and permit retry.

Verification is syntax and source/diff inspection only: no automated tests, app
or PDF execution, production queries, emails, migrations, resets or reimports.
Actual Admin version retrieval, visual pagination, browser printing, storage,
folder saving and email remain for live verification. Commit/push and resulting
Render deployment are authorised. No subscription/timeout changes. ProTrade,
production recovery, stopped memory patches and all unrelated HOLDs remain.


## PM — lease disclaimer, SC graphics and reading months (26 December 2026)

The Certificate browser renderer previously added the review disclaimer
unconditionally. Include review_draft in the Certificate recipe and authoritative
Full Lease component fingerprint. Remove that header only when the saved lease
is finalised, issuance-approved or signed; retain it for genuine drafts and default
to review labelling when the state is absent. Keep the equivalent legacy template
conditional. Never alter an uploaded Core or historical PDF to remove wording.

SC source selection must be shared by View Lease and browser Full Lease. A
verified unchanged imported PDF is displayed from its original protected source,
not reconstructed editable blocks. Preserve complete proposal/source hash checks;
missing baseline proof is not permission to ignore edits. Word AlternateContent
Choice/Fallback contains alternative representations of a single object: select
one supported branch rather than traverse both image representations. For an
unchanged verified Word import, a read-only source rendering projection resolves
those alternatives without calling Import, changing saved clauses or replacing
source/history. Genuine clause edits continue to render saved structured content.
Do not deduplicate arbitrary matching images or suppress intentionally repeated
maps. The parser defect and View-vs-assembly source mismatch are confirmed by
source inspection; the affected production source document and its edit history
were not inspected, so its exact duplication branch remains for live confirmation.

The changed renderer/input revision invalidates derived component/full PDFs once.
Retain prior canonical PDFs and all history. Open, Download and Email continue to
use the same verified stored completed PDF; no server PDF rendering, Word-to-PDF
conversion, source upload or database reimport is part of this correction.

Recorded Meter Readings has independent Meter and Month filters, including All
Months and month/year choices across the recorded/current period. Filter display
rows only; preserve capture validation, additional/duplicate checks and consumption.
Monthly completeness is property-wide distinct meter IDs against that property's
applicable registered meters, never reading-row counts or another property's
meters. Use registered status, stolen/replaced dates and replacement predecessor
end dates where recorded; count a meter applicable during part of the month.
Undated inactive meters are excluded. Display each month's captured/expected
count and missing meter numbers, independently of the selected display meter.
Do not infer unrecorded installation dates or repair meter history automatically.

Billing confirmation is repository-only and read-only: PM uses the shared monthly
token subscription engine, with Basic/Comprehensive determined per independent
client portfolio. Defaults are 50/75 tokens per month respectively. An active
applicable Franchise plus at least the configured qualifying client count (default
3) enables the configured Commercial discount (default 50%) over the combined
applicable client tariffs. Ordinary users pay full combined tariffs. Billing uses
calendar-month anniversary cycles, exact decimal tokens, seven-day grace and
read-only suspension; no partial or negative-wallet deduction. Live configured
tariffs, activation and an individual subscription state were not queried or
changed. Never present repository defaults as a verified live account charge.

Verification: Python, JavaScript and Jinja syntax plus source/diff review only.
No automated tests, app/PDF execution, production queries, billing changes,
migrations, resets, reimports or historical file modifications. Live visual lease
review, SC map/source verification and meter-month completeness remain unverified.
Commit/push and Render deployment authorised. All unrelated HOLDs remain, including
ProTrade, production recovery and the stopped memory patch files.


## PM — municipal arrangement terms and integer reading display (27 December 2026)

Capture the complete municipality-stated agreement in the existing Add/Edit
workspace. Keep Credit Authority Number/account uniqueness, scoped municipal
account ownership, optimistic version checks, idempotent submissions and audit
history. Existing arrangements retain all saved dimensions, dates, amounts,
frequencies, payments and document references until deliberately edited. Account
changes remain prohibited during Edit. Preserve historical weekly/fortnightly/
quarterly schedules; new arrangements are monthly. Do not infer original debt or
write-off terms for legacy records; missing capture fields require confirmation.

The user confirmed that down payment is separate from Credit Authority Amount.
Principal is the municipality-stated Credit Authority Amount and is settled by the
stated number of instalments. Preserve the monthly amount; calculate the last as
principal minus monthly amount times (count minus one). The final amount must be
positive and may be larger or smaller than the regular instalment. Total Payable
is principal plus separate down payment. Preserve stated Original Debt, Write-off
Percentage and Conditional Write-off Amount. Do not apply the write-off again,
convert it to payment evidence or recalculate the stated Credit Authority Amount.
Zero write-off fields support ordinary arrangements. Mandatory down payments need
a positive stated amount and date. Live input changes update displayed totals
only; only deliberate Save persists validated terms.

Confirmed manual review example (not a seeded record or executed test): original
debt R13,671.40; down payment R360.00; conditional 50% write-off R6,655.70;
Credit Authority Amount R6,655.70, three instalments with stated monthly R2,215.00
and adjusted final R2,225.70; Total Payable R7,015.70.

Keep the register compact: Account, Credit Authority No., Arrangement Amount,
Due This Month, Outstanding Balance, Edit; bold monetary totals. Month defaults
to current SAST month. Arrangement Amount is Total Payable including down payment.
Due This Month sums scheduled down/final/regular amounts whose dates fall in the
selected month; inactive arrangements do not raise a current due amount.
Outstanding deducts only actual recorded payment evidence through that month.
Never subtract elapsed scheduled instalments as if paid. Shared Utilities Output
uses the same scoped register summary. Preserve actual payment recording/linking,
duplicate safeguards and history access from Edit; no ledger/METSOA/account
balance or tenant charge is created by saving terms or viewing a schedule.

Schema support was introduced through the forward-only revision
pm_arrangement_capture_002, child of pm_muni_manager_unique_001. It adds a JSONB
capture_terms object (empty for legacy rows), validates the captured version and
allows the adjusted final amount for new captured terms. It does not backfill
agreements, apply write-offs, change financial records or erase history. See
docs/pm_arrangement_capture_migration.md for the historical review plan. The
migration was not executed during initial development; it was subsequently
completed and its tracking reconciled, as recorded in the production protocol's
Payment Arrangements completion section above. Do not rerun it. Retain the schema
readiness gate and existing register/detail/payment/status/history paths. No
automatic startup schema modification is authorised. Live expanded-form behavior
remains unverified.

Meter readings display as whole numbers using display-only half-up rounding.
Preserve exact persisted values, editable inputs, comparison history values,
duplicate validation and consumption arithmetic. Rounded display strings must
never feed consumption or Save calculations; consumption retains its precision.

Verification: Python, JavaScript and Jinja syntax plus source/diff review only.
No automated tests, app/database execution, migrations, resets or deletions.
Live form, register, schema-gate and browser display review remains outstanding.
Commit/push and Render deployment authorised. All unrelated HOLDs remain.


## PM — arrangement categories and migration review (27 December 2026)

Service Type is a selection list: Consolidated, Electricity, Water, Sewerage,
Rates, Refuse, Other. Arrangement Type is a selection list: Standard Payment
Arrangement, 50% Debt Write-off, Other Conditional Debt Write-off, Other. These
are proposed AIT categories, not a verified complete municipal classification
list. Other requires a custom description. Preserve prior captured free-text
values as selectable saved values rather than silently recategorising them.
Preserve existing custom descriptions across category changes. Save validates
listed/new categories or the exact saved legacy value server-side; keep category
and custom description within the existing capture_terms object. Write-off
percentage remains editable; changing a category must not overwrite it or other
municipality-stated amounts. The confirmed current agreement should use
Consolidated / 50% Debt Write-off; this preparation does not identify or modify
any production agreement. No global defaults infer those categories for other
properties or accounts.

The reviewed target was pm_arrangement_capture_002, immediate parent
pm_muni_manager_unique_001; it is now applied as recorded in the production
completion section above. Full source ancestry is documented in
docs/pm_arrangement_capture_migration.md. Historical ancestry does not authorise
reapplication. The parent has its own approval guard and municipal uniqueness
effects; do not implicitly authorise or apply it or any missing prerequisites. The target
now also needs an explicit pm_arrangement_capture_approved Alembic context flag.
No broad upgrade-heads or revision stamping. Retain the application schema gate.

The review pack includes a full-database backup procedure, reference migration
DDL, before/after row counts/amount totals/fingerprints and post-migration SQL
under docs/sql/pm_arrangement_capture_*.sql. The reference DDL deliberately ends
in ROLLBACK; do not rerun it. The authorised tracking transition and verified
preservation are recorded in the production completion section above. The target
added an empty JSONB object and replaced only the amount constraint; no existing
agreement/payment/audit records were changed. Migration and reconciliation are
complete. Any future database work needs its own authorisation and protocol
checks.

Initial development verification was source/AST and Python/JavaScript/Jinja
syntax only, without automated tests or an agent production connection. Subsequent
user-executed production verification, backup, schema application and authorised
tracking reconciliation are recorded above. Database work is closed; only live
form verification remains outstanding. The closure documentation commit/push is
authorised. No further database changes or automated testing; all unrelated HOLDs
remain.


## PM — editable arrangement calculations and precautionary reminders (27 December 2026)

In the existing shared Add/Edit form, Conditional Write-off Amount defaults to
Credit Authority Amount × Write-off Percentage ÷ (100 − Write-off Percentage).
Original Debt defaults to Credit Authority Amount + Conditional Write-off Amount
+ separate Down Payment. This explicitly authorises editable calculated defaults
for those two fields; do not recalculate saved values merely on retrieval or apply
these formulas as a backfill. Preserve explicit municipal exceptions on Save.
Principal/percentage changes recalculate write-off and debt; down-payment changes
recalculate debt while retaining any manual write-off; manual write-off changes
recalculate debt. Manual Original Debt remains until a dependent input changes.
Unrelated fields, category changes and opening Edit do not replace either saved
value. No automatic submission or persistence while typing.

Use exact BigInt cents in the browser and Decimal on the server, rounding computed
write-off to cents half-up. Format monetary inputs to two decimal places on
retrieval/blur without changing their numerical value or disturbing input focus.
Preserve explicit posted calculated amounts; only missing/blank calculated values
receive server-side defaults at deliberate Save. Zero/blank percentage supports
standard arrangements with zero calculated write-off. Accept 0 through 99.99 and
reject negatives, non-numeric values and 100 or more before division. Previously
saved invalid percentages are retrieved unchanged and require manual correction
before a subsequent Save. Final Instalment and Total Payable retain their existing
principal/count/monthly/down-payment formulas and official schedule anchors.

User-supplied manual review example (not an executed test or seeded record):
Credit Authority R22,413.77 + down payment R1,190.00 at 50% gives Conditional
Write-off R22,413.77 and Original Debt R46,017.54. Do not automatically change
principal to force agreement with another municipal figure.

Capture Actual Down Payment Date in the selected arrangement's existing
capture_terms.down_payment_date. No new column, migration, revision update or
production backfill is needed. Preserve this value when an older form omits the
new field. Blank remains blank on retrieval: never infer it from agreement date,
Down Payment Due Date, first instalment, Arrangement End Date or unrelated payment
evidence. A supplied actual date requires a positive down payment and cannot be
in the future. Capturing it is metadata only; it does not create, allocate or
confirm a financial payment. Preserve payment evidence, audit history, selected
property/account ownership, versioning and idempotent saving.

For instalment i (1-based), precautionary reminder = actual down-payment date + i
calendar months − 5 calendar days. Use each anniversary of the original anchor,
clamping its day to the destination month's last day; never substitute 30-day
periods or compound a previously clamped month. Effective reminder is the earlier
of that precautionary date and the saved official instalment due date. Do not
change the official due date or post a charge/payment from reminders. Example:
21/12/2026 gives precautionary dates 16/01/2027, 16/02/2027 and 16/03/2027;
earlier official dates still take precedence. Preserve historical weekly,
fortnightly and quarterly official schedules as well.

Display applicable effective Reminder Date(s) beside Due This Month for active
instalments whose official due dates fall in the selected register month. A
reminder may fall in an earlier month; retain its actual date. Include the same
dates in shared Arrangement Register Output. Missing actual dates/no applicable
instalments display a dash, not an invented reminder. Show underlying precautionary
and official dates in the register tooltip. Arrangement End Date is a separate
read-only calculation from the final official instalment date, independent of the
actual down-payment anchor. Reminders are displayed precautions only; no new email,
SMS, notification scheduler or menu is authorised by this implementation.

Verification: Python/JavaScript/Jinja syntax and source/diff review only. No
automated tests, app/PDF execution, production queries/writes, migration execution,
tracking changes, resets or backfills. No migration is required or prepared for
these JSONB/UI additions. Live formula override/retrieval, date capture, reminder
precedence, month-end clamping, Save/refresh and Output remain for live review.
Commit/push and Render deployment authorised. The completed migration stays
closed and must not be rerun. All unrelated HOLDs remain.


## PM — nine-field arrangement capture and automatic summary (27 December 2026)

This refinement supersedes the earlier manual-date, manual-percentage and derived
expiry presentation rules for Add/Edit only. Routine capture has nine fields:
Municipal Account, Credit Authority Number, Service Type, Arrangement Type,
Arrangement End Date, Credit Authority Amount, Down Payment, Number of
Instalments and Monthly Instalment. Keep the existing account lock on Edit,
scoped dropdowns and custom Other descriptions. Mandatory Down Payment and Down
Payment Due Date no longer appear in routine capture; preserve their saved
metadata internally. Preserve saved official first-instalment dates/frequencies;
an optional official-deadline exception is available only via Financial Summary
Edit, outside routine capture. Do not silently remove an earlier saved deadline.

Parse MMDDYYYY immediately after a leading CA (case-insensitive), validating the
calendar date. CA1221202600000250 yields 21/12/2026. For new/missing dates, default
Agreement Date from the reference and Actual Down Payment Date from Agreement
Date. Invalid/missing reference dates require manual Agreement Date entry through
Summary Edit. Preserve every existing nonblank saved date, even when a reference
is edited; do not reinterpret it from a new reference automatically. Manual date
exceptions stop subsequent default-following in that editing session. Missing
actual dates may now receive the expressly authorised Agreement Date default
(previously they remained blank); this is a UI/default-on-deliberate-Save change,
not a background backfill. Preserve default/manual/saved source metadata.

Default dates, including a provisional future agreement-date default, are not
proof of a down payment. A manually entered new actual date cannot be in the
future. Standard arrangements with no down payment can still use the defaulted
schedule anchor; do not invent a payment amount or payment record. Date defaults
never create allocations, mark instalments paid or replace payment evidence.

Financial Summary is light blue and read-only by default: Agreement Date, Actual
Down Payment Date, Original Debt, Conditional Write-off Amount, Final Instalment
and Total Payable. Edit enables date and debt/write-off amount exceptions in the
same form; final/total remain calculated. Preserve loaded amounts and manual
exceptions; fill missing summary amounts without overwriting saved values. User
changes to relevant drivers update the exact-cent previews, never auto-save.

Default percentage on a deliberate Arrangement Type change: Standard Payment
Arrangement -> 0%; 50% Debt Write-off -> 50%. Other Conditional Debt Write-off,
Other and unknown saved categories require an explicit percentage (0 for none).
Show percentage only when custom, different from the category default, or Summary
Edit is active. Preserve previously saved percentage exceptions on retrieval.
This supersedes the earlier prohibition on category-driven percentage defaults
for new/deliberately changed selections, not saved retrieval. Keep 0 <= percentage
< 100, editable municipal amount exceptions and the existing exact financial
formulas/rounding and final-instalment/Total Payable logic.

Arrangement End Date is now an independent manually captured expiry in
capture_terms.arrangement_end_date. Existing explicitly saved expiry values are
preserved; where absent, show the previously calculated final official date as a
capture default for review. Expiry changes must not shift the payment anchor,
change the first instalment or masquerade as an actual payment date.

The automatic schedule lists each regular/adjusted-final amount and safety date.
New monthly schedules use actual/default down-payment date + i original-anchor
calendar months - 5 days, with month-end clamping. A saved/explicit earlier
official deadline wins. Preserve historical official monthly/weekly/fortnightly/
quarterly schedules unchanged unless explicitly replaced through the exception
field. New nominal first dates are marked down_payment_anniversary so later months
remain tied to the original anchor (e.g. January 31 does not permanently become
February 28). Nominal dates satisfy retained schema columns but are not labelled
as newly verified municipal deadlines. Preserve official due-date precedence in
the monthly register/Output using the same helpers. Do not infer new official
deadlines from expiry or treat default schedules as paid.

Reuse the existing capture_terms JSONB and schedule columns; no migration or
Alembic reconciliation is required/prepared/executed. The completed migration
remains closed. No production queries/writes, resets or record/audit deletions.
Verification is Python/JavaScript/Jinja syntax and source/diff review only; no
automated tests or application execution. Live nine-field capture, reference/date
exceptions, retrieval, summary overrides, schedule precedence and Save/refresh
remain outstanding. Update/commit/push and Render deployment authorised; all
unrelated HOLDs remain.


## PM — Pay By Date register and shared Output (27 December 2026)

Rename the register's Reminder Date to Pay By Date. Build a read-only Pay By
schedule from existing instalment/adjusted-final amounts and five-day calendar
safety dates, preserving earlier saved official deadlines. Include the separate
down payment on its applicable actual/default date or saved down-payment deadline,
using the earlier saved deadline where applicable; do not subtract another five
days from the down payment. Missing actual anchors use the same provisional
Agreement Date default authorised by capture, in an in-memory projection only.
Never save inferred dates or interpret defaults as payment evidence.

The selected-month filter operates on effective Pay By Date, not Agreement Date
or official instalment month. Keep one arrangement row with all applicable Pay
By events and sum only those event amounts into Due This Month. Count Arrangement
Amount and Outstanding Balance once per included arrangement, not once per event.
Totals use only included rows. Outstanding remains based on actual recorded
payment evidence through the selected month; no elapsed dates, expiry or hidden
rows settle, erase or post a debt/payment.

Month defaults to the current SAST month. Current-month results exclude active
schedules already expired as of today. Earlier selected months retain applicable
historical Pay By events through the recorded expiry; future selected months
exclude schedules expired before that month. Exclude events after expiry and
inactive schedules, without deleting or changing their records, status, dates,
payments or audit history. The user was asked about expiry semantics; absent a
reply during implementation, the stated current-month/historical-month rule was
used. Expiry changes remain outside this task; capture and financial formulas
are unchanged.

Payment Arrangements menu is Add Arrangement | View Register | Output. Output
navigates to the existing Utilities Output arrangement report with the same
property, selected month and account filter, and Back restores the arrangement
register context. Use one register_rows builder and one table partial for the
six financial/date columns and bold totals; Edit is a register-only operational
action. Do not create another report/PDF/email engine. Remove the old additional
Agreement Date range filtering from this report, which dropped ongoing agreements
whose Pay By dates belonged to a later selected month. Arrangement Output has
Month/account filters only; Date From/To are hidden/ignored for this report.
Other Utilities reports keep their existing period behavior.

Preview, browser Print, Download PDF and explicit Email reuse the existing shared
Output workflow, preview signatures, ownership checks and duplicate-send guards.
Arrange PDF @page and the existing PDF fallback orientation plus browser Print
as A4 landscape, with property name,
selected month and the identical filtered table/totals. Make Download PDF visible
after arrangement Preview and retain it after Save Report; preserve other reports'
download/folder behavior. No folder registry/path/assignment changes. Changes
since preview continue to invalidate the shared report signature rather than
silently email a different financial snapshot.

Verification is Python/JavaScript/Jinja syntax and source/diff review only. No
automated tests, app/PDF/browser execution, database queries/writes, migrations,
reconciliation, backfills, resets, deletions or actual email. Live month/expiry
filtering, register-vs-Output matching, A4 landscape print/PDF and delivery remain
unverified. Update/commit/push and Render deployment authorised. Capture form and
calculations remain preserved. All unrelated HOLDs remain.


## ProTrade — saved level Costing Hub (27 December 2026)

Master Structural Register → Pricing → Costing → Quote.
Capture once, retrieve everywhere.

The user authorises this ProTrade workspace redesign and deployment only. PM,
Folder Management, production recovery and all unrelated HOLDs remain. This
supersedes the earlier header Costing destination: Master now has Costing | Quote
| Back. Costing opens BOQ — Costing — [Project Name]; Quote opens the unchanged
Composite Costing presentation. Constituent measurement capture and inline Item
Pricing, its calculations, Save behavior and local rates are unchanged.

The Costing Hub initially has only Block Selection and Level Selection below its
header. Use existing Project Setup block/level IDs, with dependent levels and no
remembered/default selection. Selecting both opens one level workspace with
Add | Save | Close, saved constituent prices, Basic Cost, Additional Costs and
bold Total Level Cost. Close clears both selections and returns to the clean hub.
Back returns to the originating owned Block's Master Register. Quote from this
hub returns here through Back; Quote directly from Master returns to Master.

Reuse compute_project_state, register_summary and the reconciled saved Basic Cost
snapshots. Constituent breakdowns are disclosures of the existing Basic subtotal,
not new charges. Preserve legacy/unallocated balances and existing additional
items without moving or reassociating them. No automatic constituent calculation,
rate refresh, recovery, historical rewrite or new costing engine is introduced.

Add opens inline capture and delegates deliberate Save to the existing direct-add
route with its duplicate and overlap guards. New items use an ordinary component
named Level Additional Costs, category general, under the selected existing level;
create/reuse that grouping only on a valid authenticated POST, never navigation.
The shared summary classifies this explicit grouping as additional regardless of
material words in its item descriptions. Existing additional items remain in their
original components and reuse the existing item editor and Save routes. Scoped
Edit/Save/Close returns to the selected level. Numeric input never persists.

Prices and additional items are already durable per-item records. Level Save
validates the current scoped signed fingerprint, rejects incomplete/stale costs,
and commits a project timestamp acknowledgement; it does not post another level
lump sum, overwrite prices or create duplicate aggregate records. Add Save creates
only the explicitly captured item using the existing engine. Validate authenticated
project/shop ownership, selected Block/Level ancestry and item/activity scope on
both retrieval and POST. Unrelated levels and shops remain isolated.

Verification is Python AST, Jinja and JavaScript syntax checks and source/diff
review only. No automated tests, app/database execution, migrations or production
record access. Live selection/Close, additional-cost Add/Edit/Save, saved-price
retrieval and quote total reconciliation remain pending. Existing measurements,
history and Output routes are preserved. Commit/push and Render deployment are
authorised; deployment is not a claim of completed live verification.


## ProTrade — compact linked Costing layout (28 December 2026)

Costing is centred with a 64rem maximum width. Basic Costs has only Constituent
and Saved Price; Additional Costs has only Description and Amount. Use identical
70/30 table columns for both registers, Basic Cost, Additional Costs and bold
Total Level Cost, with right-aligned money. Keep Quote | Back and Add | Save |
Close, saved values, legacy balances and Update required indicators.

Known constituent names link to their existing inline Pricing engine with the
selected owned Block/Level and originating Master Block. For opening/service
constituents without a structural measurement register, render the same existing
Pricing shell with no measurement capture actions; retain their saved source
records and evaluator. Do not introduce a separate calculator, capture register
or save endpoint. Unsupported historical allocation keys/balances remain visible
without inventing a replacement association. Additional descriptions link to the
existing scoped item editor; remove separate Edit buttons and quantity/rate/unit
columns from the summary only. The editor retains all existing fields and logic.

Use the currency_symbol already resolved in compute_project_state via
resolve_pt_local_currency and currency_symbol_for (configured project currency
and existing country architecture). Do not hardcode R/ZAR in the Costing summary,
additional capture rate label or linked Pricing currency display. This changes
presentation only, without converting stored amounts or changing project currency.

Pricing opened from Costing auto-opens the selected constituent. Its confirmed
Save (or unchanged saved-price Save) and Close return to the exact selected
Costing Block/Level; failed Save stays open. Validate ownership, shop, active
Block/Level ancestry and constituent applicability on the server and construct
an internal return URL; never accept an arbitrary redirect. Normal Master entry
retains its existing Save/Close destinations. Existing additional-cost Edit
Save/Close already returns to that same scoped Costing level and is preserved.

Syntax checks only: Python AST, Jinja parsing, JavaScript syntax and diff review.
No automated tests, app/database execution, migrations, production queries,
recosting or data/history changes. Live layout, currency and Pricing/Edit return
verification remain pending. Commit/push and Render deployment are authorised.
PM, Folder Management, production recovery and all unrelated HOLDs remain.

## ProTrade — Costing presentation cleanup (28 December 2026)

Supersede the preceding visible Update required indicator and 64rem width: the
Costing register omits that text and uses a centred, responsive 51.2rem maximum
width (20% narrower). Internal outdated/requires-regeneration tracking remains
unchanged, including its existing Pricing behaviour. Preserve two-column tables,
clickable constituents/additional costs, aligned bold totals, project currency,
all buttons, font sizes, calculations and scoped navigation.

Jinja syntax and diff review only; no automated tests, app/database execution or
migrations. Live visual verification remains pending. Commit/push and Render
deployment authorised. All unrelated HOLDs remain.


## Shared AIT processing modal — explicit operations (28 December 2026)

One shared modal, different messages, consistent behaviour across programmes.
Use window.AITProcessing from app/static/js/ait_processing.js, included by the
shared layout. It is lazy and opt-in: loading it creates no modal, attaches no
input/submit/fetch interception and changes no PM processing workflow. ProTrade
is the first adapter; other programme rollout requires its own authorised work.
Keep working PM functionality and all unrelated HOLDs untouched.

Source-confirmed ProTrade defect: boq_processing.js wrapped every project-boq
POST in a saving modal, excluding only JSON preview:true. Inline Pricing sends
inline_preview:true on its debounced per-input read-only preview, so the wrapper
misclassified every preview as a Save and stole focus during multi-digit input.
Remove fetch interception entirely rather than relying on more preview flag
exceptions. Background previews remain read-only, silent and editable. Immediate
quantity/rate line-total displays calculate locally; existing authoritative
preview/Save evaluators retain dependency, allowance and exact stored calculation
rules. Never persist or show a foreground modal from input/change/blur events.
Do not rebuild controls or take focus while a user types 1700 or another value.

API: const token = AITProcessing.begin('saving'); try { await operation(); }
finally { AITProcessing.end(token); }. Alternatively await
AITProcessing.run('pdf', async () => { /* generate and validate the PDF */ }).
Default display delay is 250ms; optional {delay: milliseconds} is operation-scoped.
Fast work cancels the pending display without flashing. Concurrent tokens retain
the shared modal until all finish; ending an unrelated/stale token does nothing.
Use existing operation-level duplicate guards; the modal is not a substitute for
idempotency or server validation. Navigation/page restoration clears old tokens.
No timer may announce success or conceal a still-running operation as completed.

| Operation key | Standard message |
| --- | --- |
| saving | Saving... Please wait. |
| retrieving | Retrieving records... |
| calculating | Calculating... |
| report | Preparing report... |
| pdf | Preparing PDF... |
| email | Sending email... |
| upload | Uploading document... |

Start at a deliberate Save/retrieval/calculation/report/PDF/email/upload action,
not on every HTTP request. Keep the token through response parsing, persistence
confirmation or document validation; always end in finally on success or failure.
Display truthful operation errors in the active workspace and allow safe retry.
Native submissions may hold the modal only while navigating to the actual server
response. Typing/Enter in ProTrade POST capture inputs must not implicitly Save;
explicit Save retains its existing persistence and uncertainty protections.
BOQProcessing is a compatibility adapter to the shared implementation, with its
existing ProTrade Output download/notification flow retained. Do not create a
second modal or change working PM integrations as part of this correction.

Syntax/source review only: JavaScript parsing and Jinja parsing, no automated
tests, application execution, database access, migrations, resets or recosting.
Live uninterrupted input, delayed display, successful/failed Save, Output and
focus restoration remain pending. Commit/push and Render deployment remain within
the authorised ProTrade scope; PM and all unrelated HOLDs remain.


## ProTrade — wall capture and selected Pricing (28 December 2026)

External/Internal Wall capture displays read-only Area (m²) as Length (mm) ×
Height (mm) / 1,000,000, updating the row locally without replacing focused
controls. Use existing Storey Heights wall-height defaults when no individual
height is supplied; deliberate height overrides remain editable and authoritative.
Save validates the derived area with Decimal against the saved dimensions and
selected level. Do not write defaults, derived areas or cost records on retrieval.

The previous editable field was supplied NET area: the wall engine intentionally
skips further opening deductions for that mode. Do not treat the new gross
Length × Height display as supplied net area. Existing saved net values/modes and
deductions are preserved; only a deliberate Length/Height dimensional edit writes
a selected-level derived-area marker and uses calculated-wall mode. Existing
opening/deduction and net-brickwork engines then apply once. Historical net areas
remain stored, without background conversion, reassociation, backfill or recost.
Foundation brickwork capture and all other constituent dimensions remain intact.

Costing constituent links still open Item Pricing. Add in structural Pricing now
opens capture=1 with an editable new measurement row, not Pricing again. The
Capture measurements link provides direct access even when pricing is incomplete.
Capture mode explicitly suppresses automatic Pricing opening. Measurement Save
and Close return to the originating Item Pricing, preserving Block, Level and
Constituent; Pricing Save/Close then return to the selected Costing level when
opened there. Ordinary Master measurement navigation remains unchanged. Opening/
service constituents reuse their existing capture register, with a validated
internal return to their Pricing shell. Never accept an external return URL.

Source review found a remaining debounced inline_preview POST per input and a
second preview when Edit was clicked. Input now performs only local quantity,
allowance/rate and line-total draft arithmetic; Edit reuses the current rows.
No input/change/blur request, modal or persistence is allowed. Retain original
quantities/deductions and excluded rows; the existing selected-constituent server
evaluator is authoritative on explicit Save, with incomplete measurement and
stale-revision guards preserving valid saved costs. Missing rates may be corrected
locally; missing/partial measurements still require capture. Opening unchanged
Pricing retrieves its saved snapshot; new/stale Pricing requests one selected
preview. No project-wide constituent generation is invoked by Costing or Quote:
their existing state/summary projection evaluates saved charges and reconciles
saved Basic Cost allocations, without invoking constituent takeoff/save engines.
No new costing engine, automatic recost or change to individual saved rates.

Continue using the shared AITProcessing component and BOQProcessing adapter:
250ms delay, explicit operation messages, duplicate action guards and finally
cleanup on success/failure. The automatic POST interceptor was already removed;
do not reinstate it. The shared standard above remains mandatory for future
adoption. PM's working modal/workflows are not migrated or modified here.

Verification is Python AST, JavaScript and Jinja syntax plus source/diff review
only. No automated tests, application/database execution, migrations, production
repair, reset or recapture. Live wall areas/heights, opening deductions, Add/Save/
Close returns, uninterrupted input, failure/retry and performance remain pending.
Dynamic currencies, project/shop isolation, original records and historical
prices remain preserved. Update/commit/push and Render deployment authorised.
PM, Folder Management, production recovery and all unrelated HOLDs remain.


## ProTrade — wall openings and linked schedules (28 December 2026)

Capture once, retrieve everywhere. Repository schema inspection used
migrations/sql/protrade_geometry_027_schema.sql and its existing migration, the
geometry validator and current opening schedule readers/writers. Existing
protrade_boq_geometry.data is JSONB with permanent structural/section IDs, scope
ownership, revision and history. Reuse its sections; no new table, migration or
production schema inspection/execution is needed/performed for this feature.

External/Internal Master wall columns are Reference | Length (mm) | Height (mm)
| Thickness (mm) | Openings (m²) | Net Area (m²) | Calc Y/N | Actions. Openings,
including 0.000, opens Openings — [Wall Reference]. The modal uses Add | Save |
Close and Reference | Type | Width (mm) | Height (mm) | Qty | Area (m²), with a
bold total. Reference opens editing; Remove requires confirmation and retains
saved removal/history rather than deleting sections. Unsaved removed drafts may
be discarded. Types: Window, Door, Arch, Ventilation Opening, Other.

Rectangular row area is width × height × quantity / 1,000,000. Arch/Other may
capture direct TOTAL row area in m² (already including quantity); leave it blank
for the rectangular calculation. Direct irregular area must never be multiplied
by Qty again. Local values update without network requests, rebuilding focused
inputs or modal processing per digit. Gross wall face is Length × Height; net
face subtracts captured openings and verified associated structural deductions.
Brickwork uses the existing wall/deduction engine: net face × wall thickness.
The supplied example is 5.994 gross - 0.360 opening = 5.634 m² net; this is formula
review, not a live or automated test result. Display three area decimals without
rounding stored Decimal inputs/calculations or rates.

Modal Save invokes the same explicit Master measurement Save, atomically saving
pending wall/register dimensions and opening drafts. The master registry is
written first within the uncommitted transaction so new walls have their stable
IDs; openings validate against that exact selected wall. Commit only after all
measurement, opening, registry read-back and source/revision guards succeed.
Rollback retains UI drafts on failure. The shared delayed saving modal and
existing duplicate-submission guards cover persistence; Close alone discards the
modal's local changes. Existing measurement Save/Close origin navigation remains.
No background writes, automatic recosting, new cost engine or saved-price rewrite.

Opening records remain ordinary geometry sections with explicit opening_kind,
opening_type, wall_key/reference, dimensions/count and optional opening_area_m2.
Window/Door rows automatically appear in their existing constituents using the
same geometry/section identity, Block/Level and grouped quantity. Their existing
specifications, individual rates and history remain; editing specs/prices no
longer rejects an otherwise unchanged grouped quantity. Show linked Qty in those
schedules. Other opening types are physical wall deductions, not window/door
supply charges. Type edits keep the original section identity/history, without
moving, cloning or resetting the associated geometry. Existing prices are only
marked stale by the existing measurement mechanism, never recalculated here.

Deduct permanent opening IDs once. Validate all active opening areas plus known
structural deductions against gross wall face, on both local Save and server
Save. Preserve structural deduction shape/count and do not deduct a section both
as an opening and as a structural row. A dimensionally similar legacy deduction
is a reason to stop for association review, not proof of spatial overlap or an
automatic merge. Unassociated/missing structural deductions, duplicate identities,
unreconciled historic supplied-net areas and edited inherited openings require
manual association review. Unchanged inherited records remain readable/preserved;
ordinary Save cannot reactivate removed opening history. Do not infer spatial
intersection detection from width/height alone. Keep authentication, project/shop,
Block/Level, exact wall/section ownership, references and revision protections.

Verification is Python AST, JavaScript and Jinja syntax plus source/diff review
only. No automated tests, application execution, production queries, migrations,
resets, historical repairs or financial recosting. Live modal persistence, linked
schedule editing, example quantities, inherited/legacy review paths and reload
retrieval remain pending. Update/commit/push and Render deployment authorised.
PM, Folder Management and all unrelated HOLDs remain unchanged.


## ProTrade — automatic opening references (28 December 2026)

New wall-opening drafts suggest Window W1, Door D1, Arch A1, Ventilation Opening
V1 and Other O1. Add defaults to Window with its next reference; selecting another
type updates only an automatically suggested NEW reference. Sequence is one above
the largest matching prefix/number across every opening record in the selected
owned Block/Level, not per wall or external/internal register. Include unlinked
and removed saved references and other local wall drafts as reservations. Preserve
custom drawing references and all existing saved references; changing a saved
opening type must not rename it. Any deliberate reference input takes ownership
from suggestion, including an intentionally cleared input requiring completion.
No background reservation, allocation, Save, migration or recapture is introduced.

Reuse existing JSONB section references and permanent identities. The existing
Window/Door model reads the same saved reference without conversion. Validate
new/changed references case-insensitively across ALL opening types in that level
on both client and server; do not silently rename historical duplicates. Preserve
unchanged saved references and require review for new collisions. Existing Master
revision checks/project lock reject concurrent stale captures rather than letting
a suggestion overwrite another opening. Dimensions, area/deductions, quantities,
specifications, rates, saved pricing/history and other levels remain unchanged.

Python AST, JavaScript and Jinja syntax/source review only. No automated tests,
app/database execution or migration. Live cross-wall sequencing, manual overrides,
concurrent Save rejection and linked schedule retrieval remain pending. Commit/
push and Render deployment authorised. All unrelated HOLDs remain.


## ProTrade — Item Pricing Edit and wall consistency (28 December 2026)

Item Pricing Edit navigates to the EXISTING measurement register for its exact
owned constituent, Block and Level. It no longer opens the inline quantity/
allowance editor. Remove the redundant Capture measurements hyperlink. Add opens
an editable new measurement row through the existing capture action, including
Window/Door/service capture registers; it does not reopen Pricing or save a row.
Reuse capture=1 for Master measurements and the existing standalone capture URL
for other constituents. The small scoped capture-entry adapter only clicks the
existing Add control after initialization. No alternate capture engine or write.

Rates retains existing individual material-rate controls, local draft totals and
explicit Save. Save updates only the selected price through the existing guarded
Pricing endpoint; Costing retrieves that saved price on return. Close retains its
origin behavior: Pricing opened in Costing returns to the same selected Costing
Block/Level; ordinary Pricing restores its selected measurement register.
Measurement Save/Close returns to originating Pricing as already established.
Keep stale-source, incomplete/partial measurement and missing-rate guards; never
replace a valid saved cost with an incomplete/zero placeholder. Navigation alone
must not save, recost, change rates or rename captured opening references.

Source review confirms External and Internal Walls share MASTER_PROFILES field
structure, selected-level capture, boq_master_masonry/boq_wall_schedules and
recalculate_walls. They share the openings modal, automatic reference allocator,
physical area deduction helper and linked Window/Door readers. Keep each wall's
kind, permanent member/master ID, opening section IDs and selected-level price
allocation separate. Gross area is Length × Height, net area subtracts linked
openings and verified structural deductions once, and brickwork volume uses net
area × thickness. Reuse historical net-area and ambiguous/inherited deduction
review protections. No copied wall register, migration or second quantity engine.

Calculations/input remain local; no per-keystroke request or Please Wait modal is
introduced. The existing delayed shared AIT processing adapter remains bound to
explicit operations with success/failure cleanup and duplicate-submit guards.
Syntax checks only (JavaScript and Jinja) plus source/diff review; no automated
tests, app/database execution, migrations or repairs. Live Edit/Add navigation,
wall parity, linked schedules and incomplete-price protection remain pending.
Update/commit/push and Render deployment authorised. PM, Folder Management and
all unrelated HOLDs remain unchanged.


## ProTrade — individual opening prices and BOQ inputs (28 December 2026)

Window/Door Pricing uses one line per permanent geometry/section identity, never
a generic combined schedule row or a duplicated capture record. Reuse references,
wall links, dimensions and grouped quantities captured on Internal/External Walls
and already exposed by boq_opening_schedules.model. Descriptions disclose opening
reference, wall reference, dimensions and saved specification; quantity remains
read-only from its source. New/retained/removed classifications retain their
existing charging rules and physical wall deductions are unchanged by pricing.
Duplicate permanent identities block a replacement price rather than silently
charging twice. Missing physical measurements/associations protect valid costs.

Each opening line has an editable rate and a local quantity × rate total. The
Rates table also keeps each opening key separate, not grouped by material/unit.
Rate changes update local display only; no per-digit request, progress modal,
source measurement change or implicit Save. The existing selected constituent
Save validates opening keys, protected quantities, finite rates and source
revisions, then saves individual rows/rate overrides within that constituent's
existing basic_cost allocation. It replaces the prior allocation rather than
posting a second charge. Costing/Quote use the same saved allocation and total,
with the opening breakdown retained in saved rows/history. Window/Door source
specifications and measured geometry remain in their existing records.

When an older saved price contains only a combined Windows/Doors sum, retain that
valid saved amount and history. Opening Pricing displays captured individual
source rates; do not divide/apportion a historical combined price or invent
missing rates. Only explicit complete Save replaces the old allocation. Existing
individual snapshots are retrieved unchanged when sources are current. Empty
opening capture still opens the existing measurement editor without inventing a
financial placeholder or allowing incomplete prices to overwrite valid costs.

The shared layout adds boq-workspace only for project-boq routes and loads
boq_inputs.css there. Editable inputs/dropdowns/textareas, including BOQ dialogs,
use the consistent light blue-grey #9baec0 border. Quantity columns/inputs are
narrower with right-aligned numerical values, retaining font sizes and responsive
maximum widths. Pricing/cost input display uses two decimals; raw rate/quantity
strings remain separate from formatted values until the user deliberately edits
that control. Decimal backend calculations and existing exact-value input helpers
remain authoritative; no rounding of stored geometry, rates or quantities.

Syntax checks/source review only: Python AST, JavaScript and Jinja parsing, CSS
source review. No automated tests, app/database execution, migrations, resets,
recapture or historic repairs. Live individual rate Save/retrieval, Costing/Quote
rollup, legacy-price replacement guard and responsive styling remain pending.
Dynamic currencies, Edit/Add/Close navigation and project/shop isolation remain
preserved. Update/commit/push and Render deployment authorised. PM, Folder
Management and all unrelated HOLDs remain unchanged.


## ProTrade — simplified staircase capture (28 December 2026)

Master staircase capture keeps Add | Save | Pricing | Close. New references use
ST01, ST02, etc., reserving existing ST1/ST01 numerical sequences without renaming
saved references. Capture stair width, preferred riser, tread, waist thickness and
number of flights. Retrieve the selected registered floor-to-floor height from
Storey Heights; retain explicit saved height_override_mm, flight run/slope,
landing elevation, riser, formwork and engineering steel overrides. The prior
staircase hydrate/save code cleared height_override_mm when a storey height
existed; that destructive reset is removed. Quantity estimation is not structural
design approval; display the short engineering-specification qualifier.

Use existing staircase JSON and level_structures, not new tables or a separate
price engine. New simplified arrangements declare flight_count. Calculate total
risers by ceiling(height/preferred riser), at least two per flight, distributing
automatic counts between flights. Allow a comma-separated per-flight riser
adjustment. Automatic landing elevations follow cumulative risers, giving a
uniform actual riser; preserve explicit landing elevations and flag nonuniform
architectural arrangements. Calculate treads, horizontal runs and inclined lengths
locally for display and with the existing Decimal staircase/structural engine on
Pricing Save. Existing manual runs/slopes remain authoritative. Legacy structured
arrangements without flight_count keep their previous per-flight rounding until
explicit conversion; legacy flat measured sections remain stored without inferred
flights. Revisions/association history retain earlier structures and overrides.

Landings is clickable, including zero, using the same local-draft modal pattern
as Wall Openings: Add | Save | Close, multiple Length/Width/Thickness rows,
calculated area/volume and totals. Explicit modal Save uses the existing Master
measurement transaction and source/read-back guards, not a new persistence path.
Landing coverage must be confirmed as staircase-only or already counted in an
owned, active, measured suspended slab on this Block/Level. Slab-covered landings
are excluded from staircase concrete/steel/formwork, without changing slab records
or subtracting another opening. New/unconfirmed coverage leaves pricing incomplete
rather than creating zero saved costs. Preserve unchanged legacy landing coverage;
new/revised legacy landing dimensions require explicit coverage confirmation.
Shared slab keys are verified server-side; no spatial overlap is assumed.

Straight flight intermediate landings remain required by the existing arrangement
model. Additional measured landings may be captured separately from the number
of flights and are counted only according to confirmed coverage. Retain each
landing's saved elevation/junction deduction metadata. Removing a landing requires
confirmation and earlier arrangements remain in the existing history. Do not
infer stairwell slab openings from flights or landing dimensions: deduct mode
requires an explicit measured opening area and an owned measured slab; keep
unresolved/already-net modes and existing permanent-opening deduplication.

For a new staircase, retrieve the immediately previous registered level's
structured staircase dimensions. One candidate may populate the draft; multiple
candidates require selection in the row. Amendments belong only to the selected
level. Recalculate with its height, clearing inherited slope/landing-elevation
and old-level slab-opening links in the NEW draft only. Landing coverage requires
confirmation on that new level. No prior measurement, reference, association or
cost is changed. Registered roof levels use the same selected-height workflow;
above-roof enclosures remain separate existing wall/column constituents, not
extra height automatically added to stair quantities.

Reuse existing concrete/reinforcement/formwork evaluators, rates, individual
Pricing Save and Costing/Quote saved allocations. No automatic recosting or price
replacement from capture; incomplete measurements preserve valid saved prices.
Data entry and geometry previews make no requests, progress modal or persistence
per digit. The shared delayed modal appears only during explicit foreground work
and closes through existing success/failure cleanup. Navigation remains scoped.

Python AST, JavaScript and Jinja syntax plus source/diff review only. No automated
tests, application/database execution, migrations, resets or production repairs.
Live staircase/landing Save and reload, prior-level selection, roof capture,
slab-coverage validation, legacy overrides and Pricing rollup remain pending.
Update/commit/push and Render deployment authorised. PM, Folder Management and
all unrelated HOLDs remain unchanged.


## ProTrade — staircase details and riser modes (28 December 2026)

Remove the Calculated Geometry column. Show compact light-background detail cards
below the measurement table, grouped by the selected staircase reference and
hidden with that register when Pricing is active. Keep flight risers, actual
riser heights, treads, run/incline details and the automatic suggestion there.
The Landings count is a light-blue clickable button, including zero; reuse its
existing modal, stored arrangements and Save transaction unchanged.

Automatic suggestion is ceil(selected floor-to-floor height / preferred riser),
distributed across flights with at least two risers per feasible flight. Do not
multiply the total by the number of flights or silently inflate an infeasible
selection: require an appropriate flight count/manual arrangement. For 2870/150,
ceil(19.133...) = 20: suggest 10, 10 for two flights, 143.50 mm each. This is
formula/source review, not automated or live test execution. Decimal backend
precision and existing manual landing/run/slope/height overrides are retained.

Source investigation found per-flight flights[].risers take precedence over
computed counts, and previous-level cloning previously retained those overrides.
Thus old 21, 21 values could override a new-height automatic suggestion. Explicit
height_override_mm can also explain a different effective rise. No production
staircase record was inspected; the exact provenance of its reported 21, 21 is
not verified and must not be presented as a confirmed missing-record/data repair.
New drafts now use explicit riser_mode automatic; prior-level dimensions clear
old riser counts in the NEW draft only. Saved records lacking a mode are legacy,
retaining their existing counts and legacy per-flight algorithm until deliberate
change. Manual valid distributions are recorded as manual, not overwritten when
height/preference fields are edited. Clearing distribution deliberately selects
automatic. No retrieval, suggestion or input event saves or recosts a record.

Show a separate selected-storey-height suggestion and current actual distribution.
Use suggested distribution is an explicit local choice; it changes only the
selected draft and still requires Save. If a different explicit height override
is active, ask before replacing it with the selected Storey Heights height;
retain the old override in existing association history on Save. Cancel keeps it.
Do not silently clear manual height/flight measurements. Invalid partially typed
manual counts remain focused/preserved until corrected, including when another
field changes. This supersedes earlier automatic copying of previous-level risers.

No landing records, pricing/rates, saved costs or structural relationships change
through this presentation/refinement work. Reuse the existing delayed shared
modal only for explicit foreground processing. Python AST, JavaScript and Jinja
syntax/source review only; no automated tests, application/database execution,
migrations, resets or production repairs. Live 10/10 suggestion, manual override
Save/retrieval, light-blue zero-count Landings and below-register layout remain
pending. Update/commit/push and Render deployment authorised. All unrelated
HOLDs, including PM and Folder Management, remain unchanged.


## ProTrade — guarded Storey Heights level management (29 December 2026)

Storey Heights shows Remove beside Edit for eligible non-Plinth levels. Require
explicit confirmation and a fresh server-side dependency check within the owned
project's existing shared Save transaction/revision and node-signature guards.
Never automatically remove Fifth Floor or rename any named/project-specific row.
The user will perform any such change through the interface. No production data
was inspected, renamed, removed or repaired by this implementation.

Managed construction levels must not use the generic node DELETE route: parent
foreign keys can cascade. Reuse existing inactive_structure storage instead.
Explicit Remove retains the node ID, name, shared height/slab measurements and
history, records explicitly_removed in the existing hierarchy JSON, and excludes
that level from the active convention. Keep at least one registered non-Plinth
level. Plinth is neither removable nor renameable; its datum and record remain
unchanged. No component, measurement, cost, geometry or historical document is
silently deleted, moved, reparented, relinked or reactivated.

Dependency checks cover descendant hierarchy/components, measurements, activities,
saved cost lines, geometry/pricing, embedded Master per-level associations,
structural layout snapshots, additional shared structural dimensions, other-level
source/inheritance references and explicit level references in issued BOQ
snapshots. Historical/retired associations also block removal. Existing ordinary
floor-height/slab metadata are retained in the inactive level record. Unknown or
malformed issued snapshots require review, not deletion. A rejected removal rolls
back and displays its dependency reasons; it is not reported as saved.

For an eligible removal, update only surviving levels' sequence/role metadata,
keeping their IDs, names, captured dimensions and records. Update the established
storey/basement counts and derive cumulative top elevations from the active rows.
Preserve the removed entry and minimal structure-history snapshot. Explicitly
removed entries are skipped by verified_associations and future Configure/Add,
so a later storey-count change cannot silently reactivate/reuse them. Existing
inactive/unresolved legacy associations retain their earlier review protections.
No wholesale hierarchy regeneration or reassociation is performed.

Edit now permits a non-Plinth level name, including renaming any floor to Roof
Level. Validate 1–160 characters and case/whitespace-normalized uniqueness within
the active Block. Save updates BOTH the owned hierarchy node name and existing
shared level_name metadata, with read-back validation in the same transaction.
Other level dimensions/IDs stay intact. Project Setup, Master, Pricing, Costing
and current Quote use this same authoritative structure projection when refreshed;
no copied lookup tables, hardcoded Almond behavior or new synchronization engine.
Historical issued snapshots retain their original labels and values unchanged.
Height edits continue to recalculate subsequent displayed top elevations locally
and through the existing Decimal view, without automatically recosting saved prices.

Verification is Python AST, JavaScript and Jinja syntax plus source/diff review
only. No automated tests, app/database execution, migrations, resets, deletions or
production modifications. Live rename/Remove confirmation, dependency rejection,
Plinth protection, cumulative elevations, refresh retrieval and future Add after
removal remain pending. Update/commit/push and Render deployment authorised.
All unrelated HOLDs, including PM and Folder Management, remain unchanged.
