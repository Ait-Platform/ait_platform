# RCM live-review fixes — 30 December 2026

## HTTP400: confirmed defect versus unverified live cause

Supplied evidence for user661:

```text
POST /retire/other HTTP/1.1 400 167
```

Registration redirected302 and the prior GET returned200. No response body or
CSRF/home-selection reason was captured. The access log alone does NOT establish
which branch rejected this particular request. Do not claim to have reconstructed
its token, session, submitted home or relationship from that line.

Confirmed source defect: SelectionForm included placeholder home_id0 as a valid
choice. InputRequired checks raw input, so submitted string0 is non-empty; the
selected placeholder then reached a bare abort400 because no eligible home had
ID0. That generic error path is now replaced with NumberRange(min1), explicit
relationship selection and field errors (422). Eligibility is still rechecked
against currently listed authorised/accepting homes. Stale/unavailable choices
remain rejected; no security or owner/membership exclusion is bypassed.

The independent global Flask-WTF CSRF middleware may reject before the view.
RCM now catches CSRFError locally, still returns400, logs a bounded reason code
and renders a fresh form/reload or sign-in message. It does not process/replay the
failed submission, exempt CSRF, waive authentication or grant access. Cases are
missing_token, missing_session_token, expired_token, invalid_token, mismatched_token
or rejected. Logs include only authenticated user ID (or null), endpoint, safe
reason, error field names and eligible count. No submitted values, token/cookie,
session, password, email or payment data is logged.

New diagnostics distinguish `RCM CSRF rejected ...` from
`RCM join rejected ... reason=home_required|home_invalid_or_unavailable|home_not_eligible|relationship_invalid|form_validation`.
Wait for user661's next affected request to establish the actual live branch.
Relationship errors are labelled rather than defaulting an unchosen relationship
to Staff. A fresh RC user does not require paid/personal programme enrolment to
join; its absence is not a reason to charge or grant tokens. Invalid sessions must
sign in again. Valid selection leads to Waiting Room, whose missing006/request
schema is a separate503 prerequisite, never a payment requirement or this bare400.

## WBH NPC: facts and remaining record verification

The user identifies home IDs2 and3 as duplicate WBH NPC. Prior user-confirmed
purchase:100 tokens. No live database connection was available in this session;
associated owner/user IDs, which home holds the purchase, wallet balances,
references and dependent-record counts have NOT been independently retrieved.
Do not assume user661 owns either home or assign the100 tokens to an ID by name.

Source had no database-level normalised home-name constraint. Historical founder
and paid fulfilment were separate organisation creation paths; prior order
uniqueness was purchaser/name-key scoped. This explains how duplicate identities
could be permitted, but does not prove which transaction created IDs2 and3.
Current application checks block duplicate capture; no record was repaired,
renamed, deleted, merged, recredited or reassociated in this work.

After this commit is deployed, the existing authorised read-only investigation can
be run from the deployed Render Shell:

```sh
python scripts/rcm_live_review_readonly.py
```

It requires RENDER=true and the service's assigned DATABASE_URL; it reads no .env
or scratch credentials and imports no app/startup code. It derives expected identity
from AGENT.md, checks configured/actual driver hostname/database/login/port and
runtime database/session/effective/active role/schema/port before business queries.
It uses one REPEATABLE READ, READ ONLY transaction with a statement timeout.
No SET ROLE, schema/tracking command, app routine or financial mutation is used.
Report includes both home rows; associated users/names/emails/roles; wallets;
orders/credits and matching Paystack receipts; membership, Waiting Room and request
facts; relationship/authority records; optional subscription/grant events; user661
RC enrolment; schema/missing tables, revisions and FK dependency counts. Sensitive
provider payloads, auth URLs, passwords, CSRF tokens and stored sessions are excluded.
Name-only order matches are labelled candidates, not confirmed home associations.
Protect the output: it contains authorised user/contact and financial details.
The diagnostic is PREPARED, NOT EXECUTED here. Review returned facts before making
any statement about home-specific ownership or financial associations.

## Database uniqueness without resolving legacy records

Prepared `rcm_home_name_unique_008`, parent007.006 and007 are unchanged and still
pending approval.008 also requires explicit verified-identity/backup/catalog/SQL
approval; it has its own execution attribute guard. No migration was executed.

A plain unique index on home names cannot validate while IDs2 and3 remain.008
instead seeds a canonical name-claim table with a UNIQUE/PRIMARY KEY canonical
name. A unique legacy name maps to its existing home. A duplicate group reserves
that name with legacy_conflict=true and no canonical home ID: neither2 nor3 is
chosen or merged. Existing home rows/names and all dependent finances remain intact.
A table lock covers seed/trigger installation. Database triggers enforce unique
claims for INSERT and actual normalised-name UPDATE, including concurrent writes
and writers bypassing application checks. Claim uniqueness is index-backed rather
than relying on a SELECT/advisory-lock race. New home names cannot use a legacy
conflict name. Unchanged normalised names and unrelated existing-row updates do
not fail just because a legacy duplicate remains. A future approved duplicate
resolution must separately review the reserved conflict claim; no auto-canonical
selection or name cleanup is included.

Canonical whitespace collapses the explicit Unicode/Python whitespace set and
trims boundary whitespace; PostgreSQL18 Unicode casefold with pg_catalog.pg_unicode_fast (locale PG_UNICODE_FAST)
provides caseless matching. Requires UTF8/PG18+, checked before migration SQL.
[PostgreSQL18 string functions](https://www.postgresql.org/docs/18/functions-string.html)
document casefold and the collation's Unicode behaviour. Application prechecks
use that exact database function when installed; before008 they retain existing
Python normalisation. Race-time claim conflicts become clear name-field messages.
Only new claim metadata is seeded by the approved migration, never existing home,
wallet, payment, token policy or membership updates.

Review exact SQL in [rcm_home_name_unique_008.sql](rcm_home_name_unique_008.sql).
Execute no006/007/008, stamp, upgrade-heads or production repair at this stage.
Syntax checks only; live reproduction, record report and migration verification
remain outstanding. First month free, once-per-home50-token grant and subsequent
50-token monthly plan code are unchanged. PM/PT and unrelated HOLDs remain.
