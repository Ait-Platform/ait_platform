# RCM role workspaces 014 — schema and activation review

PREPARED ONLY. Direct parent: `rcm_home_administration_013`. No additional
migration dependencies or branches. Do not execute, stamp, restore or run
`upgrade heads` from this implementation task.

The exact proposed SQL is the `DDL` constant in
`migrations/versions/rcm_role_workspaces_014.py`. The migration refuses execution
before any database operation unless a separately approved operational runner
sets `rcm_role_workspaces_approved=True` on an online external transaction.
No application model automatically creates these new tables.

## Exact changes

1. Replace only `ck_retirement_relationship_kind` and
   `retirement_join_request_relationship_kind_check` to add `prospective_resident`
   and `visitor` to the three existing kinds. No existing relationship/request
   value, user identity, permission or association is backfilled.
2. Extend the existing directed request record with nullable `decision`,
   `reviewed_at`, `reviewed_by_user_id`, plus `review_history jsonb NOT NULL DEFAULT
   '[]'` and `revision integer NOT NULL DEFAULT 0`. Checks validate decision values,
   paired review metadata and history length/revision. An identity/history trigger
   preserves the original home/person/kind/request date, blocks deletion and
   permits exactly one appended audit event/revision per deliberate decision.
   Existing home-wide association-review history remains untouched and is used
   as the legacy display fallback. New decisions are per relationship and home.
3. Create `retirement_staff`: permanent bigint ID, home, staff name, optional
   job title/contact details/registered AIT User ID, Active/Inactive status,
   unique capture UUID, revision and timestamp/actor audit fields. Home/user is
   unique when a user is linked. A name is not a user identity or access grant.
   The identity trigger blocks deletes and changing home/creation identity.
   Staff status does not grant or revoke operational duties; those remain explicit.
4. Create `retirement_resident_access_link`: permanent ID, home, existing resident,
   approved relationship and grant/revocation actors/dates. Composite resident/home
   FK prevents cross-home links. A scope trigger validates the current approved
   home membership and Resident/Family relationship and serialises each
   relationship's links. Resident links exactly one existing resident; Family may
   link several. Revocation retains historical links, and relationship withdrawal
   immediately removes access through the retrieval predicate. No resident or AIT
   account is created or reassociated by linking.
5. Add only the specified table keys/checks/FKs/indexes, three history/scope
   functions/triggers and two serial sequences. Existing NOT NULL constraints,
   pricing, countries/currencies, wallets, token events, subscriptions, resident
   references/contributions and all unrelated tables/heads must remain unchanged.

## Approval and authority behaviour

Administrator review is scoped by authenticated current home authority. Neither
submitted user/home IDs nor selected dashboard roles grant permission. Both
existing directed requests and genuine legacy pending memberships are retrieved.
An explicit legacy review may materialise that real membership's original request
in the existing Waiting Room/direct-request structures; it never infers a request
from a display name, session or missing record. The original member state and
request date are retained in append-only decision/authority history. Previously
denied/disabled membership requires explicit reconsideration. Prior legacy role
fields are recorded before a deliberate approval normalises association-only
membership; no background conversion occurs.

Approval uses the existing relationship and staff-duty mutation service within
one caller-owned transaction. Declining one request does not decline other kinds
or homes. A decline cannot silently revoke an already granted relationship;
existing explicit withdrawal controls remain available. Staff duties are assigned
only to Staff, and selected resident links come only from that home's register.
One AIT user may have independent legitimate roles and permissions across homes.

Operator/home authority and legal entity/director records remain distinct.
Staff capture links existing AIT IDs from saved associations or Staff requests for
this home (or its owner), without creating accounts or granting access. It cannot
be used to enumerate unrelated global AIT identities.
No joining, non-operator dashboard or general-information action calls token
allocation, Paystack, subscription enrolment or billing.

## Read-only production findings during implementation

Canonical production identity and TLS were verified before a targeted read-only
request check. The named applicant exists and has one Waiting Room record and
saved Resident requests for both named homes, with no memberships yet approved.
No recreation or production repair was performed. The new register retrieves
those exact saved requests; no person/home identifiers are hardcoded in routes,
permissions or migration SQL. Request state may legitimately change before a
future migration, so take a fresh preservation snapshot rather than requiring
these findings or any table to remain empty.

## Future guarded activation — separate approval required

Follow AGENT.md's AIT-wide verified identity, independent local backup and strictly
host-key-pinned SSH procedure. Prepare a new **014-only** runner; do not retarget or
rerun historical 013 execution commands or reuse its old preflight as current proof.

* Create and independently verify a fresh complete custom-format local backup
  with `docs/ait_production_local_backup.ps1`; masked credential prompt only.
  Keep archive, SHA256/report securely outside Git. Archive readability does not
  establish successful restoration; no restore is authorised.
* Confirm deployment/source/helper pins, canonical configured/runtime database
  identity/role/schema/TLS, active 013 ancestry and exact pending plan `[014]`.
  Capture every current head; no unrelated upgrade, reconciliation or precision
  migration is included. Confirm exact old checks and absent new objects/columns.
* Read-only preflight must include all homes, residents/contributions/references,
  user identities, memberships, relationship/duty/event records, **all pending
  directed requests and Waiting Room records**, legacy review history, financial
  receipts/payments, wallets/subscriptions and existing staff/legal-entity records.
  Never infer preservation from an old zero count. Capture full schema separately
  from the exact original columns used for row fingerprints; newly added request
  defaults are excluded only from the original-column data projection.
* Record PostgreSQL 18 `pg_constraint.contype='n'` NOT NULL records explicitly.
  All old records remain byte-for-byte equivalent in the approved catalogue
  projection; the new request/table NOT NULL records are a separate allowed delta.
  Review new check/FK/trigger/function/index definitions, owners/ACLs/collations,
  incoming dependencies and both new and original sequence ownership/state.
* Preserve the original manifest, helper, reviewed schema delta, private preview,
  backup report and checksums securely outside Git/public uploads via SSH before
  any instance-replacing deployment. Report and obtain explicit 014-only approval.
* On approval, repeat identity/source/backup/plan/original-state checks under
  bounded locks, execute only 014 in one external transaction, verify exact schema,
  original data and all heads before commit, then independently verify read-only.
  The migration itself checks original-column fingerprints and old NOT NULL
  records, but is not a replacement for that full outer guard.

Any unexpected difference stops and rolls back. Do not repair, stamp, delete,
replace the original baseline or retry automatically to force a pass. No migrations
were executed by this implementation. Automated testing, Accounts, Accommodation,
PM and ProTrade remain on HOLD. Live browser approval/capture/navigation/security
verification remains separate from syntax parsing.

## Guarded preparation results — 1 January 2027

Prepared `scripts/rcm_role_workspaces_review.py`, the separately gated
`scripts/rcm_role_workspaces_execute.py` and the code-only read-only entry command
`docs/rcm_role_workspaces_014_render_command.sh`. Python/shell syntax and the source
contract were reviewed. No scratch schema, probe records, migration or automated
test was used to exercise the future DDL; post-DDL verification remains an actual
execution-time gate, not a claim that migration execution has already passed.

Fresh independent local backup:
`ait_platform_db_20270101T134634643218Z.dump`, completed
2027-01-01T13:51:22.502478+00:00, 15,708,861 bytes, SHA256
`d4974df24b0a29f6ac73123cb121b65e729ddb81d567d7897dbcff15aa25566c`.
Catalogue, full archive readability, identity/TLS/client compatibility and all
21 archived heads were verified, then archive/sidecar/report and archived heads
were independently checked again. Status VERIFIED_ARCHIVE_NOT_RESTORE_TESTED;
no restoration was performed. Archive and sidecars are privately outside Git.

Authenticated strict-host-key SSH preflight verified deployment 8280bd9a,
canonical configured/runtime database identity and TLS in REPEATABLE READ READ ONLY.
The only pending step is 013 -> 014. Unrelated heads remain unchanged; no precision
branch is included. Original source, data/schema, function and sequence snapshots
include four homes, 41 residents, four wallets, three subscriptions, both saved
pending requests and the Waiting Room record. Current snapshot has 25 protected
tables and 12 RCM sequences. PostgreSQL 18 preservation includes 143 NOT NULL
records in those protected tables plus the full 1,741-record public NOT NULL
catalogue, including constraint OIDs. No historical empty-table assumption is used.

Original pre-deployment manifest SHA256:
`49d3e074eb0236d5442f5ebc9f7faf1f1236aa976cab4b022ae76bb8a8e3a693`.
The original helper/report and manifest are securely retained under the local
AIT-Database-Backups/rcm014-preflight-20270101T135508Z directory. Read-only wrapper
review against that original passed without setting the execution-approval flag.
The wrapper requires the reviewed manifest hash, exact helper/source/deployment,
backup evidence and explicit APPROVED_RCM_ROLE_WORKSPACES_014_ONLY approval before
it can enter a write transaction. It then rechecks originals under bounded locks,
uses only 014, verifies exact schema/original data and heads before commit, and
requires independent read-only post-verification. Unexpected differences stop.

The PM/Bridge commit changes deployment/documentation pins. Preserve this original
pre-deployment evidence unchanged and repeat source-bound preflight on the final
deployed commit before execution approval. Compare the new snapshot against all
original data/schema/function/sequence/NOT NULL preservation records; do not accept
an unrelated change or overwrite the original baseline to force a pass. Keep the
release-bound manifest as separate evidence, securely outside Git. No migration,
stamp, restore or automated testing is authorised by this preparation.

## Verifier projection correction and schema audit - 1 January 2027

The earlier execution request stopped before any migration. The prepared CHECK
plan verifier incorrectly projected `id` from retirement_join_request, whose
primary key is composite and whose schema has no id column. The user separately
authorised review/application of that correction and another read-only preflight;
014 execution is again explicitly on HOLD pending separate approval.

Applied exactly one source line: `SELECT id FROM ONLY ...` becomes
`SELECT 1 FROM ONLY ...` in the CHECK-expression branch of `parsed_expression`.
The predicate, `IS NOT FALSE`, EXPLAIN-without-ANALYZE options and full expected/
actual plan comparison are unchanged. Row qualification/existence semantics are
preserved; no identifier value is used by this verifier. This is a catalogue
expression-plan comparison, not a request to fetch record IDs. All column/key/
FK/ownership/trigger/function/NOT NULL/fingerprint/head/transaction guards remain.

Corrected wrapper SHA256:
`3ac2f018188fcb973e5715ac2f744f422449efca7462ff955b354c6108a3d6f3`.
Migration 014 SQL and preflight helper remain unchanged. Old reviewed wrapper and
all original/stopped-attempt evidence are retained separately, not overwritten.

Authenticated strict-host-key SSH, canonical database identity/TLS and a READ ONLY
catalogue/query-compilation review confirmed the actual request columns and
compiled 20 existing CHECK expressions plus eight default expressions across
requests, relationships, homes and residents. PostgreSQL 18 catalogue fields,
original function/sequence/NOT NULL records and the exact 013-to-014 plan were
reviewed; sequence state was checked unchanged after compilation. EXPLAIN plans
were not executed; no nextval invocation, scratch objects, probe records, DDL or
automated tests were used. An initial audit session produced no result; its output
and resource diagnostics were retained. The cause of that session end is unknown;
no OOM kill was reported. The narrower unbuffered catalogue audit passed. Full
fingerprint revalidation remains mandatory in the release-bound preflight.

Remaining verifier queries were checked for table/column assumptions: existing
row fingerprints use catalogue-derived quoted columns; sequence queries use the
real sequence fields; catalogue lookups use the verified PostgreSQL 18 fields;
new staff/link id fields and request review columns are mapped to the unchanged
014 DDL and are used only after migration in post-schema verification. No other
identifier defect was identified. Future-only expressions cannot be exercised
against absent columns without DDL; their live checks remain execution-time gates.

Rehashed the same verified archive/sidecar and original approved release manifest.
Both match the checksums recorded above. After the correction/documentation push,
repeat source-bound preflight on the exact corrected release, preserve its manifest
as separate evidence, and compare all original schema/data/functions/sequences/
NOT NULL records with the original release manifest. Do not replace a baseline or
silently accept activity/data differences to force a pass. Confirm 013 active,
014 pending and unrelated heads unchanged. Only report readiness after that full
preflight and the corrected wrapper's read-only review pass. No migration execution,
restore, automated tests or production record repair is authorised in this task.
