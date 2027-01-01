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
