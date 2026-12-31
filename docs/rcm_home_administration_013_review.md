# RCM Home Administration 013 — preparation and approval review

Status: PREPARED ONLY. No database connection, backup, preflight, migration,
stamping, restore or automated test has been performed for this change.

## Scope and ancestry

`migrations/versions/rcm_home_administration_013.py` has revision
`rcm_home_administration_013`, direct parent `rcm_resident_reference_012`, and no
extra dependency or branch. Keep 012/011 and all unrelated heads unchanged.
Do not use `upgrade heads`, startup migration, offline SQL replay or stamping.
The migration refuses execution unless an approved outer runner explicitly sets
`rcm_home_administration_approved=True` and supplies an online PostgreSQL transaction.
That flag is a fail-closed guard, not authorisation to execute this preparation.

No existing value is backfilled or inferred. In particular, do not interpret an
AIT administrator as a legal director, operating entity or property owner.
No PM/ProTrade entity is imported. No tokens, subscription dates, wallets,
resident references, ownership or permission records are changed by migration 013.

## Exact schema changes

The migration's `DDL` constant is the complete proposed SQL for review.

* Create `retirement_operating_entity`: bigint serial ID; immutable registry
  manager user ID; optional name, entity type and registration number;
  registration country; generated normalised registration key; positive revision;
  creation/update timestamps and actor IDs. At least one legal detail is required
  to create an entity; no entity is required to save a home. Types: NPC, Private
  Company, Sole Proprietor, Partnership, Trust, Other. Unique nonblank registration
  is scoped by manager and registration country, not by home. Existing entities
  can be deliberately reused across that administrator's homes. Manager is a
  catalogue custodian, not legal ownership or permission to another home.
* Create `retirement_entity_director`: bigint serial ID; immutable entity FK;
  full name and generated `rcm_home_name_key(text)` using reviewed 008 normalisation
  and deterministic `C` comparison; capacity; optional telephone/email; revision,
  creation/update actors/timestamps and removal actor/timestamp. Unique active
  entity/name/capacity. Capacity: Director, Proprietor, Trustee, Member, Other.
  Remove withdraws the current entry and retains its historical record. Removed
  rows cannot be edited or resurrected; editing a name never changes its ID.
* Add four **nullable, no-default** columns to `retirement_organisation`:
  `operating_entity_id bigint`, `property_tenure varchar(32)`, `property_owners text`,
  `property_ownership_details text`. Add entity FK; optional tenure check
  (Owned, Leased, Other); 2,000/4,000-character optional text checks; partial
  non-null entity index. No existing home is automatically linked to an entity.
* Add manager index, partial unique registration and active-director indexes,
  two identity/history functions and two BEFORE UPDATE OR DELETE triggers on the
  **new tables only**, two serial sequences and PostgreSQL's associated keys,
  defaults, FK/check/NOT NULL records. No existing trigger/function is replaced.

Property owners are descriptive legal ownership records for the selected home,
separate from operating entities and access grants. An entity may be progressively
captured and have zero, one or more directors. There is no three-director save
requirement or claim of statutory compliance.

## Application permissions and saved-value handling

Home dropdown choices are retrieved from existing authorised dashboard contexts;
selection is revalidated and redirects to the complete home dashboard. Every
operational endpoint retains its own authority gate. Home register and mutations
use current administrator authority; session home IDs never grant access.

The entity catalogue is scoped to the authenticated registry manager. An existing
home administrator may retrieve an already-linked entity from another manager,
but cannot edit it or attach unrelated entities from that user's catalogue.
Shared entity Edit is explicit and version checked. Reusing an entity ignores
unsolicited replacement details. Director changes check home authority, the exact
saved home/entity link, manager authority, entity revision and director revision.
No director name/email is matched to an AIT identity; no access is granted.

Basic home details remain usable while 013 is pending. New advanced fields are
disabled until schema availability is verified; forged advanced capture while
pending is rejected rather than silently discarded. Country is prepopulated from
saved context and remains editable. Existing contribution currencies/amounts are
not converted when country changes. Editing never calls subscription enrolment;
new home creation uses existing founder, wallet and idempotent 007 enrolment in
one transaction. Per-home complimentary/monthly policy is unchanged.

## Backup and read-only preflight — before requesting execution approval

Follow AGENT.md's AIT Production Database — Verified Identity and Migration
Protocol. A separately reviewed, 013-only standalone runner is required before
execution; the previous 012 runner must not be retargeted or reused unchanged.
This document is a review plan, not a Render Shell command.

1. Create a **fresh** complete local production backup using
   `docs/ait_production_local_backup.ps1`, its masked credential prompt, compatible
   PostgreSQL clients and configured production identity/TLS checks. Keep `.dump`,
   `.sha256` and `.verification.json` securely outside Git. Independently rehash
   all evidence; verify archive catalogue, full readability and archived heads.
   Record the backup reference and displayed completion timestamp. Status is
   `VERIFIED_ARCHIVE_NOT_RESTORE_TESTED` unless a separately authorised isolated
   restoration has actually been performed. An older verified backup is not
   proof of current-state preservation. Never log credentials or use clipboard
   contents in command arguments. Uploaded files/cluster roles are excluded.
2. Use the existing dedicated authenticated SSH connection with strict pinned
   host-key checking. Confirm service/deployment and reviewed source hashes before
   connecting to the database. Verify configured and runtime identity against
   AGENT.md's canonical policy; check database, login/effective/active role, schema,
   port, replication role and TLS. Stop on a mismatch. Do not start the app to
   perform preflight or run startup migrations.
3. In a REPEATABLE READ READ ONLY transaction, record all Alembic heads and confirm
   exact pending ancestry/plan `012 -> 013`, with no other revision. Confirm 013
   tables/columns/functions do not already exist and 008 normaliser is the reviewed
   immutable function. Capture the complete catalogue separately from selected
   original-column data fingerprints. Include table/column types, defaults,
   identity/generated metadata, owners, keys, foreign keys, indexes, triggers,
   function bodies, ACLs, incoming dependencies and sequence state. PostgreSQL 18
   `pg_constraint.contype='n'` NOT NULL records must be preserved explicitly.
4. Capture all original RCM tables plus relevant user/association records and all
   wallets, subscription/token events, registration orders, credits/payments,
   audit/capture/email history and resident references. Fingerprint original home
   columns separately: 013 adds only four NULL columns. Do not compare a projected
   data selection against a full schema, omit unknown schema differences, or
   treat new catalogue records as old data changes. New table/sequence/index/
   function/trigger objects must match the reviewed SQL exactly, not a broad
   name-prefix allowlist. Existing sequences must not advance during activation.
5. Save the original preflight manifest, helper and source pins, reviewed schema
   delta, heads, backup report and SHA256 receipts privately **outside Git and
   public static/uploads**. Retrieve and verify them over authenticated SSH before
   an instance-changing deployment. Preserve originals; never replace the baseline
   to force a pass. Report results and await explicit **013-only** execution approval.

## Approved execution and post-verification contract (not authorised now)

The future reviewed runner must revalidate identity, source/deployment pins,
backup evidence, original preflight hash, exact plan and all preservation records
under bounded locks, then run **only 013** in one externally owned transaction.
The migration itself checks absent objects/direct-parent tracking, uses five-second
lock and sixty-second statement limits, locks protected tables for its original
value snapshot, hashes original columns before/after, requires the two new tables
empty and every new home value NULL. The outer guard must compare exact schema
changes and sequence states (including PG18 NOT NULL catalogue behaviour), check
all original fingerprints, and assert tracking changed only from 012 to 013
before commit. No test/probe residents, edits, subscriptions or payments.

Any unexpected change means rollback and stop, preserving original evidence and
the failed attempt receipts. Do not retry automatically, stamp revisions or repair
records. After commit, independently repeat read-only identity/heads/schema/data/
sequence verification and preserve receipts privately. Only report successful
activation after both verifications pass. Home/entity/director browser review is
separate and remains outstanding; syntax checks cannot establish live behaviour.

Automated testing, Accommodation, PM, ProTrade and all unrelated HOLDs remain.
