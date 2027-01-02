# RCM representative scope 015 — prepared, not executed

Direct ancestry: `rcm_role_workspaces_014` → `rcm_representative_scope_015`.
No additional dependency or branch is declared. Execution requires separate
approval and a reviewed external transactional wrapper. This document is not a
Render Shell command. Do not run a generic upgrade or stamp tracking.

## Exact proposed schema

The migration's `DDL` string is the authoritative SQL. It adds only:

- `public.retirement_representative_scope`, initially empty:
  `link_id bigint` primary key referencing the existing resident-access link;
  `capacity varchar(200)` nonblank; `permissions text[]` containing one to four
  non-null allowed values; `recorded_at timestamptz` default `now()`;
  `recorded_by_user_id integer` referencing the existing AIT user.
- Allowed permissions: `financial_information`, `care_information`,
  `activities_information`, `communication`. These refer to linked residents
  only. There is no home Accounts or general staff permission.
- An immutable insert/update/delete guard: insertion requires a current approved
  Family / Representative relationship and unrevoked link in the same home.
  Updates and deletes are rejected. Changing a grant requires explicit link
  revocation and a new grant; earlier scope/history rows remain intact.

No existing table, column, constraint, trigger, sequence, request or resident
record is rewritten, removed or backfilled. Existing representative links do not
receive implied permissions. The new table has five NOT NULL columns; account
for their PostgreSQL 18 catalogue entries separately from all existing NOT NULL
OIDs and metadata. Primary key/index/FK/check/function/trigger definitions must
be checked against the actual catalogue, not inferred from an `id` column.

## Application behaviour before activation

Basic Home Administration and Staff, Resident, Visitor and Prospective Resident
reviews continue using existing storage. Saving Family / Representative grants
is blocked until the prepared scope storage and guard are available. Existing
relationships and links are preserved, but unscoped representative links expose
no private resident information through the dashboard. No operational Accounts,
care or other unfinished module is implemented in this change.

Relationship corrections retain the original request key/kind/timestamp and
append the approved relationship, actor, timestamp, verification, linked records,
capacity and permission selection to existing decision history. Blank optional
reasons receive a factual audit description to satisfy the existing nonblank
history guard. Existing granted relationships cannot be silently replaced or
revoked via a corrected request. Existing explicit withdrawal controls remain.

## Required preparation before any production execution

Follow AGENT.md's verified-identity and independent-backup protocols. Create a
fresh verified local backup, use authenticated strict-host-key SSH, pin the
deployed release and migration sources, and establish a read-only manifest of
all original schema, selected-column data, heads, functions, sequences, public
table set and PostgreSQL 18 NOT NULL records. Review current pending requests,
including user 663; no person may be automatically approved by this migration.

Prepare an external 015-only wrapper with explicit approval, canonical identity
and TLS checks, exact 014 parent and pending plan, backup integrity/freshness,
transaction/advisory/table locks, full pre-commit preservation checks, rollback
on any difference and independent read-only verification after commit. No such
execution is authorised by this implementation task. Preserve homes, all
residents and intentional edits, requests, Waiting Room records, permissions,
wallets, subscriptions, financial history and unrelated heads. Preserve prior
evidence; never replace an original baseline or rerun earlier migrations.

Syntax parsing is the only validation performed here. SQL has not been applied
to any database; live UI, email/output and post-DDL checks remain outstanding.
