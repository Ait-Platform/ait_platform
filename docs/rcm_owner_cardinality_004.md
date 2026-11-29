# RCM owner cardinality - focused forward recovery

> Production status - 29 November 2026: the user confirms owner004 then
> commercial003 committed in one transaction, with all preservation checks passed.
> Paystack live mode and credential presence are confirmed. **Do not rerun either
> migration or the old execution block.** Preparation commands below are historical;
> live payment/activation verification still requires separate authorisation.


Historical preparation record (29 November 2026), superseded by the production completion above.

## Confirmed cause and exact object identification

The production preflight found a unique key on exactly
`public.retirement_organisation.owner_user_id`. It enforces at most one home per
owner, contradicting the current model and separate home commercial accounts.
The current model has no owner uniqueness. Earlier local-only owner transition
work did not remove the production restriction and must not be repurposed for
production or replay historical schema migrations.

The reported STOP did not include a constraint/index name. Its production name is
therefore **not yet confirmed**. PostgreSQL's usual generated constraint name is
`retirement_organisation_owner_user_id_key`, reproduced in the local legacy
fixture, but this is not proof of its production name.

The new preflight queries `pg_index`, `pg_constraint`, `pg_attribute` and
`pg_get_indexdef`/`pg_get_constraintdef` and prints:

- Exact index name/OID, full definition and validity.
- Exact owning UNIQUE constraint name/OID, if constraint-backed.
- Predicate/expression and replica-identity status.
- The single actual object proposed for removal.

The migration uses the same catalog discovery, not guessed names or blanket
index deletion. It requires exactly one valid, ready, non-primary unique key
whose sole key column is owner_user_id. Partial/expression/replica-identity keys,
multiple candidates, missing keys and incoming foreign-key dependencies stop for
review. Included non-key columns do not conceal owner uniqueness.

## Focused migration

`rcm_owner_cardinality_004`, parent `rcm_policy_storage_001`.
Explicit approval attribute: `rcm_owner_cardinality_approved=True`.

It verifies the home primary key, integer NOT NULL owner, validated owner foreign
key to the shared user identity and effective table ownership/ALTER authority.
Inside the caller's transaction it acquires a bounded ACCESS EXCLUSIVE lock,
snapshots home rows, columns, constraints and indexes, then removes only the
identified owner UNIQUE constraint or standalone index using RESTRICT. It never
uses CASCADE or changes a row, owner foreign key, NOT NULL requirement, ID, name,
sequence, membership, token parameter or country price.

Post-checks require identical row count/digest and column definitions, with all
other constraints/indexes unchanged and no remaining direct owner unique key.
Failure raises for complete transactional rollback. Downgrade is refused because
reinstating uniqueness can invalidate legitimate multi-home registrations.

## Reconciled sequence - keep published 003 unchanged

Both revisions are siblings of the applied policy-storage parent. Their numerical
suffixes reflect publication order, not execution order. The exact proposed order
is:

1. `rcm_owner_cardinality_004` - remove the obsolete restriction only.
2. `rcm_commercial_payment_003` - create the three home commercial/payment tables.

Do not alter published 003's parent or guards. Its existing physical uniqueness
check still requires step 1 to have succeeded. Future authorised execution must
explicitly target the two revisions in order on the same connection and within
one outer transaction, with both approval attributes. Do not use upgrade heads,
apply superseded 002, include global_pricing_review_001, stamp revisions or replay
retire_01/retire_02 sources.

If H is the recorded head set, final expected heads are:
`(H - {rcm_policy_storage_001}) | {rcm_owner_cardinality_004, rcm_commercial_payment_003}`.
All unrelated heads are preserved. Two RCM sibling heads are intentional; no
extra merge migration is necessary for this focused correction. Any already
applied/partial state must be reviewed rather than silently replayed.

## Revised read-only Render preflight

After the focused commit is deployed, run from the repository root:

```
python scripts/rcm_commercial_preflight.py --expected-commit <approved-full-commit-SHA>
```

The release response supplies the exact SHA. The command uses Render's assigned
DATABASE_URL and independently checks the recorded host, driver host, database,
session login, effective/active role, schema, port and deployed SHA. IP differences
remain informational. A PostgreSQL REPEATABLE READ READ ONLY transaction is
mandatory; there is no apply branch or migration command.

It identifies the actual legacy key; checks ALTER authority, safe removal and
all existing 003 schema/permission prerequisites; verifies all-head ancestry and
exact two-step plans; rejects existing payment tables/002; excludes Global Pricing
from the plan; and rechecks 194 subject46 price records, ZA R150 and token policy
v4/110 initial tokens/monthly minimum20 with history fingerprints. It prints the
heads to preserve and expected final heads. No price or setting is rewritten.

Current recoverable backup/PITR confirmation and explicit approval for **both**
revisions are still required before any execution. The preflight does not confirm
backup freshness, perform restoration, initiate checkout or certify live payment.

## Verification

Tests run only on verified loopback PostgreSQL temporary tables. Coverage includes
actual constraint-backed and standalone-index removal, retained lookup indexes,
foreign-key enforcement, existing home preservation, one owner with two verified
110-token home wallets, unchanged token policy/history, no operational membership,
blocked partial/dependent keys, approval gating and rollback of owner removal plus
commercial table creation together. Published commercial003 source stays intact.
