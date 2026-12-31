# Resident reference migration 012 — prepared, not executed

This is a review document, not a Render Shell command. Do not paste this Markdown
into a shell. No production connection, migration, resident update or automated
test was performed while preparing this change.

`rcm_resident_reference_012` directly follows `rcm_resident_optional_011`, with no
additional dependencies. Published migrations 010 and 011 remain unchanged.
Separate verified identity, backup, reference-change preview and execution
approval are required. The revision rejects execution unless the separately
reviewed caller supplies `rcm_resident_reference_approved=True`; ordinary startup
or deployment does not supply this flag. Never use `upgrade heads` or stamping.

The current reference is a stored generated column based only on ID. A name-based
generated expression would change the reference when First Names is corrected,
so 012 converts the same column to an ordinary stored value assigned on insertion.

| Object | Approved change |
| --- | --- |
| `retirement_resident.reference` | `DROP EXPRESSION`; retain varchar(32), NOT NULL, column identity, existing unique key and indexes |
| Existing resident references | One reference-only backfill using first-name prefix and the original internal ID |
| `rcm_resident_reference(text,bigint)` | New pure formatting function |
| `rcm_resident_assign_reference()` and trigger | Assign the reference before each new resident INSERT |
| `rcm_resident_permanent_identity()` | Retain ID/home/deletion protection and also reject later reference changes |

The prefix takes the first word in First Names, uses up to its first three letters
and uppercases it. Punctuation inside that word is ignored. A shorter name uses
its available letters; a name with no letters uses RES. The suffix is the original
internal resident ID, padded to at least three digits without truncation:

- Test Person, ID 1 → TES001
- Jean, ID 2 → JEA002
- Test, ID 1000 → TES1000

After assignment, correcting First Names never recalculates the reference. IDs,
home associations, identity fields, contributions, currencies, status, revisions,
capture receipts and email receipts remain unchanged. Sequence values are not
reset. No homes, AIT identities, wallets, payments or subscriptions are created,
merged or rewritten. Existing issued documents retain their original bytes.

The migration verifies the legacy generated column and existing values, rejects
unexpected resident triggers or partial 012 functions, rejects any foreign key
that uses the display reference rather than IDs, and does not use CASCADE or
disable identity protection. The original trigger remains active during the
reference-only backfill. It then strengthens reference permanence before commit.
Non-reference resident values and existing capture/email receipt fingerprints,
ownership and constraints are compared before and after. Any difference aborts
the transaction. No identity or other private row values are printed.

Before approving execution, the activation review must independently:

1. Take and verify a fresh complete backup including the current 011 schema and
   records, following the AIT-wide identity and local-backup procedure.
2. Read current heads and prove the pending plan is exactly 012, retaining all
   unrelated heads, parent 011 and the separately applied owner-cardinality head.
3. Save a private old-reference → proposed-reference preview keyed by resident
   ID and home ID; review any short/non-letter names and all affected records.
   Keep this mapping and the original full schema/data manifest outside Git.
4. Review the exact SQL constants in the migration, verify privileges and capture
   all other original table schemas/fingerprints, relationships and financial
   balances. Require separate, explicit 012-only execution approval.
5. Execute only after approval in one caller-owned transaction, including Alembic
   tracking. Verify the reference-only transformation, unchanged IDs and all
   remaining original fingerprints before commit and independently afterward.
   Do not insert probe residents or run automated tests.

Quick Entry requires the already approved optional-resident/capture-receipt schema
011 and does not require another table. It remains usable before 012 using the
current database-generated references. The register and Quick Entry clearly
indicate that the new reference format awaits approval; existing capture remains
available. After approved 012, Add Resident and Quick Entry automatically receive
the frozen name-based database references without another application change.

Multiple-home navigation reuses the existing country/setup/membership/wallet/
subscription flow and the already established owner-cardinality architecture.
No additional multi-home migration, account duplication, automatic home creation
or import from PM is included. Each new home keeps its own once-only 50-token
grant, free first month, subsequent 50-token subscription and separate balances.
