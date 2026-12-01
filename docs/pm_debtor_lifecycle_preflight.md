# PM debtor lifecycle: revised read-only preflight

Run from the approved deployed Render service with its assigned DATABASE_URL:

```text
python scripts/pm_debtor_lifecycle_preflight.py --expected-commit <approved-full-commit-SHA>
```

This replaces the blanket rejection of existing UPDATE triggers with conservative
catalogue verification. It repeats identity and ancestry checks rather than trusting
a previous connection. It never loads application startup or invokes upgrade().
All database queries run in a repeatable-read, read-only transaction, rolled back
on both success and failure. No EXPLAIN ANALYZE, trial UPDATE, DDL or trigger-function
execution is used.

The reviewed repository definition is in docs/sql/pm_tenant_002.pgadmin.sql:
BEFORE INSERT OR UPDATE OF property_id, sectional_unit_id, FOR EACH ROW,
EXECUTE FUNCTION public.pm_tenant_validate_unit(). The function allows an absent
unit; otherwise it reads the unit's property FOR SHARE and raises SQLSTATE 23514
if the unit is missing or either property is absent or different, then returns NEW.

The prepared pm_debtor_lifecycle_001 backfill targets customer_code only.
PostgreSQL UPDATE OF triggers depend on columns named in SET (even if a named
column's value does not change). Neither relationship column is named here, so
this backfill does not invoke this trigger. It does not change the relationship
values or the validation function. The later customer-code guard is created after
the backfill. Inserts and relationship-column updates retain the existing safeguard.

The preflight prints pg_get_triggerdef and pg_get_functiondef from the actual
connection, verifies firing mode, timing/events, columns, function identity,
language/security/configuration and a conservative body match against the reviewed
source. It rejects unknown UPDATE triggers, generated columns, UPDATE rules,
RLS, inheritance and partitioning rather than assuming they cannot affect execution.
It also checks existing relationship consistency, migration prerequisites and target
object collisions, ownership/privileges, and projects the exact proposed codes
using SELECT to validate format, length, full-ID suffix and uniqueness. No debtor
names or code values are printed. Any mismatch stops without changing data.

The previous temporary/pasted production preflight was not found in the tracked
scripts; this is a standalone replacement for the identified migration, not an
assertion that an unseen earlier checklist was reproduced verbatim.

Verification here: Python syntax/import, offline migration planning, exact backfill-expression matching and diff whitespace checks. Production catalogue
inspection and the remaining live checks have NOT been run in this environment;
the repository definition alone is not proof of the live function. A PASS applies
only to the transaction's snapshot. Recheck immediately before any separately
approved migration, confirm recoverable backup and restored-database rehearsal,
and preserve all unrelated Alembic heads. This script grants no execution approval.
No migration was executed. RCM, Folder Management and unrelated functionality
remain on HOLD.
