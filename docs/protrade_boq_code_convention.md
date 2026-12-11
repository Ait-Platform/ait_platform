# BOQ activity code correction

The authoritative prefix table and Foundation sequence are in AGENT.md, under
Three Workflow Corrections. New captures use those reservations. Existing generic
BOQ-STD records need this explicit data-only repair; no schema migration or Alembic
revision update is required. Production has not been contacted or changed.

From the deployed Render service shell at the reviewed commit, inspect first:

```sh
python scripts/protrade_boq_code_repair.py --plan
```

The wrapper uses only configured DATABASE_URL, verifies configured and actual
service host/login/role/schema, validates all Alembic heads and dependencies with
027 in their ancestry, and prints the proposed mappings without credentials.
Any unknown description, conflicting established code, duplicate in one component
or ambiguous Price List parent stops the repair. Review these cases rather than
relaxing verification. Existing established FND codes with a different meaning
also require review; this repair does not silently renumber established records.

After explicit production data-repair authorisation and a current backup, an
operator can run:

```sh
python scripts/protrade_boq_code_repair.py --apply --backup-confirmed
```

This is a single transactional data change with identity rechecks, table locks,
source hashes, before/after financial and geometry comparisons, and unchanged
Alembic heads. Failure rolls back. Rerunning a completed repair is a no-op. Existing
activity IDs, Item Codes, costs, rates, cost sources and measurement JSON remain
unchanged. Only generic activity codes and unambiguous Price List parent metadata
change; missing canonical reservations use the existing Unified Price List.

Alternatively, after the same successful guarded service-shell preflight, execute
[complete Render SQL](protrade_boq_code_repair_render.sql) on that verified service
connection. Do not use SET ROLE to accommodate a SQL editor identity discrepancy.
The SQL begins a transaction and commits only after preservation verification;
a failed statement aborts it: issue ROLLBACK before any retry. Use one write method.
SQL alone cannot verify the configured/driver hostname or the repository Alembic
graph, so it does not replace the wrapper preflight.

Then run [separate read-only verification SQL](protrade_boq_code_repair_verify.sql).
Compare every Alembic head against the recorded preflight; the final proposed
repair query must return zero rows. Original generic root Price List Item Codes
are intentionally retained for historical source identity.

Block, Level and Component names now open their contextual workspace with name
editing. Activity codes open the scoped segment register directly. Saved shared
lengths and activity quantities retain their existing Costing bindings. Missing
footprints are identified inline. No additional construction calculations were
introduced, and full regression remains deferred.
