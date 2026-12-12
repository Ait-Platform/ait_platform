# BOQ activity code correction

The authoritative prefix table and Foundation sequence are in AGENT.md, under
BOQ Component dropdown and activity code correction (12 December 2026). New captures use those reservations. Existing generic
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

Edit Component uses the same alphabetical dropdown as Add Component and defaults
to the saved name (custom names retain the Custom Component path). The node ID,
activity IDs and costing links remain unchanged.

New activity codes use EWK-E01, FND-F01, COL-C01, BEM-B01, SLB-S01, RTW-R01
and ROF-R01; General Works retains GEN-P03 and its P-series conventions.
Foundation reserves F01 trench excavation, F02 concrete strip foundations, F03
column bases, F04 reinforcement, F05 formwork and F06 backfilling. Further
Foundation definitions start at F07. Two-digit sequences stop at 99 for review.
The generic-code plan uses these same codes, reuses matching definitions and
rejects ambiguous/colliding or duplicate targets. Established numeric codes are
left for explicit review; this generic-only repair does not silently recode them.
All testing remains on HOLD. Neither repair path has been executed.
