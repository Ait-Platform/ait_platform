# Migration 027 constraint verification correction — 11 December 2026

The migration DDL is correct. The previous execution wrapper and manual SQL
incorrectly required the total number of rows in `pg_constraint` to equal 16.
That matched local PostgreSQL 17.5, but not PostgreSQL 18 (production's recorded
version is 18.3). PostgreSQL 18 also stores NOT NULL constraints in that catalogue
as `contype='n'`:
<https://www.postgresql.org/docs/18/catalog-pg-constraint.html>.

An actual isolated local PostgreSQL 18.1 rehearsal reproduced **31** entries:

| Table | CHECK | FK | PK | UNIQUE | NOT NULL | Total |
| --- | ---: | ---: | ---: | ---: | ---: | ---: |
| protrade_boq_geometry | 4 | 4 | 1 | 1 | 10 | 20 |
| protrade_boq_geometry_cost_link | 1 | 4 | 1 | 0 | 5 | 11 |
| Total | 5 | 8 | 2 | 1 | 15 | 31 |

PostgreSQL 17.5 has the same 16 traditional constraints and 15 required columns,
but records NOT NULL through `pg_attribute.attnotnull` rather than those additional
catalogue rows. The six indexes are the same on both versions. The old verifier
therefore rejected a valid PostgreSQL 18 schema before commit. Production rollback
or its current revision has **not** been independently verified; no production
connection was made. The corrected command checks actual revision/schema state.

## Correction

Do not increase the blanket count to 31, ignore missing constraints or bypass the
guard. `migrations/sql/protrade_geometry_027_verify.sql` is now the canonical check:

- Match the exact names, types and PostgreSQL-deparsed definitions of all 16
  traditional constraints, including CHECK expressions, referenced tables/columns,
  FK deletion actions, unique keys and primary keys. Reject unexpected constraints.
- Check the exact nullability of all 16 columns: 15 required and `inherits_id`
  nullable. Missing/extra columns and relaxed nullability fail verification.
- Require validated/enforced constraints and non-deferred traditional constraints.
- On PostgreSQL 18+, require one validated/enforced NOT NULL catalogue entry for
  each required column, with the correct single-column key and no extra entries.
- Keep the existing schema, index, trigger, revision, identity, source-hash,
  configured/driver hostname and all-head migration-plan safeguards intact.

The execution wrapper runs this canonical SQL. Its source hash is pinned alongside
the unchanged migration and schema DDL hashes. The complete Render SQL and separate
verification SQL contain the identical check, enforced by tests. No new revision,
DDL changes, role changes, grants, application changes or schema repair are needed.

## Focused verification

`tests/test_protrade_geometry_027_verification.py` runs real Alembic `upgrade` from
026 using the repository revision graph and an unrelated real Alembic head
(`pm_owner_002`). It invokes the execution wrapper's actual pending/verification
functions. Only the test connection's local identity assertion and temporary
schema resolution are adapted; there is no production bypass option.

Both the existing geometry suite and the new verification suite passed:

```sh
python -m unittest tests.test_protrade_boq_geometry tests.test_protrade_geometry_027_verification -v
```

- **PostgreSQL 17.5:** 11/11 focused tests passed on localhost/ait_local_db.
- **PostgreSQL 18.1:** 11/11 focused tests passed on a separate loopback-only
  temporary cluster/database named ait_local_db, using locally installed binaries.
- The PostgreSQL 18 run reproduced the old 16-row verification failure against the
  actual 31 catalogue entries and then passed the corrected complete verifier.
- Valid upgrades verify before and after a local commit, preserve existing fixture
  records and retain the unrelated head. Savepoint rollback restores 026 and removes
  the geometry schema/revision changes.
- Missing/replaced/weaker checks, incorrect foreign keys, relaxed nullability,
  unvalidated constraints and unexpected constraints all fail. Each failed upgrade
  rolls back DDL and revision changes and preserves the unrelated head and data.
- The complete manual schema/revision/verification body, idempotent rerun and
  separate post-execution SQL pass. An injected pre-verification failure rolls
  back the entire migration/revision body.
- The production wrapper still rejects a local configured URL before connecting.
  Source hashes, Python compilation and `git diff --check` are verified.

Tests use temporary PostgreSQL schemas; trigger function references alone need
explicit temporary-schema qualification because PostgreSQL does not search
pg_temp for functions. This is a local compatibility rehearsal, not a restored
production clone. No full regression or production execution was performed.

## Corrected manual Render command

After deploying this correction, use the deployed service's same verified Render
Shell and assigned DATABASE_URL. The operator must retain a current backup and
production execution authorisation under AGENT.md:

```sh
python scripts/protrade_geometry_027_execute.py --backup-confirmed
```

The command includes preflight, transactional migration, pre-commit verification
and separate post-commit verification. If 027 is already recorded, it verifies
without applying DDL. Never stamp revisions or change roles to pass a guard.
The SQL alternative is `docs/protrade_geometry_027_render.sql`, followed by
`docs/protrade_geometry_027_verify.sql`, after the required service-host preflight.
Do not run both execution paths. Production remains unexecuted by the agent.
