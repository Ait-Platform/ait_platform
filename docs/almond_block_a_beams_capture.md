# Almond Block A beam capture (manual Render shell only)

Do not run Generate. This script only updates the existing Master Register JSON.
The script has been prepared, not executed against production.

After the commit containing the script has deployed, use the authenticated AIT
Render service shell from the deployed repository root. Keep the service-assigned
DATABASE_URL. Do not load desktop dotenv, substitute credentials, or SET ROLE.

Read-only preview (no database writes):

```sh
python scripts/almond_block_a_beams_capture.py --preview /tmp/almond-block-a-beams-preview-v3.json
```

The new plan file is created exclusively with owner-only permissions and contains
the original affected measurement register as a backup. An existing file is never
overwritten. Use a new filename for a fresh preview, and the same filename for its
execution. Preserve the plan outside the ephemeral shell if a durable preimage
backup is required. It contains measurement data; do not publish it.

Review `registered_levels` (all actual IDs, node names, Project Setup names and
registered level numbers), `ready`, `conflicts`, the 60 summary entries, dimensions,
missing fields and `masked` records. The total storey/basement counts are reported,
not used as target-selection gates. Ground/First/Second/Third Floor must each
identify one active, non-Plinth, non-Roof registered ID. Fourth Floor/Roof is not
a target, even when Project Setup has five storeys. No level is renamed, created
or reconfigured. All four floors must have 15 unique
Calc Y occurrences. Missing measurements stay blank. Missing registered column
references are explicitly listed; the user-declared beam endpoints remain stored
without inventing column records. Changed measurements, ID collisions or incorrect project/level identity stop
execution. Same-label sources without verified endpoints are preserved and
deactivated, with their dimensions omitted rather than guessed. Do not bypass these checks.

Only after reviewing a ready preview, execute manually:

```sh
python scripts/almond_block_a_beams_capture.py --execute /tmp/almond-block-a-beams-preview-v3.json
```

Execution rechecks configured and actual production connection identity, the
source/adapters fingerprint, the preview digest and live measurement fingerprint.
It locks the owned project, uses one serializable transaction and a registry
revision guard, and rolls back on any pre-commit verification failure. If the
measurements changed after preview, make a fresh preview. No partial writes occur.

The agreed arrangement explicitly supersedes all earlier beam occurrences in
Almond Block A. Preserve every source record and every existing Master ID and
its dimensions/connections. Retire/mask earlier Master applicability and create
retired masks for native occurrences not already indexed. Establish exactly 15
authoritative, active Master entries with four applicable floors each. Historical
inactive entries remain stored; they are not additional active master references.

The plan file includes `backup_registry` (the full preimage of the only database
record to be updated) and `backup_beam_register` (old Master items and native
occurrences). Existing columns, foundations and other Master items must compare
identically. No source geometry or saved costing record is written.

Reuse dimensions only through explicit endpoint relationships, never labels alone.
Compare each dimension independently on each destination floor, retaining source
provenance. If all supplied values agree, reuse that value. Conflicting/missing
values stay blank; `warnings` lists conflicting field values and sources. Independent
records are not merged. Superseded duplicate beam associations are deactivated,
not treated as a reason to reuse/merge one arbitrarily. Genuine column identity or
building-level conflicts still stop preview/capture because those are outside this
beam-only operation.

The preview explicitly reports `unique_master_references: 15`,
`applicable_occurrences: 60`, and per-level duplicate/count checks, including zero
active beams on Plinth and Fourth Floor/Roof. `ready: true` requires the complete
proposed effective schedule to pass those guards. These are previewed proposed
counts, not proof that production capture already occurred.

Success prints COMMITTED, verified 15/15/15/15 counts, zero excluded-level counts,
total 60, masks, and remaining
missing dimensions/column references. All geometry except the intended Master
index is checked unchanged before commit, including saved costing payloads. No
costing, quantities, reports, migration or financial table processing runs.
Existing costs remain unchanged until an independently requested Generate.
Do not execute the rejected v2 plan. Source/version guards reject previous plans;
a fresh v3 read-only preview must be reviewed before any future capture.

A repeated execution of the unchanged successfully applied plan is read-only and
reports ALREADY APPLIED. If that register has subsequently changed, it stops and
requires a new preview. Do not rerun merely because a shell disconnected during
commit; use the same plan to check its receipt. A missing success message alone
does not prove rollback. The script never performs a destructive restore.

Verification performed during preparation: source review and Python syntax/lint
only. No automated tests and no production execution. Unverified production
associations can still block the preview; its output is the required next evidence.
