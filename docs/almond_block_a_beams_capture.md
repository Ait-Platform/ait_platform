# Almond Block A beam capture (manual Render shell only)

Do not run Generate. This script only updates the existing Master Register JSON.
The script has been prepared, not executed against production.

After the commit containing the script has deployed, use the authenticated AIT
Render service shell from the deployed repository root. Keep the service-assigned
DATABASE_URL. Do not load desktop dotenv, substitute credentials, or SET ROLE.

Read-only preview (no database writes):

```sh
python scripts/almond_block_a_beams_capture.py --preview /tmp/almond-block-a-beams-preview-v2.json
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
without inventing column records. A matching text reference without verified
endpoints, independent duplicate sources, changed measurements or incorrect
project/level identity stops execution. Do not bypass these checks.

Only after reviewing a ready preview, execute manually:

```sh
python scripts/almond_block_a_beams_capture.py --execute /tmp/almond-block-a-beams-preview-v2.json
```

Execution rechecks configured and actual production connection identity, the
source/adapters fingerprint, the preview digest and live measurement fingerprint.
It locks the owned project, uses one serializable transaction and a registry
revision guard, and rolls back on any pre-commit verification failure. If the
measurements changed after preview, make a fresh preview. No partial writes occur.

It reuses existing source IDs and Master owners where relationships are verified.
Independent level-specific owners are not merged. New user-declared connections
are grouped across missing floors with separate per-level dimension overrides.
Superseded sources are masked, never deleted. Requested beam references are
excluded from levels outside GF/FF/Second/Third, including Plinth/Roof. No saved
source dimensions or independent overrides are copied over another source.

Success prints COMMITTED, verified 15/15/15/15 counts, total 60, masks, and remaining
missing dimensions/column references. All geometry except the intended Master
index is checked unchanged before commit, including saved costing payloads. No
costing, quantities, reports, migration or financial table processing runs.
Existing costs remain unchanged until an independently requested Generate.

A repeated execution of the unchanged successfully applied plan is read-only and
reports ALREADY APPLIED. If that register has subsequently changed, it stops and
requires a new preview. Do not rerun merely because a shell disconnected during
commit; use the same plan to check its receipt. A missing success message alone
does not prove rollback. The script never performs a destructive restore.

Verification performed during preparation: source review and Python syntax/lint
only. No automated tests and no production execution. Unverified production
associations can still block the preview; its output is the required next evidence.
