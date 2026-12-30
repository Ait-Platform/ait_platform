# RCM activation: schema and fingerprint correction

## Confirmed source defect

The old snapshot stored only id, name, email and is_active as user data
fingerprint columns. Post-migration verification incorrectly compared that list
with every column in public.user, raising `STOP: Unexpected columns: user`.
The same mixed list also made unrelated user columns candidates for the
new-column NULL check. This was a verifier defect, not evidence of lost data.

The runner executes verification inside the external migration transaction.
A failure before commit unwinds that transaction. Actual production rollback
must nevertheless be checked against the failed run's manifest; no production
connection or rollback verification was performed by the agent.

## Read-only rollback verification first

Before redeployment, preserve the failed run's preflight.json and its originally
printed SHA256 outside Render /tmp. The file-only command
[archive helper](rcm_preserve_preflight_manifest.sh) prints a private base64 copy
and checksum; save its output privately, not in this repository.

Paste the complete [read-only rollback command](rcm_rollback_readonly_command.sh)
into the current Render Shell at the deployed repository root. It is
self-contained and needs no deployment. Supply the OLD manifest path and its
originally printed SHA256. It validates the assigned production identity,
read-only transaction, original heads, both home names/owners/100-token balances,
original recorded financial/data fingerprints, foreign keys, table set and
absence of the new subscription/name-claim functions and tables.

A PASS is scoped to the recorded baseline. Legacy manifests did not capture the
complete user schema or column type/nullability baselines. The checker reports
those limitations and current user schema metadata without claiming retrospective
proof. No password, session or token field values are read for user fingerprints.
A missing manifest, mismatched checksum or mismatched state must stop review;
do not stamp, rerun migrations or manufacture a replacement baseline as proof.
Production rollback confirmation remains pending the operator's output.

## Fresh guarded activation preparation

The refreshed [guarded activation command](rcm_activation_render_command.sh)
creates a NEW exclusive, private format_version=2 preflight manifest. It records
full schema columns and type/nullability metadata separately from selected data
fingerprint columns. Verification uses only actual schema additions for NULL
checks, checks approved nullable changes, and hashes only the selected data.

Old manifests are accepted only for read-only rollback checking. Activation and
post-activation verification require format 2 and unchanged runner, deployment,
AGENT instructions, migration/environment sources and reviewed manifest SHA256.
The original backup, identity, exact 006/007/008 plan, unrelated-head, collation,
locking, Home3-only rename, financial preservation and one-transaction safeguards
remain. Migration sources and source pins are unchanged by this correction.

Execution remains on HOLD. Do not run the activation command until rollback
output and the fresh plan have been reviewed and execution is authorised. It
contains a separate explicit operator confirmation before any database write;
choose anything else to stop after read-only preflight. Preserve the new manifest
outside /tmp before any later redeployment. No migration, stamp, production
record update or automated test was executed as part of this correction.
