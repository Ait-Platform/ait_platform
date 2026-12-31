# RCM resident optional-details 011 - executable preparation review

Documentation only. Never paste this Markdown into Render Shell.
The raw executable is rcm_resident_optional_011_render_command.sh. It embeds
its helper and needs no separate helper installation or deployment. The deployed
migration/environment/identity-helper source must match pinned reviewed hashes.

The direct parent must be rcm_resident_register_010, with no extra dependencies.
The exact pending plan must contain only rcm_resident_optional_011. Complete
current heads are compared with the earlier supplied read-only head report,
allowing only the approved 008 -> 009 -> 010 advancement before 011. Unrelated
heads, including the separate owner-cardinality head, are preserved. Unexpected
precision_005 or any other head difference stops review; never stamp or change
the baseline to make it pass. Applied 010 and prior 009 remain ancestors after 011.

The helper accepts a completed Render export or the reviewed independent local
archive. The standalone command is populated with the user-confirmed local
backup ait_platform_db_20261231T055004104671Z.dump, completed
2026-12-31T07:53:22+02:00, SHA256
3a3d092788a14404bf9a0a4ad9629f55cfde43410fd861d2c85978e322374de7,
status VERIFIED_ARCHIVE_NOT_RESTORE_TESTED. It records that verification was
user-reported and no restoration test occurred. Render cannot independently
read or rehash a PC-local archive. Preserve the local dump and verification files.
A fresh manifest binds source, reference, timestamp, SHA256 and status; it never
accepts a changed archive merely because its filename resembles a backup.
Verified configured/driver/runtime database identity precedes all business reads.
Read-only preflight creates a fresh exclusive 0600 011-specific format4 manifest,
including actual current schema/data fingerprints and the exact reviewed SQL.
Keep the completed backup, manifest and printed SHA256 outside Render /tmp.

Preflight identifies these changes explicitly:

- Make surname, demographic_digest, sex, admission_date, monthly_contribution and
  contribution_currency nullable, preserving every existing value/default/type.
- Replace ck_rcm_resident_name to permit absent surname but retain required names.
- Replace ck_rcm_resident_identity_pair to allow a document type without a number
  while retaining ciphertext/digest/last-four consistency.
- Add ck_rcm_resident_contribution_currency: a supplied amount requires a currency.
- Replace unique uq_rcm_resident_demographic with non-unique
  ix_rcm_resident_demographic, retaining unique document identity protection.
- Create retirement_resident_capture with a unique request key, operator/home
  FKs and a composite same-home resident FK for duplicate-submit protection.

The script pauses for explicit APPLY_RCM_RESIDENT_OPTIONAL_011_ONLY after
separate execution approval. Enter without that phrase stops after preflight.
Only rcm_resident_optional_approved is set. No blanket upgrade, prerequisite
replay, app startup, SQL data repair or revision stamping is performed.

Execution repeats source/deployment/helper hashes, exact plan, schema and data
checks under bounded locks. Resident DDL, new capture table and tracking changes
use one externally owned transaction. Existing residents and email history may
already be populated: their original rows must match exactly. All original home,
user, relationship, wallet, payment, subscription and pricing snapshots are also
preserved. Only the declared resident schema differences are allowed; permanent
references, identity uniqueness, keys, other checks/indexes/triggers remain.

Pre-commit and fresh independent read-only post-checks confirm exact heads,
column nullability, revised validated checks, index replacement and empty capture
receipt table with the reviewed primary key, FK set and defaults. No test/probe
rows are inserted. Concurrent genuine live edits/capture cause a stop for review,
not permission to delete records, reset balances, rerun or stamp. Commit-time
uncertainty must be investigated read-only before any retry.

No production query, backup, migration, stamp or automated test was executed by
the agent. Python/embedded-Python and Bash syntax/source-integrity checks only.
Live confirmation of 010, no unexpected heads and preservation requires the
operator's guarded output. All unrelated HOLDs remain unchanged.

## PostgreSQL 18 constraint verification correction

The original 011 DDL is unchanged. The verifier now maps pg_constraint entries
to their columns, permits only the six approved NOT NULL catalogue removals,
and validates the capture table's five NOT NULL constraints in addition to its
one primary key and three foreign keys. All other metadata remains exact.
The original failed-attempt format3 manifest is retained solely as evidence;
use the separate read-only rollback command before any further execution review.
Future execution requires a fresh reviewed format4 manifest and separate approval.
On an execution error, the wrapper checks the original preflight state read-only
and stops; it does not run final-011 verification against a rolled-back state.
Actual production rollback and exact constraint confirmation remain pending.

Before deploying corrected scripts, copy the original preflight-011.json and
original extracted review.py to verified private durable storage, validate the
manifest SHA256 and the helper hash against runner_sha256, and verify the copied
bytes. Do not push a replacement instance before receiving the preservation
receipt. The rollback reader accepts that preserved directory as an argument:

    bash docs/rcm_resident_optional_011_rollback_verify.sh /private-durable-path/incident-011

This command is read-only against the database; it neither retries 011 nor stamps
tracking. Do not use public static/upload storage for unencrypted evidence.
