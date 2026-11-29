# RCM foundation recovery - 29 November 2026

## Provenance and safe placement

Recovered `retire_02_membership.py` byte-for-byte from
`artifacts/retirement-release/migrations/versions/retire_02_membership.py`.
That release worktree is based at `c2d238820d71bfb25c3a9ffe2f0a69b2b50edf47`,
but the source file itself was untracked. This is release-worktree provenance,
not a claim that the file belongs to that Git commit.

Original bytes SHA-256:
`650dccd0493c29699450b92fe8feb888aa7cd63f9fe0e72d5b3b1ba397554506`.
LF-normalised SHA-256:
`f39617c93f62b2537d95faa918066370eead7a2d433c6d522e036f7f4055b6a4`.

The recovered file is at `migrations/retirement_sources/retire_02_membership.py`.
Its historical parent `retire_01_organisation` is absent. Putting it back into
active `versions/` would introduce an unresolved historical branch into the
platform Alembic graph. Keep it source-only, outside revision discovery. The
active graph resolves with the same 18 heads and no recovered Retirement head.
No migration upgrade/downgrade, stamping or historical replay was executed.

Compatibility is verified by the existing offline declaration-capture/model
legacy-projection parity, role seeding, owner backfill and conflict tests.
Existing Waiting Room and Stage 3 transitions retain their separate current
schema responsibilities; the historical source was not modernised or rewritten.
Local verification/provisioning tooling and source tests now read the recovered
source path explicitly. Historical release instructions are not execution approval.

## Verification baseline

- Stage 1: 8 passed; stale wording assertion now matches the existing authorised
  Create a New Home / Join an Existing Home controls.
- Stage 2: 21 passed, 8 explicitly retired legacy workflows skipped.
- Waiting Room: 21 real local PostgreSQL tests passed.
- Relationships/Staff roles: 25 real local PostgreSQL/security tests passed.
- Full-app local smoke passed: Owner/Other, discovery, home approval, multiple
  Staff roles, withdrawal, independent Resident/Family and cross-home isolation.
  The existing test guard suppressed 34 unrelated startup SQL mutations. RCM
  smoke fixtures and immutable history were rolled back, never deleted.

Total: 75 passing checks, 8 explicit legacy skips, plus the full-app smoke.
Local identity guards permit only loopback `ait_local_db`. No production record
or schema was modified and no migration was run. No remaining Stage 1-3 runtime
implementation defect was demonstrated by this baseline. Stage 4, commercial
activation and operational modules remain outside scope. Known unrelated startup
maintenance is still parked. Production deployment/schema status is not certified
by these local results.
