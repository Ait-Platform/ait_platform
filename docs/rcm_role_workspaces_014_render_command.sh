#!/usr/bin/env bash
(
set -euo pipefail
umask 077
[ "${RENDER:-}" = true ] || { printf '%s\n' 'STOP: authenticated Render Shell/SSH required.'; exit 1; }
[ -f AGENT.md ] && [ -d migrations ] || { printf '%s\n' 'STOP: use the deployed repository root.'; exit 1; }
[ "$#" -eq 4 ] || { printf '%s\n' 'STOP: supply private backup-report path, report SHA256, dump SHA256 and reviewed deployment.'; exit 1; }
printf '%s  %s\n' '2660e9eb87eeee3d01cc682011ac878feb596436d13af7d3b2b8621b17aa7bc9' scripts/rcm_role_workspaces_review.py | sha256sum -c -
RCM014_DIR=$(mktemp -d /tmp/rcm-role-workspaces-014-XXXXXXXX)
chmod 700 "$RCM014_DIR"
chmod g-s "$RCM014_DIR"
python -u scripts/rcm_role_workspaces_review.py preflight --backup-report "$1" --backup-report-sha256 "$2" --dump-sha256 "$3" --expected-deployment "$4" --manifest "$RCM014_DIR/preflight-014.json"
printf 'Preserve the original manifest/helper/report securely over SSH: %s\n' "$RCM014_DIR"
printf '%s\n' 'READ ONLY. 014 execution remains on HOLD pending separate explicit approval.'
)
