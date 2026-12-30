# Read the old manifest only; copy the output somewhere PRIVATE outside Render.
# This does not query or change the database.
(
set -euo pipefail
printf 'Failed-run manifest path: '
IFS= read -r OLD_MANIFEST </dev/tty
python - "$OLD_MANIFEST" <<'RCM_ARCHIVE'
import base64,hashlib,pathlib,sys
raw=pathlib.Path(sys.argv[1]).read_bytes()
print('SHA256:',hashlib.sha256(raw).hexdigest())
print('BEGIN_PRIVATE_RCM_PREFLIGHT_BASE64')
encoded=base64.b64encode(raw).decode()
for start in range(0,len(encoded),100):print(encoded[start:start+100])
print('END_PRIVATE_RCM_PREFLIGHT_BASE64')
RCM_ARCHIVE
)
