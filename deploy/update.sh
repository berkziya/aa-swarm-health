#!/usr/bin/env bash
# Follow the main branch: pull, check, restart what changed, and go back if it fails.
# Run from a timer (see aa-update.*.example) as a user who may restart both services.
set -euo pipefail

API_UNIT=${AA_API_UNIT:-aa-api}
SCANNER_UNIT=${AA_SCANNER_UNIT:-aa-dht-daemon}
API_URL=${AA_API_URL:-http://127.0.0.1:8080/api/overview}

changed() { ! git diff --quiet "$old" "$new" -- "$@"; }

check_code() {
  python3 - server/server.py scanner/lt_scanner.py <<'PY'
import sys
for p in sys.argv[1:]:
    compile(open(p, encoding="utf-8").read(), p, "exec")
PY
}

api_ok() {
  for _ in $(seq 20); do
    sleep 1
    curl -fsS -m 5 -o /dev/null "$API_URL" 2>/dev/null && return 0
  done
  return 1
}

# Still the same process after a while, so not crashing on start
scanner_ok() {
  local pid
  sleep 2
  pid=$(systemctl show -p MainPID --value "$SCANNER_UNIT")
  sleep 25
  [ "$pid" != 0 ] && [ "$pid" = "$(systemctl show -p MainPID --value "$SCANNER_UNIT")" ]
}

apply() {
  if changed server; then sudo systemctl restart "$API_UNIT" && api_ok || return 1; fi
  if changed scanner; then sudo systemctl restart "$SCANNER_UNIT" && scanner_ok || return 1; fi
}

main() {
  cd "$(dirname "$(readlink -f "$0")")/.."
  git fetch -q origin main
  old=$(git rev-parse HEAD)
  new=$(git rev-parse origin/main)
  if [ "$old" = "$new" ] || [ "$(cat .git/rejected 2>/dev/null)" = "$new" ]; then return 0; fi
  git merge -q --ff-only "$new" # Refuses rewritten history
  local checked=0
  if check_code && checked=1 && apply; then
    echo "Updated ${old:0:7} -> ${new:0:7}"
    return 0
  fi
  echo "${new:0:7} failed, going back to ${old:0:7}" >&2
  echo "$new" > .git/rejected
  git reset -q --hard "$old"
  if [ "$checked" = 1 ]; then apply || true; fi
  return 1
}

main "$@"
exit
