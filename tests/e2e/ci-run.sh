#!/usr/bin/env bash
# Run an e2e script and, if it fails, publish the tail of its output as a GitHub
# Actions error annotation. Workflow job logs for public repositories are not
# readable without admin credentials, while annotations are publicly visible.
set -uo pipefail

name="$1"
shift
log="${RUNNER_TEMP:-/tmp}/e2e-${name//[^A-Za-z0-9_.-]/_}.log"

"$@" 2>&1 | tee "$log"
status=${PIPESTATUS[0]}
if [ "$status" -ne 0 ]; then
  message=$(tail -c 6000 "$log" | sed -e 's/%/%25/g' -e 's/\r/%0D/g' | awk 'NR > 1 { printf "%%0A" } { printf "%s", $0 }')
  echo "::error title=e2e ${name} failed::${message}"
  exit "$status"
fi