#!/usr/bin/env bash
# Something outside the job can hold a just-linked binary mapped; retry builds, never tests.
set -uo pipefail

only_lnk1105_failures() {
  # Cargo colors the error label and separator separately; count uncolored diagnostics.
  awk '
    {
      gsub(/\033\[[0-9;]*m/, "")
      if (/fatal error LNK1105/) lnk1105++
      if (/error: linking with/) linking++
      if (/error: could not compile/) compilation++
      if (/error: failed to run custom build command/) build_script++
    }
    END {
      exit !(lnk1105 >= 1 && linking >= 1 && compilation == linking &&
             lnk1105 >= linking && build_script == 0)
    }
  ' "$1"
}

if [ "$#" -eq 0 ]; then
  echo "Usage: $0 <build command> [args...]" >&2
  exit 2
fi

log="$(mktemp)" || exit 1
trap 'rm -f "$log"' EXIT

for attempt in 1 2 3; do
  "$@" 2>&1 | tee "$log"
  status=${PIPESTATUS[0]}
  if [ "$status" -eq 0 ]; then
    exit 0
  fi
  if [ "$attempt" -eq 3 ] || ! only_lnk1105_failures "$log"; then
    exit "$status"
  fi
  echo "::warning::link.exe failed with LNK1105 (attempt $attempt of 3); retrying build"
  sleep 5
done
