#!/usr/bin/env bash
# Something outside the job can hold a just-linked binary mapped; retry builds, never tests.
set -uo pipefail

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
  if [ "$attempt" -eq 3 ] || ! grep -qF 'fatal error LNK1105' "$log"; then
    exit "$status"
  fi
  echo "::warning::link.exe failed with LNK1105 (attempt $attempt of 3); retrying build"
  sleep 5
done
