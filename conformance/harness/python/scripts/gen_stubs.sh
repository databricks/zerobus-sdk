#!/usr/bin/env bash
# Generate the contract stubs under src/zerobus_harness/_generated/ (not committed).
#
# Uses the SDK dev venv (python/.venv, from `make dev`), whose grpcio-tools is pinned by
# python/requirements-dev.lock, so the stubs match the grpcio/protobuf runtime the harness
# imports. Override the interpreter with PYTHON=... . Fails if grpcio-tools drifts from the lock.
set -euo pipefail
HARNESS="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
REPO="$(cd "$HARNESS/../../.." && pwd)"
PROTO_DIR="$REPO/conformance/harness/proto"
OUT="$HARNESS/src/zerobus_harness/_generated"
PY="${PYTHON:-$REPO/python/.venv/bin/python}"

PIN_VER="$(grep -oE '^grpcio-tools==[0-9][0-9.]*' "$REPO/python/requirements-dev.lock" | grep -oE '[0-9][0-9.]*$')"
HAVE_VER="$("$PY" -c 'from importlib.metadata import version; print(version("grpcio-tools"))')"
if [ "$PIN_VER" != "$HAVE_VER" ]; then
  echo "error: grpcio-tools $HAVE_VER in $PY != $PIN_VER pinned in python/requirements-dev.lock" >&2
  exit 1
fi

rm -f "$OUT"/*_pb2.py "$OUT"/*_pb2_grpc.py
"$PY" -m grpc_tools.protoc -I "$PROTO_DIR" --python_out="$OUT" --grpc_python_out="$OUT" test_harness.proto
# protoc emits a top-level import of the sibling module; make it package-relative.
# -i.bak is portable (BSD sed needs the suffix); remove the backup afterwards.
sed -i.bak -E "s/^import test_harness_pb2 as /from . import test_harness_pb2 as /" "$OUT/test_harness_pb2_grpc.py"
rm -f "$OUT/test_harness_pb2_grpc.py.bak"
echo "generated stubs in $OUT"
