#!/usr/bin/env bash
# Run on each target Mac at the exact commit being released.
set -euo pipefail
cd "$(dirname "$0")/.."
[[ $(uname -s) == Darwin ]] || { echo "Run on macOS" >&2; exit 1; }
case "$(uname -m)" in
    arm64) rid=osx-arm64 ;;
    x86_64) rid=osx-x64 ;;
    *) echo "Unsupported macOS architecture" >&2; exit 1 ;;
esac
bash build_native.sh
dotnet test tests/Zerobus.Tests -p:SkipNativeBuild=true
dotnet pack src/Zerobus/Zerobus.csproj -c Release -o ./packages -p:SkipNativeBuild=true
bash scripts/test-package.sh
cp "src/Zerobus/runtimes/$rid/native/libzerobus_ffi.dylib" "packages/libzerobus_ffi-$rid.dylib"
echo "Upload packages/libzerobus_ffi-$rid.dylib for $(git rev-parse HEAD)"
