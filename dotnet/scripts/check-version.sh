#!/usr/bin/env bash
set -euo pipefail
cd "$(dirname "$0")/.."

version=$(dotnet msbuild src/Zerobus/Zerobus.csproj -getProperty:PackageVersion | tr -d '\r')
release_version() {
    awk '/^## Release v/ {sub(/^v/, "", $3); sub(/\r$/, "", $3); print $3; exit}' "$1"
}

expected=$(release_version NEXT_CHANGELOG.md)
# Release prep moves the notes to CHANGELOG and resets NEXT to an empty template.
if ! grep -Eq '^[^#[:space:]]' NEXT_CHANGELOG.md; then
    expected=$(release_version CHANGELOG.md)
fi
if [[ -z "$expected" || "$version" != "$expected" ]]; then
    echo "NuGet version $version differs from changelog version $expected" >&2
    exit 1
fi
echo "Changelog and NuGet version agree ($version)"
