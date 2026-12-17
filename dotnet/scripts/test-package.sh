#!/usr/bin/env bash
# Run after dotnet pack --output ./packages. The consumer has no project reference.
set -euo pipefail
cd "$(dirname "$0")/.."
version=$(dotnet msbuild src/Zerobus/Zerobus.csproj -getProperty:PackageVersion | tr -d '\r')
# Use an isolated cache so a previous build of the same version cannot mask defects.
scratch=$(mktemp -d)
trap 'rm -rf "$scratch"' EXIT
# Reuse the managed dependencies downloaded by dotnet pack as a local feed.
cache=$(dotnet nuget locals global-packages --list | sed 's/^[^:]*: //' | tr -d '\r')
export NUGET_PACKAGES="$scratch"
app=tests/PackageSmoke
dotnet restore "$app" --source ./packages --source "$cache" -p:ZerobusVersion="$version"
cmp "packages/Databricks.Zerobus.Ingest.Sdk.$version.nupkg" \
    "$scratch/databricks.zerobus.ingest.sdk/$version/databricks.zerobus.ingest.sdk.$version.nupkg"

if [[ "${1:-}" == "--linux-arm64" ]]; then
    # The managed package is cached from the local feed. Fetch only the runtime packs.
    dotnet publish "$app" -c Release -r linux-arm64 --self-contained true \
        -p:ZerobusVersion="$version" -o "$scratch/arm64"
    DOTNET_SYSTEM_GLOBALIZATION_INVARIANT=1 DOTNET_PROCESSOR_COUNT=2 \
        qemu-aarch64 -L /usr/aarch64-linux-gnu "$scratch/arm64/PackageSmoke"
elif [[ "${1:-}" == "--aot" ]]; then
    dotnet publish "$app" -c Release -r linux-x64 -p:PublishAot=true \
        -p:ZerobusVersion="$version" -o "$scratch/aot"
    no_grpc_proxy=localhost "$scratch/aot/PackageSmoke" --callbacks
else
    dotnet run --project "$app" -c Release --no-restore -p:ZerobusVersion="$version"
fi
