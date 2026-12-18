#!/usr/bin/env bash
# Release check on Linux with binutils, file and LLVM installed.
set -euo pipefail
cd "$(dirname "$0")/.."
scratch=$(mktemp -d)
trap 'rm -rf "$scratch"' EXIT
unzip -q packages/*.nupkg -d "$scratch"
for tfm in net8.0 net10.0; do
    test -s "$scratch/lib/$tfm/Databricks.Zerobus.dll"
done

# Check every entry point the binding calls, including opt-in PAT and Avro.
symbols=$(sed -nE 's/.*EntryPoint = "(zerobus_[a-z0-9_]+)".*/\1/p' src/Zerobus/Native/*.cs | sort -u)
test -n "$symbols"
for rid in linux-x64 linux-arm64 linux-musl-x64 linux-musl-arm64 win-x64 osx-x64 osx-arm64; do
    dir="$scratch/runtimes/$rid/native"
    case "$rid" in
        linux-*)
            lib="$dir/libzerobus_ffi.so"
            exports=$(readelf -W --dyn-syms "$lib" | awk '$7 != "UND" {print $8}')
            case "$rid" in
                *x64) file "$lib" | grep -q 'ELF 64-bit.*x86-64' ;;
                *arm64) file "$lib" | grep -q 'ELF 64-bit.*aarch64' ;;
            esac
            ;;
        win-x64)
            lib="$dir/zerobus_ffi.dll"
            file "$lib" | grep -q 'PE32+.*x86-64'
            exports=$(llvm-readobj --coff-exports "$lib" | awk '$1 == "Name:" {print $2}')
            ;;
        osx-*)
            lib="$dir/libzerobus_ffi.dylib"
            case "$rid" in
                osx-x64) file "$lib" | grep -q 'Mach-O 64-bit.*x86_64' ;;
                osx-arm64) file "$lib" | grep -q 'Mach-O 64-bit.*arm64' ;;
            esac
            id=$(llvm-objdump --macho --dylib-id "$lib" | tail -n 1)
            if [[ "$id" != '@rpath/libzerobus_ffi.dylib' ]]; then
                echo "Unexpected install name in $rid: $id" >&2
                exit 1
            fi
            exports=$(llvm-nm --extern-only --defined-only -j "$lib" | sed 's/^_//')
            ;;
    esac
    for symbol in $symbols; do
        if ! grep -Fxq "$symbol" <<< "$exports"; then
            echo "Missing $symbol in $lib" >&2
            exit 1
        fi
    done
    echo "Verified native library and exports for $rid"
done
