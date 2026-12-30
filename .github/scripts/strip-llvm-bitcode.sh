#!/usr/bin/env bash
# Removes the LLVM bitcode sections from each static archive given, then fails
# if any remain: .llvmbc and .llvmcmd in ELF and COFF objects, __LLVM,__bitcode
# and __LLVM,__cmdline in Mach-O objects.
#
# Rust bundles the precompiled compiler_builtins objects into every static
# library, and they carry these sections. Only LTO reads them; cgo and plain
# C/C++ links never use them. Some Go releases refuse to link an archive that
# has them (Go 1.27.4: "disallowed LTO section", or "disallowed LTO segment"
# for the Mach-O __LLVM segment), so the archives ship without them.
#
# Needs the llvm-tools rustup component.
set -euo pipefail

host=$(rustc -vV | sed -n 's/^host: //p')
sysroot=$(rustc --print sysroot)
# On Windows, rustc prints a C:\ path; Git Bash runs it in POSIX form.
if command -v cygpath >/dev/null; then sysroot=$(cygpath -u "$sysroot"); fi
bin="$sysroot/lib/rustlib/$host/bin"

for archive in "$@"; do
  # A name that an object format doesn't use matches no section there.
  "$bin/llvm-objcopy" \
    --remove-section=.llvmbc --remove-section=.llvmcmd \
    --remove-section=__LLVM,__bitcode --remove-section=__LLVM,__cmdline \
    "$archive"
  # Capture first: grep -q on a pipe can stop llvm-readobj early, and with
  # pipefail that failure would hide a match.
  sections=$("$bin/llvm-readobj" --sections --macho-segment "$archive")
  # An ELF or COFF section prints "Name: .llvmbc (...)"; a Mach-O section prints
  # "Segment: __LLVM (...)", and a Mach-O segment load command "Name: __LLVM".
  if grep -Eq '^[[:space:]]*(Name: \.llvm(bc|cmd) \(|Segment: __LLVM \(|Name: __LLVM$)' <<<"$sections"; then
    echo "$archive still has an LLVM bitcode section or __LLVM segment" >&2
    exit 1
  fi
done
