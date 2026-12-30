#!/usr/bin/env bash
# Removes the LLVM bitcode sections (.llvmbc, .llvmcmd) from each static archive
# given, then fails if any remain.
#
# Rust bundles the precompiled compiler_builtins objects into every static
# library, and they carry these sections. Only LTO reads them; cgo and plain
# C/C++ links never use them. Some Go releases refuse to link an archive that
# has them (Go 1.27.4: "disallowed LTO section"), so the archives ship without
# them.
#
# Needs the llvm-tools rustup component.
set -euo pipefail

host=$(rustc -vV | sed -n 's/^host: //p')
sysroot=$(rustc --print sysroot)
# On Windows, rustc prints a C:\ path; Git Bash runs it in POSIX form.
if command -v cygpath >/dev/null; then sysroot=$(cygpath -u "$sysroot"); fi
bin="$sysroot/lib/rustlib/$host/bin"

for archive in "$@"; do
  "$bin/llvm-objcopy" --remove-section=.llvmbc --remove-section=.llvmcmd "$archive"
  # Capture first: grep -q on a pipe can stop llvm-readobj early, and with
  # pipefail that failure would hide a match.
  sections=$("$bin/llvm-readobj" --sections "$archive")
  if grep -Eq '^[[:space:]]*Name: \.llvm(bc|cmd) \(' <<<"$sections"; then
    echo "$archive still has an LLVM bitcode section (.llvmbc or .llvmcmd)" >&2
    exit 1
  fi
done
