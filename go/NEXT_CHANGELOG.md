# NEXT CHANGELOG

## Release v1.12.0

### New Features and Improvements

### Deprecations

### Bug Fixes

- The prebuilt libraries in `lib/` no longer carry LLVM bitcode sections (`.llvmbc`
  and `.llvmcmd` on Linux and Windows, `__LLVM,__bitcode` and `__LLVM,__cmdline` on
  macOS). Go 1.27.4 refuses to link an archive with them, so `go build` failed with
  `disallowed LTO section ".llvmbc" in #cgo LDFLAGS`
  ([#1108](https://github.com/databricks/zerobus-sdk/issues/1108)).

### Documentation

### Internal Changes

### API Changes
