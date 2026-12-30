# NEXT CHANGELOG

## Release v1.12.0

### New Features and Improvements

### Deprecations

### Bug Fixes

- The prebuilt Linux and Windows libraries in `lib/` no longer carry LLVM bitcode
  sections (`.llvmbc`, `.llvmcmd`). Go 1.27.4 refuses to link an archive with them, so
  `go build` failed with `disallowed LTO section ".llvmbc" in #cgo LDFLAGS`. Go 1.27.5
  accepts them again
  ([#1108](https://github.com/databricks/zerobus-sdk/issues/1108)).

### Documentation

### Internal Changes

### API Changes
