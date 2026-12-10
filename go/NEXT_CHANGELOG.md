# NEXT CHANGELOG

## Release v1.10.0

### New Features and Improvements

- Configure up to n first-open retries independently of reconnect retries for
  gRPC and Arrow streams, and persistent streams (in development). Unset preserves existing
  behavior; zero fails fast.
  Before this option, the only way to stop first-open retries was to disable
  recovery, which also stops reconnects. (`RecoveryRetries = 0` means the default
  of 4 in Go, so it never limited them.)

### Deprecations

### Bug Fixes

### Documentation

### Internal Changes

### API Changes

- Added `CreateRetries *uint32` to `StreamConfigurationOptions` and
  `ArrowStreamConfigurationOptions`.
- Binary compatibility: the FFI structs `CStreamConfigurationOptions` and
  `CArrowStreamConfigurationOptions` gained `has_create_retries` and `create_retries` at
  their end. Go links the FFI archive in `go/lib/`, so use the archive shipped with this
  release. Mixing an archive from another release with this version's `ffi.go` can corrupt
  memory.
