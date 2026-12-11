# NEXT CHANGELOG

## Release v1.10.0

### New Features and Improvements

### Deprecations

### Bug Fixes

### Documentation

### Internal Changes

- Tracks the FFI's growable `CStreamConfigurationOptions`: the cgo mirror sets
  `struct_size`, passes `max_inflight_requests` as `uint64_t`, reads the
  defaults through the out-param `zerobus_get_default_config`, and expects
  native ABI version 2. No API or behavior change.
- Creating an SDK now checks the native library's ABI version once per process
  and fails with an error naming the expected and the actual version when the
  linked `libzerobus_ffi` is incompatible. A unit test also compares the
  compile-time size of each cgo mirror struct with the size the native library
  reports for it.

### API Changes
