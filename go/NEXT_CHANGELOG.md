# NEXT CHANGELOG

## Release v1.10.0

### New Features and Improvements

### Deprecations

### Bug Fixes

### Documentation

### Internal Changes

- Update the result and headers mirrors for native ABI 5; no API or behavior
  change.
- Update the gRPC options mirror for the payload-limit fields, and the Arrow
  options mirror for dictionary handling and its constants. Add the
  `ZEROBUS_ARROW_COMPRESSION_GRPC_ZSTD` define; no API or behavior change.

- Tracks the FFI's growable `CStreamConfigurationOptions` and
  `CArrowStreamConfigurationOptions`: the cgo mirrors set `struct_size` and
  pass their in-flight counts as `uint64_t`. The SDK expects native ABI version
  4. No API or behavior change.
- Creating an SDK now checks the native library's ABI version once per process
  and fails with an error naming the expected and the actual version when the
  linked `libzerobus_ffi` is incompatible. A unit test also compares the
  compile-time size of each cgo mirror struct with the size the native library
  reports for it.

### API Changes
