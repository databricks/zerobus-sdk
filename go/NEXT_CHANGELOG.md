# NEXT CHANGELOG

## Release v1.10.0

### New Features and Improvements

### Deprecations

### Bug Fixes

### Documentation

### Internal Changes

- Creating an SDK now checks the native library's ABI version once per process
  and fails with an error naming the expected and the actual version when the
  linked `libzerobus_ffi` is incompatible. A unit test also compares the
  compile-time size of each cgo mirror struct with the size the native library
  reports for it.

### API Changes
