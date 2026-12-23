# NEXT CHANGELOG

## Release v0.3.0

### New Features and Improvements

### Bug Fixes

- `Flush()` and `WaitForOffset()` no longer return a context error for an offset
  that the server acknowledged just before the deadline, so a retry does not write
  the record twice.

### Documentation

### Internal Changes

### Breaking Changes

### Deprecations

### API Changes
