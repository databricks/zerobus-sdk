# NEXT CHANGELOG

## Release v3.5.0

### Major Changes

### New Features and Improvements

### Bug Fixes

- `flush()` and `wait_for_offset()` no longer return a retryable timeout error for an
  offset that the server acknowledged just before the timeout, so a retry does not
  write the record twice. Both re-read the ACK watermark before they report the
  timeout.

### Documentation

### Internal Changes

### Breaking Changes

### Deprecations

### API Changes
