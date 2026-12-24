# NEXT CHANGELOG

## Release v3.6.0

### Major Changes

### New Features and Improvements

### Bug Fixes

- `flush()` and `wait_for_offset()` no longer return a retryable timeout error for an
  offset that the server acknowledged just before the timeout, so a retry does not
  write the record twice. Both re-read the ACK watermark before they report the
  timeout.

- `max_inflight_requests` above 576,460,752,303,423,487 on 64-bit targets and
  `max_inflight_batches` above 2,305,843,009,213,693,951 on 64-bit targets (both lower on
  32-bit targets: 268,435,455 and 536,870,911) now fail stream creation with a
  non-retryable `InvalidArgument`. Before, a `max_inflight_requests` value up to
  1,152,921,504,606,846,975 on 64-bit targets (536,870,911 on 32-bit targets) aborted the
  process on allocation failure; a larger one, and any `max_inflight_batches` value above its
  maximum, panicked the core. A value below the maximum whose memory cannot be reserved also
  fails stream creation with a non-retryable `InvalidArgument`; on Linux, the OS can still
  kill the process later if it overcommits memory. In-flight batches allocate nothing up
  front. A multiplexed Arrow stream checks each lane's share of `max_inflight_batches` in
  `validate()`, before any lane opens.

### Documentation

### Internal Changes

### Breaking Changes

### Deprecations

### API Changes
