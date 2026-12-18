# NEXT CHANGELOG

## Release v3.5.0

### Major Changes

### New Features and Improvements

- Added `stats()` to `ZerobusStream`, `ZerobusArrowStream` and `PersistentStream`. It returns a
  `StreamStats` snapshot of records in flight, the last acknowledged offset, the number of
  successful automatic reconnects, and the most recent error (`LastStreamError`). The accessor
  reads atomic counters and does not wait on the stream's tasks. Multiplexed streams do not
  expose these counters. `LastStreamError::grpc_code()` and `retry_delay()` return the gRPC status
  code and the server's `RetryInfo` delay of the last error, as `None` when the error has none.
  `ZerobusError::grpc_status()` and `GrpcStatus::retry_delay()` are new public accessors. A
  server close that ends a stream with recovery off is recorded, rotations included. The retry
  delay is the server's hint, not the SDK's wait. For a server `InvalidArgument` that ends a gRPC
  stream, `last_error.error` keeps the original status while the terminal error that `flush`
  returns is `InvalidArgument`; a waiter that wakes just before it is published can still see
  the original.
  `stats_reader()` returns a `StreamStatsReader`, a cloneable handle that
  reads the same counters without borrowing the stream, for callers that cannot hold the stream.
  `LastStreamError` carries the typed `ZerobusError` in its `error` field, alongside the message.

### Bug Fixes

- Native bindings can close a gRPC stream while in-flight operations retain it. Only teardown takes the shutdown lock.

### Documentation

### Internal Changes

- Added opt-in, process-wide stream counters for native bindings.

- Added a wrapper-only shared-reference close path for Arrow streams.

- Added wrapper-only admission hooks for Arrow flush and close.
- Preserve C Data shutdown when Arrow recreation shares foreign-backed batches.

### Breaking Changes

### Deprecations

### API Changes
