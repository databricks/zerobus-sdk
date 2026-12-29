# NEXT CHANGELOG

## Release v3.6.0

### Major Changes

### New Features and Improvements

### Bug Fixes

- Behavior change (no API change): builders now reject 0 with a non-retryable
  `InvalidArgument` error that names the setting
  ([#1514](https://github.com/databricks/zerobus-sdk/issues/1514),
  [#1378](https://github.com/databricks/zerobus-sdk/issues/1378)). The stream
  and persistent stream builders reject a zero `max_inflight_requests`,
  `server_lack_of_ack_timeout_ms` and `max_ingest_payload_bytes`. The unary
  client builder rejects a zero `server_lack_of_ack_timeout_ms` and
  `max_ingest_payload_bytes`. Arrow Flight streams reject a zero
  `server_lack_of_ack_timeout_ms`. None of these values could work: with
  `max_inflight_requests(0)` the first ingest waited until the stream closed,
  a zero timeout failed every attempt after all retries, and a zero payload
  limit failed every non-empty call. Migration: set each of these to at
  least 1.
- `ZerobusStream::close()` called again after an earlier `close()` was cancelled
  while teardown ran now resumes that teardown and returns its flush result. It used
  to flush again or return `Ok(())` at once, even with records still unacknowledged.

### Documentation

### Internal Changes

- Native bindings can close a gRPC stream while in-flight operations retain it. Only teardown takes the shutdown lock.

### Breaking Changes

### Deprecations

### API Changes
