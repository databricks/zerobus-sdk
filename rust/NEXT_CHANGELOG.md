# NEXT CHANGELOG

## Release v3.6.0

### Major Changes

### New Features and Improvements

- With the `arrow-flight` feature, the crate re-exports the Arrow crates it is built
  against as `arrow_array`, `arrow_schema` and `arrow_ipc`. Import Arrow types from
  these paths to stay on the SDK's Arrow version without an Arrow dependency of your
  own. The Arrow example now uses them
  ([#914](https://github.com/databricks/zerobus-sdk/issues/914)).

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

- The JNI async creates free the new native stream when they cannot box its handle for
  Java. Release a `jni/v*` build from this source before the next Java release.
- Native bindings can close a gRPC stream while in-flight operations retain it. Only teardown takes the shutdown lock.
- Native bindings can run the checks of `ingest_record_offset` and
  `ingest_records_offset` (open stream, record type, payload limit) at the call and
  queue the checked batch later, so a nowait ingest reports these errors
  ([#1659](https://github.com/databricks/zerobus-sdk/issues/1659)).
- Native bindings can run the payload limit check of a gRPC record or batch without
  the stream, with the same errors, so a nowait ingest reports an oversized record
  while it cannot read the stream
  ([#1653](https://github.com/databricks/zerobus-sdk/issues/1653)).

### Breaking Changes

### Deprecations

### API Changes

- Added the `arrow_array`, `arrow_schema` and `arrow_ipc` re-exports (behind the
  `arrow-flight` feature).
