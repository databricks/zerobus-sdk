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
- The OAuth token request of a stream or unary client, of `FederatedTokenProvider` and
  of `DefaultTokenFactory::get_token` now times out after 30 seconds with a retryable
  `TokenFetchError`; before, a token endpoint that never answered held stream creation
  or recovery until its own timeout. The SDK also no longer panics when the HTTP client
  for that request can't be built; it returns a non-retryable `InvalidStateError`
  ([#1210](https://github.com/databricks/zerobus-sdk/issues/1210)).

### Documentation

### Internal Changes

- The JNI async creates free the new native stream when they cannot box its handle for
  Java. Release a `jni/v*` build from this source before the next Java release.
- Native bindings can close a gRPC stream while in-flight operations retain it. Only teardown takes the shutdown lock.
- Added regression tests for closing an idle `MultiplexedStream` with `recovery(false)`.
  The fix for its "closed by server without errors" close failure shipped in v3.5.0
  ([#1101](https://github.com/databricks/zerobus-sdk/pull/1101)). The Arrow multiplexed
  stream was not affected; its test checks `close()` parity
  ([#1125](https://github.com/databricks/zerobus-sdk/issues/1125)).

- The JNI `isClosed` natives read the stream state with `try_read`, so Java `isClosed()`
  returns at once, and the deprecated `ingestRecord` native queues its record before it
  returns. The JNI ABI version is now 10. Release a `jni/v*` build from this source before the
  next Java release.

### Breaking Changes

- The OAuth token request of a stream or unary client, of `FederatedTokenProvider` and
  of `DefaultTokenFactory::get_token` no longer follows redirects, so the client secret
  or subject token is never re-sent to another URL. A redirect fails with a
  non-retryable `InvalidUCEndpointError` that names the `Location` target.
  `DefaultTokenFactory::get_token_with_expiry` and `fetch_uc_read_token`, which already
  refused redirects, now return `InvalidUCEndpointError` for one instead of
  `InvalidUCTokenError` ([#1210](https://github.com/databricks/zerobus-sdk/issues/1210)).
  Migration: if the workspace URL redirects, check that the target is your workspace
  URL (see ["Connection URLs and Workspace ID"](https://github.com/databricks/zerobus-sdk/blob/main/README.md#1-connection-urls-and-workspace-id)
  in the top-level README), then set the workspace URL to its base URL (without
  `/oidc/v1/token`).

### Deprecations

### API Changes

- Added the `arrow_array`, `arrow_schema` and `arrow_ipc` re-exports (behind the
  `arrow-flight` feature).
