# NEXT CHANGELOG

## Release v1.7.0

### Major Changes

### New Features and Improvements

- Behavior change (no API change): a gRPC `FailedPrecondition` rejection is now
  non-retryable. Stream creation fails after one attempt, a lost stream is not
  reconnected, and a `UnaryClient` `ingestRecord()` or `ingestRecords()` call is
  not retried, when the server answers with `FailedPrecondition` ("the system
  is not in a state required for the operation's execution"), for example when
  ingestion is blocked for the workspace. The status stops recovery where the
  SDK classifies it as a stream error; the one unchanged exception is an error
  trailer answering a gRPC rotation's graceful close, still treated as a clean
  end. Reconnecting cannot change that state, so retrying only delayed the same
  failure while records stayed unacknowledged.

  Callers who relied on the automatic retries for this status now get the error
  at once. Correct the failed condition before reopening the stream or calling
  again.

- Added `ZerobusSdkOptions.producerId`, which sets a producer id: the name of
  the application or component that writes the data. The SDK sends it as a
  `producer/<id>` token in the `user-agent` header, after the SDK prefix and
  before the application name. A blank value means no producer id. The
  `ZerobusSdk` constructor trims the id, then throws if it is longer than 128
  bytes or holds a byte outside ASCII letters, digits and ``!#$%&'*+-.^_`|~/``.
  It also throws if a producer id is set and the application name is not ASCII.
  A `user-agent` from a headers provider must be ASCII: the SDK does not
  check it, and the server drops a non-ASCII `user-agent`. The default
  `user-agent` is unchanged.

- `StreamConfigurationOptions` and `ArrowStreamConfigurationOptions` gain
  `createRetries`, which sets the number of retries of the first open of the stream
  independently of recovery. An explicit value retries the first open up to that many
  times even when `recovery` is false, while reconnects of a lost stream still follow
  `recoveryRetries` when recovery is enabled. Previously, turning off first-open retries
  meant `recoveryRetries: 0` (which also removes reconnect retries) or `recovery: false`
  (no reconnects). Leaving `createRetries` unset keeps the current behavior: the first
  open follows `recoveryRetries` when `recovery` is true and makes a single attempt
  when it is false. The value must be an integer from 0 to 4294967295 inclusive;
  otherwise the create call rejects with an invalid-argument error. It applies to
  `createStream`, `createStreamWithPersonalAccessToken`, and `createArrowStream`, and to
  the matching `recreate*` calls.

- `createStream()` now accepts an async `getHeadersCallback`: a returned Promise is
  awaited, and its headers are used.

### Bug Fixes

- Each OAuth token request now times out after 30 seconds with a `ZerobusSdkError`
  with `isRetryable: true`; before, a token endpoint that never answered held stream
  creation or recovery until its own timeout
  ([#1210](https://github.com/databricks/zerobus-sdk/issues/1210)).

- Creating a stream or a unary client with a custom `headersProvider` no longer
  leaks memory for its header names on every create. Each distinct header name is
  now stored once for the life of the process
  ([#1392](https://github.com/databricks/zerobus-sdk/issues/1392)).
- Behavior change (no API change): stream creation now rejects with a non-retryable
  error when `StreamConfigurationOptions` sets `maxInflightRequests: 0` or
  `serverLackOfAckTimeoutMs: 0`, or when `ArrowStreamConfigurationOptions` sets
  `serverLackOfAckTimeoutMs: 0`. Before, a zero in-flight limit made the first ingest
  wait until the stream closed, and a zero timeout failed every attempt. Migration:
  use a value of at least 1.

- A `getHeadersCallback` passed to `createStream()` that throws, rejects, or returns
  (or resolves to) a value other than `[name, value]` string pairs no longer ends the
  Node process. Now `createStream()` rejects: with `Headers callback failed: <message>`
  and the thrown value as `cause` if the callback throws or rejects, and with an error
  that names `headersProvider.getHeadersCallback` if it returns a wrong value or is not
  a function.
- `flush()` and `waitForOffset()` no longer reject with a retryable timeout error for
  an offset that the server acknowledged just before the timeout, so a retry does not
  write the record twice.
- When a stream creation or recovery attempt times out on a connection that had
  already opened a stream before the attempt started, the next attempt now uses a
  new connection. Previously every retry reused the same connection, so when a
  connection stopped responding without closing, each attempt waited its full
  `recoveryTimeoutMs` and stream creation failed after all retries. A connection
  that is still being set up, or that only came up during the attempt, is kept,
  so a slow dial can finish on a later attempt.

- A `maxInflightRequests` value whose memory cannot be reserved now makes stream creation
  reject with a non-retryable error. On 32-bit targets, so do `maxInflightRequests` above
  268,435,455 and `maxInflightBatches` above 536,870,911. Before, a value whose memory could
  not be reserved crashed the process. On 32-bit targets, a `maxInflightRequests` value above
  536,870,911, and any `maxInflightBatches` value above its maximum, made stream creation
  reject with a generic panic error.

### Documentation

- Corrected the Avro value conventions in the README and `examples/avro/README.md`: a plain
  `number` that isn't a safe integer is rejected with an error on a `long` (and on
  `timestamp-micros`), not silently truncated — use a `BigInt`. Also noted that a `Date` carries
  only millisecond resolution on `timestamp-micros` / `local-timestamp-micros`; pass a `BigInt` of
  microseconds for sub-millisecond precision.
- Documented that union branch selection for an untagged scalar is implementation-defined and
  differs across SDKs (when no two branches take the same JS type, pick the branch with the JS
  type — `5` for `int`, `5n` for `long`; otherwise the wrapped form applies to every branch,
  though a logical branch isn't counted in that decision and can force an `ambiguous conversion`),
  in `examples/avro/README.md`. The pre-encoded datum contract was already documented there.
- Documented the `applicationName` option of the `ZerobusSdk` constructor in a README section,
  and `examples/json/single.ts` now sets it: the SDK appends it to the `user-agent` header, for
  example `zerobus-sdk-ts/<version> my-app/1.0`. A test checks the header the server receives
  ([#383](https://github.com/databricks/zerobus-sdk/issues/383)).

### Internal Changes

- The native binding takes its Arrow crates from the Rust SDK's re-exports instead of
  pinning `arrow-array`, `arrow-schema` and `arrow-ipc` itself, so it always builds against
  the SDK's Arrow version. The SDK's `arrow-flight` feature still enables the IPC `lz4` and
  `zstd` codecs. `parquet-variant` stays pinned to the SDK's Arrow major
  ([#1654](https://github.com/databricks/zerobus-sdk/issues/1654)).

### Breaking Changes

- The OAuth token request no longer follows redirects, so the client secret is never
  re-sent to another URL. A redirect now fails with a `ZerobusSdkError` with
  `isRetryable: false` that names the redirect target
  ([#1210](https://github.com/databricks/zerobus-sdk/issues/1210)).
  Migration: if the workspace URL redirects, check that the target is your workspace
  URL (see ["Connection URLs and Workspace ID"](https://github.com/databricks/zerobus-sdk/blob/main/README.md#1-connection-urls-and-workspace-id)
  in the top-level README), then set the workspace URL to its base URL (without
  `/oidc/v1/token`).
- A source build with the `avro` feature (`npm run build:avro` or `npm run build:all`) now needs
  Rust 1.89 (was 1.88), because `avro` pulls `apache-avro` 0.23 (edition 2024, Rust 1.89). The
  published packages and a default `npm run build` (no `avro`) are unchanged.

### Deprecations

### API Changes

- `ZerobusSdkOptions` gains `producerId`.
- `StreamConfigurationOptions` and `ArrowStreamConfigurationOptions` gain an optional
  `createRetries?: number` field. Values outside the integer range 0–4294967295
  cause stream creation to reject with an invalid-argument error.
