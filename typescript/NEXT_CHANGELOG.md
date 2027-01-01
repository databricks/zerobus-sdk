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

- Behavior change (no API change): `ZerobusArrowStream.isClosed` is now `true` from
  the moment `close()` is called. Before, it was `false` while `close()` or any other
  call on the stream ran. From that moment, `ingestBatch()`, `flush()` and
  `waitForOffset()` reject with "Arrow stream has been closed". It is now also `true`
  for a stream that failed for good, when no other call on the stream runs
  ([#1635](https://github.com/databricks/zerobus-sdk/issues/1635)).
  Migration: `isClosed` no longer tells whether `close()` was called. A stream that
  failed for good can still be passed to `recreateArrowStream()` unless `close()` was
  called, so don't skip the recreate only because `isClosed` is `true`.

- Behavior change (no API change): `recreateStream()` and `recreateArrowStream()`
  now allow one recreate per source stream
  ([#1506](https://github.com/databricks/zerobus-sdk/issues/1506)). A second recreate
  of the same stream rejects with `isRetryable: false`. A recreate that starts while
  another runs waits for it, then rejects the same way if the first one succeeded.
  Before, each recreate replayed the same unacknowledged
  records again, so they were written twice. A recreate whose new stream fails to
  open or to take the replay can be retried; a failed replay may already have
  re-sent records, so a retry can write them twice.

  Migration: recreate the stream that `recreateStream()` or `recreateArrowStream()`
  returned instead of the original stream again.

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
- Stream creation rejects fractional, non-finite and out-of-range values for
  `maxInflightRequests` and `maxInflightBatches`. Previously, setting either limit
  to 4,294,967,297 reduced it to one. Use an integer from 1 through 4,294,967,295.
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
- A non-string `clientId` or `clientSecret` passed to `createStream`, `createArrowStream`, or
  `getToken` now fails with `clientId must be a string` or `clientSecret must be a string` and
  code `StringExpected`. The error does not echo the invalid value. Before, these calls rejected
  with the binding's `Failed to convert JavaScript value ... into rust type String` error, which
  printed the value. ([#1391](https://github.com/databricks/zerobus-sdk/issues/1391))
- Behavior change (no API change): a non-string `auth.oauth.clientId` or `auth.oauth.clientSecret`
  passed to `createUnaryClient` now fails with code `StringExpected` and
  `auth.oauth.clientId must be a string` or `auth.oauth.clientSecret must be a string`. Before, it
  failed with `GenericFailure` and `<name> must be a non-empty string`. A non-string
  `auth.personalAccessToken` keeps code `StringExpected`, and its message is now
  `auth.personalAccessToken must be a string` instead of
  `auth.personalAccessToken must be a non-empty string`. An empty string keeps
  the old error. ([#1391](https://github.com/databricks/zerobus-sdk/issues/1391))

  Migration: a caller that matched `must be a non-empty string` or `GenericFailure` for a
  non-string credential should check for code `StringExpected`. An empty credential still
  fails as before, so keep that check.

- Stream ingest calls now ingest JSON records with a non-function `constructor` field or a null
  prototype as JSON. Before, the ingest calls rejected such a record with
  `Expect value to be Function`. ([#1393](https://github.com/databricks/zerobus-sdk/issues/1393))
  A record whose class has a static `encode` that is not a function is also sent as JSON, on a
  stream and on `UnaryClient`. Before, a stream rejected it with `Expect value to be Function`
  and `UnaryClient` rejected it as a protobuf message.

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

- A source build with the `avro` feature (`npm run build:avro` or `npm run build:all`) now needs
  Rust 1.89 (was 1.88), because `avro` pulls `apache-avro` 0.23 (edition 2024, Rust 1.89). The
  published packages and a default `npm run build` (no `avro`) are unchanged.

### Deprecations

### API Changes

- `ZerobusSdkOptions` gains `producerId`.
- `ZerobusSdkError` declares the optional `code` property, for example `StringExpected` or `GenericFailure`.
- `StreamConfigurationOptions` and `ArrowStreamConfigurationOptions` gain an optional
  `createRetries?: number` field. Values outside the integer range 0–4294967295
  cause stream creation to reject with an invalid-argument error.
