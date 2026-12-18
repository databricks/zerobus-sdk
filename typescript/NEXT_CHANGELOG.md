# NEXT CHANGELOG

## Release v1.6.0

### Major Changes

### New Features and Improvements

- Errors thrown by SDK calls (createStream, createStreamWithPersonalAccessToken, ingest, flush,
  close, waitForOffset, getUnackedRecords, getUnackedBatches, recreateStream, getToken, and the
  Arrow Flight equivalents) now carry a boolean
  `isRetryable` alongside `message`, reflecting the Rust core's retryability verdict. A new
  `ZerobusSdkError` type (an `Error` with an optional `isRetryable`) declares it:
  ```typescript
  import type { ZerobusSdkError } from '@databricks/zerobus-ingest-sdk';
  try {
    await stream.flush();
  } catch (err) {
    // A rejected flush() does not confirm durability: treat these records as unconfirmed.
    if ((err as ZerobusSdkError).isRetryable) {
      // On a failed stream, replay them with sdk.recreateStream(stream). A timeout can leave
      // the stream active (see the README's Error Handling section).
    }
    throw err;
  }
  ```
  `isRetryable` is `true` for a transient failure and `false` for a terminal one, such as an
  authentication or invalid-argument error. It is `undefined` only for errors the binding raises
  before the call reaches the core (argument and payload-shape checks, or a stream that `close()`
  already released). Once a stream has failed, a later ingest on it rejects with that
  failure's error and its `isRetryable`, so don't repeat the call on that stream: after a
  transient failure, recover with `recreateStream()`; after a terminal one, fix the cause
  first. A flush timeout can also leave the stream active; do not treat records as confirmed,
  and see the README for recovery. Behavior change: cold-method errors from direct native
  `index.js` imports now carry a `ZBRETRYABLE:<0|1> ` prefix. Import from the package entry point
  for clean messages and `isRetryable`, or accept the marker in direct imports.
- Arrow Flight supports nested Arrow types using `ArrowSchemaTableProperties` with `arrowSchema`,
  an apache-arrow Schema, or `schemaIpc`, a schema-only IPC stream Buffer. Existing
  `ArrowTableProperties.schemaFields` remains available for scalar types; provide exactly
  one schema input. VARIANT uses `Struct<metadata: Binary, value: Binary>` containing
  pre-encoded bytes.
- Arrow Flight VARIANT columns can be encoded from JSON with `buildVariantColumn(jsons,
  arrowModule)` and `variantStructType(arrowModule)` (the `variant` Cargo feature;
  published binaries and `npm run build:all` include it, or `npm run build:variant` in a
  source build, which needs Rust 1.88). Each call encodes an array of JSON texts into a
  `Struct<metadata: Binary, value: Binary>` column with non-nullable children in one
  synchronous native call (roughly 2.4 µs per row for small objects, 49 µs per row for
  2.5 KB objects). A JS null or undefined row is a SQL NULL; a variant null is the JSON
  text `null` (the JS string `'null'`). Invalid JSON throws an error naming the row index. Numbers follow
  parquet-variant: integers take the narrowest of i8/i16/i32/i64, any fraction or
  exponent becomes a double — never a decimal, unlike Databricks SQL `parse_json` —
  integers outside the signed 64-bit range become doubles, and duplicate JSON object
  keys are last-wins. Pass your apache-arrow module as `arrowModule` so the column comes
  from the same copy as your own `makeData`/`RecordBatch`.
  See `examples/arrow/variant.ts`.
- Arrow Flight streams now compress IPC payloads with ZSTD by default. Leaving
  `ArrowStreamConfigurationOptions.ipcCompression` unset now means `IpcCompressionType.Zstd`
  instead of no compression. To keep sending uncompressed payloads, set it to the new
  `IpcCompressionType.None`.
- `getToken()` returns the table-scoped OAuth token the SDK uses for its streams,
  with its expiry, to authenticate Zerobus' other [API
  protocols](https://docs.databricks.com/aws/en/ingestion/zerobus-api-protocols)
  (REST, OpenTelemetry, MQTT, Kafka). Every call mints a new token.
- Added personal access token (PAT) authentication (Private Preview). PAT
  authentication for Zerobus requires server-side enablement.
  Call `createStreamWithPersonalAccessToken(tableProperties, token, options)` to
  authenticate a JSON, protobuf, or Avro stream with a Databricks PAT created with the
  `zerobus` API scope. The token stays in the native layer, never passing through a
  JavaScript callback, and the SDK never exchanges, caches, or refreshes it. Published
  binaries and `npm run build:all` include the `pat-auth` Cargo feature; enable it in a
  source build with `npm run build -- --features pat-auth`. Arrow Flight streams do not
  support PAT authentication yet. See `examples/json/pat.ts`.

- Added unary ingestion. Call `createUnaryClient(tableName, auth, options?)` to get a
  `UnaryClient` that sends each batch in one request, without opening a stream, and
  resolves once the server confirms the batch is durable. Use it for sparse traffic,
  such as a few batches per minute; use streams for continuous ingestion. `auth` sets
  exactly one of `oauth`, `headersProvider`, or `personalAccessToken` (Private Preview,
  requires the `pat-auth` Cargo feature; an empty or whitespace-only token is rejected
  at create). Rejections carry `isRetryable`, as stream errors do. See `examples/json/unary.ts`
  ([#1377](https://github.com/databricks/zerobus-sdk/issues/1377)).

- Added `ZerobusSdkOptions.producerId`, which sets a producer id: the name of
  the application or component that writes the data. The SDK sends it as a
  `producer/<id>` token in the `user-agent` header, after the SDK prefix and
  before the application name. A blank value means no producer id. The
  `ZerobusSdk` constructor trims the id, then throws if it is longer than 128
  bytes or holds a byte outside ASCII letters, digits and ``!#$%&'*+-.^_`|~/``.
  It also throws if a producer id is set and the application name is not ASCII.
  A `user-agent` from a headers provider must also be ASCII. The SDK cannot
  check it, and the server drops a non-ASCII `user-agent`. The default
  `user-agent` is unchanged.

- Behavior change (no API change): stream creation and recovery retries now wait
  `recoveryBackoffMs` plus random jitter of up to the same amount, instead of a fixed
  `recoveryBackoffMs` interval. The wait is never shorter than `recoveryBackoffMs`; with
  the default 2 s it is 2–4 s per retry. If the server rejects a stream with
  ResourceExhausted and sends a RetryInfo delay, the retry waits at least that delay,
  plus jitter. Recovery of a gRPC stream after a failure also waits once before its
  first reconnect (2–4 s by default), so streams the server drops together don't
  reconnect together. A gRPC stream that ends cleanly from the server reconnects
  immediately; an Arrow Flight rotation that winds down cleanly waits only 0–250 ms.

  With the defaults, 4 retries now wait 8–16 s in total instead of 8 s. A lost gRPC
  stream waits 10–20 s, since its first reconnect also waits. To keep the total retry
  window close to the previous one, lower `recoveryRetries`.

### Bug Fixes

- Behavior change (no API change): `flush()` and `waitForOffset()` on a failing stream now
  reject with the stream's real error instead of a generic retryable "Stream closed" error, so
  a terminal cause has `isRetryable: false`.
- Behavior change (no API change): when a replayed record fails during recovery,
  `recreateStream()` now rejects with the replacement stream's real error instead of a
  generic retryable "Stream closed" error, so a terminal cause has `isRetryable: false`. The
  Arrow Flight recovery path is fixed the same way.

- Treat OAuth token endpoint HTTP 408 and 429 as retryable. Stream creation and
  recovery honor `Retry-After` up to 60 s. Standalone token calls still make one
  attempt.
  Migration: stream creation now retries a token 408 or 429 instead of failing at
  once, and the error message now ends in "retry after N s" or "retry later";
  update code that matched the old message.
- Unknown `schemaFields` `dataType` values now fail stream creation with an
  invalid-argument error instead of silently becoming `Utf8`.
  Migration: use an `ArrowDataType` value, for example `ArrowDataType.Utf8` for a
  string column.
- A stream that authenticates with OAuth now gives up on a token request after 30
  seconds with a retryable error, even when `recoveryTimeoutMs` is longer. A token
  endpoint that never answered previously held the attempt until `recoveryTimeoutMs`
  (15 seconds by default, so the default is unaffected).
- Behavior change (no API change): `ZerobusStream.close()` now rejects with the stream's
  terminal error when a stream failure, such as a dropped connection with
  `recovery: false`, closed the stream while records were still unacknowledged. It
  resolved, so a caller that relied on `close()` to flush got no sign that the records
  were lost. As before, `close()` releases the native stream either way, so call
  `getUnackedRecords()` or `recreateStream()` before it. Arrow Flight streams already
  rejected. If your code calls `close()` after handling the stream's failure, expect
  `close()` to reject with that failure once, and make sure other cleanup still runs when
  it rejects ([#1290](https://github.com/databricks/zerobus-sdk/issues/1290)).
- `ingestRecordsOffset([])` and `ingestRecords([])` on a stream the SDK has closed or
  that failed in the background now reject, like non-empty batches do. They previously
  resolved to `null` for an empty batch even on such a stream. On an open stream an
  empty batch still resolves to `null`.
  Migration: handle the rejection even for an empty batch; on a closed stream, recreate
  the stream and retry there.
- Once a stream has failed, a later ingest on it rejects with that failure's own error,
  such as `PermissionDenied`, instead of a generic closed-stream error. Recover a
  transient failure with `recreateStream()`; fix the cause of a terminal one first.

### Documentation

- Added a stream-recovery example (`examples/json/recovery.ts`) with an `ingestWithRecovery()`
  helper that recovers a failed stream with `recreateStream()`, verified end-to-end against a
  mock gRPC server in `test/recovery.test.ts`. A thrown error with `isRetryable` false is
  terminal (fix the cause); a thrown retryable error means the batch is unconfirmed — some or
  all of it may already be durable, so re-run only if your writes are idempotent. The main
  README's Error Handling section links to it.
- Documented the GCP workspace URL and Zerobus endpoint formats. The formats for
  AWS, Azure, and GCP now live in one [connection URL
  table](https://github.com/databricks/zerobus-sdk/blob/main/README.md#1-connection-urls-and-workspace-id),
  and this SDK's README, examples, and API docs link to it instead of repeating
  cloud-specific URLs.
- The examples exit with an error naming the missing environment variable instead of
  falling back to placeholder connection values.

### Internal Changes

- Added testing-only `noTls` (`ZerobusSdkOptions`) and `noAuth` (stream options) for the Layer-1 conformance test harness. They are compiled only with the `testing` Cargo feature (`npm run build:testing`), which the release build (`npm run build:all`) does not enable, so published packages do not expose them. They disable TLS and auth and must never be used against a real endpoint.

### Breaking Changes

### Deprecations

### API Changes

- Add the `ZerobusSdkError` type, an `Error` with an optional `isRetryable: boolean`, for rejections from SDK calls.
- Added `ArrowSchemaTableProperties` and `ArrowSchemaLike`; `createArrowStream` accepts
  `ArrowTableProperties | ArrowSchemaTableProperties`. The native `ArrowTableProperties`
  gains `schemaIpc` and makes `schemaFields` optional at the binding level.
- Added `buildVariantColumn(jsons, arrowModule)` and `variantStructType(arrowModule)`
  for Arrow Flight VARIANT columns, plus the native `encodeVariantJson(jsons)` that
  returns concatenated variant metadata and value bytes with Int32Array row offsets, a
  validity bitmap, and a null count.
  All three are present only when the native binding is built with the `variant` Cargo
  feature (published packages include it).
- `IpcCompressionType` gains `None` (`-1`), which disables IPC compression.
- Add `getToken(workspaceUrl, tableName, clientId, clientSecret, workspaceId)` and
  the `OAuthToken` class (`accessToken`, `expiresAt`), which `util.inspect` prints
  with the access token redacted.
- Added `ZerobusSdk.createStreamWithPersonalAccessToken(tableProperties, token, options?)`,
  returning a `ZerobusStream`. It rejects an empty or whitespace-only token before
  connecting (Private Preview, requires the `pat-auth` Cargo feature).
- Added `ZerobusSdk.createUnaryClient(tableName, auth, options?)`, returning a
  `UnaryClient` with `ingestRecords(records)` and `ingestRecord(record)`; both resolve
  to a `UnaryIngestResult`, which has no fields yet. Adds the `UnaryClientAuth` union,
  the `OAuthCredentials` and `UnaryHeadersProvider` interfaces, and the
  `UnaryClientOptions` option type
  ([#1377](https://github.com/databricks/zerobus-sdk/issues/1377)).
- `ZerobusSdkOptions` gains `producerId`.
