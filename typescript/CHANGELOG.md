# Version changelog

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
- Built on Rust SDK 3.4.0. Wrapper-facing notes for that core are in
  `rust/CHANGELOG.md` and https://github.com/databricks/zerobus-sdk/releases/tag/rust/v3.4.0.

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

## Release v1.5.0

### Major Changes

### New Features and Improvements

- Add the Avro record format (Beta). Set `avroSchema` (the writer schema as a JSON
  string) on `TableProperties`, then ingest either a record object — encoded against
  the schema with `avsc` — or pre-encoded Avro bytes (a `Buffer`), through the existing
  `ingestRecordOffset` / `ingestRecordsOffset`. `avsc` is an optional dependency
  (`npm install avsc`); the pre-encoded-`Buffer` path needs no dependency. The published
  (CI-built) release binaries include Avro; a from-source `npm run build` omits it
  (`npm run build:avro` / `build:all` enable it). Feature in development.

### Bug Fixes

- Updated the native addon's transitive `rustls-webpki` to 0.103.16 and
  `webpki-roots` to 1.0.11, which stop trusting the compromised eMudhra (emSign)
  CAs.

### Documentation

- Built on Rust SDK 3.0.0. Wrapper-facing notes for that core are in
  `rust/CHANGELOG.md` and https://github.com/databricks/zerobus-sdk/releases/tag/rust/v3.0.0.
  Rust 3.0.0 breaking changes (Arrow 60 type mixing, `tonic` types leaving the
  public API, `TlsConfig`, generated gRPC types, and `EncodedBatch` storage)
  do not change the TypeScript public API.
- Document the Avro record format: README "Avro" section and `examples/avro/`.

### Internal Changes

### Breaking Changes

### Deprecations

### API Changes

- The package entry point is now `wrapper.js` / `wrapper.d.ts`, a thin JavaScript wrapper over
  the native binding that encodes Avro record objects and forwards other calls unchanged.
- `TableProperties` gains an optional `avroSchema` field (JSON string); mutually exclusive
  with `descriptorProto`.

## Release v1.4.0

### Major Changes

### New Features and Improvements

- JSON and protobuf streams now use a dedicated gRPC connection by default.
  Set `connectionPerStream: false` in `ZerobusSdkOptions` to share one HTTP/2
  connection across streams.

### Bug Fixes

### Documentation

- Built on Rust SDK 2.9.0. Wrapper-facing notes for that core are in
  `rust/CHANGELOG.md` and https://github.com/databricks/zerobus-sdk/releases/tag/rust/v2.9.0.

### Internal Changes

### Breaking Changes

### Deprecations

### API Changes

## Release v1.3.0

### Major Changes

### New Features and Improvements

- Promoted Arrow Flight ingestion to general availability across its APIs,
  documentation, and examples.

### Bug Fixes

### Documentation

- Built on Rust SDK 2.8.0. Wrapper-facing notes for that core are in
  `rust/CHANGELOG.md` and https://github.com/databricks/zerobus-sdk/releases/tag/rust/v2.8.0.

### Internal Changes

### Breaking Changes

### Deprecations

### API Changes

## Release v1.2.0

### Major Changes

### New Features and Improvements

- `ZerobusSdk` constructor now accepts an optional `options` object
  (`ZerobusSdkOptions`) as its third argument. Its `applicationName` field is
  appended to the HTTP `user-agent` header sent on every request
  (e.g. `zerobus-sdk-ts/1.2.0 my-app/1.0`), enabling server-side attribution.
  The SDK now also correctly identifies itself as `zerobus-sdk-ts` rather than
  falling back to the underlying `zerobus-sdk-rs` identifier.

### Bug Fixes

- Added published CommonJS and type declaration files for
  `@databricks/zerobus-ingest-sdk/utils/descriptor.js`, so consumers can import
  `loadDescriptorProto()` from the npm package without running TypeScript
  source files directly. The package now installs the helper's `protobufjs`
  runtime dependency automatically, and the `.js` subpath supports CommonJS,
  native Node.js ESM, and NodeNext type resolution.
- Fixed descriptor file lookup so similarly suffixed names such as
  `not_air_quality.proto` cannot be selected for `air_quality.proto`.

### Documentation

- Simplified the README quick start to install the published npm package first
  and moved clone/build instructions into a source-development path.
- Corrected README, example, and JSDoc snippets for CommonJS async entry points,
  generated Protobuf field names, variable declarations, stream recovery, and
  custom-header callbacks.
- Documented that omitted `descriptorProto` does not select JSON, that the
  inherited inflight default is 1,000,000, and that `close()` is still required
  to flush. README `main().catch` handlers now set a non-zero exit code.
  The short `recreateStream()` example closes the replacement stream in `finally`.
- Binding rustdoc for `maxInflightRequests` now matches that 1,000,000 default.

- Clarified the high-throughput ingestion pattern across the README, API reference, JSDoc
  doc comments (`ingestRecordOffset`, `ingestRecordsOffset`, `waitForOffset`, `flush`), and
  examples: ingest in a loop without waiting, then wait once on the last offset (the ack
  watermark is monotonic) or `flush()` once at the end. Added explicit warnings that calling
  `waitForOffset()` after every record collapses throughput and should be reserved for
  low-volume cases.
- Built on Rust SDK 2.7.1. Wrapper-facing notes for that core are in
  `rust/CHANGELOG.md` and https://github.com/databricks/zerobus-sdk/releases/tag/rust/v2.7.1.

### Internal Changes

- The TypeScript release workflow can optionally import laptop-built darwin `.node`
  binaries from a GitHub Release when CI has no macOS runners.
- Updated TypeScript SDK development dependencies and the NAPI Cargo lockfile to
  resolve Dependabot security alerts without changing the public SDK API.
- Builds depend on the in-tree Rust SDK via `path = "../rust/sdk"` at 2.7.1.

### Breaking Changes

### Deprecations

### API Changes

- `HeadersProvider` is the shape `createStream()` actually accepts:
  `getHeadersCallback` returning header tuples synchronously. Classes with
  async `getHeaders()` are not compatible.

## Release v1.1.0

### New Features and Improvements

- Arrow Flight ingestion promoted to Beta. Mirrors the Rust SDK 2.0
  promotion. The API is stabilising but may still change before reaching GA.
  The `arrow-flight` feature is no longer labelled experimental/unsupported
  in docs and examples.
- macOS pre-built binaries. Added `@databricks/zerobus-ingest-sdk-darwin-x64`
  and `@databricks/zerobus-ingest-sdk-darwin-arm64` to `optionalDependencies`,
  so `npm install` on Intel and Apple Silicon Macs now fetches a pre-built
  `.node` binary instead of falling back to a source build.
- `waitForOffset` precision. Replaced the `Number(bigint)` round-trip
  with napi-rs's lossless `BigInt::get_i64()`. Both gRPC and Arrow streams
  now error cleanly on offsets that exceed `i64` range instead of silently
  truncating past `2^53 - 1`.

### Bug Fixes

- Fixed bogus `apache-arrow` peer dependency. v1.0.x declared
  `apache-arrow: "^56.0.0"`, which doesn't exist on npm (56 was a Rust
  crate version copied by mistake). Corrected to `^18.0.0` to match the
  current dev dep range.

### Internal Changes

- Depends on Rust SDK 2.0.1. The wrapper now goes through
  `sdk.stream_builder()` (Rust 2.0 removed the legacy
  `create_stream_with_headers_provider` / `create_arrow_stream` /
  `ingest_record` / `ingest_records` methods). The TS-facing API is
  unchanged — the v1 deprecated `ingestRecord` / `ingestRecords` methods
  still resolve after server ack (now via `ingest_record_offset` +
  `wait_for_offset` under the hood).
- Arrow crates bumped 56.2.0 → 58.2 to match the Rust SDK 2.0
  workspace. `bytes` added so the wrapper can hand IPC payloads to
  `ingest_ipc_batch` as `Bytes`.
- `napi6` feature on `napi-rs` so `BigInt::get_i64()` is available.
- CI install step switched from `npm ci` to `npm install --no-audit
  --no-fund`. `npm ci`'s strict lockfile validation rejects
  `optionalDependencies` referencing a not-yet-published version (every
  napi-rs major-version bump hits this); `npm install` tolerates it.

## Release v1.0.2

### Bug Fixes

- Split platform-specific native binaries into separate npm packages (`@databricks/zerobus-ingest-sdk-linux-x64-gnu`, `-linux-arm64-gnu`, `-win32-x64-msvc`). npm now auto-installs only the binary matching the user's OS/arch via `optionalDependencies`, reducing download size from ~15MB to ~5MB.

## Release v1.0.1

### Bug Fixes

- Fixed npm packaging: v1.0.0 was published without the napi-rs generated `index.js` loader and `index.d.ts` type declarations, causing `MODULE_NOT_FOUND` on `require('@databricks/zerobus-ingest-sdk')`. The platform-specific native binary packages (e.g. `@databricks/zerobus-ingest-sdk-linux-x64-gnu`) were also missing from npm. This release includes all generated files and platform packages.

## Release v1.0.0

GA release of the Databricks Zerobus Ingest SDK for TypeScript.

### New Features and Improvements
- Added HTTP proxy support via standard environment variables (`grpc_proxy`, `https_proxy`, `http_proxy`), following gRPC core conventions. Proxied connections use HTTP CONNECT tunneling with end-to-end TLS. Supports `no_grpc_proxy` / `no_proxy` for bypass rules.

## Release v0.3.0

### Native Library Update

- Updated native Rust backend to v0.6.0
- Schemeless server endpoints now automatically get `https://` prepended
- All documentation and examples updated to explicitly use `https://` prefixed endpoints

## Release v0.2.0

### New Features and Improvements

- Upgraded to Rust SDK v0.4.0
- Added new offset-based ingestion APIs for better high-throughput patterns:
  - `ingestRecordOffset()` - Returns offset immediately after queuing
  - `ingestRecordsOffset()` - Batch version, returns offset immediately
  - `waitForOffset()` - Wait for specific offset to be acknowledged
- Added experimental Arrow Flight support (behind feature flag)
- Added `streamPausedMaxWaitTimeMs` configuration option
- Set user agent to identify as `zerobus-sdk-ts/0.2.0`
- Reorganized examples into `json/`, `proto/`, `arrow/` directories

### API Changes

- **New (Recommended):** `ingestRecordOffset()`, `ingestRecordsOffset()`, `waitForOffset()`
- **Deprecated:** `ingestRecord()`, `ingestRecords()` - still work but return Promise that blocks until ack
- Added `streamPausedMaxWaitTimeMs` to `StreamConfigurationOptions`
- Custom `headers_provider` now automatically includes TS SDK user agent if not specified

### Documentation

- Updated README with new APIs and deprecation notices
- Reorganized examples with separate directories for each format
- Added Arrow Flight examples (experimental)

---

## Release v0.1.0

Initial release of the Databricks Zerobus Ingest SDK for TypeScript.

### New Features and Improvements

- High-throughput data ingestion into Databricks Delta tables using native Rust implementation
- Support for JSON and Protocol Buffers serialization formats
- OAuth 2.0 client credentials authentication
- Batch ingestion API with `ingestRecords()` for higher throughput
- Type widening support for flexible record input:
  - JSON mode: Accept objects (auto-stringify) or strings (pre-serialized)
  - Protocol Buffers mode: Accept Message objects (auto-serialize) or Buffers (pre-serialized)
- Stream recovery mechanisms with `getUnackedRecords()` and `getUnackedBatches()`
- Automatic retry and recovery for transient failures
- Protocol Buffer descriptor utilities with `loadDescriptorProto()`
- Cross-platform support (Linux, macOS, Windows)

### API Changes

- Added `ZerobusSdk` class for creating ingestion streams
- Added `ZerobusStream` class for managing stateful gRPC streams
- Added `createStream()` method with optional `headers_provider` parameter
- Added `ingestRecord()` method accepting Buffer, string, or object types
- Added `ingestRecords()` method for batch ingestion
- Added `getUnackedRecords()` and `getUnackedBatches()` for recovery
- Added `TableProperties` interface for table configuration
- Added `StreamConfigurationOptions` interface with `recordType` parameter
- Added `RecordType` enum with `Json` and `Proto` values
- Added `HeadersProvider` interface for custom authentication
- Support for Node.js >= 16

### Documentation

- Comprehensive README with quick start guide
- Protocol Buffer setup instructions
- Type mapping guide (Delta ↔ Proto)
- API reference documentation
- Examples for JSON and Protocol Buffers ingestion
