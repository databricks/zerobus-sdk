# NEXT CHANGELOG

## Release v0.2.0

### New Features and Improvements

- JSON and protobuf streams now use a dedicated gRPC connection by default.
  Call `ZerobusSdk.CreateBuilder().ConnectionPerStream(false)` to share one
  HTTP/2 connection across streams.
- `ZerobusSdk.GetToken` returns the table-scoped OAuth token the SDK uses for its
  streams, with its expiry, to authenticate Zerobus' other [API
  protocols](https://docs.databricks.com/aws/en/ingestion/zerobus-api-protocols)
  (REST, OpenTelemetry, MQTT, Kafka). Every call mints a new token.
- Added personal access token (PAT) authentication (Private Preview). PAT
  authentication for Zerobus requires server-side enablement. Pass a Databricks
  PAT created with the `zerobus` API scope to the new `*WithPersonalAccessToken`
  stream factories. The token is sent as a bearer token and is never logged or
  included in error messages. It cannot be refreshed, so an expired or revoked
  token fails stream creation or recovery with a non-retryable
  `ZerobusException`. Uses the FFI's new `zerobus_sdk_create_stream_with_pat` and
  `zerobus_sdk_create_stream_with_pat_async` entry points. See the new
  `examples/JsonPat` example.

- Behavior change (no API change): stream creation and recovery retries now wait
  `RecoveryBackoffMs` plus random jitter of up to the same amount, instead of a fixed
  `RecoveryBackoffMs` interval. The wait is never shorter than `RecoveryBackoffMs`; with
  the default 2 s it is 2–4 s per retry. If the server rejects a stream with
  ResourceExhausted and sends a RetryInfo delay, the retry waits at least that delay,
  plus jitter. Recovery of a gRPC stream after a failure also waits once before its
  first reconnect (2–4 s by default), so streams the server drops together don't
  reconnect together. A gRPC stream that ends cleanly from the server reconnects
  immediately; an Arrow Flight rotation that winds down cleanly waits only 0–250 ms.

  With the defaults, 4 retries now wait 8–16 s in total instead of 8 s. A lost gRPC
  stream waits 10–20 s, since its first reconnect also waits. To keep the total retry
  window close to the previous one, lower `RecoveryRetries`.

### Deprecations

### Bug Fixes

- Fixed a use-after-free in which a custom `IHeadersProvider` could be freed
  while the Rust core was still inside a `GetHeaders()` call into it during
  connection recovery. Provider ownership is now handed to the FFI via the new
  `free_user_data` destroy callback, which releases the provider's `GCHandle`
  only after any in-flight `GetHeaders()` has returned; the stream no longer
  frees the handle on dispose. This applies to both the synchronous
  (`CreateStreamWithHeadersProvider`) and asynchronous
  (`CreateStreamWithHeadersProviderAsync`) creation paths. Tracks the FFI
  signature change to `zerobus_sdk_create_stream_with_headers_provider` and
  `zerobus_sdk_create_stream_with_headers_provider_async`. No public API change.
- Asynchronous stream creation (`CreateStreamAsync`,
  `CreateStreamWithHeadersProviderAsync` and the new
  `CreateStreamWithPersonalAccessTokenAsync`) no longer leaks the completion
  callback's `GCHandle` when the native call throws before scheduling, for
  example `EntryPointNotFoundException` from a stale native library.

### Documentation

- Corrected installation and source-build prerequisites, separated JSON and
  protobuf stream examples, and added a runnable generated-message example.
- Documented the asynchronous ingestion model across the README, XML docs, and
  examples: ingest records in a loop, then call `Flush()` once instead of waiting
  for each record. `WaitForOffset()` is now presented as a targeted wait for a
  specific offset.
- Documented that `GetUnackedRecords()` can fail while the stream is still
  active after a flush timeout, and stopped reporting success after ingest
  failures. Pointed CONTRIBUTING at `src/Zerobus/Native/`.
- Documented the GCP workspace URL and Zerobus endpoint formats. The formats for
  AWS, Azure, and GCP now live in one [connection URL
  table](https://github.com/databricks/zerobus-sdk/blob/main/README.md#1-connection-urls-and-workspace-id),
  and this SDK's README and API docs link to it instead of repeating cloud-specific
  URLs.

### Internal Changes

- Made the .NET release workflow build-only, consistent with the other SDKs. It now packs the NuGet package and uploads it as an artifact; publishing and the GitHub Release happen downstream.
- Pin the full NuGet restore graph with `packages.lock.json` and fail CI restore when the lock files are stale (`RestoreLockedMode`).

### API Changes

- Added static `ZerobusSdk.GetToken(string workspaceUrl, string tableName, string clientId, string clientSecret, string workspaceId)`
  and the `OAuthToken` class (`AccessToken`, `ExpiresAt`). Tracks the new FFI
  functions `zerobus_get_token` and `zerobus_free_token`.
- Added `ZerobusSdk.CreateStreamWithPersonalAccessToken`,
  `CreateJsonStreamWithPersonalAccessToken`, and
  `CreateProtoStreamWithPersonalAccessToken`, each with an `Async` variant
  (Private Preview). They throw `ArgumentNullException` for a `null` token and a
  non-retryable `ZerobusException` for an empty one.
