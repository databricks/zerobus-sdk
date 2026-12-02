# NEXT CHANGELOG

## Release v3.3.0

### Major Changes

### New Features and Improvements

- Added personal access token (PAT) authentication (Private Preview) behind the new
  opt-in `pat-auth` feature. PAT authentication for Zerobus requires server-side
  enablement and is not available for Arrow Flight streams yet. Call
  `.personal_access_token(token)` on `StreamBuilder` or `PersistentStreamBuilder` to
  authenticate with a Databricks PAT created with the `zerobus` API scope. The SDK
  sends the token as given and never refreshes it, and never includes it in `Debug`
  output. An authentication rejection while creating the stream fails immediately
  instead of spending the one-shot credential-refresh retry.
- Added a unary ingestion client for sparse traffic:
  `ZerobusSdk::unary_client_builder()` builds a `UnaryClient` whose
  `ingest_records()` sends one batch per `InsertRecords` call and returns once it
  is durable. JSON only. Retries are on by default, so a batch can be written
  twice after a timeout; `.recovery(false)` sends each batch at most once. Retries
  wait `recovery_backoff_ms` plus jitter, and at least the server's `RetryInfo`
  delay after a `ResourceExhausted` rejection, as stream retries do.
- Added `schema::fetch_uc_table_schema`, which fetches a table's schema from the
  Unity Catalog REST API (`GET /api/2.1/unity-catalog/tables/{table}`) with a
  bearer token and returns a `UcTableSchema`, and `schema::fetch_uc_read_token`,
  which mints that token from client credentials, limited to reading the one
  table. Both take a `SchemaFetchOptions` (a 30-second timeout per request by
  default), require an `https` workspace URL, and reject invalid input before
  sending anything. Feed the schema into the existing `descriptor_from_uc_schema`
  (dynamic protobuf) or `arrow_schema_from_uc_schema` (Arrow Flight) to resolve a
  table's schema at runtime without pre-generating a `.proto` file. See the new
  `proto_dynamic_uc_schema` example.

### Bug Fixes

### Documentation

- Documented the unary client in the Rust README, with a usage section, API
  reference entries, and a runnable example (`examples/json/unary.rs`).

### Internal Changes

- The SDK no longer depends on `tokio-retry`, and `tonic-types` is now a required
  dependency instead of one pulled in by the `arrow-flight` feature. Stream and unary
  retries share one retry loop that reads the server's `RetryInfo` delay.
- Added the `InsertRecords` RPC to the service proto.
- The SDK build script now regenerates the gRPC code when
  `zerobus_service.proto` changes in builds with the `zeroparser` feature
  (such as `cargo test --workspace` and `--all-features` builds), and the test
  mock server's build script regenerates its code on any change to that proto.
  Both used to keep the stale generated code until the next clean build.

### Breaking Changes

- Behavior change, judged non-breaking, so this release stays a minor (no API change;
  listed here because default retry timing changes): stream creation and recovery
  retries now wait `recovery_backoff_ms` plus random jitter of up to the same amount,
  instead of a fixed `recovery_backoff_ms` interval. The wait is never shorter than
  `recovery_backoff_ms`; with the default 2 s it is 2–4 s per retry. If the server
  rejects a stream with ResourceExhausted and sends a RetryInfo delay, the retry waits
  at least that delay, plus jitter. Recovery of a gRPC stream after a failure also waits
  once before its first reconnect (2–4 s by default), so streams the server drops
  together don't reconnect together. A gRPC stream that ends cleanly from the server
  reconnects immediately; an Arrow Flight rotation waits 0.5–1.5× the base.

  With the defaults, 4 retries now wait 8–16 s in total instead of 8 s. A lost gRPC stream waits 10–20 s, since its first reconnect also waits. To keep the
  total retry window close to the previous one, lower `recovery_retries`.

### Deprecations

### API Changes

- Added `StreamBuilder::personal_access_token` and
  `PersistentStreamBuilder::personal_access_token` (behind `pat-auth`; the persistent
  builder also needs `eos`). An empty token is rejected with
  `ZerobusError::InvalidArgument`; as with the other authentication setters, the last
  call wins (Private Preview).
- Added `PatHeadersProvider` (behind `pat-auth`), a `HeadersProvider` that sends a
  personal access token (Private Preview).
- Added `HeadersProvider::can_refresh`, a defaulted method returning `true`. A provider
  with a fixed credential returns `false` to skip the one-shot auth retry during stream
  creation or a unary call; `PatHeadersProvider` does. Existing implementations are
  unaffected.
- Added `ZerobusSdk::unary_client_builder()`, `UnaryClientBuilder`, `UnaryClient`,
  and `UnaryIngestResult`.
- Added `ZerobusError::UnaryIngestError(GrpcStatus)`, returned when an
  `InsertRecords` call fails with a gRPC status. `ZerobusError` is
  `#[non_exhaustive]`, so this is not a breaking change.
- Added `schema::fetch_uc_table_schema`, `schema::fetch_uc_read_token`, and
  `schema::SchemaFetchOptions`.
- Added the `ZerobusError::SchemaFetchError { message, status, retryable }`
  variant, returned by `schema::fetch_uc_table_schema`. `status` is the HTTP
  status of a non-success response. The enum is `#[non_exhaustive]`, so this is
  an additive change.
