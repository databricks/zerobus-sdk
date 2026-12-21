# Version changelog

## Release v0.2.0

### New Features and Improvements

- Add `WithCreateRetries`, a separate retry count for the first open of a
  stream. Previously, limiting first-open retries meant lowering
  `WithRecoveryRetries` (which also limits reconnect retries) or disabling
  recovery (which prevents reconnects). `WithCreateRetries(n)` retries a
  retryable first-open failure up to n times whether or not recovery is enabled;
  `WithCreateRetries(0)` does not retry a failed first open. With
  `WithWaitForReady()`, `CreateStream` returns the terminal first-open error;
  otherwise the open is asynchronous, and failures surface later on ingest,
  flush, offset waiting, or the ack callback for queued records. When the
  option is unset, first-open behavior follows the recovery setting exactly as
  before. The reconnect retry count still comes from the recovery settings; the
  one difference is that when the option is set, failed first-open attempts are
  not counted against the reconnect budget of a stream that pauses right after
  opening (as in the Rust core), whereas unset keeps the earlier accounting.
  The one-shot credential refresh on an initial auth rejection requires a
  remaining first-open retry; the built-in PAT provider cannot refresh and does
  not retry auth rejections.
- Tear the connection down gracefully when the server requests a stream pause
  (`CloseStreamSignal`), as a clean `Close` already did: the client half-closes
  the request stream and drains remaining acknowledgments before reconnecting,
  so the server observes an orderly `END_STREAM` instead of an abrupt cancel. A
  request still being sent is allowed to finish, so an acknowledgment already
  received for it makes the record durable instead of replaying the record on
  the new connection. Teardown stays bounded by the drain budget.
- `ColumnsFromDescriptor` returns the set of column names a serialized protobuf
  descriptor declares, so callers can inspect a table's columns without parsing
  the descriptor themselves. It accepts the bytes returned by
  `FetchProtoDescriptorFromUC` or passed to `WithProto`.
- `GetToken` returns the table-scoped OAuth token that `CreateStream` uses, with
  its expiry, to authenticate Zerobus' other [API
  protocols](https://docs.databricks.com/aws/en/ingestion/zerobus-api-protocols)
  (REST, OpenTelemetry, MQTT, Kafka). Every call mints a new token.
- Add personal access token (PAT) authentication (Private Preview). PAT
  authentication for Zerobus requires server-side enablement, so it is opt-in:
  it is compiled only with the `zerobus_pat` build tag
  (`go build -tags zerobus_pat`). A build without the tag behaves exactly as
  before. Call `CreateStreamWithPersonalAccessToken` to authenticate a stream
  with a Databricks PAT created with the `zerobus` API scope. The SDK sends the
  token as a bearer token and never exchanges, caches, or refreshes it, so the
  workspace URL is not used. Once the token expires or is revoked, creating or
  recovering the stream fails with a non-retryable error, without the one-shot
  credential-refresh retry available to other streams at creation when the
  first-open budget permits it. Unlike the Rust core, which rejects only an
  empty token and sends the value verbatim, the Go SDK trims the token and
  rejects a whitespace-only token or one with control or non-ASCII characters
  before connecting, because the transport's header validation would otherwise
  fail every open and recovery would retry that failure as transient. See
  `examples/json/pat` (`go run -tags zerobus_pat ./json/pat`).
- Add a unary ingestion client for sparse traffic: `SDK.NewUnaryClient` creates
  a `UnaryClient` whose `IngestRecords` sends one batch per `InsertRecords` call
  and returns once it is durable. JSON only. Retries use jitter and honor a
  server `RetryInfo` delay on `ResourceExhausted`. Retries are on by default,
  so a batch can be written twice after a timeout;
  `WithUnaryRecovery(RecoveryDisabled)` sends each batch at most once. All
  unary clients of an SDK share one connection, separate from stream
  connections. When `IngestRecords` rejects the input before sending, its
  non-retryable error wraps a `*ValidationError` that names the failed check
  (`ValidationKind`) and the index of the bad record, so callers can match it
  with `errors.As` instead of the message text.
- Added `WithProducerID`, which sets a producer id: the name of the application
  or component that writes the data. The SDK sends it as a `producer/<id>` token
  in the gRPC user-agent header, after the SDK prefix and before the application
  name. `New` trims the id, then returns a non-retryable error if it is longer
  than 128 bytes or holds a byte outside ASCII letters, digits and
  ``!#$%&'*+-.^_`|~/``. A blank id means no producer id, and the last
  `WithProducerID` wins.

### Bug Fixes

- Preserve a terminal partial-submission error when a later, retryable receiver
  error arrives while draining acknowledgments, rather than reconnecting and
  replaying the request. This fixes the internal record-count protocol support;
  it is not exposed by the current public proto and JSON streams.
- A dropped connection or an interrupted response body on an OAuth token or UC
  schema request (`FetchProtoDescriptorFromUC`) is now retryable. A proactive token
  refresh that hits one now serves the still-valid cached token instead of failing.
  Malformed JSON and caller cancellation stay non-retryable.
- Raise the OAuth token response limit from 4 KiB to 1 MiB. A larger
  table-scoped token failed with `parse token response: unexpected EOF` and the
  SDK could not authenticate. A JSON response that the limit cuts off now
  fails with an error that names the limit.

### Documentation

- Flush recovery no longer treats every flush error as terminal. The JSON single
  example retrieves unacknowledged records on flush failure before teardown and
  replays them on a fresh stream. The JSON batch example demonstrates that a
  batch produces a single ack callback event and waits for that callback before
  exit.
- Corrected the README's dynamic JSON rules: a payload carrying a field the
  descriptor does not declare fails conversion; unknown fields are not ignored.
- Documented the GCP workspace URL and Zerobus endpoint formats. The formats for
  AWS, Azure, and GCP now live in one [connection URL
  table](https://github.com/databricks/zerobus-sdk/blob/main/README.md#1-connection-urls-and-workspace-id),
  and this SDK's README, examples, and API docs link to it instead of repeating
  cloud-specific URLs.
- The examples module now requires the same grpc and `golang.org/x` versions as
  the SDK. Its `go.mod` still pinned grpc v1.81.1, below the SDK's v1.82.0, so
  `go run` stopped with "updates to go.mod needed" on a clean checkout.
- Document the unary client in the README, with a usage section, and add a
  runnable example (`examples/json/unary`).

### Internal Changes

- Generalize the stream core's durability model so one implementation serves both
  the atomic proto and JSON protocols and the record-count protocol the Arrow
  Flight path needs: acknowledgments are tracked as cumulative durability units,
  a partially acknowledged item replays only its unacknowledged suffix,
  submission receipts report how much of a multi-frame send reached the server,
  and encoder, ack-model, and opener seams let a protocol instantiate the core
  over its own payload type. Proto and JSON behavior is unchanged, and nothing is
  exposed through a public API yet.
- Add `internal/arrowproto`, the Arrow IPC payload for the upcoming Arrow
  ingestion path. A payload is a canonical self-contained IPC stream materialized
  when it is built, so the core can hold it across a reconnect without pinning the
  caller's `RecordBatch`, and it can be sliced by row so a partially acknowledged
  batch replays only its unacknowledged suffix. Admission sizes a batch from the
  rows it covers rather than the whole buffers it points at, because a slice
  shares its parent's buffers and would otherwise be charged for the entire
  parent. Nested children are sized from the same row window, since slicing
  rebases only the top-level node and leaves a struct's fields and a list's
  values spanning the whole parent, and a batch's custom metadata is charged
  separately because it is written into the IPC message header rather than into
  any column buffer. Nothing is exposed through a public API yet.
- Add the `github.com/apache/arrow-go/v18` dependency. arrow-go requires
  `google.golang.org/grpc` v1.82.0, which raises this module's grpc minimum from
  v1.81.1.

### Breaking Changes

- Give each PureGo stream a dedicated gRPC connection by default, matching the
  other SDKs. Pass `WithConnectionPerStream(false)` to keep the previous shared
  connection behavior for many low-throughput streams.
- Behavior change (no API change): stream creation and reconnect retries now wait
  `WithRecoveryBackoff` plus random jitter of up to the same amount, instead of a fixed
  `WithRecoveryBackoff` interval. The wait is never shorter than the configured backoff;
  with the default 2 s it is 2–4 s per retry. If the server rejects a stream with
  ResourceExhausted and sends a RetryInfo delay, the retry waits at least that delay,
  plus jitter. Recovery of a stream after a failure also waits once before its first
  reconnect.

  Behavior change: once an established stream is lost, recovery makes up to
  `WithRecoveryRetries` + 1 reconnect attempts instead of `WithRecoveryRetries`, as the
  Rust core's gRPC streams do: losing the stream does not spend a retry. Failed opens
  before a lost stream don't count against its budget, once per run. With
  `WithCreateRetries` unset and recovery enabled, a retryable first-open failure
  is retried up to `WithRecoveryRetries` times. With the defaults, a stream whose
  reconnects keep failing gives up after 5 attempts and about 10–20 s of waiting. To
  keep the total retry window close to the previous one, lower `WithRecoveryRetries`.
  With the default 2 s base, 4 retries wait 8–16 s in total.

### API Changes

- Add `WithCreateRetries(n int) StreamOption` in package `zerobus`.
- Add `GetToken(ctx, workspaceURL, tableName, clientID, clientSecret,
  workspaceID)` and the `OAuthToken` type (`AccessToken`, `ExpiresAt`), whose
  `String` and `GoString` redact the access token.
- Add `SDK.CreateStreamWithPersonalAccessToken` and
  `NewPersonalAccessTokenHeadersProvider` (Private Preview), behind the
  off-by-default `zerobus_pat` build tag. Both reject an empty or
  whitespace-only token, or one with control or non-ASCII characters, without
  connecting and with a non-retryable error that never contains the token.
- Add `WithInsecureTransportForTesting`, which selects a plaintext (non-TLS)
  data-plane connection. It exists only in builds with the `testing` build tag
  (`-tags testing`), for the Layer-1 conformance harness. It sends tokens and
  data in plaintext, so never use it against a real endpoint.
- Add `UnaryClient` with `IngestRecords` and `IngestRecord`, which return a
  `UnaryIngestResult`.
- Add `SDK.NewUnaryClient` and `SDK.NewUnaryClientWithProvider`.
- Add `UnaryOption` and the options `WithUnaryJSON`, `WithUnaryRecovery`,
  `WithUnaryRecoveryRetries`, `WithUnaryRecoveryBackoff`,
  `WithUnaryLackOfAckTimeout`, and `WithUnaryMaxPayloadBytes`.
- Add `ValidationError` (`Kind`, `RecordIndex`) and `ValidationKind` with
  `ValidationPayloadTooLarge`, `ValidationInvalidUTF8`, and
  `ValidationNotJSONObject`, for input that `UnaryClient` rejects before
  sending. For a size error, `RecordIndex` is the first record that takes the
  body over the limit.
- Added `WithProducerID`.

## Release v0.1.0

Initial release of the Zerobus pure-Go SDK — a Go client for ingesting data into
Databricks Delta tables. It speaks gRPC directly and links no Rust FFI, so it
needs no cgo and no prebuilt native libraries. Requires Go 1.25 or later.

### New Features and Improvements

- Ingest into Databricks Delta tables over a `Stream` created from an `SDK`:
  `New` dials lazily, `CreateStream` opens a stream for a table, and `Close`
  tears down streams and the shared connection.
- Two record formats: Protocol Buffers, the default, selected with
  `WithProto(descriptorProto)`, and JSON, selected with `WithJSON()`. The
  `IngestJSON*` methods queue JSON directly on JSON streams and convert it to
  protobuf on proto streams, following protobuf JSON value rules for UC types
  (`DATE`, `TIMESTAMP`, `TIMESTAMP_NTZ`, `BINARY`, `DECIMAL`, `VARIANT`, and
  nested `STRUCT`/`ARRAY`/`MAP`).
- Asynchronous, pipelined ingestion. `IngestRecordOffset` /
  `IngestRecordsOffset` queue a record or batch and return the assigned offset
  as a handle to wait on later; `Flush` waits once for all pending
  acknowledgments, and `WaitForOffset` confirms a single offset for low-volume
  callers that need per-record durability.
- Context-aware variants of every blocking call — `IngestRecordOffsetContext`,
  `IngestRecordsOffsetContext`, `IngestJSONOffsetContext`,
  `IngestJSONRecordsOffsetContext`, `FlushContext`, and
  `WaitForOffsetContext` — so cancellation can interrupt buffer backpressure.
- Asynchronous acknowledgment notification via `WithAckCallback`, for continuous
  streams that should not block in `Flush` or `WaitForOffset`.
- Dynamic protobuf schemas from Unity Catalog. `FetchProtoDescriptorFromUC`
  builds a descriptor from a UC table schema with no `protoc` step; fetch it
  once and reuse the bytes for every stream on that table.
  `Stream.MessageDescriptor`
  exposes the compiled descriptor so callers can build `dynamicpb` messages and
  skip JSON conversion entirely.
- Stream creation is asynchronous by default: `CreateStream` returns after local
  validation while first-open proceeds in the background. `WithWaitForReady`
  makes it block until first-open succeeds or fails terminally.
- Automatic recovery. Streams reconnect on recoverable failures (4 retries by
  default) and can be made strict with `WithRecovery(RecoveryDisabled)`. After a
  close or failure, `GetUnackedRecords` / `GetUnackedBatches` return the records
  that were never acknowledged so they can be replayed.
- Unity Catalog OAuth 2.0 client-credentials authentication, with the minted
  token cached and shared across every stream on the SDK. For custom
  authentication, implement `HeadersProvider` and use
  `CreateStreamWithProvider`; `NewStaticHeadersProvider` supplies fixed headers
  for tests or externally managed credentials.
- Errors surface as `*Error`, carrying the failing operation, a wrapped cause
  reachable through `errors.Is` / `errors.As`, and a retryability verdict that
  the `Retryable(err)` helper reports.
- Tunable buffering and timeouts through stream options:
  `WithRecoveryRetries`, `WithRecoveryTimeout`, `WithRecoveryBackoff`,
  `WithLackOfAckTimeout`, `WithMaxInflight`, `WithMaxBufferedPayloadBytes`,
  `WithMaxBatchRecords`, `WithMaxPayloadBytes`, `WithStreamPausedMaxWait`, and
  `WithFlushTimeout`.
- SDK-level options for `WithApplicationName` (appended to the gRPC user-agent),
  `WithTLSConfig`, `WithHTTPClient`, and `WithProtoDescriptorFetchTimeout`.
- Stream introspection through `ID`, `ServerID`, and `IsClosed`.

### Documentation

- Added the SDK `README.md`, covering the quick start, the loop-then-`Flush`
  ingestion pattern that keeps throughput off a per-record round trip, the
  credential model, both record formats, dynamic proto with UC schema fetch, the
  JSON value rules for UC types, error handling, recovery, the stream option
  reference, and the release process.
- Added package-level godoc for `zerobus` and doc comments across the public
  API.
- Added runnable examples under `examples/` for JSON (single and batch),
  protobuf (single, batch, and a descriptor built at runtime), and Unity
  Catalog-derived descriptors (JSON single, JSON batch, and runtime `dynamicpb`
  messages), each reading its connection settings from the environment.

### Internal Changes

- Hermetic, network-free test suite covering the ingestion core (buffer,
  watermark, ack model, supervisor), the gRPC transport and handshake, OAuth
  token caching and credential invalidation, UC schema conversion, and dynamic
  protobuf conversion. CI runs it under the race detector and again with cgo
  disabled.
- Added a build-only release validation workflow for the SDK and examples
  modules.
- Added a module-local Apache 2.0 license for Go module distribution.
