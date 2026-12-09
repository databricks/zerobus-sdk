# NEXT CHANGELOG

## Release v1.9.0

### New Features and Improvements

- Arrow Flight streams now compress IPC payloads with ZSTD by default.
  `DefaultArrowStreamConfigurationOptions()` sets `IPCCompression` to `IPCCompressionZstd`, and the
  zero value `IPCCompressionDefault` and nil options also mean ZSTD instead of no compression. To
  keep sending uncompressed payloads, set `IPCCompression` to `IPCCompressionNone`.
- Added external-IdP token federation, for example with Microsoft Entra ID, so a
  stream can authenticate with an IdP token instead of a Databricks OAuth client
  secret. Build a `FederatedToken` with `NewFederatedToken` from an
  `IdpTokenSupplier`, optionally with `WithClientID` for workload identity
  federation, and pass it to `CreateStreamWithFederatedToken` or
  `CreateArrowStreamWithFederatedToken`. The SDK exchanges the IdP token for a
  Zerobus-scoped Databricks token (RFC 8693), caches it, and refreshes it before
  it expires ([#1069](https://github.com/databricks/zerobus-sdk/issues/1069)).
- Added persistent (Eos) streams in development. `CreatePersistentStream` opens a
  durable stream, and `ResumePersistentStream` reconnects to it by stream ID. The
  `...WithHeadersProvider` variants take a custom `HeadersProvider`. The returned
  `ZerobusPersistentStream` has `StreamID()` and `ResumeWatermark()`. A resumed stream
  numbers its offsets from the watermark plus one. The API can change in a minor
  release. Only JSON and Protocol Buffer records are supported.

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

- Treat OAuth token endpoint HTTP 408 and 429 as retryable. Stream creation and
  recovery honor `Retry-After` up to 60 s.
  Migration: `ZerobusError.IsRetryable` is now `true` for this error; update code
  that treated a token 408 or 429 as non-retryable.
- A `Free` that runs after the native stream create has started no longer frees
  memory the create uses ([#1127](https://github.com/databricks/zerobus-sdk/issues/1127)).
  `Free` must still not run concurrently with other `ZerobusSdk` methods.
- A custom `HeadersProvider`'s `cgo.Handle` now stays an integer on the Go side
  and is converted to the FFI's `user_data` pointer only in C. Holding a handle in
  a pointer-typed Go variable isn't allowed by `runtime/cgo`, and the runtime
  could throw `invalid pointer found on stack` if a goroutine's stack moved while
  it held one.
- `CreateStream`, `CreateStreamWithHeadersProvider`, `CreateArrowStream` and
  `CreateArrowStreamWithHeadersProvider` now keep the `ZerobusSdk` alive until the
  native create returns. If the create was the caller's last use of the SDK, a GC
  during the call could run the SDK's finalizer and free it while the FFI was still
  using it.
- `ZerobusStream` and `ZerobusArrowStream` methods, such as `Flush` and
  `WaitForOffset`, now keep the stream alive until the native call returns. If the
  call was the caller's last use of the stream, a GC while it waited could run the
  stream's finalizer, which closed and freed the stream mid-call.
- `ZerobusStream.IngestRecordsOffset` and `IngestRecordsNowait` now accept an empty
  `[]byte` in a batch of Protocol Buffer records. Go passes a NULL pointer for it,
  and the FFI built a slice from that pointer, which was undefined behavior.
- `RecordAck.Await` now holds its stream rather than the stream's native pointer.
  The stream stays alive while an ack is pending, and `Await` after `Close` returns
  a closed-stream error instead of using the freed stream.
- A custom `HeadersProvider`'s header names, values and error messages are now
  allocated by the FFI library, which frees them. They were allocated with
  `C.CString`, and on Windows the two can use different heaps. A header name or
  value containing a NUL byte now fails the request instead of being cut at the
  NUL, and a NUL byte in an error message is escaped. A panic in `GetHeaders` now
  fails the request instead of crashing the program.
- Behavior change (no API change): `ZerobusStream.Close()` now returns the stream's
  terminal error when a stream failure, such as a dropped connection with
  `Recovery: false`, closed the stream while records were still unacknowledged. It
  returned `nil`, so a caller that relied on `Close()` to flush got no sign that the
  records were lost. `Close()` still frees the stream either way, so call
  `GetUnackedRecords()` before it. `ZerobusArrowStream.Close()` already returned the
  error. If your code calls `Close()` after handling the stream's failure, expect that
  failure from `Close()` once. A deferred `Close()` drops its error, so call `Flush()` and
  check its error before the stream is closed
  ([#1290](https://github.com/databricks/zerobus-sdk/issues/1290)).

### Documentation

- Documented the GCP workspace URL and Zerobus endpoint formats. The formats for
  AWS, Azure, and GCP now live in one [connection URL
  table](https://github.com/databricks/zerobus-sdk/blob/main/README.md#1-connection-urls-and-workspace-id),
  and this SDK's README, examples, and API docs link to it instead of repeating
  cloud-specific URLs.

### Internal Changes

### API Changes

- Added `IdpTokenSupplier`, `FederatedToken`, `FederatedTokenOption`,
  `NewFederatedToken`, `WithClientID`,
  `ZerobusSdk.CreateStreamWithFederatedToken`, and
  `ZerobusSdk.CreateArrowStreamWithFederatedToken`.
- Added `ZerobusPersistentStream`, `ZerobusSdk.CreatePersistentStream`,
  `ZerobusSdk.ResumePersistentStream`,
  `ZerobusSdk.CreatePersistentStreamWithHeadersProvider`, and
  `ZerobusSdk.ResumePersistentStreamWithHeadersProvider`. The persistent stream type
  is in development.
