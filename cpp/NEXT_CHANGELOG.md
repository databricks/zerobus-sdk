# NEXT CHANGELOG

## Release v0.5.0

### New Features and Improvements

- Arrow Flight streams now compress IPC payloads with ZSTD by default.
  `ArrowStreamOptions::ipc_compression` defaults to `IpcCompression::Zstd` instead of
  `IpcCompression::NoCompression`. To keep sending uncompressed payloads, set it to
  `IpcCompression::NoCompression`.
- Added `SdkBuilder::producer_id`, which sets a producer id: the name of the
  application or component that writes the data. The SDK sends it as a
  `producer/<id>` token in the `user-agent` header, after the SDK prefix and
  before the application name. `build()` throws `ZerobusException` if the id
  is longer than 128 bytes or holds a byte outside ASCII letters, digits
  and ``!#$%&'*+-.^_`|~/``. A blank value means no producer id, and the last
  call wins.

- Behavior change (no API change): stream creation and recovery retries now wait
  `recovery_backoff_ms` plus random jitter of up to the same amount, instead of a fixed
  `recovery_backoff_ms` interval. The wait is never shorter than `recovery_backoff_ms`;
  with the default 2 s it is 2–4 s per retry. If the server rejects a stream with
  ResourceExhausted and sends a RetryInfo delay, the retry waits at least that delay,
  plus jitter. Recovery of a gRPC stream after a failure also waits once before its
  first reconnect (2–4 s by default), so streams the server drops together don't
  reconnect together. A gRPC stream that ends cleanly from the server reconnects
  immediately; an Arrow Flight rotation waits 0.5–1.5× the base.

  With the defaults, 4 retries now wait 8–16 s in total instead of 8 s. A lost gRPC
  stream waits 10–20 s, since its first reconnect also waits. To keep the total retry
  window close to the previous one, lower `recovery_retries`.

### Bug Fixes

### Documentation

- Documented the GCP workspace URL and Zerobus endpoint formats. The formats for
  AWS, Azure, and GCP now live in one [connection URL
  table](https://github.com/databricks/zerobus-sdk/blob/main/README.md#1-connection-urls-and-workspace-id),
  and this SDK's README, examples, and API docs link to it instead of repeating
  cloud-specific URLs.

### Internal Changes

### Breaking Changes

### Deprecations

### API Changes

- Added `SdkBuilder::producer_id`.
