# NEXT CHANGELOG

## Release v1.10.0

### Major Changes

### New Features and Improvements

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

- Added `zerobus_sdk_builder_producer_id`, which sets a producer id: the name of
  the application or component that writes the data. The SDK sends it as a
  `producer/<id>` token in the `user-agent` header, after the SDK prefix and
  before the application name. `zerobus_sdk_builder_build` fails if the id is
  longer than 128 bytes, holds a byte outside ASCII letters, digits and
  ``!#$%&'*+-.^_`|~/``, or is not valid UTF-8. A blank value means no producer
  id, and the last call wins. A null value is a no-op and keeps the earlier id.

### Bug Fixes

- The library is now built with `rustls-webpki` 0.103.16 and `webpki-roots`
  1.0.11, which stop trusting the compromised eMudhra (emSign) CAs.
- The `CRecordArray` returned by `encoded_records_to_c_array` is now allocated at
  exactly `len` records. It could previously have spare capacity, and
  `zerobus_free_record_array` then passed the wrong size when freeing it.
  Released builds were not affected: the library always uses the platform's
  system allocator, which frees the whole block and ignores the size on every
  supported platform. The fix makes the code meet Rust's allocation contract,
  so it stays correct if a size-aware allocator is ever used.

### Documentation

### Internal Changes

- `zerobus_stream_get_unacked_records` and its async variant now report an error
  through `CResult` for a record type the C API cannot represent, since the Rust
  SDK's record enums are now `#[non_exhaustive]`
  ([#909](https://github.com/databricks/zerobus-sdk/issues/909)). No record type
  reaches this path today. No ABI change; `zerobus.h` is unchanged.

### Behavior Changes

- Arrow Flight streams now compress IPC payloads with ZSTD by default.
  `zerobus_arrow_get_default_config()` returns `ipc_compression = 1` (ZSTD) instead of `-1`
  (no compression), and passing `options = NULL` to `zerobus_sdk_create_arrow_stream` or
  `zerobus_sdk_create_arrow_stream_with_headers_provider` also uses ZSTD. Set
  `ipc_compression = -1` to keep sending uncompressed payloads.

### Breaking Changes

### Deprecations

### API Changes

- Added `zerobus_sdk_builder_producer_id` to `zerobus.h`.
