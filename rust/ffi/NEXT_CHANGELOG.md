# NEXT CHANGELOG

## Release v1.10.0

### Major Changes

### New Features and Improvements

- Configure up to n first-open retries separately from reconnect retries for gRPC
  and Arrow streams. Unset preserves existing behavior; zero fails fast. For gRPC,
  `zerobus_sdk_recreate_stream` is also a first open and reuses the stream's saved
  options. Before this option, turning off first-open retries meant setting the
  recovery retry count to 0 (which also removes reconnect retries) or disabling
  recovery (no reconnects).

- Behavior change (no API change): stream creation and recovery retries now wait
  `recovery_backoff_ms` plus random jitter of up to the same amount, instead of a fixed
  `recovery_backoff_ms` interval. The wait is never shorter than `recovery_backoff_ms`;
  with the default 2 s it is 2–4 s per retry. If the server rejects a stream with
  ResourceExhausted and sends a RetryInfo delay, the retry waits at least that delay,
  plus jitter. Recovery of a gRPC stream after a failure also waits once before its
  first reconnect (2–4 s by default), so streams the server drops together don't
  reconnect together. A gRPC stream that ends cleanly from the server reconnects
  immediately; an Arrow Flight rotation that winds down cleanly waits only 0–250 ms.

  With the defaults, 4 retries now wait 8–16 s in total instead of 8 s. A lost gRPC
  stream waits 10–20 s, since its first reconnect also waits. To keep the total retry
  window close to the previous one, lower `recovery_retries`.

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

- Appended `has_create_retries` and `create_retries` to the end of
  `CStreamConfigurationOptions` and `CArrowStreamConfigurationOptions`; existing
  fields keep their order and offsets. The structs grow, so a binary compiled
  against an older `zerobus.h` is not binary-compatible with this library. The
  library reads and writes the larger structs; mixing an old binary with the new
  library, or a new binary with an old library, can corrupt memory. Recompile
  callers against the matching header and library. Consumers that hand-mirror
  these structs must update their layouts too.
