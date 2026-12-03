# NEXT CHANGELOG

## Release v1.10.0

### Major Changes

### New Features and Improvements

- Added `zerobus_alloc_retryable_error_message`. A headers provider callback
  stores the returned message in `CHeaders.error_message` to report a
  temporary failure that the SDK retries when recovery is enabled; a message
  from `zerobus_alloc_cstring` still reports a permanent, non-retryable error.

### Bug Fixes

- The error raised on concurrent headers provider callbacks no longer names a
  specific language in its text.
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

- Documented that the SDK frees the `CHeaders` a headers provider callback
  returns, and which allocation helpers its array and strings must come from.

### Internal Changes

- `zerobus_stream_get_unacked_records` and its async variant now report an error
  through `CResult` for a record type the C API cannot represent, since the Rust
  SDK's record enums are now `#[non_exhaustive]`
  ([#909](https://github.com/databricks/zerobus-sdk/issues/909)). No record type
  reaches this path today. No ABI change; `zerobus.h` is unchanged.

### Behavior Changes

- Arrow stream creation now reports whether the error is retryable, as
  ordinary stream creation does. A temporary failure, such as a retryable
  headers provider error, is retryable. Input errors stay non-retryable.
- Arrow Flight streams now compress IPC payloads with ZSTD by default.
  `zerobus_arrow_get_default_config()` returns `ipc_compression = 1` (ZSTD) instead of `-1`
  (no compression), and passing `options = NULL` to `zerobus_sdk_create_arrow_stream` or
  `zerobus_sdk_create_arrow_stream_with_headers_provider` also uses ZSTD. Set
  `ipc_compression = -1` to keep sending uncompressed payloads.
- A headers provider callback result with `count` above 0 and a null `headers`
  array, or with a null key or value, now fails with `InvalidArgument` instead
  of being accepted. Migration: a raw C callback must return an array from
  `zerobus_alloc_header_array` with every key and value set, or return a
  `count` of 0.

### Breaking Changes

### Deprecations

### API Changes
