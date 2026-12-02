# NEXT CHANGELOG

## Release v1.10.0

### Major Changes

### New Features and Improvements

- Added `zerobus_sdk_create_stream_with_pat` and
  `zerobus_sdk_create_stream_with_pat_async` (Private Preview) to create JSON and
  protobuf streams authenticated with a personal access token. PAT
  authentication requires server-side enablement and a PAT created with the
  `zerobus` API scope. Not available for Arrow Flight streams yet. Both are
  behind the new off-by-default `pat-auth` Cargo feature
  (`cargo build -p zerobus-ffi --features pat-auth`), and `zerobus.h` declares
  them only when `ZEROBUS_PAT_AUTH` is defined. Default builds and the released
  libraries do not include them.

### Bug Fixes

- `zerobus_sdk_create_stream_async` and
  `zerobus_sdk_create_stream_with_headers_provider_async` now write the
  scheduling `CResult` before queuing the work. The callback could previously
  run first, so a caller that released `result` in the callback had it written
  to afterwards.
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

- Added the additive `zerobus_sdk_create_stream_with_pat` and
  `zerobus_sdk_create_stream_with_pat_async` (Private Preview) behind the
  off-by-default `pat-auth` feature; `zerobus.h` gains two prototypes under
  `#if defined(ZEROBUS_PAT_AUTH)` and no existing signature changes.
