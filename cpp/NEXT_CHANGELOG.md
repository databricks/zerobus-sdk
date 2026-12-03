# NEXT CHANGELOG

## Release v0.5.0

### New Features and Improvements

- Arrow Flight streams now compress IPC payloads with ZSTD by default.
  `ArrowStreamOptions::ipc_compression` defaults to `IpcCompression::Zstd` instead of
  `IpcCompression::NoCompression`. To keep sending uncompressed payloads, set it to
  `IpcCompression::NoCompression`.

### Bug Fixes

### Documentation

- Documented the GCP workspace URL and Zerobus endpoint formats. The formats for
  AWS, Azure, and GCP now live in one [connection URL
  table](https://github.com/databricks/zerobus-sdk/blob/main/README.md#1-connection-urls-and-workspace-id),
  and this SDK's README, examples, and API docs link to it instead of repeating
  cloud-specific URLs.

### Internal Changes

### Breaking Changes

- A custom `HeadersProvider` can now report a temporary failure. Throw
  `ZerobusException` with `is_retryable` set to true from `get_headers()` and
  the SDK retries it when `recovery` is enabled and retry attempts remain
  (`recovery_retries`). Other exceptions stay permanent. Migration: a provider
  that already throws a retryable `ZerobusException` was failing the stream at
  once; it now retries. Throw a non-retryable `ZerobusException` or another
  exception type to keep the old behavior. When recovery is off or retries are
  spent, the caller gets the retryable error `Token fetch failed: Headers
  provider error: <msg>`, not `Invalid argument: Headers provider error:
  <msg>.`. A prebuilt `ZEROBUS_FFI_LIBRARY` must match the C++ SDK version;
  replace it with the matching library when upgrading.
- Arrow stream creation errors report the right `is_retryable()` value. A
  temporary failure, such as a retryable headers provider error, throws
  `ZerobusException` with `is_retryable()` true. Bad input stays non-retryable.
  Migration: check `is_retryable()` and retry temporary creation errors.

### Deprecations

### API Changes
