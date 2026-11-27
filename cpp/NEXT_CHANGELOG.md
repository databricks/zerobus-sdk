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
  is longer than 128 bytes or holds a character outside ASCII letters, digits
  and ``!#$%&'*+-.^_`|~/``. A blank value means no producer id, and the last
  call wins.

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
