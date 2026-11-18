# NEXT CHANGELOG

## Release v0.5.0

### New Features and Improvements

- Arrow Flight streams now compress IPC payloads with ZSTD by default.
  `ArrowStreamOptions::ipc_compression` defaults to `IpcCompression::Zstd` instead of
  `IpcCompression::NoCompression`. To keep sending uncompressed payloads, set it to
  `IpcCompression::NoCompression`.
- Added personal access token (PAT) authentication for JSON and protobuf streams
  (Private Preview). PAT authentication for Zerobus requires server-side
  enablement. Pass a `zerobus::PersonalAccessToken` to `Sdk::create_stream()` to
  authenticate with a Databricks PAT created with the `zerobus` API scope; the
  builder's `unity_catalog_url()` is then optional. The SDK cannot refresh a PAT,
  so an expired or revoked token fails stream creation or recovery with a
  non-retryable `ZerobusException`. Not yet available for Arrow Flight streams.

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

- Added `zerobus::PersonalAccessToken` and the
  `Sdk::create_stream(const TableProperties&, const PersonalAccessToken&, const StreamOptions& = {})`
  overload (Private Preview).
