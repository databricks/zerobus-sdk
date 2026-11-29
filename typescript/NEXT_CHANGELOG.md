# NEXT CHANGELOG

## Release v1.6.0

### Major Changes

### New Features and Improvements

- Arrow Flight streams now compress IPC payloads with ZSTD by default. Leaving
  `ArrowStreamConfigurationOptions.ipcCompression` unset now means `IpcCompressionType.Zstd`
  instead of no compression. To keep sending uncompressed payloads, set it to the new
  `IpcCompressionType.None`.
- Added personal access token (PAT) authentication (Private Preview). PAT
  authentication for Zerobus requires server-side enablement.
  Call `createStreamWithPersonalAccessToken(tableProperties, token, options)` to
  authenticate a JSON, protobuf, or Avro stream with a Databricks PAT created with the
  `zerobus` API scope. The token stays in the native layer, never passing through a
  JavaScript callback, and the SDK never exchanges, caches, or refreshes it. Every build
  includes it; no extra build feature is needed. Arrow Flight streams do not support PAT
  authentication yet. See `examples/json/pat.ts`.

### Bug Fixes

### Documentation

- Documented the GCP workspace URL and Zerobus endpoint formats. The formats for
  AWS, Azure, and GCP now live in one [connection URL
  table](https://github.com/databricks/zerobus-sdk/blob/main/README.md#1-connection-urls-and-workspace-id),
  and this SDK's README, examples, and API docs link to it instead of repeating
  cloud-specific URLs.
- The examples exit with an error naming the missing environment variable instead of
  falling back to placeholder connection values.

### Internal Changes

### Breaking Changes

### Deprecations

### API Changes

- `IpcCompressionType` gains `None` (`-1`), which disables IPC compression.
- Added `ZerobusSdk.createStreamWithPersonalAccessToken(tableProperties, token, options?)`,
  returning a `ZerobusStream`. It rejects an empty token before connecting (Private
  Preview).
