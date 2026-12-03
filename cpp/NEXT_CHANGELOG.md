# NEXT CHANGELOG

## Release v0.5.0

### New Features and Improvements

- Arrow Flight streams now compress IPC payloads with ZSTD by default.
  `ArrowStreamOptions::ipc_compression` defaults to `IpcCompression::Zstd` instead of
  `IpcCompression::NoCompression`. To keep sending uncompressed payloads, set it to
  `IpcCompression::NoCompression`.
- Added multiplexed streams (Beta). `Sdk::create_multiplexed_stream(table, auth, stream_count,
  options)` opens a `MultiplexedStream` of `stream_count` sub-streams (1 to 64) to one table.
  `auth` is a `MultiplexedAuth` (`OAuthCredentials` or a headers provider), and
  `MultiplexedStreamOptions` holds the ordinary `StreamOptions` plus a `MultiplexedAckCallback`,
  which receives message IDs from all sub-streams concurrently. Ingest calls go round-robin across
  the sub-streams and return a `MessageId`. The stream has `wait_for_message_id()`, `flush()`,
  `close()`, `is_closed()` and `get_unacked_records()`, with two differences from `Stream`:
  `get_unacked_records()` closes an open stream, and `is_closed()` also turns true once a call
  observes a sub-stream failure. Every method may run concurrently.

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

- Added `Sdk::create_multiplexed_stream()`, `zerobus::MultiplexedStream`,
  `zerobus::MultiplexedStreamOptions`, `zerobus::MultiplexedAuth`, `zerobus::OAuthCredentials`,
  `zerobus::MessageId` and `zerobus::MultiplexedAckCallback` (Beta).
