# NEXT CHANGELOG

## Release v1.10.0

### New Features and Improvements

- Added `ProtoSchema`, which builds a table's protobuf descriptor from its Unity
  Catalog metadata and encodes JSON records into it, so Protocol Buffer streams
  need no `.proto` file. Build one with `NewProtoSchemaFromUCJSON` from the body of
  `GET /api/2.1/unity-catalog/tables/{full_name}`, set `DescriptorProto()` as
  `TableProperties.DescriptorProto`, and ingest the bytes from `EncodeJSON`. It
  wraps the Rust FFI functions that the C++ `ProtoSchema` uses
  ([#376](https://github.com/databricks/zerobus-sdk/issues/376)).

- Added personal access token (PAT) authentication for JSON and protobuf streams
  (Private Preview). PAT authentication for Zerobus requires server-side enablement.
  Call `CreateStreamWithPersonalAccessToken` with a Databricks PAT created with the
  `zerobus` API scope. The SDK sends the token as given, never refreshes or logs it,
  and fails stream creation or recovery with a non-retryable error once the token is
  rejected, expired, or revoked. Not available for Arrow Flight streams. See
  `examples/json/pat/`.

### Deprecations

### Bug Fixes

- `IngestRecordOffset`, `IngestRecordNowait` and the deprecated `IngestRecord` on
  `ZerobusStream`, and `IngestRecordOffset` on `ZerobusPersistentStream`, now accept a
  zero-length Protocol Buffer record instead of failing with `empty data`. A
  message with every field unset encodes to zero bytes, so a row with every column
  null could be ingested only in a batch.

### Documentation

### Internal Changes

- The FFI SDK handle is now reference-counted, so a pending native create keeps the SDK alive ([#1127](https://github.com/databricks/zerobus-sdk/issues/1127)).
- Added the cgo binding for the FFI's `zerobus_sdk_create_stream_with_pat`. The Go
  release process rebuilds all five bundled `lib/` archives with the FFI's `pat-auth`
  feature and checks the PAT symbol names, alongside the federated symbols.
  From-source builders who link a separately built archive must enable `pat-auth` too:
  without it, every Go program (including an OAuth-only program) can fail to link with
  an undefined reference or Undefined symbols error for
  `zerobus_sdk_create_stream_with_pat`. From the root of a full source checkout, run
  `cd go && go generate` or `cd go && make build-rust`; both place the archive in
  `go/lib/<os>_<arch>/`.

### API Changes

- Added `ZerobusSdk.CreateStreamWithPersonalAccessToken` (Private Preview).
