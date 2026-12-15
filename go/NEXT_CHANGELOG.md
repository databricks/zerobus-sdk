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
  (Private Preview). PAT authentication for Zerobus requires server-side enablement,
  so it is opt-in: `CreateStreamWithPersonalAccessToken` is compiled only with the
  `zerobus_pat` build tag (`go build -tags zerobus_pat`). A build without the tag
  behaves exactly as before. Call the method with a Databricks PAT created with the
  `zerobus` API scope. The SDK sends the token as given, never refreshes or logs it,
  and fails stream creation or recovery with a non-retryable error once the token is
  rejected, expired, or revoked. Not available for Arrow Flight streams. A build with
  the tag links only against FFI archives built with the FFI's `pat-auth` feature;
  the archives bundled with this release include it, and in a source checkout
  `go generate` rebuilds archives that lack it. See `examples/json/pat/`
  (`go run -tags zerobus_pat .`).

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
- Added the cgo binding for the FFI's `zerobus_sdk_create_stream_with_pat`, in a file
  compiled only with the `zerobus_pat` build tag, so untagged builds never reference
  the symbol and still link against an FFI archive built without `pat-auth`. The Go
  release workflow, `go generate`, and `make build-rust` build the FFI with `eos` and
  `pat-auth`, and the release workflow checks the archives for the PAT symbol names,
  alongside the federated symbols. Go CI builds, vets, and tests the SDK with and
  without the tag.

### API Changes

- Added `ZerobusSdk.CreateStreamWithPersonalAccessToken` (Private Preview; compiled
  only with the `zerobus_pat` build tag).
