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

### API Changes
