# NEXT CHANGELOG

## Release v1.12.0

### New Features and Improvements

**Dynamic proto descriptor generation from UC schema**: Added `DescriptorFromUcColumns` and `DescriptorFromUcSchema` functions that build a `*descriptorpb.DescriptorProto` at runtime from Unity Catalog table metadata, eliminating the need for offline `.proto` file generation. Supports all UC scalar types plus `STRUCT`, `ARRAY`, and `MAP` complex types.

### Deprecations

### Bug Fixes

- The prebuilt libraries in `lib/` no longer carry LLVM bitcode sections (`.llvmbc`
  and `.llvmcmd` on Linux and Windows, `__LLVM,__bitcode` and `__LLVM,__cmdline` on
  macOS). Go 1.27.4 refuses to link an archive with them, so `go build` failed with
  `disallowed LTO section ".llvmbc" in #cgo LDFLAGS`
  ([#1108](https://github.com/databricks/zerobus-sdk/issues/1108)).
- The JSON ingest calls now reject a record that contains a NUL byte with a
  non-retryable `ZerobusError`. Before, the record was cut at the NUL, only the part
  before it was sent, and the call reported success. This applies to `string`
  payloads on `ZerobusStream` (`IngestRecordOffset`, `IngestRecordNowait`,
  `IngestRecordsOffset`, `IngestRecordsNowait` and the deprecated `IngestRecord`) and
  on `ZerobusPersistentStream` (`IngestRecordOffset`, `IngestRecordsOffset`). A batch
  is checked before any record is queued, and the error names the 0-based index of
  the first bad record. To send a NUL character, write the escape `\u0000` in the
  JSON text: as is in a raw string literal, or as `\\u0000` in a double-quoted one
  (there, `\u0000` is itself a NUL byte). `encoding/json` writes the escape for you.
- SDK and stream creation now reject a NUL byte in the endpoint, the Unity Catalog
  URL, the table name, the client ID and secret, and the resume stream ID with a
  non-retryable `ZerobusError`, before any native call. Before, the value was cut at
  the NUL, so a stream could open for the wrong table or fail later with a
  misleading auth error.

### Documentation

- The `IngestRecordNowait` and `IngestRecordsNowait` docs no longer say that `Flush()`
  or `Close()` makes a nowait record durable. Nothing reports when a nowait record is
  queued, and `Flush()` and `Close()` cover only records that are already queued. For
  durability, use `IngestRecordOffset` or `IngestRecordsOffset` in a loop, then call
  `Flush()` once.

### Internal Changes

### API Changes
