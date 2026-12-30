# NEXT CHANGELOG

## Release v1.12.0

### New Features and Improvements

### Deprecations

### Bug Fixes

- `WaitForOffset(-1)` on `ZerobusStream` and `ZerobusPersistentStream` now returns
  `nil` at once. `-1` is the offset `IngestRecordsOffset` returns for an empty batch.
  Before, the native wait got `-1`: with no acknowledgment yet it waited until the
  flush timeout and then failed, and after one it returned at once, so the same code
  could hang or not by timing. Any other negative offset, and any negative offset on
  `ZerobusArrowStream`, now returns a non-retryable `ZerobusError` before the native
  call, as in the C++ SDK. The ingest calls also return `-1` when they fail, so check
  their error before you wait
  ([#1657](https://github.com/databricks/zerobus-sdk/issues/1657)).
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
