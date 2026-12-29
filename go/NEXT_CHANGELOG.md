# NEXT CHANGELOG

## Release v1.12.0

### New Features and Improvements

### Deprecations

### Bug Fixes

- The JSON ingest calls now reject a record that contains a NUL byte with a
  non-retryable `ZerobusError`. Before, the record was cut at the NUL, only the part
  before it was sent, and the call reported success. This applies to `string`
  payloads on `ZerobusStream` (`IngestRecordOffset`, `IngestRecordNowait`,
  `IngestRecordsOffset`, `IngestRecordsNowait` and the deprecated `IngestRecord`) and
  on `ZerobusPersistentStream` (`IngestRecordOffset`, `IngestRecordsOffset`). A batch
  is checked before any record is queued, and the error names the 0-based index of
  the first bad record. Escape a NUL in a JSON string as `\u0000`.

### Documentation

### Internal Changes

### API Changes
