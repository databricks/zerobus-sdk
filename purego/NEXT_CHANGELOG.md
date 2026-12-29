# NEXT CHANGELOG

## Release v0.3.0

### New Features and Improvements

- Speed up JSON-to-protobuf conversion: each record is parsed once. The second
  parse that checked for null collections is removed.

### Bug Fixes

- JSON ingestion into a proto stream no longer blocks other producers while one
  waits for stream capacity; previously only one conversion per stream ran at a
  time.

- Accept nullable arrays and maps in fetched table schemas, and arrays and maps
  whose elements or values may be null (`containsNull` or `valueContainsNull`
  true).

- `FetchProtoDescriptorFromUC` now accepts two map columns whose entries get
  one protobuf name (such as `a_b` and `a__b`) when their types differ only in
  null flags or in types that map to one protobuf type (such as `BIGINT` and
  `TIMESTAMP`); the columns share the entry. Previously it rejected the schema.

- JSON ingestion on a protobuf stream reads a `null` array or map field as
  empty, so `null`, an empty collection and an omitted field encode the same.
  Previously it rejected the record. A `null` array element or map value is
  still rejected.

- A stream open attempt that times out after its stream RPC started on a dedicated
  per-stream connection that was up at that moment now closes that connection, so the
  next retry dials a new one. Previously every retry reused a connection that had
  stopped responding, so each attempt waited its full timeout and stream creation or
  recovery failed after all retries. An attempt that times out while still fetching
  headers, or on a connection that is still being dialed or only came up during the
  attempt, keeps the connection, so the retry reuses it or continues the dial.

### Documentation

### Internal Changes

### Breaking Changes

### Deprecations

### API Changes
