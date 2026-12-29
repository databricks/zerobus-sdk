# NEXT CHANGELOG

## Release v0.3.0

### New Features and Improvements

- Speed up JSON-to-protobuf conversion, mostly for wide tables: field lookup
  uses the descriptor index, and the null-collection check runs only when the
  schema has collections and the record contains `null`.

### Bug Fixes

- JSON ingestion into a proto stream no longer blocks other producers while one
  waits for stream capacity; previously only one conversion per stream ran at a
  time.

- Accept nullable arrays and maps in fetched table schemas. JSON ingestion on a
  protobuf stream still rejects null collections, elements, and map values.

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
