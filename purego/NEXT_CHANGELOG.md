# NEXT CHANGELOG

## Release v0.3.0

### New Features and Improvements

- Speed up JSON-to-protobuf conversion with indexed field lookup and by skipping
  unnecessary collection-null validation.

### Bug Fixes

- Allow a second JSON producer to convert while another waits for stream capacity.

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
