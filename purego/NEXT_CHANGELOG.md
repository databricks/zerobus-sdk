# NEXT CHANGELOG

## Release v0.3.0

### New Features and Improvements

### Bug Fixes

- A `HeadersProvider` value for a key that ends in `-bin` is now decoded from standard
  base64 (padded or unpadded) before it is sent, so the server gets the original bytes.
  Before, the base64 text itself was sent as the binary value; see Breaking Changes
  ([#1299](https://github.com/databricks/zerobus-sdk/issues/1299)).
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

- A `HeadersProvider` value for a `-bin` key is now base64-decoded before it is sent, and
  a value that is not valid base64 fails stream creation or the unary call with a
  non-retryable error ([#1299](https://github.com/databricks/zerobus-sdk/issues/1299)).
  Migration: base64-encode the value your provider returned to send the same bytes as
  before.

### Deprecations

### API Changes
