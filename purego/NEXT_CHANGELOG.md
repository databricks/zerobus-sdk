# NEXT CHANGELOG

## Release v0.3.0

### New Features and Improvements

- gRPC and SDK-managed HTTP requests now use the gRPC proxy environment variable
  order. Open streams send HTTP/2 keepalive pings after 30 seconds without
  received traffic and wait 10 seconds for a reply.

### Bug Fixes

- `New` now rejects invalid Zerobus endpoints and malformed non-empty workspace
  URLs before a stream opens. The non-retryable error names the invalid field.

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

- `New` rejects unsupported gRPC resolver schemes and hosts that cannot supply
  an OAuth workspace ID, even with custom headers or PATs. Replace these targets
  with a supported endpoint before upgrading.
- The SDK now uses `grpc_proxy` and other gRPC proxy variables for gRPC and
  SDK-managed HTTP requests. Check your proxy and bypass environment variables
  before upgrading. A client passed to `WithHTTPClient` keeps its own settings.
- Stream connections now send keepalive pings after 30 seconds without received
  traffic and close the connection if they do not get a reply within 10 seconds.
  If your gRPC server rejects this ping rate, update its policy before upgrading.

### Deprecations

### API Changes
