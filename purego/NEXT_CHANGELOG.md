# NEXT CHANGELOG

## Release v0.3.0

### New Features and Improvements

### Bug Fixes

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

- `New` returns a non-retryable error for malformed Zerobus endpoints and
  non-empty malformed workspace URLs. OAuth `CreateStream` also returns a
  non-retryable error for a host without a workspace ID in its first DNS label.
  PAT and custom-header streams do not need that label. Use a supported endpoint
  shape and, for OAuth, the correct Zerobus host.
- The SDK now uses `grpc_proxy` and other gRPC proxy variables for gRPC and
  SDK-managed HTTP requests. Check your proxy and bypass environment variables
  before upgrading. A client passed to `WithHTTPClient` keeps its own settings.
- Stream connections now send keepalive pings after 30 seconds without received
  traffic and close the connection if they do not get a reply within 10 seconds.
  If your gRPC server rejects this ping rate, update its policy before upgrading.

### Deprecations

### API Changes
