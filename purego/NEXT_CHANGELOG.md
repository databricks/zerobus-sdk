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
- OAuth streams now derive the workspace ID from the host in a `dns:///`
  Zerobus endpoint.

### Documentation

### Internal Changes

### Breaking Changes

- `New` now rejects Zerobus endpoints with a non-root path, query, fragment, or
  userinfo. It rejects resolver targets other than `dns:///` and HTTPS URLs, and
  malformed non-empty workspace URLs.
  Migration: use a bare host, `host:port`, an HTTPS URL, or `dns:///host:port`.
- SDK-managed gRPC and HTTP requests use gRPC proxy variables in the documented
  order. Proxy URLs with schemes other than `http` and `https` make `New` fail;
  scheme-less values use `http://`.
  Migration: use an `http://` or `https://` proxy URL and review bypass variables.
- Stream connections send keepalive pings after 30 seconds without received
  traffic and close if they do not get a reply within 10 seconds.
  Migration: allow this ping interval and timeout on the gRPC server.

### Deprecations

### API Changes
