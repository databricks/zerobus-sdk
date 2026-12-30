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
- OAuth streams and OAuth unary clients now derive the workspace ID from the
  host in a `dns:///` Zerobus endpoint.

### Documentation

### Internal Changes

### Breaking Changes

- `New` now rejects Zerobus endpoints with a non-root path, query, fragment, or
  userinfo. It rejects resolver targets other than `dns:///` and HTTPS URLs. A
  non-empty workspace URL must use `https://`; `http://` is allowed only for
  loopback hosts. Workspace URLs must not include userinfo, a query, or a
  fragment. These checks also apply to PAT and custom-header SDKs.
  Migration: use a bare host, `host:port`, an HTTPS URL, or `dns:///host:port`;
  pass an `https://` workspace URL, or an empty string for PAT and custom-header
  SDKs.
- SDK-managed gRPC and HTTP requests use gRPC proxy variables in the documented
  order. `New` checks selected proxy URLs for the Zerobus and non-empty workspace
  hosts; schemes other than `http` and `https` make it fail permanently. Requests
  from `GetToken` with such a proxy fail with a non-retryable error. Scheme-less
  values use `http://`.
  Migration: use an `http://` or `https://` proxy URL and review bypass variables.
- Stream connections send keepalive pings after 30 seconds without received
  traffic and close if they do not get a reply within 10 seconds. On Linux,
  grpc-go also sets `TCP_USER_TIMEOUT` to 10 seconds, so data without an
  acknowledgment for that long closes the connection.
  Migration: allow this ping interval and timeout on the gRPC server.

### Deprecations

### API Changes
