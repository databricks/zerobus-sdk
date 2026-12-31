# NEXT CHANGELOG

## Release v0.3.0

### New Features and Improvements

### Bug Fixes

- Timeout errors for stream open and unary attempts now report
  `codes.DeadlineExceeded` through `status.Code`. They reported `codes.Unknown`, or
  for a unary attempt the inner RPC status, for example `codes.Canceled`.
  Lack-of-ack errors and the `WithFlushTimeout` deadline of `Flush`, `WaitForOffset`
  and `Close` report the same code. On a stream, a caller's context that ends first
  keeps its own error, and a server status that arrives as an open attempt times out keeps its
  code. Error messages and retryability are unchanged. Code that retries on
  `codes.DeadlineExceeded` should check `Retryable(err)`: the flush, wait and close
  deadline errors are not retryable
  ([#1215](https://github.com/databricks/zerobus-sdk/issues/1215)).

- `Flush`, `WaitForOffset` and `Close` no longer fail with a timeout or context error
  when the records they wait for are already acknowledged. Before, an ack that reached
  the target just as `WithFlushTimeout` or the caller's context ran out could still fail
  the wait, so an application that replays after a failed `Flush` wrote those records
  twice.

- A stream open attempt that times out after its stream RPC started on a dedicated
  per-stream connection that was up at that moment now closes that connection, so the
  next retry dials a new one. Previously every retry reused a connection that had
  stopped responding, so each attempt waited its full timeout and stream creation or
  recovery failed after all retries. An attempt that times out while still fetching
  headers, or on a connection that is still being dialed or only came up during the
  attempt, keeps the connection, so the retry reuses it or continues the dial.
- OAuth streams and OAuth unary clients now derive the workspace ID from the
  host in a `dns:///` Zerobus endpoint.
- A Zerobus endpoint with an IPv6 zone, such as `https://[fe80::1%25eth0]:443` or
  `dns:///[fe80::1%25eth0]:443`, now works. Before, the SDK built a gRPC target that
  did not parse, so `New` (with a shared connection) or stream creation failed.
- A late auth rejection of an OAuth stream no longer drops a newer token that another
  stream or unary client of the same SDK already fetched. The rejected attempt now
  invalidates only the token it sent, so the next attempt reuses the newer token instead
  of fetching another one ([#1332](https://github.com/databricks/zerobus-sdk/issues/1332)).
- Stream creation rejects a table name that is not `catalog.schema.table` with a
  non-retryable error before it connects, with any headers provider. Before, an OAuth
  stream failed only when it minted a token, and the error was retryable, so stream
  creation retried until its retries ran out
  ([#1331](https://github.com/databricks/zerobus-sdk/issues/1331)).
- Stream creation with `WithProto` rejects descriptor bytes that do not parse as a
  `DescriptorProto` with a non-retryable error before it connects. Before, the SDK sent
  them to the server, and the error came from the server or from the first JSON ingest
  ([#1281](https://github.com/databricks/zerobus-sdk/issues/1281)).

### Documentation

### Internal Changes

### Breaking Changes

- `New` now rejects Zerobus endpoints with a non-root path, query, fragment, or
  userinfo, or a port outside 1 to 65535. It rejects resolver targets other than
  `dns:///` and HTTPS URLs. A non-empty workspace URL must use `https://`;
  `http://` is allowed only for loopback hosts. Workspace URLs must not include
  userinfo, a query, a fragment, or a port outside 1 to 65535. These checks also
  apply to PAT and custom-header SDKs.
  Migration: use a bare host, `host:port`, an HTTPS URL, or `dns:///host:port`;
  pass an `https://` workspace URL, or an empty string for PAT and custom-header
  SDKs.
- SDK-managed gRPC and HTTP requests use gRPC proxy variables in the documented
  order. `New` checks proxy URLs selected for the Zerobus host and any non-empty
  workspace host. Other schemes make `New` fail permanently. `GetToken` requests
  with such a proxy fail with a non-retryable error. Scheme-less values use
  `http://`. A proxy port outside 1 to 65535 fails the same way.
  Routing changes for users who already set proxy variables:
  - For HTTPS requests, `grpc_proxy` and `GRPC_PROXY` now win over `https_proxy`.
    Go's default client uses `https_proxy` and ignores `grpc_proxy`.
  - `http_proxy` now applies to HTTPS and gRPC traffic when `https_proxy` is
    unset, so a host with only `http_proxy` set no longer connects directly. Go's
    default client uses `http_proxy` only for `http://` requests.
  - `no_grpc_proxy` now wins over `no_proxy`. When it is set, `no_proxy` is
    ignored.
  - CIDR and `host:port` entries in the bypass variables no longer bypass the
    proxy. Go's default client matches them.
  - A `*.example.com` entry, or a `*` inside a list such as `localhost,*`, no
    longer bypasses the proxy. Go's default client reads `*.example.com` as a
    subdomain match and any `*` entry as a bypass for all hosts.
  Migration: use an `http://` or `https://` proxy URL. Make sure `grpc_proxy` and
  `https_proxy` name the proxy you expect. Use host names in `no_proxy`, not CIDR
  or port entries. Use `.example.com` for subdomains, and `*` only as the whole
  value.
- Stream connections send keepalive pings after 30 seconds without received
  traffic and close if they do not get a reply within 10 seconds. On Linux,
  grpc-go also sets `TCP_USER_TIMEOUT` to 10 seconds on a plain TCP connection
  (a direct connection, or an `http://` proxy connection that sent no data after
  its CONNECT reply), so data without an acknowledgment for that long closes the
  connection. It does not apply through an `https://` proxy.
  Migration: allow this ping interval and timeout on the gRPC server.
- A `HeadersProvider` value for a `-bin` key is now decoded from standard base64 (padded
  or unpadded) before it is sent, so the server gets the original bytes. Before, the
  base64 text itself was sent as the binary value. A value that is not valid base64 fails
  stream creation, a stream reconnect, or the unary call with a non-retryable error
  ([#1299](https://github.com/databricks/zerobus-sdk/issues/1299)). Migration:
  base64-encode the value your provider returned to send the same bytes as before.
  Trim surrounding spaces from it first: before, the SDK trimmed them from `-bin` values
  too.

### Deprecations

### API Changes
