# NEXT CHANGELOG

## Release v3.4.0

### Major Changes

### New Features and Improvements

- Behavior change (no API change): stream creation and recovery retries, and unary
  `InsertRecords` retries, now wait `recovery_backoff_ms` plus random jitter of up to
  the same amount, instead of a fixed `recovery_backoff_ms` interval. The wait is never
  shorter than `recovery_backoff_ms`; with the default 2 s it is 2–4 s per retry. If the
  server rejects a stream or a unary call with ResourceExhausted and sends a RetryInfo
  delay, the retry waits at least that delay, plus jitter. Recovery of a gRPC stream
  after a failure also waits once before its first reconnect (2–4 s by default), so
  streams the server drops together don't reconnect together. A gRPC stream that ends
  cleanly from the server reconnects immediately; an Arrow Flight rotation that
  winds down cleanly waits only 0–250 ms (see Bug Fixes).

  With the defaults, 4 retries now wait 8–16 s in total instead of 8 s. A lost gRPC
  stream waits 10–20 s, since its first reconnect also waits. To keep the total retry
  window close to the previous one, lower `recovery_retries`.

### Bug Fixes

- Support Arrow Flight stats exporters on multiplexed streams. Batch event offsets
  use packed message IDs so byte statistics and acknowledgments from different
  lanes cannot collide.
- Bound replacement dictionary Flight messages by compacting dictionary values
  after row splitting. Large dictionaries no longer follow every small slice
  unchanged. Splitting remains inside the SDK's logical batch and recovery
  boundary; an unsplittable row fails before any data from that batch is queued.
- Reconnect Arrow Flight streams within a random 0–250 ms (at most
  `recovery_backoff_ms`) after a server-requested graceful rotation, instead of
  waiting about `recovery_backoff_ms` (2 seconds by default) first. Ingestion no
  longer stalls for the backoff on every routine rotation, and streams rotated
  together still don't reconnect together. A failed reconnect and every real
  failure still back off.

### Documentation

### Internal Changes

- The SDK no longer depends on `tokio-retry`, and `tonic-types` is now a required
  dependency instead of one pulled in by the `arrow-flight` feature. Stream and unary
  retries share one retry loop that reads the server's `RetryInfo` delay.

- The SDK now requires tonic 0.14.6 or later, for its custom certificate verifier
  support, and depends on `tokio-rustls` and `rustls-native-certs` directly. Both were
  already in its dependency graph.

### Breaking Changes

- Behavior change (no API change): `TlsSettings::with_domain_name` now only sets the
  name the server certificate is checked against, as its documentation says. The SDK
  keeps sending the endpoint host name in TLS SNI; it used to send the domain name there
  too. A proxy that routes on SNI and presents a certificate for its own name now sees
  the destination host. The certificate chain is still verified, and the certificate
  must still name the domain name. Migration: if you relied on `with_domain_name` to
  change the SNI, for example to dial an IP address or a port-forward in front of a
  proxy that routes on SNI, use the host name the proxy routes on as the endpoint host,
  and resolve it to that address in DNS or `/etc/hosts`. With an IP address as the
  endpoint host, the SDK now sends no SNI.

- The SDK now needs Rust 1.88 or later to build with its default features. It requires
  tonic 0.14.6 for the domain-name verifier above, and tonic 0.14.6 declares
  `rust-version = "1.88"`. The `arrow-flight` and `avro` features already needed 1.88.

### Deprecations

### API Changes
