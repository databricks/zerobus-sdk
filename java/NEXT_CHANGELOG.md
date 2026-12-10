# NEXT CHANGELOG

## Release v1.10.0

### Major Changes

### New Features and Improvements

- Behavior change (no API change): stream creation and recovery retries now wait
  `recoveryBackoffMs` plus random jitter of up to the same amount, instead of a fixed
  `recoveryBackoffMs` interval. The wait is never shorter than `recoveryBackoffMs`; with
  the default 2 s it is 2–4 s per retry. If the server rejects a stream with
  ResourceExhausted and sends a RetryInfo delay, the retry waits at least that delay,
  plus jitter. Recovery of a gRPC stream after a failure also waits once before its
  first reconnect (2–4 s by default), so streams the server drops together don't
  reconnect together. A gRPC stream that ends cleanly from the server reconnects
  immediately; an Arrow Flight rotation that winds down cleanly waits only 0–250 ms.

  With the defaults, 4 retries now wait 8–16 s in total instead of 8 s. A lost gRPC
  stream waits 10–20 s, since its first reconnect also waits. To keep the total retry
  window close to the previous one, lower `recoveryRetries`.

### Bug Fixes

### Documentation

### Internal Changes

### Breaking Changes

- Behavior change (no API change): `TlsOptions.Builder.domainName(...)` now only sets
  the name the server certificate is checked against, as its Javadoc says. The SDK keeps
  sending the endpoint host name in TLS SNI; it used to send the domain name there too.
  A proxy that routes on SNI and presents a certificate for its own name now sees the
  destination host. The certificate chain is still verified, and the certificate must
  still name the domain name. Migration: if you relied on `domainName(...)` to change
  the SNI, for example to dial an IP address or a port-forward in front of a proxy that
  routes on SNI, use the host name the proxy routes on as the endpoint host, and resolve
  it to that address in DNS or `/etc/hosts`. With an IP address as the endpoint host,
  the SDK now sends no SNI. The change comes from the Rust core, so it ships with the
  next `jni/v*` release built from this source.

### Deprecations

### API Changes
