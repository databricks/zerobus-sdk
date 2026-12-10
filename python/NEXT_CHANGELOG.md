# NEXT CHANGELOG

## Release v1.13.0

### Major Changes

### New Features and Improvements

- Behavior change (no API change): stream creation and recovery retries now wait
  `recovery_backoff_ms` plus random jitter of up to the same amount, instead of a fixed
  `recovery_backoff_ms` interval. The wait is never shorter than `recovery_backoff_ms`;
  with the default 2 s it is 2–4 s per retry. If the server rejects a stream with
  ResourceExhausted and sends a RetryInfo delay, the retry waits at least that delay,
  plus jitter. Recovery of a gRPC stream after a failure also waits once before its
  first reconnect (2–4 s by default), so streams the server drops together don't
  reconnect together. A gRPC stream that ends cleanly from the server reconnects
  immediately; an Arrow Flight rotation that winds down cleanly waits only 0–250 ms.

  With the defaults, 4 retries now wait 8–16 s in total instead of 8 s. A lost gRPC
  stream waits 10–20 s, since its first reconnect also waits. To keep the total retry
  window close to the previous one, lower `recovery_retries`.

- `get_token()` returns the table-scoped OAuth token the SDK uses for its streams,
  with its expiry, to authenticate Zerobus' other [API
  protocols](https://docs.databricks.com/aws/en/ingestion/zerobus-api-protocols)
  (REST, OpenTelemetry, MQTT, Kafka). Every call mints a new token.

### Bug Fixes

- Treat OAuth token endpoint HTTP 408 and 429 as retryable. Stream creation and
  recovery honor `Retry-After` up to 60 s. Standalone token calls still make one
  attempt.
  Migration: the error is now `ZerobusException` instead of
  `NonRetriableException`; update code that caught `NonRetriableException` for a
  token 408 or 429.

- A `FederatedToken` whose `idp_token_supplier` returns an empty or
  whitespace-only string now fails `create_stream` with `NonRetriableException`.
  Before, the SDK sent an empty `subject_token` to the token endpoint.
- Behavior change (no API change): `close()`, sync and async, on a stream other than an
  Arrow Flight stream, persistent streams included, now raises the stream's terminal error
  when a stream failure, such as a dropped connection with `recovery=False`, closed the
  stream while records were still unacknowledged. It returned `None`, so a caller that
  relied on `close()` to flush got no sign that the records were lost. A repeated
  `close()` returns `None` as before. `get_unacked_records()`, `get_unacked_batches()` and
  `recreate_stream()` still work after the error. Arrow Flight streams already raised. If
  your code calls `close()` after handling the stream's failure, expect `close()` to raise
  that failure once, and make sure other cleanup still runs when it raises
  ([#1290](https://github.com/databricks/zerobus-sdk/issues/1290)).

### Documentation

### Internal Changes

- Added end-to-end tests for `FederatedToken` that call `create_stream` against a
  mock token endpoint, covering the exchange request in both modes, token caching
  and isolation, refresh, supplier errors, and token-endpoint errors, on the sync
  and async SDKs.
- Added testing-only private `_no_tls` and `_no_auth` hooks to the sync `ZerobusSdk`
  for the Layer-1 conformance test harness. They work only in a wheel built with
  `--features testing`; otherwise they raise `ValueError`.

- High-volume Rust core per-record, per-batch and per-acknowledgment events and ingest/flush
  spans are now at TRACE instead of DEBUG. To retain these diagnostics, set `RUST_LOG` to enable
  TRACE for `databricks_zerobus_ingest_sdk::stream` and `databricks_zerobus_ingest_sdk::token_cache`.

### Breaking Changes

### Deprecations

### API Changes

- Add `get_token(workspace_url, table_name, client_id, client_secret, workspace_id)`
  to `zerobus` and `zerobus.sdk.sync`, its async counterpart `zerobus.sdk.aio.get_token`,
  and the `OAuthToken` dataclass (`access_token`, `expires_at`), whose `repr` omits
  the access token.
