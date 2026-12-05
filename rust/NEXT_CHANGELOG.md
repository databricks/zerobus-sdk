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

- `DefaultTokenFactory::get_token_with_expiry` returns the table-scoped OAuth token
  the SDK uses for its streams, with its expiry, to authenticate Zerobus' other [API
  protocols](https://docs.databricks.com/aws/en/ingestion/zerobus-api-protocols)
  (REST, OpenTelemetry, MQTT, Kafka). Every call mints a new token. Like
  `schema::fetch_uc_read_token`, it takes a `SchemaFetchOptions` (a 30-second
  timeout by default), requires an `https` workspace URL, doesn't follow redirects,
  and rejects invalid input before sending anything.

### Bug Fixes

- Reconnect Arrow Flight streams within a random 0–250 ms (at most
  `recovery_backoff_ms`) after a server-requested graceful rotation, instead of
  waiting about `recovery_backoff_ms` (2 seconds by default) first. Ingestion no
  longer stalls for the backoff on every routine rotation, and streams rotated
  together still don't reconnect together. A failed reconnect and every real
  failure still back off.
- Token request errors now include only the HTTP status and the OAuth `error` and `error_description` fields, or the Databricks `error_code` and `message` fields, instead of the raw response body. Each value is capped at 256 characters, with control characters and whitespace runs flattened to single spaces. The SDK buffers at most 16 KiB of an error response and omits the details once a chunk would go past that. A response without these fields, or one over that size, is reported as `response body omitted`, and one that could not be read as `response body unreadable`.
- `build_arrow()` now rejects a token set with `.personal_access_token(...)`
  (`pat-auth`, Private Preview) with `ZerobusError::InvalidArgument` before
  connecting. PAT authentication is not available for Arrow Flight streams yet;
  in 3.3.0 the failure only came back from the server after connecting.
- `DefaultTokenFactory::get_token` now fails with a retryable `TokenFetchError` if the
  token endpoint doesn't respond within 30 seconds; it could previously wait forever.
  Rust streams are unaffected, since their recovery timeout already bounds the mint.
- OAuth token requests now fail with a retryable `TokenFetchError` when the connection
  drops or times out while the token response is being read, or drops before any response
  arrives. They previously failed with a non-retryable `InvalidUCTokenError`. This applies
  to stream creation, `DefaultTokenFactory::get_token`, and `schema::fetch_uc_read_token`.

### Documentation

### Internal Changes

- The SDK no longer depends on `tokio-retry`, and `tonic-types` is now a required
  dependency instead of one pulled in by the `arrow-flight` feature. Stream and unary
  retries share one retry loop that reads the server's `RetryInfo` delay.

### Breaking Changes

### Deprecations

### API Changes

- Add `DefaultTokenFactory::get_token_with_expiry(workspace_url, table_name,
  client_id, client_secret, workspace_id, options: &SchemaFetchOptions)` and the
  `OAuthToken` struct (`access_token`, `expires_at`), whose `Debug` output redacts
  the access token.
