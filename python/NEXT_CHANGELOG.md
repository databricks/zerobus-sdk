# NEXT CHANGELOG

## Release v1.12.0

### Major Changes

### New Features and Improvements

- Added personal access token (PAT) authentication (Private Preview). PAT
  authentication for Zerobus requires server-side enablement.
  Pass `auth=PersonalAccessToken(token)` to `create_stream()` (sync and async), or call
  `personal_access_token(token)` on the persistent stream builder, to authenticate with
  a Databricks PAT created with the `zerobus` API scope. The token stays in the Rust
  core, so no Python callback runs per request, and it is never shown in `repr()`. It
  is compiled into the wheel; no extra is needed. See `examples/sync_example_pat.py`.

### Bug Fixes

### Documentation

- Documented the GCP workspace URL and Zerobus endpoint formats. The formats for
  AWS, Azure, and GCP now live in one [connection URL
  table](https://github.com/databricks/zerobus-sdk/blob/main/README.md#1-connection-urls-and-workspace-id),
  and this SDK's README, examples, proto generator, and API docs link to it instead
  of repeating cloud-specific URLs.
- The examples exit with an error naming the missing environment variable instead of
  falling back to placeholder values.

### Internal Changes

### Breaking Changes

- Behavior change, judged non-breaking, so this release stays a minor (no API change;
  listed here because default retry timing changes): stream creation and recovery
  retries now wait `recovery_backoff_ms` plus random jitter of up to the same amount,
  instead of a fixed `recovery_backoff_ms` interval. The wait is never shorter than
  `recovery_backoff_ms`; with the default 2 s it is 2–4 s per retry. If the server
  rejects a stream with ResourceExhausted and sends a RetryInfo delay, the retry waits
  at least that delay, plus jitter. Recovery of a gRPC stream after a failure also waits
  once before its first reconnect (2–4 s by default), so streams the server drops
  together don't reconnect together. A gRPC stream that ends cleanly from the server
  reconnects immediately; an Arrow Flight rotation waits 0.5–1.5× the base.

  With the defaults, 4 retries now wait 8–16 s in total instead of 8 s. A lost gRPC stream waits 10–20 s, since its first reconnect also waits. To keep the
  total retry window close to the previous one, lower `recovery_retries`.

### Deprecations

### API Changes

- Added `PersonalAccessToken`, exported from `zerobus` and `zerobus.sdk.shared`. It
  raises `ValueError` for an empty token (Private Preview).
- `create_stream(auth=...)` now accepts a `PersonalAccessToken` as well as a
  `FederatedToken`. As before, `auth=` cannot be combined with
  `client_id`/`client_secret` (Private Preview).
- Added `PersistentStreamBuilder.personal_access_token(token)`, taking the token string or
  a `PersonalAccessToken`. It replaces an earlier `oauth()` or `headers_provider()` call,
  and they replace it (Private Preview).
