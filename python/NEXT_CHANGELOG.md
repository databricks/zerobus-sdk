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
- Added `create_retries` to `StreamConfigurationOptions` and `ArrowStreamConfigurationOptions`,
  and `create_retries(n: int)` to `PersistentStreamBuilder`. It bounds retries for a first open
  separately from reconnects, including stream creation, persistent `build()` and `resume()`,
  and `recreate_stream()` / `recreate_arrow_stream()`. Before this option, limiting first-open
  retries meant lowering `recovery_retries` (which also limits reconnect retries) or disabling
  recovery (no reconnects). With the option unset, the previous behavior remains: the first
  open follows `recovery_retries` when `recovery=True` and is not retried when `recovery=False`.
  An integer `n` retries the first open up to `n` times regardless of `recovery`; other
  non-retryable errors are not retried. While the first open has at least one retry, one
  auth rejection is retried once after the credential is refreshed, and that retry uses
  one of the retries; with `0` an auth rejection is not retried. Reconnects still follow
  `recovery` and `recovery_retries`.

### Bug Fixes

### Documentation

### Internal Changes

### Breaking Changes

### Deprecations

### API Changes

- Added `create_retries: Optional[int] = None` to `StreamConfigurationOptions` and
  `ArrowStreamConfigurationOptions`, and `PersistentStreamBuilder.create_retries(n: int)`.
  The options accept `None` (unset); the builder method takes an integer only. A
  non-integer value, including `bool`, raises `TypeError`; an integer outside
  `0..=4294967295` raises `ValueError`.
