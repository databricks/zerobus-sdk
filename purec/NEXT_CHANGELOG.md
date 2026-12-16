# NEXT CHANGELOG

## Release v0.0.1

### Major Changes

### New Features and Improvements

- Behavior change (no API change): stream creation and recovery retries now wait
  `recovery_backoff_ms` plus random jitter of up to the same amount, instead of a fixed
  `recovery_backoff_ms` interval. The wait is never shorter than `recovery_backoff_ms`;
  with the default 2 s it is 2–4 s per retry. PureC does not yet read the server's
  `RetryInfo` delay. Recovery after a lost stream also waits once before its first
  reconnect, and PureC reconnects after a server close with that wait too, unlike the
  Rust core. Once an established stream is lost, recovery makes up to `recovery_retries`
  + 1 reconnect attempts instead of `recovery_retries`. The budget resets after durable
  progress or after the connection stays open for 15 s. With the defaults, 4 retries now
  wait 8–16 s in total instead of 8 s. To keep the total retry window close to the
  previous one, lower `recovery_retries`.

- New `zerobus_stream_builder_set_create_retries` sets the retries of the first open, the
  attempts before the stream is established for the first time, separately from
  `recovery_retries`. Unset (the default), the first open keeps today's behavior:
  up to `recovery_retries` retries with recovery on, none with recovery off. Set to 0, a
  refused first open fails the build after one attempt, without the one credential retry
  for an auth rejection. Set to n, the first open gets up to n retries of a retryable
  failure even with recovery off. The one credential retry after an auth rejection counts
  as one of them, so the first open makes at most n + 1 attempts. Reconnects after a lost
  stream still follow recovery and `recovery_retries`.

- New `zerobus_sdk_builder_set_producer_id` sets a producer id: the name of the
  application or component that writes the data. The SDK sends it as a `producer/<id>`
  product in the user-agent header, after the SDK prefix and before the application name.
  It returns `ZEROBUS_STATUS_INVALID_ARGUMENT` and keeps the earlier id if the trimmed id
  is longer than 128 bytes or holds a byte outside ASCII letters, digits and
  ``!#$%&'*+-.^_`|~/``. Surrounding Unicode whitespace is trimmed, and a blank id
  clears it.

### Bug Fixes

### Documentation

### Internal Changes

### Breaking Changes

### Deprecations

### API Changes

- Added `zerobus_stream_builder_set_create_retries(zerobus_stream_builder_t *, uint32_t,
  zerobus_error_t **)`.
- Added `zerobus_sdk_builder_set_producer_id(zerobus_sdk_builder_t *, zerobus_string_view_t,
  zerobus_error_t **)`.
