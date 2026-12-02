# NEXT CHANGELOG

## Release v0.0.1

### Major Changes

### New Features and Improvements

### Bug Fixes

### Documentation

### Internal Changes

### Breaking Changes

- Behavior change, judged non-breaking, so this release stays a minor (no API change;
  listed here because default retry timing changes): stream creation and recovery
  retries now wait `recovery_backoff_ms` plus random jitter of up to the same amount,
  instead of a fixed `recovery_backoff_ms` interval. The wait is never shorter than
  `recovery_backoff_ms`; with the default 2 s it is 2–4 s per retry. PureC does not yet
  read the server's `RetryInfo` delay. Recovery after a lost stream also waits once
  before its first reconnect, and PureC reconnects after a server close with that wait
  too, unlike the Rust core. Once an established stream is lost, recovery makes up to
  `recovery_retries` + 1 reconnect attempts instead of `recovery_retries`. The budget
  resets after durable progress or after the connection stays open for 15 s. With the
  defaults, 4 retries now wait 8–16 s in total instead of 8 s. To keep the total retry
  window close to the previous one, lower `recovery_retries`.

### Deprecations

### API Changes
