# NEXT CHANGELOG

## Release v1.12.0

### New Features and Improvements

### Deprecations

### Bug Fixes

- The OAuth token request no longer follows redirects, so the client secret is never
  re-sent to another URL. A redirect now fails with a non-retryable `ZerobusError`
  (`IsRetryable` false) that names the redirect target. Each token request now times
  out after 30 seconds with a retryable `ZerobusError` (`IsRetryable` true); before, a
  token endpoint that never answered held stream creation or recovery until its own
  timeout ([#1210](https://github.com/databricks/zerobus-sdk/issues/1210)).
  Migration: if the workspace URL redirects, set it to the base URL of the redirect
  target (without `/oidc/v1/token`).

### Documentation

### Internal Changes

### API Changes
