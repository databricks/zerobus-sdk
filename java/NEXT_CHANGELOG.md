# NEXT CHANGELOG

## Release v1.13.0

### Major Changes

### New Features and Improvements

### Bug Fixes

- The OAuth token request no longer follows redirects, so the client secret is never
  re-sent to another URL. A redirect now fails with `NonRetriableException` and names
  the redirect target. Each token request now times out after 30 seconds with
  `ZerobusException`; before, a token endpoint that never answered held stream
  creation or recovery until its own timeout
  ([#1210](https://github.com/databricks/zerobus-sdk/issues/1210)).
  Migration: if the workspace URL redirects, set it to the redirect target that the
  error names.

### Documentation

### Internal Changes

### Breaking Changes

### Deprecations

### API Changes
