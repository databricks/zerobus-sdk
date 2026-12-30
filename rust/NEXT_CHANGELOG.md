# NEXT CHANGELOG

## Release v3.6.0

### Major Changes

### New Features and Improvements

### Bug Fixes

- `ZerobusStream::close()` called again after an earlier `close()` was cancelled
  while teardown ran now resumes that teardown and returns its flush result. It used
  to flush again or return `Ok(())` at once, even with records still unacknowledged.
- The OAuth token request of a stream or unary client, of `FederatedTokenProvider` and
  of `DefaultTokenFactory::get_token` now times out after 30 seconds with a retryable
  `TokenFetchError`; before, a token endpoint that never answered held stream creation
  or recovery until its own timeout. The SDK also no longer panics when the HTTP client
  for that request can't be built; it returns a non-retryable `InvalidStateError`
  ([#1210](https://github.com/databricks/zerobus-sdk/issues/1210)).

### Documentation

### Internal Changes

- Native bindings can close a gRPC stream while in-flight operations retain it. Only teardown takes the shutdown lock.

### Breaking Changes

- The OAuth token request of a stream or unary client, of `FederatedTokenProvider` and
  of `DefaultTokenFactory::get_token` no longer follows redirects, so the client secret
  or subject token is never re-sent to another URL. A redirect fails with a
  non-retryable `InvalidUCEndpointError` that names the `Location` target.
  `DefaultTokenFactory::get_token_with_expiry` and `fetch_uc_read_token`, which already
  refused redirects, now return `InvalidUCEndpointError` for one instead of
  `InvalidUCTokenError` ([#1210](https://github.com/databricks/zerobus-sdk/issues/1210)).
  Migration: if the workspace URL redirects, check that the target is your workspace
  URL (see ["Connection URLs and Workspace ID"](https://github.com/databricks/zerobus-sdk/blob/main/README.md#1-connection-urls-and-workspace-id)
  in the top-level README), then set the workspace URL to its base URL (without
  `/oidc/v1/token`).

### Deprecations

### API Changes
