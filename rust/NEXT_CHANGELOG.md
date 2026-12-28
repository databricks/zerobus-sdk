# NEXT CHANGELOG

## Release v3.6.0

### Major Changes

### New Features and Improvements

### Bug Fixes

- Report non-temporary 4xx OAuth token endpoint responses as a non-retryable `TokenRequestRejectedError` (with HTTP status and error body) instead of `InvalidUCTokenError`, so a rejected token request no longer claims the UC token has an invalid format.

### Documentation

### Internal Changes

### Breaking Changes

### Deprecations

### API Changes
