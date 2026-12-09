# NEXT CHANGELOG

## Release v1.11.0

### Major Changes

### New Features and Improvements

### Bug Fixes

- With an updated JNI library, a `TlsOptions.Builder.domainName` value that passes the Java
  builder's checks but is not a DNS name or an IP address now fails stream creation with a
  `NonRetriableException` that names the value. It previously gave a retryable TLS or channel
  creation error, so stream creation retried until its retries ran out.

### Documentation

### Internal Changes

### Breaking Changes

### Deprecations

### API Changes
