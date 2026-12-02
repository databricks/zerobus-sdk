# NEXT CHANGELOG

## Release v3.4.0

### Major Changes

### New Features and Improvements

### Bug Fixes

- `build_arrow()` now rejects a token set with `.personal_access_token(...)`
  (`pat-auth`, Private Preview) with `ZerobusError::InvalidArgument` before
  connecting. PAT authentication is not available for Arrow Flight streams yet;
  in 3.3.0 the failure only came back from the server after connecting.

### Documentation

### Internal Changes

### Breaking Changes

### Deprecations

### API Changes
