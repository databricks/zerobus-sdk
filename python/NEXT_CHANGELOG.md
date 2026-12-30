# NEXT CHANGELOG

## Release v1.14.0

### Major Changes

### New Features and Improvements

### Bug Fixes

- The Arrow stream `is_closed` property now answers at once and is `True` while
  `close()` runs. Before, on the async Arrow stream it raised `RuntimeError` while
  `close()` ran, and on the sync Arrow stream it waited until a running call, such as
  `flush()` or `close()`, returned ([#1635](https://github.com/databricks/zerobus-sdk/issues/1635)).

### Documentation

### Internal Changes

### Breaking Changes

### Deprecations

### API Changes
