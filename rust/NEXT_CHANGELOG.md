# NEXT CHANGELOG

## Release v3.5.0

### Major Changes

### New Features and Improvements

- Added `ArrowSchemaOptions::omit_columns_with_defaults` (`arrow-flight` feature).
  When set, `arrow_schema_from_uc_columns_with_options` and
  `arrow_schema_from_uc_schema_with_options` leave out top-level columns that have a
  column `DEFAULT` value, so the server can fill the default for them. The default is
  `false`, so existing callers see no change; it may become `true` in a future release.

### Bug Fixes

### Documentation

### Internal Changes

### Breaking Changes

### Deprecations

### API Changes
