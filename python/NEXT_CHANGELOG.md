# NEXT CHANGELOG

## Release v1.14.0

### Major Changes

### New Features and Improvements

### Bug Fixes

- Batch calls now stop converting a batch at the first record that takes it over the payload
  limit: `ingest_records_offset()` and `ingest_records_nowait()` on streams,
  `ingest_records_offset()` on persistent streams, and unary `ingest_records()`. Before, they
  converted the whole iterable first, so an oversized batch was serialized in full and an endless
  generator never returned. The error is the same `NonRetriableException`
  ([#1334](https://github.com/databricks/zerobus-sdk/issues/1334)).

### Documentation

### Internal Changes

### Breaking Changes

- Behavior change (no API change): `ingest_records_nowait()` now raises `NonRetriableException`
  for a batch over the payload limit. Before, the batch was dropped with no error. Migration:
  catch the exception, or keep each batch under the limit
  ([#1334](https://github.com/databricks/zerobus-sdk/issues/1334)).

### Deprecations

### API Changes
