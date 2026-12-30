# NEXT CHANGELOG

## Release v1.14.0

### Major Changes

### New Features and Improvements

### Bug Fixes

- String arguments such as endpoints, table names, credentials, and stream IDs now
  replace lone surrogates with U+FFFD instead of raising `UnicodeEncodeError`.
  Record payloads are unchanged. An Avro schema with a lone surrogate raises a
  `ValueError` that names `avro_schema`, instead of `UnicodeEncodeError`
  ([#1383](https://github.com/databricks/zerobus-sdk/issues/1383)).
- Behavior change (no API change): a JSON `str` record that contains a lone surrogate
  now raises `ValueError` ("JSON record must be valid UTF-8: it contains a lone
  surrogate") on the ingest calls of JSON streams and `UnaryClient`, for one record
  and for a batch. Before, the SDK encoded the whole `str` with `json.dumps`, so it
  queued one JSON string literal instead of the object, with no error
  ([#1383](https://github.com/databricks/zerobus-sdk/issues/1383)).

  Migration: fix the record text before you ingest it, for example decode the source
  bytes with `errors="replace"` instead of `surrogateescape`, or pass a `dict` (sent
  with `json.dumps`).
- Blocking SDK calls from an `AckCallback` now raise `NonRetriableException` with a
  clear message instead of `PanicException`
  ([#1241](https://github.com/databricks/zerobus-sdk/issues/1241)).

### Documentation

### Internal Changes

### Breaking Changes

### Deprecations

### API Changes
