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
- Behavior change (no API change): stream creation now raises a non-retryable error
  when `StreamConfigurationOptions` sets `max_inflight_records=0` or
  `server_lack_of_ack_timeout_ms=0`, or when `ArrowStreamConfigurationOptions` sets
  `server_lack_of_ack_timeout_ms=0`. The persistent stream builder setters
  `server_lack_of_ack_timeout_ms(0)` and `max_ingest_payload_bytes(0)` now raise
  `ValueError`. Before, a zero in-flight limit made the first ingest wait until the
  stream closed, a zero timeout failed every attempt, and a zero payload limit failed
  every non-empty ingest. Migration: use a value of at least 1.
- Blocking SDK calls from an `AckCallback` now raise `NonRetriableException` with a
  clear message instead of `PanicException`
  ([#1241](https://github.com/databricks/zerobus-sdk/issues/1241)).

### Documentation

### Internal Changes

### Breaking Changes

- Behavior change (no API change): a JSON `str` record that contains a lone surrogate
  now raises `ValueError` ("JSON record must be valid UTF-8: it contains a lone
  surrogate", with the `UnicodeEncodeError` as its cause) on the ingest calls of JSON
  streams and `UnaryClient`, for one record and for a batch. In a batch, the message
  starts with the record's zero-based index, for example "record 3: ". Before, JSON
  streams encoded the whole `str` with `json.dumps`, so they queued one JSON string
  literal instead of the object, with no error. `UnaryClient` raised
  `NonRetriableException`, because the record was not one JSON object
  ([#1383](https://github.com/databricks/zerobus-sdk/issues/1383)).

  Migration: fix the record text before you ingest it, for example decode the source
  bytes with `errors="replace"` instead of `surrogateescape`, or pass a `dict` whose
  strings hold no lone surrogate (sent with `json.dumps`). If you catch
  `NonRetriableException` from `UnaryClient` for such records, catch `ValueError` as
  well.

### Deprecations

### API Changes
