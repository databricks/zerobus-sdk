# NEXT CHANGELOG

## Release v1.7.0

### Major Changes

### New Features and Improvements

- Added `ZerobusSdkOptions.producerId`, which sets a producer id: the name of
  the application or component that writes the data. The SDK sends it as a
  `producer/<id>` token in the `user-agent` header, after the SDK prefix and
  before the application name. A blank value means no producer id. The
  `ZerobusSdk` constructor trims the id, then throws if it is longer than 128
  bytes or holds a byte outside ASCII letters, digits and ``!#$%&'*+-.^_`|~/``.
  It also throws if a producer id is set and the application name is not ASCII.
  A `user-agent` from a headers provider must be ASCII: the SDK does not
  check it, and the server drops a non-ASCII `user-agent`. The default
  `user-agent` is unchanged.

- `StreamConfigurationOptions` and `ArrowStreamConfigurationOptions` gain
  `createRetries`, which sets the number of retries of the first open of the stream
  independently of recovery. An explicit value retries the first open up to that many
  times even when `recovery` is false, while reconnects of a lost stream still follow
  `recoveryRetries` when recovery is enabled. Previously, turning off first-open retries
  meant `recoveryRetries: 0` (which also removes reconnect retries) or `recovery: false`
  (no reconnects). Leaving `createRetries` unset keeps the current behavior: the first
  open follows `recoveryRetries` when `recovery` is true and makes a single attempt
  when it is false. The value must be an integer from 0 to 4294967295 inclusive;
  otherwise the create call rejects with an invalid-argument error. It applies to
  `createStream`, `createStreamWithPersonalAccessToken`, and `createArrowStream`, and to
  the matching `recreate*` calls.

### Bug Fixes

- Token request errors now include only the HTTP status and the OAuth `error`
  and `error_description` fields (or the Databricks `error_code` and `message`
  fields), each capped at 256 characters with control, whitespace and invisible
  format characters flattened to single spaces, instead of the raw response
  body. A response without these fields is reported as `response body omitted`,
  and one that could not be read as `response body unreadable`. HTTP 408 and 429
  are unchanged: they report the status and any `Retry-After` hint.
  Migration: code that matched the server's raw error text should match those
  fields instead.

### Documentation

- Corrected the Avro value conventions in the README and `examples/avro/README.md`: a plain
  `number` that isn't a safe integer is rejected with an error on a `long` (and on
  `timestamp-micros`), not silently truncated — use a `BigInt`. Also noted that a `Date` carries
  only millisecond resolution on `timestamp-micros` / `local-timestamp-micros`; pass a `BigInt` of
  microseconds for sub-millisecond precision.

### Internal Changes

### Breaking Changes

### Deprecations

### API Changes

- `ZerobusSdkOptions` gains `producerId`.
- `StreamConfigurationOptions` and `ArrowStreamConfigurationOptions` gain an optional
  `createRetries?: number` field. Values outside the integer range 0–4294967295
  cause stream creation to reject with an invalid-argument error.
