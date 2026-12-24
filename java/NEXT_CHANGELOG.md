# NEXT CHANGELOG

## Release v1.12.0

### Major Changes

- This version requires a `libzerobus_jni` built from the same release. If you
  load the library from `java.library.path`, rebuild it before you upgrade. The
  SDK rejects an older library when it loads.

### New Features and Improvements

- Added `ZerobusSdkBuilder.producerId(String)`, which sets a producer id: the
  name of the application or component that writes the data. The SDK sends it as
  a `producer/<id>` token in the `user-agent` header, after the SDK prefix and
  before the application name. `null` or a blank value means no producer id, and
  the last call wins. `build()` trims the id, then throws
  `NonRetriableException` if it is longer than 128 bytes or holds a byte outside
  ASCII letters, digits and ``!#$%&'*+-.^_`|~/``. `build()` also throws it if a
  producer id is set and the application name is not ASCII. A `user-agent` from
  a headers provider must be ASCII: the SDK does not check it, and the server
  drops a non-ASCII `user-agent`. The default `user-agent` is unchanged.
- Added `PersistentStreamBuilder.offsetIdSeed(long)` (persistent streams, in development),
  which sets the offset of the first record of a new stream. Without it the stream starts at 0,
  as before. The seed must be from 0 to 2^62; the setter throws `IllegalArgumentException`
  otherwise. A stream created with a seed above 0 reports `seed - 1` from
  `getResumeWatermark()`. `resume()` throws `IllegalStateException` when a seed is set, even
  0. A server without seed support ignores a seed above 0, and the stream then fails on its
  first record.

### Bug Fixes

- Behavior change (no API change): when a non-persistent stream fails on its own,
  `ingestRecordOffset()`, `ingestRecordsOffset()`, Arrow `ingestBatch()`, the deprecated
  `ingestRecord()`, and the replay inside `recreateStream()` / `recreateArrowStream()`, now
  throw the stream's real cause instead of a generic `NonRetriableException("Stream is closed")`:
  a terminal failure throws
  `NonRetriableException`, a transient one a retryable `ZerobusException`. `flush()` and
  `waitForOffset()` throw that cause only while the records they wait for are still
  unacknowledged; once those records are acknowledged they return normally, and the next
  ingest call throws the cause. The stream stays closed, so recover with
  `recreateStream(...)` rather than retrying the call. `recreateStream()` /
  `recreateArrowStream()` surface that cause as the cause of the `RuntimeException` their
  future fails with. Using a stream after `close()` stays non-retryable, and persistent
  streams are unchanged.
- The deprecated `recreateStream(ZerobusStream)` now re-ingests the unacknowledged records of a
  stream that failed on its own and was not closed first. It previously replayed none of them,
  losing them. If they can't be read, its future fails.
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

### Internal Changes

- Bumped the native JNI ABI version to 9 for the producer id option and the persistent
  stream offset seed. Release a `jni/v*` build from this source before the Java release,
  and rebuild any local macOS dylibs used by the release build.
- Added the `nativeThrowTerminalCause` JNI export, which reads a failed stream's real cause so
  `ensureOpen()` can surface it.

### Breaking Changes

### Deprecations

### API Changes

- New public API: `ZerobusSdkBuilder.producerId(String)`.
- New public API: `PersistentStreamBuilder.offsetIdSeed(long)` (in development).
