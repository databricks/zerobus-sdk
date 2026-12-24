# NEXT CHANGELOG

## Release v1.12.0

### Major Changes

- This version requires a `libzerobus_jni` built from the same release. If you
  load the library from `java.library.path`, rebuild it before you upgrade. The
  SDK rejects an older library when it loads.

### New Features and Improvements

- Behavior change (no API change): a gRPC `FailedPrecondition` rejection is now
  non-retryable. Stream creation fails after one attempt and a lost stream is
  not reconnected when the server answers with `FailedPrecondition` ("the system
  is not in a state required for the operation's execution"), for example when
  ingestion is blocked for the workspace. The status stops recovery where the
  SDK classifies it as a stream error; the one unchanged exception is an error
  trailer answering a gRPC rotation's graceful close, still treated as a clean
  end. Reconnecting cannot change that state, so retrying only delayed the same
  failure while records stayed unacknowledged; the rejection now surfaces as a
  `NonRetriableException`.

  Callers who relied on the automatic retries for this status now get the error
  at once. Correct the failed condition before reopening the stream or calling
  again.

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
- Added `getStats()` to the stream classes (`ZerobusProtoStream`, `ZerobusJsonStream`,
  `ZerobusAvroStream`, `ZerobusArrowStream` and the deprecated `ZerobusStream`). It returns an
  immutable `StreamStats` snapshot with the records in flight, the last acknowledged offset, the
  number of successful reconnects, and the most recent error. It reads in-memory counters and does
  not wait for ingest or acknowledgment work. See the Stream Statistics section of the README. The
  last error also exposes the numeric gRPC status code (`getGrpcStatusCode()`, an `OptionalInt`)
  and the server's `RetryInfo` delay (`getRetryDelay()`, an `Optional<Duration>`), both empty when
  the error has none, so callers can handle errors without parsing messages. A server close that
  ends a stream is recorded as the last error, including one with recovery off.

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

### Documentation

- Added `examples/avro/README.md`, documenting the pre-encoded `byte[]` datum contract (a bare
  Avro binary datum written with the writer schema — not a container file, single-object, or
  Confluent-framed) and that union branch selection for an untagged scalar is
  implementation-defined and differs across SDKs.

### Internal Changes

- Bumped the native JNI ABI version to 9 for the producer id option and the persistent
  stream offset seed. Release a `jni/v*` build from this source before the Java release,
  and rebuild any local macOS dylibs used by the release build.
- Added the `nativeThrowTerminalCause` JNI export, which reads a failed stream's real cause so
  `ensureOpen()` can surface it.
- Bumped the native JNI ABI version to 11 for stream statistics. Release a matching `jni/v*`
  build from this source before the next Java release. The bundled library already matches. If you
  provide `libzerobus_jni` through `java.library.path`, replace it with the matching JNI build, or
  remove it so the SDK loads the bundled one.

### Breaking Changes

### Deprecations

### API Changes

- New public API: `ZerobusSdkBuilder.producerId(String)`.
- New public API: `PersistentStreamBuilder.offsetIdSeed(long)` (in development).
- New public API: `StreamStats`, `StreamStats.LastError`, and `getStats()` on `ZerobusProtoStream`,
  `ZerobusJsonStream`, `ZerobusAvroStream`, `ZerobusArrowStream` and `ZerobusStream`.
