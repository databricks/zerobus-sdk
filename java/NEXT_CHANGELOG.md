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
- Added `createRetries` to `StreamConfigurationOptions`, `ArrowStreamConfigurationOptions`,
  and `StreamBuilder` to set the retries for the first open of a stream on its own. The
  first open is the connection made when the stream is created. Unset by default, so it still
  uses `recoveryRetries` when `recovery` is on and makes one attempt when it is off. A value
  that is set applies even when `recovery` is off: the first open is retried up to that many
  times, and a lost stream is still not reconnected. `0` fails a refused open after one
  attempt and does not retry an authentication rejection, while reconnects still follow
  `recovery` and `recoveryRetries`. Use it to fail fast without
  turning off reconnects. A stream opened by `recreateStream` or
  `recreateArrowStream` is a first open too. `PersistentStreamBuilder` (in development)
  has `createRetries` too, which covers both `build()` and `resume()`. A retry of a
  persistent `build()` is not idempotent: the create request carries no client-supplied ID, so
  a lost response can leave an orphaned stream. A retry of `resume()` is safe. Use
  `createRetries(0)` to keep `build()` to one attempt; it also makes `resume()` on the same
  builder a single attempt, so use a builder without it for `resume()`. Each retry waits between
  `recoveryBackoffMs` and twice that (2-4 s by default). A longer server RetryInfo delay, or a
  token endpoint's `Retry-After` after a 408 or 429 (honored up to 60 s), takes its place in
  both. Without a longer server delay, `n` retries wait between `n` and `2n` times
  `recoveryBackoffMs`, plus up to `n+1` attempts, each bounded by `recoveryTimeoutMs` (15 s by
  default).

### Bug Fixes

- TLS certificate files from `TlsOptions` are read on a background thread, one
  read at a time per channel or Arrow stream, so a slow certificate volume no
  longer stalls other streams. A read that hangs fails stream creation or recovery after the recovery
  timeout, and the next attempt uses that read once it ends.
- For JSON, protobuf and Avro streams, a rotated client certificate and key no
  longer replace a working channel before the new one reaches the server: when
  the server rejects the new identity, a retry uses the previous channel. A
  stream's first open on its own connection, the `connectionPerStream(true)`
  default, has no previous channel to go back to, and Arrow streams never go
  back: each attempt opens a new channel from the current files. A changed CA
  file or domain name keeps no previous channel, so a removed CA is not trusted
  again, even when the new settings can't be used.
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
- `flush()` and `waitForOffset()` no longer throw a retryable timeout error for an
  offset that the server acknowledged just before the timeout, so a retry does not
  write the record twice.
- A negative value from the legacy `setMaxInflightRecords` or `setMaxInflightBatches` reaches
  the native core as a huge value. Stream creation with it now fails with a non-retryable
  exception. Before, the create never completed.
- A `maxInflightRecords` value whose memory cannot be reserved now makes stream creation fail
  with a non-retryable exception. Before, it crashed the process.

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
- The current native ABI version also covers the `createRetries()` read on stream option objects.

### Breaking Changes

### Deprecations

### API Changes

- New public API: `ZerobusSdkBuilder.producerId(String)`.
- New public API: `PersistentStreamBuilder.offsetIdSeed(long)` (in development).
- New public API: `StreamBuilder.createRetries(int)`,
  `PersistentStreamBuilder.createRetries(int)`, `setCreateRetries(int)` on the stream and Arrow
  options builders, and `createRetries()` returning `OptionalInt` on both option classes. Unset
  is `OptionalInt.empty()`.
