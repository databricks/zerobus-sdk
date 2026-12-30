# NEXT CHANGELOG

## Release v1.12.0

### New Features and Improvements

- Added an ack callback for streams (Beta). Set `StreamConfigurationOptions.AckCallback` to an
  `AckCallback` to receive `OnAck` calls in the background, in offset order, and an `OnError`
  call with a `*ZerobusError` for each pending record or batch if the stream fails. A panic in a
  callback is recovered and logged. `Close` waits for pending callbacks, so read callback state
  after it; after a failure, `Close` does not wait, and some callbacks may not arrive.
  `StreamConfigurationOptions.CallbackMaxWaitTimeMs` sets how long `Close` waits for pending
  callbacks: nil uses the SDK default of 5000 ms, and `CallbackWaitForever` waits without a limit.
  If a callback still runs when that wait ends, `Close` returns and the SDK frees the native stream
  in the background once the callback returns. A callback that never returns keeps the native
  stream allocated for the life of the process. A second `Close`, including one from a callback,
  returns nil at once.
  Without an `AckCallback`, the new default changes nothing: before, non-nil options waited
  without a limit, but there were no callbacks to wait for.
- Persistent streams take the ack callback too. `CreatePersistentStream`, `ResumePersistentStream`
  and their `WithHeadersProvider` variants call `StreamConfigurationOptions.AckCallback`, and
  `ZerobusPersistentStream.Close` waits for and frees after callbacks as `ZerobusStream.Close` does.

### Deprecations

### Bug Fixes

- `ZerobusStream.Close` now waits for calls already running on the stream before
  it frees it. Calls that start during or after `Close`, including an
  `AckCallback`'s Nowait calls, return a non-retryable closed-stream error instead
  of using the freed stream.

### Documentation

### Internal Changes

### API Changes

- Added the `AckCallback` interface, the `StreamConfigurationOptions.AckCallback` and
  `StreamConfigurationOptions.CallbackMaxWaitTimeMs` fields, and the `CallbackWaitForever`
  constant (Beta).
