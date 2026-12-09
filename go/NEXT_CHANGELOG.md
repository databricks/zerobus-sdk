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
  Without an `AckCallback`, the new default changes nothing: before, non-nil options waited
  without a limit, but there were no callbacks to wait for.

### Deprecations

### Bug Fixes

### Documentation

### Internal Changes

### API Changes

- Added the `AckCallback` interface, the `StreamConfigurationOptions.AckCallback` and
  `StreamConfigurationOptions.CallbackMaxWaitTimeMs` fields, and the `CallbackWaitForever`
  constant (Beta).
