# NEXT CHANGELOG

## Release v1.13.0

### Major Changes

### New Features and Improvements

- Added multiplexed streams (Beta). `create_multiplexed_stream(table_properties, auth,
  stream_count, *, options=None)` on the sync and async `ZerobusSdk` opens
  `stream_count` (1 to 64) sub-streams to one table and distributes records round-robin
  across them, to raise throughput when one stream is the bottleneck; there is no global
  order across sub-streams. `auth` takes `OAuth`, a headers provider, a
  `FederatedToken`, or a `PersonalAccessToken`. Ingest calls return an opaque `int` message
  ID (not ordered, may be negative) for `wait_for_message_id()`, and `flush()` confirms
  every sub-stream. A `MultiplexedAckCallback` in `MultiplexedStreamOptions` receives
  message IDs. The `max_inflight_records` budget is divided across sub-streams and must
  be at least `stream_count`. Sync multiplexed streams are thread-safe. See
  `examples/sync_example_multiplexed.py` and `examples/async_example_multiplexed.py`.

### Bug Fixes

- Fixed a hang of the whole process when two `AckCallback` methods raised an exception at
  the same time on different threads (for example, callbacks of two streams). (#1284)

### Documentation

### Internal Changes

### Breaking Changes

### Deprecations

### API Changes

- Added `ZerobusSdk.create_multiplexed_stream()`, `MultiplexedStream` (in `zerobus.sdk.sync`
  and `zerobus.sdk.aio`), `MultiplexedStreamOptions` (a `StreamConfigurationOptions` whose
  `ack_callback` takes a `MultiplexedAckCallback`), `MultiplexedAckCallback`, and `OAuth`,
  exported from `zerobus` and `zerobus.sdk.shared` (Beta). A plain
  `StreamConfigurationOptions` with `ack_callback` set raises `ValueError` for a multiplexed
  stream, and `create_stream()` raises `ValueError` for a `MultiplexedStreamOptions` with
  `ack_callback` set.
- `StreamConfigurationOptions` can now be subclassed in Python; a subclass with its own
  `__init__` passes the options on with `super().__init__(**kwargs)`.
