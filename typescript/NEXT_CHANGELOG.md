# NEXT CHANGELOG

## Release v1.6.0

### Major Changes

### New Features and Improvements

- Arrow Flight streams now compress IPC payloads with ZSTD by default. Leaving
  `ArrowStreamConfigurationOptions.ipcCompression` unset now means `IpcCompressionType.Zstd`
  instead of no compression. To keep sending uncompressed payloads, set it to the new
  `IpcCompressionType.None`.

- Behavior change (no API change): stream creation and recovery retries now wait
  `recoveryBackoffMs` plus random jitter of up to the same amount, instead of a fixed
  `recoveryBackoffMs` interval. The wait is never shorter than `recoveryBackoffMs`; with
  the default 2 s it is 2–4 s per retry. If the server rejects a stream with
  ResourceExhausted and sends a RetryInfo delay, the retry waits at least that delay,
  plus jitter. Recovery of a gRPC stream after a failure also waits once before its
  first reconnect (2–4 s by default), so streams the server drops together don't
  reconnect together. A gRPC stream that ends cleanly from the server reconnects
  immediately; an Arrow Flight rotation that winds down cleanly waits only 0–250 ms.

  With the defaults, 4 retries now wait 8–16 s in total instead of 8 s. A lost gRPC
  stream waits 10–20 s, since its first reconnect also waits. To keep the total retry
  window close to the previous one, lower `recoveryRetries`.

- `StreamConfigurationOptions` and `ArrowStreamConfigurationOptions` gain
  `createRetries`, which sets the number of retries of the first open of the stream
  independently of recovery. An explicit value retries the first open up to that many
  times even when `recovery` is false, while reconnects of a lost stream still follow
  `recoveryRetries` when recovery is enabled. Previously, turning off first-open retries
  meant `recoveryRetries: 0` (which also removes reconnect retries) or `recovery: false`
  (no reconnects). Leaving `createRetries` unset keeps the current behavior: the first
  open follows `recoveryRetries` when `recovery` is true and makes a single attempt
  when it is false. The value must be an integer from 0 to 4294967295 inclusive;
  otherwise the create call rejects with an invalid-argument error.

### Bug Fixes

### Documentation

- Documented the GCP workspace URL and Zerobus endpoint formats. The formats for
  AWS, Azure, and GCP now live in one [connection URL
  table](https://github.com/databricks/zerobus-sdk/blob/main/README.md#1-connection-urls-and-workspace-id),
  and this SDK's README, examples, and API docs link to it instead of repeating
  cloud-specific URLs.
- The examples exit with an error naming the missing environment variable instead of
  falling back to placeholder connection values.

### Internal Changes

### Breaking Changes

### Deprecations

### API Changes

- `IpcCompressionType` gains `None` (`-1`), which disables IPC compression.
- `StreamConfigurationOptions` and `ArrowStreamConfigurationOptions` gain an optional
  `createRetries?: number` field. Values outside the integer range 0–4294967295
  cause stream creation to reject with an invalid-argument error.
