use std::sync::Arc;

use crate::callbacks::AckCallback;
use crate::stream_options::defaults;

/// Record encoding of a JSON, Protocol Buffers, or Avro stream.
// The discriminants match the wire protocol's values, so `as i32` casts give
// the same numbers as the generated enum this type replaced.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash)]
#[non_exhaustive]
pub enum RecordType {
    /// Protocol Buffers records.
    Proto = 1,
    /// JSON records.
    Json = 2,
    /// Avro records (requires the `avro` feature).
    #[cfg(feature = "avro")]
    Avro = 4,
}

impl RecordType {
    pub(crate) fn to_wire(self) -> i32 {
        self as i32
    }
}

/// Configuration options for stream creation, recovery of broken streams and flushing.
///
/// These options control the behavior of ingestion streams, including memory limits,
/// recovery policies, and timeout settings.
///
/// **Do not construct this directly.** Configure streams via the builder API:
///
/// ```rust,ignore
/// let stream = sdk
///     .stream_builder()
///     .table("catalog.schema.table")
///     .oauth("client-id", "client-secret")
///     .json()
///     .max_inflight_requests(1_000_000)
///     .recovery(true)
///     .recovery_timeout_ms(20_000)
///     .recovery_retries(5)
///     .build()
///     .await?;
/// ```
#[derive(Clone)]
#[non_exhaustive]
pub struct StreamConfigurationOptions {
    /// Maximum number of requests that can be sending or pending acknowledgement at any given time.
    ///
    /// This limit controls memory usage and backpressure. When this limit is reached,
    /// `ingest_record_offset()` and `ingest_records_offset()` calls will wait until
    /// acknowledgments free up space.
    ///
    /// Default: 1,000,000
    ///
    /// Minimum: 1. A value of 0 fails with a non-retryable `InvalidArgument`
    /// error when the stream is built.
    ///
    /// Maximum: 576,460,752,303,423,487 on 64-bit targets and lower on 32-bit
    /// targets. A larger value fails with a non-retryable
    /// [`ZerobusError::InvalidArgument`](crate::ZerobusError::InvalidArgument)
    /// when the stream is built, and so does a value below the maximum whose
    /// memory cannot be reserved: the landing zone reserves about 32 bytes per
    /// in-flight request. On Linux, the OS can still kill the process later if
    /// it overcommits memory.
    pub max_inflight_requests: usize,

    /// Whether to enable automatic stream recovery on failure.
    ///
    /// When enabled, the SDK will automatically attempt to reconnect and recover
    /// the stream when encountering retryable errors. When disabled, a stream that
    /// was lost is not reconnected.
    ///
    /// This also decides the first open when [`create_retries`](Self::create_retries)
    /// is `None`: with `false`, the first open makes one attempt. An explicit
    /// `create_retries` retries the first open regardless of this flag.
    ///
    /// Default: `true`
    pub recovery: bool,

    /// Timeout in milliseconds for each stream recovery attempt.
    ///
    /// If a recovery attempt takes longer than this, it will be retried.
    ///
    /// For streams authenticated with OAuth or federated auth, this also caps a
    /// proactive token refresh at half its value, but only when the cached token
    /// has more life left than that cap, so a stalled endpoint falls back to the
    /// cached token before the attempt deadline. When too little of the token's
    /// life remains, the refresh has no such cap: the attempt deadline (this
    /// value) still bounds it, and each token request also times out after 30
    /// seconds, like a cold miss. With federated auth, that 30-second timeout
    /// does not cover the call to the IdP token supplier.
    ///
    /// Default: 15,000 (15 seconds)
    pub recovery_timeout_ms: u64,

    /// Base backoff time in milliseconds between stream creation and recovery retry attempts.
    ///
    /// The SDK waits at least this long before retrying. Each wait is this value plus random jitter
    /// of up to the same amount, so it lies between this value and twice this value. A longer
    /// server RetryInfo delay, or a token endpoint's `Retry-After` after a 408 or 429 (honored up
    /// to 60 s), takes the place of this value in both, so a 60 s delay waits 60 to 120 s. A
    /// value of 0 retries immediately unless the server sends such a delay.
    ///
    /// Default: 2,000 (2 seconds)
    pub recovery_backoff_ms: u64,

    /// Maximum number of recovery retry attempts before giving up.
    ///
    /// After this many failed attempts, the stream will close and return an error.
    ///
    /// Reconnects after an established stream is lost always use this value. The first
    /// open of the stream uses it too when [`create_retries`](Self::create_retries) is
    /// `None` and `recovery` is `true`.
    ///
    /// Default: 4
    pub recovery_retries: u32,

    /// Maximum number of retries of the first open of the stream.
    ///
    /// The first open is the creation that `build()` performs (`resume()` for a persistent
    /// stream; `ZerobusSdk::recreate_stream` opens its new stream the same way). Any later
    /// open of the same stream is a reconnect.
    ///
    /// - `Some(n)`: the first open is retried up to `n` times, even when `recovery` is
    ///   `false`.
    /// - `None` (the default): the first open is retried up to
    ///   [`recovery_retries`](Self::recovery_retries) times when `recovery` is `true`, and
    ///   not at all when it is `false`, as before this field existed.
    ///
    /// Reconnects are not affected: they follow `recovery` and `recovery_retries`, so with
    /// `recovery` set to `false` a lost stream is never reconnected, whatever this is set to.
    ///
    /// Each retry waits between `recovery_backoff_ms` and twice that (a random jitter of up
    /// to the backoff); when the server sends a longer `RetryInfo` delay or token endpoint
    /// `Retry-After`, it waits between that delay and twice it. Each attempt is bounded by
    /// `recovery_timeout_ms`.
    ///
    /// An auth rejection on the first open always invalidates the rejected credential, and
    /// may spend one of these retries on another attempt with a refreshed one, when the
    /// headers provider can refresh. With no first-open retries (`Some(0)`, or `None` with
    /// `recovery` off or `recovery_retries` at 0), a retryable error or an auth rejection
    /// fails the open at once.
    ///
    /// Default: `None`
    pub create_retries: Option<u32>,

    /// Timeout in milliseconds for waiting for server acknowledgements.
    ///
    /// If no acknowledgement is received within this time (and there are pending records),
    /// the stream will be considered failed and recovery will be triggered.
    /// Must be greater than 0: 0 fails with a non-retryable `InvalidArgument`
    /// error when the stream is built.
    ///
    /// Default: 60,000 (60 seconds)
    pub server_lack_of_ack_timeout_ms: u64,

    /// Timeout in milliseconds for flush operations.
    ///
    /// If a flush() call cannot complete within this time, it will return a timeout error.
    ///
    /// Default: 300,000 (5 minutes)
    pub flush_timeout_ms: u64,

    /// Type of record to ingest. The stream builder sets this from the chosen format.
    ///
    /// Default: `RecordType::Proto`
    pub record_type: RecordType,

    /// Maximum time in milliseconds to wait during graceful stream close.
    ///
    /// When the server sends a CloseStreamSignal indicating it will close the stream,
    /// the SDK can enter a "paused" state where it:
    /// - Continues accepting and buffering new ingest calls
    /// - Stops sending buffered records to the server
    /// - Continues processing acknowledgments for in-flight records
    /// - Waits for either all in-flight records to be acknowledged or the timeout to expire
    ///
    /// Configuration values:
    /// - `None`: Wait for the full server-specified duration (most graceful)
    /// - `Some(0)`: Do not wait for acknowledgments. Standard streams still drain final
    ///   acknowledgments from the connection.
    /// - `Some(x)`: Wait up to min(x, server_duration) milliseconds
    ///
    /// Default: `None` (wait for full server duration)
    pub stream_paused_max_wait_time_ms: Option<u64>,

    /// Optional callback invoked when records are acknowledged or encounter errors.
    ///
    /// When set, this callback will be invoked:
    /// - On successful acknowledgment: `on_ack(offset_id)` is called
    /// - On error: `on_error(offset_id, error_message)` is called
    ///
    ///
    /// Default: `None` (no callbacks)
    ///
    /// # Examples
    ///
    /// ```rust,ignore
    /// use std::sync::Arc;
    /// use databricks_zerobus_ingest_sdk::{AckCallback, OffsetId};
    ///
    /// struct MyCallback;
    ///
    /// impl AckCallback for MyCallback {
    ///     fn on_ack(&self, offset_id: OffsetId) {
    ///         println!("Acknowledged: {}", offset_id);
    ///     }
    ///
    ///     fn on_error(&self, offset_id: OffsetId, error_message: &str) {
    ///         eprintln!("Error {}: {}", offset_id, error_message);
    ///     }
    /// }
    ///
    /// let stream = sdk
    ///     .stream_builder()
    ///     .table("catalog.schema.table")
    ///     .oauth("client-id", "client-secret")
    ///     .json()
    ///     .ack_callback(Arc::new(MyCallback))
    ///     .build()
    ///     .await?;
    /// ```
    pub ack_callback: Option<Arc<dyn AckCallback>>,

    /// Maximum time in milliseconds to wait for callbacks to finish after calling close() on the stream.
    ///
    /// When the stream is closed, all tasks are shut down and the callback handler task is
    /// given a timeout to finish processing callbacks. After the timeout expires, or once all
    /// callbacks have been processed, the callback handler task is aborted and the stream is
    /// fully closed.
    ///
    /// Configuration values:
    /// - `None`: Wait forever
    /// - `Some(x)`: Wait up to x milliseconds
    ///
    /// Default: `Some(5000)` (wait 5 seconds)
    pub callback_max_wait_time_ms: Option<u64>,

    /// Maximum total encoded record byte size allowed per ingest call.
    ///
    /// This is the sum of all record bytes passed to a single
    /// `ingest_record_offset()` or `ingest_records_offset()` call.
    /// Calls exceeding this limit fail fast with
    /// [`ZerobusError::InvalidArgument`](crate::ZerobusError::InvalidArgument)
    /// before any network I/O, matching the server-side limit. Must be greater
    /// than 0: 0 fails with a non-retryable `InvalidArgument` error when the
    /// stream is built.
    ///
    /// Default: 10 MiB minus envelope headroom (see
    /// [`defaults::MAX_INGEST_PAYLOAD_BYTES`](crate::stream_options::defaults::MAX_INGEST_PAYLOAD_BYTES)).
    pub max_ingest_payload_bytes: usize,
}

impl StreamConfigurationOptions {
    /// The retry count of the first open: `create_retries` when set (whatever `recovery`
    /// is); unset, `recovery_retries` when `recovery` is on and 0 when it is off.
    pub(crate) fn effective_create_retries(&self) -> u32 {
        match self.create_retries {
            Some(retries) => retries,
            None if self.recovery => self.recovery_retries,
            None => 0,
        }
    }
}

impl Default for StreamConfigurationOptions {
    fn default() -> Self {
        Self {
            max_inflight_requests: 1_000_000,
            recovery: defaults::RECOVERY,
            recovery_timeout_ms: defaults::RECOVERY_TIMEOUT_MS,
            recovery_backoff_ms: defaults::RECOVERY_BACKOFF_MS,
            recovery_retries: defaults::RECOVERY_RETRIES,
            create_retries: None,
            server_lack_of_ack_timeout_ms: defaults::SERVER_LACK_OF_ACK_TIMEOUT_MS,
            flush_timeout_ms: defaults::FLUSH_TIMEOUT_MS,
            record_type: RecordType::Proto,
            stream_paused_max_wait_time_ms: None,
            ack_callback: None,
            callback_max_wait_time_ms: Some(defaults::CALLBACK_MAX_WAIT_TIME_MS),
            max_ingest_payload_bytes: defaults::MAX_INGEST_PAYLOAD_BYTES,
        }
    }
}

#[cfg(test)]
mod create_retries_tests {
    use super::*;

    fn options(
        recovery: bool,
        recovery_retries: u32,
        create_retries: Option<u32>,
    ) -> StreamConfigurationOptions {
        StreamConfigurationOptions {
            recovery,
            recovery_retries,
            create_retries,
            ..Default::default()
        }
    }

    #[test]
    fn unset_follows_recovery() {
        // Unset, the first open uses recovery_retries only while recovery is on.
        assert_eq!(options(true, 4, None).effective_create_retries(), 4);
        assert_eq!(options(false, 4, None).effective_create_retries(), 0);
    }

    #[test]
    fn explicit_value_applies_regardless_of_recovery() {
        assert_eq!(options(true, 4, Some(2)).effective_create_retries(), 2);
        assert_eq!(options(false, 4, Some(3)).effective_create_retries(), 3);
        assert_eq!(options(false, 0, Some(0)).effective_create_retries(), 0);
        assert_eq!(options(true, 0, Some(5)).effective_create_retries(), 5);
    }
}
