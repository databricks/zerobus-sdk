//! Configuration options for Arrow Flight streams.
//!
use crate::stream_options::defaults;
use arrow_ipc::CompressionType;

/// How an Arrow Flight stream sends dictionary-encoded columns.
///
/// Zerobus does not support Arrow dictionaries yet, so keep the default,
/// [`Hydrate`](Self::Hydrate). Until it does, [`Resend`](Self::Resend) or
/// [`Delta`](Self::Delta) with dictionary-encoded columns makes stream creation
/// fail with [`ZerobusError::InvalidSchema`](crate::ZerobusError::InvalidSchema).
///
/// Configure it with
/// [`StreamBuilder::dictionary_handling`](crate::StreamBuilder::dictionary_handling).
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
#[non_exhaustive]
pub enum ArrowDictionaryHandling {
    /// Decode dictionary-encoded columns to their value type before sending, so the
    /// server receives plain values.
    #[default]
    Hydrate,

    /// Send dictionary-encoded columns as Arrow IPC dictionaries for the server to
    /// decode.
    ///
    /// Each connection sends a column's dictionary before the first batch that uses
    /// it and again whenever its values change.
    Resend,

    /// Like [`Resend`](Self::Resend), but when a batch's dictionary starts with the
    /// previous batch's values for that column, send only the new values.
    /// Otherwise, send the full dictionary.
    Delta,
}

/// Configuration options for Arrow Flight stream creation and operation.
///
/// These options control the behavior of Arrow Flight ingestion streams, including
/// backpressure limits, timeout settings, and recovery policies.
///
/// **Do not construct this directly.** Configure Arrow streams via the builder API:
///
/// ```rust,ignore
/// let stream = sdk
///     .stream_builder()
///     .table("catalog.schema.table")
///     .oauth("client-id", "client-secret")
///     .arrow(schema)
///     .max_inflight_batches(100)
///     .server_lack_of_ack_timeout_ms(30_000)
///     .recovery(true)
///     .build_arrow()
///     .await?;
/// ```
#[derive(Clone, Debug)]
#[non_exhaustive]
pub struct ArrowStreamConfigurationOptions {
    /// Maximum number of batches that can be in-flight (sent but not acknowledged).
    ///
    /// This limit controls memory usage and backpressure. When this limit is reached,
    /// `ingest_batch()` calls will block until acknowledgments free up space.
    ///
    /// Default: 1,000
    ///
    /// Maximum: 2,305,843,009,213,693,951 on 64-bit targets and lower on 32-bit
    /// targets. A larger value fails with a non-retryable
    /// [`ZerobusError::InvalidArgument`](crate::ZerobusError::InvalidArgument)
    /// when the stream is built. In-flight batches allocate nothing up front.
    pub max_inflight_batches: usize,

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
    /// Values whose absolute deadline cannot be represented by the platform's
    /// monotonic clock are rejected when the stream is built.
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
    /// A server-initiated stream rotation whose drain ends cleanly is not a failure: its
    /// reconnect waits only a random 0 to 250 ms, capped at this value. If that reconnect fails,
    /// later attempts wait the full backoff.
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
    /// The first open is the creation that `build_arrow()` performs
    /// (`ZerobusSdk::recreate_arrow_stream` opens its new stream the same way). Any later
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

    /// Maximum time in milliseconds that a batch may remain pending during normal stream
    /// operation without being fully acknowledged on the active connection.
    ///
    /// No timer runs while there are no pending batches. A batch's absolute deadline starts
    /// when it becomes pending; responses and partial acknowledgments do not refresh it.
    /// Configure this timeout together with `max_inflight_batches` so the server can
    /// acknowledge a full allowed backlog in time. Replayed batches receive a fresh deadline
    /// after the full replay has completed and ACK processing can resume on the recovered
    /// connection. Expiry fails the stream and triggers recovery when recovery is enabled.
    /// Values whose absolute deadline cannot be represented by the platform's
    /// monotonic clock are rejected when the stream is built, and so is 0.
    ///
    /// Default: 60,000 (60 seconds)
    pub server_lack_of_ack_timeout_ms: u64,

    /// Timeout in milliseconds for flush operations.
    ///
    /// If a `flush()` call cannot complete within this time, it will return a timeout error.
    /// Values whose absolute deadline cannot be represented by the platform's
    /// monotonic clock are rejected when the stream is built.
    ///
    /// Default: 300,000 (5 minutes)
    pub flush_timeout_ms: u64,

    /// Timeout in milliseconds for stream connection establishment.
    ///
    /// If the Arrow Flight stream cannot be established within this time,
    /// stream creation will fail.
    ///
    /// Default: 30,000 (30 seconds)
    pub connection_timeout_ms: u64,

    /// Arrow IPC compression for Flight payloads.
    ///
    /// Supported compression types from `arrow_ipc::CompressionType`:
    /// - `CompressionType::LZ4_FRAME` - LZ4 frame compression
    /// - `CompressionType::ZSTD` - Zstandard compression
    ///
    /// Set to `None` to send uncompressed payloads. Used only when
    /// [`compression`](Self::compression) is [`ArrowCompression::FallbackToLegacy`].
    ///
    /// Default: `Some(CompressionType::ZSTD)`
    #[deprecated(since = "3.0.0", note = "Use `compression` instead")]
    pub ipc_compression: Option<CompressionType>,

    /// Compression for Arrow Flight payloads. See [`ArrowCompression`] for the options.
    ///
    /// Default: [`ArrowCompression::FallbackToLegacy`], which applies the deprecated
    /// [`ipc_compression`](Self::ipc_compression) field and so compresses each IPC buffer with
    /// zstd unless that field is changed.
    pub compression: ArrowCompression,

    /// How dictionary-encoded columns are sent. See [`ArrowDictionaryHandling`].
    ///
    /// Zerobus does not support Arrow dictionaries yet, so keep the default. Until it
    /// does, `Resend` or `Delta` with dictionary-encoded columns makes stream creation
    /// fail with [`ZerobusError::InvalidSchema`](crate::ZerobusError::InvalidSchema).
    ///
    /// Default: [`ArrowDictionaryHandling::Hydrate`]
    pub dictionary_handling: ArrowDictionaryHandling,

    /// Maximum time in milliseconds to wait for acknowledgments during server-initiated
    /// graceful stream rotation.
    ///
    /// When the server sends a close stream signal indicating it will close the stream,
    /// the SDK enters a "paused" state where it:
    /// - Continues accepting and buffering new `ingest_batch()` calls
    /// - Stops sending buffered batches to the server
    /// - Continues processing acknowledgments for in-flight batches
    /// - Waits for batches already sent at the time of the signal to be acknowledged,
    ///   or for the configured grace period to expire
    /// - Half-closes the request, then shares up to 500ms between observing request EOF
    ///   and draining the response so the peer can send `END_STREAM` before recovery
    /// - If the drain ends without a transport error, reconnects after a random 0 to 250 ms
    ///   instead of [`recovery_backoff_ms`](Self::recovery_backoff_ms), then replays the
    ///   batches that are not acknowledged
    ///
    /// Configuration values:
    /// - `None`: Use the available server grace period for acknowledgments
    /// - `Some(0)`: Do not wait for acknowledgments
    /// - `Some(x)`: Wait up to `x` milliseconds for acknowledgments, further capped by
    ///   the server grace period after reserving transport-cleanup time
    ///
    /// The SDK reserves time inside the server grace period for bounded request/response
    /// transport cleanup. This cleanup still runs when the configured ACK wait is zero.
    /// If the server advertises less than 500ms (including zero), the SDK skips the ACK
    /// wait and makes a best-effort local cleanup attempt for up to 500ms; the server may
    /// already have hard-closed, so clean peer shutdown cannot be guaranteed in that case.
    /// Server-advertised grace periods longer than one year are capped at one year.
    /// Close signals are honored even when recovery is disabled: the SDK performs transport
    /// cleanup and terminates without reconnecting. Batches accepted while paused remain
    /// available through `get_unacked_batches()`.
    ///
    /// The clean half-close guarantee applies to the active connection. Explicit close
    /// during an already-active rotation or recovery retains that attempt's trigger even if
    /// the explicit close target is already acknowledged. Any uncommitted replacement request
    /// is dropped best-effort.
    ///
    /// Default: `None` (use the available server grace period)
    pub stream_paused_max_wait_time_ms: Option<u64>,
}

impl ArrowStreamConfigurationOptions {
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

impl Default for ArrowStreamConfigurationOptions {
    #[allow(deprecated)]
    fn default() -> Self {
        Self {
            max_inflight_batches: 1_000,
            recovery: defaults::RECOVERY,
            recovery_timeout_ms: defaults::RECOVERY_TIMEOUT_MS,
            recovery_backoff_ms: defaults::RECOVERY_BACKOFF_MS,
            recovery_retries: defaults::RECOVERY_RETRIES,
            create_retries: None,
            server_lack_of_ack_timeout_ms: defaults::SERVER_LACK_OF_ACK_TIMEOUT_MS,
            flush_timeout_ms: defaults::FLUSH_TIMEOUT_MS,
            connection_timeout_ms: defaults::CONNECTION_TIMEOUT_MS,
            ipc_compression: Some(CompressionType::ZSTD),
            compression: ArrowCompression::FallbackToLegacy,
            dictionary_handling: ArrowDictionaryHandling::Hydrate,
            stream_paused_max_wait_time_ms: None,
        }
    }
}

/// Compression for Arrow Flight payloads.
///
/// Set with [`StreamBuilder::compression`](crate::StreamBuilder::compression).
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
#[non_exhaustive]
pub enum ArrowCompression {
    /// No compression.
    Uncompressed,
    /// Compress each Arrow IPC buffer with zstd.
    IpcZstd,
    /// Compress each Arrow IPC buffer with LZ4 frame compression.
    IpcLz4,
    /// Compress each whole gRPC request message with zstd.
    ///
    /// IPC compression compresses each Arrow buffer separately and leaves the IPC header and
    /// alignment padding raw. This compresses the full `FlightData` message instead, which
    /// helps most for wide or sparse schemas, whose messages are dominated by metadata.
    /// Buffers are sent uncompressed with 8-byte alignment, because compressing them twice
    /// doesn't reduce size and wider padding only adds bytes.
    ///
    /// It can cost noticeably more client CPU than [`IpcZstd`](Self::IpcZstd), and on narrow,
    /// dense schemas it saves few bytes. Measure on your own data before switching.
    GrpcZstd,
    /// Apply the deprecated
    /// [`ArrowStreamConfigurationOptions::ipc_compression`] field. This is the default until
    /// that field is removed, when the default becomes [`IpcZstd`](Self::IpcZstd).
    #[deprecated(since = "3.0.0", note = "Choose a compression explicitly")]
    FallbackToLegacy,
}

#[cfg(test)]
mod create_retries_tests {
    use super::*;

    fn options(
        recovery: bool,
        recovery_retries: u32,
        create_retries: Option<u32>,
    ) -> ArrowStreamConfigurationOptions {
        ArrowStreamConfigurationOptions {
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
