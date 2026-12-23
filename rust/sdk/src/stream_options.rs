//! Shared configuration options for stream creation and operation.
//!
//! This module provides common configuration constants shared between JSON/protobuf
//! and Arrow Flight streams.

use crate::errors::ZerobusError;
use crate::ZerobusResult;

/// Default values for stream configuration options.
/// These are shared between JSON/protobuf and Arrow Flight streams.
pub mod defaults {
    /// Default: enable automatic stream recovery
    pub const RECOVERY: bool = true;
    /// Default: 15 seconds per recovery attempt
    pub const RECOVERY_TIMEOUT_MS: u64 = 15_000;
    /// Default: 2 seconds base backoff between retries (plus jitter)
    pub const RECOVERY_BACKOFF_MS: u64 = 2_000;
    /// Default: 4 retry attempts
    pub const RECOVERY_RETRIES: u32 = 4;
    /// Default: 60 seconds lack of ack timeout
    pub const SERVER_LACK_OF_ACK_TIMEOUT_MS: u64 = 60_000;
    /// Default: 5 minutes flush timeout
    pub const FLUSH_TIMEOUT_MS: u64 = 300_000;
    /// Default: 30 seconds connection timeout
    #[cfg(feature = "arrow-flight")]
    pub const CONNECTION_TIMEOUT_MS: u64 = 30_000;
    /// Default: 5 seconds callback timeout
    pub const CALLBACK_MAX_WAIT_TIME_MS: u64 = 5_000;
    /// Default: max ingest payload, slightly below the 10 MiB server limit to leave envelope headroom
    pub const MAX_INGEST_PAYLOAD_BYTES: usize = 10 * 1024 * 1024 - 64 * 1024;
    /// Maximum accepted `max_inflight_requests`. Well above the default
    /// (1,000,000) and far below the `tokio::sync::Semaphore` permit limit on
    /// 64-bit targets, whose `new()` and `VecDeque::with_capacity` panic beyond
    /// it; the landing zone preallocates 32 bytes per slot, so the maximum
    /// bounds that allocation at 320 MiB.
    pub(crate) const MAX_INFLIGHT_REQUESTS_LIMIT: usize = 10_000_000;
    /// Maximum accepted `max_inflight_batches`. Well above the default
    /// (1,000) and far below the `tokio::sync::Semaphore` permit limit on
    /// 64-bit targets (on 32-bit targets `Semaphore::MAX_PERMITS` is
    /// 536,870,911); a bounded channel and a semaphore only count this many
    /// permits, so they allocate nothing up front.
    #[cfg(feature = "arrow-flight")]
    pub(crate) const MAX_INFLIGHT_BATCHES_LIMIT: usize = 1_000_000_000;
}

/// Rejects a `max_inflight_requests` above the core maximum, on every path
/// that builds a landing zone (builder, multiplexed lanes, persistent
/// streams, recreate) and in the native options readers.
///
/// Takes a `u64` so a native binding can check its value before narrowing it
/// to `usize`: the maximum is below `u32::MAX`, so a value at or below it
/// always casts.
pub(crate) fn check_max_inflight_requests(value: u64) -> ZerobusResult<()> {
    let limit = defaults::MAX_INFLIGHT_REQUESTS_LIMIT as u64;
    if value > limit {
        return Err(ZerobusError::InvalidArgument(format!(
            "max_inflight_requests {value} exceeds the maximum {limit}"
        )));
    }
    Ok(())
}

/// Rejects a `max_inflight_batches` above the core maximum, on every path that
/// builds the bounded channel or the semaphore and in the native options
/// readers.
///
/// The effective maximum is the documented cap bounded by the semaphore's
/// permit limit, which is lower on 32-bit targets (`Semaphore::MAX_PERMITS`
/// is 536,870,911 there): a value above it panics the semaphore. Takes a
/// `u64` so a native binding can check its value before narrowing it to
/// `usize`; the effective maximum is below `u32::MAX`, so a value at or below
/// it always casts.
#[cfg(feature = "arrow-flight")]
pub(crate) fn check_max_inflight_batches(value: u64) -> ZerobusResult<()> {
    let limit = usize::min(
        defaults::MAX_INFLIGHT_BATCHES_LIMIT,
        tokio::sync::Semaphore::MAX_PERMITS,
    ) as u64;
    if value > limit {
        return Err(ZerobusError::InvalidArgument(format!(
            "max_inflight_batches {value} exceeds the maximum {limit}"
        )));
    }
    Ok(())
}
