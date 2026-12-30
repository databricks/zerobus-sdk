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
    /// Maximum `max_inflight_requests`: the largest value the landing zone
    /// (`landing_zone.rs`) can ever hold. It reserves three deques sized by the
    /// value: two of `Box<IngestRequest>` and one of `OwnedSemaphorePermit`,
    /// and no deque holds more than `isize::MAX` bytes; `Semaphore::new` panics
    /// beyond `Semaphore::MAX_PERMITS` (`usize::MAX >> 3`). Take the lower of
    /// the two bounds, computed from the actual element sizes. A value below it
    /// whose memory cannot be reserved fails stream creation with an error.
    pub(crate) const MAX_INFLIGHT_REQUESTS_LIMIT: usize = {
        let by_memory = isize::MAX as usize / crate::stream::grpc::types::LANDING_ZONE_SLOT_BYTES;
        let by_permits = tokio::sync::Semaphore::MAX_PERMITS;
        if by_memory < by_permits {
            by_memory
        } else {
            by_permits
        }
    };
}

/// Rejects a zero `value` for the option `name`, which no stream or client
/// can use: a zero timeout fails every attempt, a zero payload limit fails
/// every non-empty call, and a zero in-flight bound makes the first ingest
/// wait forever.
pub(crate) fn check_greater_than_zero(name: &str, value: u64) -> ZerobusResult<()> {
    if value == 0 {
        return Err(ZerobusError::InvalidArgument(format!(
            "{name} must be greater than 0"
        )));
    }
    Ok(())
}

/// Rejects a `max_inflight_requests` of 0 or above the core crash bound, on
/// every path that builds a landing zone (builder, multiplexed lanes,
/// persistent streams, recreate) and in the native options readers.
///
/// Takes a `u64` so a native binding can check its value before narrowing it
/// to `usize`. The cast is always safe after the check: on 32-bit targets the
/// bound is below `u32::MAX`, and on 64-bit targets `usize` holds every `u64`.
pub(crate) fn check_max_inflight_requests(value: u64) -> ZerobusResult<()> {
    check_greater_than_zero("max_inflight_requests", value)?;
    let limit = defaults::MAX_INFLIGHT_REQUESTS_LIMIT as u64;
    if value > limit {
        return Err(ZerobusError::InvalidArgument(format!(
            "max_inflight_requests {value} exceeds the maximum {limit}"
        )));
    }
    Ok(())
}

/// The largest `max_inflight_batches` a stream accepts: the semaphore permit
/// limit (see [`check_max_inflight_batches`]).
#[cfg(feature = "arrow-flight")]
pub(crate) const MAX_INFLIGHT_BATCHES_LIMIT: usize = tokio::sync::Semaphore::MAX_PERMITS;

/// Rejects a `max_inflight_batches` above the core crash bound, on every path
/// that builds the bounded channel or the semaphore and in the native options
/// readers.
///
/// The bound is the semaphore permit limit (`usize::MAX >> 3`; 536,870,911 on
/// 32-bit targets): a bounded channel and a semaphore only count this many
/// permits, so they allocate nothing up front, and both panic beyond it.
/// Takes a `u64` so a native binding can check its value before narrowing it
/// to `usize`. The cast is always safe after the check: on 32-bit targets the
/// bound is below `u32::MAX`, and on 64-bit targets `usize` holds every `u64`.
#[cfg(feature = "arrow-flight")]
pub(crate) fn check_max_inflight_batches(value: u64) -> ZerobusResult<()> {
    let limit = MAX_INFLIGHT_BATCHES_LIMIT as u64;
    if value > limit {
        return Err(ZerobusError::InvalidArgument(format!(
            "max_inflight_batches {value} exceeds the maximum {limit}"
        )));
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;

    /// Wrappers surface this text, so it is pinned.
    #[test]
    fn max_inflight_requests_rejects_zero() {
        match check_max_inflight_requests(0) {
            Err(ZerobusError::InvalidArgument(msg)) => {
                assert_eq!(msg, "max_inflight_requests must be greater than 0");
            }
            other => panic!("expected InvalidArgument, got {other:?}"),
        }
        assert!(check_max_inflight_requests(1).is_ok());
    }

    /// Pins the crash bound on 64-bit targets so a tokio change to the permit
    /// limit or the permit size is noticed. The bound accepts itself and
    /// rejects `bound + 1` without allocating the landing zone.
    #[cfg(target_pointer_width = "64")]
    #[test]
    fn max_inflight_requests_limit_is_the_crash_bound() {
        assert_eq!(
            defaults::MAX_INFLIGHT_REQUESTS_LIMIT,
            usize::min(
                tokio::sync::Semaphore::MAX_PERMITS,
                isize::MAX as usize / 16,
            )
        );
        assert_eq!(
            defaults::MAX_INFLIGHT_REQUESTS_LIMIT,
            576_460_752_303_423_487
        );
        assert!(check_max_inflight_requests(defaults::MAX_INFLIGHT_REQUESTS_LIMIT as u64).is_ok());
        assert!(
            check_max_inflight_requests(defaults::MAX_INFLIGHT_REQUESTS_LIMIT as u64 + 1).is_err()
        );
    }

    /// The bound accepts itself and rejects `bound + 1` without allocating.
    #[cfg(feature = "arrow-flight")]
    #[test]
    fn max_inflight_batches_limit_is_the_crash_bound() {
        let limit = tokio::sync::Semaphore::MAX_PERMITS as u64;
        assert!(check_max_inflight_batches(limit).is_ok());
        assert!(check_max_inflight_batches(limit + 1).is_err());
    }
}
