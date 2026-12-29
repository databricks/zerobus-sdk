//! Private transport contract. `async_trait` keeps this compatible with the core MSRV.
//!
//! Reservations own capacity until admission or drop. Admission must check the mux
//! under the lane's lifecycle lock, before assigning an offset or retaining data.
//! `is_terminal` must recognize terminal admission before the lane finishes
//! finalizing its error. The core calls `terminal_cause` only after that check;
//! it may then wait for the typed cause. Retryable recovery remains lane-owned.

use crate::{OffsetId, ZerobusError, ZerobusResult};
use async_trait::async_trait;

/// Diagnostic context for a selected lane's capacity wait.
pub(crate) struct CapacityContext<'a> {
    pub(crate) table_name: &'a str,
    pub(crate) limit: CapacityLimit,
}

/// Capacity setting whose native structured-log field must be retained.
#[derive(Clone, Copy)]
pub(crate) enum CapacityLimit {
    MaxInflightRequests(usize),
    // Constructed only when the optional Arrow lane is built.
    #[cfg_attr(not(feature = "arrow-flight"), allow(dead_code))]
    MaxInflightBatches(usize),
}

impl CapacityLimit {
    pub(crate) fn name(self) -> &'static str {
        match self {
            Self::MaxInflightRequests(_) => "max_inflight_requests",
            Self::MaxInflightBatches(_) => "max_inflight_batches",
        }
    }

    pub(crate) fn value(self) -> usize {
        match self {
            Self::MaxInflightRequests(value) | Self::MaxInflightBatches(value) => value,
        }
    }

    pub(crate) fn log_fields(self) -> (Option<usize>, Option<usize>) {
        match self {
            Self::MaxInflightRequests(value) => (Some(value), None),
            Self::MaxInflightBatches(value) => (None, Some(value)),
        }
    }
}

#[async_trait]
pub(crate) trait MuxLane: Send + Sync {
    /// Name used in mux errors and lifecycle logs.
    const STREAM_NAME: &'static str;

    /// Payload retained by a lane for recovery.
    type Batch: Send;
    /// Capacity held until admission or drop.
    type Reservation: Send;

    /// Table and configured capacity used in wait diagnostics.
    fn capacity_context(&self) -> CapacityContext<'_>;
    /// Whether this lane has permanently stopped accepting new batches.
    fn is_terminal(&self) -> bool;
    /// Start stopping background work before the lane's own `Drop` runs.
    /// May be a no-op when `Drop` alone stops the lane.
    fn signal_shutdown(&self);
    /// Return the finalized cause; call only after `is_terminal()` is true.
    /// May wait for terminal finalization and return `None` after a clean close.
    async fn terminal_cause(&self) -> Option<ZerobusError>;
    /// The terminal cause the lane has already stored, read without waiting. `None` when
    /// nothing is stored yet. May be `Some` while `is_terminal()` is still false, because
    /// a lane can store its cause before it marks itself closed. Error paths only.
    fn published_terminal_cause(&self) -> Option<ZerobusError>;
    /// Reserve one lane slot without consuming an offset.
    async fn reserve_slot(&self) -> ZerobusResult<Self::Reservation>;
    /// Check mux admission under the lane lock, then assign an offset and enqueue.
    async fn enqueue_admitted<F>(
        &self,
        batch: Self::Batch,
        reservation: Self::Reservation,
        admit: F,
    ) -> ZerobusResult<OffsetId>
    where
        F: FnOnce() -> ZerobusResult<()> + Send;
    /// Wait for this lane's queued batches to be acknowledged.
    async fn flush_lane(&self) -> ZerobusResult<()>;
    /// FFI flush timeout, shared by every lane in a mux.
    #[cfg(feature = "internal-arrow-c-data")]
    fn flush_timeout_ms(&self) -> u64;
    /// Snapshot the last assigned offset for an ordered FFI flush.
    #[cfg(feature = "internal-arrow-c-data")]
    async fn last_target(&self) -> Option<OffsetId>;
    /// Wait for the snapshot using the caller's flush start time.
    #[cfg(feature = "internal-arrow-c-data")]
    async fn wait_target(
        &self,
        offset: OffsetId,
        started_at: tokio::time::Instant,
    ) -> ZerobusResult<()>;
    /// Wait for one lane-local offset.
    async fn wait_for_local_offset(&self, offset: OffsetId) -> ZerobusResult<()>;
    /// Complete any lane flush that must precede concurrent teardown.
    async fn flush_before_close(&self) -> ZerobusResult<()>;
    /// Stop the lane after the flush phase and return its terminal error, if any.
    async fn close_after_flush(&mut self) -> Option<ZerobusError>;
    /// Drain callbacks after the core has recorded the lane-close error.
    async fn drain_callbacks(&mut self);
    /// Return the lane's unacknowledged payloads after close.
    async fn unacked_batches(&self) -> ZerobusResult<Vec<Self::Batch>>;
}

#[cfg(feature = "arrow-flight")]
#[async_trait]
impl MuxLane for crate::ZerobusArrowStream {
    const STREAM_NAME: &'static str = "MultiplexedArrowStream";

    type Batch = arrow_array::RecordBatch;
    type Reservation = tokio::sync::OwnedSemaphorePermit;

    fn capacity_context(&self) -> CapacityContext<'_> {
        CapacityContext {
            table_name: crate::ZerobusArrowStream::table_name(self),
            limit: CapacityLimit::MaxInflightBatches(self.options.max_inflight_batches),
        }
    }
    fn is_terminal(&self) -> bool {
        // Terminal admission precedes retained-batch finalization. Recognize it
        // here, then await the final cause in `terminal_cause` before poisoning.
        self.is_ingest_admission_closed()
    }
    fn signal_shutdown(&self) {
        // Arrow's own Drop cancels its supervisor and request body.
    }
    async fn terminal_cause(&self) -> Option<ZerobusError> {
        crate::ZerobusArrowStream::terminal_error(self).await
    }
    fn published_terminal_cause(&self) -> Option<ZerobusError> {
        crate::ZerobusArrowStream::published_terminal_cause(self)
    }
    async fn reserve_slot(&self) -> ZerobusResult<Self::Reservation> {
        crate::ZerobusArrowStream::reserve_capacity(self).await
    }
    async fn enqueue_admitted<F>(
        &self,
        batch: Self::Batch,
        reservation: Self::Reservation,
        admit: F,
    ) -> ZerobusResult<OffsetId>
    where
        F: FnOnce() -> ZerobusResult<()> + Send,
    {
        crate::ZerobusArrowStream::enqueue_reserved_admitted(self, batch, reservation, admit).await
    }
    async fn flush_lane(&self) -> ZerobusResult<()> {
        crate::ZerobusArrowStream::flush(self).await
    }
    #[cfg(feature = "internal-arrow-c-data")]
    fn flush_timeout_ms(&self) -> u64 {
        self.options.flush_timeout_ms
    }
    #[cfg(feature = "internal-arrow-c-data")]
    async fn last_target(&self) -> Option<OffsetId> {
        self.mux_last_target().await
    }
    #[cfg(feature = "internal-arrow-c-data")]
    async fn wait_target(
        &self,
        offset: OffsetId,
        started_at: tokio::time::Instant,
    ) -> ZerobusResult<()> {
        self.wait_for_offset_internal(offset, "Flush", started_at)
            .await
    }
    async fn wait_for_local_offset(&self, offset: OffsetId) -> ZerobusResult<()> {
        crate::ZerobusArrowStream::wait_for_offset(self, offset).await
    }
    async fn flush_before_close(&self) -> ZerobusResult<()> {
        // Arrow flushes inside its supervisor-owned close operation.
        Ok(())
    }
    async fn close_after_flush(&mut self) -> Option<ZerobusError> {
        crate::ZerobusArrowStream::close(self).await.err()
    }
    async fn drain_callbacks(&mut self) {
        // Arrow has no acknowledgment callbacks.
    }
    async fn unacked_batches(&self) -> ZerobusResult<Vec<Self::Batch>> {
        crate::ZerobusArrowStream::get_unacked_batches(self).await
    }
}
