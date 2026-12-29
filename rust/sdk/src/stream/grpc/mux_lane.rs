//! gRPC implementation of the private multiplexed-lane contract.
use std::sync::atomic::Ordering;

use super::ZerobusStream;
use crate::multiplexed_stream::lane::{CapacityContext, CapacityLimit, MuxLane};
use crate::{EncodedBatch, OffsetId, ZerobusError, ZerobusResult};
use async_trait::async_trait;

#[async_trait]
impl MuxLane for ZerobusStream {
    const STREAM_NAME: &'static str = "MultiplexedStream";

    type Batch = EncodedBatch;
    type Reservation = crate::landing_zone::CapacityReservation;

    fn capacity_context(&self) -> CapacityContext<'_> {
        CapacityContext {
            table_name: &self.table_properties.table_name,
            limit: CapacityLimit::MaxInflightRequests(self.options.max_inflight_requests),
        }
    }

    fn is_terminal(&self) -> bool {
        ZerobusStream::is_closed(self)
    }

    fn signal_shutdown(&self) {
        self.is_closed.store(true, Ordering::Release);
        self.terminal_token.cancel();
        self.cancellation_token.cancel();
    }

    async fn terminal_cause(&self) -> Option<ZerobusError> {
        self.terminal_token.cancelled().await;
        self.terminal_error.get().cloned()
    }

    fn published_terminal_cause(&self) -> Option<ZerobusError> {
        self.terminal_error.get().cloned()
    }

    async fn reserve_slot(&self) -> ZerobusResult<Self::Reservation> {
        ZerobusStream::reserve_capacity(self).await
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
        ZerobusStream::enqueue_reserved_admitted(self, batch, reservation, admit).await
    }

    async fn flush_lane(&self) -> ZerobusResult<()> {
        ZerobusStream::flush(self).await
    }

    #[cfg(feature = "internal-arrow-c-data")]
    fn flush_timeout_ms(&self) -> u64 {
        self.options.flush_timeout_ms
    }

    #[cfg(feature = "internal-arrow-c-data")]
    async fn last_target(&self) -> Option<OffsetId> {
        self.logical_offset_id_generator.last()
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
        ZerobusStream::wait_for_offset(self, offset).await
    }

    // Keep the gRPC pre-flush barrier and cache its outcome before teardown.
    async fn flush_before_close(&self) -> ZerobusResult<()> {
        ZerobusStream::flush(self).await
    }

    async fn close_after_flush(&mut self) -> Option<ZerobusError> {
        let mut shutdown = self.shutdown.lock().await;
        if let Some(result) = &shutdown.supervisor_shutdown_result {
            return result.as_ref().err().cloned();
        }
        let task_error = ZerobusStream::shutdown_supervisor(self, &mut shutdown).await;
        // Only the write-once terminal error survives a clean shutdown.
        let lane_error = self.terminal_error.get().cloned();
        let result = lane_error.or(task_error).map_or(Ok(()), Err);
        shutdown.supervisor_shutdown_result = Some(result.clone());
        self.is_closed.store(true, Ordering::Release);
        self.terminal_token.cancel();
        result.err()
    }

    async fn drain_callbacks(&mut self) {
        let mut shutdown = self.shutdown.lock().await;
        ZerobusStream::shutdown_callbacks(self, &mut shutdown).await;
    }

    async fn unacked_batches(&self) -> ZerobusResult<Vec<Self::Batch>> {
        ZerobusStream::get_unacked_batches(self).await
    }
}
