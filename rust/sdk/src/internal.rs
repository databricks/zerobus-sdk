//! Unsupported implementation details shared by Zerobus-maintained bindings.
//!
//! Items in this module are not covered by the public Rust SDK stability
//! contract and may change without deprecation.

/// Arrow C Data conversion used by Zerobus native bindings.
#[doc(hidden)]
pub mod arrow_c_data {
    pub use crate::stream::arrow_c_data::{
        import_c_data_record_batch, FFI_ArrowArray, FFI_ArrowSchema,
    };
}

/// Submit-order admission for native Arrow calls. This is not a public SDK API.
#[doc(hidden)]
pub mod arrow_admission {
    use std::future::Future;
    use std::pin::Pin;
    use std::sync::Arc;
    use std::task::{Context, Poll};
    use tokio::sync::{Mutex, OwnedMutexGuard};

    pub(crate) type Queue = Mutex<()>;
    type Waiter = Pin<Box<dyn Future<Output = OwnedMutexGuard<()>> + Send>>;

    /// A place in the fair admission queue, reserved before the task is spawned.
    pub enum Ticket {
        Ready(OwnedMutexGuard<()>),
        Waiting(Waiter),
    }

    impl Ticket {
        pub(crate) fn issue(queue: &Arc<Queue>) -> Self {
            if let Ok(guard) = Arc::clone(queue).try_lock_owned() {
                return Self::Ready(guard);
            }
            // Cooperative-budget exhaustion must not stop the first poll before
            // Tokio registers this waiter. Callbacks can run on Tokio workers.
            let mut waiter: Waiter =
                Box::pin(tokio::task::unconstrained(Arc::clone(queue).lock_owned()));
            // Tokio queues mutex waiters on their first poll. Register on the
            // caller thread so task scheduling cannot change submission order.
            let mut context = Context::from_waker(futures::task::noop_waker_ref());
            match waiter.as_mut().poll(&mut context) {
                Poll::Ready(guard) => Self::Ready(guard),
                Poll::Pending => Self::Waiting(waiter),
            }
        }

        /// Wait until all earlier admissions have finished.
        pub async fn wait(self) -> OwnedMutexGuard<()> {
            match self {
                Self::Ready(guard) => guard,
                Self::Waiting(waiter) => waiter.await,
            }
        }
    }

    #[cfg(test)]
    mod tests {
        use super::*;

        #[tokio::test]
        async fn exhausted_cooperative_budget_still_reserves_a_turn() {
            let queue = Arc::new(Queue::default());
            let head = Ticket::issue(&queue);
            while tokio::task::coop::has_budget_remaining() {
                tokio::task::consume_budget().await;
            }
            let first = Ticket::issue(&queue);
            tokio::task::yield_now().await;
            let second = Ticket::issue(&queue);
            drop(head);
            let first_guard = tokio::select! {
                biased;
                guard = first.wait() => guard,
                _guard = second.wait() => panic!("later ticket acquired first"),
            };
            drop(first_guard);
        }

        #[tokio::test]
        async fn queued_panic_and_held_panic_release_their_turns() {
            let queue = Arc::new(Queue::default());
            let first = Ticket::issue(&queue);
            let middle = Ticket::issue(&queue);
            let last = Ticket::issue(&queue);
            assert!(std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
                let _middle = middle;
                panic!("injected scheduling panic");
            }))
            .is_err());
            let guard = first.wait().await;
            assert!(std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
                let _guard = guard;
                panic!("injected admission panic");
            }))
            .is_err());
            drop(last.wait().await);
            drop(Ticket::issue(&queue).wait().await);
        }
    }
}

/// Reserve the next FFI admission turn before spawning an asynchronous operation.
#[doc(hidden)]
pub fn arrow_admission_ticket(stream: &crate::ZerobusArrowStream) -> arrow_admission::Ticket {
    stream.ffi_admission_ticket()
}

/// Stops Arrow stream background work without flushing and waits for shutdown to complete.
#[cfg(feature = "internal-arrow-c-data")]
#[doc(hidden)]
pub async fn abort_arrow_stream_and_wait(stream: &crate::ZerobusArrowStream) {
    stream.abort_and_wait().await;
}

/// Closes an Arrow stream through a shared reference, flushing pending batches first.
#[cfg(feature = "internal-arrow-c-data")]
#[doc(hidden)]
pub async fn close_arrow_stream(stream: &crate::ZerobusArrowStream) -> crate::ZerobusResult<()> {
    stream.close_for_ffi().await
}

/// Flush, releasing native admission after capturing the target.
#[doc(hidden)]
pub async fn flush_arrow_stream_ordered<F: FnOnce()>(
    stream: &crate::ZerobusArrowStream,
    admitted: F,
) -> crate::ZerobusResult<()> {
    stream.flush_with_admission(admitted).await
}

/// Close, releasing native admission after publishing the close request.
#[doc(hidden)]
pub async fn close_arrow_stream_ordered<F: FnOnce()>(
    stream: &crate::ZerobusArrowStream,
    admitted: F,
) -> crate::ZerobusResult<()> {
    stream.close_with_admission(admitted).await
}

/// Marks that an Arrow stream may retain foreign Arrow C Data owners.
#[cfg(feature = "internal-arrow-c-data")]
#[doc(hidden)]
pub fn mark_arrow_stream_c_data_ingested(stream: &crate::ZerobusArrowStream) {
    stream.mark_c_data_ingested();
}

/// Returns whether Arrow stream destruction must wait for foreign C Data owners.
#[cfg(feature = "internal-arrow-c-data")]
#[doc(hidden)]
pub fn arrow_stream_has_ingested_c_data(stream: &crate::ZerobusArrowStream) -> bool {
    stream.has_ingested_c_data()
}

/// Recreates an Arrow stream from a snapshot already checked by a binding.
#[cfg(feature = "internal-arrow-c-data")]
#[doc(hidden)]
pub async fn recreate_arrow_stream_from_batches(
    sdk: &crate::ZerobusSdk,
    stream: &crate::ZerobusArrowStream,
    batches: Vec<crate::RecordBatch>,
) -> crate::ZerobusResult<crate::ZerobusArrowStream> {
    sdk.recreate_arrow_stream_from_batches(stream, batches)
        .await
}

/// Validates and decodes an IPC batch; the decoded batch owns its buffers.
#[cfg(feature = "internal-arrow-c-data")]
#[doc(hidden)]
#[allow(clippy::result_large_err)]
pub fn prepare_arrow_ipc_batch(
    stream: &crate::ZerobusArrowStream,
    bytes: &[u8],
) -> crate::ZerobusResult<crate::RecordBatch> {
    stream.prepare_ipc_batch(bytes)
}

/// Ingests Arrow IPC stream bytes, decoding and validating them once before queueing.
#[cfg(feature = "internal-arrow-c-data")]
#[doc(hidden)]
#[allow(clippy::result_large_err)]
pub async fn ingest_arrow_ipc_batch_slice(
    stream: &crate::ZerobusArrowStream,
    bytes: &[u8],
) -> crate::ZerobusResult<crate::OffsetId> {
    stream.ingest_ipc_batch_slice(bytes).await
}

/// Queues a schema-validated batch; still checks admission and reserves capacity.
#[cfg(feature = "internal-arrow-c-data")]
#[doc(hidden)]
#[allow(clippy::result_large_err)]
pub async fn enqueue_validated_arrow_batch(
    stream: &crate::ZerobusArrowStream,
    batch: crate::RecordBatch,
) -> crate::ZerobusResult<crate::OffsetId> {
    stream.enqueue_validated_batch(batch).await
}

/// The core's crash bound for `max_inflight_requests`: `isize::MAX` divided
/// by the landing zone's largest per-slot element size, bounded by the
/// semaphore permit limit. A value above the bound fails with a
/// non-retryable `ZerobusError::InvalidArgument`.
#[doc(hidden)]
pub const MAX_INFLIGHT_REQUESTS_LIMIT: usize =
    crate::stream_options::defaults::MAX_INFLIGHT_REQUESTS_LIMIT;

/// The core's crash bound for `max_inflight_batches` (the semaphore permit
/// limit). A value above the bound fails with a non-retryable
/// `ZerobusError::InvalidArgument`.
#[cfg(feature = "arrow-flight")]
#[doc(hidden)]
pub const MAX_INFLIGHT_BATCHES_LIMIT: usize = crate::stream_options::MAX_INFLIGHT_BATCHES_LIMIT;

/// Checks `max_inflight_requests` against the core maximum, for native
/// bindings' options readers. A value above the maximum fails with a
/// non-retryable `ZerobusError::InvalidArgument`.
#[doc(hidden)]
pub fn check_max_inflight_requests(value: u64) -> Result<(), crate::ZerobusError> {
    crate::stream_options::check_max_inflight_requests(value)
}

/// Checks `max_inflight_batches` against the core maximum, for native
/// bindings' options readers. A value above the maximum fails with a
/// non-retryable `ZerobusError::InvalidArgument`.
#[doc(hidden)]
pub fn check_max_inflight_batches(value: u64) -> Result<(), crate::ZerobusError> {
    crate::stream_options::check_max_inflight_batches(value)
}
