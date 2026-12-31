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

/// Submit-order admission for native stream calls. This is not a public SDK API.
#[doc(hidden)]
pub mod ffi_admission {
    use std::future::Future;
    use std::pin::Pin;
    use std::sync::Arc;
    use std::task::{Context, Poll};
    use tokio::sync::{Mutex, OwnedMutexGuard};
    use tokio::time::Instant;

    pub(crate) type Queue = Mutex<()>;
    type Waiter = Pin<Box<dyn Future<Output = OwnedMutexGuard<()>> + Send>>;

    /// A place in the fair admission queue, reserved before the task is spawned.
    pub struct Ticket {
        turn: Turn,
    }

    /// A place in the admission queue with a submission time for deadline accounting.
    pub struct TimedTicket {
        issued_at: Instant,
        ticket: Ticket,
    }

    enum Turn {
        Ready(OwnedMutexGuard<()>),
        Waiting(Waiter),
        Empty,
    }

    impl Ticket {
        pub(crate) fn issue(queue: &Arc<Queue>) -> Self {
            Self {
                turn: Self::reserve(queue),
            }
        }

        fn reserve(queue: &Arc<Queue>) -> Turn {
            if let Ok(guard) = Arc::clone(queue).try_lock_owned() {
                return Turn::Ready(guard);
            }
            // Cooperative-budget exhaustion must not stop the first poll before
            // Tokio registers this waiter. Callbacks can run on Tokio workers.
            let mut waiter: Waiter =
                Box::pin(tokio::task::unconstrained(Arc::clone(queue).lock_owned()));
            // Tokio queues mutex waiters on their first poll. Register on the
            // caller thread so task scheduling cannot change submission order.
            let mut context = Context::from_waker(futures::task::noop_waker_ref());
            match waiter.as_mut().poll(&mut context) {
                Poll::Ready(guard) => Turn::Ready(guard),
                Poll::Pending => Turn::Waiting(waiter),
            }
        }

        /// Wait until all earlier admissions have finished.
        pub async fn wait(mut self) -> OwnedMutexGuard<()> {
            match std::mem::replace(&mut self.turn, Turn::Empty) {
                Turn::Ready(guard) => guard,
                Turn::Waiting(waiter) => waiter.await,
                Turn::Empty => unreachable!("admission ticket was already consumed"),
            }
        }

        fn poll_turn(&mut self, cx: &mut Context<'_>) -> Poll<OwnedMutexGuard<()>> {
            match &mut self.turn {
                Turn::Ready(_) => match std::mem::replace(&mut self.turn, Turn::Empty) {
                    Turn::Ready(guard) => Poll::Ready(guard),
                    _ => unreachable!("admission ticket changed while polling"),
                },
                Turn::Waiting(waiter) => match waiter.as_mut().poll(cx) {
                    Poll::Ready(guard) => {
                        self.turn = Turn::Empty;
                        Poll::Ready(guard)
                    }
                    Poll::Pending => Poll::Pending,
                },
                Turn::Empty => unreachable!("admission ticket was already consumed"),
            }
        }

        /// Waits for the turn until `deadline`. On expiry, return the ticket with its
        /// waiter still queued so a state-changing caller can release it after publishing.
        pub(crate) async fn wait_until(
            mut self,
            deadline: Instant,
        ) -> Result<OwnedMutexGuard<()>, Self> {
            match tokio::time::timeout_at(deadline, std::future::poll_fn(|cx| self.poll_turn(cx)))
                .await
            {
                Ok(guard) => Ok(guard),
                Err(_) => Err(self),
            }
        }
    }

    impl TimedTicket {
        pub(crate) fn issue(queue: &Arc<Queue>) -> Self {
            let issued_at = Instant::now();
            Self {
                issued_at,
                ticket: Ticket::issue(queue),
            }
        }

        /// When the call was submitted. Async deadlines count from here.
        pub(crate) fn issued_at(&self) -> Instant {
            self.issued_at
        }

        /// Wait until all earlier admissions have finished, with no deadline.
        pub(crate) async fn wait(self) -> OwnedMutexGuard<()> {
            self.ticket.wait().await
        }

        /// Waits for the turn until `deadline`. On expiry, return the ticket with its
        /// waiter still queued so a state-changing caller can release it after publishing.
        pub(crate) async fn wait_until(
            self,
            deadline: Instant,
        ) -> Result<OwnedMutexGuard<()>, Self> {
            match self.ticket.wait_until(deadline).await {
                Ok(guard) => Ok(guard),
                Err(ticket) => Err(Self {
                    issued_at: self.issued_at,
                    ticket,
                }),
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

        #[tokio::test(start_paused = true)]
        async fn timed_ticket_records_submission_before_waiting() {
            let queue = Arc::new(Queue::default());
            let head = Ticket::issue(&queue);
            let submitted_at = Instant::now();
            let timed = TimedTicket::issue(&queue);
            tokio::time::advance(std::time::Duration::from_secs(5)).await;
            assert_eq!(timed.issued_at(), submitted_at);
            drop(head);
            drop(timed.wait_until(Instant::now()).await.ok().unwrap());
        }

        #[tokio::test(start_paused = true)]
        async fn expired_turn_stays_queued_until_dropped() {
            let queue = Arc::new(Queue::default());
            let head = Ticket::issue(&queue);
            let expired = TimedTicket::issue(&queue);
            let issued_at = expired.issued_at();
            let later = Ticket::issue(&queue);
            let expired = match expired.wait_until(Instant::now()).await {
                Err(ticket) => ticket,
                Ok(_) => panic!("ticket acquired while the head turn was held"),
            };

            drop(head);
            assert_eq!(expired.issued_at(), issued_at);
            let expired_wait = expired.ticket.wait();
            let later_wait = later.wait();
            tokio::pin!(expired_wait);
            tokio::pin!(later_wait);
            let expired_guard = tokio::select! {
                biased;
                guard = &mut expired_wait => guard,
                _guard = &mut later_wait => panic!("later ticket passed the expired turn"),
            };
            drop(expired_guard);
            drop(later_wait.await);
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
pub fn arrow_admission_ticket(stream: &crate::ZerobusArrowStream) -> ffi_admission::Ticket {
    stream.ffi_admission_ticket()
}

/// Reserves a timed Arrow FFI admission turn for flush or close.
#[doc(hidden)]
pub fn arrow_admission_ticket_timed(
    stream: &crate::ZerobusArrowStream,
) -> ffi_admission::TimedTicket {
    stream.ffi_admission_ticket_timed()
}

/// Reserve the next FFI admission turn for a gRPC stream before spawning an async call.
#[doc(hidden)]
pub fn grpc_admission_ticket(stream: &crate::ZerobusStream) -> ffi_admission::Ticket {
    stream.ffi_admission_ticket()
}

/// Reserve a timed gRPC FFI admission turn for an async flush.
#[doc(hidden)]
pub fn grpc_admission_ticket_timed(stream: &crate::ZerobusStream) -> ffi_admission::TimedTicket {
    stream.ffi_admission_ticket_timed()
}

/// Flush a gRPC stream in submission order. The turn wait and the acknowledgment wait
/// share one `flush_timeout_ms` budget counted from `ticket`'s submission.
#[doc(hidden)]
pub async fn flush_grpc_stream_ordered(
    stream: &crate::ZerobusStream,
    ticket: ffi_admission::TimedTicket,
) -> crate::ZerobusResult<()> {
    stream.flush_ordered(ticket).await
}

/// Runs the checks that `ZerobusStream::ingest_record_offset` runs before it
/// queues: open stream, record type and `max_ingest_payload_bytes`. A nowait
/// binding call uses it to return these errors before it returns. Queue the
/// result with [`enqueue_prepared_grpc_batch`].
#[doc(hidden)]
#[allow(clippy::result_large_err)]
pub fn prepare_grpc_record(
    stream: &crate::ZerobusStream,
    payload: impl Into<crate::PreparedInput>,
) -> crate::ZerobusResult<crate::EncodedBatch> {
    stream.check_open()?;
    stream.prepare_record(payload)
}

/// Runs the checks that `ZerobusStream::ingest_records_offset` runs before it
/// queues: open stream, record type and `max_ingest_payload_bytes`, with the
/// same errors. A nowait binding call uses it to return these errors before it
/// returns. Queue the result with [`enqueue_prepared_grpc_batch`].
#[doc(hidden)]
#[allow(clippy::result_large_err)]
pub fn prepare_grpc_records<I, T>(
    stream: &crate::ZerobusStream,
    payload: I,
) -> crate::ZerobusResult<crate::EncodedBatch>
where
    I: IntoIterator<Item = T>,
    T: Into<crate::PreparedInput>,
{
    stream.check_open()?;
    stream.prepare_records(payload)
}

/// Runs only the `max_ingest_payload_bytes` check of [`prepare_grpc_record`], with
/// the same error. It needs no stream, so a nowait binding call can return the
/// size error while it cannot read the stream.
#[doc(hidden)]
#[allow(clippy::result_large_err)]
pub fn check_grpc_record_size(
    record: &crate::EncodedRecord,
    max_ingest_payload_bytes: usize,
) -> crate::ZerobusResult<()> {
    crate::record_types::check_single_payload_size(encoded_len(record), max_ingest_payload_bytes)
}

/// Runs only the `max_ingest_payload_bytes` check of [`prepare_grpc_records`], with
/// the same error, which names the first record over the limit. It needs no
/// stream, so a nowait binding call can return the size error while it cannot read
/// the stream.
#[doc(hidden)]
#[allow(clippy::result_large_err)]
pub fn check_grpc_records_size(
    records: &[crate::EncodedRecord],
    max_ingest_payload_bytes: usize,
) -> crate::ZerobusResult<()> {
    let mut limit = crate::record_types::PayloadSizeLimit::new(max_ingest_payload_bytes);
    for (index, record) in records.iter().enumerate() {
        limit.add(index, encoded_len(record))?;
    }
    Ok(())
}

/// The encoded size in bytes, as the payload limit counts it.
fn encoded_len(record: &crate::EncodedRecord) -> usize {
    match record {
        crate::EncodedRecord::Json(value) => value.len(),
        crate::EncodedRecord::Proto(value) => value.len(),
        #[cfg(feature = "avro")]
        crate::EncodedRecord::Avro(value) => value.len(),
    }
}

/// Queues a batch from [`prepare_grpc_record`] or [`prepare_grpc_records`].
/// Returns `None` for an empty batch, like `ingest_records_offset`, without reserving
/// capacity or checking the stream. A non-empty batch reserves capacity and fails if
/// the stream closed after the prepare.
#[doc(hidden)]
pub async fn enqueue_prepared_grpc_batch(
    stream: &crate::ZerobusStream,
    batch: crate::EncodedBatch,
) -> crate::ZerobusResult<Option<crate::OffsetId>> {
    if batch.is_empty() {
        return Ok(None);
    }
    stream.enqueue_prepared_batch(batch).await.map(Some)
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
    stream.close_for_ffi(None).await
}

/// Flush in submission order. The wait and the admission share one `flush_timeout_ms`
/// budget counted from `ticket`'s submission.
#[doc(hidden)]
pub async fn flush_arrow_stream_ordered(
    stream: &crate::ZerobusArrowStream,
    ticket: ffi_admission::TimedTicket,
) -> crate::ZerobusResult<()> {
    stream.flush_ordered(ticket).await
}

/// Close in submission order. The admission shares the close deadline counted from
/// `ticket`'s submission.
#[doc(hidden)]
pub async fn close_arrow_stream_ordered(
    stream: &crate::ZerobusArrowStream,
    ticket: ffi_admission::TimedTicket,
) -> crate::ZerobusResult<()> {
    stream.close_for_ffi(Some(ticket)).await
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

/// Configuration captured from an Arrow stream for a binding's recreate operation.
#[cfg(feature = "internal-arrow-c-data")]
#[doc(hidden)]
pub struct ArrowRecreateSource(crate::sdk::ArrowRecreateSource);

/// Captures the source configuration without retaining the stream.
#[cfg(feature = "internal-arrow-c-data")]
#[doc(hidden)]
pub fn capture_arrow_recreate_source(stream: &crate::ZerobusArrowStream) -> ArrowRecreateSource {
    ArrowRecreateSource(crate::sdk::ArrowRecreateSource::capture(stream))
}

/// Recreates an Arrow stream from captured configuration and checked batches.
#[cfg(feature = "internal-arrow-c-data")]
#[doc(hidden)]
pub async fn recreate_arrow_stream_from_source(
    sdk: &crate::ZerobusSdk,
    source: ArrowRecreateSource,
    batches: Vec<crate::RecordBatch>,
) -> crate::ZerobusResult<crate::ZerobusArrowStream> {
    sdk.recreate_arrow_stream_from_source(source.0, batches)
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

/// Retains the stream across a blocking or asynchronous close in native bindings.
#[doc(hidden)]
pub fn close_stream(
    stream: std::sync::Arc<crate::ZerobusStream>,
) -> impl std::future::Future<Output = crate::ZerobusResult<()>> {
    crate::ZerobusStream::close_shared(stream)
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::{EncodedRecord, ZerobusError};

    #[test]
    fn size_check_hooks_match_the_prepare_errors() {
        let record = EncodedRecord::Json("x".repeat(17));
        assert!(check_grpc_record_size(&record, 17).is_ok());
        let Err(ZerobusError::InvalidArgument(msg)) = check_grpc_record_size(&record, 16) else {
            panic!("expected InvalidArgument");
        };
        assert_eq!(
            msg,
            "Ingest payload too large: 17 bytes exceeds the configured limit of 16 bytes"
        );

        let records: Vec<_> = (0..3)
            .map(|_| EncodedRecord::Proto(vec![0u8; 10]))
            .collect();
        assert!(check_grpc_records_size(&records, 30).is_ok());
        assert!(check_grpc_records_size(&[], 0).is_ok());
        let Err(ZerobusError::InvalidArgument(msg)) = check_grpc_records_size(&records, 25) else {
            panic!("expected InvalidArgument");
        };
        assert_eq!(
            msg,
            "Ingest payload too large: 30 bytes after record 2 exceeds the configured limit of 25 bytes"
        );
    }
}
