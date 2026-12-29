//! Acknowledgment tracking: waiting for offsets and inspecting unacked records.
//!
//! Transport-agnostic: these only touch the offset generator, watch channels,
//! and the failed-records buffer. They don't move bytes; they observe progress
//! the IO tasks report back.

use std::sync::atomic::Ordering;
#[cfg(feature = "test-hooks")]
use std::sync::Arc;

#[cfg(feature = "test-hooks")]
use tokio::sync::Notify;
use tokio::time::{Duration, Instant};
use tracing::{debug, error, instrument, trace};

use super::ZerobusStream;
use crate::grpc_status::GrpcStatus;
use crate::{EncodedBatch, EncodedRecord, OffsetId, ZerobusError, ZerobusResult};

impl ZerobusStream {
    /// Once a stream has opened, a later stream-creation failure belongs to a
    /// recovery attempt. Preserve its status while presenting it through the
    /// established stream-operation error variant.
    pub(super) fn normalize_wait_error(error: ZerobusError) -> ZerobusError {
        match error {
            ZerobusError::CreateStreamError(status) => ZerobusError::StreamClosedError(status),
            error => error,
        }
    }

    /// The failed stream's terminal cause, normalized for wait-path callers.
    ///
    /// Prefers the stored `terminal_error`; the watch can take a late retryable write after
    /// the cause is published, which would disagree with the ingest path (`check_open`). The
    /// wait-path readers (`published_error` and both `wait_for_offset_internal` branches) go
    /// through here so they can't drift apart; `check_open` and the mux lane read
    /// `terminal_error` alone, without the watch fallback. The caller is responsible for
    /// ordering: read only after `terminal_token` is cancelled (or `is_closed` is set), or
    /// this may be `None`.
    pub(super) fn stored_or_published_cause(&self) -> Option<ZerobusError> {
        self.terminal_error
            .get()
            .cloned()
            .or_else(|| self.server_error_rx.borrow().clone())
            .map(Self::normalize_wait_error)
    }

    /// Internal: the terminal cause the stream published once it failed on its own, or `None`
    /// while it is still open. Not part of the supported public API. `recreate_stream` prefers
    /// it over a replay enqueue's own error, so the caller sees the replacement's true (possibly
    /// terminal) verdict when the enqueue races the failure; the language bindings use it to
    /// report a failed stream's real cause.
    ///
    /// Waits for `terminal_token` before reading, so the cause is visible (every path cancels
    /// the token right after setting `is_closed`, so this returns promptly and never hangs; a
    /// still-open stream returns `None` without awaiting). It may return a lingering transient
    /// error if called after a clean `close()` during recovery, so callers use it only on a
    /// stream already known to have failed.
    #[doc(hidden)]
    pub async fn published_error(&self) -> Option<ZerobusError> {
        if !self.is_closed.load(Ordering::Relaxed) {
            return None;
        }
        self.terminal_token.cancelled().await;
        self.stored_or_published_cause()
    }

    /// Internal method to wait for a specific offset to be acknowledged.
    /// Used by `flush()`, `wait_for_offset()` and the ordered async flush. The wait ends
    /// `flush_timeout_ms` after `started_at`.
    pub(crate) async fn wait_for_offset_internal(
        &self,
        offset_to_wait: OffsetId,
        operation_name: &str,
        started_at: Instant,
    ) -> ZerobusResult<()> {
        let remaining = Duration::from_millis(self.options.flush_timeout_ms)
            .saturating_sub(started_at.elapsed());
        let mut offset_receiver = self.logical_last_received_offset_id_tx.subscribe();
        let mut error_rx = self.server_error_rx.clone();
        let wait_operation = async {
            loop {
                let offset = *offset_receiver.borrow_and_update();

                let stream_id = match self.stream_id.as_deref() {
                    Some(stream_id) => stream_id,
                    None => {
                        error!("Stream ID is None during {}", operation_name.to_lowercase());
                        "None"
                    }
                };
                if let Some(offset) = offset {
                    if offset >= offset_to_wait {
                        debug!(stream_id = %stream_id, "Stream is caught up to the given offset. {} completed.", operation_name);
                        return Ok(());
                    } else {
                        trace!(
                            stream_id = %stream_id,
                            "Stream is caught up to offset {}. Waiting for offset {}.",
                            offset, offset_to_wait
                        );
                    }
                } else {
                    trace!(
                        stream_id = %stream_id,
                        "Stream is not caught up to any offset yet. Waiting for the first offset."
                    );
                }
                if self.is_closed.load(Ordering::Relaxed) {
                    // Re-check offset before failing, it might have been updated.
                    let offset = *offset_receiver.borrow_and_update();
                    if let Some(offset) = offset {
                        if offset >= offset_to_wait {
                            return Ok(());
                        }
                    }
                    // fail_stream sets is_closed, publishes the error, then cancels
                    // terminal_token. This path can observe closure before the final watch
                    // value — and during recovery it still holds the transient error until a
                    // reopen succeeds. So always wait for the token (cancelled right after
                    // is_closed, with no await between, as the mux terminal-cause hook does),
                    // then read, rather than returning a stale or synthetic error early. The
                    // wait returns at once once the token is cancelled.
                    self.terminal_token.cancelled().await;
                    // The ack path publishes the watermark while holding oneshot_map, and
                    // fail_stream cancels the token only after taking that lock. So an ack
                    // that landed before the failure is visible here — re-check before
                    // failing, or we would fail an acked offset and a resend would duplicate.
                    if (*offset_receiver.borrow_and_update())
                        .is_some_and(|offset| offset >= offset_to_wait)
                    {
                        return Ok(());
                    }
                    if let Some(server_error) = self.stored_or_published_cause() {
                        return Err(server_error);
                    }
                    return Err(ZerobusError::StreamClosedError(GrpcStatus::internal(
                        format!("Stream closed during {}", operation_name.to_lowercase()),
                    )));
                }
                // Race between offset updates and server errors.
                tokio::select! {
                    result = offset_receiver.changed() => {
                        // If offset_receiver channel is closed, break the loop.
                        if result.is_err() {
                            break;
                        }
                        // Loop continues to check new offset value.
                    }
                    _ = error_rx.changed() => {
                        // Loop back rather than read the watch here: during recovery it holds
                        // a transient error, and the is_closed check at the top of the loop
                        // waits for terminal_token before reading the cause, so it won't return
                        // that stale error if the stream has just failed.
                    }
                }
            }

            if self.is_closed.load(Ordering::Relaxed) {
                if let Some(server_error) = self.stored_or_published_cause() {
                    return Err(server_error);
                }
            }

            Err(ZerobusError::StreamClosedError(GrpcStatus::internal(
                format!("Stream closed during {}", operation_name.to_lowercase()),
            )))
        };

        match tokio::time::timeout(remaining, wait_operation).await {
            Ok(Ok(())) => Ok(()),
            Ok(Err(e)) => Err(e),
            Err(_) => {
                #[cfg(feature = "test-hooks")]
                {
                    let barrier = self.test_hooks.wait_timeout.lock().await.take();
                    if let Some(barrier) = barrier {
                        barrier.reached.notify_one();
                        barrier.proceed.notified().await;
                    }
                }

                // The ACK can be published after the wait future is dropped but before this
                // timeout result is observed. Do not report a retryable error for durable data.
                if (*offset_receiver.borrow_and_update())
                    .is_some_and(|offset| offset >= offset_to_wait)
                {
                    return Ok(());
                }

                if let Some(stream_id) = self.stream_id.as_deref() {
                    error!(stream_id = %stream_id, table_name = %self.table_properties.table_name, "{} timed out", operation_name);
                } else {
                    error!(table_name = %self.table_properties.table_name, "{} timed out", operation_name);
                }
                Err(ZerobusError::StreamClosedError(
                    GrpcStatus::deadline_exceeded(format!("{} timed out", operation_name)),
                ))
            }
        }
    }

    /// Flushes all currently pending records and waits for their acknowledgments.
    ///
    /// This method captures the current highest offset and waits until all records up to
    /// that offset have been acknowledged by the server. Records ingested during the flush
    /// operation are not included in this flush.
    ///
    /// # Returns
    ///
    /// `Ok(())` when all pending records at the time of the call have been acknowledged.
    ///
    /// # Errors
    ///
    /// * The stream's terminal cause (for example `InvalidArgument`) if it failed before the records were acknowledged
    /// * `StreamClosedError` - If the stream is closed or times out
    ///
    /// # Examples
    ///
    /// ```no_run
    /// # use databricks_zerobus_ingest_sdk::*;
    /// # async fn example(stream: ZerobusStream) -> Result<(), ZerobusError> {
    /// // Ingest many records
    /// for i in 0..1000 {
    ///     let _offset = stream.ingest_record_offset(vec![i as u8]).await?;
    /// }
    ///
    /// // Wait for all to be acknowledged
    /// stream.flush().await?;
    /// println!("All 1000 records have been acknowledged");
    /// # Ok(())
    /// # }
    /// ```
    #[instrument(level = "debug", skip_all, fields(table_name = %self.table_properties.table_name))]
    pub async fn flush(&self) -> ZerobusResult<()> {
        let offset_to_wait = match self.logical_offset_id_generator.last() {
            Some(offset) => offset,
            None => return Ok(()), // Nothing to flush.
        };
        self.wait_for_offset_internal(offset_to_wait, "Flush", Instant::now())
            .await
    }

    /// Ordered async flush for the FFI. Waits for its turn, snapshots the target offset
    /// after every earlier admitted ingest, then waits for acknowledgments. The turn wait
    /// and the acknowledgment wait share one `flush_timeout_ms` budget counted from the
    /// ticket's submission. If the turn does not come in time, the flush covers nothing and
    /// fails with the flush timeout, or with the stream's own error if the stream failed.
    #[cfg(feature = "internal-arrow-c-data")]
    pub(crate) async fn flush_ordered(
        &self,
        ticket: crate::internal::ffi_admission::TimedTicket,
    ) -> ZerobusResult<()> {
        let submitted_at = ticket.issued_at();
        let budget = Duration::from_millis(self.options.flush_timeout_ms);
        let admission = match submitted_at.checked_add(budget) {
            Some(deadline) => match ticket.wait_until(deadline).await {
                Ok(admission) => admission,
                Err(_expired) => {
                    if let Some(stream_id) = self.stream_id.as_deref() {
                        error!(stream_id = %stream_id, table_name = %self.table_properties.table_name, "Flush timed out before its admission turn");
                    } else {
                        error!(table_name = %self.table_properties.table_name, "Flush timed out before its admission turn");
                    }
                    // Keep the failed stream's real cause over the retryable timeout. Only
                    // the stored cause counts: a user close also sets `is_closed`, and the
                    // error channel can hold a transient recovery error.
                    if let Some(cause) = self.terminal_error.get() {
                        return Err(Self::normalize_wait_error(cause.clone()));
                    }
                    return Err(ZerobusError::StreamClosedError(
                        GrpcStatus::deadline_exceeded("Flush timed out"),
                    ));
                }
            },
            // A budget too large for the clock cannot expire, so wait for the turn alone.
            None => ticket.wait().await,
        };
        let target = self.logical_offset_id_generator.last();
        drop(admission);
        match target {
            Some(offset) => {
                self.wait_for_offset_internal(offset, "Flush", submitted_at)
                    .await
            }
            None => Ok(()),
        }
    }

    /// Waits for server acknowledgment of a specific logical offset.
    ///
    /// This method blocks until the server has acknowledged the record or batch at the
    /// specified offset. Use this with offsets returned from `ingest_record_offset()` or
    /// `ingest_records_offset()` to explicitly control when to wait for acknowledgments.
    ///
    /// # Arguments
    ///
    /// * `offset` - The logical offset ID to wait for (returned from `ingest_record_offset()` or `ingest_records_offset()`)
    ///
    /// # Returns
    ///
    /// `Ok(())` when the record/batch at the specified offset has been acknowledged.
    ///
    /// # Errors
    ///
    /// * The stream's terminal cause (for example `InvalidArgument`) if it failed before the offset was acknowledged
    /// * `StreamClosedError` - If the stream is closed or times out while waiting
    ///
    /// # Examples
    ///
    /// ```no_run
    /// # use databricks_zerobus_ingest_sdk::*;
    /// # async fn example(stream: ZerobusStream) -> Result<(), ZerobusError> {
    /// # let my_record = vec![1, 2, 3];
    /// // Queue records, then wait once on the last offset (or call flush()).
    /// let mut last_offset = None;
    /// for i in 0..100 {
    ///     last_offset = Some(stream.ingest_record_offset(vec![i as u8]).await?);
    /// }
    /// if let Some(offset) = last_offset {
    ///     stream.wait_for_offset(offset).await?;
    /// }
    /// println!("All records acknowledged");
    /// # Ok(())
    /// # }
    /// ```
    pub async fn wait_for_offset(&self, offset: OffsetId) -> ZerobusResult<()> {
        self.wait_for_offset_internal(offset, "Waiting for acknowledgement", Instant::now())
            .await
    }

    /// Test-only: pauses a wait after its timeout fires and before it checks the ACK watermark.
    #[cfg(feature = "test-hooks")]
    #[doc(hidden)]
    pub async fn arm_wait_timeout_barrier(&self) -> (Arc<Notify>, Arc<Notify>) {
        let reached = Arc::new(Notify::new());
        let proceed = Arc::new(Notify::new());
        *self.test_hooks.wait_timeout.lock().await = Some(super::TestBarrier {
            reached: Arc::clone(&reached),
            proceed: Arc::clone(&proceed),
        });
        (reached, proceed)
    }

    /// Returns all records that were ingested but not acknowledged by the server.
    ///
    /// This method should only be called after a stream has failed or been closed.
    /// It's useful for implementing custom retry logic or persisting failed records.
    ///
    /// **Note:** This method flattens all unacknowledged records into a single iterator,
    /// losing the original batch grouping.
    /// If you want to preserve the batch grouping, use `ZerobusStream::get_unacked_batches()` instead.
    /// If you want to re-ingest unacknowledged records while preserving their batch
    /// structure, use `ZerobusSdk::recreate_stream()` instead.
    ///
    ///
    /// # Returns
    ///
    /// An iterator over individual `EncodedRecord` items. All unacknowledged records are
    /// flattened into a single sequence, regardless of how they were originally ingested
    /// (via `ingest_record_offset()` or `ingest_records_offset()`).
    ///
    /// # Errors
    ///
    /// * `InvalidStateError` - If called on an active (not closed) stream
    ///
    /// # Examples
    ///
    /// ```no_run
    /// # use databricks_zerobus_ingest_sdk::*;
    /// # async fn example(sdk: ZerobusSdk, mut stream: ZerobusStream) -> Result<(), ZerobusError> {
    /// match stream.close().await {
    ///     Err(e) => {
    ///         // Stream failed, get unacked records
    ///         let unacked = stream.get_unacked_records().await?;
    ///         let total_records = unacked.into_iter().count();
    ///         println!("Failed to acknowledge {} records", total_records);
    ///
    ///         // For re-ingestion with preserved batch structure, use recreate_stream
    ///         let new_stream = sdk.recreate_stream(&stream).await?;
    ///     }
    ///     Ok(_) => println!("All records acknowledged"),
    /// }
    /// # Ok(())
    /// # }
    /// ```
    pub async fn get_unacked_records(&self) -> ZerobusResult<impl Iterator<Item = EncodedRecord>> {
        Ok(self
            .get_unacked_batches()
            .await?
            .into_iter()
            .flat_map(|batch| batch.into_iter()))
    }

    /// Returns all records that were ingested but not acknowledged by the server, grouped by batch.
    ///
    /// This method should only be called after a stream has failed or been closed.
    /// It's useful for implementing custom retry logic or persisting failed records.
    ///
    /// **Note:** This method returns the unacknowledged records as a vector of `EncodedBatch` items,
    /// where each batch corresponds to how records were ingested:
    /// - Each `ingest_record_offset()` call creates a single batch containing one record
    /// - Each `ingest_records_offset()` call creates a single batch containing multiple records
    ///
    /// For alternatives, see `ZerobusStream::get_unacked_records()` and `ZerobusSdk::recreate_stream()`.
    ///
    /// # Returns
    ///
    /// A vector of `EncodedBatch` items. Records are grouped by their original ingestion call.
    pub async fn get_unacked_batches(&self) -> ZerobusResult<Vec<EncodedBatch>> {
        if self.is_closed.load(Ordering::Relaxed) {
            // The supervisor only moves landing-zone records into
            // `failed_records` on a stream failure. A close whose flush timed
            // out can still leave unacked records in the landing zone; drain
            // them here too and retain them so repeat calls return the same result.
            let mut failed = self.failed_records.write().await;
            failed.extend(
                self.landing_zone
                    .remove_all()
                    .into_iter()
                    .map(|request| request.payload),
            );
            return Ok(failed.clone());
        }
        if let Some(stream_id) = self.stream_id.as_deref() {
            error!(stream_id = %stream_id, "Cannot get unacked records from an active stream. Stream must be closed first.");
        } else {
            error!(
                "Cannot get unacked records from an active stream. Stream must be closed first."
            );
        }
        Err(ZerobusError::InvalidStateError(
            "Cannot get unacked records from an active stream. Stream must be closed first."
                .to_string(),
        ))
    }
}
