//! Stream teardown: closing the stream and shutting down its tasks.
//!
//! Transport-agnostic: `close` flushes via the ack path, flips the closed
//! flag, and cancels the supervisor and callback tasks. The IO tasks observe
//! the cancellation and unwind on their own.

use std::sync::atomic::Ordering;

use tokio::time::Duration;
use tracing::{debug, error, info, warn};

use super::ZerobusStream;
use crate::{ZerobusError, ZerobusResult};

/// Maximum time to wait for the supervisor task to finish during stream
/// teardown.
const SHUTDOWN_TIMEOUT_SECS: u64 = 1;
/// Give cooperative tasks a chance to acknowledge abort, without waiting on
/// synchronous user code that Tokio cannot interrupt.
const ABORT_WAIT_TIMEOUT_MS: u64 = 100;

impl ZerobusStream {
    /// Returns whether the stream has been closed.
    pub fn is_closed(&self) -> bool {
        self.is_closed.load(Ordering::Relaxed)
    }

    /// Closes the stream after a flush attempt.
    ///
    /// Once a `close()` has returned, later calls return `Ok(())` at once. If a stream failure
    /// already closed the stream, flushes and shuts down only the supervisor, without draining
    /// callbacks. Otherwise, calls `flush()`, then requests task shutdown even if flushing fails.
    /// A reconnect during the flush can request fresh credentials.
    /// Supervisor shutdown waits up to one second, then at most 100 ms after abort.
    /// A synchronous authentication callback can still be running when this wait ends.
    /// Callback draining uses `callback_max_wait_time_ms` (`None` waits indefinitely).
    /// These waits are separate from the flush timeout.
    /// If cancelled during flush, the supervisor may remain active but ingests return
    /// `InvalidStateError`; call `close()` again to finish teardown. If a `close()` on an
    /// open stream is cancelled after its flush, the next `close()` resumes the remaining
    /// shutdown and callback drain, then returns the cached flush result without flushing
    /// again. A retry restarts each unfinished wait with its full budget, including
    /// `callback_max_wait_time_ms`.
    ///
    /// On a standard stream, if records are still unacknowledged after the flush, the SDK
    /// also reads late acknowledgments from the server for up to 500 ms. This read removes
    /// records from `get_unacked_records()` and calls `on_ack()` for each one, so `close()`
    /// can return the flush error while that list is empty.
    ///
    /// # Returns
    ///
    /// `Ok(())` if flushing succeeded, if a stream failure closed the stream after every
    /// ingested record was acknowledged, or if an earlier `close()` has returned. Task
    /// shutdown errors are not returned. Blocked synchronous user code can outlive the
    /// teardown waits, so `Ok(())` does not guarantee all tasks have exited or resources
    /// are released.
    ///
    /// # Errors
    ///
    /// Returns any errors from the flush operation. If flush fails, some records
    /// may not have been acknowledged. Use `get_unacked_records()` to retrieve them.
    ///
    /// If a stream failure closed the stream while records were still unacknowledged, the
    /// first `close()` returns the failure's error, the one `flush()` returns.
    ///
    /// # Examples
    ///
    /// ```no_run
    /// # use databricks_zerobus_ingest_sdk::*;
    /// # async fn example(mut stream: ZerobusStream) -> Result<(), ZerobusError> {
    /// // After ingesting records...
    /// stream.close().await?;
    /// # Ok(())
    /// # }
    /// ```
    pub async fn close(&mut self) -> ZerobusResult<()> {
        Self::close_shared(&*self).await
    }

    // Capture completion at submission, before a binding schedules the future.
    // A later close is idempotent, even if the first one failed. Overlapping
    // closes all report the result of the same flush.
    pub(crate) fn close_shared(
        stream: impl std::ops::Deref<Target = Self>,
    ) -> impl std::future::Future<Output = ZerobusResult<()>> {
        let completed = stream.close_result.get().is_some();
        async move {
            if completed {
                return Ok(());
            }
            stream.user_closed.store(true, Ordering::Release);
            stream.user_close_token.cancel();
            let mut shutdown = stream.shutdown.lock().await;
            if let Some(result) = stream.close_result.get() {
                return result.clone();
            }
            let result = stream.close_once(&mut shutdown).await;
            let _ = stream.close_result.set(result.clone());
            result
        }
    }

    async fn close_once(&self, shutdown: &mut super::Shutdown) -> ZerobusResult<()> {
        if self.is_closed.load(Ordering::Relaxed) {
            // A cancelled close flushed before teardown stopped: resume it.
            if let Some(flush_result) = shutdown.flush_result.clone() {
                let _ = self.shutdown_supervisor(shutdown).await;
                self.shutdown_callbacks(shutdown).await;
                return flush_result;
            }
            // A stream failure (or mux shutdown) closed the stream. fail_stream publishes its
            // error before cancelling this token, so flush() reports it if records are left
            // unacknowledged.
            self.terminal_token.cancelled().await;
            let result = self.flush().await;
            // close_shared caches this result, so a repeated close() returns Ok(()).
            let _ = self.shutdown_supervisor(shutdown).await;
            return result;
        }
        if let Some(stream_id) = self.stream_id.as_deref() {
            info!(stream_id = %stream_id, "Closing stream");
        } else {
            error!("Stream ID is None during closing");
        }
        let flush_result = self.flush().await;
        shutdown.flush_result = Some(flush_result.clone());
        self.is_closed.store(true, Ordering::Release);
        self.terminal_token.cancel();
        let _ = self.shutdown_supervisor(shutdown).await;
        self.shutdown_callbacks(shutdown).await;
        flush_result
    }

    /// Waits up to one second for cooperative shutdown, then at most 100ms
    /// after abort. Synchronous user code may outlive that budget; the retained
    /// handle is aborted and the timeout outcome is cached for retries.
    pub(super) async fn shutdown_supervisor(
        &self,
        shutdown: &mut super::Shutdown,
    ) -> Option<ZerobusError> {
        if let Some(result) = &shutdown.supervisor_shutdown_result {
            return result.as_ref().err().cloned();
        }
        self.cancellation_token.cancel();
        let joined = match tokio::time::timeout(
            Duration::from_secs(SHUTDOWN_TIMEOUT_SECS),
            &mut shutdown.supervisor_task,
        )
        .await
        {
            Ok(result) => Some(result),
            Err(_) => {
                warn!("Supervisor task did not exit within timeout, aborting");
                shutdown.supervisor_task.abort();
                tokio::time::timeout(
                    Duration::from_millis(ABORT_WAIT_TIMEOUT_MS),
                    &mut shutdown.supervisor_task,
                )
                .await
                .ok()
            }
        };
        let result = match joined {
            Some(Ok(result)) => result,
            Some(Err(join_error)) if join_error.is_cancelled() => Ok(()),
            Some(Err(join_error)) => Err(ZerobusError::UnexpectedStreamResponseError(format!(
                "Supervisor task failed during shutdown: {join_error}"
            ))),
            None => Err(ZerobusError::ConnectionTimeout(
                "Supervisor task did not stop after abort".into(),
            )),
        };
        shutdown.supervisor_shutdown_result = Some(result.clone());
        result.err()
    }

    /// Retain the handle while awaiting callbacks so cancellation can be resumed.
    pub(super) async fn shutdown_callbacks(&self, shutdown: &mut super::Shutdown) {
        // The supervisor has shut down, so no more callbacks are produced. Queued ones run first.
        self.callback_cancellation_token.cancel();
        if let Some(task) = shutdown.callback_handler_task.as_mut() {
            Self::shutdown_callback_task(task, self.options.callback_max_wait_time_ms).await;
            shutdown.callback_handler_task.take();
        }
    }

    /// Drains the callback handler task during teardown. The caller must have
    /// already cancelled the callback task's token. With `Some(ms)`, waits up to
    /// that long then aborts; with `None`, waits indefinitely.
    ///
    /// Split out so the teardown can be exercised in isolation by tests
    /// (`CallbackHandlerHarness`, `testing` feature).
    pub(super) async fn shutdown_callback_task(
        task: &mut tokio::task::JoinHandle<()>,
        callback_max_wait_time_ms: Option<u64>,
    ) {
        if let Some(callback_max_wait_time_ms) = callback_max_wait_time_ms {
            match tokio::time::timeout(Duration::from_millis(callback_max_wait_time_ms), &mut *task)
                .await
            {
                Ok(_) => {
                    debug!("Callback handler task exited gracefully");
                }
                Err(_) => {
                    debug!("Callback handler task did not exit within timeout, aborting");
                    task.abort();
                }
            }
        } else {
            debug!("Callback max wait time is not set, waiting indefinitely");
            let _ = task.await;
        }
    }
}

#[cfg(all(test, feature = "testing"))]
mod tests {
    use std::sync::{atomic::AtomicBool, Arc};

    use tokio::sync::{oneshot, watch, Mutex, RwLock};
    use tokio::task::JoinHandle;
    use tokio_util::sync::CancellationToken;

    use super::*;
    use crate::grpc_status::{GrpcCode, GrpcStatus};
    use crate::{
        landing_zone::LandingZone, MultiplexedStream, NoAuthHeadersProvider, StreamType,
        TableProperties,
    };

    // Substitute only background tasks; tests exercise public close, flush,
    // and recovery, with explicit gates and no gRPC server scheduling.
    fn test_stream(
        supervisor: JoinHandle<ZerobusResult<()>>,
        callback: Option<JoinHandle<()>>,
    ) -> (ZerobusStream, watch::Sender<Option<ZerobusError>>) {
        let (ack_tx, ack_rx) = watch::channel(None);
        let (error_tx, error_rx) = watch::channel(None);
        let stream = ZerobusStream {
            stream_id: Some("cancelled-close".into()),
            last_committed_offset: None,
            stream_type: StreamType::Ephemeral,
            headers_provider: Arc::new(NoAuthHeadersProvider),
            options: crate::StreamConfigurationOptions {
                callback_max_wait_time_ms: None,
                flush_timeout_ms: 1_000,
                ..Default::default()
            },
            table_properties: TableProperties {
                table_name: "catalog.schema.table".into(),
                descriptor_proto: None,
                message_descriptor: None,
                #[cfg(feature = "avro")]
                avro_schema: None,
            },
            landing_zone: Arc::new(LandingZone::new(1)),
            oneshot_map: Arc::new(Mutex::new(Default::default())),
            close_result: Default::default(),
            shutdown: Mutex::new(super::super::Shutdown {
                supervisor_task: supervisor,
                supervisor_shutdown_result: None,
                flush_result: None,
                callback_handler_task: callback,
            }),
            logical_offset_id_generator: Default::default(),
            logical_last_received_offset_id_tx: ack_tx,
            _logical_last_received_offset_id_rx: ack_rx,
            failed_records: Arc::new(RwLock::new(Vec::new())),
            is_closed: Arc::new(AtomicBool::new(false)),
            user_closed: AtomicBool::new(false),
            user_close_token: CancellationToken::new(),
            sync_mutex: Arc::new(Mutex::new(())),
            terminal_token: CancellationToken::new(),
            server_error_rx: error_rx,
            terminal_error: Arc::new(std::sync::OnceLock::new()),
            stream_stats: Arc::new(Default::default()),
            #[cfg(feature = "test-hooks")]
            teardown_hooks: Arc::default(),
            cancellation_token: CancellationToken::new(),
            callback_cancellation_token: CancellationToken::new(),
            dynamic_message_descriptor: None,
            #[cfg(feature = "internal-arrow-c-data")]
            ffi_admission: Arc::default(),
            #[cfg(feature = "test-hooks")]
            receiver_teardown: Arc::new(tokio::sync::Notify::new()),
            #[cfg(feature = "test-hooks")]
            test_hooks: Arc::new(super::super::TestHooks::default()),
        };
        (stream, error_tx)
    }

    #[cfg(feature = "internal-arrow-c-data")]
    #[tokio::test(start_paused = true)]
    async fn mux_ordered_flush_uses_call_deadline_for_held_turn() {
        let (stream, _errors) = test_stream(tokio::spawn(async { Ok(()) }), None);
        let mux = MultiplexedStream::from_streams(vec![stream]);
        let held = mux.ffi_admission_ticket().wait().await;
        let started_at = tokio::time::Instant::now();
        tokio::time::advance(Duration::from_millis(1_001)).await;
        let error = mux.flush_ordered(started_at).await.unwrap_err();
        assert!(error.is_retryable());
        match error {
            ZerobusError::StreamClosedError(status) => {
                assert_eq!(status.code(), GrpcCode::DeadlineExceeded);
                assert_eq!(status.message(), "Flush timed out");
            }
            other => panic!("unexpected error: {other:?}"),
        }
        drop(held);
    }

    #[cfg(feature = "internal-arrow-c-data")]
    #[tokio::test(start_paused = true)]
    async fn mux_ordered_flush_returns_terminal_lane_cause_on_turn_expiry() {
        let (stream, _errors) = test_stream(tokio::spawn(async { Ok(()) }), None);
        let terminal_error = Arc::clone(&stream.terminal_error);
        let is_closed = Arc::clone(&stream.is_closed);
        let terminal_token = stream.terminal_token.clone();
        let mux = MultiplexedStream::from_streams(vec![stream]);
        let held = mux.ffi_admission_ticket().wait().await;
        let started_at = tokio::time::Instant::now();
        let flush = mux.flush_ordered(started_at);
        tokio::pin!(flush);
        assert!(futures::poll!(&mut flush).is_pending());

        tokio::time::advance(Duration::from_millis(1_001)).await;
        let cause = ZerobusError::StreamClosedError(GrpcStatus::permission_denied("denied"));
        terminal_error.set(cause.clone()).unwrap();
        is_closed.store(true, Ordering::Release);
        terminal_token.cancel();

        let error = flush.await.unwrap_err();
        assert!(!error.is_retryable());
        assert!(
            matches!(&error, ZerobusError::StreamClosedError(status) if status.code() == GrpcCode::PermissionDenied && status.message() == "denied"),
            "expected terminal lane cause, got {error:?}"
        );
        drop(held);
    }

    #[cfg(feature = "internal-arrow-c-data")]
    #[tokio::test(start_paused = true)]
    async fn mux_ordered_flush_preserves_failure_variant_with_or_without_turn_expiry() {
        let (stream, _errors) = test_stream(tokio::spawn(async { Ok(()) }), None);
        let terminal_error = Arc::clone(&stream.terminal_error);
        let mux = MultiplexedStream::from_streams(vec![stream]);
        let held = mux.ffi_admission_ticket().wait().await;
        let flush = mux.flush_ordered(tokio::time::Instant::now());
        tokio::pin!(flush);
        assert!(futures::poll!(&mut flush).is_pending());

        terminal_error
            .set(ZerobusError::CreateStreamError(
                GrpcStatus::permission_denied("denied"),
            ))
            .unwrap();
        tokio::time::advance(Duration::from_millis(1_001)).await;
        let expired_error = flush.await.unwrap_err();
        drop(held);
        let admitted_error = mux
            .flush_ordered(tokio::time::Instant::now())
            .await
            .unwrap_err();

        assert!(
            matches!(admitted_error, ZerobusError::CreateStreamError(_)),
            "expected stored failure after admission, got {admitted_error:?}"
        );
        assert!(
            matches!(expired_error, ZerobusError::CreateStreamError(_)),
            "expected same stored failure after expiry, got {expired_error:?}"
        );
    }

    // The lane stores its cause before it sets `is_closed`. A turn that expires in
    // that window must still report the stored cause, not a retryable timeout.
    #[cfg(feature = "internal-arrow-c-data")]
    #[tokio::test(start_paused = true)]
    async fn mux_ordered_flush_reads_published_cause_before_is_closed() {
        let (stream, _errors) = test_stream(tokio::spawn(async { Ok(()) }), None);
        let terminal_error = Arc::clone(&stream.terminal_error);
        let mux = MultiplexedStream::from_streams(vec![stream]);
        let held = mux.ffi_admission_ticket().wait().await;
        let started_at = tokio::time::Instant::now();
        let flush = mux.flush_ordered(started_at);
        tokio::pin!(flush);
        assert!(futures::poll!(&mut flush).is_pending());

        tokio::time::advance(Duration::from_millis(1_001)).await;
        // Publish the cause only. `is_closed` and `terminal_token` stay unset.
        let cause = ZerobusError::StreamClosedError(GrpcStatus::permission_denied("denied"));
        terminal_error.set(cause).unwrap();

        let error = flush.await.unwrap_err();
        assert!(!error.is_retryable());
        assert!(
            matches!(&error, ZerobusError::StreamClosedError(status) if status.code() == GrpcCode::PermissionDenied && status.message() == "denied"),
            "expected published lane cause, got {error:?}"
        );
        drop(held);
    }

    #[cfg(feature = "internal-arrow-c-data")]
    #[tokio::test(start_paused = true)]
    async fn mux_ordered_flush_waits_for_healthy_lane_then_returns_published_cause() {
        let (first, _first_errors) = test_stream(tokio::spawn(async { Ok(()) }), None);
        let (second, _second_errors) = test_stream(tokio::spawn(async { Ok(()) }), None);
        let terminal_error = Arc::clone(&first.terminal_error);
        let mux = MultiplexedStream::from_streams(vec![first, second]);
        let mut tickets = mux.ffi_flush_tickets().into_iter();
        let first_turn = tickets.next().unwrap().wait().await;
        let second_turn = tickets.next().unwrap().wait().await;
        let flush = mux.flush_ordered(tokio::time::Instant::now());
        tokio::pin!(flush);
        assert!(futures::poll!(&mut flush).is_pending());

        // Publish the cause while the flush waits, before the lane is marked closed.
        terminal_error
            .set(ZerobusError::StreamClosedError(
                GrpcStatus::permission_denied("denied"),
            ))
            .unwrap();
        drop(first_turn);

        // The healthy lane's turn is still held: the flush waits for it, like a
        // flush over every lane, before it reports the failed lane.
        assert!(futures::poll!(&mut flush).is_pending());
        drop(second_turn);
        let error = match futures::poll!(&mut flush) {
            std::task::Poll::Ready(Err(error)) => error,
            std::task::Poll::Ready(Ok(())) => panic!("flush succeeded after the lane failed"),
            std::task::Poll::Pending => panic!("flush did not report the published lane cause"),
        };
        assert!(!error.is_retryable());
        assert!(
            matches!(&error, ZerobusError::StreamClosedError(status) if status.code() == GrpcCode::PermissionDenied && status.message() == "denied"),
            "expected published lane cause, got {error:?}"
        );
    }

    #[cfg(feature = "internal-arrow-c-data")]
    #[tokio::test(start_paused = true)]
    async fn mux_ordered_flush_covers_ingest_admitted_before_its_turn() {
        let (stream, _errors) = test_stream(tokio::spawn(async { Ok(()) }), None);
        let ack_tx = stream.logical_last_received_offset_id_tx.clone();
        let mux = MultiplexedStream::from_streams(vec![stream]);
        let held = mux.ffi_admission_ticket().wait().await;
        let ingest_ticket = mux.ffi_admission_ticket();
        let started_at = tokio::time::Instant::now();
        let flush = mux.flush_ordered(started_at);
        tokio::pin!(flush);
        assert!(futures::poll!(&mut flush).is_pending());

        drop(held);
        let ingest_admission = ingest_ticket.wait().await;
        let id = mux.ingest_record(vec![1]).await.unwrap();
        drop(ingest_admission);
        assert!(
            futures::poll!(&mut flush).is_pending(),
            "flush must snapshot its target after taking its turn"
        );

        ack_tx.send(Some(id.sub_offset())).unwrap();
        flush.await.unwrap();
    }

    #[cfg(feature = "internal-arrow-c-data")]
    #[tokio::test(start_paused = true)]
    async fn mux_ordered_flush_shares_turn_and_ack_deadline() {
        let (stream, _errors) = test_stream(tokio::spawn(async { Ok(()) }), None);
        let mux = MultiplexedStream::from_streams(vec![stream]);
        let held = mux.ffi_admission_ticket().wait().await;
        let ingest_ticket = mux.ffi_admission_ticket();
        let started_at = tokio::time::Instant::now();
        let flush = mux.flush_ordered(started_at);
        tokio::pin!(flush);
        assert!(futures::poll!(&mut flush).is_pending());

        tokio::time::advance(Duration::from_millis(800)).await;
        drop(held);
        let ingest_admission = ingest_ticket.wait().await;
        mux.ingest_record(vec![1]).await.unwrap();
        drop(ingest_admission);
        assert!(futures::poll!(&mut flush).is_pending());

        tokio::time::advance(Duration::from_millis(201)).await;
        let error = match futures::poll!(&mut flush) {
            std::task::Poll::Ready(Err(error)) => error,
            std::task::Poll::Ready(Ok(())) => panic!("flush succeeded before the target was acked"),
            std::task::Poll::Pending => panic!("flush must expire on the original call deadline"),
        };
        assert!(error.is_retryable());
        assert!(
            matches!(&error, ZerobusError::StreamClosedError(status) if status.code() == GrpcCode::DeadlineExceeded && status.message() == "Flush timed out"),
            "expected shared flush deadline, got {error:?}"
        );
    }

    // An ingest in the window between the `is_closed` store and the watch publish must
    // read the stored `terminal_error`, not a synthetic retryable one.
    #[cfg(feature = "test-hooks")]
    #[tokio::test]
    async fn ingest_in_closed_before_published_window_reads_terminal_cause() {
        use crate::stream::grpc::supervisor::{PauseBarrier, PauseGate};

        let (stream, error_tx) = test_stream(tokio::spawn(async { Ok(()) }), None);

        let reached = Arc::new(tokio::sync::Notify::new());
        let proceed = Arc::new(tokio::sync::Notify::new());
        let gate: PauseGate = Arc::new(Mutex::new(Some(PauseBarrier {
            reached: Arc::clone(&reached),
            proceed: Arc::clone(&proceed),
        })));

        // Use the stream's own state so the end can also check the watch publish and the
        // token cancel. A non-retryable cause distinguishes it from the synthetic one.
        let is_closed = Arc::clone(&stream.is_closed);
        let terminal_error = Arc::clone(&stream.terminal_error);
        let sync_mutex = Arc::clone(&stream.sync_mutex);
        let terminal_token = stream.terminal_token.clone();
        let landing_zone = Arc::clone(&stream.landing_zone);
        let oneshot_map = Arc::clone(&stream.oneshot_map);
        let failed_records = Arc::clone(&stream.failed_records);
        let error_tx =
            crate::stream_stats::ServerErrorSender::new(error_tx, Arc::clone(&stream.stream_stats));
        let failing = tokio::spawn(async move {
            let callback_tx = None;
            let error = ZerobusError::InvalidArgument("terminal".into());
            ZerobusStream::fail_stream(
                sync_mutex.as_ref(),
                is_closed.as_ref(),
                &terminal_token,
                terminal_error.as_ref(),
                &error_tx,
                landing_zone,
                oneshot_map,
                failed_records,
                &error,
                &callback_tx,
                None,
                Some(&gate),
            )
            .await;
        });

        reached.notified().await;
        assert!(stream.is_closed());
        // Still in the window: the watch and the token come after the barrier.
        assert!(stream.server_error_rx.borrow().is_none());
        assert!(!stream.terminal_token.is_cancelled());

        let error = stream
            .ingest_record_offset(b"late".to_vec())
            .await
            .unwrap_err();
        assert!(!error.is_retryable());
        assert!(
            matches!(&error, ZerobusError::InvalidArgument(_)),
            "expected the stored terminal cause, got {error:?}"
        );

        proceed.notify_one();
        failing.await.unwrap();

        // After the window, the watch gets the cause and the token is cancelled.
        assert!(stream.terminal_token.is_cancelled());
        assert!(matches!(
            &*stream.server_error_rx.borrow(),
            Some(ZerobusError::InvalidArgument(_))
        ));
    }

    // `published_error` (the `recreate_stream` replay guard) must return the stored
    // terminal cause, not a later retryable write on the watch, so it agrees with
    // the ingest path.
    #[tokio::test]
    async fn published_error_prefers_terminal_cause_over_watch() {
        let (stream, error_tx) = test_stream(tokio::spawn(async { Ok(()) }), None);

        stream
            .terminal_error
            .set(ZerobusError::InvalidArgument("terminal".into()))
            .unwrap();
        stream.is_closed.store(true, Ordering::Release);
        stream.terminal_token.cancel();
        // A late retryable error lands on the watch after the cause was published.
        error_tx
            .send(Some(ZerobusError::StreamClosedError(
                GrpcStatus::unavailable("late retryable"),
            )))
            .unwrap();

        let error = stream
            .published_error()
            .await
            .expect("closed stream has a cause");
        assert!(!error.is_retryable());
        assert!(
            matches!(&error, ZerobusError::InvalidArgument(_)),
            "expected the stored terminal cause, got {error:?}"
        );
    }

    // `wait_for_offset`/`flush` must fail with the stored terminal cause, not a later
    // retryable write on the watch, so they agree with `published_error` and ingest.
    #[tokio::test]
    async fn wait_for_offset_prefers_terminal_cause_over_watch() {
        let (stream, error_tx) = test_stream(tokio::spawn(async { Ok(()) }), None);

        stream
            .terminal_error
            .set(ZerobusError::InvalidArgument("terminal".into()))
            .unwrap();
        stream.is_closed.store(true, Ordering::Release);
        stream.terminal_token.cancel();
        // A late retryable error lands on the watch after the cause was published.
        error_tx
            .send(Some(ZerobusError::StreamClosedError(
                GrpcStatus::unavailable("late retryable"),
            )))
            .unwrap();

        // Nothing is acked, so the wait reaches the closed branch.
        let error = stream.wait_for_offset(1).await.unwrap_err();
        assert!(!error.is_retryable());
        assert!(
            matches!(&error, ZerobusError::InvalidArgument(_)),
            "expected the stored terminal cause, got {error:?}"
        );
    }

    // An ack that lands just before a terminal failure must not be reported as a failed
    // wait: the record is durable, and a caller that resends on the error would duplicate it.
    #[tokio::test(start_paused = true)]
    async fn wait_for_offset_returns_ok_when_ack_lands_before_failure() {
        let (stream, error_tx) = test_stream(tokio::spawn(async { Ok(()) }), None);
        let offset = stream
            .ingest_record_offset(b"record".to_vec())
            .await
            .unwrap();

        // The wait observes closure with a stale watermark, so it enters the closed branch
        // and parks on terminal_token before the ack's watermark is visible.
        stream.is_closed.store(true, Ordering::Relaxed);
        let wait = stream.wait_for_offset(offset);
        tokio::pin!(wait);
        assert!(tokio::time::timeout(Duration::from_millis(20), &mut wait)
            .await
            .is_err());

        // apply_ack publishes the watermark under oneshot_map, then fail_stream publishes the
        // cause and cancels the token. Once the token is cancelled the ack is visible, so the
        // wait must return Ok rather than the (here non-retryable) terminal cause.
        stream
            .logical_last_received_offset_id_tx
            .send(Some(offset))
            .unwrap();
        error_tx
            .send(Some(ZerobusError::InvalidArgument("terminal".into())))
            .unwrap();
        stream.terminal_token.cancel();

        wait.await.expect("an acked offset must not fail the wait");
    }

    #[tokio::test]
    async fn ingest_after_user_close_is_not_retryable() {
        let (mut stream, _) = test_stream(tokio::spawn(async { Ok(()) }), None);
        stream.close().await.unwrap();

        let single = stream
            .ingest_record_offset(b"record".to_vec())
            .await
            .unwrap_err();
        let batch = stream
            .ingest_records_offset(vec![b"record".to_vec()])
            .await
            .unwrap_err();
        let empty = stream
            .ingest_records_offset(Vec::<Vec<u8>>::new())
            .await
            .unwrap_err();
        for error in [single, batch, empty] {
            assert!(
                matches!(&error, ZerobusError::InvalidStateError(message) if message == "Stream is closed")
            );
            assert!(!error.is_retryable());
        }
    }

    #[tokio::test]
    async fn ingest_after_close_cancelled_during_flush_is_not_retryable() {
        let (mut stream, _) = test_stream(tokio::spawn(async { Ok(()) }), None);
        // Leave a free capacity slot. With `biased` reserve_capacity, a free slot
        // admits a late ingest, so if the user_closed-before-flush ordering
        // regressed, the ingest below would succeed and unwrap_err() would fail,
        // catching the regression. A full zone would instead reject the late
        // ingest on capacity regardless, hiding it.
        stream.landing_zone = Arc::new(LandingZone::new(2));
        stream
            .ingest_record_offset(b"first".to_vec())
            .await
            .unwrap();

        // close() stores user_closed before flushing; cancel inside the 1 s
        // flush, before is_closed is set.
        let closed = tokio::time::timeout(Duration::from_millis(100), stream.close()).await;
        assert!(
            closed.is_err(),
            "close must still be flushing when cancelled"
        );
        assert!(!stream.is_closed());

        let error = stream
            .ingest_record_offset(b"record".to_vec())
            .await
            .unwrap_err();
        assert!(!error.is_retryable());
        assert!(
            matches!(&error, ZerobusError::InvalidStateError(message) if message == "Stream is closed")
        );
    }

    #[tokio::test]
    async fn ingest_after_terminal_failure_preserves_status() {
        for (status, retryable) in [
            (GrpcStatus::unavailable("connection lost"), true),
            (GrpcStatus::permission_denied("access denied"), false),
        ] {
            let (mut stream, error_tx) = test_stream(tokio::spawn(async { Ok(()) }), None);
            let expected_code = status.code();
            let expected_message = status.message().to_string();
            stream
                .terminal_error
                .set(ZerobusError::StreamClosedError(status.clone()))
                .unwrap();
            stream.is_closed.store(true, Ordering::Release);
            error_tx
                .send(Some(ZerobusError::StreamClosedError(status)))
                .unwrap();
            stream.terminal_token.cancel();
            let single = stream
                .ingest_record_offset(b"record".to_vec())
                .await
                .unwrap_err();
            let batch = stream
                .ingest_records_offset(vec![b"record".to_vec()])
                .await
                .unwrap_err();
            error_tx
                .send(Some(ZerobusError::StreamClosedError(GrpcStatus::internal(
                    "late update",
                ))))
                .unwrap();
            let after_update = stream
                .ingest_record_offset(b"record".to_vec())
                .await
                .unwrap_err();
            for error in [single, batch, after_update] {
                assert_eq!(error.is_retryable(), retryable);
                assert!(
                    matches!(error, ZerobusError::StreamClosedError(status) if status.code() == expected_code && status.message() == expected_message)
                );
            }
            stream.close().await.unwrap();
            let error = stream
                .ingest_record_offset(b"record".to_vec())
                .await
                .unwrap_err();
            assert!(!error.is_retryable());
            assert!(
                matches!(error, ZerobusError::InvalidStateError(message) if message == "Stream is closed")
            );
        }
    }

    #[tokio::test]
    async fn ingest_without_terminal_cause_stays_retryable() {
        let (stream, error_tx) = test_stream(tokio::spawn(async { Ok(()) }), None);
        error_tx.send(Some(connection_lost())).unwrap();
        stream.is_closed.store(true, Ordering::Release);
        stream.terminal_token.cancel();
        let error = stream
            .ingest_record_offset(b"record".to_vec())
            .await
            .unwrap_err();
        assert!(error.is_retryable());
        assert!(
            matches!(error, ZerobusError::StreamClosedError(status) if status.code() == GrpcCode::Internal && status.message() == "Stream closed")
        );
    }

    #[tokio::test]
    async fn mux_clean_shutdown_does_not_promote_transient_error() {
        use crate::multiplexed_stream::lane::MuxLane;

        let (mut stream, error_tx) = test_stream(tokio::spawn(async { Ok(()) }), None);
        error_tx.send(Some(connection_lost())).unwrap();
        stream.signal_shutdown();
        assert!(stream.terminal_cause().await.is_none());
        assert!(stream.close_after_flush().await.is_none());
        let error = stream
            .ingest_record_offset(b"record".to_vec())
            .await
            .unwrap_err();
        assert!(
            matches!(error, ZerobusError::StreamClosedError(status) if status.code() == GrpcCode::Internal && status.message() == "Stream closed")
        );
    }

    #[tokio::test]
    async fn capacity_wait_preserves_terminal_cause() {
        let (stream, error_tx) = test_stream(tokio::spawn(async { Ok(()) }), None);
        stream
            .ingest_record_offset(b"first".to_vec())
            .await
            .unwrap();
        let ingest = stream.ingest_record_offset(b"blocked".to_vec());
        tokio::pin!(ingest);
        assert!(futures::poll!(&mut ingest).is_pending());
        let error = ZerobusError::StreamClosedError(GrpcStatus::permission_denied("denied"));
        stream.terminal_error.set(error.clone()).unwrap();
        stream.is_closed.store(true, Ordering::Release);
        error_tx.send(Some(error)).unwrap();
        stream.terminal_token.cancel();
        let error = ingest.await.unwrap_err();
        assert!(!error.is_retryable());
        assert!(
            matches!(error, ZerobusError::StreamClosedError(status) if status.message() == "denied")
        );
    }

    #[cfg(feature = "internal-arrow-c-data")]
    #[tokio::test(start_paused = true)]
    async fn flush_ordered_covers_ingest_admitted_before_its_turn() {
        let (stream, _error_tx) = test_stream(tokio::spawn(async { Ok(()) }), None);
        let held = stream.ffi_admission_ticket().wait().await;
        let flush = stream.flush_ordered(stream.ffi_admission_ticket_timed());
        tokio::pin!(flush);
        assert!(futures::poll!(&mut flush).is_pending());

        let offset = stream
            .ingest_record_offset(b"record".to_vec())
            .await
            .unwrap();
        assert_eq!(offset, 0);
        drop(held);
        assert!(
            futures::poll!(&mut flush).is_pending(),
            "flush must snapshot its target after taking its turn"
        );

        stream
            .logical_last_received_offset_id_tx
            .send(Some(offset))
            .unwrap();
        flush.await.unwrap();
    }

    // A user close sets `is_closed` with no stored cause, and the error channel can hold
    // a transient recovery error. An expired flush turn reports its own timeout.
    #[cfg(feature = "internal-arrow-c-data")]
    #[tokio::test(start_paused = true)]
    async fn flush_turn_timeout_ignores_transient_error_after_user_close() {
        let (stream, error_tx) = test_stream(tokio::spawn(async { Ok(()) }), None);
        stream.is_closed.store(true, Ordering::Release);
        error_tx
            .send(Some(ZerobusError::StreamClosedError(
                GrpcStatus::unavailable("Transient failure"),
            )))
            .unwrap();
        let held = stream.ffi_admission_ticket().wait().await;
        let flush = stream.flush_ordered(stream.ffi_admission_ticket_timed());
        tokio::pin!(flush);
        assert!(futures::poll!(&mut flush).is_pending());
        tokio::time::advance(Duration::from_millis(stream.options.flush_timeout_ms + 1)).await;
        let error = flush.await.unwrap_err();
        drop(held);
        assert!(error.is_retryable());
        assert!(
            matches!(&error, ZerobusError::StreamClosedError(status) if status.code() == GrpcCode::DeadlineExceeded && status.message() == "Flush timed out"),
            "expected the flush timeout, got: {error:?}"
        );
    }

    #[tokio::test]
    async fn capacity_wait_stops_when_user_close_starts() {
        let (stream, _) = test_stream(tokio::spawn(async { Ok(()) }), None);
        stream
            .ingest_record_offset(b"first".to_vec())
            .await
            .unwrap();
        let ingest = stream.ingest_record_offset(b"blocked".to_vec());
        tokio::pin!(ingest);
        assert!(futures::poll!(&mut ingest).is_pending());
        stream.user_closed.store(true, Ordering::Release);
        stream.user_close_token.cancel();
        let error = ingest.await.unwrap_err();
        assert!(!error.is_retryable());
        assert!(
            matches!(error, ZerobusError::InvalidStateError(message) if message == "Stream is closed")
        );
    }

    #[tokio::test]
    async fn enqueue_observes_terminal_cause_before_token_cancellation() {
        let (stream, _) = test_stream(tokio::spawn(async { Ok(()) }), None);
        let reservation = stream.reserve_capacity().await.unwrap();
        stream
            .terminal_error
            .set(ZerobusError::StreamClosedError(
                GrpcStatus::permission_denied("denied"),
            ))
            .unwrap();
        stream.is_closed.store(true, Ordering::Release);
        assert!(!stream.terminal_token.is_cancelled());
        let batch = crate::EncodedBatch::Proto(vec![b"record".to_vec()].into());
        let error = tokio::time::timeout(
            Duration::from_secs(1),
            stream.enqueue_reserved_admitted(batch, reservation, || Ok(())),
        )
        .await
        .expect("enqueue must not wait for terminal cancellation")
        .unwrap_err();
        assert!(!error.is_retryable());
        assert!(
            matches!(error, ZerobusError::StreamClosedError(status) if status.message() == "denied")
        );
    }

    #[tokio::test(start_paused = true)]
    async fn cancelled_mux_close_skips_flush_and_resumes_callbacks() {
        let (release_callback, callback_gate) = oneshot::channel();
        let callback = tokio::spawn(async { callback_gate.await.unwrap() });
        let (stream, _error_tx) = test_stream(tokio::spawn(async { Ok(()) }), Some(callback));
        stream
            .ingest_record_offset(b"unacked".to_vec())
            .await
            .unwrap();
        let lane_closed = Arc::clone(&stream.is_closed);
        let mut mux = MultiplexedStream::new(vec![stream]);

        // First flush times out after 1s, then close parks on callback draining.
        assert!(
            tokio::time::timeout(Duration::from_millis(1_100), mux.close())
                .await
                .is_err()
        );
        assert!(lane_closed.load(Ordering::Relaxed));
        for _ in 0..2 {
            assert!(tokio::time::timeout(Duration::from_millis(20), mux.close())
                .await
                .is_err());
        }
        release_callback.send(()).unwrap();
        let result = tokio::time::timeout(Duration::from_millis(20), mux.close())
            .await
            .expect("retry must not flush the stopped lane for another second");
        assert!(
            matches!(result, Err(ZerobusError::StreamClosedError(status)) if status.code() == GrpcCode::DeadlineExceeded)
        );
        let records: Vec<_> = mux.get_unacked_records().await.unwrap().collect();
        assert!(
            matches!(records.as_slice(), [crate::EncodedRecord::Proto(bytes)] if bytes == b"unacked")
        );
    }

    #[tokio::test(start_paused = true)]
    async fn cancelled_plain_close_reports_cached_flush_after_callback_drain() {
        let (release_callback, callback_gate) = oneshot::channel();
        let callback = tokio::spawn(async { callback_gate.await.unwrap() });
        let (mut stream, _error_tx) = test_stream(tokio::spawn(async { Ok(()) }), Some(callback));
        stream
            .ingest_record_offset(b"unacked".to_vec())
            .await
            .unwrap();

        // The flush times out, then close parks while draining callbacks.
        assert!(
            tokio::time::timeout(Duration::from_millis(1_100), stream.close())
                .await
                .is_err()
        );
        for _ in 0..2 {
            assert!(
                tokio::time::timeout(Duration::from_millis(20), stream.close())
                    .await
                    .is_err()
            );
        }
        release_callback.send(()).unwrap();
        let result = tokio::time::timeout(Duration::from_millis(20), stream.close())
            .await
            .expect("retry must not flush the stopped stream for another second");
        assert!(
            matches!(result, Err(ZerobusError::StreamClosedError(status)) if status.code() == GrpcCode::DeadlineExceeded)
        );
        let records: Vec<_> = stream.get_unacked_records().await.unwrap().collect();
        assert!(
            matches!(records.as_slice(), [crate::EncodedRecord::Proto(bytes)] if bytes == b"unacked")
        );
    }

    #[tokio::test(start_paused = true)]
    async fn cancelled_mux_close_retains_terminal_failure_after_all_acks() {
        let (release_callback, callback_gate) = oneshot::channel();
        let callback = tokio::spawn(async { callback_gate.await.unwrap() });
        let (mut stream, error_tx) = test_stream(tokio::spawn(async { Ok(()) }), Some(callback));
        let offset = stream
            .ingest_record_offset(b"acked".to_vec())
            .await
            .unwrap();
        stream
            .logical_last_received_offset_id_tx
            .send(Some(offset))
            .unwrap();
        stream.landing_zone.remove_all();
        let cancelled = stream.cancellation_token.clone();
        let terminal = stream.terminal_token.clone();
        let closed = Arc::clone(&stream.is_closed);
        let terminal_error = Arc::clone(&stream.terminal_error);
        // Publish the terminal failure during close, after its all-acked flush.
        stream.shutdown.get_mut().supervisor_task = tokio::spawn(async move {
            cancelled.cancelled().await;
            let error =
                ZerobusError::StreamClosedError(GrpcStatus::permission_denied("terminal close"));
            terminal_error.set(error.clone()).unwrap();
            closed.store(true, Ordering::Release);
            error_tx.send(Some(error.clone())).unwrap();
            terminal.cancel();
            Err(error)
        });
        let mut mux = MultiplexedStream::new(vec![stream]);
        assert!(tokio::time::timeout(Duration::from_millis(20), mux.close())
            .await
            .is_err());
        release_callback.send(()).unwrap();
        for _ in 0..2 {
            let result = tokio::time::timeout(Duration::from_millis(20), mux.close())
                .await
                .unwrap();
            assert!(
                matches!(result, Err(ZerobusError::StreamClosedError(status)) if status.code() == GrpcCode::PermissionDenied)
            );
        }
    }

    fn connection_lost() -> ZerobusError {
        ZerobusError::StreamClosedError(GrpcStatus::unavailable("connection lost"))
    }

    // Publishes a terminal failure in the order the supervisor's fail_stream does.
    fn publish_terminal_failure(
        stream: &ZerobusStream,
        error_tx: &watch::Sender<Option<ZerobusError>>,
    ) {
        let error = connection_lost();
        stream.terminal_error.set(error.clone()).unwrap();
        stream.is_closed.store(true, Ordering::Release);
        error_tx.send(Some(error)).unwrap();
        stream.terminal_token.cancel();
    }

    #[tokio::test(start_paused = true)]
    async fn overlapping_closes_share_the_flush_error_but_later_close_succeeds() {
        let (stream, _errors) = test_stream(tokio::spawn(async { Ok(()) }), None);
        stream
            .ingest_record_offset(b"unacked".to_vec())
            .await
            .unwrap();
        let first = ZerobusStream::close_shared(&stream);
        tokio::pin!(first);
        assert!(futures::poll!(&mut first).is_pending());
        let waiting = ZerobusStream::close_shared(&stream);
        tokio::pin!(waiting);
        assert!(futures::poll!(&mut waiting).is_pending());
        // An async FFI call may not be polled until after the flush fails.
        let delayed = ZerobusStream::close_shared(&stream);
        let error = first.await.unwrap_err().to_string();
        assert_eq!(waiting.await.unwrap_err().to_string(), error);
        assert_eq!(delayed.await.unwrap_err().to_string(), error);
        ZerobusStream::close_shared(&stream).await.unwrap();
    }

    #[tokio::test(start_paused = true)]
    async fn close_reports_terminal_failure_with_unacked_records_once() {
        let (release_supervisor, supervisor_gate) = oneshot::channel();
        // Models a supervisor still finishing after the failure, e.g. invalidating credentials.
        let supervisor = tokio::spawn(async move {
            supervisor_gate.await.unwrap();
            Err(connection_lost())
        });
        let (mut stream, error_tx) = test_stream(supervisor, None);
        stream
            .ingest_record_offset(b"unacked".to_vec())
            .await
            .unwrap();
        publish_terminal_failure(&stream, &error_tx);
        let flush_error = stream.flush().await.unwrap_err().to_string();

        // A close cancelled while the supervisor still runs must not count as reported.
        assert!(
            tokio::time::timeout(Duration::from_millis(20), stream.close())
                .await
                .is_err()
        );
        release_supervisor.send(()).unwrap();
        let result = stream.close().await;
        assert!(
            matches!(&result, Err(ZerobusError::StreamClosedError(status)) if status.code() == GrpcCode::Unavailable)
        );
        assert_eq!(result.unwrap_err().to_string(), flush_error);
        stream.close().await.unwrap();
        let records: Vec<_> = stream.get_unacked_records().await.unwrap().collect();
        assert!(
            matches!(records.as_slice(), [crate::EncodedRecord::Proto(bytes)] if bytes == b"unacked")
        );
    }

    #[tokio::test(start_paused = true)]
    async fn close_waits_for_the_failure_to_publish_its_error() {
        let (mut stream, error_tx) = test_stream(tokio::spawn(async { Ok(()) }), None);
        stream
            .ingest_record_offset(b"unacked".to_vec())
            .await
            .unwrap();
        let terminal = stream.terminal_token.clone();
        // fail_stream publishes the terminal cause before the flag and watch update.
        stream.terminal_error.set(connection_lost()).unwrap();
        stream.is_closed.store(true, Ordering::Release);
        let close = stream.close();
        tokio::pin!(close);
        assert!(tokio::time::timeout(Duration::from_millis(20), &mut close)
            .await
            .is_err());
        error_tx.send(Some(connection_lost())).unwrap();
        terminal.cancel();
        assert!(
            matches!(close.await, Err(ZerobusError::StreamClosedError(status)) if status.code() == GrpcCode::Unavailable)
        );
    }

    #[tokio::test(start_paused = true)]
    async fn close_after_terminal_failure_with_nothing_pending_succeeds() {
        let (mut stream, error_tx) = test_stream(tokio::spawn(async { Ok(()) }), None);
        publish_terminal_failure(&stream, &error_tx);
        stream.close().await.unwrap();

        let (mut stream, error_tx) = test_stream(tokio::spawn(async { Ok(()) }), None);
        let offset = stream
            .ingest_record_offset(b"acked".to_vec())
            .await
            .unwrap();
        stream
            .logical_last_received_offset_id_tx
            .send(Some(offset))
            .unwrap();
        stream.landing_zone.remove_all();
        publish_terminal_failure(&stream, &error_tx);
        for _ in 0..2 {
            stream.close().await.unwrap();
        }
    }

    #[tokio::test(start_paused = true)]
    async fn published_error_waits_for_the_failure_to_publish_its_error() {
        let (stream, error_tx) = test_stream(tokio::spawn(async { Ok(()) }), None);
        // An open stream has no published cause (returns without awaiting the token).
        assert!(stream.published_error().await.is_none());

        // fail_stream sets is_closed before it publishes the error and cancels the token, so
        // published_error() must wait for the token rather than read a stale/None value early.
        stream.is_closed.store(true, Ordering::Relaxed);
        let published = stream.published_error();
        tokio::pin!(published);
        assert!(
            tokio::time::timeout(Duration::from_millis(20), &mut published)
                .await
                .is_err()
        );

        error_tx
            .send(Some(ZerobusError::InvalidArgument("bad record".into())))
            .unwrap();
        stream.terminal_token.cancel();

        let cause = published
            .await
            .expect("the terminal cause once the token is cancelled");
        assert!(matches!(&cause, ZerobusError::InvalidArgument(msg) if msg == "bad record"));
        assert!(!cause.is_retryable());
    }

    #[tokio::test(start_paused = true)]
    async fn flush_waits_for_the_failure_to_publish_its_error() {
        let (stream, error_tx) = test_stream(tokio::spawn(async { Ok(()) }), None);
        stream
            .ingest_record_offset(b"unacked".to_vec())
            .await
            .unwrap();
        // fail_stream sets the closed flag before it publishes its error.
        stream.is_closed.store(true, Ordering::Relaxed);
        let flush = stream.flush();
        tokio::pin!(flush);
        assert!(tokio::time::timeout(Duration::from_millis(20), &mut flush)
            .await
            .is_err());
        error_tx
            .send(Some(ZerobusError::InvalidArgument("bad record".into())))
            .unwrap();
        stream.terminal_token.cancel();
        assert!(matches!(flush.await, Err(ZerobusError::InvalidArgument(_))));
    }

    #[tokio::test(start_paused = true)]
    async fn flush_returns_the_terminal_cause_not_a_stale_recovery_error() {
        let (stream, error_tx) = test_stream(tokio::spawn(async { Ok(()) }), None);
        stream
            .ingest_record_offset(b"unacked".to_vec())
            .await
            .unwrap();
        // A transient error from a recovery attempt is still in the watch when the stream
        // then fails terminally. flush() must wait for and return the terminal cause, not the
        // stale retryable one it would read without the wait.
        error_tx
            .send(Some(ZerobusError::StreamClosedError(
                GrpcStatus::unavailable("recovering"),
            )))
            .unwrap();
        stream.is_closed.store(true, Ordering::Relaxed);
        let flush = stream.flush();
        tokio::pin!(flush);
        assert!(tokio::time::timeout(Duration::from_millis(20), &mut flush)
            .await
            .is_err());
        error_tx
            .send(Some(ZerobusError::InvalidArgument("bad record".into())))
            .unwrap();
        stream.terminal_token.cancel();
        assert!(matches!(flush.await, Err(ZerobusError::InvalidArgument(_))));
    }

    #[tokio::test(start_paused = true)]
    async fn retried_close_after_cancelled_close_reports_unacked_records() {
        let (release_supervisor, supervisor_gate) = oneshot::channel();
        let (release_callback, callback_gate) = oneshot::channel();
        let callback = tokio::spawn(async { callback_gate.await.unwrap() });
        let supervisor = tokio::spawn(async move {
            supervisor_gate.await.unwrap();
            Ok(())
        });
        let (mut stream, _error_tx) = test_stream(supervisor, Some(callback));
        stream
            .ingest_record_offset(b"unacked".to_vec())
            .await
            .unwrap();
        // The 1s flush times out, then close parks on the supervisor and is cancelled.
        assert!(
            tokio::time::timeout(Duration::from_millis(1_100), stream.close())
                .await
                .is_err()
        );
        let result = {
            let retried = ZerobusStream::close_shared(&stream);
            tokio::pin!(retried);
            assert!(
                tokio::time::timeout(Duration::from_millis(20), &mut retried)
                    .await
                    .is_err()
            );
            release_supervisor.send(()).unwrap();
            // Callback draining comes after the supervisor, so the retry cannot return
            // before it has resumed the complete cached close.
            assert!(
                tokio::time::timeout(Duration::from_millis(20), &mut retried)
                    .await
                    .is_err()
            );
            release_callback.send(()).unwrap();
            tokio::time::timeout(Duration::from_millis(20), &mut retried)
                .await
                .expect("the retry must not wait for the flush timeout again")
        };
        assert!(
            matches!(result, Err(ZerobusError::StreamClosedError(status)) if status.code() == GrpcCode::DeadlineExceeded)
        );
        stream.close().await.unwrap();
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn ordinary_close_bounds_post_abort_wait_on_synchronous_code() {
        // Ensure an assertion failure also releases the blocking task, so the
        // test runtime can shut down even when the close deadline regresses.
        struct ReleaseOnDrop(std::sync::mpsc::Sender<()>);
        impl Drop for ReleaseOnDrop {
            fn drop(&mut self) {
                let _ = self.0.send(());
            }
        }
        let (release, blocked) = std::sync::mpsc::channel();
        let release_guard = ReleaseOnDrop(release);
        let (entered_tx, entered_rx) = oneshot::channel();
        let supervisor = tokio::spawn(async move {
            entered_tx.send(()).unwrap();
            blocked.recv().unwrap(); // Models a synchronous credentials callback.
            Ok(())
        });
        let (mut stream, _error_tx) = test_stream(supervisor, None);
        entered_rx.await.unwrap();
        tokio::time::timeout(Duration::from_secs(3), stream.close())
            .await
            .expect("close must remain bounded after abort")
            .unwrap();
        assert!(matches!(
            stream.shutdown.get_mut().supervisor_shutdown_result,
            Some(Err(ZerobusError::ConnectionTimeout(_)))
        ));
        assert!(!stream.shutdown.get_mut().supervisor_task.is_finished());
        drop(release_guard);
    }
}
