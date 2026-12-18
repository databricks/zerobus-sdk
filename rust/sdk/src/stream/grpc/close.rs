//! Stream teardown: closing the stream and shutting down its tasks.
//!
//! Transport-agnostic: `close` flushes via the ack path, flips the closed
//! flag, and cancels the supervisor and callback tasks. The IO tasks observe
//! the cancellation and unwind on their own.

use std::sync::atomic::Ordering;

use tokio::time::Duration;
use tracing::{debug, error, info, warn};

use super::{CloseTasks, ZerobusStream};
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
    /// already closed the stream, or an earlier `close()` was cancelled before it shut the
    /// supervisor down, shuts down only the supervisor and returns an error if records were
    /// left unacknowledged. Otherwise, calls `flush()`, then requests task shutdown even if
    /// flushing fails.
    /// Supervisor shutdown waits up to one second, then at most 100 ms after abort.
    /// Callback draining uses `callback_max_wait_time_ms` (`None` waits indefinitely).
    /// These waits are separate from the flush timeout.
    /// If cancelled during flush, the supervisor may remain active but ingests return
    /// `InvalidStateError`; call `close()` again to finish teardown.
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
        self.close_shared().await
    }

    /// `close()` through a shared reference, for bindings whose callers may overlap closes.
    /// Overlapping calls run one at a time; a call that waited for a running close returns
    /// that close's result.
    pub(crate) async fn close_shared(&self) -> ZerobusResult<()> {
        self.user_closed.store(true, Ordering::Release);
        self.user_close_token.cancel();
        let seen_closes = self.completed_closes.load(Ordering::Acquire);
        let mut tasks = self.close_tasks.lock().await;
        if self.completed_closes.load(Ordering::Acquire) != seen_closes {
            // A close finished while this call waited for the lock: report its result, so a
            // failed flush is not hidden from this caller.
            if let Some(result) = &tasks.close_result {
                return result.clone();
            }
        }
        // Finish any enqueue that passed check_open before taking the flush snapshot.
        drop(self.sync_mutex.lock().await);
        if self.is_closed.load(Ordering::Relaxed) {
            // An earlier close() already shut the supervisor down: report nothing again.
            if tasks.supervisor_shutdown_result.is_some() {
                return Ok(());
            }
            // A stream failure closed the stream, or an earlier close() was cancelled before
            // its supervisor shutdown finished. fail_stream publishes its error before
            // cancelling this token, so flush() reports it if records are left unacknowledged.
            self.terminal_token.cancelled().await;
            let result = self.flush().await;
            // Marks this close as done, so a repeated close() returns Ok(()).
            let _ = self.shutdown_supervisor(&mut tasks).await;
            return self.record_close_result(&mut tasks, result);
        }
        if let Some(stream_id) = self.stream_id.as_deref() {
            info!(stream_id = %stream_id, "Closing stream");
        } else {
            error!("Stream ID is None during closing");
        }
        let flush_result = self.flush().await;
        self.is_closed.store(true, Ordering::Release);
        self.terminal_token.cancel();
        let _ = self.shutdown_supervisor(&mut tasks).await;
        self.shutdown_callbacks(&mut tasks).await;
        self.record_close_result(&mut tasks, flush_result)
    }

    /// Caches a finished close's result for the closes waiting on `close_tasks`.
    fn record_close_result(
        &self,
        tasks: &mut CloseTasks,
        result: ZerobusResult<()>,
    ) -> ZerobusResult<()> {
        tasks.close_result = Some(result.clone());
        self.completed_closes.fetch_add(1, Ordering::Release);
        result
    }

    /// Waits up to one second for cooperative shutdown, then at most 100ms
    /// after abort. Synchronous user code may outlive that budget; the retained
    /// handle is aborted and the timeout outcome is cached for retries.
    pub(super) async fn shutdown_supervisor(&self, tasks: &mut CloseTasks) -> Option<ZerobusError> {
        if let Some(result) = &tasks.supervisor_shutdown_result {
            return result.as_ref().err().cloned();
        }
        self.cancellation_token.cancel();
        let joined = match tokio::time::timeout(
            Duration::from_secs(SHUTDOWN_TIMEOUT_SECS),
            &mut tasks.supervisor_task,
        )
        .await
        {
            Ok(result) => Some(result),
            Err(_) => {
                warn!("Supervisor task did not exit within timeout, aborting");
                tasks.supervisor_task.abort();
                tokio::time::timeout(
                    Duration::from_millis(ABORT_WAIT_TIMEOUT_MS),
                    &mut tasks.supervisor_task,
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
        tasks.supervisor_shutdown_result = Some(result.clone());
        result.err()
    }

    /// Retain the handle while awaiting callbacks so cancellation can be resumed.
    pub(super) async fn shutdown_callbacks(&self, tasks: &mut CloseTasks) {
        // The supervisor has shut down, so no more callbacks are produced. Queued ones run first.
        self.callback_cancellation_token.cancel();
        if let Some(task) = tasks.callback_handler_task.as_mut() {
            Self::shutdown_callback_task(task, self.options.callback_max_wait_time_ms).await;
            tasks.callback_handler_task.take();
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
            close_tasks: Mutex::new(CloseTasks {
                supervisor_task: supervisor,
                supervisor_shutdown_result: None,
                callback_handler_task: callback,
                close_result: None,
            }),
            completed_closes: Default::default(),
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
            cancellation_token: CancellationToken::new(),
            callback_cancellation_token: CancellationToken::new(),
            dynamic_message_descriptor: None,
        };
        (stream, error_tx)
    }

    #[tokio::test]
    async fn shared_close_serializes_repeats_and_rejects_concurrent_ingest() {
        let (release, supervisor_gate) = oneshot::channel();
        let supervisor = tokio::spawn(async move {
            supervisor_gate.await.unwrap();
            Ok(())
        });
        let (stream, _error_tx) = test_stream(supervisor, None);
        let stream = Arc::new(stream);
        let admission = stream.sync_mutex.lock().await;
        let first_stream = Arc::clone(&stream);
        let first_close = tokio::spawn(async move { first_stream.close_shared().await });
        stream.user_close_token.cancelled().await;
        assert!(!stream.is_closed(), "close must wait for admitted enqueues");

        // Hold shutdown open while a different thread calls ingest on the same stream.
        let ingest_stream = Arc::clone(&stream);
        let runtime = tokio::runtime::Handle::current();
        let (ingest_tx, ingest_rx) = oneshot::channel();
        let ingest = std::thread::spawn(move || {
            let result = runtime.block_on(ingest_stream.ingest_record_offset(b"late".to_vec()));
            let _ = ingest_tx.send(result);
        });
        let error = tokio::time::timeout(Duration::from_secs(1), ingest_rx)
            .await
            .expect("ingest must not wait for close")
            .unwrap()
            .unwrap_err();
        ingest.join().unwrap();
        assert!(
            matches!(&error, ZerobusError::InvalidStateError(message) if message == "Stream is closed")
        );
        assert!(!error.is_retryable());
        assert_eq!(stream.logical_offset_id_generator.last(), None);

        // Model an enqueue that passed check_open before close started and still
        // holds the lifecycle lock: close must include it in its flush.
        let reservation = stream.landing_zone.reserve_capacity().await;
        let offset = stream.logical_offset_id_generator.next();
        stream.landing_zone.enqueue_reserved(
            Box::new(super::super::types::IngestRequest {
                payload: crate::EncodedBatch::Proto(vec![b"held".to_vec()].into()),
                offset_id: offset,
            }),
            reservation,
        );

        let second_close = stream.close_shared();
        tokio::pin!(second_close);
        assert!(futures::poll!(&mut second_close).is_pending());
        assert!(!first_close.is_finished());
        drop(admission);
        for _ in 0..8 {
            tokio::task::yield_now().await;
        }
        assert!(
            !stream.is_closed() && !first_close.is_finished(),
            "close must wait for the ack of the record enqueued before it"
        );
        // Ack the record, as the receiver does.
        stream.landing_zone.remove_all();
        stream
            .logical_last_received_offset_id_tx
            .send(Some(offset))
            .unwrap();
        release.send(()).unwrap();
        first_close.await.unwrap().unwrap();
        second_close.await.unwrap();
        stream.close_shared().await.unwrap();
        assert!(stream.is_closed());
        assert!(matches!(
            stream.close_tasks.lock().await.supervisor_shutdown_result,
            Some(Ok(()))
        ));
    }

    #[tokio::test(start_paused = true)]
    async fn unacked_read_during_close_waits_for_late_acks() {
        let (cancelled_tx, cancelled_rx) = oneshot::channel();
        let (release, supervisor_gate) = oneshot::channel();
        let (mut stream, _error_tx) = test_stream(tokio::spawn(async { Ok(()) }), None);
        stream
            .ingest_record_offset(b"late-acked".to_vec())
            .await
            .unwrap();
        let cancelled = stream.cancellation_token.clone();
        let landing_zone = Arc::clone(&stream.landing_zone);
        // Models the receiver applying a late ack during supervisor shutdown.
        stream.close_tasks.get_mut().supervisor_task = tokio::spawn(async move {
            cancelled.cancelled().await;
            cancelled_tx.send(()).unwrap();
            supervisor_gate.await.unwrap();
            landing_zone.remove_all();
            Ok(())
        });
        let stream = Arc::new(stream);
        let closing = Arc::clone(&stream);
        let close = tokio::spawn(async move { closing.close_shared().await });
        // The 1 s flush times out; close then sets is_closed and stops the supervisor.
        cancelled_rx.await.unwrap();
        assert!(stream.is_closed());

        let unacked = stream.get_unacked_batches();
        tokio::pin!(unacked);
        assert!(
            futures::poll!(&mut unacked).is_pending(),
            "an unacked read must wait for the running close"
        );
        release.send(()).unwrap();
        assert!(close.await.unwrap().is_err());
        assert!(
            unacked.await.unwrap().is_empty(),
            "a record acked during close must not be returned for replay"
        );
    }

    #[tokio::test(start_paused = true)]
    async fn close_waiting_behind_a_failed_close_reports_its_error() {
        let (cancelled_tx, cancelled_rx) = oneshot::channel();
        let (release, supervisor_gate) = oneshot::channel();
        let (mut stream, _error_tx) = test_stream(tokio::spawn(async { Ok(()) }), None);
        stream
            .ingest_record_offset(b"unacked".to_vec())
            .await
            .unwrap();
        let cancelled = stream.cancellation_token.clone();
        stream.close_tasks.get_mut().supervisor_task = tokio::spawn(async move {
            cancelled.cancelled().await;
            cancelled_tx.send(()).unwrap();
            supervisor_gate.await.unwrap();
            Ok(())
        });
        let stream = Arc::new(stream);
        let closing = Arc::clone(&stream);
        let first_close = tokio::spawn(async move { closing.close_shared().await });
        // The 1 s flush times out; the first close now holds the lock in shutdown.
        cancelled_rx.await.unwrap();
        let second_close = stream.close_shared();
        tokio::pin!(second_close);
        assert!(futures::poll!(&mut second_close).is_pending());
        release.send(()).unwrap();

        let first_error = first_close.await.unwrap().unwrap_err();
        let second_error = second_close
            .await
            .expect_err("a close that waited must not hide the failed flush");
        assert_eq!(second_error.to_string(), first_error.to_string());
        // A close that starts after the failed close returned keeps the documented result.
        stream.close_shared().await.unwrap();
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
        stream.close_tasks.get_mut().supervisor_task = tokio::spawn(async move {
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
        let supervisor = tokio::spawn(async move {
            supervisor_gate.await.unwrap();
            Ok(())
        });
        let (mut stream, _error_tx) = test_stream(supervisor, None);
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
        release_supervisor.send(()).unwrap();
        let retried = tokio::time::timeout(Duration::from_millis(20), stream.close())
            .await
            .expect("the retry must not wait for the flush timeout again");
        assert!(retried.is_err());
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
            stream.close_tasks.lock().await.supervisor_shutdown_result,
            Some(Err(ZerobusError::ConnectionTimeout(_)))
        ));
        assert!(!stream
            .close_tasks
            .lock()
            .await
            .supervisor_task
            .is_finished());
        drop(release_guard);
    }
}
