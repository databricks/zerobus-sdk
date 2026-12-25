//! Supervisor task: stream lifecycle and recovery loop.
//!
//! The supervisor orchestrates a create-stream → spawn-sender/receiver →
//! watch-for-failure → recover loop. The high-level pattern is reusable
//! across transports, but the current implementation is wired to the gRPC
//! transport (it calls into `create_stream_connection`, spawns the gRPC
//! sender/receiver tasks, and gets its channels from a `GrpcChannelSource`).
//! Future work to share this with Arrow Flight should abstract the transport
//! seams.

use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use std::sync::{Arc, OnceLock};

use tokio::sync::RwLock;
use tokio::time::Duration;
use tokio_util::sync::CancellationToken;
use tokio_util::task::AbortOnDropHandle;
use tracing::{debug, error, info, instrument, warn};

use super::connection::OpenAttempt;
use super::sender::TeardownHooks;
use super::transport::GrpcConnectionMode;
use super::types::{CallbackMessage, OneshotMap, RecordLandingZone};
use super::{ZerobusStream, STREAM_TEARDOWN_DRAIN_TIMEOUT_MS};
use crate::backoff::{retry_delay, retry_with_delays};
use crate::errors::should_retry_initial_connection;
use crate::grpc_channel::GrpcChannelSource;
use crate::grpc_status::{GrpcCode, GrpcStatus};
use crate::stream_stats::{ServerErrorSender, StreamStatsState};
use crate::{
    EncodedBatch, HeadersProvider, OffsetId, StreamConfigurationOptions, TableProperties,
    ZerobusError, ZerobusResult,
};

/// What the supervisor reports back to the constructor once the stream is
/// first opened: the server-assigned identity and, for a persistent resume or
/// seeded create, the watermark the caller uses to reseed its offset generator.
pub(super) struct StreamInitInfo {
    pub(super) stream_id: String,
    pub(super) last_committed_offset: Option<OffsetId>,
}

/// Test-only. A test arms this to pause a code path at a chosen point: the paused
/// task notifies `reached`, then waits for `proceed`. Used to pin orderings, such as
/// `fail_stream` between storing `is_closed` and publishing the watch error, or
/// `apply_ack` between publishing the watermark and releasing `oneshot_map`.
#[cfg(feature = "test-hooks")]
pub(crate) struct PauseBarrier {
    pub(crate) reached: Arc<tokio::sync::Notify>,
    pub(crate) proceed: Arc<tokio::sync::Notify>,
}

/// Arms a [`PauseBarrier`]. `None` is a no-op.
#[cfg(feature = "test-hooks")]
pub(crate) type PauseGate = Arc<tokio::sync::Mutex<Option<PauseBarrier>>>;

impl ZerobusStream {
    /// Supervisor task is responsible for managing the stream lifecycle.
    /// It handles stream creation, recovery, and error handling.
    ///
    /// `kind` selects the transport (ephemeral vs persistent). For a persistent
    /// stream the supervisor opens with a create (or a resume, if the caller
    /// supplied a stream id) on the first iteration, then resumes by the minted
    /// id on every subsequent recovery — an ephemeral stream re-creates each
    /// time, as before.
    #[allow(clippy::too_many_arguments)]
    #[instrument(level = "debug", skip_all, fields(table_name = %table_properties.table_name))]
    pub(super) async fn supervisor_task(
        channel_source: Arc<GrpcChannelSource>,
        table_properties: TableProperties,
        headers_provider: Arc<dyn HeadersProvider>,
        options: StreamConfigurationOptions,
        // Mutated on the persistent recovery path to flip create → resume.
        mut kind: GrpcConnectionMode,
        landing_zone: RecordLandingZone,
        oneshot_map: Arc<tokio::sync::Mutex<OneshotMap>>,
        logical_last_received_offset_id_tx: tokio::sync::watch::Sender<Option<OffsetId>>,
        is_closed: Arc<AtomicBool>,
        sync_mutex: Arc<tokio::sync::Mutex<()>>,
        terminal_token: CancellationToken,
        terminal_error: Arc<OnceLock<ZerobusError>>,
        failed_records: Arc<RwLock<Vec<EncodedBatch>>>,
        stream_init_result_tx: tokio::sync::oneshot::Sender<ZerobusResult<StreamInitInfo>>,
        server_error_tx: ServerErrorSender,
        cancellation_token: CancellationToken,
        callback_tx: Option<tokio::sync::mpsc::UnboundedSender<CallbackMessage>>,
        stream_stats: Arc<StreamStatsState>,
        sender_hooks: TeardownHooks,
        #[cfg(feature = "test-hooks")] receiver_teardown: Arc<tokio::sync::Notify>,
    ) -> ZerobusResult<()> {
        let mut initial_stream_creation = true;
        // Whether the previous connection ended in a (retryable) failure rather
        // than a clean server-initiated close, and the server's RetryInfo delay
        // (or token endpoint Retry-After) for that failure, if any.
        let mut reconnect_after_failure = false;
        let mut reconnect_server_delay: Option<Duration> = None;
        let mut stream_init_result_tx = Some(stream_init_result_tx);
        // Whether the first open may retry at all. An explicit `create_retries` applies even
        // when `recovery` is off; reconnects never consult this.
        let first_open_retries_enabled = options.effective_create_retries() > 0;
        // One-shot budget: the first open may spend a single one of its retries to refresh a
        // stale credential after an auth rejection. Reconnect iterations never consume it,
        // so mid-stream auth behavior is unchanged. Auth errors stay globally non-retryable.
        // A provider that cannot refresh its credential opts out, so its rejection surfaces at once.
        let mut initial_auth_retry_available =
            first_open_retries_enabled && headers_provider.can_refresh();

        loop {
            debug!("Supervisor task loop");

            if cancellation_token.is_cancelled() {
                debug!("Supervisor task cancelled, exiting");
                return Ok(());
            }

            if !initial_stream_creation {
                info!(
                    pending_batches = landing_zone.len(),
                    pending_records = landing_zone.total_count(),
                    "Stream lost; starting recovery"
                );
            }

            let landing_zone_sender = Arc::clone(&landing_zone);
            let landing_zone_receiver = Arc::clone(&landing_zone);
            let landing_zone_recovery = Arc::clone(&landing_zone);

            // 1. Create a stream. After a failure, wait before the first reconnect so
            // that streams the server drops together don't all reconnect together. A
            // clean server-initiated close still reconnects immediately, as before.
            // The wait honors the server's RetryInfo delay (or token endpoint
            // Retry-After) when it sent one.
            if reconnect_after_failure {
                let delay = retry_delay(options.recovery_backoff_ms, reconnect_server_delay);
                info!(
                    backoff_ms = delay.as_millis() as u64,
                    "Waiting before reconnecting after stream failure"
                );
                tokio::select! {
                    _ = cancellation_token.cancelled() => {
                        debug!("Supervisor task cancelled during recovery backoff, exiting");
                        return Ok(());
                    }
                    _ = tokio::time::sleep(delay) => {}
                }
            }

            // Initial setup may refresh one stale credential (auth rejection consumes the
            // one-shot budget); reconnect keeps the plain `recovery && is_retryable()` rule
            // so mid-stream behavior is unchanged. Both connection paths invalidate on auth
            // rejection, so the retry re-mints via the headers provider. Initial setup bounds
            // that invalidation under the setup deadline so a stalled provider cannot bypass
            // the one-shot limit; reconnect keeps its existing timeout-wrapped path unchanged.
            // A persistent create has no client-supplied id yet, so if the server creates the
            // stream but its response is lost, retrying can create an orphaned stream. Resumes
            // are idempotent because they use the already-minted stream id.
            let is_initial = initial_stream_creation;
            // The first open uses `create_retries` (or `recovery_retries` when unset); a
            // reconnect always uses `recovery_retries`.
            let max_retries = if is_initial {
                options.effective_create_retries()
            } else {
                options.recovery_retries
            };
            let attempt = AtomicUsize::new(0);
            let create_attempt = || {
                let channel_source = Arc::clone(&channel_source);
                let table_properties = table_properties.clone();
                let headers_provider = Arc::clone(&headers_provider);
                let record_type = options.record_type;
                let attempt = &attempt;
                let kind = &kind;

                async move {
                    let attempt_no = attempt.fetch_add(1, Ordering::Relaxed) + 1;
                    // Asking the source on every attempt retries a failed first
                    // open, and lets recovery pick up rotated TLS certificates.
                    let result = match channel_source.client().await {
                        Err(e) => Err(e),
                        Ok(lease) => {
                            let channel = lease.client.clone();
                            let attempt = OpenAttempt::new(Duration::from_millis(
                                options.recovery_timeout_ms,
                            ));
                            let result = if is_initial {
                                Self::create_initial_stream_connection(
                                    channel,
                                    &table_properties,
                                    &headers_provider,
                                    record_type,
                                    kind,
                                    &attempt,
                                    options.recovery_timeout_ms,
                                )
                                .await
                            } else {
                                tokio::time::timeout(
                                    Duration::from_millis(options.recovery_timeout_ms),
                                    Self::create_stream_connection(
                                        channel,
                                        &table_properties,
                                        &headers_provider,
                                        record_type,
                                        kind,
                                        &attempt,
                                    ),
                                )
                                .await
                                .map_err(|_| {
                                    ZerobusError::CreateStreamError(GrpcStatus::deadline_exceeded(
                                        "Stream creation timed out",
                                    ))
                                })
                                .and_then(|res| res)
                            };
                            match &result {
                                Ok(_) => lease.mark_stream_opened(),
                                // Still set only if the deadline cut the attempt off while
                                // it waited on the server. A connection that stopped
                                // answering without closing never errors, so every later
                                // attempt on it would time out too.
                                Err(_) if attempt.ended_waiting_on_server() => {
                                    channel_source.discard(&lease).await;
                                }
                                Err(_) => {}
                            }
                            result
                        }
                    };
                    if let Err(ref e) = result {
                        warn!(
                            attempt = attempt_no,
                            // Saturating: `u32::MAX` is a natural "retry forever" value.
                            max_attempts = max_retries.saturating_add(1),
                            retryable = e.is_retryable(),
                            backoff_ms = options.recovery_backoff_ms,
                            "Stream creation attempt failed: {}",
                            e
                        );
                    }
                    result
                }
            };
            let should_retry = |e: &ZerobusError| {
                if is_initial {
                    should_retry_initial_connection(
                        e,
                        first_open_retries_enabled,
                        &mut initial_auth_retry_available,
                    )
                } else {
                    options.recovery && e.is_retryable()
                }
            };
            let creation = retry_with_delays(
                options.recovery_backoff_ms,
                max_retries,
                create_attempt,
                should_retry,
                None,
            )
            .await;

            let connection = match creation {
                Ok(connection) => connection,
                Err(e) => {
                    if initial_stream_creation {
                        if let Some(tx) = stream_init_result_tx.take() {
                            let _ = tx.send(Err(e.clone()));
                        }
                    } else {
                        error!(
                            attempts = attempt.load(Ordering::Relaxed),
                            max_attempts = options.recovery_retries.saturating_add(1),
                            table_name = %table_properties.table_name,
                            "Recovery failed; giving up stream re-creation: {}",
                            e
                        );
                        Self::fail_stream(
                            sync_mutex.as_ref(),
                            is_closed.as_ref(),
                            &terminal_token,
                            &terminal_error,
                            &server_error_tx,
                            landing_zone.clone(),
                            oneshot_map.clone(),
                            failed_records.clone(),
                            &e,
                            &callback_tx,
                            None,
                            #[cfg(feature = "test-hooks")]
                            None,
                        )
                        .await;
                    }
                    return Err(e);
                }
            };
            let StreamInitInfo {
                stream_id,
                last_committed_offset,
            } = connection.init_info;
            if initial_stream_creation {
                if let Some(stream_init_result_tx_inner) = stream_init_result_tx.take() {
                    let _ = stream_init_result_tx_inner.send(Ok(StreamInitInfo {
                        stream_id: stream_id.clone(),
                        last_committed_offset,
                    }));
                }
                initial_stream_creation = false;
                // A persistent stream recovers by resuming its now-known id, not
                // by creating a fresh stream on every reconnect, so the seed,
                // which only a create sends, is dropped.
                if let GrpcConnectionMode::Persistent {
                    resume_stream_id,
                    offset_id_seed,
                } = &mut kind
                {
                    *resume_stream_id = Some(stream_id.clone());
                    *offset_id_seed = None;
                }
                info!(stream_id = %stream_id, "Successfully created stream");
            } else {
                info!(stream_id = %stream_id, "Successfully recovered stream");
                stream_stats.record_reconnect();
                let _ = server_error_tx.send(None);
            }

            // A dropped persistent connection can lose ACKs for records the
            // server already committed. During automatic recovery only, resolve
            // the committed observed prefix locally before resetting the
            // remaining observed records for resend. A first-process resume has
            // an empty landing zone and only seeds the receiver watermark.
            // TODO: Validate the resumed watermark against retained ACK and sent-offset
            // bounds before reconciling; treat None as -1 and fail closed if out of range.
            let mut initial_last_acked_offset: OffsetId = -1;
            if let Some(watermark) = last_committed_offset {
                initial_last_acked_offset = watermark;
                if !is_initial {
                    Self::reconcile_committed_on_resume(
                        &landing_zone_recovery,
                        &oneshot_map,
                        &logical_last_received_offset_id_tx,
                        &callback_tx,
                        &stream_stats,
                        watermark,
                    )
                    .await;
                }
            }

            // Move only the still-unacknowledged observed records back for
            // resend. Capture counts after reconciliation so the log describes
            // what will actually be sent again.
            let resent_records = landing_zone_recovery.observed_count();
            let resent_batches = landing_zone_recovery.reset_observe();

            if resent_batches > 0 {
                info!(
                    stream_id = %stream_id,
                    resent_batches,
                    resent_records,
                    pending_batches = landing_zone_recovery.len(),
                    pending_records = landing_zone_recovery.total_count(),
                    "Recovered stream; re-sending unacknowledged records"
                );
            }

            // 3. Spawn receiver and sender task.
            let is_paused = Arc::new(AtomicBool::new(false));
            // Set by the sender just before it half-closes the request.
            let request_half_closed = Arc::new(AtomicBool::new(false));

            // Per-stream child token
            let per_stream_token = cancellation_token.child_token();
            // Separate token for recv_task's close path
            let recv_drain_token = CancellationToken::new();

            let mut recv_task = AbortOnDropHandle::new(Self::spawn_receiver_task(
                connection.inbound,
                logical_last_received_offset_id_tx.clone(),
                landing_zone_receiver,
                oneshot_map.clone(),
                Arc::clone(&is_paused),
                options.clone(),
                server_error_tx.clone(),
                recv_drain_token.clone(),
                per_stream_token.clone(),
                callback_tx.clone(),
                initial_last_acked_offset,
                Arc::clone(&stream_stats),
                Arc::clone(&request_half_closed),
                sender_hooks.clone(),
                #[cfg(feature = "test-hooks")]
                Arc::clone(&receiver_teardown),
            ));
            let mut send_task = AbortOnDropHandle::new(Self::spawn_sender_task(
                connection.sink,
                landing_zone_sender,
                Arc::clone(&is_paused),
                server_error_tx.clone(),
                per_stream_token.clone(),
                Arc::clone(&request_half_closed),
                sender_hooks.clone(),
            ));

            // 4. Wait for any of the two tasks to end.
            let result = tokio::select! {
                recv_result = &mut recv_task => {
                    per_stream_token.cancel();
                    let _ = tokio::time::timeout(
                        Duration::from_millis(STREAM_TEARDOWN_DRAIN_TIMEOUT_MS),
                        &mut send_task,
                    )
                    .await;
                    if !send_task.is_finished() {
                        send_task.abort();
                    }
                    match recv_result {
                        Ok(Err(e)) => Err(e),
                        Err(e) => Err(ZerobusError::UnexpectedStreamResponseError(
                            format!("Receiver task panicked: {}", e)
                        )),
                        Ok(Ok(())) => {
                            info!("Receiver task completed successfully");
                            Ok(())
                        }
                    }
                }
                send_result = &mut send_task => {
                    // Draining the recv_task prevents RST_STREAM(CANCEL) from being sent alongside END_STREAM.
                    // The receiver also cancels `per_stream_token` to half-close. Let it apply the
                    // final acks before it is aborted and `reset_observe` runs.
                    if matches!(send_result, Ok(Ok(()))) {
                        if cancellation_token.is_cancelled() {
                            recv_drain_token.cancel();
                        }
                        let _ = tokio::time::timeout(
                            Duration::from_millis(STREAM_TEARDOWN_DRAIN_TIMEOUT_MS),
                            &mut recv_task,
                        )
                        .await;
                    }
                    recv_task.abort();
                    match send_result {
                        Ok(Err(e)) => Err(e),
                        Err(e) => Err(ZerobusError::UnexpectedStreamResponseError(
                            format!("Sender task panicked: {}", e)
                        )),
                        Ok(Ok(())) => Ok(()) // This only happens when the sender task receives a cancellation signal.
                    }
                }
            };

            // 5. Handle errors.
            // A clean end of stream from the server (an OK status) is not a
            // failure: the next connection opens without waiting, as before.
            reconnect_after_failure = match &result {
                Ok(()) => false,
                Err(ZerobusError::StreamClosedError(status)) => status.code() != GrpcCode::Ok,
                Err(_) => true,
            };
            reconnect_server_delay = result.as_ref().err().and_then(|e| e.server_retry_delay());
            if let Err(error) = result {
                error!(stream_id = %stream_id, "Stream failure detected: {}", error);
                // The stats keep the original status-carrying error; callers get the mapped one.
                let recorded = error.clone();
                let error = match &error {
                    // Mapping this to pass certain e2e tests.
                    // TODO: Remove this once we fix tests.
                    ZerobusError::StreamClosedError(status)
                        if status.code() == GrpcCode::InvalidArgument =>
                    {
                        ZerobusError::InvalidArgument(status.message().to_string())
                    }
                    _ => error,
                };
                if !error.is_retryable() || !options.recovery {
                    Self::fail_stream(
                        sync_mutex.as_ref(),
                        is_closed.as_ref(),
                        &terminal_token,
                        &terminal_error,
                        &server_error_tx,
                        landing_zone.clone(),
                        oneshot_map.clone(),
                        failed_records.clone(),
                        &error,
                        &callback_tx,
                        Some(&recorded),
                        #[cfg(feature = "test-hooks")]
                        None,
                    )
                    .await;
                    // A mid-stream auth rejection means the cached token is no
                    // longer accepted; drop it so the next stream re-mints.
                    // The terminal barrier and record preservation must finish
                    // first because custom invalidation can block indefinitely.
                    if error.is_auth_rejection() {
                        headers_provider.invalidate().await;
                    }
                    return Err(error);
                }
                let _ = server_error_tx.send(Some(error));
            }
        }
    }

    /// Reconciles the retained landing-zone tail with the server's durable
    /// position when resuming a persistent stream: removes the prefix of records
    /// the server has already committed (SDK/wire offset <= `watermark`) and
    /// resolves their pending acks locally, so they are never re-sent.
    ///
    /// This realignment makes resume survive a lost-ACK race: the records were
    /// durably stored, but their acknowledgements were lost with the connection.
    ///
    /// The caller must have reset observation first, so every retained record
    /// sits in the landing-zone queue in ascending offset order — the committed
    /// ones therefore form a contiguous front prefix. Each removed offset is
    /// acked to its waiter, reported to the ack callback, and advances the
    /// last-received-offset watermark, matching what a real server ack would do.
    async fn reconcile_committed_on_resume(
        landing_zone: &RecordLandingZone,
        oneshot_map: &Arc<tokio::sync::Mutex<OneshotMap>>,
        logical_last_received_offset_id_tx: &tokio::sync::watch::Sender<Option<OffsetId>>,
        callback_tx: &Option<tokio::sync::mpsc::UnboundedSender<CallbackMessage>>,
        stream_stats: &StreamStatsState,
        watermark: OffsetId,
    ) {
        let committed = landing_zone.remove_observed_prefix(|item| item.offset_id <= watermark);
        if committed.is_empty() {
            return;
        }
        let reconciled_records: usize =
            committed.iter().map(|r| r.payload.get_record_count()).sum();
        // Count before waiters and callbacks see the acks, as `apply_ack` does.
        if let Some(last) = committed.last() {
            stream_stats.record_acked_records(reconciled_records as u64);
            stream_stats.record_acked_offset(last.offset_id);
        }
        let mut map = oneshot_map.lock().await;
        let mut highest = None;
        for item in &committed {
            if let Some(sender) = map.remove(&item.offset_id) {
                let _ = sender.send(Ok(item.offset_id));
            }
            if let Some(tx) = callback_tx {
                let _ = tx.send(CallbackMessage::Ack(item.offset_id));
            }
            highest = Some(item.offset_id);
        }
        drop(map);
        if let Some(highest) = highest {
            let _ = logical_last_received_offset_id_tx.send(Some(highest));
        }
        info!(
            watermark,
            reconciled_batches = committed.len(),
            reconciled_records,
            "Persistent resume: reconciled already-committed records at/below the watermark"
        );
    }

    /// Sets the cause before the closed flag. `check_open` reads only the cause once
    /// it sees `is_closed`, so the cause must come first.
    fn publish_terminal_cause(
        terminal_error: &OnceLock<ZerobusError>,
        is_closed: &AtomicBool,
        error: &ZerobusError,
    ) {
        let _ = terminal_error.set(error.clone());
        is_closed.store(true, Ordering::Release);
    }

    /// Atomically stops new ingests before draining every request admitted before failure.
    ///
    /// Every enqueue path re-checks `is_closed` while holding `sync_mutex`.
    /// Taking the same mutex here makes the terminal transition a barrier: an
    /// enqueue either finishes before `is_closed` is set and is included in the
    /// subsequent drain, or observes the closed state and returns an error.
    #[allow(clippy::too_many_arguments)]
    pub(super) async fn fail_stream(
        sync_mutex: &tokio::sync::Mutex<()>,
        is_closed: &AtomicBool,
        terminal_token: &CancellationToken,
        terminal_error: &OnceLock<ZerobusError>,
        server_error_tx: &ServerErrorSender,
        landing_zone: RecordLandingZone,
        oneshot_map: Arc<tokio::sync::Mutex<OneshotMap>>,
        failed_records: Arc<RwLock<Vec<EncodedBatch>>>,
        error: &ZerobusError,
        callback_tx: &Option<tokio::sync::mpsc::UnboundedSender<CallbackMessage>>,
        recorded: Option<&ZerobusError>,
        #[cfg(feature = "test-hooks")] fail_publish_barrier: Option<&PauseGate>,
    ) {
        // Acquire every async lock before publishing the terminal state. This
        // prevents `get_unacked_batches` from observing `is_closed` and
        // draining the landing zone before the supervisor owns the matching
        // failed-record and oneshot state. Cancellation before this point
        // leaves the landing zone untouched.
        let _ingest_guard = sync_mutex.lock().await;
        let mut failed = failed_records.write().await;
        let mut map = oneshot_map.lock().await;

        // Preserve the selected cause before closed ingests can observe it. A sender whose
        // abort lands mid-poll can still publish its own send error after this, so seal it.
        server_error_tx.record_terminal(recorded.unwrap_or(error));
        Self::publish_terminal_cause(terminal_error, is_closed, error);
        // Only an armed gate (a test) pauses here; the supervisor passes `None`,
        // so production adds no await.
        #[cfg(feature = "test-hooks")]
        {
            let barrier = match fail_publish_barrier {
                Some(gate) => gate.lock().await.take(),
                None => None,
            };
            if let Some(barrier) = barrier {
                barrier.reached.notify_one();
                barrier.proceed.notified().await;
            }
        }
        let _ = server_error_tx.send_unrecorded(Some(error.clone()));
        terminal_token.cancel();
        Self::drain_pending_records(landing_zone, &mut map, &mut failed, error, callback_tx);
    }

    /// Removes and preserves every pending record while failing its ack waiter.
    /// The caller owns all async locks, so this function has no cancellation
    /// point after `remove_all`.
    fn drain_pending_records(
        landing_zone: RecordLandingZone,
        map: &mut OneshotMap,
        failed: &mut Vec<EncodedBatch>,
        error: &ZerobusError,
        callback_tx: &Option<tokio::sync::mpsc::UnboundedSender<CallbackMessage>>,
    ) {
        failed.reserve(landing_zone.len());
        let records = landing_zone.remove_all();
        if !records.is_empty() {
            let unacked_records: usize = records.iter().map(|r| r.payload.get_record_count()).sum();
            error!(
                unacked_batches = records.len(),
                unacked_records,
                "Stream failed; {} batches ({} records) left unacknowledged and retained for retrieval via get_unacked_records/get_unacked_batches: {}",
                records.len(),
                unacked_records,
                error
            );
        }
        let error_message = error.to_string();
        for record in records {
            failed.push(record.payload);
            if let Some(sender) = map.remove(&record.offset_id) {
                let _ = sender.send(Err(error.clone()));
            }
            if let Some(tx) = callback_tx {
                let _ = tx.send(CallbackMessage::Error(
                    record.offset_id,
                    error_message.clone(),
                ));
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use std::future::Future;
    use std::sync::atomic::Ordering;
    use std::sync::Arc;
    use std::task::{Context, Poll, Wake, Waker};

    use super::super::types::IngestRequest;
    use super::*;
    use crate::landing_zone::LandingZone;

    struct NoopWake;

    impl Wake for NoopWake {
        fn wake(self: Arc<Self>) {}
    }

    #[tokio::test]
    async fn terminal_failure_records_selected_cause_and_publishes_mapped_error() {
        let sync_mutex = tokio::sync::Mutex::new(());
        let is_closed = AtomicBool::new(false);
        let terminal_token = CancellationToken::new();
        let terminal_error = OnceLock::new();
        let stats = Arc::new(StreamStatsState::default());
        let (tx, rx) = tokio::sync::watch::channel(None);
        let sender = ServerErrorSender::new(tx, Arc::clone(&stats));
        sender.record(&ZerobusError::StreamClosedError(GrpcStatus::unavailable(
            "losing teardown error",
        )));
        let original = ZerobusError::StreamClosedError(GrpcStatus::invalid_argument("bad record"));
        let mapped = ZerobusError::InvalidArgument("bad record".into());

        ZerobusStream::fail_stream(
            &sync_mutex,
            &is_closed,
            &terminal_token,
            &terminal_error,
            &sender,
            Arc::new(LandingZone::new(1)),
            Arc::new(tokio::sync::Mutex::new(OneshotMap::new())),
            Arc::new(RwLock::new(Vec::new())),
            &mapped,
            &None,
            Some(&original),
            #[cfg(feature = "test-hooks")]
            None,
        )
        .await;

        assert!(is_closed.load(Ordering::Acquire));
        assert!(
            matches!(terminal_error.get(), Some(ZerobusError::InvalidArgument(message)) if message == "bad record")
        );
        assert!(
            matches!(&*rx.borrow(), Some(ZerobusError::InvalidArgument(message)) if message == "bad record")
        );
        let last = stats.snapshot().last_error.unwrap();
        assert!(
            matches!(last.error, ZerobusError::StreamClosedError(status) if status.code() == GrpcCode::InvalidArgument && status.message() == "bad record")
        );

        // A sender that was still mid-poll when it was aborted publishes its send error late.
        let _ = sender.send(Some(ZerobusError::StreamClosedError(GrpcStatus::internal(
            "Failed to send batch",
        ))));
        let last = stats.snapshot().last_error.unwrap();
        assert!(
            matches!(&last.error, ZerobusError::StreamClosedError(status) if status.code() == GrpcCode::InvalidArgument),
            "a late sender error replaced the terminal cause: {:?}",
            last.error
        );
    }

    #[tokio::test]
    async fn terminal_failure_is_ordered_and_cancellation_safe() {
        let sync_mutex = tokio::sync::Mutex::new(());
        let is_closed = AtomicBool::new(false);
        let terminal_token = CancellationToken::new();
        let terminal_error = OnceLock::new();
        let (server_error_tx, _) = tokio::sync::watch::channel(None);
        let server_error_tx =
            ServerErrorSender::new(server_error_tx, Arc::new(StreamStatsState::default()));
        let landing_zone = Arc::new(LandingZone::new(1));
        let oneshot_map = Arc::new(tokio::sync::Mutex::new(OneshotMap::new()));
        let failed_records = Arc::new(RwLock::new(Vec::new()));
        let error = ZerobusError::InvalidStateError("terminal failure".to_string());
        let callback_tx = None;

        let reservation = landing_zone.reserve_capacity().await;
        let batch = EncodedBatch::Proto(vec![b"admitted".to_vec()].into());

        // Model an ingest that has entered its ordering section but has not
        // enqueued yet. Polling the failure future explicitly proves that it
        // parks on the same mutex, without sleeps or scheduler assumptions.
        let ingest_guard = sync_mutex.lock().await;
        let mut failure = Box::pin(ZerobusStream::fail_stream(
            &sync_mutex,
            &is_closed,
            &terminal_token,
            &terminal_error,
            &server_error_tx,
            Arc::clone(&landing_zone),
            Arc::clone(&oneshot_map),
            Arc::clone(&failed_records),
            &error,
            &callback_tx,
            None,
            #[cfg(feature = "test-hooks")]
            None,
        ));
        let waker = Waker::from(Arc::new(NoopWake));
        let mut context = Context::from_waker(&waker);
        assert!(matches!(failure.as_mut().poll(&mut context), Poll::Pending));
        assert!(!is_closed.load(Ordering::Relaxed));

        landing_zone.enqueue_reserved(
            Box::new(IngestRequest {
                payload: batch.clone(),
                offset_id: 0,
            }),
            reservation,
        );
        drop(ingest_guard);
        failure.await;

        assert!(is_closed.load(Ordering::Relaxed));
        assert!(terminal_token.is_cancelled());
        assert!(
            matches!(terminal_error.get(), Some(ZerobusError::InvalidStateError(message)) if message == "terminal failure")
        );
        assert_eq!(landing_zone.len(), 0);
        assert_eq!(failed_records.read().await.as_slice(), &[batch]);

        // Reuse the drained state to verify cancellation at the last async
        // lock acquisition leaves the next record untouched.
        failed_records.write().await.clear();
        is_closed.store(false, Ordering::Relaxed);
        let terminal_token = CancellationToken::new();
        let terminal_error = OnceLock::new();
        let (server_error_tx, _) = tokio::sync::watch::channel(None);
        let server_error_tx =
            ServerErrorSender::new(server_error_tx, Arc::new(StreamStatsState::default()));
        let batch = EncodedBatch::Proto(vec![b"recoverable".to_vec()].into());
        let reservation = landing_zone.reserve_capacity().await;
        landing_zone.enqueue_reserved(
            Box::new(IngestRequest {
                payload: batch.clone(),
                offset_id: 0,
            }),
            reservation,
        );

        // Park the drain before it can remove records. Dropping the future at
        // this cancellation point must leave the landing zone recoverable.
        let map_guard = oneshot_map.lock().await;
        let mut failure = Box::pin(ZerobusStream::fail_stream(
            &sync_mutex,
            &is_closed,
            &terminal_token,
            &terminal_error,
            &server_error_tx,
            Arc::clone(&landing_zone),
            Arc::clone(&oneshot_map),
            Arc::clone(&failed_records),
            &error,
            &callback_tx,
            None,
            #[cfg(feature = "test-hooks")]
            None,
        ));
        let waker = Waker::from(Arc::new(NoopWake));
        let mut context = Context::from_waker(&waker);
        assert!(matches!(failure.as_mut().poll(&mut context), Poll::Pending));
        assert_eq!(landing_zone.len(), 1);
        assert!(!is_closed.load(Ordering::Relaxed));
        assert!(!terminal_token.is_cancelled());
        assert!(terminal_error.get().is_none());

        drop(failure);
        drop(map_guard);
        assert!(failed_records.read().await.is_empty());
        let records = landing_zone.remove_all();
        assert_eq!(records.len(), 1);
        assert_eq!(records[0].payload, batch);
    }
}
