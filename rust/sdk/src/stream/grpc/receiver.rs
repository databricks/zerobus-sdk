//! Inbound gRPC receiver task.
//!
//! Transport-specific: reads server messages from the `InboundStream` (which
//! hides whether the RPC is `EphemeralStream` or `PersistentStream`), dispatches
//! durability acks to oneshot senders / callbacks, and signals the supervisor
//! via `server_error_tx` / pause deadlines.

use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::Arc;

use tokio::time::Duration;
use tokio_util::sync::CancellationToken;
use tracing::{error, info, instrument, span, warn, Level};

use super::sender::TeardownHooks;
use super::transport::{InboundMessage, InboundStream};
use super::types::{CallbackMessage, OneshotMap, RecordLandingZone};
use super::{ZerobusStream, STREAM_TEARDOWN_DRAIN_TIMEOUT_MS};
use crate::databricks::zerobus::{CloseStreamSignal, IngestRecordResponse};
use crate::grpc_status::GrpcStatus;
use crate::stream_stats::{ServerErrorSender, StreamStatsState};
use crate::{OffsetId, StreamConfigurationOptions, ZerobusError, ZerobusResult};

impl ZerobusStream {
    /// Spawns a task that continuously reads server messages and propagates the
    /// received durability acknowledgements to the corresponding pending acks
    /// promises.
    ///
    /// `initial_last_acked_offset` is the wire offset already acknowledged when
    /// this session starts: `-1` for a fresh stream (ephemeral, or a persistent
    /// create without a seed), or the open's watermark for a persistent resume
    /// or seeded create (`seed - 1`) so the ack-counting below aligns with the
    /// durable wire offsets the server reports.
    ///
    /// `half_close_token` stops the sender. The receiver cancels it to half-close the
    /// request stream before it reads the final acks.
    #[instrument(level = "debug", skip_all)]
    #[allow(clippy::too_many_arguments)]
    pub(super) fn spawn_receiver_task(
        mut inbound: InboundStream,
        last_received_offset_id_tx: tokio::sync::watch::Sender<Option<OffsetId>>,
        landing_zone: RecordLandingZone,
        oneshot_map: Arc<tokio::sync::Mutex<OneshotMap>>,
        is_paused: Arc<AtomicBool>,
        options: StreamConfigurationOptions,
        server_error_tx: ServerErrorSender,
        recv_drain_token: CancellationToken,
        half_close_token: CancellationToken,
        callback_tx: Option<tokio::sync::mpsc::UnboundedSender<CallbackMessage>>,
        initial_last_acked_offset: OffsetId,
        stream_stats: Arc<StreamStatsState>,
        request_half_closed: Arc<AtomicBool>,
        #[cfg_attr(not(feature = "test-hooks"), allow(unused_variables))] hooks: TeardownHooks,
        #[cfg(feature = "test-hooks")] receiver_teardown: Arc<tokio::sync::Notify>,
    ) -> tokio::task::JoinHandle<ZerobusResult<()>> {
        tokio::spawn(async move {
            let span = span!(Level::DEBUG, "inbound_stream_processor");
            let _guard = span.enter();
            let mut last_acked_offset = initial_last_acked_offset;
            let mut pause_deadline: Option<tokio::time::Instant> = None;
            // Set when we exit because the supervisor signalled close (`recv_drain_token`).
            // On that path we drain the response stream inline so the server sees END_STREAM
            // instead of RST_STREAM. On all other exits (recovery / errors) the runtime is
            // still up, so a detached drain is used to avoid blocking recovery.
            let mut close_initiated = false;
            // Set once the server has sent a close signal, whether or not recovery is enabled.
            let mut close_announced = false;
            // Set when the loop read the end of the response stream. A read after it can only
            // report the transport's reset, not a server status.
            let mut inbound_ended = false;

            'recv_loop: loop {
                if let Some(deadline) = pause_deadline {
                    let now = tokio::time::Instant::now();
                    let all_acked = landing_zone.is_observed_empty();

                    if now >= deadline {
                        info!("Graceful close timeout reached. Triggering recovery.");
                        break 'recv_loop;
                    } else if all_acked {
                        info!("All in-flight records acknowledged during graceful close. Triggering recovery.");
                        break 'recv_loop;
                    }
                }

                let message_result = if let Some(deadline) = pause_deadline {
                    tokio::select! {
                        biased;
                        _ = recv_drain_token.cancelled() => {
                            close_initiated = true;
                            break 'recv_loop;
                        }
                        _ = tokio::time::sleep_until(deadline) => {
                            continue;
                        }
                        res = tokio::time::timeout(
                            Duration::from_millis(options.server_lack_of_ack_timeout_ms),
                            inbound.message(),
                        ) => res,
                    }
                } else {
                    tokio::select! {
                        biased;
                        _ = recv_drain_token.cancelled() => {
                            close_initiated = true;
                            break 'recv_loop;
                        }
                        res = tokio::time::timeout(
                            Duration::from_millis(options.server_lack_of_ack_timeout_ms),
                            inbound.message(),
                        ) => res,
                    }
                };

                match message_result {
                    Ok(Ok(Some(InboundMessage::Ack(IngestRecordResponse {
                        durability_ack_up_to_offset,
                    })))) => {
                        let durability_ack_up_to_offset = match durability_ack_up_to_offset {
                            Some(offset) => offset,
                            None => {
                                error!("Missing ack offset in server response");
                                let error = ZerobusError::StreamClosedError(GrpcStatus::internal(
                                    "Missing ack offset in server response",
                                ));
                                let _ = server_error_tx.send(Some(error.clone()));
                                return Err(error);
                            }
                        };
                        if let Err(error) = apply_ack(
                            &landing_zone,
                            &oneshot_map,
                            &last_received_offset_id_tx,
                            &callback_tx,
                            &stream_stats,
                            &mut last_acked_offset,
                            durability_ack_up_to_offset,
                            #[cfg(feature = "test-hooks")]
                            None,
                        )
                        .await
                        {
                            let _ = server_error_tx.send(Some(error.clone()));
                            return Err(error);
                        }
                    }
                    Ok(Ok(Some(InboundMessage::Close(CloseStreamSignal { duration })))) => {
                        close_announced = true;
                        if options.recovery {
                            let server_duration_ms = duration
                                .as_ref()
                                .map(|d| d.seconds as u64 * 1000 + d.nanos as u64 / 1_000_000)
                                .unwrap_or(0);

                            let wait_duration_ms = match inbound
                                .close_wait_ms(options.stream_paused_max_wait_time_ms)
                            {
                                None => server_duration_ms,
                                Some(0) => {
                                    // Immediate recovery
                                    info!("Server will close the stream in {}ms. Triggering stream recovery.", server_duration_ms);
                                    break 'recv_loop;
                                }
                                Some(max_wait) => std::cmp::min(max_wait, server_duration_ms),
                            };

                            if wait_duration_ms == 0 {
                                info!(
                                    "Server will close the stream. Triggering immediate recovery."
                                );
                                break 'recv_loop;
                            }

                            is_paused.store(true, Ordering::Relaxed);
                            pause_deadline = Some(
                                tokio::time::Instant::now()
                                    + Duration::from_millis(wait_duration_ms),
                            );
                            info!(
                                "Server will close the stream in {}ms. Entering graceful close period (waiting up to {}ms for in-flight acks).",
                                server_duration_ms, wait_duration_ms
                            );
                        }
                    }
                    Ok(Ok(Some(InboundMessage::Other))) => {
                        error!("Unexpected response from server");
                        let error = ZerobusError::StreamClosedError(GrpcStatus::internal(
                            "Unexpected response from server",
                        ));
                        let _ = server_error_tx.send(Some(error.clone()));
                        return Err(error);
                    }
                    Ok(Ok(None)) => {
                        // The server answers the caller's half-close with EOF. That is expected only
                        // when the request was half-closed and every record was acknowledged.
                        inbound_ended = true;
                        if half_close_token.is_cancelled()
                            && request_half_closed.load(Ordering::Acquire)
                            && landing_zone.len() == 0
                        {
                            close_initiated = true;
                            break 'recv_loop;
                        }
                        let error = ZerobusError::StreamClosedError(GrpcStatus::ok(
                            "Stream closed by server without errors.",
                        ));
                        if close_announced {
                            // An announced end is a rotation: it recovers like the rotation
                            // deadline does. Without recovery it fails the stream, and the
                            // supervisor records that failure.
                            info!("Server closed the stream after its close signal.");
                            if options.recovery {
                                break 'recv_loop;
                            }
                            return Err(error);
                        }
                        info!("Server closed the stream without errors.");
                        let _ = server_error_tx.send(Some(error.clone()));
                        return Err(error);
                    }
                    Ok(Err(status)) => {
                        error!("Unexpected response from server {status:?}");
                        let error =
                            ZerobusError::StreamClosedError(GrpcStatus::from_tonic(&status));
                        let _ = server_error_tx.send(Some(error.clone()));
                        return Err(error);
                    }
                    Err(_timeout) => {
                        // No message received for server_lack_of_ack_timeout_ms.
                        if pause_deadline.is_none() && !landing_zone.is_observed_empty() {
                            error!(
                                "Server ack timeout: no response for {}ms",
                                options.server_lack_of_ack_timeout_ms
                            );
                            let error = ZerobusError::StreamClosedError(
                                GrpcStatus::deadline_exceeded("Server ack timeout"),
                            );
                            let _ = server_error_tx.send(Some(error.clone()));
                            return Err(error);
                        }
                    }
                }
            }

            #[cfg(feature = "test-hooks")]
            receiver_teardown.notify_one();

            let drain_window = Duration::from_millis(STREAM_TEARDOWN_DRAIN_TIMEOUT_MS);
            if inbound.reads_late_acks() && !landing_zone.is_observed_empty() {
                // Half-close so the server sends its final acks, then apply them before the
                // supervisor resends the rest. On close the sender has already stopped.
                half_close_token.cancel();
                #[cfg(feature = "test-hooks")]
                super::sender::TeardownPauses::park(&hooks.before_drain).await;
                let drain_end = drain_applying_acks(
                    &mut inbound,
                    drain_window,
                    &landing_zone,
                    &oneshot_map,
                    &last_received_offset_id_tx,
                    &callback_tx,
                    &stream_stats,
                    &mut last_acked_offset,
                    &mut close_announced,
                )
                .await;
                // Only the stats take what ended the drain: a closed stream's waiters report the
                // close, and a rotation resends what is left.
                match drain_end {
                    // An end of stream that leaves records unacknowledged is a failure, as it is
                    // in the receive loop. An announced rotation is expected.
                    DrainEnd::Eof if !close_announced && landing_zone.len() > 0 => {
                        server_error_tx.record(&ZerobusError::StreamClosedError(GrpcStatus::ok(
                            "Stream closed by server without errors.",
                        )));
                    }
                    DrainEnd::Status(status) if !inbound_ended => {
                        server_error_tx.record(&ZerobusError::StreamClosedError(
                            GrpcStatus::from_tonic(&status),
                        ));
                    }
                    DrainEnd::Eof | DrainEnd::Status(_) | DrainEnd::Stopped => {}
                }
            } else if close_initiated {
                // Drain remaining server messages so the server sees END_STREAM instead of
                // the client RST_STREAM-ing the response.
                if let Ok(Some(status)) = tokio::time::timeout(drain_window, inbound.drain()).await
                {
                    if !inbound_ended {
                        server_error_tx.record(&ZerobusError::StreamClosedError(
                            GrpcStatus::from_tonic(&status),
                        ));
                    }
                }
            } else {
                tokio::spawn(async move {
                    let _ = tokio::time::timeout(drain_window, inbound.drain()).await;
                });
            }
            Ok(())
        })
    }

    fn validate_ack_offset(
        last_acked_offset: OffsetId,
        ack_offset: OffsetId,
        pending_batches: usize,
    ) -> ZerobusResult<()> {
        let pending_batches = OffsetId::try_from(pending_batches).map_err(|_| {
            ZerobusError::StreamClosedError(GrpcStatus::invalid_argument(
                "Pending batch count exceeds the supported offset range",
            ))
        })?;
        let greatest_sent_offset =
            last_acked_offset
                .checked_add(pending_batches)
                .ok_or_else(|| {
                    ZerobusError::StreamClosedError(GrpcStatus::invalid_argument(
                        "Greatest sent offset exceeds the supported offset range",
                    ))
                })?;

        if ack_offset < last_acked_offset || ack_offset > greatest_sent_offset {
            return Err(ZerobusError::StreamClosedError(
                GrpcStatus::invalid_argument(format!(
                    "Invalid durability ACK offset {ack_offset}; expected {last_acked_offset}..={greatest_sent_offset}"
                )),
            ));
        }
        Ok(())
    }
}

/// How the final-ack read in [`drain_applying_acks`] ended.
enum DrainEnd {
    /// The server ended the response stream.
    Eof,
    /// The server ended the response stream with an error status.
    Status(tonic::Status),
    /// The window elapsed or an invalid ack stopped the read.
    Stopped,
}

/// Reads responses until the server ends the stream or `window` elapses, and applies the
/// acks it delivers, so those records are not sent again.
#[allow(clippy::too_many_arguments)]
async fn drain_applying_acks(
    inbound: &mut InboundStream,
    window: Duration,
    landing_zone: &RecordLandingZone,
    oneshot_map: &Arc<tokio::sync::Mutex<OneshotMap>>,
    last_received_offset_id_tx: &tokio::sync::watch::Sender<Option<OffsetId>>,
    callback_tx: &Option<tokio::sync::mpsc::UnboundedSender<CallbackMessage>>,
    stream_stats: &StreamStatsState,
    last_acked_offset: &mut OffsetId,
    close_announced: &mut bool,
) -> DrainEnd {
    let deadline = tokio::time::Instant::now() + window;
    loop {
        match tokio::time::timeout_at(deadline, inbound.message()).await {
            Ok(Ok(Some(InboundMessage::Ack(IngestRecordResponse {
                durability_ack_up_to_offset: Some(offset),
            })))) => {
                if let Err(error) = apply_ack(
                    landing_zone,
                    oneshot_map,
                    last_received_offset_id_tx,
                    callback_tx,
                    stream_stats,
                    last_acked_offset,
                    offset,
                    #[cfg(feature = "test-hooks")]
                    None,
                )
                .await
                {
                    // An invalid ack ends the read. The rest is sent again.
                    warn!("Stopped reading final acks after an invalid ack: {error}");
                    return DrainEnd::Stopped;
                }
            }
            Ok(Ok(Some(InboundMessage::Close(_)))) => *close_announced = true,
            // Nothing to apply.
            Ok(Ok(Some(_))) => {}
            Ok(Ok(None)) => return DrainEnd::Eof,
            Ok(Err(status)) => return DrainEnd::Status(status),
            Err(_elapsed) => return DrainEnd::Stopped,
        }
    }
}

/// Completes every record covered by the ack and advances `last_acked_offset`.
/// Validation runs first, so an invalid ack changes nothing.
#[allow(clippy::too_many_arguments)]
async fn apply_ack(
    landing_zone: &RecordLandingZone,
    oneshot_map: &Arc<tokio::sync::Mutex<OneshotMap>>,
    last_received_offset_id_tx: &tokio::sync::watch::Sender<Option<OffsetId>>,
    callback_tx: &Option<tokio::sync::mpsc::UnboundedSender<CallbackMessage>>,
    stream_stats: &StreamStatsState,
    last_acked_offset: &mut OffsetId,
    durability_ack_up_to_offset: OffsetId,
    #[cfg(feature = "test-hooks")] watermark_barrier: Option<&super::supervisor::PauseGate>,
) -> ZerobusResult<()> {
    // TODO: Bound ACKs by the highest successfully sent wire offset, not
    // landing-zone counts; batches use one offset and observation precedes
    // a successful send.
    ZerobusStream::validate_ack_offset(
        *last_acked_offset,
        durability_ack_up_to_offset,
        landing_zone.observed_count(),
    )?;
    let mut last_logical_acked_offset = -2;
    let mut map = oneshot_map.lock().await;
    for _offset_to_ack in (*last_acked_offset + 1)..=durability_ack_up_to_offset {
        if let Ok(record) = landing_zone.remove_observed() {
            let logical_offset = record.offset_id;
            stream_stats.record_acked_records(record.payload.get_record_count() as u64);
            stream_stats.record_acked_offset(logical_offset);
            last_logical_acked_offset = logical_offset;

            if let Some(sender) = map.remove(&logical_offset) {
                let _ = sender.send(Ok(logical_offset));
            }

            if let Some(ref tx) = callback_tx {
                let _ = tx.send(CallbackMessage::Ack(logical_offset));
            }
        }
    }
    // Publish the watermark while still holding `oneshot_map`. `fail_stream` takes the same
    // lock before it sets `is_closed` and cancels the token, so it can't observe a resolved
    // ack with a stale watermark. Otherwise a waiter could fail an already-acked offset, and
    // a caller that resends on that error would write the record twice.
    if last_logical_acked_offset != -2 {
        let _ignore_on_channel_break =
            last_received_offset_id_tx.send(Some(last_logical_acked_offset));
    }
    // Only an armed gate (a test) pauses here, after the watermark is published but while
    // oneshot_map is still held; the receiver passes `None`, so production adds no await.
    #[cfg(feature = "test-hooks")]
    {
        let barrier = match watermark_barrier {
            Some(gate) => gate.lock().await.take(),
            None => None,
        };
        if let Some(barrier) = barrier {
            barrier.reached.notify_one();
            barrier.proceed.notified().await;
        }
    }
    drop(map);
    *last_acked_offset = durability_ack_up_to_offset;
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::ZerobusStream;

    #[test]
    fn ack_offset_must_not_regress() {
        assert!(ZerobusStream::validate_ack_offset(4, 3, 2).is_err());
    }

    #[test]
    fn ack_offset_must_not_exceed_greatest_sent() {
        assert!(ZerobusStream::validate_ack_offset(4, 7, 2).is_err());
    }

    #[test]
    fn duplicate_and_cumulative_ack_offsets_are_valid() {
        assert!(ZerobusStream::validate_ack_offset(4, 4, 2).is_ok());
        assert!(ZerobusStream::validate_ack_offset(4, 6, 2).is_ok());
    }

    // apply_ack must publish the ack watermark before it releases oneshot_map. fail_stream
    // takes the same lock before it closes the stream, so this ordering is what stops a
    // waiter from failing an already-acked offset (which a resend would duplicate).
    #[cfg(feature = "test-hooks")]
    #[tokio::test]
    async fn apply_ack_publishes_watermark_before_releasing_oneshot_map() {
        use std::sync::Arc;

        use crate::landing_zone::LandingZone;
        use crate::stream::grpc::supervisor::{PauseBarrier, PauseGate};
        use crate::stream::grpc::types::IngestRequest;
        use crate::EncodedBatch;

        let landing_zone: super::RecordLandingZone = Arc::new(LandingZone::new(1));
        landing_zone
            .add(Box::new(IngestRequest {
                payload: EncodedBatch::Proto(vec![b"record".to_vec()].into()),
                offset_id: 7,
            }))
            .await;
        // The sender observes a record before the receiver removes it on ack.
        landing_zone.observe().await;

        let oneshot_map = Arc::new(tokio::sync::Mutex::new(super::OneshotMap::default()));
        let (watermark_tx, watermark_rx) = tokio::sync::watch::channel(None);

        let reached = Arc::new(tokio::sync::Notify::new());
        let proceed = Arc::new(tokio::sync::Notify::new());
        let gate: PauseGate = Arc::new(tokio::sync::Mutex::new(Some(PauseBarrier {
            reached: Arc::clone(&reached),
            proceed: Arc::clone(&proceed),
        })));

        let stats = Arc::new(crate::stream_stats::StreamStatsState::default());
        stats.record_admitted(1);

        let lz = Arc::clone(&landing_zone);
        let map = Arc::clone(&oneshot_map);
        let acking = tokio::spawn(async move {
            let mut last_acked_offset = -1;
            super::apply_ack(
                &lz,
                &map,
                &watermark_tx,
                &None,
                &stats,
                &mut last_acked_offset,
                0,
                Some(&gate),
            )
            .await
            .unwrap();
        });

        // apply_ack pauses after it sends the watermark, while it still holds oneshot_map.
        reached.notified().await;
        // The watermark is already published and the map is still locked. If the send moved
        // back below drop(map), the watch would still be None here.
        assert_eq!(*watermark_rx.borrow(), Some(7));
        assert!(oneshot_map.try_lock().is_err());

        proceed.notify_one();
        acking.await.unwrap();
    }
}
