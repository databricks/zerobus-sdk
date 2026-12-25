mod utils;

use std::sync::Arc;
use std::time::{Duration, Instant};

use databricks_zerobus_ingest_sdk::{
    GrpcCode, NoTlsConfig, OffsetId, StreamStats, ZerobusError, ZerobusResult, ZerobusSdk,
    ZerobusStream,
};
use tracing::info;
use zerobus_test_support::flight::scripted::{start_mock_flight_server, MockFlightResponse};
use zerobus_test_support::grpc::{start_mock_server, MockResponse, MockResponseGate};

use crate::utils::{
    create_test_arrow_schema, create_test_descriptor_proto, create_test_record_batch,
    run_with_paused_time_watchdog_timeout, setup_tracing, TestHeadersProvider,
};

const TABLE_NAME: &str = "test_catalog.test_schema.test_table";

async fn wait_until(mut condition: impl FnMut() -> bool) {
    let deadline = Instant::now() + Duration::from_secs(10);
    while !condition() {
        assert!(Instant::now() < deadline, "condition not reached in time");
        tokio::time::sleep(Duration::from_millis(10)).await;
    }
}

// Under `run_with_paused_time_watchdog_timeout` timers never fire on their own, so this polls by
// yielding instead of sleeping.
async fn yield_until(mut condition: impl FnMut() -> bool) {
    while !condition() {
        tokio::task::yield_now().await;
    }
}

fn ids_ten() -> Vec<i64> {
    (0..10).collect()
}

fn names_ten() -> Vec<Option<&'static str>> {
    vec![Some("x"); 10]
}

fn sdk_for(server_url: &str) -> Result<ZerobusSdk, Box<dyn std::error::Error>> {
    Ok(ZerobusSdk::builder()
        .endpoint(server_url.to_string())
        .unity_catalog_url("https://mock-uc.com")
        .tls_config(Arc::new(NoTlsConfig))
        .build()?)
}

mod grpc_stream_stats {
    use super::*;

    #[tokio::test]
    async fn in_flight_rises_on_ingest_and_falls_on_flush() -> Result<(), Box<dyn std::error::Error>>
    {
        setup_tracing();
        info!("Starting grpc in_flight_rises_on_ingest_and_falls_on_flush");

        let (mock_server, server_url) = start_mock_server().await?;
        mock_server
            .inject_responses(
                TABLE_NAME,
                vec![
                    MockResponse::CreateStream {
                        stream_id: "stats_stream".to_string(),
                        delay_ms: 0,
                    },
                    MockResponse::RecordAck {
                        ack_up_to_offset: 2,
                        delay_ms: 500,
                    },
                ],
            )
            .await;

        let stream = sdk_for(&server_url)?
            .stream_builder()
            .table(TABLE_NAME)
            .headers_provider(Arc::new(TestHeadersProvider::default()))
            .compiled_proto(create_test_descriptor_proto().unwrap_or_default())
            .max_inflight_requests(100)
            .build()
            .await?;

        assert_eq!(stream.stats().records_in_flight, 0);
        for i in 0..3 {
            stream
                .ingest_record_offset(format!("record-{i}").into_bytes())
                .await?;
        }
        let pending = stream.stats();
        assert_eq!(pending.records_in_flight, 3);
        assert_eq!(pending.last_acked_offset, None);

        stream.flush().await?;
        let acked = stream.stats();
        assert_eq!(acked.records_in_flight, 0);
        assert_eq!(acked.last_acked_offset, Some(2));
        assert_eq!(acked.reconnects, 0);
        assert!(acked.last_error.is_none());
        Ok(())
    }

    #[tokio::test]
    async fn batch_counts_each_record() -> Result<(), Box<dyn std::error::Error>> {
        setup_tracing();
        info!("Starting grpc batch_counts_each_record");

        let (mock_server, server_url) = start_mock_server().await?;
        mock_server
            .inject_responses(
                TABLE_NAME,
                vec![
                    MockResponse::CreateStream {
                        stream_id: "stats_batch_stream".to_string(),
                        delay_ms: 0,
                    },
                    MockResponse::RecordAck {
                        ack_up_to_offset: 0,
                        delay_ms: 500,
                    },
                ],
            )
            .await;

        let stream = sdk_for(&server_url)?
            .stream_builder()
            .table(TABLE_NAME)
            .headers_provider(Arc::new(TestHeadersProvider::default()))
            .compiled_proto(create_test_descriptor_proto().unwrap_or_default())
            .max_inflight_requests(100)
            .build()
            .await?;

        let records: Vec<Vec<u8>> = (0..4).map(|i| format!("row-{i}").into_bytes()).collect();
        let offset = stream.ingest_records_offset(records).await?;
        assert_eq!(offset, Some(0));
        assert_eq!(stream.stats().records_in_flight, 4);

        stream.flush().await?;
        assert_eq!(stream.stats().records_in_flight, 0);
        assert_eq!(stream.stats().last_acked_offset, Some(0));
        Ok(())
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    async fn immediate_acks_on_multi_thread_leave_no_phantom_in_flight(
    ) -> Result<(), Box<dyn std::error::Error>> {
        setup_tracing();
        const RECORDS: i64 = 2000;

        let (mock_server, server_url) = start_mock_server().await?;
        let mut responses = vec![MockResponse::CreateStream {
            stream_id: "stats_mt_stream".to_string(),
            delay_ms: 0,
        }];
        responses.extend((0..RECORDS).map(|i| MockResponse::RecordAck {
            ack_up_to_offset: i,
            delay_ms: 0,
        }));
        mock_server.inject_responses(TABLE_NAME, responses).await;

        let stream = sdk_for(&server_url)?
            .stream_builder()
            .table(TABLE_NAME)
            .headers_provider(Arc::new(TestHeadersProvider::default()))
            .compiled_proto(create_test_descriptor_proto().unwrap_or_default())
            .max_inflight_requests(1000)
            .build()
            .await?;

        let mut last = -1;
        for i in 0..RECORDS {
            last = stream
                .ingest_record_offset(format!("row-{i}").into_bytes())
                .await?;
        }
        stream.flush().await?;

        let stats = stream.stats();
        assert_eq!(stats.records_in_flight, 0);
        assert_eq!(stats.last_acked_offset, Some(last));
        Ok(())
    }

    #[tokio::test]
    async fn record_is_counted_before_it_reaches_the_sender(
    ) -> Result<(), Box<dyn std::error::Error>> {
        setup_tracing();
        let (mock_server, server_url) = start_mock_server().await?;
        mock_server
            .inject_responses(
                TABLE_NAME,
                vec![
                    MockResponse::CreateStream {
                        stream_id: "stats_admission".to_string(),
                        delay_ms: 0,
                    },
                    MockResponse::RecordAck {
                        ack_up_to_offset: 0,
                        delay_ms: 0,
                    },
                ],
            )
            .await;

        let stream = sdk_for(&server_url)?
            .stream_builder()
            .table(TABLE_NAME)
            .headers_provider(Arc::new(TestHeadersProvider::default()))
            .compiled_proto(create_test_descriptor_proto().unwrap_or_default())
            .max_inflight_requests(100)
            .build()
            .await?;

        let (reached, proceed) = stream.arm_pre_enqueue_barrier().await;
        let ingest = stream.ingest_record_offset(b"admitted".to_vec());
        let observe = async {
            reached.notified().await;
            let in_flight = stream.stats().records_in_flight;
            proceed.notify_one();
            in_flight
        };
        let (offset, in_flight) = tokio::join!(ingest, observe);
        assert_eq!(
            in_flight, 1,
            "the record must be counted before the sender can see it"
        );
        stream.wait_for_offset(offset?).await?;
        assert_eq!(stream.stats().records_in_flight, 0);
        Ok(())
    }

    #[tokio::test]
    async fn clean_close_does_not_record_last_error() -> Result<(), Box<dyn std::error::Error>> {
        setup_tracing();
        let (mock_server, server_url) = start_mock_server().await?;
        mock_server
            .inject_responses(
                TABLE_NAME,
                vec![
                    MockResponse::CreateStream {
                        stream_id: "stats_clean_close".to_string(),
                        delay_ms: 0,
                    },
                    MockResponse::RecordAck {
                        ack_up_to_offset: 0,
                        delay_ms: 0,
                    },
                ],
            )
            .await;

        let mut stream = sdk_for(&server_url)?
            .stream_builder()
            .table(TABLE_NAME)
            .headers_provider(Arc::new(TestHeadersProvider::default()))
            .compiled_proto(create_test_descriptor_proto().unwrap_or_default())
            .max_inflight_requests(100)
            .recovery(false)
            .build()
            .await?;

        let reader = stream.stats_reader();
        let offset = stream.ingest_record_offset(b"only".to_vec()).await?;
        stream.wait_for_offset(offset).await?;
        stream.close().await?;

        let stats = stream.stats();
        assert_eq!(stats.records_in_flight, 0);
        assert!(
            stats.last_error.is_none(),
            "clean close recorded {:?}",
            stats.last_error
        );
        // The reader outlives the closed stream and reports its last values.
        assert_eq!(reader.stats().last_acked_offset, Some(offset));
        assert!(reader.stats().last_error.is_none());
        Ok(())
    }

    // Acknowledges the first record, then the server ends the response stream, announced by a
    // close signal or not. Returns the stream, both offsets, and the second wait's result.
    async fn end_after_first_ack(
        announced: bool,
        recovery: bool,
    ) -> Result<(ZerobusStream, OffsetId, OffsetId, ZerobusResult<()>), Box<dyn std::error::Error>>
    {
        let (mock_server, server_url) = start_mock_server().await?;
        let end = if announced {
            MockResponse::CloseStreamSignalThenEnd {
                duration_seconds: 5,
                end_after_ms: 0,
            }
        } else {
            MockResponse::EndStream { delay_ms: 0 }
        };
        let mut responses = vec![
            MockResponse::CreateStream {
                stream_id: "stats_eos_first".to_string(),
                delay_ms: 0,
            },
            MockResponse::RecordAck {
                ack_up_to_offset: 0,
                delay_ms: 0,
            },
            end,
        ];
        if recovery {
            // Wire offsets restart on the new connection, so the replayed record is 0.
            responses.push(MockResponse::CreateStream {
                stream_id: "stats_eos_second".to_string(),
                delay_ms: 0,
            });
            responses.push(MockResponse::RecordAck {
                ack_up_to_offset: 0,
                delay_ms: 0,
            });
        }
        mock_server.inject_responses(TABLE_NAME, responses).await;

        let stream = sdk_for(&server_url)?
            .stream_builder()
            .table(TABLE_NAME)
            .headers_provider(Arc::new(TestHeadersProvider::default()))
            .compiled_proto(create_test_descriptor_proto().unwrap_or_default())
            .max_inflight_requests(100)
            .recovery(recovery)
            .recovery_timeout_ms(5000)
            .recovery_backoff_ms(100)
            .build()
            .await?;

        let first = stream.ingest_record_offset(b"first".to_vec()).await?;
        stream.wait_for_offset(first).await?;
        let second = stream.ingest_record_offset(b"second".to_vec()).await?;
        let second_result = stream.wait_for_offset(second).await;
        Ok((stream, first, second, second_result))
    }

    // A graceful rotation announced by a close signal, then the end of stream, with recovery on.
    #[tokio::test]
    async fn graceful_rotation_then_server_eof_is_not_recorded(
    ) -> Result<(), Box<dyn std::error::Error>> {
        setup_tracing();
        let (stream, _first, second, second_result) = end_after_first_ack(true, true).await?;
        second_result?;

        let stats = stream.stats();
        assert_eq!(stats.reconnects, 1);
        assert_eq!(stats.records_in_flight, 0);
        assert_eq!(stats.last_acked_offset, Some(second));
        assert!(
            stats.last_error.is_none(),
            "graceful rotation recorded {:?}",
            stats.last_error
        );
        Ok(())
    }

    // The same announced end with recovery off ends the stream, so it is recorded.
    #[tokio::test]
    async fn announced_server_close_without_recovery_is_recorded(
    ) -> Result<(), Box<dyn std::error::Error>> {
        setup_tracing();
        let (stream, _first, _second, second_result) = end_after_first_ack(true, false).await?;
        let err = second_result.expect_err("the terminal end of stream must fail the waiter");
        assert!(
            matches!(&err, ZerobusError::StreamClosedError(status) if status.code() == GrpcCode::Ok),
            "waiter got {err}"
        );
        let unacked = stream.get_unacked_records().await?.count();
        assert_eq!(unacked, 1);

        let stats = stream.stats();
        assert_eq!(stats.reconnects, 0);
        assert_eq!(stats.records_in_flight, 1);
        let last = stats
            .last_error
            .expect("the terminal close must be recorded");
        assert_eq!(last.grpc_code(), Some(GrpcCode::Ok));
        assert_eq!(last.retry_delay(), None);
        Ok(())
    }

    // The caller's flush times out with a record unacknowledged. The server's end of stream during
    // the close is not the answer to a clean close, so it is recorded. Virtual time moves only when
    // the test advances it, so the close's shutdown budget can't run out before the end is read.
    #[tokio::test(start_paused = true)]
    async fn flush_timeout_then_server_eof_is_recorded() -> Result<(), Box<dyn std::error::Error>> {
        const FLUSH_TIMEOUT_MS: u64 = 200;
        setup_tracing();
        let (mock_server, server_url) = start_mock_server().await?;
        mock_server
            .inject_responses(
                TABLE_NAME,
                vec![MockResponse::CreateStream {
                    stream_id: "stats_flush_timeout_eof".to_string(),
                    delay_ms: 0,
                }],
            )
            .await;

        run_with_paused_time_watchdog_timeout(
            async {
                let mut stream = sdk_for(&server_url)?
                    .stream_builder()
                    .table(TABLE_NAME)
                    .headers_provider(Arc::new(TestHeadersProvider::default()))
                    .compiled_proto(create_test_descriptor_proto().unwrap_or_default())
                    .max_inflight_requests(100)
                    .recovery(false)
                    .flush_timeout_ms(FLUSH_TIMEOUT_MS)
                    .build()
                    .await?;

                stream.ingest_record_offset(b"unacked".to_vec()).await?;
                let reader = stream.stats_reader();
                let (reached, proceed) = stream.arm_after_half_close_barrier().await;
                let release = async {
                    // `join!` polls `close()` first, which registers its flush deadline.
                    tokio::time::advance(Duration::from_millis(FLUSH_TIMEOUT_MS)).await;
                    reached.notified().await;
                    // Releasing the parked sender only once the end of stream is recorded lets
                    // the close finish without running out either teardown timer.
                    yield_until(|| reader.stats().last_error.is_some()).await;
                    proceed.notify_one();
                };
                let (close_result, ()) = tokio::join!(stream.close(), release);
                assert!(close_result.is_err(), "flush must time out");

                let stats = stream.stats();
                assert_eq!(stats.records_in_flight, 1);
                let error = stats
                    .last_error
                    .expect("end of stream with records outstanding must be recorded");
                assert!(error.message.contains("closed by server without errors"));
                Ok(())
            },
            Duration::from_secs(60),
        )
        .await
    }

    // How the server ends the response stream once the drain has started.
    enum DrainEndScript {
        Eof,
        CloseSignalThenEof,
        Status(tonic::Status),
    }

    // The flush times out with a record unacknowledged, and the server ends the stream only after
    // the receiver's drain has started, so the drain reads the end. Virtual time stands still
    // during the real I/O, so neither the teardown wait nor the drain window can run out first.
    async fn drain_after_flush_timeout(
        end: DrainEndScript,
    ) -> Result<(ZerobusStream, StreamStats), Box<dyn std::error::Error>> {
        const FLUSH_TIMEOUT_MS: u64 = 200;
        let (mock_server, server_url) = start_mock_server().await?;
        let end_gate = Arc::new(MockResponseGate::new());
        let (close_signal_seconds, end_status) = match end {
            DrainEndScript::Eof => (None, None),
            DrainEndScript::CloseSignalThenEof => (Some(5), None),
            DrainEndScript::Status(status) => (None, Some(status)),
        };
        mock_server
            .script_half_close(
                Some(Arc::clone(&end_gate)),
                close_signal_seconds,
                end_status,
            )
            .await;
        mock_server
            .inject_responses(
                TABLE_NAME,
                vec![MockResponse::CreateStream {
                    stream_id: "stats_drain".to_string(),
                    delay_ms: 0,
                }],
            )
            .await;

        run_with_paused_time_watchdog_timeout(
            async {
                let mut stream = sdk_for(&server_url)?
                    .stream_builder()
                    .table(TABLE_NAME)
                    .headers_provider(Arc::new(TestHeadersProvider::default()))
                    .compiled_proto(create_test_descriptor_proto().unwrap_or_default())
                    .max_inflight_requests(100)
                    .recovery(false)
                    .flush_timeout_ms(FLUSH_TIMEOUT_MS)
                    .build()
                    .await?;

                stream.ingest_record_offset(b"unacked".to_vec()).await?;
                let (reached, proceed) = stream.arm_before_drain_barrier().await;
                let release = async {
                    // `join!` polls `close()` first, which registers its flush deadline.
                    tokio::time::advance(Duration::from_millis(FLUSH_TIMEOUT_MS)).await;
                    reached.notified().await;
                    proceed.notify_one();
                    end_gate.release();
                };
                let (close_result, ()) = tokio::join!(stream.close(), release);
                assert!(close_result.is_err(), "flush must time out");
                let stats = stream.stats();
                Ok::<_, Box<dyn std::error::Error>>((stream, stats))
            },
            Duration::from_secs(60),
        )
        .await
    }

    #[tokio::test(start_paused = true)]
    async fn flush_timeout_then_server_eof_during_drain_is_recorded(
    ) -> Result<(), Box<dyn std::error::Error>> {
        setup_tracing();
        let (stream, stats) = drain_after_flush_timeout(DrainEndScript::Eof).await?;
        assert_eq!(stats.records_in_flight, 1);
        let error = stats
            .last_error
            .expect("end of stream read by the drain with records outstanding must be recorded");
        assert!(error.message.contains("closed by server without errors"));
        // Only the stats take the drain's end, so a flush on the closed stream reports the close.
        let flush_error = stream
            .flush()
            .await
            .expect_err("the record was never acknowledged");
        assert!(
            flush_error
                .to_string()
                .contains("Stream closed during flush"),
            "flush returned {flush_error}"
        );
        Ok(())
    }

    // The server first sends a close signal, which the drain must honor, so the end of stream that
    // follows is the announced rotation and is not recorded.
    #[tokio::test(start_paused = true)]
    async fn flush_timeout_then_close_signal_and_eof_during_drain_is_not_recorded(
    ) -> Result<(), Box<dyn std::error::Error>> {
        setup_tracing();
        let (_stream, stats) =
            drain_after_flush_timeout(DrainEndScript::CloseSignalThenEof).await?;
        assert_eq!(stats.records_in_flight, 1);
        assert!(
            stats.last_error.is_none(),
            "announced close during drain recorded {:?}",
            stats.last_error
        );
        Ok(())
    }

    // An error status that ends the stream during the drain is recorded, as the receive loop
    // records it.
    #[tokio::test(start_paused = true)]
    async fn flush_timeout_then_server_status_during_drain_is_recorded(
    ) -> Result<(), Box<dyn std::error::Error>> {
        setup_tracing();
        let (_stream, stats) = drain_after_flush_timeout(DrainEndScript::Status(
            tonic::Status::unavailable("server going away"),
        ))
        .await?;
        assert_eq!(stats.records_in_flight, 1);
        let error = stats
            .last_error
            .expect("a status read by the drain must be recorded");
        assert_eq!(error.grpc_code(), Some(GrpcCode::Unavailable));
        assert!(
            error.message.contains("server going away"),
            "{}",
            error.message
        );
        Ok(())
    }

    // The server ends the stream on its own after acknowledging everything, before the caller's
    // request is half-closed. The end is not the answer to the caller's close, so it is recorded.
    // Runs on paused time, like the test above.
    #[tokio::test(start_paused = true)]
    async fn caller_close_with_independent_server_eof_is_recorded(
    ) -> Result<(), Box<dyn std::error::Error>> {
        setup_tracing();
        let (mock_server, server_url) = start_mock_server().await?;
        let gate = Arc::new(MockResponseGate::new());
        mock_server
            .inject_responses(
                TABLE_NAME,
                vec![
                    MockResponse::CreateStream {
                        stream_id: "stats_independent_eof".to_string(),
                        delay_ms: 0,
                    },
                    MockResponse::GatedAckThenEnd {
                        ack_up_to_offset: 0,
                        gate: Arc::clone(&gate),
                    },
                ],
            )
            .await;

        run_with_paused_time_watchdog_timeout(
            async {
                let mut stream = sdk_for(&server_url)?
                    .stream_builder()
                    .table(TABLE_NAME)
                    .headers_provider(Arc::new(TestHeadersProvider::default()))
                    .compiled_proto(create_test_descriptor_proto().unwrap_or_default())
                    .max_inflight_requests(100)
                    .recovery(false)
                    .build()
                    .await?;

                let offset = stream.ingest_record_offset(b"only".to_vec()).await?;
                stream.wait_for_offset(offset).await?;

                let reader = stream.stats_reader();
                let (reached, proceed) = stream.arm_before_half_close_barrier().await;
                let release = async {
                    reached.notified().await;
                    gate.release();
                    // Releasing the parked sender only once the end of stream is recorded lets
                    // the close finish without running out either teardown timer.
                    yield_until(|| reader.stats().last_error.is_some()).await;
                    proceed.notify_one();
                };
                let (close_result, ()) = tokio::join!(stream.close(), release);
                close_result?;

                let stats = stream.stats();
                assert!(
                    stats.last_error.is_some(),
                    "independent server end of stream must be recorded"
                );
                Ok(())
            },
            Duration::from_secs(60),
        )
        .await
    }

    // Every record was acknowledged, and the server answers the caller's half-close with an error
    // status once the receiver has started its teardown drain. That status is recorded.
    #[tokio::test(start_paused = true)]
    async fn server_status_answering_a_clean_close_is_recorded(
    ) -> Result<(), Box<dyn std::error::Error>> {
        setup_tracing();
        let (mock_server, server_url) = start_mock_server().await?;
        let end_gate = Arc::new(MockResponseGate::new());
        mock_server
            .script_half_close(
                Some(Arc::clone(&end_gate)),
                None,
                Some(tonic::Status::unavailable("server going away")),
            )
            .await;
        mock_server
            .inject_responses(
                TABLE_NAME,
                vec![
                    MockResponse::CreateStream {
                        stream_id: "stats_clean_close_status".to_string(),
                        delay_ms: 0,
                    },
                    MockResponse::RecordAck {
                        ack_up_to_offset: 0,
                        delay_ms: 0,
                    },
                ],
            )
            .await;

        run_with_paused_time_watchdog_timeout(
            async {
                let mut stream = sdk_for(&server_url)?
                    .stream_builder()
                    .table(TABLE_NAME)
                    .headers_provider(Arc::new(TestHeadersProvider::default()))
                    .compiled_proto(create_test_descriptor_proto().unwrap_or_default())
                    .max_inflight_requests(100)
                    .recovery(false)
                    .build()
                    .await?;

                let offset = stream.ingest_record_offset(b"only".to_vec()).await?;
                stream.wait_for_offset(offset).await?;

                let teardown = stream.receiver_teardown_notify();
                let release = async {
                    teardown.notified().await;
                    end_gate.release();
                };
                let (close_result, ()) = tokio::join!(stream.close(), release);
                close_result?;

                let stats = stream.stats();
                assert_eq!(stats.records_in_flight, 0);
                let error = stats
                    .last_error
                    .expect("a status answering the close must be recorded");
                assert_eq!(error.grpc_code(), Some(GrpcCode::Unavailable));
                assert!(
                    error.message.contains("server going away"),
                    "{}",
                    error.message
                );
                Ok(())
            },
            Duration::from_secs(60),
        )
        .await
    }

    // The caller closes while the sender is parked after its half-close, so the server's
    // EOF reaches the receiver before the sender finishes. That EOF belongs to the caller's close.
    #[tokio::test]
    async fn caller_close_with_server_eof_is_not_recorded() -> Result<(), Box<dyn std::error::Error>>
    {
        setup_tracing();
        let (mock_server, server_url) = start_mock_server().await?;
        mock_server
            .inject_responses(
                TABLE_NAME,
                vec![
                    MockResponse::CreateStream {
                        stream_id: "stats_caller_close_eof".to_string(),
                        delay_ms: 0,
                    },
                    MockResponse::RecordAck {
                        ack_up_to_offset: 0,
                        delay_ms: 0,
                    },
                ],
            )
            .await;

        let mut stream = sdk_for(&server_url)?
            .stream_builder()
            .table(TABLE_NAME)
            .headers_provider(Arc::new(TestHeadersProvider::default()))
            .compiled_proto(create_test_descriptor_proto().unwrap_or_default())
            .max_inflight_requests(100)
            .recovery(false)
            .build()
            .await?;

        let offset = stream.ingest_record_offset(b"only".to_vec()).await?;
        stream.wait_for_offset(offset).await?;

        let (reached, _proceed) = stream.arm_after_half_close_barrier().await;
        stream.close().await?;
        tokio::time::timeout(Duration::from_secs(10), reached.notified())
            .await
            .expect("sender must reach its exit point");

        let stats = stream.stats();
        assert_eq!(stats.records_in_flight, 0);
        assert!(
            stats.last_error.is_none(),
            "caller close recorded {:?}",
            stats.last_error
        );
        Ok(())
    }

    #[tokio::test]
    async fn unrequested_server_close_with_recovery_is_recorded(
    ) -> Result<(), Box<dyn std::error::Error>> {
        setup_tracing();
        let (stream, _first, second, second_result) = end_after_first_ack(false, true).await?;
        second_result?;

        let stats = stream.stats();
        assert_eq!(
            stats.reconnects, 1,
            "the unrequested close must trigger a recovery"
        );
        assert_eq!(stats.records_in_flight, 0);
        assert_eq!(stats.last_acked_offset, Some(second));
        let error = stats
            .last_error
            .expect("unrequested server close must be recorded");
        assert!(error.message.contains("closed by server without errors"));
        Ok(())
    }

    #[tokio::test]
    async fn unrequested_server_close_without_recovery_is_recorded(
    ) -> Result<(), Box<dyn std::error::Error>> {
        setup_tracing();
        let (stream, first, _second, second_result) = end_after_first_ack(false, false).await?;
        assert!(second_result.is_err());

        let stats = stream.stats();
        assert_eq!(stats.reconnects, 0);
        assert_eq!(stats.last_acked_offset, Some(first));
        // The unacknowledged record is retained after the terminal close.
        assert_eq!(stats.records_in_flight, 1);
        let error = stats
            .last_error
            .expect("unrequested server close must be recorded");
        assert!(error.message.contains("closed by server without errors"));
        Ok(())
    }

    #[tokio::test]
    async fn forced_drop_counts_reconnect_and_records_last_error(
    ) -> Result<(), Box<dyn std::error::Error>> {
        setup_tracing();
        info!("Starting grpc forced_drop_counts_reconnect_and_records_last_error");

        let (mock_server, server_url) = start_mock_server().await?;
        mock_server
            .inject_responses(
                TABLE_NAME,
                vec![
                    MockResponse::CreateStream {
                        stream_id: "stats_drop_first".to_string(),
                        delay_ms: 0,
                    },
                    MockResponse::RecordAck {
                        ack_up_to_offset: 0,
                        delay_ms: 0,
                    },
                    MockResponse::Error {
                        status: tonic::Status::unavailable("connection dropped by test"),
                        delay_ms: 100,
                    },
                    MockResponse::CreateStream {
                        stream_id: "stats_drop_second".to_string(),
                        delay_ms: 0,
                    },
                    MockResponse::RecordAck {
                        ack_up_to_offset: 0,
                        delay_ms: 0,
                    },
                ],
            )
            .await;

        let stream = sdk_for(&server_url)?
            .stream_builder()
            .table(TABLE_NAME)
            .headers_provider(Arc::new(TestHeadersProvider::default()))
            .compiled_proto(create_test_descriptor_proto().unwrap_or_default())
            .max_inflight_requests(100)
            .recovery(true)
            .recovery_timeout_ms(5000)
            .recovery_backoff_ms(100)
            .build()
            .await?;

        stream.ingest_record_offset(b"first".to_vec()).await?;
        let second = stream.ingest_record_offset(b"second".to_vec()).await?;
        stream.wait_for_offset(second).await?;

        let stats = stream.stats();
        assert_eq!(stats.reconnects, 1);
        assert_eq!(stats.records_in_flight, 0);
        assert_eq!(stats.last_acked_offset, Some(second));
        let error = stats.last_error.expect("drop must record the last error");
        assert!(error.message.contains("connection dropped by test"));
        assert!(error.is_retryable);
        Ok(())
    }

    #[tokio::test]
    async fn terminal_failure_records_last_error_without_reconnect(
    ) -> Result<(), Box<dyn std::error::Error>> {
        setup_tracing();
        info!("Starting grpc terminal_failure_records_last_error_without_reconnect");

        let (mock_server, server_url) = start_mock_server().await?;
        mock_server
            .inject_responses(
                TABLE_NAME,
                vec![
                    MockResponse::CreateStream {
                        stream_id: "stats_terminal".to_string(),
                        delay_ms: 0,
                    },
                    MockResponse::Error {
                        status: tonic::Status::unavailable("terminal failure by test"),
                        delay_ms: 0,
                    },
                ],
            )
            .await;

        let stream = sdk_for(&server_url)?
            .stream_builder()
            .table(TABLE_NAME)
            .headers_provider(Arc::new(TestHeadersProvider::default()))
            .compiled_proto(create_test_descriptor_proto().unwrap_or_default())
            .max_inflight_requests(100)
            .recovery(false)
            .build()
            .await?;

        let offset = stream.ingest_record_offset(b"doomed".to_vec()).await?;
        assert!(stream.wait_for_offset(offset).await.is_err());

        let stats = stream.stats();
        assert_eq!(stats.reconnects, 0);
        assert_eq!(stats.last_acked_offset, None);
        // The failed record is retained, so it stays counted.
        assert_eq!(stats.records_in_flight, 1);
        let error = stats.last_error.expect("terminal failure must be recorded");
        assert!(error.message.contains("terminal failure by test"));
        assert!(matches!(error.error, ZerobusError::StreamClosedError(_)));

        assert!(stream
            .ingest_record_offset(b"rejected".to_vec())
            .await
            .is_err());
        assert_eq!(stream.stats().records_in_flight, 1);
        Ok(())
    }

    // A server InvalidArgument is returned to callers as `InvalidArgument(String)`, but the stats
    // keep the status it came with.
    #[tokio::test]
    async fn invalid_argument_keeps_status_in_last_error_and_maps_for_callers(
    ) -> Result<(), Box<dyn std::error::Error>> {
        use tonic_types::{ErrorDetails, StatusExt};
        setup_tracing();

        let (mock_server, server_url) = start_mock_server().await?;
        mock_server
            .inject_responses(
                TABLE_NAME,
                vec![
                    MockResponse::CreateStream {
                        stream_id: "stats_invalid_argument".to_string(),
                        delay_ms: 0,
                    },
                    MockResponse::Error {
                        status: tonic::Status::with_error_details(
                            tonic::Code::InvalidArgument,
                            "bad record",
                            ErrorDetails::with_retry_info(Some(Duration::from_secs(3))),
                        ),
                        delay_ms: 0,
                    },
                ],
            )
            .await;

        let stream = sdk_for(&server_url)?
            .stream_builder()
            .table(TABLE_NAME)
            .headers_provider(Arc::new(TestHeadersProvider::default()))
            .compiled_proto(create_test_descriptor_proto().unwrap_or_default())
            .recovery(false)
            .build()
            .await?;

        let offset = stream.ingest_record_offset(b"bad".to_vec()).await?;
        let waiter_error = stream.wait_for_offset(offset).await.expect_err("must fail");
        assert!(
            matches!(&waiter_error, ZerobusError::InvalidArgument(message) if message == "bad record"),
            "waiter got {waiter_error:?}"
        );
        let flush_error = stream.flush().await.expect_err("must fail");
        assert!(
            matches!(&flush_error, ZerobusError::InvalidArgument(message) if message == "bad record"),
            "flush got {flush_error:?}"
        );

        let ingest_error = stream
            .ingest_record_offset(b"rejected".to_vec())
            .await
            .expect_err("closed stream must reject ingestion");
        assert!(
            matches!(&ingest_error, ZerobusError::InvalidArgument(message) if message == "bad record"),
            "ingest got {ingest_error:?}"
        );
        let last = stream
            .stats()
            .last_error
            .expect("terminal failure must be recorded");
        assert!(matches!(last.error, ZerobusError::StreamClosedError(_)));
        assert_eq!(last.grpc_code(), Some(GrpcCode::InvalidArgument));
        assert_eq!(last.retry_delay(), Some(Duration::from_secs(3)));
        Ok(())
    }
}

mod arrow_stream_stats {
    use super::*;

    #[tokio::test]
    async fn in_flight_rises_on_ingest_and_falls_on_full_ack(
    ) -> Result<(), Box<dyn std::error::Error>> {
        setup_tracing();
        info!("Starting arrow in_flight_rises_on_ingest_and_falls_on_full_ack");

        let (mock_server, server_url) = start_mock_flight_server().await?;
        let schema = create_test_arrow_schema();
        mock_server
            .inject_responses(
                TABLE_NAME,
                vec![MockFlightResponse::BatchAck {
                    ack_up_to_offset: 0,
                    delay_ms: 500,
                    ack_up_to_records: 10,
                }],
            )
            .await;

        let stream = sdk_for(&server_url)?
            .stream_builder()
            .table(TABLE_NAME)
            .headers_provider(Arc::new(TestHeadersProvider::default()))
            .arrow(schema.clone())
            .recovery(false)
            .build_arrow()
            .await?;

        let batch = create_test_record_batch(schema.clone(), ids_ten(), names_ten());
        let offset = stream.ingest_batch(batch).await?;

        let pending = stream.stats();
        assert_eq!(pending.records_in_flight, 10);
        assert_eq!(pending.last_acked_offset, None);

        stream.wait_for_offset(offset).await?;
        let acked = stream.stats();
        assert_eq!(acked.records_in_flight, 0);
        assert_eq!(acked.last_acked_offset, Some(offset));
        Ok(())
    }

    // A graceful server rotation is routine: it counts as a reconnect and is not an error.
    #[tokio::test]
    async fn server_rotation_counts_reconnect_without_last_error(
    ) -> Result<(), Box<dyn std::error::Error>> {
        setup_tracing();
        let (mock_server, server_url) = start_mock_flight_server().await?;
        let schema = create_test_arrow_schema();
        mock_server
            .inject_responses(
                TABLE_NAME,
                vec![
                    MockFlightResponse::GracefulClose {
                        duration_ms: 100,
                        delay_ms: 0,
                        ack_up_to_offset: None,
                        ack_up_to_records: None,
                    },
                    // The rotated connection acknowledges the replayed batch.
                    MockFlightResponse::BatchAck {
                        ack_up_to_offset: 0,
                        delay_ms: 0,
                        ack_up_to_records: 1,
                    },
                ],
            )
            .await;

        let stream = sdk_for(&server_url)?
            .stream_builder()
            .table(TABLE_NAME)
            .headers_provider(Arc::new(TestHeadersProvider::default()))
            .arrow(schema.clone())
            .recovery(true)
            .recovery_timeout_ms(5000)
            .recovery_backoff_ms(100)
            .build_arrow()
            .await?;

        let batch = create_test_record_batch(schema.clone(), vec![1], vec![Some("a")]);
        let offset = stream.ingest_batch(batch).await?;
        stream.wait_for_offset(offset).await?;

        let stats = stream.stats();
        assert_eq!(stats.reconnects, 1);
        assert!(
            stats.last_error.is_none(),
            "rotation recorded {:?}",
            stats.last_error
        );
        assert_eq!(stats.records_in_flight, 0);
        Ok(())
    }

    // A rotation with recovery off ends the stream, so it is recorded, unlike a routine rotation.
    #[tokio::test]
    async fn server_rotation_without_recovery_is_recorded() -> Result<(), Box<dyn std::error::Error>>
    {
        setup_tracing();
        let (mock_server, server_url) = start_mock_flight_server().await?;
        let schema = create_test_arrow_schema();
        mock_server
            .inject_responses(
                TABLE_NAME,
                vec![MockFlightResponse::GracefulClose {
                    duration_ms: 100,
                    delay_ms: 0,
                    ack_up_to_offset: None,
                    ack_up_to_records: None,
                }],
            )
            .await;

        let stream = sdk_for(&server_url)?
            .stream_builder()
            .table(TABLE_NAME)
            .headers_provider(Arc::new(TestHeadersProvider::default()))
            .arrow(schema.clone())
            .recovery(false)
            .build_arrow()
            .await?;

        let batch = create_test_record_batch(schema.clone(), vec![1], vec![Some("a")]);
        let offset = stream.ingest_batch(batch).await?;
        let waiter_error = stream
            .wait_for_offset(offset)
            .await
            .expect_err("the rotation ends the stream without recovery");
        assert!(
            waiter_error
                .to_string()
                .contains("graceful stream rotation"),
            "waiter got {waiter_error}"
        );

        let stats = stream.stats();
        assert_eq!(stats.reconnects, 0);
        let last = stats
            .last_error
            .expect("the terminal rotation must be recorded");
        assert_eq!(last.grpc_code(), Some(GrpcCode::Unavailable));
        assert!(
            last.message.contains("graceful stream rotation"),
            "recorded {}",
            last.message
        );
        Ok(())
    }

    #[tokio::test]
    async fn terminal_rotation_is_recorded_before_ingest_returns(
    ) -> Result<(), Box<dyn std::error::Error>> {
        setup_tracing();
        tokio::time::timeout(Duration::from_secs(10), async {
            let (mock_server, server_url) = start_mock_flight_server().await?;
            let schema = create_test_arrow_schema();
            mock_server
                .inject_responses(
                    TABLE_NAME,
                    vec![MockFlightResponse::GracefulClose {
                        duration_ms: 100,
                        delay_ms: 0,
                        ack_up_to_offset: None,
                        ack_up_to_records: None,
                    }],
                )
                .await;

            let stream = sdk_for(&server_url)?
                .stream_builder()
                .table(TABLE_NAME)
                .headers_provider(Arc::new(TestHeadersProvider::default()))
                .arrow(schema.clone())
                .recovery(false)
                .build_arrow()
                .await?;
            let (reached, proceed) = stream.arm_close_finalize_barrier().await;
            stream
                .ingest_batch(create_test_record_batch(
                    schema.clone(),
                    vec![1],
                    vec![Some("a")],
                ))
                .await?;
            reached.notified().await;

            let ingest_error = stream
                .ingest_batch(create_test_record_batch(schema, vec![2], vec![Some("b")]))
                .await
                .expect_err("closed stream must reject ingestion");
            let last = stream.stats().last_error;
            proceed.notify_one();

            assert!(
                matches!(&ingest_error, ZerobusError::StreamClosedError(status)
                    if status.code() == GrpcCode::Unavailable
                        && status.message() == "Server requested graceful stream rotation"),
                "ingest got {ingest_error:?}"
            );
            let last = last.expect("terminal rotation must be recorded before ingest returns");
            assert_eq!(last.grpc_code(), Some(GrpcCode::Unavailable));
            assert_eq!(last.message, ingest_error.to_string());
            Ok::<(), Box<dyn std::error::Error>>(())
        })
        .await
        .expect("terminal rotation test timed out")
    }

    // The close signal carries a partial ack, so the rotation is waiting for the second row
    // when the close is requested. The interrupted rotation is routine and must not be recorded.
    #[tokio::test]
    async fn close_during_rotation_does_not_record_last_error(
    ) -> Result<(), Box<dyn std::error::Error>> {
        setup_tracing();
        let (mock_server, server_url) = start_mock_flight_server().await?;
        let schema = create_test_arrow_schema();
        mock_server
            .inject_responses(
                TABLE_NAME,
                vec![MockFlightResponse::GracefulClose {
                    duration_ms: 5000,
                    delay_ms: 0,
                    ack_up_to_offset: Some(0),
                    ack_up_to_records: Some(1),
                }],
            )
            .await;

        let mut stream = sdk_for(&server_url)?
            .stream_builder()
            .table(TABLE_NAME)
            .headers_provider(Arc::new(TestHeadersProvider::default()))
            .arrow(schema.clone())
            .recovery(true)
            .recovery_timeout_ms(5000)
            .recovery_backoff_ms(100)
            .build_arrow()
            .await?;

        let applied = stream.arm_ack_applied_notify().await;
        stream
            .ingest_batch(create_test_record_batch(
                schema.clone(),
                vec![1, 2],
                vec![Some("a"), Some("b")],
            ))
            .await?;
        tokio::time::timeout(Duration::from_secs(10), applied.notified())
            .await
            .expect("close signal ack must be applied");

        let result = stream.close().await;
        let error = result.expect_err("close must be interrupted by the rotation");
        assert!(
            error.to_string().contains("graceful stream rotation"),
            "close returned {error}"
        );
        let stats = stream.stats();
        assert_eq!(stats.records_in_flight, 1);
        assert!(
            stats.last_error.is_none(),
            "interrupted rotation recorded {:?}",
            stats.last_error
        );
        Ok(())
    }

    // A close whose flush runs out of time ends on the caller's own deadline, which is not a
    // stream error, so it is not recorded, as on gRPC.
    #[tokio::test]
    async fn close_flush_timeout_is_not_recorded() -> Result<(), Box<dyn std::error::Error>> {
        setup_tracing();
        let (mock_server, server_url) = start_mock_flight_server().await?;
        let schema = create_test_arrow_schema();
        // Never released, so the batch is never acknowledged.
        let ack_gate = Arc::new(MockResponseGate::new());
        mock_server
            .inject_responses(
                TABLE_NAME,
                vec![MockFlightResponse::GatedBatchAck {
                    ack_up_to_offset: 0,
                    ack_up_to_records: 10,
                    gate: Arc::clone(&ack_gate),
                }],
            )
            .await;

        let mut stream = sdk_for(&server_url)?
            .stream_builder()
            .table(TABLE_NAME)
            .headers_provider(Arc::new(TestHeadersProvider::default()))
            .arrow(schema.clone())
            .recovery(false)
            .flush_timeout_ms(200)
            .build_arrow()
            .await?;

        stream
            .ingest_batch(create_test_record_batch(
                schema.clone(),
                ids_ten(),
                names_ten(),
            ))
            .await?;
        let error = stream
            .close()
            .await
            .expect_err("close must run out of its flush deadline");
        assert!(
            matches!(&error, ZerobusError::StreamClosedError(status) if status.code() == GrpcCode::DeadlineExceeded),
            "close returned {error}"
        );
        let stats = stream.stats();
        assert_eq!(stats.records_in_flight, 10);
        assert!(
            stats.last_error.is_none(),
            "the close's own flush timeout was recorded: {:?}",
            stats.last_error
        );
        Ok(())
    }

    // The close's own flush timeout isn't recorded, but a status the server ends the stream with
    // after the half-close still is.
    #[tokio::test(start_paused = true)]
    async fn close_flush_timeout_then_server_status_is_recorded(
    ) -> Result<(), Box<dyn std::error::Error>> {
        const FLUSH_TIMEOUT_MS: u64 = 200;
        setup_tracing();
        let (mock_server, server_url) = start_mock_flight_server().await?;
        let schema = create_test_arrow_schema();
        mock_server
            .inject_responses(
                TABLE_NAME,
                vec![MockFlightResponse::ErrorAfterRequestEof {
                    status: tonic::Status::unavailable("server going away"),
                }],
            )
            .await;

        run_with_paused_time_watchdog_timeout(
            async {
                let mut stream = sdk_for(&server_url)?
                    .stream_builder()
                    .table(TABLE_NAME)
                    .headers_provider(Arc::new(TestHeadersProvider::default()))
                    .arrow(schema.clone())
                    .recovery(false)
                    .flush_timeout_ms(FLUSH_TIMEOUT_MS)
                    .build_arrow()
                    .await?;

                stream
                    .ingest_batch(create_test_record_batch(
                        schema.clone(),
                        ids_ten(),
                        names_ten(),
                    ))
                    .await?;
                let advance = async {
                    // `join!` polls `close()` first, which registers its flush deadline.
                    tokio::time::advance(Duration::from_millis(FLUSH_TIMEOUT_MS)).await;
                };
                let (close_result, ()) = tokio::join!(stream.close(), advance);
                let error = close_result.expect_err("close must run out of its flush deadline");
                assert!(
                    matches!(&error, ZerobusError::StreamClosedError(status) if status.code() == GrpcCode::DeadlineExceeded),
                    "close returned {error}"
                );

                let stats = stream.stats();
                assert_eq!(stats.records_in_flight, 10);
                let last = stats
                    .last_error
                    .expect("the server's status after the half-close must be recorded");
                assert_eq!(last.grpc_code(), Some(GrpcCode::Unavailable));
                assert!(
                    last.message.contains("server going away"),
                    "{}",
                    last.message
                );
                Ok(())
            },
            Duration::from_secs(60),
        )
        .await
    }

    // The close's flush runs out of time with a ten-row batch unacknowledged. After the
    // half-close the server acknowledges four rows and ends the stream without a close signal,
    // which leaves six rows unacknowledged, so that end is recorded, as on gRPC.
    #[tokio::test(start_paused = true)]
    async fn close_flush_timeout_then_unannounced_server_eof_is_recorded(
    ) -> Result<(), Box<dyn std::error::Error>> {
        const FLUSH_TIMEOUT_MS: u64 = 200;
        setup_tracing();
        let (mock_server, server_url) = start_mock_flight_server().await?;
        let schema = create_test_arrow_schema();
        mock_server
            .inject_responses(
                TABLE_NAME,
                vec![MockFlightResponse::BatchAckAfterRequestEof {
                    ack_up_to_offset: 0,
                    ack_up_to_records: 4,
                }],
            )
            .await;

        run_with_paused_time_watchdog_timeout(
            async {
                let mut stream = sdk_for(&server_url)?
                    .stream_builder()
                    .table(TABLE_NAME)
                    .headers_provider(Arc::new(TestHeadersProvider::default()))
                    .arrow(schema.clone())
                    .recovery(false)
                    .flush_timeout_ms(FLUSH_TIMEOUT_MS)
                    .build_arrow()
                    .await?;

                stream
                    .ingest_batch(create_test_record_batch(
                        schema.clone(),
                        ids_ten(),
                        names_ten(),
                    ))
                    .await?;
                let advance = async {
                    // `join!` polls `close()` first, which registers its flush deadline.
                    tokio::time::advance(Duration::from_millis(FLUSH_TIMEOUT_MS)).await;
                };
                let (close_result, ()) = tokio::join!(stream.close(), advance);
                let error = close_result.expect_err("close must run out of its flush deadline");
                assert!(
                    matches!(&error, ZerobusError::StreamClosedError(status) if status.code() == GrpcCode::DeadlineExceeded),
                    "close returned {error}"
                );

                let stats = stream.stats();
                assert_eq!(stats.records_in_flight, 6);
                let last = stats
                    .last_error
                    .expect("an end of stream that leaves rows unacknowledged must be recorded");
                assert!(
                    last.message.contains("Server closed the stream"),
                    "{}",
                    last.message
                );
                Ok(())
            },
            Duration::from_secs(60),
        )
        .await
    }

    #[tokio::test]
    async fn forced_drop_counts_reconnect_and_records_last_error(
    ) -> Result<(), Box<dyn std::error::Error>> {
        setup_tracing();
        info!("Starting arrow forced_drop_counts_reconnect_and_records_last_error");

        let (mock_server, server_url) = start_mock_flight_server().await?;
        let schema = create_test_arrow_schema();
        mock_server
            .inject_responses(
                TABLE_NAME,
                vec![
                    // First connection acks batch 0, then drops.
                    MockFlightResponse::BatchAck {
                        ack_up_to_offset: 0,
                        delay_ms: 0,
                        ack_up_to_records: 1,
                    },
                    MockFlightResponse::CloseStream { delay_ms: 0 },
                    // Reconnect replays only the unacknowledged batch. Wire offsets restart
                    // on a new connection, so the replayed batch is offset 0 here.
                    MockFlightResponse::BatchAck {
                        ack_up_to_offset: 0,
                        delay_ms: 0,
                        ack_up_to_records: 1,
                    },
                ],
            )
            .await;

        let stream = sdk_for(&server_url)?
            .stream_builder()
            .table(TABLE_NAME)
            .headers_provider(Arc::new(TestHeadersProvider::default()))
            .arrow(schema.clone())
            .recovery(true)
            .recovery_timeout_ms(5000)
            .recovery_backoff_ms(100)
            .build_arrow()
            .await?;

        let first = create_test_record_batch(schema.clone(), vec![1], vec![Some("a")]);
        stream.ingest_batch(first).await?;
        let second = create_test_record_batch(schema.clone(), vec![2], vec![Some("b")]);
        let second_offset = stream.ingest_batch(second).await?;
        stream.wait_for_offset(second_offset).await?;

        let stats = stream.stats();
        assert_eq!(stats.reconnects, 1);
        assert_eq!(stats.records_in_flight, 0);
        assert_eq!(stats.last_acked_offset, Some(second_offset));
        let error = stats.last_error.expect("drop must record the last error");
        assert!(error.is_retryable);
        Ok(())
    }

    #[tokio::test]
    async fn partial_ack_survives_replay() -> Result<(), Box<dyn std::error::Error>> {
        setup_tracing();
        let (mock_server, server_url) = start_mock_flight_server().await?;
        let schema = create_test_arrow_schema();
        let replay_gate = Arc::new(MockResponseGate::new());
        mock_server
            .inject_responses(
                TABLE_NAME,
                vec![
                    // First connection acknowledges 4 of the 10 rows of batch 0, then drops
                    // when batch 1 arrives.
                    MockFlightResponse::BatchAck {
                        ack_up_to_offset: 0,
                        delay_ms: 0,
                        ack_up_to_records: 4,
                    },
                    MockFlightResponse::CloseStream { delay_ms: 0 },
                    // Replay sends the 6-row suffix of batch 0 as wire offset 0, then batch 1.
                    // The suffix ack is held until the test releases the gate.
                    MockFlightResponse::GatedBatchAck {
                        ack_up_to_offset: 0,
                        ack_up_to_records: 6,
                        gate: Arc::clone(&replay_gate),
                    },
                    MockFlightResponse::BatchAck {
                        ack_up_to_offset: 1,
                        delay_ms: 0,
                        ack_up_to_records: 7,
                    },
                ],
            )
            .await;

        let stream = sdk_for(&server_url)?
            .stream_builder()
            .table(TABLE_NAME)
            .headers_provider(Arc::new(TestHeadersProvider::default()))
            .arrow(schema.clone())
            .recovery(true)
            .recovery_timeout_ms(5000)
            .recovery_backoff_ms(100)
            .build_arrow()
            .await?;

        stream
            .ingest_batch(create_test_record_batch(
                schema.clone(),
                ids_ten(),
                names_ten(),
            ))
            .await?;
        wait_until(|| stream.stats().records_in_flight == 6).await;
        // Four of ten rows are acknowledged, so the batch is incomplete and no offset is reported.
        assert_eq!(stream.stats().last_acked_offset, None);

        let second = stream
            .ingest_batch(create_test_record_batch(
                schema.clone(),
                vec![11],
                vec![Some("y")],
            ))
            .await?;
        wait_until(|| stream.stats().reconnects == 1).await;
        assert_eq!(
            stream.stats().records_in_flight,
            7,
            "the 6-row suffix and the new batch are in flight after replay"
        );

        replay_gate.release();
        stream.wait_for_offset(second).await?;
        let stats = stream.stats();
        assert_eq!(stats.records_in_flight, 0);
        assert_eq!(stats.last_acked_offset, Some(second));
        assert!(stats.last_error.is_some());
        Ok(())
    }

    #[tokio::test]
    async fn terminal_failure_keeps_rows_in_flight_and_records_last_error(
    ) -> Result<(), Box<dyn std::error::Error>> {
        setup_tracing();
        let (mock_server, server_url) = start_mock_flight_server().await?;
        let schema = create_test_arrow_schema();
        mock_server
            .inject_responses(
                TABLE_NAME,
                vec![MockFlightResponse::Error {
                    status: tonic::Status::unavailable("terminal failure by test"),
                    delay_ms: 0,
                }],
            )
            .await;

        let stream = sdk_for(&server_url)?
            .stream_builder()
            .table(TABLE_NAME)
            .headers_provider(Arc::new(TestHeadersProvider::default()))
            .arrow(schema.clone())
            .recovery(false)
            .build_arrow()
            .await?;

        let offset = stream
            .ingest_batch(create_test_record_batch(
                schema.clone(),
                ids_ten(),
                names_ten(),
            ))
            .await?;
        assert!(stream.wait_for_offset(offset).await.is_err());

        let stats = stream.stats();
        assert_eq!(stats.records_in_flight, 10);
        assert_eq!(stats.last_acked_offset, None);
        let error = stats.last_error.expect("terminal failure must be recorded");
        assert!(error.message.contains("terminal failure by test"));
        let ingest_error = stream
            .ingest_batch(create_test_record_batch(schema, ids_ten(), names_ten()))
            .await
            .expect_err("closed stream must reject ingestion");
        assert_eq!(ingest_error.to_string(), error.message);
        Ok(())
    }

    #[tokio::test]
    async fn withdrawn_send_failure_leaves_no_rows_in_flight(
    ) -> Result<(), Box<dyn std::error::Error>> {
        setup_tracing();
        let (_mock_server, server_url) = start_mock_flight_server().await?;
        let schema = create_test_arrow_schema();

        let stream = sdk_for(&server_url)?
            .stream_builder()
            .table(TABLE_NAME)
            .headers_provider(Arc::new(TestHeadersProvider::default()))
            .arrow(schema.clone())
            .recovery(false)
            .build_arrow()
            .await?;

        stream.replace_batch_sender_with_closed_channel().await;
        let result = stream
            .ingest_batch(create_test_record_batch(
                schema.clone(),
                ids_ten(),
                names_ten(),
            ))
            .await;
        assert!(result.is_err());
        let stats = stream.stats();
        assert_eq!(stats.records_in_flight, 0);
        assert_eq!(stats.last_acked_offset, None);
        Ok(())
    }
}

mod persistent_stream_stats {
    use super::*;

    #[tokio::test]
    async fn reconciled_resume_clears_in_flight_and_advances_offset(
    ) -> Result<(), Box<dyn std::error::Error>> {
        setup_tracing();
        let (mock_server, server_url) = start_mock_server().await?;
        let mut stream = sdk_for(&server_url)?
            .persistent_stream_builder()
            .table(TABLE_NAME)
            .headers_provider(Arc::new(TestHeadersProvider::default()))
            .json()
            .recovery(true)
            .recovery_backoff_ms(0)
            .recovery_timeout_ms(1_000)
            .recovery_retries(2)
            .flush_timeout_ms(5_000)
            .build()
            .await?;
        let reader = stream.stats_reader();
        mock_server.fail_next_persistent_ack_after_commit();

        let records: Vec<String> = (0..4).map(|i| format!(r#"{{"id":{i}}}"#)).collect();
        let offset = stream
            .ingest_records_offset(records)
            .await?
            .expect("batch has an offset");
        stream.wait_for_offset(offset).await?;

        let stats = stream.stats();
        assert_eq!(stats.records_in_flight, 0);
        assert_eq!(stats.last_acked_offset, Some(offset));
        assert_eq!(stats.reconnects, 1);
        assert!(stats.last_error.is_some(), "the lost ACK drop must be kept");
        let reader_stats = reader.stats();
        assert_eq!(reader_stats.records_in_flight, 0);
        assert_eq!(reader_stats.last_acked_offset, Some(offset));
        stream.close().await?;
        Ok(())
    }
}
