mod utils;

use std::future::Future;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::Arc;
use std::task::Poll;
use std::time::Duration;

use databricks_zerobus_ingest_sdk::{
    GrpcCode, JsonString, MessageId, MultiplexedStream, NoTlsConfig, ZerobusError, ZerobusSdk,
    ZerobusStream,
};
use futures::poll;
use tracing::info;
use utils::{create_test_descriptor_proto, setup_tracing, TestHeadersProvider};
use zerobus_test_support::mock_grpc::{start_mock_server, MockResponse, MockResponseGate};

#[derive(Clone)]
struct TestOpts {
    max_inflight_requests: usize,
    flush_timeout_ms: Option<u64>,
}

fn default_options() -> TestOpts {
    TestOpts {
        max_inflight_requests: 100,
        flush_timeout_ms: None,
    }
}

/// Helper: create an SDK pointed at a mock server.
async fn create_test_sdk(server_url: &str) -> Result<ZerobusSdk, Box<dyn std::error::Error>> {
    create_test_sdk_with_connection_mode(server_url, true).await
}

async fn create_test_sdk_with_connection_mode(
    server_url: &str,
    connection_per_stream: bool,
) -> Result<ZerobusSdk, Box<dyn std::error::Error>> {
    Ok(ZerobusSdk::builder()
        .endpoint(server_url)
        .unity_catalog_url("https://mock-uc.com")
        .tls_config(Arc::new(NoTlsConfig))
        .connection_per_stream(connection_per_stream)
        .build()?)
}

/// Helper: create a ZerobusStream from the SDK.
async fn create_test_stream(
    sdk: &ZerobusSdk,
    table_name: &str,
    opts: TestOpts,
) -> Result<ZerobusStream, ZerobusError> {
    let mut builder = sdk
        .stream_builder()
        .table(table_name)
        .headers_provider(Arc::new(TestHeadersProvider::default()))
        .compiled_proto(create_test_descriptor_proto().unwrap())
        .max_inflight_requests(opts.max_inflight_requests)
        .recovery(false);
    if let Some(ms) = opts.flush_timeout_ms {
        builder = builder.flush_timeout_ms(ms);
    }
    builder.build().await
}

mod construction_tests {
    use super::*;

    #[tokio::test]
    async fn mux_build_applies_shared_settings() -> Result<(), Box<dyn std::error::Error>> {
        setup_tracing();
        let limit = 1024;
        let (_mock_server, server_url) = start_mock_server().await?;
        let sdk = create_test_sdk(&server_url).await?;
        let mux = sdk
            .stream_builder()
            .table("builder.schema.shared_settings")
            .headers_provider(Arc::new(TestHeadersProvider::default()))
            .json()
            .max_ingest_payload_bytes(limit)
            .multiplexed(2)
            .build()
            .await?;

        let result = mux.ingest_record(JsonString("a".repeat(limit + 1))).await;

        let expected = format!(
            "Ingest payload too large: {} bytes exceeds the configured limit of {limit} bytes",
            limit + 1
        );
        assert!(
            matches!(&result, Err(ZerobusError::InvalidArgument(msg)) if *msg == expected),
            "{result:?}"
        );
        Ok(())
    }

    #[tokio::test]
    async fn ingest_records_stops_reading_at_the_first_record_over_the_limit(
    ) -> Result<(), Box<dyn std::error::Error>> {
        setup_tracing();
        let (_mock_server, server_url) = start_mock_server().await?;
        let sdk = create_test_sdk(&server_url).await?;
        let mux = sdk
            .stream_builder()
            .table("builder.schema.lazy_batch")
            .headers_provider(Arc::new(TestHeadersProvider::default()))
            .json()
            .max_ingest_payload_bytes(25)
            .multiplexed(2)
            .build()
            .await?;
        let pulled = Arc::new(AtomicUsize::new(0));
        let counter = Arc::clone(&pulled);
        let records = (0..1000).map(move |_| {
            counter.fetch_add(1, Ordering::SeqCst);
            JsonString("x".repeat(10))
        });

        let result = mux.ingest_records(records).await;

        let Err(ZerobusError::InvalidArgument(msg)) = &result else {
            panic!("expected InvalidArgument, got {result:?}");
        };
        assert_eq!(
            msg,
            "Ingest payload too large: 30 bytes after record 2 exceeds the configured limit of 25 bytes"
        );
        assert_eq!(
            pulled.load(Ordering::SeqCst),
            3,
            "records 0 and 1 fit, record 2 exceeds the limit"
        );
        Ok(())
    }

    #[tokio::test]
    async fn builder_respects_connection_per_stream() -> Result<(), Box<dyn std::error::Error>> {
        const TABLE: &str = "builder.schema.connections";

        for (connection_per_stream, expected_connections) in [(true, 3), (false, 1)] {
            let (mock_server, server_url) = start_mock_server().await?;
            mock_server
                .inject_responses(
                    TABLE,
                    (0..3)
                        .map(|i| MockResponse::CreateStream {
                            stream_id: format!("stream-{i}"),
                            delay_ms: 0,
                        })
                        .collect(),
                )
                .await;
            let sdk =
                create_test_sdk_with_connection_mode(&server_url, connection_per_stream).await?;
            let mut mux = sdk
                .stream_builder()
                .table(TABLE)
                .headers_provider(Arc::new(TestHeadersProvider::default()))
                .json()
                .max_inflight_requests(3)
                .multiplexed(3)
                .build()
                .await?;

            assert_eq!(
                mock_server.get_connection_count().await,
                expected_connections
            );
            mux.close().await?;
        }
        Ok(())
    }

    #[tokio::test]
    async fn cancelled_build_releases_inflight_headers_provider(
    ) -> Result<(), Box<dyn std::error::Error>> {
        struct BlockedHeaders(tokio::sync::Notify);
        #[async_trait::async_trait]
        impl databricks_zerobus_ingest_sdk::HeadersProvider for BlockedHeaders {
            async fn get_headers(
                &self,
            ) -> Result<std::collections::HashMap<&'static str, String>, ZerobusError> {
                self.0.notify_one();
                std::future::pending().await
            }
        }

        let (_, server_url) = start_mock_server().await?;
        let sdk = create_test_sdk(&server_url).await?;
        let provider = Arc::new(BlockedHeaders(tokio::sync::Notify::new()));
        let build_provider = provider.clone();
        let build = tokio::spawn(async move {
            sdk.stream_builder()
                .table("cancel.schema.table")
                .headers_provider(build_provider)
                .json()
                .max_inflight_requests(1)
                .multiplexed(1)
                .build()
                .await
        });
        tokio::time::timeout(Duration::from_secs(1), provider.0.notified()).await?;
        build.abort();
        assert!(matches!(build.await, Err(error) if error.is_cancelled()));
        tokio::time::timeout(Duration::from_secs(1), async {
            while Arc::strong_count(&provider) != 1 {
                tokio::task::yield_now().await;
            }
        })
        .await
        .expect("cancelled construction must release the supervisor's provider");
        Ok(())
    }

    #[test]
    #[should_panic(expected = "MultiplexedStream requires at least one sub-stream")]
    fn test_empty_streams_panics() {
        MultiplexedStream::new(vec![]);
    }
}

mod single_stream_tests {
    use super::*;

    const TABLE: &str = "single.schema.table";

    #[tokio::test]
    async fn test_ingest_single_record() -> Result<(), Box<dyn std::error::Error>> {
        setup_tracing();
        info!("Starting test_ingest_single_record");

        let (mock_server, server_url) = start_mock_server().await?;
        mock_server
            .inject_responses(
                TABLE,
                vec![
                    MockResponse::CreateStream {
                        stream_id: "s1".to_string(),
                        delay_ms: 0,
                    },
                    MockResponse::RecordAck {
                        ack_up_to_offset: 0,
                        delay_ms: 0,
                    },
                ],
            )
            .await;

        let sdk = create_test_sdk(&server_url).await?;
        let stream = create_test_stream(&sdk, TABLE, default_options()).await?;
        let mux = MultiplexedStream::new(vec![stream]);

        let msg_id = mux.ingest_record(b"hello".to_vec()).await?;
        assert_eq!(msg_id.stream_index(), 0);
        assert_eq!(msg_id.sub_offset(), 0);

        mux.wait_for_message_id(msg_id).await?;
        assert_eq!(mock_server.get_write_count().await, 1);
        assert!(!mux.is_closed());

        Ok(())
    }

    #[tokio::test]
    async fn test_ingest_multiple_records() -> Result<(), Box<dyn std::error::Error>> {
        setup_tracing();
        info!("Starting test_ingest_multiple_records");

        let (mock_server, server_url) = start_mock_server().await?;
        mock_server
            .inject_responses(
                TABLE,
                vec![
                    MockResponse::CreateStream {
                        stream_id: "s1".to_string(),
                        delay_ms: 0,
                    },
                    MockResponse::RecordAck {
                        ack_up_to_offset: 0,
                        delay_ms: 0,
                    },
                    MockResponse::RecordAck {
                        ack_up_to_offset: 1,
                        delay_ms: 0,
                    },
                    MockResponse::RecordAck {
                        ack_up_to_offset: 2,
                        delay_ms: 0,
                    },
                    MockResponse::RecordAck {
                        ack_up_to_offset: 3,
                        delay_ms: 0,
                    },
                    MockResponse::RecordAck {
                        ack_up_to_offset: 4,
                        delay_ms: 0,
                    },
                ],
            )
            .await;

        let sdk = create_test_sdk(&server_url).await?;
        let stream = create_test_stream(&sdk, TABLE, default_options()).await?;
        let mux = MultiplexedStream::new(vec![stream]);

        let mut msg_ids = Vec::new();
        for _ in 0..5 {
            let msg_id = mux.ingest_record(b"data".to_vec()).await?;
            msg_ids.push(msg_id);
        }

        // All go to stream 0 (single stream), sub-offsets should be sequential
        for (i, msg_id) in msg_ids.iter().enumerate() {
            assert_eq!(msg_id.stream_index(), 0);
            assert_eq!(msg_id.sub_offset(), i as i64);
        }

        mux.flush().await?;
        assert_eq!(mock_server.get_write_count().await, 5);

        Ok(())
    }

    #[tokio::test]
    async fn test_ingest_batch_records() -> Result<(), Box<dyn std::error::Error>> {
        setup_tracing();
        info!("Starting test_ingest_batch_records");

        let (mock_server, server_url) = start_mock_server().await?;
        mock_server
            .inject_responses(
                TABLE,
                vec![
                    MockResponse::CreateStream {
                        stream_id: "s1".to_string(),
                        delay_ms: 0,
                    },
                    MockResponse::RecordAck {
                        ack_up_to_offset: 0,
                        delay_ms: 0,
                    },
                ],
            )
            .await;

        let sdk = create_test_sdk(&server_url).await?;
        let stream = create_test_stream(&sdk, TABLE, default_options()).await?;
        let mux = MultiplexedStream::new(vec![stream]);

        let batch = vec![b"r1".to_vec(), b"r2".to_vec(), b"r3".to_vec()];
        let offset = mux.ingest_records(batch).await?;
        assert!(offset.is_some());

        mux.flush().await?;
        assert_eq!(mock_server.get_write_count().await, 3);

        Ok(())
    }

    #[tokio::test]
    async fn test_ingest_empty_batch_returns_none() -> Result<(), Box<dyn std::error::Error>> {
        setup_tracing();

        let (mock_server, server_url) = start_mock_server().await?;
        mock_server
            .inject_responses(
                TABLE,
                vec![MockResponse::CreateStream {
                    stream_id: "s1".to_string(),
                    delay_ms: 0,
                }],
            )
            .await;

        let sdk = create_test_sdk(&server_url).await?;
        let stream = create_test_stream(&sdk, TABLE, default_options()).await?;
        let mux = MultiplexedStream::new(vec![stream]);

        let batch: Vec<Vec<u8>> = vec![];
        let offset = mux.ingest_records(batch).await?;
        assert!(offset.is_none());

        Ok(())
    }
}

mod multi_stream_tests {
    use super::*;

    const COMPLETION_TIMEOUT: Duration = Duration::from_secs(5);

    /// Use separate table names per stream so each gRPC connection gets its own response sequence.
    const TABLE_A: &str = "multi.schema.table_a";
    const TABLE_B: &str = "multi.schema.table_b";

    async fn expect_completion<F>(future: F, message: &str) -> F::Output
    where
        F: Future,
    {
        tokio::time::timeout(COMPLETION_TIMEOUT, future)
            .await
            .expect(message)
    }

    #[tokio::test]
    async fn test_round_robin_across_two_streams() -> Result<(), Box<dyn std::error::Error>> {
        setup_tracing();
        info!("Starting test_round_robin_across_two_streams");

        let (mock_server, server_url) = start_mock_server().await?;

        // Stream A gets records at sub-offsets 0, 1, 2 (mux records 0, 2, 4)
        mock_server
            .inject_responses(
                TABLE_A,
                vec![
                    MockResponse::CreateStream {
                        stream_id: "mux_a".to_string(),
                        delay_ms: 0,
                    },
                    MockResponse::RecordAck {
                        ack_up_to_offset: 0,
                        delay_ms: 0,
                    },
                    MockResponse::RecordAck {
                        ack_up_to_offset: 1,
                        delay_ms: 0,
                    },
                    MockResponse::RecordAck {
                        ack_up_to_offset: 2,
                        delay_ms: 0,
                    },
                ],
            )
            .await;

        // Stream B gets records at sub-offsets 0, 1, 2 (mux records 1, 3, 5)
        mock_server
            .inject_responses(
                TABLE_B,
                vec![
                    MockResponse::CreateStream {
                        stream_id: "mux_b".to_string(),
                        delay_ms: 0,
                    },
                    MockResponse::RecordAck {
                        ack_up_to_offset: 0,
                        delay_ms: 0,
                    },
                    MockResponse::RecordAck {
                        ack_up_to_offset: 1,
                        delay_ms: 0,
                    },
                    MockResponse::RecordAck {
                        ack_up_to_offset: 2,
                        delay_ms: 0,
                    },
                ],
            )
            .await;

        let sdk = create_test_sdk(&server_url).await?;
        let s1 = create_test_stream(&sdk, TABLE_A, default_options()).await?;
        let s2 = create_test_stream(&sdk, TABLE_B, default_options()).await?;
        let mux = MultiplexedStream::new(vec![s1, s2]);

        let mut msg_ids = Vec::new();
        for _ in 0..6 {
            let msg_id = mux.ingest_record(b"data".to_vec()).await?;
            msg_ids.push(msg_id);
        }

        // Round-robin: even indices go to stream 0, odd to stream 1
        for (i, msg_id) in msg_ids.iter().enumerate() {
            assert_eq!(msg_id.stream_index(), i % 2);
        }

        mux.flush().await?;
        assert_eq!(mock_server.get_write_count().await, 6);

        Ok(())
    }

    #[tokio::test]
    async fn test_ingest_waits_on_chosen_stream_when_it_is_full(
    ) -> Result<(), Box<dyn std::error::Error>> {
        setup_tracing();
        info!("Starting test_ingest_waits_on_chosen_stream_when_it_is_full");

        let (mock_server, server_url) = start_mock_server().await?;
        let slow_ack = Arc::new(MockResponseGate::new());
        mock_server
            .inject_responses(
                TABLE_A,
                vec![
                    MockResponse::CreateStream {
                        stream_id: "slow_a".to_string(),
                        delay_ms: 0,
                    },
                    MockResponse::GatedRecordAck {
                        ack_up_to_offset: 0,
                        gate: Arc::clone(&slow_ack),
                    },
                    MockResponse::RecordAck {
                        ack_up_to_offset: 1,
                        delay_ms: 0,
                    },
                ],
            )
            .await;
        mock_server
            .inject_responses(
                TABLE_B,
                vec![
                    MockResponse::CreateStream {
                        stream_id: "fast_b".to_string(),
                        delay_ms: 0,
                    },
                    MockResponse::RecordAck {
                        ack_up_to_offset: 0,
                        delay_ms: 0,
                    },
                ],
            )
            .await;

        let sdk = create_test_sdk(&server_url).await?;
        let opts = TestOpts {
            max_inflight_requests: 1,
            ..default_options()
        };
        let s1 = create_test_stream(&sdk, TABLE_A, opts.clone()).await?;
        let s2 = create_test_stream(&sdk, TABLE_B, opts).await?;
        let mux = Arc::new(MultiplexedStream::new(vec![s1, s2]));

        let first = mux.ingest_record(b"slow_a".to_vec()).await?;
        assert_eq!(first.stream_index(), 0);

        let second = mux.ingest_record(b"fast_b".to_vec()).await?;
        assert_eq!(second.stream_index(), 1);
        mux.wait_for_message_id(second).await?;

        let mut third_future = Box::pin(mux.ingest_record(b"waited".to_vec()));
        assert!(
            matches!(poll!(&mut third_future), Poll::Pending),
            "Expected ingest to wait on the chosen stream even when another sibling is free"
        );
        tokio::task::yield_now().await;
        assert!(
            matches!(poll!(&mut third_future), Poll::Pending),
            "Expected ingest to remain blocked after yielding"
        );

        slow_ack.release();
        let third = expect_completion(
            third_future,
            "ingest should complete once the chosen lane drains",
        )
        .await?;

        assert_eq!(third.stream_index(), 0);
        assert_eq!(third.sub_offset(), 1);
        expect_completion(
            mux.wait_for_message_id(first),
            "first record should be acknowledged after releasing its gate",
        )
        .await?;
        expect_completion(
            mux.wait_for_message_id(third),
            "third record should be acknowledged after the chosen lane drains",
        )
        .await?;
        assert_eq!(mock_server.get_write_count().await, 3);

        Ok(())
    }

    #[tokio::test]
    async fn test_batch_ingest_waits_on_chosen_stream_when_it_is_full(
    ) -> Result<(), Box<dyn std::error::Error>> {
        setup_tracing();
        info!("Starting test_batch_ingest_waits_on_chosen_stream_when_it_is_full");

        let (mock_server, server_url) = start_mock_server().await?;
        let slow_ack = Arc::new(MockResponseGate::new());
        mock_server
            .inject_responses(
                TABLE_A,
                vec![
                    MockResponse::CreateStream {
                        stream_id: "slow_a".to_string(),
                        delay_ms: 0,
                    },
                    MockResponse::GatedRecordAck {
                        ack_up_to_offset: 0,
                        gate: Arc::clone(&slow_ack),
                    },
                    MockResponse::RecordAck {
                        ack_up_to_offset: 1,
                        delay_ms: 0,
                    },
                ],
            )
            .await;
        mock_server
            .inject_responses(
                TABLE_B,
                vec![
                    MockResponse::CreateStream {
                        stream_id: "fast_b".to_string(),
                        delay_ms: 0,
                    },
                    MockResponse::RecordAck {
                        ack_up_to_offset: 0,
                        delay_ms: 0,
                    },
                ],
            )
            .await;

        let sdk = create_test_sdk(&server_url).await?;
        let opts = TestOpts {
            max_inflight_requests: 1,
            ..default_options()
        };
        let s1 = create_test_stream(&sdk, TABLE_A, opts.clone()).await?;
        let s2 = create_test_stream(&sdk, TABLE_B, opts).await?;
        let mux = Arc::new(MultiplexedStream::new(vec![s1, s2]));

        let first = mux.ingest_record(b"slow_a".to_vec()).await?;
        assert_eq!(first.stream_index(), 0);

        let second = mux.ingest_record(b"fast_b".to_vec()).await?;
        assert_eq!(second.stream_index(), 1);
        mux.wait_for_message_id(second).await?;

        let mut batch_future =
            Box::pin(mux.ingest_records(vec![b"r1".to_vec(), b"r2".to_vec(), b"r3".to_vec()]));
        assert!(
            matches!(poll!(&mut batch_future), Poll::Pending),
            "Expected batch ingest to wait on the chosen stream even when another sibling is free"
        );
        tokio::task::yield_now().await;
        assert!(
            matches!(poll!(&mut batch_future), Poll::Pending),
            "Expected batch ingest to remain blocked after yielding"
        );

        slow_ack.release();
        let batch_id = expect_completion(
            batch_future,
            "batch ingest should complete once the chosen lane drains",
        )
        .await?
        .expect("non-empty batch should return a message id");

        assert_eq!(batch_id.stream_index(), 0);
        assert_eq!(batch_id.sub_offset(), 1);
        expect_completion(
            mux.wait_for_message_id(first),
            "first record should be acknowledged after releasing its gate",
        )
        .await?;
        expect_completion(
            mux.wait_for_message_id(batch_id),
            "batch should be acknowledged after the chosen lane drains",
        )
        .await?;
        assert_eq!(mock_server.get_write_count().await, 5);

        Ok(())
    }

    #[tokio::test]
    async fn test_ingest_blocks_on_original_lane_when_all_streams_are_full(
    ) -> Result<(), Box<dyn std::error::Error>> {
        setup_tracing();
        info!("Starting test_ingest_blocks_on_original_lane_when_all_streams_are_full");

        let (mock_server, server_url) = start_mock_server().await?;
        let lane_a_ack = Arc::new(MockResponseGate::new());
        let lane_b_ack = Arc::new(MockResponseGate::new());
        mock_server
            .inject_responses(
                TABLE_A,
                vec![
                    MockResponse::CreateStream {
                        stream_id: "slow_a".to_string(),
                        delay_ms: 0,
                    },
                    MockResponse::GatedRecordAck {
                        ack_up_to_offset: 0,
                        gate: Arc::clone(&lane_a_ack),
                    },
                    MockResponse::RecordAck {
                        ack_up_to_offset: 1,
                        delay_ms: 0,
                    },
                ],
            )
            .await;
        mock_server
            .inject_responses(
                TABLE_B,
                vec![
                    MockResponse::CreateStream {
                        stream_id: "slow_b".to_string(),
                        delay_ms: 0,
                    },
                    MockResponse::GatedRecordAck {
                        ack_up_to_offset: 0,
                        gate: Arc::clone(&lane_b_ack),
                    },
                ],
            )
            .await;

        let sdk = create_test_sdk(&server_url).await?;
        let opts = TestOpts {
            max_inflight_requests: 1,
            ..default_options()
        };
        let s1 = create_test_stream(&sdk, TABLE_A, opts.clone()).await?;
        let s2 = create_test_stream(&sdk, TABLE_B, opts).await?;
        let mux = Arc::new(MultiplexedStream::new(vec![s1, s2]));

        let first = mux.ingest_record(b"slow_a".to_vec()).await?;
        let second = mux.ingest_record(b"slow_b".to_vec()).await?;

        let mut third_future = Box::pin(mux.ingest_record(b"blocked".to_vec()));
        assert!(
            matches!(poll!(&mut third_future), Poll::Pending),
            "Expected ingest to block while all sub-streams are full"
        );
        tokio::task::yield_now().await;
        assert!(
            matches!(poll!(&mut third_future), Poll::Pending),
            "Expected ingest to remain blocked after yielding"
        );

        lane_a_ack.release();
        let third = expect_completion(
            third_future,
            "ingest should complete once the original lane drains",
        )
        .await?;

        assert_eq!(
            third.stream_index(),
            0,
            "Expected fallback to the original chosen lane when all lanes are full"
        );
        assert_eq!(third.sub_offset(), 1);

        lane_b_ack.release();
        expect_completion(
            mux.wait_for_message_id(first),
            "first record should be acknowledged after releasing lane A",
        )
        .await?;
        expect_completion(
            mux.wait_for_message_id(second),
            "second record should be acknowledged after releasing lane B",
        )
        .await?;
        expect_completion(
            mux.wait_for_message_id(third),
            "third record should be acknowledged after the original lane drains",
        )
        .await?;
        assert_eq!(mock_server.get_write_count().await, 3);

        Ok(())
    }

    #[tokio::test]
    async fn test_close_with_multiple_streams() -> Result<(), Box<dyn std::error::Error>> {
        setup_tracing();
        info!("Starting test_close_with_multiple_streams");

        let (mock_server, server_url) = start_mock_server().await?;
        mock_server
            .inject_responses(
                TABLE_A,
                vec![
                    MockResponse::CreateStream {
                        stream_id: "mux_a".to_string(),
                        delay_ms: 0,
                    },
                    MockResponse::RecordAck {
                        ack_up_to_offset: 0,
                        delay_ms: 0,
                    },
                ],
            )
            .await;
        mock_server
            .inject_responses(
                TABLE_B,
                vec![MockResponse::CreateStream {
                    stream_id: "mux_b".to_string(),
                    delay_ms: 0,
                }],
            )
            .await;

        let sdk = create_test_sdk(&server_url).await?;
        let s1 = create_test_stream(&sdk, TABLE_A, default_options()).await?;
        let s2 = create_test_stream(&sdk, TABLE_B, default_options()).await?;
        let mut mux = MultiplexedStream::new(vec![s1, s2]);

        let offset = mux.ingest_record(b"data".to_vec()).await?;
        mux.wait_for_message_id(offset).await?;

        mux.close().await?;
        assert!(mux.is_closed());
        // The lane-specific wait still succeeds for an acknowledged record after close.
        mux.wait_for_message_id(offset).await?;
        mux.close().await?;

        Ok(())
    }

    // NOTE: multi_thread flavor is deliberate: the race this guards needs
    // the supervisor's unbiased `select!` to observe the receiver's clean
    // end-of-stream error before (or at the same poll as) the sender's
    // clean completion, which only happens when the supervisor task is not
    // polled promptly after the sender completes. On an idle runtime the
    // sender's completion wakes the supervisor first every time, so this
    // loop is an end-to-end guard of the close path under load rather
    // than a deterministic reproducer: the race itself is pinned by
    // `test_close_clean_eos_during_shutdown_succeeds` below, which forces
    // the receiver arm to win. (Verified empirically: 200 sequential closes
    // and 3x200 concurrent closes all pass with the fix reverted on an idle
    // runtime — the 1-in-15 rate in the issue was observed under load
    // against the real server.)
    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    async fn test_close_idle_mux_stream_with_recovery_disabled_succeeds(
    ) -> Result<(), Box<dyn std::error::Error>> {
        setup_tracing();
        info!("Starting test_close_idle_mux_stream_with_recovery_disabled_succeeds");

        // Regression test for databricks/zerobus-sdk#1125: with
        // recovery(false), MultiplexedStream::close() sometimes failed with
        // "closed by server without errors". On close the sender half-closes
        // and the server ends the RPC with status OK, which the receiver
        // reports as StreamClosedError(OK); the supervisor's unbiased
        // `select!` resolves the receiver arm first on some closes, and
        // the supervisor then failed the stream instead of treating the
        // clean end-of-stream during shutdown as a clean exit. Each close
        // is a fresh race, so loop enough closes to hit it.
        let mut workers = Vec::new();
        for _ in 0..8 {
            workers.push(tokio::spawn(async move {
                for _ in 0..25 {
                    let (mock_server, server_url) =
                        start_mock_server().await.map_err(|e| e.to_string())?;
                    mock_server
                        .inject_responses(
                            TABLE_A,
                            vec![MockResponse::CreateStream {
                                stream_id: "mux_idle".to_string(),
                                delay_ms: 0,
                            }],
                        )
                        .await;

                    let sdk = create_test_sdk(&server_url)
                        .await
                        .map_err(|e| e.to_string())?;
                    let s1 = create_test_stream(&sdk, TABLE_A, default_options())
                        .await
                        .map_err(|e| e.to_string())?;
                    let mut mux = MultiplexedStream::new(vec![s1]);

                    mux.close().await.map_err(|e| e.to_string())?;
                    assert!(mux.is_closed());
                }
                Ok::<(), String>(())
            }));
        }
        for worker in workers {
            worker.await??;
        }

        Ok(())
    }

    // Deterministic regression test for databricks/zerobus-sdk#1125: the
    // supervisor's unbiased `select!` must treat a clean end-of-stream
    // (status OK) that arrives after shutdown started as a clean exit,
    // instead of failing the stream. Unlike the loop test above, this test
    // forces the receiver arm to win:
    //
    // - The mock server blocks on a gated error for the first record, so it
    //   stops reading the request stream. The sender keeps sending the
    //   flood of records until the outbound channel (2048) plus the HTTP/2
    //   flow-control window fill, then blocks inside `send_ingest` — so it
    //   cannot observe the shutdown cancellation and complete first.
    // - `mux.close()` is started while the sender is blocked. Its flush
    //   times out on the unacked flood, then it cancels the shutdown token
    //   while the supervisor is still parked in its `select!`.
    // - Releasing the gate ends the RPC with status OK. The receiver
    //   reports `StreamClosedError(OK)` and the supervisor must return
    //   `Ok(())`; without the fix it calls `fail_stream` and `close()`
    //   fails with "closed by server without errors" instead of the
    //   expected flush timeout.
    #[tokio::test]
    async fn test_close_clean_eos_during_shutdown_succeeds(
    ) -> Result<(), Box<dyn std::error::Error>> {
        setup_tracing();
        info!("Starting test_close_clean_eos_during_shutdown_succeeds");

        const TABLE_CLEAN_EOS: &str = "clean.eos.shutdown";
        // Outbound channel (2048) + HTTP/2 flow-control windows (~2 MB
        // each, tens of thousands of small records): flood past both so
        // the sender blocks in `send_ingest` while the server is parked
        // on the gate.
        const FLOOD_RECORDS: usize = 100_000;

        let (mock_server, server_url) = start_mock_server().await?;
        let clean_eos_gate = Arc::new(MockResponseGate::new());
        let clean_eos_sent = Arc::new(tokio::sync::Notify::new());
        mock_server
            .inject_responses(
                TABLE_CLEAN_EOS,
                vec![
                    MockResponse::CreateStream {
                        stream_id: "mux_clean_eos".to_string(),
                        delay_ms: 0,
                    },
                    MockResponse::GatedError {
                        status: tonic::Status::new(
                            tonic::Code::Ok,
                            "Stream closed by server without errors.",
                        ),
                        gate: Arc::clone(&clean_eos_gate),
                        sent: Arc::clone(&clean_eos_sent),
                    },
                ],
            )
            .await;

        let sdk = create_test_sdk(&server_url).await?;
        let s1 = create_test_stream(
            &sdk,
            TABLE_CLEAN_EOS,
            TestOpts {
                max_inflight_requests: 120_000,
                flush_timeout_ms: Some(50),
            },
        )
        .await?;
        let mut mux = MultiplexedStream::new(vec![s1]);

        for _ in 0..FLOOD_RECORDS {
            mux.ingest_record(b"data".to_vec()).await?;
        }
        // Let the sender drain the landing zone and block in `send_ingest`.
        // The server processes only the first record, then parks on the gate.
        tokio::time::sleep(Duration::from_millis(500)).await;
        assert_eq!(
            mock_server.get_write_count().await,
            1,
            "Expected the server to be parked on the gated error after the first record"
        );

        let mut close_task = tokio::spawn(async move { mux.close().await });
        // Give close() time to time out its flush (50ms) and cancel the
        // shutdown token, so the supervisor is parked in its `select!` with
        // the sender blocked when the clean end-of-stream arrives.
        tokio::time::sleep(Duration::from_millis(200)).await;
        let clean_eos_was_sent = clean_eos_sent.notified();
        tokio::pin!(clean_eos_was_sent);
        clean_eos_gate.release();
        tokio::time::timeout(Duration::from_secs(5), &mut clean_eos_was_sent)
            .await
            .expect("clean end-of-stream should be sent after releasing its gate");

        let close_result = tokio::time::timeout(Duration::from_secs(5), &mut close_task)
            .await
            .expect("close should finish after the clean end-of-stream")
            .expect("close task should not panic");
        assert!(
            matches!(&close_result, Err(ZerobusError::StreamClosedError(status)) if status.code() == GrpcCode::DeadlineExceeded),
            "Expected close() to fail only with the flush timeout, got {close_result:?}"
        );

        Ok(())
    }
}

mod failure_tests {
    use super::*;

    const TABLE_OK: &str = "fail.schema.ok";
    const TABLE_FAIL: &str = "fail.schema.fail";

    #[tokio::test]
    async fn test_wait_for_message_id_on_failed_stream_poisons_mux(
    ) -> Result<(), Box<dyn std::error::Error>> {
        setup_tracing();
        info!("Starting test_wait_for_message_id_on_failed_stream_poisons_mux");

        let (mock_server, server_url) = start_mock_server().await?;
        let healthy_ack = Arc::new(MockResponseGate::new());

        // Stream OK: acks its record
        mock_server
            .inject_responses(
                TABLE_OK,
                vec![
                    MockResponse::CreateStream {
                        stream_id: "stream_ok".to_string(),
                        delay_ms: 0,
                    },
                    MockResponse::GatedRecordAck {
                        ack_up_to_offset: 0,
                        gate: Arc::clone(&healthy_ack),
                    },
                    MockResponse::Error {
                        status: tonic::Status::unauthenticated("second lane failure"),
                        delay_ms: 0,
                    },
                ],
            )
            .await;

        // Stream FAIL: accepts ingest (into landing zone) but then the server
        // errors, so wait_for_message_id will surface the error.
        mock_server
            .inject_responses(
                TABLE_FAIL,
                vec![
                    MockResponse::CreateStream {
                        stream_id: "stream_fail".to_string(),
                        delay_ms: 0,
                    },
                    MockResponse::Error {
                        status: tonic::Status::permission_denied("sub-stream failure"),
                        delay_ms: 100,
                    },
                ],
            )
            .await;

        let sdk = create_test_sdk(&server_url).await?;
        let s1 = create_test_stream(&sdk, TABLE_OK, default_options()).await?;
        let s2 = create_test_stream(&sdk, TABLE_FAIL, default_options()).await?;
        let mux = MultiplexedStream::new(vec![s1, s2]);

        // Wait on the healthy lane before another lane poisons the mux.
        let offset0 = mux.ingest_record(b"record1".to_vec()).await?;
        let mut healthy_wait = Box::pin(mux.wait_for_message_id(offset0));
        assert!(matches!(poll!(&mut healthy_wait), Poll::Pending));

        // Second ingest (stream 1 = FAIL) — queuing succeeds
        let offset1 = mux.ingest_record(b"record2".to_vec()).await?;
        // Queue another record on stream 0 before stream 1's delayed failure.
        let offset2 = mux.ingest_record(b"record3".to_vec()).await?;

        // But waiting for ack surfaces the sub-stream error
        let result = mux.wait_for_message_id(offset1).await;
        assert!(result.is_err(), "Expected error from failed sub-stream");
        assert!(
            matches!(poll!(&mut healthy_wait), Poll::Pending),
            "A sibling failure must not fail a healthy lane's message wait"
        );
        let mut poisoned_flush = Box::pin(mux.flush());
        assert!(
            matches!(poll!(&mut poisoned_flush), Poll::Pending),
            "An already-poisoned mux must still flush its healthy lanes"
        );
        healthy_ack.release();
        tokio::time::timeout(Duration::from_secs(1), healthy_wait)
            .await
            .expect("healthy message wait should finish after its acknowledgment")?;
        let flush_error = tokio::time::timeout(Duration::from_secs(1), poisoned_flush)
            .await
            .expect("poisoned flush should finish after the healthy acknowledgment")
            .expect_err("poisoned flush must return the stored lane failure");
        assert!(
            matches!(&flush_error, ZerobusError::StreamClosedError(status) if status.code() == GrpcCode::PermissionDenied),
            "Expected stored PermissionDenied from poisoned flush, got {flush_error:?}"
        );
        let second_lane_error = mux
            .wait_for_message_id(offset2)
            .await
            .expect_err("the second lane should surface its own failure");
        assert!(
            matches!(&second_lane_error, ZerobusError::StreamClosedError(status) if status.code() == GrpcCode::Unauthenticated),
            "Expected second lane's Unauthenticated error, got {second_lane_error:?}"
        );

        // The sub-stream closed (non-retryable error), so the mux should reject
        // further ingestion with the original failure. Healthy siblings remain
        // alive until explicit close.
        assert!(
            mux.is_closed(),
            "Expected mux to be poisoned after sub-stream close"
        );
        let ingest_after = mux.ingest_record(b"record3".to_vec()).await;
        assert!(
            matches!(&ingest_after, Err(ZerobusError::StreamClosedError(status)) if status.code() == GrpcCode::PermissionDenied),
            "Expected terminal error on ingest after poison, got {:?}",
            ingest_after
        );

        Ok(())
    }

    #[tokio::test]
    async fn test_flush_error_on_closed_substream_poisons_mux(
    ) -> Result<(), Box<dyn std::error::Error>> {
        setup_tracing();
        info!("Starting test_flush_error_on_closed_substream_poisons_mux");

        let (mock_server, server_url) = start_mock_server().await?;
        let healthy_ack = Arc::new(MockResponseGate::new());
        let terminal_error_gate = Arc::new(MockResponseGate::new());
        let terminal_error_sent = Arc::new(tokio::sync::Notify::new());
        mock_server
            .inject_responses(
                TABLE_OK,
                vec![
                    MockResponse::CreateStream {
                        stream_id: "healthy".to_string(),
                        delay_ms: 0,
                    },
                    MockResponse::GatedRecordAck {
                        ack_up_to_offset: 0,
                        gate: Arc::clone(&healthy_ack),
                    },
                ],
            )
            .await;
        mock_server
            .inject_responses(
                TABLE_FAIL,
                vec![
                    MockResponse::CreateStream {
                        stream_id: "s1".to_string(),
                        delay_ms: 0,
                    },
                    MockResponse::GatedError {
                        status: tonic::Status::permission_denied("fail"),
                        gate: Arc::clone(&terminal_error_gate),
                        sent: Arc::clone(&terminal_error_sent),
                    },
                ],
            )
            .await;

        let sdk = create_test_sdk(&server_url).await?;
        let s1 = create_test_stream(
            &sdk,
            TABLE_FAIL,
            TestOpts {
                flush_timeout_ms: Some(50),
                ..default_options()
            },
        )
        .await?;
        let s2 = create_test_stream(&sdk, TABLE_OK, default_options()).await?;
        let mux = MultiplexedStream::new(vec![s1, s2]);

        mux.ingest_record(b"failing".to_vec()).await?;
        mux.ingest_record(b"healthy".to_vec()).await?;

        tokio::time::timeout(Duration::from_secs(1), async {
            while mock_server.get_write_count().await < 2 {
                tokio::task::yield_now().await;
            }
        })
        .await
        .expect("both mock responses should be armed");

        // Lane 0's flush times out before its gated terminal error arrives.
        // Lane 1 keeps the aggregate flush pending long enough for lane 0 to
        // become terminal, so the mux must re-read the final PermissionDenied.
        let mut flush = Box::pin(mux.flush());
        assert!(matches!(poll!(&mut flush), Poll::Pending));
        tokio::time::pause();
        tokio::time::advance(Duration::from_millis(75)).await;
        assert!(matches!(poll!(&mut flush), Poll::Pending));
        tokio::time::resume();
        let terminal_error_was_sent = terminal_error_sent.notified();
        tokio::pin!(terminal_error_was_sent);
        terminal_error_gate.release();
        tokio::time::timeout(Duration::from_secs(1), &mut terminal_error_was_sent)
            .await
            .expect("terminal error should be sent after releasing its gate");
        for _ in 0..10 {
            tokio::task::yield_now().await;
        }
        assert!(matches!(poll!(&mut flush), Poll::Pending));
        healthy_ack.release();
        let flush_result = tokio::time::timeout(Duration::from_secs(1), flush)
            .await
            .expect("flush should finish after the healthy lane acknowledges");
        assert!(
            matches!(&flush_result, Err(ZerobusError::StreamClosedError(status)) if status.code() == GrpcCode::PermissionDenied),
            "Expected terminal PermissionDenied from flush, got {flush_result:?}"
        );
        assert!(
            mux.is_closed(),
            "Expected mux poisoned after sub-stream close"
        );

        let ingest_after = mux.ingest_record(b"data".to_vec()).await;
        assert!(
            matches!(&ingest_after, Err(ZerobusError::StreamClosedError(status)) if status.code() == GrpcCode::PermissionDenied),
            "Expected terminal error after poison, got {:?}",
            ingest_after
        );

        Ok(())
    }

    #[tokio::test]
    async fn test_wait_timeout_does_not_poison_mux() -> Result<(), Box<dyn std::error::Error>> {
        setup_tracing();
        info!("Starting test_wait_timeout_does_not_poison_mux");

        let (mock_server, server_url) = start_mock_server().await?;
        // Ack arrives well after our short flush_timeout_ms expires.
        mock_server
            .inject_responses(
                TABLE_OK,
                vec![
                    MockResponse::CreateStream {
                        stream_id: "slow".to_string(),
                        delay_ms: 0,
                    },
                    MockResponse::RecordAck {
                        ack_up_to_offset: 0,
                        delay_ms: 2_000,
                    },
                    MockResponse::RecordAck {
                        ack_up_to_offset: 1,
                        delay_ms: 0,
                    },
                ],
            )
            .await;

        let sdk = create_test_sdk(&server_url).await?;
        let opts = TestOpts {
            flush_timeout_ms: Some(100),
            ..default_options()
        };
        let s = create_test_stream(&sdk, TABLE_OK, opts).await?;
        let mux = MultiplexedStream::new(vec![s]);

        let offset = mux.ingest_record(b"slow".to_vec()).await?;

        // First wait times out before the ack arrives; sub-stream is still alive.
        let result = mux.wait_for_message_id(offset).await;
        assert!(result.is_err(), "Expected timeout error");
        assert!(!mux.is_closed(), "Mux should NOT be poisoned by timeout");

        // Further ingest should still succeed.
        let _ = mux.ingest_record(b"next".to_vec()).await?;

        Ok(())
    }

    #[tokio::test]
    async fn test_get_unacked_records_auto_closes_mux() -> Result<(), Box<dyn std::error::Error>> {
        setup_tracing();
        info!("Starting test_get_unacked_records_auto_closes_mux");

        let (mock_server, server_url) = start_mock_server().await?;
        mock_server
            .inject_responses(
                TABLE_OK,
                vec![
                    MockResponse::CreateStream {
                        stream_id: "s1".to_string(),
                        delay_ms: 0,
                    },
                    MockResponse::RecordAck {
                        ack_up_to_offset: 0,
                        delay_ms: 0,
                    },
                ],
            )
            .await;

        let sdk = create_test_sdk(&server_url).await?;
        let s = create_test_stream(&sdk, TABLE_OK, default_options()).await?;
        let mut mux = MultiplexedStream::new(vec![s]);

        let id = mux.ingest_record(b"hello".to_vec()).await?;
        mux.wait_for_message_id(id).await?;
        assert!(!mux.is_closed());

        let unacked: Vec<_> = mux.get_unacked_records().await?.collect();
        assert!(unacked.is_empty(), "All records were acked");
        assert!(
            mux.is_closed(),
            "get_unacked_records should have closed the mux"
        );

        Ok(())
    }

    #[tokio::test]
    async fn test_get_unacked_records_returns_failed_records(
    ) -> Result<(), Box<dyn std::error::Error>> {
        setup_tracing();
        info!("Starting test_get_unacked_records_returns_failed_records");

        let (mock_server, server_url) = start_mock_server().await?;
        mock_server
            .inject_responses(
                TABLE_FAIL,
                vec![
                    MockResponse::CreateStream {
                        stream_id: "s1".to_string(),
                        delay_ms: 0,
                    },
                    MockResponse::Error {
                        status: tonic::Status::permission_denied("boom"),
                        delay_ms: 0,
                    },
                ],
            )
            .await;

        let sdk = create_test_sdk(&server_url).await?;
        let s = create_test_stream(&sdk, TABLE_FAIL, default_options()).await?;
        let mut mux = MultiplexedStream::new(vec![s]);

        let _id = mux.ingest_record(b"will_fail".to_vec()).await?;
        // Trigger the failure and poisoning.
        let _ = mux.flush().await;
        assert!(mux.is_closed());

        let unacked: Vec<_> = mux.get_unacked_records().await?.collect();
        assert_eq!(unacked.len(), 1, "Expected the unacked record");
        assert!(
            matches!(&unacked[0], databricks_zerobus_ingest_sdk::EncodedRecord::Proto(b) if b == b"will_fail"),
            "Unexpected record payload: {:?}",
            unacked[0]
        );

        Ok(())
    }

    /// Poison must not lose records sitting unacked on a *healthy* sub-stream.
    ///
    /// The healthy stream's ack is delayed past the flush timeout, so the
    /// record remains in its landing zone until explicit close.
    /// `get_unacked_records` must report it afterward.
    #[tokio::test]
    async fn test_get_unacked_records_includes_stranded_records_on_healthy_streams(
    ) -> Result<(), Box<dyn std::error::Error>> {
        setup_tracing();
        info!("Starting test_get_unacked_records_includes_stranded_records_on_healthy_streams");

        let (mock_server, server_url) = start_mock_server().await?;
        // Healthy stream: ack arrives long after the flush timeout.
        mock_server
            .inject_responses(
                TABLE_OK,
                vec![
                    MockResponse::CreateStream {
                        stream_id: "stream_ok".to_string(),
                        delay_ms: 0,
                    },
                    MockResponse::RecordAck {
                        ack_up_to_offset: 0,
                        delay_ms: 5_000,
                    },
                ],
            )
            .await;
        // Failing stream: non-retryable error poisons the mux.
        mock_server
            .inject_responses(
                TABLE_FAIL,
                vec![
                    MockResponse::CreateStream {
                        stream_id: "stream_fail".to_string(),
                        delay_ms: 0,
                    },
                    MockResponse::Error {
                        status: tonic::Status::permission_denied("boom"),
                        delay_ms: 0,
                    },
                ],
            )
            .await;

        let sdk = create_test_sdk(&server_url).await?;
        let opts = TestOpts {
            flush_timeout_ms: Some(100),
            ..default_options()
        };
        let s1 = create_test_stream(&sdk, TABLE_OK, opts.clone()).await?;
        let s2 = create_test_stream(&sdk, TABLE_FAIL, opts).await?;
        let mut mux = MultiplexedStream::new(vec![s1, s2]);

        // Round-robin: first record lands on the healthy stream and stays
        // unacked, second lands on the failing stream.
        let _stranded = mux.ingest_record(b"stranded".to_vec()).await?;
        let failed = mux.ingest_record(b"failed".to_vec()).await?;

        let result = mux.wait_for_message_id(failed).await;
        assert!(result.is_err(), "Expected error from failed sub-stream");
        assert!(mux.is_closed(), "Expected mux to be poisoned");

        let close_error = mux
            .close()
            .await
            .expect_err("poisoned mux close should preserve the terminal failure");
        assert!(
            matches!(&close_error, ZerobusError::StreamClosedError(status) if status.code() == GrpcCode::PermissionDenied),
            "Expected PermissionDenied to beat the healthy lane timeout, got {close_error:?}"
        );

        let mut unacked: Vec<_> = mux
            .get_unacked_records()
            .await?
            .map(|record| match record {
                databricks_zerobus_ingest_sdk::EncodedRecord::Proto(b) => b,
                other => panic!("Unexpected record type: {:?}", other),
            })
            .collect();
        unacked.sort();
        assert_eq!(
            unacked,
            vec![b"failed".to_vec(), b"stranded".to_vec()],
            "Expected both the failed and the stranded record to be recoverable"
        );

        Ok(())
    }

    #[tokio::test]
    async fn test_flush_surfaces_sub_stream_error() -> Result<(), Box<dyn std::error::Error>> {
        setup_tracing();

        let (mock_server, server_url) = start_mock_server().await?;
        mock_server
            .inject_responses(
                TABLE_FAIL,
                vec![
                    MockResponse::CreateStream {
                        stream_id: "s1".to_string(),
                        delay_ms: 0,
                    },
                    // Accept ingest but then error — flush will fail
                    MockResponse::Error {
                        status: tonic::Status::permission_denied("fail"),
                        delay_ms: 0,
                    },
                ],
            )
            .await;

        let sdk = create_test_sdk(&server_url).await?;
        let s1 = create_test_stream(&sdk, TABLE_FAIL, default_options()).await?;
        let mux = MultiplexedStream::new(vec![s1]);

        // Ingest queues successfully
        let _ = mux.ingest_record(b"data".to_vec()).await?;

        // Flush should fail because the sub-stream errors
        let result = mux.flush().await;
        assert!(result.is_err(), "Expected flush to fail");

        Ok(())
    }

    #[tokio::test]
    async fn test_concurrent_ingest_waiting_for_capacity_fails_after_mux_poison(
    ) -> Result<(), Box<dyn std::error::Error>> {
        setup_tracing();
        info!("Starting test_concurrent_ingest_waiting_for_capacity_fails_after_mux_poison");

        let (mock_server, server_url) = start_mock_server().await?;
        let first_ack = Arc::new(MockResponseGate::new());
        mock_server
            .inject_responses(
                TABLE_FAIL,
                vec![
                    MockResponse::CreateStream {
                        stream_id: "poisoned".to_string(),
                        delay_ms: 0,
                    },
                    MockResponse::GatedRecordAck {
                        ack_up_to_offset: 0,
                        gate: Arc::clone(&first_ack),
                    },
                    MockResponse::Error {
                        status: tonic::Status::permission_denied("sub-stream failure"),
                        delay_ms: 0,
                    },
                ],
            )
            .await;

        let sdk = create_test_sdk(&server_url).await?;
        let opts = TestOpts {
            max_inflight_requests: 1,
            ..default_options()
        };
        let stream = create_test_stream(&sdk, TABLE_FAIL, opts).await?;
        let mux = MultiplexedStream::new(vec![stream]);

        let first = mux.ingest_record(b"fills-capacity".to_vec()).await?;
        assert_eq!(first.stream_index(), 0);
        assert_eq!(first.sub_offset(), 0);

        const WAITERS: usize = 15;
        let mut waiters = (0..WAITERS)
            .map(|i| Box::pin(mux.ingest_record(format!("record-{i}").into_bytes())))
            .collect::<Vec<_>>();

        for waiter in &mut waiters {
            assert!(
                matches!(poll!(waiter.as_mut()), Poll::Pending),
                "Expected every concurrent ingest to wait for capacity"
            );
        }

        // Cross the one-second diagnostic timeout, then poll in reverse. A
        // cancelled-and-recreated semaphore acquisition would requeue in this
        // reverse order; a persistent acquisition retains waiter 0 at the
        // front of the original FIFO queue.
        tokio::time::pause();
        tokio::time::advance(Duration::from_secs(2)).await;
        for waiter in waiters.iter_mut().rev() {
            assert!(
                matches!(poll!(waiter.as_mut()), Poll::Pending),
                "Expected every concurrent ingest to remain blocked across the diagnostic timeout"
            );
        }
        tokio::time::resume();

        first_ack.release();
        let results =
            tokio::time::timeout(Duration::from_secs(5), futures::future::join_all(waiters))
                .await
                .expect("ingest tasks should finish after mux poison");

        let mut successes = Vec::new();
        let mut errors = 0;
        for (waiter_index, result) in results.into_iter().enumerate() {
            match result {
                Ok(message_id) => successes.push((waiter_index, message_id)),
                Err(ZerobusError::StreamClosedError(status))
                    if status.code() == GrpcCode::PermissionDenied =>
                {
                    errors += 1
                }
                Err(e) => panic!("unexpected ingest error: {e:?}"),
            }
        }

        assert_eq!(
            successes.len(),
            1,
            "Only one waiter should be admitted before poison"
        );
        assert_eq!(successes[0].0, 0, "The oldest waiter must win the permit");
        assert_eq!(successes[0].1.stream_index(), 0);
        assert_eq!(successes[0].1.sub_offset(), 1);
        assert_eq!(errors, WAITERS - 1);
        assert!(mux.is_closed(), "Mux should report the failed sub-stream");
        let error = mux
            .ingest_record(b"after-poison".to_vec())
            .await
            .expect_err("ingest after poison must return the stored lane failure");
        assert!(
            matches!(&error, ZerobusError::StreamClosedError(status) if status.code() == GrpcCode::PermissionDenied),
            "Expected stored PermissionDenied after capacity-wait failure, got {error:?}"
        );
        assert_eq!(mock_server.get_write_count().await, 2);

        Ok(())
    }

    #[tokio::test]
    async fn test_ingest_times_out_when_capacity_never_recovers(
    ) -> Result<(), Box<dyn std::error::Error>> {
        setup_tracing();

        let (mock_server, server_url) = start_mock_server().await?;
        let stalled_ack = Arc::new(MockResponseGate::new());
        mock_server
            .inject_responses(
                TABLE_OK,
                vec![
                    MockResponse::CreateStream {
                        stream_id: "stalled".to_string(),
                        delay_ms: 0,
                    },
                    MockResponse::GatedRecordAck {
                        ack_up_to_offset: 0,
                        gate: Arc::clone(&stalled_ack),
                    },
                ],
            )
            .await;

        let sdk = create_test_sdk(&server_url).await?;
        let stream = create_test_stream(
            &sdk,
            TABLE_OK,
            TestOpts {
                max_inflight_requests: 1,
                flush_timeout_ms: None,
            },
        )
        .await?;
        let mux = MultiplexedStream::new(vec![stream]);

        mux.ingest_record(b"fills-capacity".to_vec()).await?;
        let mut timed_ingest = Box::pin(mux.ingest_record(b"times-out".to_vec()));
        assert!(
            matches!(poll!(&mut timed_ingest), Poll::Pending),
            "Expected ingest to wait while the first acknowledgment is gated"
        );

        tokio::time::pause();
        tokio::time::advance(Duration::from_secs(31)).await;
        let result = timed_ingest.await;
        tokio::time::resume();
        stalled_ack.release();

        let message = match result {
            Err(ZerobusError::ConnectionTimeout(message)) => message,
            other => panic!("expected capacity timeout, got {other:?}"),
        };
        assert!(message.contains("sub-stream 0"), "{message}");
        assert!(message.contains(TABLE_OK), "{message}");
        assert!(
            message.contains("configured timeout: 30000 ms"),
            "{message}"
        );
        assert!(message.contains("max_inflight_requests: 1"), "{message}");
        assert!(
            !mux.is_closed(),
            "capacity timeout should not poison the mux"
        );

        Ok(())
    }

    #[tokio::test]
    async fn test_is_closed_when_sub_stream_closes() -> Result<(), Box<dyn std::error::Error>> {
        setup_tracing();

        let (mock_server, server_url) = start_mock_server().await?;
        mock_server
            .inject_responses(
                TABLE_FAIL,
                vec![
                    MockResponse::CreateStream {
                        stream_id: "s1".to_string(),
                        delay_ms: 0,
                    },
                    MockResponse::RecordAck {
                        ack_up_to_offset: 0,
                        delay_ms: 0,
                    },
                ],
            )
            .await;

        let sdk = create_test_sdk(&server_url).await?;
        let s1 = create_test_stream(&sdk, TABLE_FAIL, default_options()).await?;
        let mut mux = MultiplexedStream::new(vec![s1]);

        assert!(!mux.is_closed());

        let offset = mux.ingest_record(b"data".to_vec()).await?;
        mux.wait_for_message_id(offset).await?;
        mux.close().await?;

        assert!(mux.is_closed());

        Ok(())
    }
}

mod offset_mapping_tests {
    use super::*;

    const TABLE: &str = "offset.schema.table";

    #[tokio::test]
    async fn test_wait_for_unknown_message_id_returns_error(
    ) -> Result<(), Box<dyn std::error::Error>> {
        setup_tracing();

        let (mock_server, server_url) = start_mock_server().await?;
        mock_server
            .inject_responses(
                TABLE,
                vec![MockResponse::CreateStream {
                    stream_id: "s1".to_string(),
                    delay_ms: 0,
                }],
            )
            .await;

        let sdk = create_test_sdk(&server_url).await?;
        let stream = create_test_stream(&sdk, TABLE, default_options()).await?;
        let mux = MultiplexedStream::new(vec![stream]);

        // Construct a message id pointing to a non-existent stream (index 63)
        let bad_id = MessageId::from_raw(63i64 << (64 - 6));
        let result = mux.wait_for_message_id(bad_id).await;
        assert!(result.is_err());
        assert!(matches!(
            result.unwrap_err(),
            ZerobusError::InvalidArgument(msg) if msg.contains("63")
        ));

        Ok(())
    }

    #[tokio::test]
    async fn test_wait_for_message_id_maps_correctly() -> Result<(), Box<dyn std::error::Error>> {
        setup_tracing();
        info!("Starting test_wait_for_message_id_maps_correctly");

        let (mock_server, server_url) = start_mock_server().await?;
        mock_server
            .inject_responses(
                TABLE,
                vec![
                    MockResponse::CreateStream {
                        stream_id: "s1".to_string(),
                        delay_ms: 0,
                    },
                    MockResponse::RecordAck {
                        ack_up_to_offset: 0,
                        delay_ms: 0,
                    },
                    MockResponse::RecordAck {
                        ack_up_to_offset: 1,
                        delay_ms: 0,
                    },
                    MockResponse::RecordAck {
                        ack_up_to_offset: 2,
                        delay_ms: 0,
                    },
                ],
            )
            .await;

        let sdk = create_test_sdk(&server_url).await?;
        let stream = create_test_stream(&sdk, TABLE, default_options()).await?;
        let mux = MultiplexedStream::new(vec![stream]);

        let o0 = mux.ingest_record(b"a".to_vec()).await?;
        let o1 = mux.ingest_record(b"b".to_vec()).await?;
        let o2 = mux.ingest_record(b"c".to_vec()).await?;

        mux.wait_for_message_id(o0).await?;
        mux.wait_for_message_id(o1).await?;
        mux.wait_for_message_id(o2).await?;

        assert_eq!(mock_server.get_write_count().await, 3);

        Ok(())
    }
}
