use std::sync::Arc;

use arrow_array::{Int64Array, RecordBatch};
use databricks_zerobus_ingest_sdk::{MessageId, NoTlsConfig, ZerobusError, ZerobusSdk};

use crate::scripted::{start_mock_flight_server, MockFlightResponse};
use crate::utils::{
    create_test_arrow_schema, create_test_record_batch, record_batch_to_ipc_bytes,
    BinaryHeadersProvider, TestHeadersProvider,
};

const TABLE: &str = "catalog.schema.arrow_mux";

fn sdk(endpoint: String) -> ZerobusSdk {
    ZerobusSdk::builder()
        .endpoint(endpoint)
        .unity_catalog_url("https://mock-uc.com")
        .tls_config(Arc::new(NoTlsConfig))
        .build()
        .unwrap()
}

fn batch(ids: &[i64]) -> RecordBatch {
    create_test_record_batch(
        create_test_arrow_schema(),
        ids.to_vec(),
        vec![Some("row"); ids.len()],
    )
}

fn builder(sdk: &ZerobusSdk) -> databricks_zerobus_ingest_sdk::StreamBuilder<'_> {
    sdk.stream_builder()
        .table(TABLE)
        .headers_provider(Arc::new(TestHeadersProvider::default()))
        .arrow(create_test_arrow_schema())
        .flush_timeout_ms(2_000)
}

/// An idle Arrow mux without recovery closes cleanly. The Arrow mux was not affected by
/// #1125 (it closes through other code); this checks `close()` parity over a few rounds.
#[tokio::test]
async fn idle_close_without_recovery_succeeds_repeatedly() {
    let (_server, endpoint) = start_mock_flight_server().await.unwrap();
    let sdk = sdk(endpoint);
    for attempt in 0..3 {
        let mut mux = builder(&sdk)
            .recovery(false)
            .multiplexed(2)
            .build_arrow()
            .await
            .unwrap();
        let result = mux.close().await;
        assert!(result.is_ok(), "close {attempt}: {result:?}");
    }
}

#[tokio::test]
async fn round_robin_ipc_message_ids() {
    let (server, endpoint) = start_mock_flight_server().await.unwrap();
    let sdk = sdk(endpoint);
    let mut mux = builder(&sdk).multiplexed(2).build_arrow().await.unwrap();
    let mut messages = Vec::new();
    for i in 0..6 {
        let data = batch(&[i * 2, i * 2 + 1]);
        let id = if i % 2 == 0 {
            mux.ingest_batch(data).await.unwrap()
        } else {
            mux.ingest_ipc_batch(record_batch_to_ipc_bytes(&data))
                .await
                .unwrap()
        };
        assert_eq!(id.stream_index(), i as usize % 2);
        assert_eq!(id.sub_offset(), i / 2);
        assert_eq!(MessageId::from_raw(id.raw()), id);
        messages.push(id);
    }
    mux.flush().await.unwrap();
    // Verify handles after the pipelined ingestion and flush have completed.
    for id in messages {
        mux.wait_for_message_id(id).await.unwrap();
    }
    let invalid_lane = MessageId::from_raw((63_u64 << 58) as i64);
    assert!(matches!(
        mux.wait_for_message_id(invalid_lane).await,
        Err(ZerobusError::InvalidArgument(_))
    ));
    mux.close().await.unwrap();
    mux.close().await.unwrap();
    assert!(mux.is_closed());
    assert!(matches!(
        mux.ingest_batch(batch(&[99])).await,
        Err(ZerobusError::InvalidStateError(message))
            if message == "MultiplexedArrowStream is closed"
    ));
    assert!(mux.get_unacked_batches().await.unwrap().is_empty());
    assert_eq!(server.connection_count(), 2);
    assert_eq!(server.get_total_records_received().await, 12);
}

#[tokio::test]
async fn invalid_batches_do_not_poison_or_consume_lane_offsets() {
    let (_, endpoint) = start_mock_flight_server().await.unwrap();
    let sdk = sdk(endpoint);
    let mut mux = builder(&sdk).multiplexed(2).build_arrow().await.unwrap();
    assert!(matches!(
        mux.ingest_batch(batch(&[])).await,
        Err(ZerobusError::InvalidArgument(_))
    ));
    assert!(matches!(
        mux.ingest_ipc_batch(vec![1, 2, 3].into()).await,
        Err(ZerobusError::InvalidArgument(_))
    ));
    assert!(matches!(
        mux.ingest_ipc_batch(record_batch_to_ipc_bytes(&batch(&[])))
            .await,
        Err(ZerobusError::InvalidArgument(message)) if message.contains("zero rows")
    ));
    let wrong = RecordBatch::try_from_iter(vec![(
        "different",
        Arc::new(Int64Array::from(vec![1])) as arrow_array::ArrayRef,
    )])
    .unwrap();
    assert!(matches!(
        mux.ingest_batch(wrong).await,
        Err(ZerobusError::InvalidArgument(_))
    ));
    for _ in 0..2 {
        assert_eq!(mux.ingest_batch(batch(&[1])).await.unwrap().sub_offset(), 0);
    }
    assert!(!mux.is_closed());
    mux.flush().await.unwrap();
    mux.close().await.unwrap();
}

#[tokio::test]
async fn mux_ingest_preserves_terminal_transport_status() {
    for (status, expected_code, retryable) in [
        (
            tonic::Status::unavailable("transport unavailable"),
            databricks_zerobus_ingest_sdk::GrpcCode::Unavailable,
            true,
        ),
        (
            tonic::Status::permission_denied("access denied"),
            databricks_zerobus_ingest_sdk::GrpcCode::PermissionDenied,
            false,
        ),
    ] {
        let expected_message = status.message().to_string();
        let (server, endpoint) = start_mock_flight_server().await.unwrap();
        server
            .inject_responses(
                TABLE,
                vec![MockFlightResponse::Error {
                    status,
                    delay_ms: 0,
                }],
            )
            .await;
        let sdk = sdk(endpoint);
        let mut mux = builder(&sdk)
            .recovery(false)
            .multiplexed(2)
            .build_arrow()
            .await
            .unwrap();
        mux.ingest_batch(batch(&[1])).await.unwrap();
        let error = tokio::time::timeout(std::time::Duration::from_secs(5), mux.flush())
            .await
            .unwrap()
            .unwrap_err();
        assert_eq!(error.is_retryable(), retryable);
        let batch = batch(&[2]);
        let errors = [
            mux.ingest_batch(batch.clone()).await.unwrap_err(),
            mux.ingest_ipc_batch(record_batch_to_ipc_bytes(&batch))
                .await
                .unwrap_err(),
        ];
        for error in errors {
            assert_eq!(error.is_retryable(), retryable);
            assert!(matches!(error, ZerobusError::StreamClosedError(status)
                if status.code() == expected_code && status.message() == expected_message));
        }
        let _ = mux.close().await;
    }
}

#[tokio::test]
async fn standalone_reserved_ingest_rejects_before_close_finalization() {
    let (_, endpoint) = start_mock_flight_server().await.unwrap();
    let sdk = sdk(endpoint);
    let stream = Arc::new(builder(&sdk).build_arrow().await.unwrap());
    let (ingest_reached, release_ingest) = stream.arm_ingest_admission_barrier().await;
    let (close_reached, release_close) = stream.arm_close_finalize_barrier().await;
    let ingest = {
        let stream = stream.clone();
        tokio::spawn(async move { stream.ingest_batch(batch(&[1])).await })
    };
    ingest_reached.notified().await;
    let close = {
        let stream = stream.clone();
        tokio::spawn(async move { stream.close_concurrently_for_test().await })
    };
    close_reached.notified().await;
    release_ingest.notify_one();
    let error = crate::utils::run_with_paused_time_watchdog(ingest)
        .await
        .unwrap()
        .unwrap_err();
    assert!(!error.is_retryable());
    assert!(
        matches!(error, ZerobusError::InvalidStateError(message) if message == "Stream is closed")
    );
    assert!(
        !close.is_finished(),
        "ingest must not wait for the parked finalizer"
    );
    release_close.notify_one();
    close.await.unwrap().unwrap();
    assert!(stream.get_unacked_batches().await.unwrap().is_empty());
}

#[tokio::test]
async fn standalone_capacity_wait_rejects_when_close_starts() {
    let (server, endpoint) = start_mock_flight_server().await.unwrap();
    server
        .inject_responses(
            TABLE,
            vec![crate::scripted::MockFlightResponse::HoldResponseAfterRequestEof],
        )
        .await;
    let sdk = sdk(endpoint);
    let stream = builder(&sdk)
        .max_inflight_batches(1)
        .build_arrow()
        .await
        .unwrap();
    tokio::time::pause();
    stream.ingest_batch(batch(&[1])).await.unwrap();
    let ingest = stream.ingest_batch(batch(&[2]));
    let close = stream.close_concurrently_for_test();
    tokio::pin!(ingest, close);
    assert!(futures::poll!(&mut ingest).is_pending());
    assert!(futures::poll!(&mut close).is_pending());
    match futures::poll!(&mut ingest) {
        std::task::Poll::Ready(Err(error)) => {
            assert!(!error.is_retryable());
            assert!(
                matches!(error, ZerobusError::InvalidStateError(message) if message == "Stream is closed")
            );
        }
        other => panic!("capacity waiter must reject without awaiting finalization: {other:?}"),
    }
    assert!(close.await.is_err());
    let retained = stream.get_unacked_batches().await.unwrap();
    assert_eq!(retained.len(), 1);
    assert_eq!(retained[0].num_rows(), 1);
}

#[tokio::test]
async fn grpc_compression_applies_to_every_lane_without_ipc_compression() {
    let (server, endpoint) = start_mock_flight_server().await.unwrap();
    let sdk = sdk(endpoint);
    let mut mux = builder(&sdk)
        .compression(databricks_zerobus_ingest_sdk::ArrowCompression::GrpcZstd)
        .multiplexed(2)
        .build_arrow()
        .await
        .unwrap();
    for i in 0..4 {
        mux.ingest_batch(batch(&[i])).await.unwrap();
    }
    mux.flush().await.unwrap();
    mux.close().await.unwrap();

    assert_eq!(server.connection_count(), 2);
    assert_eq!(server.get_total_records_received().await, 4);
    let encodings = server.get_grpc_encodings().await;
    assert_eq!(encodings.len(), 2);
    assert!(encodings.iter().all(|e| e.as_deref() == Some("zstd")));
    assert_eq!(server.get_zstd_compressed_record_batch_count().await, 0);
}

#[tokio::test]
async fn binary_header_reaches_server_decoded() {
    let (server, endpoint) = start_mock_flight_server().await.unwrap();
    let sdk = sdk(endpoint);
    let mut stream = sdk
        .stream_builder()
        .table(TABLE)
        .headers_provider(Arc::new(BinaryHeadersProvider("AP8NCg==")))
        .arrow(create_test_arrow_schema())
        .flush_timeout_ms(2_000)
        .build_arrow()
        .await
        .unwrap();
    stream.ingest_batch(batch(&[1])).await.unwrap();
    stream.flush().await.unwrap();
    stream.close().await.unwrap();
    assert_eq!(
        server.get_test_bin_headers().await,
        vec![Some(b"\0\xff\r\n".to_vec())]
    );
}

#[tokio::test]
async fn mux_build_applies_shared_settings() {
    let (server, endpoint) = start_mock_flight_server().await.unwrap();
    server
        .inject_responses(
            TABLE,
            vec![MockFlightResponse::FailSetup {
                status: tonic::Status::unavailable("restarting"),
            }],
        )
        .await;
    let sdk = sdk(endpoint);

    let result = builder(&sdk)
        .recovery(false)
        .multiplexed(1)
        .build_arrow()
        .await;

    assert!(result.is_err(), "a failed setup must not be retried");
    assert_eq!(server.connection_count(), 1);
}

#[tokio::test]
async fn mux_wide_max_inflight_batches_is_checked_per_lane() {
    let (server, endpoint) = start_mock_flight_server().await.unwrap();
    let sdk = sdk(endpoint);
    // usize::MAX / 8 is exactly the per-stream maximum, so every lane opens.
    let mut mux = builder(&sdk)
        .max_inflight_batches(usize::MAX)
        .multiplexed(8)
        .build_arrow()
        .await
        .unwrap();
    mux.ingest_batch(batch(&[1])).await.unwrap();
    mux.flush().await.unwrap();
    mux.close().await.unwrap();
    assert_eq!(server.connection_count(), 8);
}
