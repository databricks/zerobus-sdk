use super::*;
use databricks_zerobus_ingest_sdk::{NoTlsConfig, ZerobusSdk};

use zerobus_test_support::grpc::start_mock_server;

const TABLE_NAME: &str = "test_catalog.test_schema.test_table";

fn sdk(endpoint: String) -> ZerobusSdk {
    ZerobusSdk::builder()
        .endpoint(endpoint)
        .unity_catalog_url("https://mock-uc.com")
        .tls_config(Arc::new(NoTlsConfig))
        .build()
        .expect("build SDK")
}

fn options_without_recovery() -> ExtractedStreamOptions {
    ExtractedStreamOptions {
        max_inflight_requests: 1_000_000,
        recovery: false,
        recovery_timeout_ms: 15_000,
        recovery_backoff_ms: 2_000,
        recovery_retries: 4,
        create_retries: None,
        server_lack_of_ack_timeout_ms: 60_000,
        flush_timeout_ms: 300_000,
        ack_callback: None,
    }
}

#[tokio::test]
async fn build_captures_stream_id_and_resume_captures_watermark() {
    let (server, endpoint) = start_mock_server().await.expect("start mock");
    let sdk = sdk(endpoint);

    let handle = open_persistent_stream(
        sdk.persistent_stream_builder().table(TABLE_NAME).no_auth(),
        RecordType::Json as jint,
        None,
        Some(options_without_recovery()),
        None,
    )
    .await
    .expect("create persistent stream");
    assert!(!handle.stream_id.is_empty());
    assert_eq!(
        handle.resume_watermark, None,
        "a new stream has no watermark"
    );
    assert_eq!(handle.record_type, RecordType::Json);

    {
        let stream = handle.stream.read().await;
        for i in 0..2 {
            stream
                .ingest_record_offset(EncodedRecord::Json(format!(r#"{{"id":{}}}"#, i)))
                .await
                .expect("ingest");
        }
        stream.flush().await.expect("flush");
    }
    handle.stream.write().await.close().await.expect("close");
    assert_eq!(
        server.persistent_committed_offset(&handle.stream_id).await,
        Some(1)
    );

    let resumed = open_persistent_stream(
        sdk.persistent_stream_builder().table(TABLE_NAME).no_auth(),
        RecordType::Json as jint,
        None,
        Some(options_without_recovery()),
        Some(handle.stream_id.clone()),
    )
    .await
    .expect("resume persistent stream");
    assert_eq!(resumed.stream_id, handle.stream_id);
    assert_eq!(resumed.resume_watermark, Some(1));

    {
        let stream = resumed.stream.read().await;
        let offset = stream
            .ingest_record_offset(EncodedRecord::Json(r#"{"id":2}"#.to_string()))
            .await
            .expect("ingest after resume");
        assert_eq!(offset, 2, "offsets continue after the watermark");
        stream.flush().await.expect("flush resumed stream");
    }
    resumed
        .stream
        .write()
        .await
        .close()
        .await
        .expect("close resumed stream");
}

#[tokio::test]
async fn proto_requires_a_descriptor() {
    let (_server, endpoint) = start_mock_server().await.expect("start mock");
    let sdk = sdk(endpoint);

    let result = open_persistent_stream(
        sdk.persistent_stream_builder().table(TABLE_NAME).no_auth(),
        RecordType::Proto as jint,
        None,
        None,
        None,
    )
    .await;
    assert!(
        matches!(result, Err(ZerobusError::InvalidArgument(ref m)) if m.contains("Proto descriptor is required")),
    );
}

#[tokio::test]
async fn unsupported_format_code_is_rejected() {
    let (_server, endpoint) = start_mock_server().await.expect("start mock");
    let sdk = sdk(endpoint);

    let result = open_persistent_stream(
        sdk.persistent_stream_builder().table(TABLE_NAME).no_auth(),
        99,
        None,
        None,
        None,
    )
    .await;
    assert!(
        matches!(result, Err(ZerobusError::InvalidArgument(ref m)) if m.contains("Unsupported record format code for a persistent stream: 99")),
    );
}

#[tokio::test]
async fn missing_stream_id_fails_the_open() {
    let (server, endpoint) = start_mock_server().await.expect("start mock");
    server.omit_next_persistent_stream_id().await;
    let sdk = sdk(endpoint);

    let result = open_persistent_stream(
        sdk.persistent_stream_builder().table(TABLE_NAME).no_auth(),
        RecordType::Json as jint,
        None,
        Some(options_without_recovery()),
        None,
    )
    .await;
    assert!(result.is_err(), "an open without a stream_id must fail");
}

#[tokio::test]
async fn negative_create_retries_is_rejected_for_build_and_resume() {
    let (_server, endpoint) = start_mock_server().await.expect("start mock");
    let sdk = sdk(endpoint);

    for resume in [None, Some("stream-id".to_string())] {
        let options = ExtractedStreamOptions {
            create_retries: Some(-1),
            ..options_without_recovery()
        };
        let result = open_persistent_stream(
            sdk.persistent_stream_builder().table(TABLE_NAME).no_auth(),
            RecordType::Json as jint,
            None,
            Some(options),
            resume,
        )
        .await;
        assert!(
            matches!(result, Err(ZerobusError::InvalidArgument(ref m)) if m.contains("createRetries must not be negative")),
        );
    }
}

#[tokio::test]
async fn is_closed_does_not_wait_for_stream_locks() {
    let (_server, endpoint) = start_mock_server().await.expect("start mock");
    let sdk = sdk(endpoint);
    let handle = open_persistent_stream(
        sdk.persistent_stream_builder().table(TABLE_NAME).no_auth(),
        RecordType::Json as jint,
        None,
        Some(options_without_recovery()),
        None,
    )
    .await
    .expect("create persistent stream");
    {
        let _callback = crate::runtime::CallbackScope::enter();
        assert!(!handle.is_closed());
    }
    assert!(!handle.is_closed());
    {
        let _read = handle.stream.read().await;
        assert!(!handle.is_closed());
    }
    {
        let _write = handle.stream.write().await;
        assert!(handle.is_closed());
    }
    handle.stream.write().await.close().await.expect("close");
    {
        let _read = handle.stream.read().await;
        assert!(handle.is_closed());
    }
}
