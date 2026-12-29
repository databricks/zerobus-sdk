use super::*;
use databricks_zerobus_ingest_sdk::{EncodedRecord, NoTlsConfig, ZerobusSdk};
use prost_types::{field_descriptor_proto, DescriptorProto, FieldDescriptorProto};

use zerobus_test_support::grpc::{start_mock_server, MockResponse, MockResponseGate};

#[tokio::test]
async fn close_keeps_unacked_proto_records_available_for_java_recovery(
) -> Result<(), Box<dyn std::error::Error>> {
    const TABLE_NAME: &str = "test_catalog.test_schema.test_table";

    let (mock_server, server_url) = start_mock_server().await?;
    mock_server
        .inject_responses(
            TABLE_NAME,
            vec![
                MockResponse::CreateStream {
                    stream_id: "proto-stream".to_string(),
                    delay_ms: 0,
                },
                MockResponse::Error {
                    status: tonic::Status::invalid_argument("permanent failure"),
                    delay_ms: 50,
                },
            ],
        )
        .await;

    let sdk = ZerobusSdk::builder()
        .endpoint(server_url)
        .unity_catalog_url("https://mock-uc.com")
        .tls_config(Arc::new(NoTlsConfig))
        .build()?;
    let stream = sdk
        .stream_builder()
        .table(TABLE_NAME)
        .no_auth()
        .compiled_proto(DescriptorProto {
            name: Some("TestMessage".to_string()),
            field: vec![
                FieldDescriptorProto {
                    name: Some("id".to_string()),
                    number: Some(1),
                    r#type: Some(field_descriptor_proto::Type::Int64 as i32),
                    ..Default::default()
                },
                FieldDescriptorProto {
                    name: Some("message".to_string()),
                    number: Some(2),
                    r#type: Some(field_descriptor_proto::Type::String as i32),
                    ..Default::default()
                },
            ],
            ..Default::default()
        })
        .recovery(false)
        .build()
        .await?;
    let record = vec![
        0x08, 0x01, 0x12, 0x07, b'u', b'n', b'a', b'c', b'k', b'e', b'd',
    ];

    stream.ingest_record_offset(record.clone()).await?;

    let handle = NativeStreamHandle::new(
        stream,
        databricks_zerobus_ingest_sdk::RecordType::Proto,
        String::new(),
        String::new(),
    );
    assert!(close_native_stream(&handle).await.is_err());

    let guard = handle.stream.read().await;
    let closed_stream = guard
        .as_ref()
        .expect("native close must retain the Rust stream until Java retrieves unacked data");
    let unacked: Vec<_> = closed_stream.get_unacked_records().await?.collect();
    assert_eq!(unacked.len(), 1);
    assert!(matches!(&unacked[0], EncodedRecord::Proto(payload) if payload == &record));

    Ok(())
}

/// Builds a proto stream against the mock server and returns what `terminal_cause` reports.
/// With `inject`, the stream is failed with that status first; without, it stays open.
async fn terminal_cause_for(
    inject: Option<tonic::Status>,
) -> Result<Option<databricks_zerobus_ingest_sdk::ZerobusError>, Box<dyn std::error::Error>> {
    const TABLE_NAME: &str = "test_catalog.test_schema.test_table";
    let (mock_server, server_url) = start_mock_server().await?;
    let mut responses = vec![MockResponse::CreateStream {
        stream_id: "s".to_string(),
        delay_ms: 0,
    }];
    if let Some(status) = inject.clone() {
        responses.push(MockResponse::Error {
            status,
            delay_ms: 10,
        });
    }
    mock_server.inject_responses(TABLE_NAME, responses).await;

    let sdk = ZerobusSdk::builder()
        .endpoint(server_url)
        .unity_catalog_url("https://mock-uc.com")
        .tls_config(Arc::new(NoTlsConfig))
        .build()?;
    let stream = sdk
        .stream_builder()
        .table(TABLE_NAME)
        .no_auth()
        .compiled_proto(DescriptorProto {
            name: Some("TestMessage".to_string()),
            field: vec![FieldDescriptorProto {
                name: Some("id".to_string()),
                number: Some(1),
                r#type: Some(field_descriptor_proto::Type::Int64 as i32),
                ..Default::default()
            }],
            ..Default::default()
        })
        .recovery(false)
        .build()
        .await?;

    if inject.is_some() {
        stream.ingest_record_offset(vec![0x08, 0x01]).await?;
        // Drive the failure so is_closed is set before reading the cause.
        let _ = stream.flush().await;
    }

    let handle = NativeStreamHandle::new(
        stream,
        databricks_zerobus_ingest_sdk::RecordType::Proto,
        String::new(),
        String::new(),
    );
    let cause = terminal_cause(&handle).await;
    drop(mock_server);
    Ok(cause)
}

#[tokio::test]
async fn terminal_cause_reports_a_terminal_failure_as_non_retryable(
) -> Result<(), Box<dyn std::error::Error>> {
    let cause = terminal_cause_for(Some(tonic::Status::invalid_argument("bad record"))).await?;
    assert!(!cause
        .expect("a cause once the stream has failed")
        .is_retryable());
    Ok(())
}

#[tokio::test]
async fn terminal_cause_reports_a_transient_failure_as_retryable(
) -> Result<(), Box<dyn std::error::Error>> {
    let cause = terminal_cause_for(Some(tonic::Status::unavailable("connection dropped"))).await?;
    assert!(cause
        .expect("a cause once the stream has failed")
        .is_retryable());
    Ok(())
}

#[tokio::test]
async fn terminal_cause_is_none_for_an_open_stream() -> Result<(), Box<dyn std::error::Error>> {
    assert!(terminal_cause_for(None).await?.is_none());
    Ok(())
}

#[test]
fn encoded_record_from_maps_record_types() {
    use databricks_zerobus_ingest_sdk::RecordType;

    // Proto: bytes pass through.
    assert!(matches!(
        encoded_record_from(RecordType::Proto, vec![1, 2, 3]),
        Ok(EncodedRecord::Proto(b)) if b == vec![1, 2, 3]
    ));

    // JSON: valid UTF-8 becomes a Json string; invalid UTF-8 is an error.
    assert!(matches!(
        encoded_record_from(RecordType::Json, b"{}".to_vec()),
        Ok(EncodedRecord::Json(s)) if s == "{}"
    ));
    assert!(encoded_record_from(RecordType::Json, vec![0xff, 0xfe]).is_err());

    // Avro: bytes pass through when the feature is enabled.
    #[cfg(feature = "avro")]
    assert!(matches!(
        encoded_record_from(RecordType::Avro, vec![9]),
        Ok(EncodedRecord::Avro(b)) if b == vec![9]
    ));
}

#[tokio::test]
async fn is_closed_does_not_wait_for_stream_locks() -> Result<(), Box<dyn std::error::Error>> {
    const TABLE: &str = "test_catalog.test_schema.test_table";
    let (server, endpoint) = start_mock_server().await?;
    server
        .inject_responses(
            TABLE,
            vec![MockResponse::CreateStream {
                stream_id: "s".into(),
                delay_ms: 0,
            }],
        )
        .await;
    let sdk = ZerobusSdk::builder()
        .endpoint(endpoint)
        .unity_catalog_url("https://mock-uc.com")
        .tls_config(Arc::new(NoTlsConfig))
        .build()?;
    let stream = sdk
        .stream_builder()
        .table(TABLE)
        .no_auth()
        .json()
        .build()
        .await?;
    let handle = NativeStreamHandle::new(stream, RecordType::Json, String::new(), String::new());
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
    close_native_stream(&handle).await?;
    assert!(handle.is_closed());
    *handle.stream.write().await = None;
    {
        let _read = handle.stream.read().await;
        assert!(handle.is_closed());
    }
    Ok(())
}

#[test]
fn legacy_ingest_rejects_callback_scope() {
    let scope = crate::runtime::CallbackScope::enter();
    let payload = std::panic::catch_unwind(|| {
        let stream = RwLock::new(None);
        enqueue_legacy_record(&stream, EncodedRecord::Json("{}".to_string()))
    })
    .unwrap_err();
    assert!(payload.is::<crate::runtime::BlockingCallInCallback>());
    drop(scope);
}

#[tokio::test]
async fn legacy_ingest_queues_before_flush_without_waiting_for_previous_ack(
) -> Result<(), Box<dyn std::error::Error>> {
    use std::future::Future;
    use std::task::Poll;

    const TABLE: &str = "test_catalog.test_schema.test_table";
    crate::runtime::init_runtime();
    let (server, endpoint) = start_mock_server().await?;
    let gate = Arc::new(MockResponseGate::new());
    server
        .inject_responses(
            TABLE,
            vec![
                MockResponse::CreateStream {
                    stream_id: "s".into(),
                    delay_ms: 0,
                },
                MockResponse::GatedRecordAck {
                    ack_up_to_offset: 0,
                    gate: gate.clone(),
                },
                MockResponse::RecordAck {
                    ack_up_to_offset: 1,
                    delay_ms: 0,
                },
            ],
        )
        .await;
    let sdk = ZerobusSdk::builder()
        .endpoint(endpoint)
        .unity_catalog_url("https://mock-uc.com")
        .tls_config(Arc::new(NoTlsConfig))
        .build()?;
    let stream = sdk
        .stream_builder()
        .table(TABLE)
        .no_auth()
        .json()
        .build()
        .await?;
    let handle = NativeStreamHandle::new(stream, RecordType::Json, String::new(), String::new());

    for offset in 0..2 {
        let stream = handle.stream.clone();
        let result = tokio::task::spawn_blocking(move || {
            enqueue_legacy_record(&stream, EncodedRecord::Json("{}".to_string()))
        })
        .await??;
        assert_eq!(result, offset);
        if offset == 0 {
            gate.wait_until_entered().await;
        }
    }
    let guard = handle.stream.read().await;
    let mut flush = Box::pin(guard.as_ref().unwrap().flush());
    std::future::poll_fn(|cx| {
        assert!(flush.as_mut().poll(cx).is_pending());
        Poll::Ready(())
    })
    .await;
    gate.release();
    flush.await?;
    drop(guard);
    close_native_stream(&handle).await?;
    Ok(())
}
