use super::*;
use arrow_array::{Int64Array, RecordBatch, StringArray};
use arrow_schema::{DataType, Field, Schema};
use databricks_zerobus_ingest_sdk::{NoTlsConfig, ZerobusSdk};

use zerobus_test_support::flight::scripted;

use scripted::{start_mock_flight_server, MockFlightResponse};

#[tokio::test]
async fn close_keeps_unacked_batches_available_for_java_recovery(
) -> Result<(), Box<dyn std::error::Error>> {
    const TABLE_NAME: &str = "test_catalog.test_schema.test_table";

    let (mock_server, server_url) = start_mock_flight_server().await?;
    mock_server
        .inject_responses(
            TABLE_NAME,
            vec![MockFlightResponse::Error {
                status: tonic::Status::invalid_argument("permanent failure"),
                delay_ms: 0,
            }],
        )
        .await;

    let sdk = ZerobusSdk::builder()
        .endpoint(server_url)
        .unity_catalog_url("https://mock-uc.com")
        .tls_config(Arc::new(NoTlsConfig))
        .build()?;
    let schema = Arc::new(Schema::new(vec![
        Field::new("id", DataType::Int64, false),
        Field::new("message", DataType::Utf8, true),
    ]));
    let stream = sdk
        .stream_builder()
        .table(TABLE_NAME)
        .no_auth()
        .arrow(Arc::clone(&schema))
        .recovery(false)
        .build_arrow()
        .await?;
    let batch = RecordBatch::try_new(
        schema,
        vec![
            Arc::new(Int64Array::from(vec![1])),
            Arc::new(StringArray::from(vec![Some("unacked")])),
        ],
    )?;

    let offset = stream.ingest_batch(batch).await?;
    assert!(stream.wait_for_offset(offset).await.is_err());

    let handle = NativeArrowStreamHandle::new(stream, String::new(), String::new());
    assert!(close_native_stream(&handle).await.is_err());

    let guard = handle.stream.lock().await;
    let closed_stream = guard
        .as_ref()
        .expect("native close must retain the Rust stream until Java retrieves unacked data");
    let unacked = closed_stream.get_unacked_batches().await?;
    assert_eq!(unacked.len(), 1);

    Ok(())
}

/// Builds an Arrow stream against the mock server and returns what `terminal_cause` reports.
/// With `inject`, the stream is failed with that status first; without, it stays open.
async fn terminal_cause_for(
    inject: Option<tonic::Status>,
) -> Result<Option<databricks_zerobus_ingest_sdk::ZerobusError>, Box<dyn std::error::Error>> {
    const TABLE_NAME: &str = "test_catalog.test_schema.test_table";
    let (mock_server, server_url) = start_mock_flight_server().await?;
    let mut responses = vec![];
    if let Some(status) = inject.clone() {
        responses.push(MockFlightResponse::Error {
            status,
            delay_ms: 0,
        });
    }
    mock_server.inject_responses(TABLE_NAME, responses).await;

    let sdk = ZerobusSdk::builder()
        .endpoint(server_url)
        .unity_catalog_url("https://mock-uc.com")
        .tls_config(Arc::new(NoTlsConfig))
        .build()?;
    let schema = Arc::new(Schema::new(vec![Field::new("id", DataType::Int64, false)]));
    let stream = sdk
        .stream_builder()
        .table(TABLE_NAME)
        .no_auth()
        .arrow(Arc::clone(&schema))
        .recovery(false)
        .build_arrow()
        .await?;

    if inject.is_some() {
        let batch = RecordBatch::try_new(schema, vec![Arc::new(Int64Array::from(vec![1]))])?;
        let offset = stream.ingest_batch(batch).await?;
        // Drive the failure so the stream is closed before reading the cause.
        let _ = stream.wait_for_offset(offset).await;
    }

    let handle = NativeArrowStreamHandle::new(stream, String::new(), String::new());
    let cause = terminal_cause(&handle).await;
    drop(mock_server);
    Ok(cause)
}

#[tokio::test]
async fn terminal_cause_reports_a_terminal_failure_as_non_retryable(
) -> Result<(), Box<dyn std::error::Error>> {
    let cause = terminal_cause_for(Some(tonic::Status::invalid_argument("bad batch"))).await?;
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

fn one_batch_ipc_stream(ids: &[i64]) -> Vec<u8> {
    let schema = Arc::new(Schema::new(vec![Field::new("id", DataType::Int64, false)]));
    let batch = RecordBatch::try_new(
        Arc::clone(&schema),
        vec![Arc::new(Int64Array::from(ids.to_vec()))],
    )
    .unwrap();
    let mut bytes = Vec::new();
    let mut writer = arrow_ipc::writer::StreamWriter::try_new(&mut bytes, &schema).unwrap();
    writer.write(&batch).unwrap();
    writer.finish().unwrap();
    drop(writer);
    bytes
}

#[test]
fn ipc_decode_accepts_one_stream_with_one_batch() {
    let batch = ipc_bytes_to_record_batch(&one_batch_ipc_stream(&[1, 2, 3])).unwrap();
    assert_eq!(batch.num_rows(), 3);
}

#[test]
fn ipc_decode_rejects_a_second_batch_in_the_stream() {
    let schema = Arc::new(Schema::new(vec![Field::new("id", DataType::Int64, false)]));
    let batch = RecordBatch::try_new(
        Arc::clone(&schema),
        vec![Arc::new(Int64Array::from(vec![1]))],
    )
    .unwrap();
    let mut bytes = Vec::new();
    let mut writer = arrow_ipc::writer::StreamWriter::try_new(&mut bytes, &schema).unwrap();
    writer.write(&batch).unwrap();
    writer.write(&batch).unwrap();
    writer.finish().unwrap();
    drop(writer);

    match ipc_bytes_to_record_batch(&bytes) {
        Err(databricks_zerobus_ingest_sdk::ZerobusError::InvalidArgument(message)) => assert_eq!(
            message,
            "Expected exactly one RecordBatch in Arrow IPC data, found multiple"
        ),
        other => panic!("expected InvalidArgument, got {other:?}"),
    }
}

#[test]
fn ipc_decode_rejects_a_second_concatenated_stream() {
    let second = one_batch_ipc_stream(&[4, 5]);
    let mut bytes = one_batch_ipc_stream(&[1, 2, 3]);
    bytes.extend_from_slice(&second);

    match ipc_bytes_to_record_batch(&bytes) {
        Err(databricks_zerobus_ingest_sdk::ZerobusError::InvalidArgument(message)) => assert_eq!(
            message,
            format!(
                "Arrow IPC data has {} bytes of trailing data after its end-of-stream marker",
                second.len()
            )
        ),
        other => panic!("expected InvalidArgument, got {other:?}"),
    }
}
