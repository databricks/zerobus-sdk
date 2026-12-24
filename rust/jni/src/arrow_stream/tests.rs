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

#[tokio::test]
async fn stats_reader_reports_the_ack_before_and_after_close(
) -> Result<(), Box<dyn std::error::Error>> {
    const TABLE_NAME: &str = "test_catalog.test_schema.test_table";

    let (mock_server, server_url) = start_mock_flight_server().await?;
    mock_server
        .inject_responses(
            TABLE_NAME,
            vec![MockFlightResponse::BatchAck {
                ack_up_to_offset: 0,
                delay_ms: 0,
                ack_up_to_records: 2,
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
            Arc::new(Int64Array::from(vec![1, 2])),
            Arc::new(StringArray::from(vec![Some("a"), Some("b")])),
        ],
    )?;
    let offset = stream.ingest_batch(batch).await?;
    stream.wait_for_offset(offset).await?;

    let handle = NativeArrowStreamHandle::new(stream, String::new(), String::new());
    let open = handle.stats.stats();
    assert_eq!(open.records_in_flight, 0);
    assert_eq!(open.last_acked_offset, Some(offset));
    assert!(open.last_error.is_none(), "{:?}", open.last_error);

    close_native_stream(&handle).await?;
    let closed = handle.stats.stats();
    assert_eq!(closed.records_in_flight, 0);
    assert_eq!(closed.last_acked_offset, Some(offset));
    assert_eq!(closed.reconnects, 0);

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
