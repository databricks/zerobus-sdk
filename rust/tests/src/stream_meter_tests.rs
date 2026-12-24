//! A separate test binary isolates the library-wide totals from other tests.
mod utils;

use std::sync::Arc;
use std::time::Duration;

use databricks_zerobus_ingest_sdk::{NoTlsConfig, ZerobusSdk};
use zerobus_ffi::{
    zerobus_enable_stream_metrics, zerobus_stream_metric as metric, ZEROBUS_METRIC_BYTES_ACKED,
    ZEROBUS_METRIC_BYTES_SENT, ZEROBUS_METRIC_ERRORS, ZEROBUS_METRIC_RECONNECTS,
    ZEROBUS_METRIC_RECORDS_ACKED, ZEROBUS_METRIC_RECORDS_IN_FLIGHT, ZEROBUS_METRIC_RECORDS_SENT,
};
use zerobus_test_support::flight::scripted::{start_mock_flight_server, MockFlightResponse};
use zerobus_test_support::grpc::{start_mock_server, MockResponse};

use crate::utils::{create_test_arrow_schema, create_test_record_batch, TestHeadersProvider};

const TABLE: &str = "test_catalog.test_schema.test_table";

#[tokio::test]
async fn counts_logical_rows_and_payload_once_across_replay(
) -> Result<(), Box<dyn std::error::Error>> {
    let (server, url) = start_mock_server().await?;
    server
        .inject_responses(
            TABLE,
            vec![
                MockResponse::CreateStream {
                    stream_id: "meter".into(),
                    delay_ms: 0,
                },
                MockResponse::RecordAck {
                    ack_up_to_offset: 0,
                    delay_ms: 0,
                },
            ],
        )
        .await;
    let sdk = ZerobusSdk::builder()
        .endpoint(url)
        .tls_config(Arc::new(NoTlsConfig))
        .build()?;
    zerobus_enable_stream_metrics();
    let stream = sdk
        .stream_builder()
        .table(TABLE)
        .headers_provider(Arc::new(TestHeadersProvider::default()))
        .json()
        .build()
        .await?;
    stream
        .ingest_records_offset(vec!["{}".to_owned(), "{}".to_owned()])
        .await?;
    stream.flush().await?;
    assert_eq!(metric(ZEROBUS_METRIC_RECORDS_SENT), 2);
    assert_eq!(metric(ZEROBUS_METRIC_RECORDS_ACKED), 2);
    assert_eq!(metric(ZEROBUS_METRIC_BYTES_SENT), 4);
    assert_eq!(metric(ZEROBUS_METRIC_BYTES_ACKED), 4);
    assert_eq!(metric(ZEROBUS_METRIC_RECORDS_IN_FLIGHT), 0);
    assert_eq!(metric(ZEROBUS_METRIC_ERRORS), 0);
    assert_eq!(metric(ZEROBUS_METRIC_RECONNECTS), 0);

    let (server, url) = start_mock_flight_server().await?;
    server
        .inject_responses(
            TABLE,
            vec![
                MockFlightResponse::BatchAck {
                    ack_up_to_offset: 0,
                    ack_up_to_records: 1,
                    delay_ms: 0,
                },
                MockFlightResponse::CloseStream { delay_ms: 0 },
                MockFlightResponse::BatchAck {
                    ack_up_to_offset: 0,
                    ack_up_to_records: 1,
                    delay_ms: 0,
                },
                MockFlightResponse::BatchAck {
                    ack_up_to_offset: 1,
                    ack_up_to_records: 2,
                    delay_ms: 0,
                },
            ],
        )
        .await;
    let sdk = ZerobusSdk::builder()
        .endpoint(url)
        .tls_config(Arc::new(NoTlsConfig))
        .build()?;
    let schema = create_test_arrow_schema();
    let arrow = sdk
        .stream_builder()
        .table(TABLE)
        .headers_provider(Arc::new(TestHeadersProvider::default()))
        .arrow(Arc::clone(&schema))
        .recovery_backoff_ms(1)
        .build_arrow()
        .await?;
    let first =
        create_test_record_batch(Arc::clone(&schema), vec![1, 2], vec![Some("a"), Some("b")]);
    let next = create_test_record_batch(schema, vec![3], vec![Some("c")]);
    arrow.ingest_batch(first).await?;
    tokio::time::timeout(Duration::from_secs(10), async {
        while arrow.stats().records_in_flight != 1 {
            tokio::task::yield_now().await;
        }
    })
    .await?;
    assert_eq!(metric(ZEROBUS_METRIC_RECORDS_IN_FLIGHT), 1);
    assert_eq!(metric(ZEROBUS_METRIC_RECORDS_ACKED), 3);
    // Row acknowledgments are precise. Bytes count only complete batches.
    assert_eq!(metric(ZEROBUS_METRIC_BYTES_ACKED), 4);
    arrow.ingest_batch(next).await?;
    arrow.flush().await?;
    assert_eq!(metric(ZEROBUS_METRIC_RECORDS_SENT), 5);
    assert_eq!(metric(ZEROBUS_METRIC_RECORDS_ACKED), 5);
    assert_eq!(metric(ZEROBUS_METRIC_RECORDS_IN_FLIGHT), 0);
    assert!(metric(ZEROBUS_METRIC_BYTES_SENT) > 4);
    assert_eq!(
        metric(ZEROBUS_METRIC_BYTES_SENT),
        metric(ZEROBUS_METRIC_BYTES_ACKED)
    );
    assert_eq!(metric(ZEROBUS_METRIC_RECONNECTS), 1);
    assert!(metric(ZEROBUS_METRIC_ERRORS) > 0);
    Ok(())
}
