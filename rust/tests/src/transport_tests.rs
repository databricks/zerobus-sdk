//! End-to-end tests for a caller-supplied gRPC channel (`grpc_channel`).

mod utils;

use std::sync::{Arc, Mutex};
use std::task::{Context, Poll};

use databricks_zerobus_ingest_sdk::{
    ConnectorFactory, NoTlsConfig, ZerobusError, ZerobusSdk, DEFAULT_SDK_IDENTIFIER,
};
use tonic::body::Body;
use tonic::codegen::{http, Service};
use tonic::transport::{Channel, Endpoint};
use utils::{
    create_test_arrow_schema, create_test_record_batch, setup_tracing, BinaryHeadersProvider,
    TestHeadersProvider,
};
use zerobus_test_support::flight::scripted::{start_mock_flight_server, MockFlightResponse};
use zerobus_test_support::grpc::{start_mock_server, MockResponse};

const TABLE_NAME: &str = "test_catalog.test_schema.test_table";
const EPHEMERAL_STREAM_PATH: &str = "/databricks.zerobus.Zerobus/EphemeralStream";
const INSERT_RECORDS_PATH: &str = "/databricks.zerobus.Zerobus/InsertRecords";
const DO_PUT_PATH: &str = "/arrow.flight.protocol.FlightService/DoPut";

/// A request observed by [`RecordingChannel`]: gRPC path and `user-agent`.
type SeenRequest = (String, Option<String>);

/// Middleware over a tonic channel that records every request it forwards,
/// standing in for a caller's own client stack (tracing, metrics, ...).
#[derive(Clone)]
struct RecordingChannel {
    inner: Channel,
    seen: Arc<Mutex<Vec<SeenRequest>>>,
}

impl RecordingChannel {
    fn new(server_url: &str) -> Self {
        let inner = Endpoint::from_shared(server_url.to_string())
            .unwrap()
            .connect_lazy();
        Self {
            inner,
            seen: Arc::default(),
        }
    }

    fn seen(&self) -> Vec<SeenRequest> {
        self.seen.lock().unwrap().clone()
    }
}

impl Service<http::Request<Body>> for RecordingChannel {
    type Response = <Channel as Service<http::Request<Body>>>::Response;
    type Error = <Channel as Service<http::Request<Body>>>::Error;
    type Future = <Channel as Service<http::Request<Body>>>::Future;

    fn poll_ready(&mut self, cx: &mut Context<'_>) -> Poll<Result<(), Self::Error>> {
        self.inner.poll_ready(cx)
    }

    fn call(&mut self, request: http::Request<Body>) -> Self::Future {
        let user_agent = request
            .headers()
            .get(http::header::USER_AGENT)
            .map(|v| v.to_str().unwrap().to_string());
        self.seen
            .lock()
            .unwrap()
            .push((request.uri().path().to_string(), user_agent));
        self.inner.call(request)
    }
}

fn sdk_with(channel: &RecordingChannel, server_url: &str) -> ZerobusSdk {
    ZerobusSdk::builder()
        .endpoint(server_url)
        .unity_catalog_url("https://mock-uc.com")
        .grpc_channel(channel.clone())
        .build()
        .expect("build SDK")
}

/// Opens a JSON stream, ingests three records, flushes once, and closes.
async fn ingest_three_json_records(sdk: &ZerobusSdk) -> Result<(), Box<dyn std::error::Error>> {
    let mut stream = sdk
        .stream_builder()
        .table(TABLE_NAME)
        .headers_provider(Arc::new(TestHeadersProvider::default()))
        .json()
        .recovery(false)
        .build()
        .await?;
    for id in 0..3 {
        stream
            .ingest_record_offset(format!(r#"{{"id": {id}, "message": "custom channel"}}"#))
            .await?;
    }
    stream.flush().await?;
    stream.close().await?;
    Ok(())
}

/// Scripted responses for one stream of three records (offsets 0..=2).
fn grpc_mock_responses() -> Vec<MockResponse> {
    vec![
        MockResponse::CreateStream {
            stream_id: "custom_channel_stream".to_string(),
            delay_ms: 0,
        },
        MockResponse::RecordAck {
            ack_up_to_offset: 2,
            delay_ms: 0,
        },
    ]
}

#[tokio::test]
async fn standard_streams_use_custom_channel() -> Result<(), Box<dyn std::error::Error>> {
    setup_tracing();
    let (mock_server, server_url) = start_mock_server().await?;
    let channel = RecordingChannel::new(&server_url);
    let sdk = ZerobusSdk::builder()
        .endpoint(server_url.clone())
        .unity_catalog_url("https://mock-uc.com")
        .application_name("transport-test/1.0")
        .grpc_channel(channel.clone())
        .build()?;

    // Two streams: each gets a "dedicated" source by default, and both must
    // still go through the caller's channel.
    for _ in 0..2 {
        mock_server
            .inject_responses(TABLE_NAME, grpc_mock_responses())
            .await;
        ingest_three_json_records(&sdk).await?;
    }

    assert_eq!(mock_server.get_write_count().await, 6);
    let expected = (
        EPHEMERAL_STREAM_PATH.to_string(),
        Some(format!("{DEFAULT_SDK_IDENTIFIER} transport-test/1.0")),
    );
    assert_eq!(channel.seen(), vec![expected.clone(), expected]);
    Ok(())
}

#[tokio::test]
async fn recovery_reuses_custom_channel_and_headers() -> Result<(), Box<dyn std::error::Error>> {
    let (mock_server, server_url) = start_mock_server().await?;
    mock_server
        .inject_responses(
            TABLE_NAME,
            vec![
                MockResponse::CreateStream {
                    stream_id: "before_disconnect".to_string(),
                    delay_ms: 0,
                },
                MockResponse::Error {
                    status: tonic::Status::unavailable("disconnect before ack"),
                    delay_ms: 0,
                },
                MockResponse::CreateStream {
                    stream_id: "after_disconnect".to_string(),
                    delay_ms: 0,
                },
                MockResponse::RecordAck {
                    ack_up_to_offset: 0,
                    delay_ms: 0,
                },
            ],
        )
        .await;
    let channel = RecordingChannel::new(&server_url);
    let sdk = sdk_with(&channel, &server_url);
    let mut stream = sdk
        .stream_builder()
        .table(TABLE_NAME)
        .headers_provider(Arc::new(BinaryHeadersProvider("AP8NCg==")))
        .json()
        .recovery(true)
        .recovery_backoff_ms(10)
        .recovery_timeout_ms(5_000)
        .build()
        .await?;

    stream
        .ingest_record_offset(r#"{"id": 1}"#.to_string())
        .await?;
    stream.flush().await?;
    stream.close().await?;

    let expected = (
        EPHEMERAL_STREAM_PATH.to_string(),
        Some(DEFAULT_SDK_IDENTIFIER.to_string()),
    );
    assert_eq!(channel.seen(), vec![expected; 2]);
    assert_eq!(
        mock_server.get_test_bin_headers().await,
        vec![Some(b"\0\xff\r\n".to_vec()); 2]
    );
    Ok(())
}

#[tokio::test]
async fn unary_client_uses_custom_channel() -> Result<(), Box<dyn std::error::Error>> {
    setup_tracing();
    let (_mock_server, server_url) = start_mock_server().await?;
    let channel = RecordingChannel::new(&server_url);
    let sdk = sdk_with(&channel, &server_url);

    let client = sdk
        .unary_client_builder()
        .table(TABLE_NAME)
        .headers_provider(Arc::new(TestHeadersProvider::default()))
        .json()
        .build()
        .await?;
    client
        .ingest_records(vec![r#"{"id": 1}"#.to_string()])
        .await?;

    assert_eq!(
        channel.seen(),
        vec![(
            INSERT_RECORDS_PATH.to_string(),
            Some(DEFAULT_SDK_IDENTIFIER.to_string())
        )]
    );
    Ok(())
}

#[tokio::test]
async fn arrow_stream_uses_custom_channel_for_every_connection(
) -> Result<(), Box<dyn std::error::Error>> {
    setup_tracing();
    let (mock_server, server_url) = start_mock_flight_server().await?;
    // conn1 acks batch 0 then fails retriably, forcing a reconnect; conn2 acks.
    mock_server
        .inject_responses(
            TABLE_NAME,
            vec![
                MockFlightResponse::BatchAck {
                    ack_up_to_offset: 0,
                    delay_ms: 0,
                    ack_up_to_records: 1,
                },
                MockFlightResponse::Error {
                    status: tonic::Status::unavailable("Temporary network issue"),
                    delay_ms: 0,
                },
                MockFlightResponse::BatchAck {
                    ack_up_to_offset: 0,
                    delay_ms: 0,
                    ack_up_to_records: 1,
                },
            ],
        )
        .await;

    let channel = RecordingChannel::new(&server_url);
    let sdk = sdk_with(&channel, &server_url);
    let schema = create_test_arrow_schema();
    let mut stream = sdk
        .stream_builder()
        .table(TABLE_NAME)
        .headers_provider(Arc::new(TestHeadersProvider::default()))
        .arrow(schema.clone())
        .recovery(true)
        .recovery_timeout_ms(5_000)
        .recovery_backoff_ms(50)
        .recovery_retries(3)
        .build_arrow()
        .await?;

    for (id, name) in [(1, "first"), (2, "second")] {
        stream
            .ingest_batch(create_test_record_batch(
                schema.clone(),
                vec![id],
                vec![Some(name)],
            ))
            .await?;
        stream.flush().await?;
    }
    stream.close().await?;

    let seen = channel.seen();
    assert!(
        seen.len() >= 2,
        "expected the initial connection and the reconnect on the custom channel, got {seen:?}"
    );
    assert!(seen.iter().all(|(path, user_agent)| path == DO_PUT_PATH
        && user_agent.as_deref() == Some(DEFAULT_SDK_IDENTIFIER)));
    Ok(())
}

#[test]
fn grpc_channel_rejects_conflicting_settings() {
    let runtime = tokio::runtime::Runtime::new().unwrap();
    let _guard = runtime.enter();
    let channel = || RecordingChannel::new("http://127.0.0.1:1");
    let builder = || ZerobusSdk::builder().endpoint("http://127.0.0.1:1");
    let connector_factory: ConnectorFactory = Arc::new(|_| None);

    let results = [
        builder()
            .tls_config(Arc::new(NoTlsConfig))
            .grpc_channel(channel())
            .build(),
        builder().no_tls().grpc_channel(channel()).build(),
        builder()
            .connector_factory(connector_factory)
            .grpc_channel(channel())
            .build(),
        builder()
            .sdk_identifier("bad\nidentifier")
            .grpc_channel(channel())
            .build(),
    ];
    for result in results {
        assert!(
            matches!(result, Err(ZerobusError::InvalidArgument(_))),
            "unexpected result: {:?}",
            result.map(|_| ())
        );
    }
}
