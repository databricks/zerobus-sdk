//! Exercise custom gRPC channels through the SDK as a downstream crate.

use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};

use arrow_schema::{DataType, Field, Schema};
use databricks_zerobus_ingest_sdk::{
    internal,
    internal_grpc::{build_with_channel_factory, ChannelUse},
    GrpcCode, StreamBuilder, UnaryClientBuilder, ZerobusError, ZerobusResult, ZerobusSdk,
    DEFAULT_SDK_IDENTIFIER,
};
use tonic::{
    body::Body,
    codegen::{http::Request, GrpcMethod},
    transport::Channel,
    Status,
};
use tower::ServiceExt;
use zerobus_test_support::flight::scripted::start_mock_flight_server;
use zerobus_test_support::grpc::{start_mock_server, MockInsertResponse, MockResponse};

const TABLE: &str = "t.s.rows";

#[derive(Default)]
struct Observed {
    channels: Mutex<Vec<ChannelUse>>,
    methods: Mutex<Vec<String>>,
}

fn custom_sdk(target: String, dedicated: bool) -> (ZerobusSdk, Arc<Observed>) {
    let observed = Arc::new(Observed::default());
    let events = Arc::clone(&observed);
    // Only the supplied service knows how to reach the mock.
    let builder = ZerobusSdk::builder()
        .endpoint("logical.invalid")
        .producer_id("test")
        .application_name("client")
        .connection_per_stream(dedicated);
    let sdk = build_with_channel_factory(builder, move |options| {
        assert_eq!(options.endpoint, "https://logical.invalid");
        assert_eq!(
            options.user_agent,
            format!("{DEFAULT_SDK_IDENTIFIER} producer/test client")
        );
        events.channels.lock().unwrap().push(options.purpose);
        let channel = Channel::from_shared(target.clone())
            .unwrap()
            .user_agent(options.user_agent)
            .unwrap()
            .connect_lazy();
        let events = Arc::clone(&events);
        Ok(channel.map_request(move |mut req: Request<Body>| {
            let method = req.extensions().get::<GrpcMethod>().unwrap().method();
            events.methods.lock().unwrap().push(method.to_owned());
            req.headers_mut()
                .insert("x-test-bin", "bGF5ZXI".parse().unwrap());
            req
        }))
    })
    .unwrap();
    (sdk, observed)
}

fn create(id: &str) -> MockResponse {
    MockResponse::CreateStream {
        stream_id: id.to_owned(),
        delay_ms: 0,
    }
}

fn ack(offset: i64) -> MockResponse {
    MockResponse::RecordAck {
        ack_up_to_offset: offset,
        delay_ms: 0,
    }
}

fn unary(sdk: &ZerobusSdk) -> UnaryClientBuilder<'_> {
    sdk.unary_client_builder().table(TABLE).no_auth().json()
}

fn json_stream(sdk: &ZerobusSdk) -> StreamBuilder<'_> {
    sdk.stream_builder().table(TABLE).no_auth().json()
}

#[tokio::test]
async fn custom_channels_keep_the_endpoint_validated_at_sdk_build() {
    let (_server, target) = start_mock_server().await.unwrap();
    let mut native = ZerobusSdk::builder().endpoint(&target).build().unwrap();
    let (mut sdk, observed) = custom_sdk(target, true);
    let invalid = "https://bad host.invalid";
    sdk.zerobus_endpoint = invalid.into();
    native.zerobus_endpoint = invalid.into();

    let mut stream = json_stream(&sdk).build().await.unwrap();
    stream.close().await.unwrap();
    let client = unary(&sdk).build().await.unwrap();
    client.ingest_record("{}".to_owned()).await.unwrap();
    assert_eq!(
        *observed.methods.lock().unwrap(),
        ["EphemeralStream", "InsertRecords"]
    );

    assert!(matches!(
        unary(&native).build().await,
        Err(ZerobusError::InvalidZerobusEndpointError(_))
    ));
}

#[tokio::test]
async fn repeated_writes_and_flush_use_one_rpc() {
    let (server, target) = start_mock_server().await.unwrap();
    let (sdk, observed) = custom_sdk(target, true);
    let mut responses = vec![create("one")];
    responses.extend((0..32).map(ack));
    server.inject_responses(TABLE, responses).await;
    let mut stream = json_stream(&sdk).build().await.unwrap();
    for _ in 0..32 {
        stream.ingest_record_offset("{}".to_owned()).await.unwrap();
    }
    stream.flush().await.unwrap();
    stream.close().await.unwrap();
    assert_eq!(server.get_write_count().await, 32);
    assert_eq!(*observed.methods.lock().unwrap(), ["EphemeralStream"]);
    assert_eq!(
        server.get_test_bin_headers().await,
        [Some(b"layer".to_vec())]
    );
}

#[tokio::test]
async fn multiplexed_lanes_and_unary_clients_keep_separate_connections() {
    check_connections(true, ChannelUse::DedicatedStream, 2).await;
    check_connections(false, ChannelUse::SharedStream, 1).await;
}

async fn check_connections(dedicated: bool, role: ChannelUse, stream_connections: usize) {
    let (server, target) = start_mock_server().await.unwrap();
    let (sdk, observed) = custom_sdk(target, dedicated);
    let a = unary(&sdk).build().await.unwrap();
    let b = unary(&sdk).build().await.unwrap();
    a.ingest_records(Vec::<String>::new()).await.unwrap();
    assert!(observed.channels.lock().unwrap().is_empty());

    let mut streams = json_stream(&sdk).multiplexed(2).build().await.unwrap();
    let (first, second) = tokio::join!(
        a.ingest_record("{}".to_owned()),
        b.ingest_record("{}".to_owned())
    );
    first.unwrap();
    second.unwrap();
    let mut expected = vec![role; stream_connections];
    expected.push(ChannelUse::Unary);
    assert_eq!(*observed.channels.lock().unwrap(), expected);
    assert_eq!(server.get_connection_count().await, stream_connections);
    assert_eq!(server.get_insert_connection_count().await, 1);
    let stream_addresses = server.get_connection_addresses().await;
    let requests = server.get_insert_requests().await;
    assert_eq!(requests.len(), 2);
    for request in requests {
        assert!(!stream_addresses.contains(&request.remote_addr.unwrap()));
        let ua = request
            .metadata
            .get("user-agent")
            .unwrap()
            .to_str()
            .unwrap();
        assert!(ua.starts_with(&format!("{DEFAULT_SDK_IDENTIFIER} producer/test client ")));
        let header = request.metadata.get_bin("x-test-bin").unwrap();
        assert_eq!(header.to_bytes().unwrap(), b"layer"[..]);
    }
    streams.close().await.unwrap();
}

#[tokio::test]
async fn persistent_recovery_after_a_lost_ack_reuses_the_channel() {
    let (server, target) = start_mock_server().await.unwrap();
    let (sdk, observed) = custom_sdk(target, true);
    let mut stream = sdk
        .persistent_stream_builder()
        .table(TABLE)
        .no_auth()
        .json()
        .recovery_backoff_ms(0)
        .build()
        .await
        .unwrap();
    let id = stream.stream_id().unwrap().to_owned();
    server.fail_next_persistent_ack_after_commit();
    stream.ingest_record_offset("{}".to_owned()).await.unwrap();
    stream.flush().await.unwrap();
    stream.close().await.unwrap();

    assert_eq!(server.persistent_committed_offset(&id).await, Some(0));
    assert_eq!(server.get_write_count().await, 1);
    assert_eq!(
        *observed.channels.lock().unwrap(),
        [ChannelUse::DedicatedStream]
    );
    assert_eq!(*observed.methods.lock().unwrap(), ["PersistentStream"; 2]);
    assert_eq!(
        server.get_test_bin_headers().await,
        vec![Some(b"layer".to_vec()); 2]
    );
}

#[tokio::test]
async fn only_transient_setup_errors_retry_before_the_first_rpc() {
    for purpose in [ChannelUse::DedicatedStream, ChannelUse::Unary] {
        check_setup_failure(purpose, true).await;
        check_setup_failure(purpose, false).await;
    }
}

async fn check_setup_failure(purpose: ChannelUse, transient: bool) {
    let (server, target) = start_mock_server().await.unwrap();
    let attempts = Arc::new(AtomicUsize::new(0));
    let count = Arc::clone(&attempts);
    let builder = ZerobusSdk::builder().endpoint("logical.invalid");
    let sdk = build_with_channel_factory(builder, move |options| {
        assert_eq!(options.purpose, purpose);
        if count.fetch_add(1, Ordering::SeqCst) == 0 {
            return Err(if transient {
                ZerobusError::ChannelCreationError("unavailable".into())
            } else {
                ZerobusError::InvalidArgument("configuration".into())
            });
        }
        Ok(Channel::from_shared(target.clone()).unwrap().connect_lazy())
    })
    .unwrap();

    let result = if purpose == ChannelUse::Unary {
        let client = unary(&sdk)
            .recovery(true)
            .recovery_retries(1)
            .recovery_backoff_ms(0)
            .build()
            .await
            .unwrap();
        client.ingest_record("{}".to_owned()).await.map(|_| ())
    } else {
        match json_stream(&sdk)
            .create_retries(1)
            .recovery_backoff_ms(0)
            .build()
            .await
        {
            Ok(mut stream) => stream.close().await,
            Err(error) => Err(error),
        }
    };

    if transient {
        result.unwrap();
    } else {
        assert!(
            matches!(result, Err(ZerobusError::InvalidArgument(message)) if message == "configuration")
        );
    }
    assert_eq!(
        attempts.load(Ordering::SeqCst),
        if transient { 2 } else { 1 }
    );
    assert_eq!(
        server.get_create_requests().await.len(),
        usize::from(transient && purpose == ChannelUse::DedicatedStream)
    );
    assert_eq!(
        server.get_insert_requests().await.len(),
        usize::from(transient && purpose == ChannelUse::Unary)
    );
}

#[tokio::test]
async fn unary_retries_only_when_enabled() {
    check_unary_retry(false, 1).await;
    check_unary_retry(true, 2).await;
}

async fn check_unary_retry(retry: bool, attempts: usize) {
    let (server, target) = start_mock_server().await.unwrap();
    let (sdk, observed) = custom_sdk(target, true);
    server
        .inject_insert_responses(vec![MockInsertResponse::Error {
            status: Status::unavailable("temporary"),
            delay_ms: 0,
        }])
        .await;
    let client = unary(&sdk)
        .recovery(retry)
        .recovery_retries(1)
        .recovery_backoff_ms(0)
        .build()
        .await
        .unwrap();
    let result = client.ingest_record("{}".to_owned()).await;
    if retry {
        result.unwrap();
    } else {
        assert!(matches!(
            result,
            Err(ZerobusError::UnaryIngestError(status)) if status.code() == GrpcCode::Unavailable
        ));
    }
    assert_eq!(server.get_insert_requests().await.len(), attempts);
    assert_eq!(
        *observed.methods.lock().unwrap(),
        vec!["InsertRecords"; attempts]
    );
    assert_eq!(*observed.channels.lock().unwrap(), [ChannelUse::Unary]);
}

#[tokio::test]
async fn cross_sdk_replay_is_only_allowed_between_native_sdks() {
    for from_custom in [false, true] {
        for to_custom in [false, true] {
            check_replay(from_custom, to_custom).await;
        }
    }
}

async fn check_replay(from_custom: bool, to_custom: bool) {
    let (server, target) = start_mock_server().await.unwrap();
    let make_sdk = |custom| {
        if custom {
            custom_sdk(target.clone(), true).0
        } else {
            ZerobusSdk::builder()
                .endpoint(&target)
                .no_tls()
                .build()
                .unwrap()
        }
    };
    let from = make_sdk(from_custom);
    let to = make_sdk(to_custom);
    server
        .inject_responses(
            TABLE,
            vec![
                create("first"),
                MockResponse::Error {
                    status: Status::unavailable("reconnect"),
                    delay_ms: 0,
                },
                create("next"),
                ack(0),
            ],
        )
        .await;
    let stream = json_stream(&from).recovery(false).build().await.unwrap();
    stream.ingest_record_offset("{}".to_owned()).await.unwrap();
    assert!(stream.flush().await.is_err());
    let attempted = to.recreate_stream(&stream).await;
    let mut replacement = if from_custom || to_custom {
        assert!(matches!(attempted, Err(ZerobusError::InvalidArgument(_))));
        assert_eq!(server.get_connection_count().await, 1);
        assert_eq!(stream.get_unacked_batches().await.unwrap().len(), 1);
        from.recreate_stream(&stream).await.unwrap()
    } else {
        attempted.unwrap()
    };
    replacement.flush().await.unwrap();
    replacement.close().await.unwrap();
    let writes = server.get_ingest_record_requests_by_stream().await;
    assert_eq!(writes.len(), 2);
    assert_eq!(writes[0], writes[1]);
}

#[tokio::test]
async fn arrow_flight_cannot_bypass_the_supplied_service() {
    fn rejected<T>(result: ZerobusResult<T>) {
        assert!(
            matches!(result, Err(ZerobusError::InvalidArgument(message)) if message.contains("Arrow Flight"))
        );
    }

    let (server, target) = start_mock_flight_server().await.unwrap();
    let (sdk, observed) = custom_sdk(target.clone(), true);
    let schema = Arc::new(Schema::new(vec![Field::new("id", DataType::Int64, false)]));
    let builder = || {
        sdk.stream_builder()
            .table(TABLE)
            .no_auth()
            .arrow(Arc::clone(&schema))
            .recovery(false)
    };
    let single = builder();
    rejected(single.validate());
    rejected(single.build_arrow().await);
    let multiplexed = builder().multiplexed(2);
    rejected(multiplexed.validate());
    rejected(multiplexed.build_arrow().await);
    assert_eq!(server.connection_count(), 0);

    // A native SDK in the same binary still supports Flight. Neither the
    // public nor the binding recreation path may open a new native connection.
    let native = ZerobusSdk::builder()
        .endpoint(target)
        .no_tls()
        .build()
        .unwrap();
    let mut stream = native
        .stream_builder()
        .table(TABLE)
        .no_auth()
        .arrow(schema)
        .recovery(false)
        .build_arrow()
        .await
        .unwrap();
    rejected(sdk.recreate_arrow_stream(&stream).await);
    let source = internal::capture_arrow_recreate_source(&stream);
    stream.close().await.unwrap();
    rejected(sdk.recreate_arrow_stream(&stream).await);
    rejected(internal::recreate_arrow_stream_from_source(&sdk, source, vec![]).await);
    assert_eq!(server.connection_count(), 1);
    assert!(observed.channels.lock().unwrap().is_empty());
}
