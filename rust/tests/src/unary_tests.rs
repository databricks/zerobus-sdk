//! Integration tests for the unary `InsertRecords` client against the mock server.

mod mock_oauth;
mod utils;

use std::collections::{HashMap, HashSet};
use std::net::SocketAddr;
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};
use std::time::Duration;

use async_trait::async_trait;
use databricks_zerobus_ingest_sdk::{
    GrpcCode, GrpcStatus, HeadersProvider, JsonString, JsonValue, ProtoBytes, TlsSettings,
    UnaryClient, UnaryClientBuilder, ZerobusError, ZerobusResult, ZerobusSdk,
    DEFAULT_SDK_IDENTIFIER,
};
use mock_oauth::{start_mock_oauth_server, MockTokenResponse};
use serde::Serialize;
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::tcp::{OwnedReadHalf, OwnedWriteHalf};
use tokio::net::{TcpListener, TcpStream};
use tokio::task::JoinHandle;
use tokio::time::Instant;
use tonic::Status;
use utils::{run_with_paused_time_watchdog_timeout, setup_tracing, BinaryHeadersProvider};
use zerobus_test_support::grpc::{
    start_mock_server, MockInsertResponse, MockResponse, MockResponseGate, MockZerobusServer,
    ReceivedInsert,
};

const TABLE_NAME: &str = "test_catalog.test_schema.test_table";
const OTHER_TABLE_NAME: &str = "test_catalog.test_schema.other_table";

/// A headers provider whose token changes after every `invalidate()`: it sends
/// `Bearer token-0` until the first invalidation, then `Bearer token-1`, and so on.
/// Its first `failed_fetches` calls fail with `TokenFetchError`. It also sends
/// `extra_headers`, and `can_refresh()` returns the `can_refresh` field.
struct TestProvider {
    table_name: String,
    failed_fetches: usize,
    get_headers_calls: AtomicUsize,
    invalidations: AtomicUsize,
    get_headers_delay: Duration,
    hang_on_invalidate: bool,
    headers_armed: tokio::sync::Notify,
    invalidation_armed: tokio::sync::Notify,
    can_refresh: bool,
    extra_headers: Vec<(&'static str, String)>,
}

impl TestProvider {
    fn new(table_name: &str) -> Arc<Self> {
        Arc::new(Self::with(table_name, Duration::ZERO, false))
    }

    fn with(table_name: &str, get_headers_delay: Duration, hang_on_invalidate: bool) -> Self {
        Self {
            table_name: table_name.to_string(),
            failed_fetches: 0,
            get_headers_calls: AtomicUsize::new(0),
            invalidations: AtomicUsize::new(0),
            get_headers_delay,
            hang_on_invalidate,
            headers_armed: tokio::sync::Notify::new(),
            invalidation_armed: tokio::sync::Notify::new(),
            can_refresh: true,
            extra_headers: Vec::new(),
        }
    }

    /// A provider whose credential can't be refreshed, like a personal access token.
    fn fixed(table_name: &str) -> Arc<Self> {
        Arc::new(Self {
            can_refresh: false,
            ..Self::with(table_name, Duration::ZERO, false)
        })
    }

    fn failing(table_name: &str, failed_fetches: usize) -> Arc<Self> {
        Arc::new(Self {
            failed_fetches,
            ..Self::with(table_name, Duration::ZERO, false)
        })
    }

    fn get_headers_calls(&self) -> usize {
        self.get_headers_calls.load(Ordering::SeqCst)
    }

    fn invalidations(&self) -> usize {
        self.invalidations.load(Ordering::SeqCst)
    }
}

#[async_trait]
impl HeadersProvider for TestProvider {
    async fn get_headers(&self) -> ZerobusResult<HashMap<&'static str, String>> {
        let call = self.get_headers_calls.fetch_add(1, Ordering::SeqCst);
        if call < self.failed_fetches {
            return Err(ZerobusError::TokenFetchError(
                "token endpoint unreachable".to_string(),
            ));
        }
        let delay = tokio::time::sleep(self.get_headers_delay);
        self.headers_armed.notify_one();
        if !self.get_headers_delay.is_zero() {
            delay.await;
        }
        let generation = self.invalidations();
        let mut headers = HashMap::new();
        headers.insert("authorization", format!("Bearer token-{generation}"));
        headers.insert("x-databricks-zerobus-table-name", self.table_name.clone());
        headers.extend(self.extra_headers.iter().cloned());
        Ok(headers)
    }

    async fn invalidate(&self) {
        self.invalidations.fetch_add(1, Ordering::SeqCst);
        self.invalidation_armed.notify_one();
        if self.hang_on_invalidate {
            std::future::pending::<()>().await;
        }
    }

    fn can_refresh(&self) -> bool {
        self.can_refresh
    }
}

/// A TCP proxy between the SDK and the mock server, to break connections.
///
/// `black_hole()` makes every connection open at that moment swallow all
/// traffic in both directions while staying open, like a dropped NAT entry.
/// `sever()` closes them. Connections accepted afterwards forward normally.
struct FaultProxy {
    url: String,
    accepted: Arc<AtomicUsize>,
    connections: Arc<Mutex<Vec<ProxiedConnection>>>,
    signals: Arc<ProxySignals>,
}

struct ProxiedConnection {
    black_hole: Arc<AtomicBool>,
    pumps: [JoinHandle<()>; 2],
    probe: tokio::sync::mpsc::UnboundedSender<()>,
}

#[derive(Default)]
struct ProxySignals {
    headers: Mutex<Vec<(usize, u32)>>,
    headers_seen: tokio::sync::Notify,
    ping_count: AtomicUsize,
    closed_count: AtomicUsize,
    client_ping_dropped: tokio::sync::Notify,
    client_probe_acked: tokio::sync::Notify,
    client_closed: tokio::sync::Notify,
}

const PROBE_PING: &[u8; 17] = b"\0\0\x08\x06\0\0\0\0\0deadline";

#[derive(Default)]
struct ClientFrameObserver {
    buffer: Vec<u8>,
    preface_seen: bool,
}

impl ClientFrameObserver {
    fn observe(&mut self, bytes: &[u8], dropping: bool, connection: usize, signals: &ProxySignals) {
        self.buffer.extend_from_slice(bytes);
        if !self.preface_seen {
            const PREFACE: &[u8] = b"PRI * HTTP/2.0\r\n\r\nSM\r\n\r\n";
            if self.buffer.len() < PREFACE.len() {
                return;
            }
            assert_eq!(&self.buffer[..PREFACE.len()], PREFACE);
            self.buffer.drain(..PREFACE.len());
            self.preface_seen = true;
        }
        while self.buffer.len() >= 9 {
            let len = ((self.buffer[0] as usize) << 16)
                | ((self.buffer[1] as usize) << 8)
                | self.buffer[2] as usize;
            if self.buffer.len() < 9 + len {
                return;
            }
            if self.buffer[3] == 1 {
                let stream_id =
                    u32::from_be_bytes(self.buffer[5..9].try_into().unwrap()) & 0x7fff_ffff;
                signals
                    .headers
                    .lock()
                    .unwrap()
                    .push((connection, stream_id));
                signals.headers_seen.notify_one();
            }
            if dropping && self.buffer[3] == 6 && len == 8 {
                if self.buffer[4] & 1 == 0 {
                    signals.ping_count.fetch_add(1, Ordering::SeqCst);
                    signals.client_ping_dropped.notify_one();
                } else if self.buffer[9..17] == PROBE_PING[9..17] {
                    signals.client_probe_acked.notify_one();
                }
            }
            self.buffer.drain(..9 + len);
        }
    }
}

impl FaultProxy {
    async fn start(server_url: &str) -> Self {
        let upstream: SocketAddr = server_url
            .trim_start_matches("http://")
            .parse()
            .expect("mock server address");
        let listener = TcpListener::bind("127.0.0.1:0").await.expect("bind proxy");
        let url = format!("http://{}", listener.local_addr().unwrap());
        let accepted = Arc::new(AtomicUsize::new(0));
        let connections = Arc::new(Mutex::new(Vec::new()));
        let signals = Arc::new(ProxySignals::default());
        {
            let accepted = Arc::clone(&accepted);
            let connections = Arc::clone(&connections);
            let signals = Arc::clone(&signals);
            tokio::spawn(async move {
                while let Ok((client, _)) = listener.accept().await {
                    let connection = accepted.fetch_add(1, Ordering::SeqCst);
                    let server = TcpStream::connect(upstream)
                        .await
                        .expect("connect upstream");
                    let black_hole = Arc::new(AtomicBool::new(false));
                    let (client_read, client_write) = client.into_split();
                    let (server_read, server_write) = server.into_split();
                    let (probe, probes) = tokio::sync::mpsc::unbounded_channel();
                    let pumps = [
                        tokio::spawn(pump_client(
                            client_read,
                            server_write,
                            Arc::clone(&black_hole),
                            Arc::clone(&signals),
                            connection,
                        )),
                        tokio::spawn(pump_server(
                            server_read,
                            client_write,
                            Arc::clone(&black_hole),
                            probes,
                        )),
                    ];
                    connections.lock().unwrap().push(ProxiedConnection {
                        black_hole,
                        pumps,
                        probe,
                    });
                }
            });
        }
        Self {
            url,
            accepted,
            connections,
            signals,
        }
    }

    fn accepted(&self) -> usize {
        self.accepted.load(Ordering::SeqCst)
    }

    fn black_hole(&self) {
        for connection in self.connections.lock().unwrap().iter() {
            connection.black_hole.store(true, Ordering::SeqCst);
        }
    }

    fn probe(&self) -> bool {
        self.connections.lock().unwrap()[0].probe.send(()).is_ok()
    }

    async fn headers(&self, index: usize) -> (usize, u32) {
        loop {
            let seen = self.signals.headers_seen.notified();
            if let Some(headers) = self.signals.headers.lock().unwrap().get(index).copied() {
                return headers;
            }
            seen.await;
        }
    }

    async fn assert_open(&self) {
        assert_eq!(self.signals.closed_count.load(Ordering::SeqCst), 0);
        assert!(self.probe(), "original socket closed early");
        tokio::select! {
            () = self.signals.client_closed.notified() => panic!("original socket closed early"),
            () = self.signals.client_probe_acked.notified() => {}
        }
        assert_eq!(self.signals.closed_count.load(Ordering::SeqCst), 0);
    }

    fn sever(&self) {
        for connection in self.connections.lock().unwrap().drain(..) {
            for pump in connection.pumps {
                pump.abort();
            }
        }
    }
}

async fn pump_client(
    mut from: OwnedReadHalf,
    mut to: OwnedWriteHalf,
    black_hole: Arc<AtomicBool>,
    signals: Arc<ProxySignals>,
    connection: usize,
) {
    let mut frames = ClientFrameObserver::default();
    let mut buf = vec![0u8; 16 * 1024];
    loop {
        let n = match from.read(&mut buf).await {
            Ok(0) | Err(_) => break,
            Ok(n) => n,
        };
        let dropping = black_hole.load(Ordering::SeqCst);
        frames.observe(&buf[..n], dropping, connection, &signals);
        if dropping {
            continue;
        }
        if to.write_all(&buf[..n]).await.is_err() {
            break;
        }
    }
    signals.closed_count.fetch_add(1, Ordering::SeqCst);
    signals.client_closed.notify_one();
    let _ = to.shutdown().await;
}

async fn pump_server(
    mut from: OwnedReadHalf,
    mut to: OwnedWriteHalf,
    black_hole: Arc<AtomicBool>,
    mut probes: tokio::sync::mpsc::UnboundedReceiver<()>,
) {
    let mut buf = vec![0u8; 16 * 1024];
    loop {
        tokio::select! {
            probe = probes.recv() => {
                if probe.is_none() || to.write_all(PROBE_PING).await.is_err() {
                    break;
                }
            }
            read = from.read(&mut buf) => {
                let n = match read {
                    Ok(0) | Err(_) => break,
                    Ok(n) => n,
                };
                if !black_hole.load(Ordering::SeqCst) && to.write_all(&buf[..n]).await.is_err() {
                    break;
                }
            }
        }
    }
    let _ = to.shutdown().await;
}

fn sdk(endpoint: &str) -> ZerobusSdk {
    sdk_builder(endpoint).build().expect("build SDK")
}

fn sdk_builder(endpoint: &str) -> databricks_zerobus_ingest_sdk::ZerobusSdkBuilder {
    ZerobusSdk::builder()
        .endpoint(endpoint)
        .unity_catalog_url("https://mock-uc.com")
        .no_tls()
}

/// A unary client for `TABLE_NAME` with a short backoff, adjusted by `configure`.
async fn client(
    sdk: &ZerobusSdk,
    provider: &Arc<TestProvider>,
    configure: impl FnOnce(UnaryClientBuilder<'_>) -> UnaryClientBuilder<'_>,
) -> UnaryClient {
    let builder = sdk
        .unary_client_builder()
        .table(provider.table_name.clone())
        .headers_provider(Arc::clone(provider) as Arc<dyn HeadersProvider>)
        .json()
        .recovery_backoff_ms(10);
    configure(builder)
        .build()
        .await
        .expect("build unary client")
}

/// Fails the test instead of hanging it if `call` never completes.
async fn bounded<T>(call: impl std::future::Future<Output = T>) -> T {
    tokio::time::timeout(Duration::from_secs(10), call)
        .await
        .expect("the call must finish within 10 s; the attempt timeout or keepalive did not fire")
}

fn status_of(error: ZerobusError) -> GrpcStatus {
    match error {
        ZerobusError::UnaryIngestError(status) => status,
        other => panic!("expected UnaryIngestError, got {other:?}"),
    }
}

fn invalid_argument(error: ZerobusError) -> String {
    match error {
        ZerobusError::InvalidArgument(msg) => msg,
        other => panic!("expected InvalidArgument, got {other:?}"),
    }
}

fn body(request: &ReceivedInsert) -> &str {
    let records_json = request.records_json.as_deref().expect("records_json set");
    std::str::from_utf8(records_json).expect("UTF-8 body")
}

fn header<'a>(request: &'a ReceivedInsert, name: &str) -> Option<&'a str> {
    request
        .metadata
        .get(name)
        .map(|value| value.to_str().expect("ASCII header"))
}

fn unavailable() -> MockInsertResponse {
    error(Status::unavailable("server busy"))
}

fn error(status: Status) -> MockInsertResponse {
    MockInsertResponse::Error {
        status,
        delay_ms: 0,
    }
}

async fn requests(server: &MockZerobusServer) -> Vec<ReceivedInsert> {
    server.get_insert_requests().await
}

/// Waits until the server has received `count` requests that match `filter`.
async fn wait_for_requests(
    server: &MockZerobusServer,
    count: usize,
    filter: impl Fn(&ReceivedInsert) -> bool,
) {
    bounded(async {
        while requests(server).await.iter().filter(|r| filter(r)).count() < count {
            tokio::time::sleep(Duration::from_millis(5)).await;
        }
    })
    .await;
}

fn records(ids: std::ops::Range<i32>) -> Vec<String> {
    ids.map(|id| format!(r#"{{"id":{id}}}"#)).collect()
}

// ─── Request contents ─────────────────────────────────────────────────────────

#[tokio::test]
async fn sends_the_batch_as_one_json_array() {
    setup_tracing();
    let (server, url) = start_mock_server().await.unwrap();
    let sdk = sdk(&url);
    let client = client(&sdk, &TestProvider::new(TABLE_NAME), |b| b).await;

    client
        .ingest_records(vec![
            r#"{"id":1,"name":"a"}"#.to_string(),
            r#"{"id":2,"name":"b"}"#.to_string(),
        ])
        .await
        .unwrap();

    let requests = requests(&server).await;
    assert_eq!(requests.len(), 1);
    assert_eq!(requests[0].table_name.as_deref(), Some(TABLE_NAME));
    assert_eq!(
        body(&requests[0]),
        r#"[{"id":1,"name":"a"},{"id":2,"name":"b"}]"#
    );
}

#[tokio::test]
async fn accepts_every_json_record_type() {
    #[derive(Serialize)]
    struct Row {
        id: i64,
        big: i64,
    }

    setup_tracing();
    let (server, url) = start_mock_server().await.unwrap();
    let sdk = sdk(&url);
    let client = client(&sdk, &TestProvider::new(TABLE_NAME), |b| b).await;

    client
        .ingest_records(vec![JsonValue(Row {
            id: 1,
            big: i64::MAX,
        })])
        .await
        .unwrap();
    client
        .ingest_records(vec![JsonString(r#"{"id":2}"#.to_string())])
        .await
        .unwrap();
    client
        .ingest_records(vec![r#"{"id":3}"#.to_string()])
        .await
        .unwrap();

    let bodies: Vec<_> = requests(&server)
        .await
        .iter()
        .map(|r| body(r).to_string())
        .collect();
    assert_eq!(
        bodies,
        [
            format!(r#"[{{"id":1,"big":{}}}]"#, i64::MAX),
            r#"[{"id":2}]"#.to_string(),
            r#"[{"id":3}]"#.to_string(),
        ]
    );
}

#[tokio::test]
async fn sends_the_provider_headers_and_the_user_agent() {
    setup_tracing();
    let (server, url) = start_mock_server().await.unwrap();
    let sdk = sdk_builder(&url)
        .producer_id("team/app-1")
        .application_name("unary-test-app")
        .build()
        .unwrap();
    let provider = Arc::new(TestProvider {
        extra_headers: vec![("user-agent", "provider/1.0".to_string())],
        ..TestProvider::with(TABLE_NAME, Duration::ZERO, false)
    });
    let client = client(&sdk, &provider, |b| b).await;

    client.ingest_records(records(0..1)).await.unwrap();

    let requests = requests(&server).await;
    let request = &requests[0];
    assert_eq!(header(request, "authorization"), Some("Bearer token-0"));
    assert_eq!(
        header(request, "x-databricks-zerobus-table-name"),
        Some(TABLE_NAME)
    );
    let user_agent = header(request, "user-agent").expect("user-agent");
    assert!(
        user_agent.starts_with(&format!(
            "provider/1.0 {DEFAULT_SDK_IDENTIFIER} producer/team/app-1 unary-test-app"
        )),
        "{user_agent}"
    );
}

#[tokio::test]
async fn provider_producer_token_comes_before_producer_id() {
    setup_tracing();
    let (server, url) = start_mock_server().await.unwrap();
    let sdk = sdk_builder(&url)
        .producer_id("orders")
        .application_name("unary-test-app")
        .build()
        .unwrap();
    let provider = Arc::new(TestProvider {
        extra_headers: vec![("user-agent", "producer/legacy".to_string())],
        ..TestProvider::with(TABLE_NAME, Duration::ZERO, false)
    });
    let client = client(&sdk, &provider, |b| b).await;

    client.ingest_records(records(0..1)).await.unwrap();

    let requests = requests(&server).await;
    let user_agent = header(&requests[0], "user-agent").expect("user-agent");
    assert!(
        user_agent.starts_with(&format!(
            "producer/legacy {DEFAULT_SDK_IDENTIFIER} producer/orders"
        )),
        "{user_agent}"
    );
}

#[tokio::test]
async fn invalid_provider_header_fails_the_call_without_sending_or_retrying() {
    setup_tracing();
    let (server, url) = start_mock_server().await.unwrap();
    let sdk = sdk(&url);
    let provider = Arc::new(TestProvider {
        extra_headers: vec![("x-custom", "bad\nvalue".to_string())],
        ..TestProvider::with(TABLE_NAME, Duration::ZERO, false)
    });
    let client = client(&sdk, &provider, |b| b.recovery_retries(3)).await;

    let error = client.ingest_records(records(0..1)).await.unwrap_err();

    assert!(!error.is_retryable());
    invalid_argument(error);
    assert!(requests(&server).await.is_empty());
    assert_eq!(provider.get_headers_calls(), 1);
}

#[tokio::test]
async fn binary_header_reaches_server_decoded() {
    setup_tracing();
    let (server, url) = start_mock_server().await.unwrap();
    let sdk = sdk_builder(&url).build().unwrap();
    let client = sdk
        .unary_client_builder()
        .table(TABLE_NAME)
        .headers_provider(Arc::new(BinaryHeadersProvider("AP8NCg==")))
        .json()
        .build()
        .await
        .unwrap();

    client.ingest_records(records(0..1)).await.unwrap();

    let requests = requests(&server).await;
    let value = requests[0]
        .metadata
        .get_bin("x-test-bin")
        .map(|value| value.to_bytes().unwrap().to_vec());
    assert_eq!(value, Some(b"\0\xff\r\n".to_vec()));
}

#[tokio::test]
async fn empty_batch_sends_nothing() {
    setup_tracing();
    let (server, url) = start_mock_server().await.unwrap();
    let sdk = sdk(&url);
    let provider = TestProvider::new(TABLE_NAME);
    let client = client(&sdk, &provider, |b| b).await;

    client.ingest_records(Vec::<String>::new()).await.unwrap();

    assert!(requests(&server).await.is_empty());
    assert_eq!(provider.get_headers_calls(), 0);
}

#[tokio::test]
async fn ingest_record_sends_a_batch_of_one() {
    setup_tracing();
    let (server, url) = start_mock_server().await.unwrap();
    let sdk = sdk(&url);
    let client = client(&sdk, &TestProvider::new(TABLE_NAME), |b| b).await;

    client
        .ingest_record(r#"{"id":7}"#.to_string())
        .await
        .unwrap();

    let requests = requests(&server).await;
    assert_eq!(requests.len(), 1);
    assert_eq!(body(&requests[0]), r#"[{"id":7}]"#);
}

// ─── Client-side validation ───────────────────────────────────────────────────

#[tokio::test]
async fn invalid_batches_fail_before_anything_is_sent() {
    setup_tracing();
    let (server, url) = start_mock_server().await.unwrap();
    let sdk = sdk(&url);
    let provider = TestProvider::new(TABLE_NAME);
    let client = client(&sdk, &provider, |b| b.max_ingest_payload_bytes(64)).await;

    let msg = invalid_argument(
        client
            .ingest_record(ProtoBytes(vec![1, 2]))
            .await
            .unwrap_err(),
    );
    assert!(
        msg.contains("record 0") && msg.contains("only JSON"),
        "{msg}"
    );

    let msg = invalid_argument(
        client
            .ingest_records(vec![r#"{"id":1}"#.to_string(), "not json".to_string()])
            .await
            .unwrap_err(),
    );
    assert!(msg.contains("record 1"), "{msg}");

    let msg = invalid_argument(
        client
            .ingest_records(vec![r#"{"a":1},{"a":2}"#.to_string()])
            .await
            .unwrap_err(),
    );
    assert!(msg.contains("record 0"), "{msg}");

    let msg = invalid_argument(client.ingest_records(records(0..10)).await.unwrap_err());
    assert!(msg.contains("exceeds the configured limit of 64"), "{msg}");

    assert!(requests(&server).await.is_empty());
    assert_eq!(provider.get_headers_calls(), 0);
}

#[tokio::test]
async fn payload_limit_counts_the_whole_body() {
    setup_tracing();
    let (server, url) = start_mock_server().await.unwrap();
    let sdk = sdk(&url);
    let provider = TestProvider::new(TABLE_NAME);
    // `[{"id":0},{"id":1}]` is 19 bytes.
    let exact = client(&sdk, &provider, |b| b.max_ingest_payload_bytes(19)).await;
    let too_small = client(&sdk, &provider, |b| b.max_ingest_payload_bytes(18)).await;

    exact.ingest_records(records(0..2)).await.unwrap();
    invalid_argument(too_small.ingest_records(records(0..2)).await.unwrap_err());

    assert_eq!(requests(&server).await.len(), 1);
}

// ─── Retries ──────────────────────────────────────────────────────────────────

#[tokio::test]
async fn retries_retryable_errors_until_success() {
    setup_tracing();
    let (server, url) = start_mock_server().await.unwrap();
    server
        .inject_insert_responses(vec![
            unavailable(),
            error(Status::internal("boom")),
            error(Status::deadline_exceeded("slow")),
        ])
        .await;
    let sdk = sdk(&url);
    let provider = TestProvider::new(TABLE_NAME);
    let client = client(&sdk, &provider, |b| b.recovery_retries(4)).await;

    client.ingest_records(records(0..3)).await.unwrap();

    let requests = requests(&server).await;
    assert_eq!(requests.len(), 4);
    assert!(requests.iter().all(|r| body(r) == body(&requests[0])));
    // A transient error keeps the credential, and every attempt gets fresh headers.
    assert_eq!(provider.invalidations(), 0);
    assert_eq!(provider.get_headers_calls(), 4);
}

#[tokio::test]
async fn exhausted_retries_return_the_last_status() {
    setup_tracing();
    let (server, url) = start_mock_server().await.unwrap();
    server
        .inject_insert_responses(vec![
            unavailable(),
            unavailable(),
            unavailable(),
            error(Status::internal("last")),
        ])
        .await;
    let sdk = sdk(&url);
    let client = client(&sdk, &TestProvider::new(TABLE_NAME), |b| {
        b.recovery_retries(3).recovery_backoff_ms(0)
    })
    .await;

    let error = client.ingest_records(records(0..1)).await.unwrap_err();

    assert!(error.is_retryable());
    assert!(
        error.to_string().contains("InsertRecords failed"),
        "{error}"
    );
    let status = status_of(error);
    assert_eq!(status.code(), GrpcCode::Internal);
    assert_eq!(status.message(), "last");
    assert_eq!(requests(&server).await.len(), 4);
}

#[tokio::test]
async fn does_not_retry_non_retryable_codes() {
    setup_tracing();
    for status in [
        Status::invalid_argument("bad record"),
        Status::not_found("no table"),
        Status::out_of_range("too large"),
        Status::unimplemented("no rpc"),
        Status::failed_precondition("workspace ingestion blocked"),
    ] {
        let (server, url) = start_mock_server().await.unwrap();
        let code = status.code();
        server.inject_insert_responses(vec![error(status)]).await;
        let sdk = sdk(&url);
        let client = client(&sdk, &TestProvider::new(TABLE_NAME), |b| {
            b.recovery_retries(4)
        })
        .await;

        let error = client.ingest_records(records(0..1)).await.unwrap_err();

        assert!(!error.is_retryable(), "{code:?}");
        assert_eq!(status_of(error).code() as i32, code as i32);
        assert_eq!(requests(&server).await.len(), 1, "{code:?}");
    }
}

#[tokio::test]
async fn each_call_has_its_own_retry_budget() {
    setup_tracing();
    let (server, url) = start_mock_server().await.unwrap();
    server
        .inject_insert_responses(vec![
            unavailable(),
            MockInsertResponse::Ok { delay_ms: 0 },
            unavailable(),
        ])
        .await;
    let sdk = sdk(&url);
    let client = client(&sdk, &TestProvider::new(TABLE_NAME), |b| {
        b.recovery_retries(1)
    })
    .await;

    client.ingest_records(records(0..1)).await.unwrap();
    client.ingest_records(records(1..2)).await.unwrap();

    assert_eq!(requests(&server).await.len(), 4);
}

// ─── Authentication ───────────────────────────────────────────────────────────

#[tokio::test]
async fn auth_rejection_invalidates_and_retries_with_a_fresh_credential() {
    setup_tracing();
    let (server, url) = start_mock_server().await.unwrap();
    server
        .inject_insert_responses(vec![error(Status::unauthenticated("expired"))])
        .await;
    let sdk = sdk(&url);
    let provider = TestProvider::new(TABLE_NAME);
    let client = client(&sdk, &provider, |b| b.recovery_retries(3)).await;

    client.ingest_records(records(0..1)).await.unwrap();

    let requests = requests(&server).await;
    assert_eq!(requests.len(), 2);
    assert_eq!(
        header(&requests[0], "authorization"),
        Some("Bearer token-0")
    );
    assert_eq!(
        header(&requests[1], "authorization"),
        Some("Bearer token-1")
    );
    assert_eq!(provider.invalidations(), 1);
}

#[tokio::test]
async fn permission_denied_is_an_auth_rejection() {
    setup_tracing();
    let (server, url) = start_mock_server().await.unwrap();
    server
        .inject_insert_responses(vec![error(Status::permission_denied("no grant"))])
        .await;
    let sdk = sdk(&url);
    let provider = TestProvider::new(TABLE_NAME);
    let client = client(&sdk, &provider, |b| b.recovery_retries(3)).await;

    client.ingest_records(records(0..1)).await.unwrap();

    assert_eq!(requests(&server).await.len(), 2);
    assert_eq!(provider.invalidations(), 1);
}

#[tokio::test]
async fn second_auth_rejection_is_terminal() {
    setup_tracing();
    let (server, url) = start_mock_server().await.unwrap();
    server
        .inject_insert_responses(vec![error(Status::unauthenticated("expired")); 3])
        .await;
    let sdk = sdk(&url);
    let provider = TestProvider::new(TABLE_NAME);
    let client = client(&sdk, &provider, |b| b.recovery_retries(4)).await;

    let error = client.ingest_records(records(0..1)).await.unwrap_err();

    assert_eq!(status_of(error).code(), GrpcCode::Unauthenticated);
    assert_eq!(requests(&server).await.len(), 2);
    assert_eq!(provider.invalidations(), 2);
}

#[tokio::test]
async fn auth_retry_budget_resets_on_every_call() {
    setup_tracing();
    let (server, url) = start_mock_server().await.unwrap();
    server
        .inject_insert_responses(vec![
            error(Status::unauthenticated("expired")),
            MockInsertResponse::Ok { delay_ms: 0 },
            error(Status::unauthenticated("expired")),
        ])
        .await;
    let sdk = sdk(&url);
    let provider = TestProvider::new(TABLE_NAME);
    let client = client(&sdk, &provider, |b| b.recovery_retries(1)).await;

    client.ingest_records(records(0..1)).await.unwrap();
    client.ingest_records(records(1..2)).await.unwrap();

    assert_eq!(requests(&server).await.len(), 4);
    assert_eq!(provider.invalidations(), 2);
}

#[tokio::test]
async fn auth_and_transient_errors_share_the_retry_budget() {
    setup_tracing();
    let (server, url) = start_mock_server().await.unwrap();
    server
        .inject_insert_responses(vec![
            error(Status::unauthenticated("expired")),
            unavailable(),
        ])
        .await;
    let sdk = sdk(&url);

    let provider = TestProvider::new(TABLE_NAME);
    let client = client(&sdk, &provider, |b| b.recovery_retries(2)).await;
    client.ingest_records(records(0..1)).await.unwrap();
    assert_eq!(requests(&server).await.len(), 3);

    server.reset().await;
    server
        .inject_insert_responses(vec![
            error(Status::unauthenticated("expired")),
            unavailable(),
            unavailable(),
        ])
        .await;
    let error = client.ingest_records(records(0..1)).await.unwrap_err();
    assert_eq!(status_of(error).code(), GrpcCode::Unavailable);
    assert_eq!(requests(&server).await.len(), 3);
}

#[tokio::test]
async fn auth_rejection_is_not_retried_without_retries() {
    setup_tracing();
    for (recovery, retries) in [(true, 0), (false, 3)] {
        let (server, url) = start_mock_server().await.unwrap();
        server
            .inject_insert_responses(vec![error(Status::unauthenticated("expired"))])
            .await;
        let sdk = sdk(&url);
        let provider = TestProvider::new(TABLE_NAME);
        let client = client(&sdk, &provider, |b| {
            b.recovery(recovery).recovery_retries(retries)
        })
        .await;

        let error = client.ingest_records(records(0..1)).await.unwrap_err();

        assert_eq!(status_of(error).code(), GrpcCode::Unauthenticated);
        assert_eq!(requests(&server).await.len(), 1);
        // The rejected credential is dropped even when no retry follows, so the
        // caller's next call gets a fresh one.
        assert_eq!(provider.invalidations(), 1);
    }
}

#[tokio::test]
async fn auth_rejection_is_not_retried_when_the_provider_cannot_refresh() {
    setup_tracing();
    let (server, url) = start_mock_server().await.unwrap();
    server
        .inject_insert_responses(vec![error(Status::unauthenticated("revoked")); 2])
        .await;
    let sdk = sdk(&url);
    let provider = TestProvider::fixed(TABLE_NAME);
    let client = client(&sdk, &provider, |b| {
        b.recovery_retries(3).recovery_backoff_ms(0)
    })
    .await;

    let error = client.ingest_records(records(0..1)).await.unwrap_err();

    assert!(!error.is_retryable());
    assert_eq!(status_of(error).code(), GrpcCode::Unauthenticated);
    assert_eq!(requests(&server).await.len(), 1);
    // Like a stream, the rejected credential is still invalidated.
    assert_eq!(provider.invalidations(), 1);
}

#[tokio::test]
async fn transient_errors_are_retried_when_the_provider_cannot_refresh() {
    setup_tracing();
    let (server, url) = start_mock_server().await.unwrap();
    server.inject_insert_responses(vec![unavailable()]).await;
    let sdk = sdk(&url);
    let client = client(&sdk, &TestProvider::fixed(TABLE_NAME), |b| {
        b.recovery_retries(3)
    })
    .await;

    client.ingest_records(records(0..1)).await.unwrap();

    assert_eq!(requests(&server).await.len(), 2);
}

#[tokio::test]
async fn failed_header_fetch_is_retried_and_returned_as_is() {
    setup_tracing();
    let (server, url) = start_mock_server().await.unwrap();
    let sdk = sdk(&url);
    let provider = TestProvider::failing(TABLE_NAME, usize::MAX);
    let failing = client(&sdk, &provider, |b| b.recovery_retries(2)).await;

    let error = failing.ingest_records(records(0..1)).await.unwrap_err();

    assert!(
        matches!(error, ZerobusError::TokenFetchError(_)),
        "{error:?}"
    );
    assert_eq!(provider.get_headers_calls(), 3);
    assert_eq!(provider.invalidations(), 0);
    assert!(requests(&server).await.is_empty());

    // Once the provider recovers, the next attempt sends the batch.
    let provider = TestProvider::failing(TABLE_NAME, 1);
    let recovering = client(&sdk, &provider, |b| b.recovery_retries(2)).await;
    recovering.ingest_records(records(0..1)).await.unwrap();
    assert_eq!(provider.get_headers_calls(), 2);
    assert_eq!(requests(&server).await.len(), 1);
}

#[tokio::test(start_paused = true)]
async fn stalled_invalidation_keeps_the_auth_rejection() {
    setup_tracing();
    let (server, url) = start_mock_server().await.unwrap();
    run_with_paused_time_watchdog_timeout(
        async {
            let gate = Arc::new(MockResponseGate::new());
            server
                .inject_insert_responses(vec![MockInsertResponse::GatedError {
                    status: Status::unauthenticated("expired"),
                    gate: Arc::clone(&gate),
                }])
                .await;
            let sdk = sdk(&url);
            let provider = Arc::new(TestProvider::with(TABLE_NAME, Duration::ZERO, true));
            let client = client(&sdk, &provider, |b| {
                b.recovery_retries(0).server_lack_of_ack_timeout_ms(2_000)
            })
            .await;
            let call = client.ingest_records(records(0..1));
            tokio::pin!(call);
            let drive = async {
                while requests(&server).await.is_empty() {
                    tokio::task::yield_now().await;
                }
                tokio::time::advance(Duration::from_secs(1)).await;
                gate.release();
                provider.invalidation_armed.notified().await;
                tokio::time::advance(Duration::from_millis(999)).await;
            };
            tokio::select! {
                result = &mut call => panic!("invalidation ended early: {result:?}"),
                () = drive => {}
            }
            assert!(futures::poll!(&mut call).is_pending());
            tokio::time::advance(Duration::from_millis(2)).await;
            let std::task::Poll::Ready(result) = futures::poll!(&mut call) else {
                panic!("invalidation outlived the attempt deadline");
            };
            assert_eq!(
                status_of(result.unwrap_err()).code(),
                GrpcCode::Unauthenticated
            );
            assert_eq!(provider.invalidations(), 1);
            assert_eq!(provider.get_headers_calls(), 1);
            assert_eq!(requests(&server).await.len(), 1);
        },
        Duration::from_secs(60),
    )
    .await;
}

#[tokio::test]
async fn oauth_client_mints_once_and_remints_after_a_rejection() {
    setup_tracing();
    let (server, url) = start_mock_server().await.unwrap();
    let (oauth, uc_url) = start_mock_oauth_server().await;
    oauth
        .set_responses(vec![
            MockTokenResponse::ok("token-a"),
            MockTokenResponse::ok("token-b"),
        ])
        .await;
    let sdk = ZerobusSdk::builder()
        .endpoint(&url)
        .unity_catalog_url(uc_url)
        .no_tls()
        .build()
        .unwrap();
    let client = sdk
        .unary_client_builder()
        .table(TABLE_NAME)
        .oauth("client-id", "client-secret")
        .json()
        .recovery_backoff_ms(10)
        .build()
        .await
        .unwrap();

    client.ingest_records(records(0..1)).await.unwrap();
    client.ingest_records(records(1..2)).await.unwrap();
    assert_eq!(oauth.mint_count(), 1, "the cached token is reused");

    server
        .inject_insert_responses(vec![error(Status::unauthenticated("revoked"))])
        .await;
    client.ingest_records(records(2..3)).await.unwrap();

    let requests = requests(&server).await;
    let tokens: Vec<_> = requests
        .iter()
        .map(|r| header(r, "authorization").unwrap())
        .collect();
    assert_eq!(
        tokens,
        [
            "Bearer token-a",
            "Bearer token-a",
            "Bearer token-a",
            "Bearer token-b"
        ]
    );
    assert!(requests
        .iter()
        .all(|r| header(r, "x-databricks-zerobus-table-name") == Some(TABLE_NAME)));
    assert_eq!(oauth.mint_count(), 2);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn concurrent_calls_rejected_with_one_token_mint_one_new_token() {
    setup_tracing();
    let (server, url) = start_mock_server().await.unwrap();
    let (oauth, uc_url) = start_mock_oauth_server().await;
    oauth
        .set_responses(vec![
            MockTokenResponse::ok("token-1"),
            MockTokenResponse::ok("token-2"),
            MockTokenResponse::ok("token-3"),
        ])
        .await;
    // Both calls send token-1. The test releases the first call's rejection, so
    // its retry gets token-2, before it releases the second call's rejection.
    let (first_gate, second_gate) = (
        Arc::new(MockResponseGate::new()),
        Arc::new(MockResponseGate::new()),
    );
    let rejected = |gate: &Arc<MockResponseGate>| MockInsertResponse::GatedError {
        status: Status::unauthenticated("expired"),
        gate: Arc::clone(gate),
    };
    server
        .inject_insert_responses(vec![rejected(&first_gate), rejected(&second_gate)])
        .await;
    let sdk = ZerobusSdk::builder()
        .endpoint(&url)
        .unity_catalog_url(uc_url)
        .no_tls()
        .build()
        .unwrap();
    let client = Arc::new(
        sdk.unary_client_builder()
            .table(TABLE_NAME)
            .oauth("client-id", "client-secret")
            .json()
            .recovery_backoff_ms(10)
            .build()
            .await
            .unwrap(),
    );
    let spawn_call = |ids: std::ops::Range<i32>| {
        let client = Arc::clone(&client);
        tokio::spawn(async move { client.ingest_records(records(ids)).await })
    };

    let first = spawn_call(0..1);
    wait_for_requests(&server, 1, |_| true).await;
    let second = spawn_call(1..2);
    wait_for_requests(&server, 2, |_| true).await;
    first_gate.release();
    bounded(first).await.unwrap().unwrap();
    second_gate.release();
    bounded(second).await.unwrap().unwrap();

    // The second rejection must not drop token-2, which the first call's retry
    // was served after the same token-1 was rejected.
    let tokens: Vec<_> = requests(&server)
        .await
        .iter()
        .map(|r| header(r, "authorization").unwrap().to_string())
        .collect();
    assert_eq!(
        tokens,
        [
            "Bearer token-1",
            "Bearer token-1",
            "Bearer token-2",
            "Bearer token-2"
        ]
    );
    assert_eq!(oauth.mint_count(), 2);
}

#[tokio::test(start_paused = true)]
async fn hung_oauth_refresh_gets_half_the_attempt_timeout_and_falls_back_to_the_cached_token() {
    setup_tracing();
    let (server, url) = start_mock_server().await.unwrap();
    run_with_paused_time_watchdog_timeout(
        async {
            let (oauth, uc_url) = start_mock_oauth_server().await;
            let refresh_armed = Arc::new(tokio::sync::Notify::new());
            oauth
                .set_responses(vec![
                    MockTokenResponse::ok("token-1").with_expires_in(Some("12")),
                    MockTokenResponse::Hang.signalling(&refresh_armed),
                ])
                .await;
            let sdk = ZerobusSdk::builder()
                .endpoint(&url)
                .unity_catalog_url(uc_url)
                .no_tls()
                .build()
                .unwrap();
            let client = sdk
                .unary_client_builder()
                .table(TABLE_NAME)
                .oauth("client-id", "client-secret")
                .json()
                .recovery(false)
                .server_lack_of_ack_timeout_ms(2_000)
                .build()
                .await
                .unwrap();
            client.ingest_records(records(0..1)).await.unwrap();
            assert_eq!(oauth.mint_count(), 1);
            tokio::time::advance(Duration::from_secs(7)).await;
            let call = client.ingest_records(records(1..2));
            tokio::pin!(call);
            let drive = async {
                refresh_armed.notified().await;
                tokio::time::advance(Duration::from_millis(999)).await;
            };
            tokio::select! {
                result = &mut call => panic!("hung refresh ended early: {result:?}"),
                () = drive => {}
            }
            assert!(futures::poll!(&mut call).is_pending());
            tokio::time::advance(Duration::from_millis(2)).await;
            call.await
                .expect("the half-budget must leave time for cached-token ingestion");
            assert_eq!(oauth.mint_count(), 2);
            let requests = requests(&server).await;
            assert_eq!(requests.len(), 2);
            assert!(requests
                .iter()
                .all(|r| header(r, "authorization") == Some("Bearer token-1")));
        },
        Duration::from_secs(60),
    )
    .await;
}

#[tokio::test]
async fn personal_access_token_sends_the_bearer_and_table_headers() {
    setup_tracing();
    let (server, url) = start_mock_server().await.unwrap();
    let sdk = sdk(&url);
    let client = sdk
        .unary_client_builder()
        .table(TABLE_NAME)
        .personal_access_token("dapi-test-token")
        .json()
        .recovery(false)
        .build()
        .await
        .unwrap();

    client.ingest_records(records(0..1)).await.unwrap();

    let requests = requests(&server).await;
    assert_eq!(requests.len(), 1);
    assert_eq!(
        header(&requests[0], "authorization"),
        Some("Bearer dapi-test-token")
    );
    assert_eq!(
        header(&requests[0], "x-databricks-zerobus-table-name"),
        Some(TABLE_NAME)
    );
}

#[tokio::test]
async fn rejected_personal_access_token_is_not_retried() {
    setup_tracing();
    let (server, url) = start_mock_server().await.unwrap();
    server
        .inject_insert_responses(vec![error(Status::unauthenticated("revoked token")); 2])
        .await;
    let sdk = sdk(&url);
    let client = sdk
        .unary_client_builder()
        .table(TABLE_NAME)
        .personal_access_token("dapi-test-token")
        .json()
        .recovery(true)
        .recovery_retries(3)
        .recovery_backoff_ms(0)
        .build()
        .await
        .unwrap();

    let error = client.ingest_records(records(0..1)).await.unwrap_err();

    assert!(!error.is_retryable());
    assert_eq!(status_of(error).code(), GrpcCode::Unauthenticated);
    assert_eq!(requests(&server).await.len(), 1);
}

#[tokio::test]
async fn no_auth_sends_no_credentials() {
    setup_tracing();
    let (server, url) = start_mock_server().await.unwrap();
    let sdk = sdk(&url);
    let client = sdk
        .unary_client_builder()
        .table(TABLE_NAME)
        .no_auth()
        .json()
        .build()
        .await
        .unwrap();

    client.ingest_records(records(0..1)).await.unwrap();

    let requests = requests(&server).await;
    assert_eq!(header(&requests[0], "authorization"), None);
    assert_eq!(requests[0].table_name.as_deref(), Some(TABLE_NAME));
}

// ─── Timeouts ─────────────────────────────────────────────────────────────────

#[tokio::test]
async fn attempt_timeout_reports_deadline_exceeded() {
    setup_tracing();
    let (server, url) = start_mock_server().await.unwrap();
    server
        .inject_insert_responses(vec![MockInsertResponse::Hang])
        .await;
    let sdk = sdk(&url);
    let client = client(&sdk, &TestProvider::new(TABLE_NAME), |b| {
        b.recovery(false).server_lack_of_ack_timeout_ms(1_000)
    })
    .await;

    let started = Instant::now();
    let error = bounded(client.ingest_records(records(0..1)))
        .await
        .unwrap_err();
    let elapsed = started.elapsed();

    assert!(error.is_retryable());
    assert_eq!(status_of(error).code(), GrpcCode::DeadlineExceeded);
    // Below twice the timeout, loose enough for a loaded CI runner.
    assert!(
        elapsed >= Duration::from_secs(1) && elapsed < Duration::from_millis(1_900),
        "{elapsed:?}"
    );
    assert_eq!(requests(&server).await.len(), 1);
}

#[tokio::test]
async fn timed_out_attempt_is_retried() {
    setup_tracing();
    let (server, url) = start_mock_server().await.unwrap();
    server
        .inject_insert_responses(vec![MockInsertResponse::Hang])
        .await;
    let sdk = sdk(&url);
    let provider = TestProvider::new(TABLE_NAME);
    let client = client(&sdk, &provider, |b| {
        b.recovery_retries(2).server_lack_of_ack_timeout_ms(300)
    })
    .await;

    bounded(client.ingest_records(records(0..1))).await.unwrap();

    assert_eq!(requests(&server).await.len(), 2);
    assert_eq!(provider.invalidations(), 0);
    assert_eq!(provider.get_headers_calls(), 2);
}

#[tokio::test]
async fn late_success_is_reported_as_a_timeout() {
    setup_tracing();
    let (server, url) = start_mock_server().await.unwrap();
    server
        .inject_insert_responses(vec![MockInsertResponse::Ok { delay_ms: 800 }])
        .await;
    let sdk = sdk(&url);
    let client = client(&sdk, &TestProvider::new(TABLE_NAME), |b| {
        b.recovery(false).server_lack_of_ack_timeout_ms(300)
    })
    .await;

    // The server may still write this batch: a timeout leaves it unknown.
    let error = bounded(client.ingest_records(records(0..1)))
        .await
        .unwrap_err();

    assert_eq!(status_of(error).code(), GrpcCode::DeadlineExceeded);
}

#[tokio::test]
async fn response_within_the_timeout_succeeds() {
    setup_tracing();
    let (server, url) = start_mock_server().await.unwrap();
    server
        .inject_insert_responses(vec![MockInsertResponse::Ok { delay_ms: 200 }])
        .await;
    let sdk = sdk(&url);
    let client = client(&sdk, &TestProvider::new(TABLE_NAME), |b| {
        b.recovery(false).server_lack_of_ack_timeout_ms(1_000)
    })
    .await;

    client.ingest_records(records(0..1)).await.unwrap();
}

#[tokio::test(start_paused = true)]
async fn slow_headers_provider_counts_toward_the_attempt_timeout() {
    setup_tracing();
    let (server, url) = start_mock_server().await.unwrap();
    run_with_paused_time_watchdog_timeout(
        async {
            let sdk = sdk(&url);
            let provider = Arc::new(TestProvider::with(
                TABLE_NAME,
                Duration::from_secs(5),
                false,
            ));
            let client = client(&sdk, &provider, |b| {
                b.recovery(false).server_lack_of_ack_timeout_ms(300)
            })
            .await;
            let call = client.ingest_records(records(0..1));
            tokio::pin!(call);
            let drive = async {
                provider.headers_armed.notified().await;
                tokio::time::advance(Duration::from_millis(299)).await;
            };
            tokio::select! {
                result = &mut call => panic!("attempt ended before its deadline: {result:?}"),
                () = drive => {}
            }
            assert!(futures::poll!(&mut call).is_pending());
            tokio::time::advance(Duration::from_millis(2)).await;
            let std::task::Poll::Ready(result) = futures::poll!(&mut call) else {
                panic!("headers retrieval outlived the attempt deadline");
            };
            assert_eq!(
                status_of(result.unwrap_err()).code(),
                GrpcCode::DeadlineExceeded
            );
            assert_eq!(provider.get_headers_calls(), 1);
            assert_eq!(provider.invalidations(), 0);
            assert!(requests(&server).await.is_empty());
        },
        Duration::from_secs(60),
    )
    .await;
}

// ─── Connections ──────────────────────────────────────────────────────────────

#[tokio::test]
async fn build_sends_nothing_and_the_first_call_connects() {
    setup_tracing();
    let (server, url) = start_mock_server().await.unwrap();
    let proxy = FaultProxy::start(&url).await;
    let sdk = sdk(&proxy.url);
    let client = client(&sdk, &TestProvider::new(TABLE_NAME), |b| b).await;

    tokio::time::sleep(Duration::from_millis(100)).await;
    assert_eq!(proxy.accepted(), 0);

    client.ingest_records(records(0..1)).await.unwrap();
    assert_eq!(proxy.accepted(), 1);
    assert_eq!(requests(&server).await.len(), 1);
}

#[tokio::test]
async fn unreachable_server_is_a_retryable_unavailable_error() {
    setup_tracing();
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let url = format!("http://{}", listener.local_addr().unwrap());
    drop(listener);
    let sdk = sdk(&url);
    let client = client(&sdk, &TestProvider::new(TABLE_NAME), |b| b.recovery(false)).await;

    let error = bounded(client.ingest_records(records(0..1)))
        .await
        .unwrap_err();

    assert!(error.is_retryable());
    assert_eq!(status_of(error).code(), GrpcCode::Unavailable);
}

#[tokio::test]
async fn missing_tls_file_fails_the_first_call_without_sending_or_retrying() {
    setup_tracing();
    let (server, url) = start_mock_server().await.unwrap();
    let dir = tempfile::tempdir().unwrap();
    let settings = TlsSettings::new()
        .without_native_roots()
        .with_ca_certificate_file(dir.path().join("missing-ca.pem"))
        .with_domain_name("localhost");
    let sdk = ZerobusSdk::builder()
        .endpoint(&url)
        .unity_catalog_url("https://mock-uc.com")
        .tls_config(Arc::new(settings))
        .build()
        .unwrap();
    let provider = TestProvider::new(TABLE_NAME);
    let client = client(&sdk, &provider, |b| b.recovery_retries(3)).await;

    let error = bounded(client.ingest_records(records(0..1)))
        .await
        .unwrap_err();

    assert!(!error.is_retryable());
    invalid_argument(error);
    assert_eq!(provider.get_headers_calls(), 1);
    assert!(requests(&server).await.is_empty());
}

#[tokio::test]
async fn header_failure_precedes_tls_file_error() {
    setup_tracing();
    let (server, url) = start_mock_server().await.unwrap();
    let dir = tempfile::tempdir().unwrap();
    let settings = TlsSettings::new()
        .without_native_roots()
        .with_ca_certificate_file(dir.path().join("missing-ca.pem"))
        .with_domain_name("localhost");
    let sdk = ZerobusSdk::builder()
        .endpoint(&url)
        .unity_catalog_url("https://mock-uc.com")
        .tls_config(Arc::new(settings))
        .build()
        .unwrap();
    let provider = TestProvider::failing(TABLE_NAME, 1);
    let client = client(&sdk, &provider, |b| b.recovery(false)).await;

    let error = bounded(client.ingest_records(records(0..1)))
        .await
        .unwrap_err();

    assert!(
        matches!(&error, ZerobusError::TokenFetchError(_)),
        "{error:?}"
    );
    assert_eq!(provider.get_headers_calls(), 1);
    assert!(requests(&server).await.is_empty());
}

#[tokio::test]
async fn unary_clients_of_one_sdk_share_one_connection() {
    setup_tracing();
    let (server, url) = start_mock_server().await.unwrap();
    let sdk = sdk(&url);
    let first = client(&sdk, &TestProvider::new(TABLE_NAME), |b| b).await;
    let second = client(&sdk, &TestProvider::new(OTHER_TABLE_NAME), |b| b).await;

    for id in 0..3 {
        first.ingest_records(records(id..id + 1)).await.unwrap();
        second.ingest_records(records(id..id + 1)).await.unwrap();
    }

    assert_eq!(requests(&server).await.len(), 6);
    assert_eq!(server.get_insert_connection_count().await, 1);
}

#[tokio::test]
async fn separate_sdks_use_separate_connections() {
    setup_tracing();
    let (server, url) = start_mock_server().await.unwrap();
    let (first_sdk, second_sdk) = (sdk(&url), sdk(&url));
    let provider = TestProvider::new(TABLE_NAME);
    let first = client(&first_sdk, &provider, |b| b).await;
    let second = client(&second_sdk, &provider, |b| b).await;

    first.ingest_records(records(0..1)).await.unwrap();
    second.ingest_records(records(1..2)).await.unwrap();

    assert_eq!(server.get_insert_connection_count().await, 2);
}

#[tokio::test]
async fn unary_and_streams_never_share_a_connection() {
    setup_tracing();
    for connection_per_stream in [false, true] {
        let (server, url) = start_mock_server().await.unwrap();
        server
            .inject_responses(
                TABLE_NAME,
                vec![MockResponse::CreateStream {
                    stream_id: "stream".to_string(),
                    delay_ms: 0,
                }],
            )
            .await;
        let sdk = sdk_builder(&url)
            .connection_per_stream(connection_per_stream)
            .build()
            .unwrap();
        let provider = TestProvider::new(TABLE_NAME);
        let mut stream = sdk
            .stream_builder()
            .table(TABLE_NAME)
            .headers_provider(Arc::clone(&provider) as Arc<dyn HeadersProvider>)
            .json()
            .build()
            .await
            .unwrap();
        let unary = client(&sdk, &provider, |b| b).await;

        unary.ingest_records(records(0..1)).await.unwrap();

        let stream_peers = server.get_connection_addresses().await;
        let unary_peers: HashSet<_> = requests(&server)
            .await
            .iter()
            .filter_map(|r| r.remote_addr)
            .collect();
        assert_eq!(stream_peers.len(), 1);
        assert_eq!(unary_peers.len(), 1);
        assert!(
            stream_peers.is_disjoint(&unary_peers),
            "connection_per_stream={connection_per_stream}"
        );
        stream.close().await.unwrap();
    }
}

#[tokio::test]
async fn reconnects_after_the_connection_is_closed() {
    setup_tracing();
    let (server, url) = start_mock_server().await.unwrap();
    let proxy = FaultProxy::start(&url).await;
    let sdk = sdk(&proxy.url);
    let client = client(&sdk, &TestProvider::new(TABLE_NAME), |b| {
        b.recovery_retries(3)
    })
    .await;

    client.ingest_records(records(0..1)).await.unwrap();
    proxy.sever();
    tokio::time::sleep(Duration::from_millis(100)).await;
    client.ingest_records(records(1..2)).await.unwrap();

    assert_eq!(proxy.accepted(), 2);
    assert_eq!(server.get_insert_connection_count().await, 2);
}

#[tokio::test]
async fn keepalive_replaces_a_silently_dropped_connection() {
    setup_tracing();
    let (server, url) = start_mock_server().await.unwrap();
    let proxy = FaultProxy::start(&url).await;
    let sdk = sdk_builder(&proxy.url)
        .unary_keepalive(Duration::from_millis(300), Duration::from_millis(300))
        .build()
        .unwrap();
    let client = client(&sdk, &TestProvider::new(TABLE_NAME), |b| {
        b.recovery_retries(2).server_lack_of_ack_timeout_ms(10_000)
    })
    .await;

    bounded(client.ingest_records(records(0..1))).await.unwrap();
    proxy.black_hole();
    let started = Instant::now();
    bounded(client.ingest_records(records(1..2))).await.unwrap();
    let elapsed = started.elapsed();

    // The keepalive, not the 10 s attempt timeout, detected the dead connection.
    assert!(elapsed < Duration::from_secs(3), "{elapsed:?}");
    assert_eq!(proxy.accepted(), 2);
    // The black hole swallowed the first attempt of the second call.
    assert_eq!(requests(&server).await.len(), 2);
}

#[tokio::test(start_paused = true)]
async fn keepalive_waits_the_timeout_for_the_ping_reply() {
    setup_tracing();
    let (server, url) = start_mock_server().await.unwrap();
    run_with_paused_time_watchdog_timeout(
        async {
            let proxy = FaultProxy::start(&url).await;
            let sdk = sdk_builder(&proxy.url)
                .unary_keepalive(Duration::from_millis(200), Duration::from_millis(1_500))
                .build()
                .unwrap();
            let provider = TestProvider::new(TABLE_NAME);
            let client = client(&sdk, &provider, |b| {
                b.recovery_retries(2)
                    .recovery_backoff_ms(100)
                    .server_lack_of_ack_timeout_ms(10_000)
            })
            .await;
            client.ingest_records(records(0..1)).await.unwrap();
            assert_eq!(requests(&server).await.len(), 1);
            assert_eq!(proxy.accepted(), 1);
            proxy.black_hole();
            tokio::time::advance(Duration::from_secs(2)).await;
            let (started, ended, _failure) = client.arm_retry_backoff_notifications();
            let backoff_started = started.notified();
            let backoff_ended = ended.notified();
            tokio::pin!(backoff_started, backoff_ended);
            let call = client.ingest_records(records(1..2));
            tokio::pin!(call);
            tokio::select! {
                result = &mut call => panic!("early ping result: {result:?}"),
                () = proxy.signals.client_ping_dropped.notified() => {}
            }
            assert!(futures::poll!(&mut backoff_started).is_pending());
            tokio::time::advance(Duration::from_millis(1_499)).await;
            assert!(proxy.probe(), "connection closed early");
            let closed = proxy.signals.client_closed.notified();
            tokio::pin!(closed);
            // This peer PING/PONG polls the transport at the new time without
            // acknowledging the outstanding keepalive PING.
            tokio::select! {
                result = &mut call => panic!("early ping result: {result:?}"),
                () = &mut backoff_started => {
                    panic!("retry began before the ping-reply timeout");
                }
                () = &mut closed => panic!("connection closed early"),
                () = proxy.signals.client_probe_acked.notified() => {}
            }
            assert!(futures::poll!(&mut backoff_started).is_pending());
            assert_eq!(proxy.accepted(), 1);
            assert_eq!(requests(&server).await.len(), 1);
            tokio::time::advance(Duration::from_millis(2)).await;
            if proxy.probe() {
                tokio::select! {
                    () = proxy.signals.client_probe_acked.notified() => {
                        panic!("connection outlived its reply timeout");
                    }
                    () = &mut closed => {}
                }
            }
            tokio::select! {
                result = &mut call => panic!("call skipped retry: {result:?}"),
                () = &mut backoff_started => {}
            }
            assert!(futures::poll!(&mut backoff_ended).is_pending());
            tokio::time::advance(Duration::from_millis(201)).await;
            assert!(futures::poll!(&mut call).is_pending());
            assert!(futures::poll!(&mut backoff_ended).is_ready());
            call.await.unwrap();
            assert_eq!(proxy.accepted(), 2);
            assert_eq!(requests(&server).await.len(), 2);
            assert_eq!(provider.get_headers_calls(), 3);
        },
        Duration::from_secs(60),
    )
    .await;
}

#[tokio::test(start_paused = true)]
async fn recovers_when_the_attempt_timeout_is_shorter_than_the_keepalive() {
    setup_tracing();
    let (server, url) = start_mock_server().await.unwrap();
    run_with_paused_time_watchdog_timeout(
        async {
            let proxy = FaultProxy::start(&url).await;
            let sdk = sdk_builder(&proxy.url)
                .unary_keepalive(Duration::from_millis(1_000), Duration::from_millis(500))
                .build()
                .unwrap();
            let provider = TestProvider::new(TABLE_NAME);
            let client = client(&sdk, &provider, |b| {
                b.recovery_retries(6)
                    .recovery_backoff_ms(100)
                    .server_lack_of_ack_timeout_ms(600)
            })
            .await;
            client.ingest_records(records(0..1)).await.unwrap();
            assert_eq!(proxy.accepted(), 1);
            assert_eq!(requests(&server).await.len(), 1);
            assert_eq!(provider.get_headers_calls(), 1);
            let seed_headers = proxy.headers(0).await;
            assert_eq!(seed_headers.0, 0);
            proxy.black_hole();
            let (started, ended, mut first_error) = client.arm_retry_backoff_notifications();
            let first_backoff_started = started.notified();
            let first_backoff_ended = ended.notified();
            tokio::pin!(first_backoff_started, first_backoff_ended);
            let call = client.ingest_records(records(1..2));
            tokio::pin!(call);
            let first_headers = tokio::select! {
                result = &mut call => panic!("early dropped-call result: {result:?}"),
                headers = proxy.headers(1) => headers
            };
            assert_eq!(first_headers.0, seed_headers.0);
            assert!(first_headers.1 > seed_headers.1);
            tokio::time::advance(Duration::from_millis(599)).await;
            proxy.assert_open().await;
            assert_eq!(
                proxy.signals.ping_count.load(Ordering::SeqCst),
                0,
                "keepalive ping preceded the first attempt timeout"
            );
            assert!(futures::poll!(&mut call).is_pending());
            assert!(futures::poll!(&mut first_backoff_started).is_pending());
            tokio::time::advance(Duration::from_millis(2)).await;
            assert!(futures::poll!(&mut call).is_pending());
            assert!(futures::poll!(&mut first_backoff_started).is_ready());
            assert_eq!(
                status_of(first_error.try_recv().unwrap()).code(),
                GrpcCode::DeadlineExceeded,
                "first failure must be the attempt deadline"
            );
            assert!(futures::poll!(&mut first_backoff_ended).is_pending());
            tokio::time::advance(Duration::from_millis(201)).await;
            assert!(futures::poll!(&mut call).is_pending());
            assert!(futures::poll!(&mut first_backoff_ended).is_ready());
            let (started, ended, mut second_error) = client.arm_retry_backoff_notifications();
            let second_backoff_started = started.notified();
            let second_backoff_ended = ended.notified();
            tokio::pin!(second_backoff_started, second_backoff_ended);
            tokio::select! {
                result = &mut call => panic!("early dropped-call result: {result:?}"),
                headers = proxy.headers(2) => {
                    assert_eq!(headers.0, first_headers.0);
                    assert!(headers.1 > first_headers.1);
                }
            }
            tokio::time::advance(Duration::from_millis(199)).await;
            tokio::select! {
                result = &mut call => panic!("early dropped-call result: {result:?}"),
                () = proxy.signals.client_ping_dropped.notified() => {}
            }
            assert_eq!(proxy.signals.ping_count.load(Ordering::SeqCst), 1);
            tokio::time::advance(Duration::from_millis(402)).await;
            assert!(futures::poll!(&mut call).is_pending());
            assert!(futures::poll!(&mut second_backoff_started).is_ready());
            assert_eq!(
                status_of(second_error.try_recv().unwrap()).code(),
                GrpcCode::DeadlineExceeded,
                "second failure must be the attempt deadline"
            );
            proxy.assert_open().await;
            assert!(futures::poll!(&mut second_backoff_ended).is_pending());
            assert_eq!(proxy.accepted(), 1);
            tokio::time::advance(Duration::from_millis(99)).await;
            let connection_closed = async {
                if proxy.probe() {
                    tokio::select! {
                        () = proxy.signals.client_probe_acked.notified() => {
                            panic!("connection outlived its reply timeout");
                        }
                        () = proxy.signals.client_closed.notified() => {}
                    }
                } else if proxy.signals.closed_count.load(Ordering::SeqCst) == 0 {
                    proxy.signals.client_closed.notified().await;
                }
            };
            tokio::select! {
                result = &mut call => panic!("early retry result: {result:?}"),
                () = connection_closed => {}
            }
            assert_eq!(proxy.accepted(), 1);
            tokio::time::advance(Duration::from_millis(201)).await;
            assert!(futures::poll!(&mut call).is_pending());
            assert!(futures::poll!(&mut second_backoff_ended).is_ready());
            call.await.unwrap();
            assert_eq!(proxy.accepted(), 2);
            assert_eq!(requests(&server).await.len(), 2);
            assert_eq!(provider.get_headers_calls(), 4);
            assert_eq!(provider.invalidations(), 0);
        },
        Duration::from_secs(60),
    )
    .await;
}

#[tokio::test(start_paused = true)]
async fn without_a_keepalive_ping_a_dropped_connection_only_times_out() {
    setup_tracing();
    let (server, url) = start_mock_server().await.unwrap();
    run_with_paused_time_watchdog_timeout(
        async {
            let proxy = FaultProxy::start(&url).await;
            // The default keepalive (30 s) cannot fire within these attempts.
            let sdk = sdk(&proxy.url);
            let provider = TestProvider::new(TABLE_NAME);
            let client = client(&sdk, &provider, |b| {
                b.recovery_retries(1).server_lack_of_ack_timeout_ms(300)
            })
            .await;
            client.ingest_records(records(0..1)).await.unwrap();
            assert_eq!(proxy.accepted(), 1);
            assert_eq!(requests(&server).await.len(), 1);
            assert_eq!(provider.get_headers_calls(), 1);
            let seed_headers = proxy.headers(0).await;
            assert_eq!(seed_headers.0, 0);

            proxy.black_hole();
            let (started, ended, _failure) = client.arm_retry_backoff_notifications();
            let backoff_started = started.notified();
            let backoff_ended = ended.notified();
            tokio::pin!(backoff_started, backoff_ended);
            let call = client.ingest_records(records(1..2));
            tokio::pin!(call);
            let first_headers = tokio::select! {
                result = &mut call => panic!("early dropped-call result: {result:?}"),
                headers = proxy.headers(1) => headers
            };
            assert_eq!(first_headers.0, seed_headers.0);
            assert!(first_headers.1 > seed_headers.1);
            tokio::time::advance(Duration::from_millis(299)).await;
            assert!(futures::poll!(&mut call).is_pending());
            assert!(futures::poll!(&mut backoff_started).is_pending());
            tokio::time::advance(Duration::from_millis(2)).await;
            assert!(futures::poll!(&mut call).is_pending());
            assert!(futures::poll!(&mut backoff_started).is_ready());
            assert!(futures::poll!(&mut backoff_ended).is_pending());
            assert_eq!(provider.get_headers_calls(), 2);

            tokio::time::advance(Duration::from_millis(20)).await;
            assert!(futures::poll!(&mut call).is_pending());
            assert!(futures::poll!(&mut backoff_ended).is_ready());
            assert_eq!(provider.get_headers_calls(), 3);
            let retry_headers = tokio::select! {
                biased;
                headers = proxy.headers(2) => headers,
                result = &mut call => panic!("retry ended before sending: {result:?}")
            };
            assert_eq!(
                retry_headers.0, first_headers.0,
                "retry replaced the original socket"
            );
            assert!(
                retry_headers.1 > first_headers.1,
                "retry reused a cancelled stream ID"
            );
            tokio::time::advance(Duration::from_millis(299)).await;
            assert!(futures::poll!(&mut call).is_pending());
            tokio::time::advance(Duration::from_millis(2)).await;
            let std::task::Poll::Ready(result) = futures::poll!(&mut call) else {
                panic!("dropped connection outlived both attempt deadlines");
            };
            assert_eq!(
                status_of(result.unwrap_err()).code(),
                GrpcCode::DeadlineExceeded
            );
            assert_eq!(
                proxy.accepted(),
                1,
                "both attempts must use the dead connection"
            );
            assert_eq!(requests(&server).await.len(), 1);
            assert_eq!(provider.invalidations(), 0);
        },
        Duration::from_secs(60),
    )
    .await;
}

// ─── Retry timing ─────────────────────────────────────────────────────────────

#[tokio::test(start_paused = true)]
async fn every_retry_waits_the_backoff() {
    setup_tracing();
    let (server, url) = start_mock_server().await.unwrap();
    run_with_paused_time_watchdog_timeout(
        async {
            let gates: Vec<_> = (0..3).map(|_| Arc::new(MockResponseGate::new())).collect();
            let statuses = [
                Status::unavailable("first failure"),
                Status::internal("second failure"),
                Status::unavailable("third failure"),
            ];
            server
                .inject_insert_responses(
                    statuses
                        .into_iter()
                        .zip(&gates)
                        .map(|(status, gate)| MockInsertResponse::GatedError {
                            status,
                            gate: Arc::clone(gate),
                        })
                        .collect(),
                )
                .await;
            let sdk = sdk(&url);
            let provider = TestProvider::new(TABLE_NAME);
            let client = client(&sdk, &provider, |b| {
                b.recovery_retries(4).recovery_backoff_ms(250)
            })
            .await;
            let call = client.ingest_records(records(0..1));
            tokio::pin!(call);
            for (index, gate) in gates.iter().enumerate() {
                let request_count = index + 1;
                let (started, ended, _failure) = client.arm_retry_backoff_notifications();
                let backoff_ended = ended.notified();
                tokio::pin!(backoff_ended);
                let drive = async {
                    while requests(&server).await.len() < request_count {
                        tokio::task::yield_now().await;
                    }
                    gate.release();
                    started.notified().await;
                };
                tokio::select! {
                    result = &mut call => panic!("call ended during retry {index}: {result:?}"),
                    () = drive => {}
                }
                assert!(
                    futures::poll!(&mut backoff_ended).is_pending(),
                    "retry {index} skipped its server-error backoff"
                );
                assert_eq!(requests(&server).await.len(), request_count);
                tokio::time::advance(Duration::from_millis(249)).await;
                assert!(futures::poll!(&mut call).is_pending());
                assert!(
                    futures::poll!(&mut backoff_ended).is_pending(),
                    "retry {index} preceded the configured minimum"
                );
                assert_eq!(requests(&server).await.len(), request_count);
                tokio::time::advance(Duration::from_millis(252)).await;
                assert!(futures::poll!(&mut call).is_pending());
                assert!(
                    futures::poll!(&mut backoff_ended).is_ready(),
                    "retry {index} missed the configured maximum"
                );
            }
            call.await.unwrap();
            let received = requests(&server).await;
            assert_eq!(received.len(), 4);
            assert!(received
                .iter()
                .all(|request| body(request) == body(&received[0])));
            assert_eq!(provider.get_headers_calls(), 4);
            assert_eq!(provider.invalidations(), 0);
        },
        Duration::from_secs(60),
    )
    .await;
}

type Configure = fn(UnaryClientBuilder<'_>) -> UnaryClientBuilder<'_>;

#[tokio::test]
async fn errors_that_are_not_retried_return_without_waiting() {
    setup_tracing();
    let cases: [(&str, Status, Configure); 4] = [
        ("non-retryable code", Status::invalid_argument("bad"), |b| b),
        ("recovery off", Status::unavailable("busy"), |b| {
            b.recovery(false)
        }),
        ("no retries", Status::unavailable("busy"), |b| {
            b.recovery_retries(0)
        }),
        (
            "auth rejection without retries",
            Status::unauthenticated("expired"),
            |b| b.recovery_retries(0),
        ),
    ];
    for (name, status, configure) in cases {
        let (server, url) = start_mock_server().await.unwrap();
        server.inject_insert_responses(vec![error(status)]).await;
        let sdk = sdk(&url);
        let client = client(&sdk, &TestProvider::new(TABLE_NAME), |b| {
            configure(b.recovery_retries(4).recovery_backoff_ms(2_000))
        })
        .await;

        let started = Instant::now();
        client.ingest_records(records(0..1)).await.unwrap_err();

        // Well below the 2 s backoff, so any wait would show.
        assert!(
            started.elapsed() < Duration::from_secs(1),
            "{name}: {:?}",
            started.elapsed()
        );
        assert_eq!(requests(&server).await.len(), 1, "{name}");
    }
}

// ─── Multithreading ───────────────────────────────────────────────────────────

#[tokio::test(flavor = "multi_thread", worker_threads = 8)]
async fn concurrent_calls_on_a_multi_thread_runtime_arrive_intact() {
    setup_tracing();
    let (server, url) = start_mock_server().await.unwrap();
    server
        .inject_insert_responses(
            (0..64)
                .map(|i| MockInsertResponse::Ok {
                    delay_ms: i % 5 * 10,
                })
                .collect(),
        )
        .await;
    let sdk = sdk(&url);
    let client = Arc::new(client(&sdk, &TestProvider::new(TABLE_NAME), |b| b).await);

    let calls: Vec<_> = (0..64)
        .map(|task| {
            let client = Arc::clone(&client);
            tokio::spawn(
                async move { client.ingest_records(records(task * 5..task * 5 + 5)).await },
            )
        })
        .collect();
    for call in calls {
        call.await.unwrap().unwrap();
    }

    let received: HashSet<String> = requests(&server)
        .await
        .iter()
        .map(|r| body(r).to_string())
        .collect();
    let expected: HashSet<String> = (0..64)
        .map(|task| format!("[{}]", records(task * 5..task * 5 + 5).join(",")))
        .collect();
    assert_eq!(received, expected);
    // The set hides duplicates; the count shows each batch was sent once.
    assert_eq!(requests(&server).await.len(), 64);
    assert_eq!(server.get_insert_connection_count().await, 1);
}

#[test]
fn calls_from_many_os_threads_through_one_client() {
    setup_tracing();
    let runtime = tokio::runtime::Builder::new_multi_thread()
        .worker_threads(4)
        .enable_all()
        .build()
        .unwrap();
    let (server, client) = runtime.block_on(async {
        let (server, url) = start_mock_server().await.unwrap();
        let sdk = sdk(&url);
        let client = client(&sdk, &TestProvider::new(TABLE_NAME), |b| b).await;
        (server, Arc::new(client))
    });

    // Each OS thread blocks on the shared runtime, as a synchronous binding does.
    let threads: Vec<_> = (0..16)
        .map(|thread| {
            let handle = runtime.handle().clone();
            let client = Arc::clone(&client);
            std::thread::spawn(move || {
                for call in 0..5 {
                    let first = thread * 100 + call * 10;
                    handle
                        .block_on(client.ingest_records(records(first..first + 3)))
                        .unwrap();
                }
            })
        })
        .collect();
    for thread in threads {
        thread.join().unwrap();
    }

    runtime.block_on(async {
        let received: HashSet<String> = requests(&server)
            .await
            .iter()
            .map(|r| body(r).to_string())
            .collect();
        let expected: HashSet<String> = (0..16)
            .flat_map(|thread| (0..5).map(move |call| thread * 100 + call * 10))
            .map(|first| format!("[{}]", records(first..first + 3).join(",")))
            .collect();
        assert_eq!(received, expected);
        assert_eq!(requests(&server).await.len(), 80);
        assert_eq!(server.get_insert_connection_count().await, 1);
    });
}

#[tokio::test(flavor = "multi_thread", worker_threads = 8)]
async fn calls_on_one_client_run_in_parallel() {
    setup_tracing();
    let (server, url) = start_mock_server().await.unwrap();
    server
        .inject_insert_responses(vec![MockInsertResponse::Ok { delay_ms: 5_000 }])
        .await;
    let sdk = sdk(&url);
    let client = Arc::new(client(&sdk, &TestProvider::new(TABLE_NAME), |b| b).await);

    let slow = {
        let client = Arc::clone(&client);
        tokio::spawn(async move { client.ingest_records(records(0..1)).await })
    };
    wait_for_requests(&server, 1, |_| true).await;
    client.ingest_records(records(1..2)).await.unwrap();

    assert!(
        !slow.is_finished(),
        "the second call waited for the first one"
    );
    slow.await.unwrap().unwrap();
    assert_eq!(requests(&server).await.len(), 2);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 8)]
async fn concurrent_calls_on_one_client_have_independent_retry_budgets() {
    setup_tracing();
    let (server, url) = start_mock_server().await.unwrap();
    let gate = Arc::new(MockResponseGate::new());
    let gated_unavailable = MockInsertResponse::GatedError {
        status: Status::unavailable("server busy"),
        gate: Arc::clone(&gate),
    };
    server
        .inject_insert_responses(vec![gated_unavailable; 4])
        .await;
    let sdk = sdk(&url);
    let client = Arc::new(
        client(&sdk, &TestProvider::new(TABLE_NAME), |b| {
            b.recovery_retries(2)
        })
        .await,
    );
    let spawn_call = |ids: std::ops::Range<i32>| {
        let client = Arc::clone(&client);
        tokio::spawn(async move { client.ingest_records(records(ids)).await })
    };

    // Each round fails one attempt of each call, so each call absorbs 2 of the 4
    // failures; a budget per client would fail a call.
    let first = spawn_call(0..1);
    let second = spawn_call(1..2);
    for attempts in [2, 4] {
        wait_for_requests(&server, attempts, |_| true).await;
        gate.release();
        gate.release();
    }

    bounded(first).await.unwrap().unwrap();
    bounded(second).await.unwrap().unwrap();
    assert_eq!(requests(&server).await.len(), 6);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 8)]
async fn concurrent_calls_have_independent_retry_budgets() {
    setup_tracing();
    let (server, url) = start_mock_server().await.unwrap();
    let sdk = sdk(&url);
    // Table i fails i times before it succeeds; with 4 retries, table 5 fails.
    let tables: Vec<String> = (0..6).map(|i| format!("cat.schema.table_{i}")).collect();
    for (failures, table) in tables.iter().enumerate() {
        server
            .inject_insert_responses_for_table(table, vec![unavailable(); failures])
            .await;
    }
    let mut calls = Vec::new();
    for table in &tables {
        let client = client(&sdk, &TestProvider::new(table), |b| {
            b.recovery_retries(4).recovery_backoff_ms(100)
        })
        .await;
        calls.push(tokio::spawn(async move {
            client.ingest_records(records(0..1)).await
        }));
    }

    let results: Vec<_> = futures::future::join_all(calls).await;

    let requests = requests(&server).await;
    for (failures, (table, result)) in tables.iter().zip(results).enumerate() {
        let attempts = requests
            .iter()
            .filter(|r| r.table_name.as_deref() == Some(table.as_str()))
            .count();
        assert_eq!(attempts, (failures + 1).min(5), "{table}");
        assert_eq!(result.unwrap().is_ok(), failures <= 4, "{table}");
    }
}

#[tokio::test(start_paused = true)]
async fn a_retrying_client_does_not_delay_another() {
    setup_tracing();
    let (server, url) = start_mock_server().await.unwrap();
    run_with_paused_time_watchdog_timeout(
        async {
            let gates: Vec<_> = (0..3).map(|_| Arc::new(MockResponseGate::new())).collect();
            server
                .inject_insert_responses_for_table(
                    TABLE_NAME,
                    gates
                        .iter()
                        .map(|gate| MockInsertResponse::GatedError {
                            status: Status::unavailable("retrying client"),
                            gate: Arc::clone(gate),
                        })
                        .collect(),
                )
                .await;
            let sdk = sdk(&url);
            let retrying = client(&sdk, &TestProvider::new(TABLE_NAME), |b| {
                b.recovery_retries(4).recovery_backoff_ms(500)
            })
            .await;
            let healthy = client(&sdk, &TestProvider::new(OTHER_TABLE_NAME), |b| b).await;
            let retrying_call = retrying.ingest_records(records(0..1));
            tokio::pin!(retrying_call);

            for (index, gate) in gates.iter().enumerate() {
                let (started, ended, _failure) = retrying.arm_retry_backoff_notifications();
                let backoff_ended = ended.notified();
                tokio::pin!(backoff_ended);
                let arm_backoff = async {
                    gate.wait_until_entered().await;
                    gate.release();
                    started.notified().await;
                };
                tokio::select! {
                    result = &mut retrying_call => panic!("early retry result: {result:?}"),
                    () = arm_backoff => {}
                }
                assert!(
                    futures::poll!(&mut backoff_ended).is_pending(),
                    "retry {index} skipped its backoff"
                );
                if index == 0 {
                    let healthy_calls = async {
                        for id in 0..10 {
                            healthy.ingest_records(records(id..id + 1)).await.unwrap();
                        }
                    };
                    tokio::select! {
                        result = &mut retrying_call => panic!("early retry result: {result:?}"),
                        () = healthy_calls => {}
                    }
                    assert!(futures::poll!(&mut backoff_ended).is_pending());
                    let received = requests(&server).await;
                    assert_eq!(
                        received
                            .iter()
                            .filter(|r| r.table_name.as_deref() == Some(TABLE_NAME))
                            .count(),
                        1
                    );
                    assert_eq!(
                        received
                            .iter()
                            .filter(|r| r.table_name.as_deref() == Some(OTHER_TABLE_NAME))
                            .count(),
                        10
                    );
                }
                tokio::time::advance(Duration::from_millis(499)).await;
                assert!(futures::poll!(&mut retrying_call).is_pending());
                assert!(
                    futures::poll!(&mut backoff_ended).is_pending(),
                    "retry {index} preceded its 500ms minimum"
                );
                tokio::time::advance(Duration::from_millis(502)).await;
                assert!(futures::poll!(&mut retrying_call).is_pending());
                assert!(
                    futures::poll!(&mut backoff_ended).is_ready(),
                    "retry {index} missed its configured maximum"
                );
            }
            retrying_call.await.unwrap();
            let received = requests(&server).await;
            let count = |table: &str| {
                received
                    .iter()
                    .filter(|request| request.table_name.as_deref() == Some(table))
                    .count()
            };
            assert_eq!(count(TABLE_NAME), 4);
            assert_eq!(count(OTHER_TABLE_NAME), 10);
        },
        Duration::from_secs(60),
    )
    .await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 8)]
async fn concurrent_clients_keep_their_own_table() {
    setup_tracing();
    let (server, url) = start_mock_server().await.unwrap();
    let sdk = sdk(&url);
    let first = Arc::new(client(&sdk, &TestProvider::new(TABLE_NAME), |b| b).await);
    let second = Arc::new(client(&sdk, &TestProvider::new(OTHER_TABLE_NAME), |b| b).await);

    let mut calls = Vec::new();
    for id in 0..10 {
        for (client, offset) in [(Arc::clone(&first), 0), (Arc::clone(&second), 1000)] {
            calls.push(tokio::spawn(async move {
                client
                    .ingest_records(records(offset + id..offset + id + 1))
                    .await
            }));
        }
    }
    for call in calls {
        call.await.unwrap().unwrap();
    }

    let requests = requests(&server).await;
    assert_eq!(requests.len(), 20);
    for request in &requests {
        let table = request.table_name.as_deref().unwrap();
        assert_eq!(
            header(request, "x-databricks-zerobus-table-name"),
            Some(table)
        );
        let value: serde_json::Value = serde_json::from_str(body(request)).unwrap();
        let id = value[0]["id"].as_i64().unwrap();
        assert_eq!(table == OTHER_TABLE_NAME, id >= 1000, "{table} got id {id}");
    }
}
