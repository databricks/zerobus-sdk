mod mock_oauth;
mod utils;

use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::Arc;
use std::time::Duration;

use databricks_zerobus_ingest_sdk::{IdpTokenCallback, IdpTokenSupplier, NoTlsConfig, ZerobusSdk};
use mock_oauth::{start_mock_oauth_server, MockTokenResponse};
use prost_types::DescriptorProto;
use tokio::time::timeout;
use utils::{BinaryHeadersProvider, TestHeadersProvider};
use zerobus_test_support::mock_grpc::start_mock_server;

const TABLE_NAME: &str = "test_catalog.test_schema.test_table";

fn sdk(endpoint: String) -> ZerobusSdk {
    ZerobusSdk::builder()
        .endpoint(endpoint)
        .unity_catalog_url("https://mock-uc.com")
        .tls_config(Arc::new(NoTlsConfig))
        .build()
        .expect("build SDK")
}

#[tokio::test]
async fn create_ingest_flush_and_resume_continues_offsets() {
    let (server, endpoint) = start_mock_server().await.expect("start mock");
    let sdk = sdk(endpoint);

    let mut stream = sdk
        .persistent_stream_builder()
        .table(TABLE_NAME)
        .headers_provider(Arc::new(TestHeadersProvider::default()))
        .json()
        .recovery(false)
        .build()
        .await
        .expect("create persistent stream");
    let stream_id = stream.stream_id().expect("stream id").to_owned();

    assert_eq!(
        stream
            .ingest_record_offset(r#"{"id":1}"#.to_string())
            .await
            .unwrap(),
        0
    );
    assert_eq!(
        stream
            .ingest_record_offset(r#"{"id":2}"#.to_string())
            .await
            .unwrap(),
        1
    );
    stream.flush().await.expect("flush");
    assert_eq!(
        server.persistent_committed_offset(&stream_id).await,
        Some(1)
    );
    stream.close().await.expect("close");

    let mut resumed = sdk
        .persistent_stream_builder()
        .table(TABLE_NAME)
        .headers_provider(Arc::new(TestHeadersProvider::default()))
        .json()
        .recovery(false)
        .resume(stream_id.clone())
        .await
        .expect("resume persistent stream");
    assert_eq!(resumed.resume_watermark(), Some(1));
    assert_eq!(
        resumed
            .ingest_record_offset(r#"{"id":3}"#.to_string())
            .await
            .unwrap(),
        2
    );
    resumed.flush().await.expect("flush resumed stream");
    resumed.close().await.expect("close resumed stream");
    assert_eq!(
        server.persistent_committed_offset(&stream_id).await,
        Some(2)
    );
}

#[tokio::test]
async fn personal_access_token_creates_and_resumes() {
    let (server, endpoint) = start_mock_server().await.expect("start mock");
    let sdk = sdk(endpoint);
    let builder = || {
        sdk.persistent_stream_builder()
            .table(TABLE_NAME)
            .personal_access_token("dapi-test-token")
            .json()
            .recovery(false)
    };

    let mut stream = builder().build().await.expect("create persistent stream");
    let stream_id = stream.stream_id().expect("stream id").to_owned();
    stream
        .ingest_record_offset(r#"{"id":1}"#.to_string())
        .await
        .unwrap();
    stream.flush().await.expect("flush");
    stream.close().await.expect("close");

    let mut resumed = builder()
        .resume(stream_id.clone())
        .await
        .expect("resume persistent stream");
    assert_eq!(resumed.resume_watermark(), Some(0));
    resumed.close().await.expect("close resumed stream");
    assert_eq!(
        server.persistent_committed_offset(&stream_id).await,
        Some(0)
    );
    let auth = server.get_auth_headers().await;
    assert_eq!(auth.len(), 2, "one capture for build, one for resume");
    for captured in &auth {
        assert_eq!(
            captured.authorization.as_deref(),
            Some("Bearer dapi-test-token")
        );
        assert_eq!(captured.table_name.as_deref(), Some(TABLE_NAME));
    }
}

/// An IdP token supplier that counts how often the SDK calls it.
fn counting_supplier(token: &'static str) -> (IdpTokenSupplier, Arc<AtomicUsize>) {
    let calls = Arc::new(AtomicUsize::new(0));
    let counter = Arc::clone(&calls);
    let call: IdpTokenCallback = Arc::new(move || {
        counter.fetch_add(1, Ordering::SeqCst);
        Box::pin(async move { Ok(token.to_string()) })
    });
    (IdpTokenSupplier::new(call), calls)
}

/// Build, ingest and close a federated persistent stream, then resume it with the
/// same supplier. Returns the stream id.
async fn federated_create_and_resume(
    sdk: &ZerobusSdk,
    supplier: &IdpTokenSupplier,
    client_id: Option<&str>,
) -> String {
    let builder = || {
        sdk.persistent_stream_builder()
            .table(TABLE_NAME)
            .federated_auth(supplier.clone(), client_id.map(str::to_string))
            .json()
            .recovery(false)
    };
    let mut stream = builder().build().await.expect("create persistent stream");
    let stream_id = stream.stream_id().expect("stream id").to_owned();
    stream
        .ingest_record_offset(r#"{"id":1}"#.to_string())
        .await
        .unwrap();
    stream.flush().await.expect("flush");
    stream.close().await.expect("close");

    let mut resumed = builder()
        .resume(stream_id.clone())
        .await
        .expect("resume persistent stream");
    assert_eq!(resumed.resume_watermark(), Some(0));
    resumed.close().await.expect("close resumed stream");
    stream_id
}

#[tokio::test]
async fn federated_auth_creates_and_resumes() {
    for client_id in [None, Some("11111111-2222-3333-4444-555555555555")] {
        let (server, endpoint) = start_mock_server().await.expect("start mock");
        let (oauth, uc_url) = start_mock_oauth_server().await;
        oauth
            .set_responses(vec![MockTokenResponse::ok("dbx-federated-token")])
            .await;
        let sdk = ZerobusSdk::builder()
            .endpoint(endpoint)
            .unity_catalog_url(uc_url)
            .tls_config(Arc::new(NoTlsConfig))
            .build()
            .expect("build SDK");
        let (supplier, calls) = counting_supplier("idp-jwt");

        let stream_id = federated_create_and_resume(&sdk, &supplier, client_id).await;

        assert_eq!(
            server.persistent_committed_offset(&stream_id).await,
            Some(0)
        );
        // Build and resume share the SDK's token cache: one IdP call, one exchange.
        assert_eq!(calls.load(Ordering::SeqCst), 1, "one IdP token fetch");
        let requests = oauth.requests().await;
        assert_eq!(requests.len(), 1, "one token exchange");
        assert_eq!(
            requests[0].form_value("grant_type"),
            Some("urn:ietf:params:oauth:grant-type:token-exchange")
        );
        assert_eq!(requests[0].form_value("subject_token"), Some("idp-jwt"));
        assert_eq!(
            requests[0].form_value("client_id"),
            client_id,
            "client_id is sent only for workload identity federation"
        );
        let auth = server.get_auth_headers().await;
        assert_eq!(auth.len(), 2, "one capture for build, one for resume");
        for captured in &auth {
            assert_eq!(
                captured.authorization.as_deref(),
                Some("Bearer dbx-federated-token"),
                "the stream must use the exchanged token, never the IdP token"
            );
            assert_eq!(captured.table_name.as_deref(), Some(TABLE_NAME));
        }
    }
}

#[tokio::test]
async fn federated_auth_distinct_suppliers_do_not_share_a_token() {
    let (server, endpoint) = start_mock_server().await.expect("start mock");
    let (oauth, uc_url) = start_mock_oauth_server().await;
    oauth
        .set_responses(vec![
            MockTokenResponse::ok("dbx-token-a"),
            MockTokenResponse::ok("dbx-token-b"),
        ])
        .await;
    let sdk = ZerobusSdk::builder()
        .endpoint(endpoint)
        .unity_catalog_url(uc_url)
        .tls_config(Arc::new(NoTlsConfig))
        .build()
        .expect("build SDK");
    let (supplier_a, calls_a) = counting_supplier("idp-jwt-a");
    let (supplier_b, calls_b) = counting_supplier("idp-jwt-b");

    federated_create_and_resume(&sdk, &supplier_a, None).await;
    federated_create_and_resume(&sdk, &supplier_b, None).await;

    // Account-level entries key by the supplier's identity, on persistent streams
    // as on ephemeral ones: a distinct supplier is a distinct identity.
    assert_eq!(calls_a.load(Ordering::SeqCst), 1);
    assert_eq!(calls_b.load(Ordering::SeqCst), 1);
    let subjects: Vec<_> = oauth
        .requests()
        .await
        .iter()
        .map(|r| r.form_value("subject_token").map(str::to_string))
        .collect();
    assert_eq!(
        subjects,
        vec![Some("idp-jwt-a".to_string()), Some("idp-jwt-b".to_string())]
    );
    // Each identity's build and resume carry its own exchanged token.
    let bearers: Vec<_> = server
        .get_auth_headers()
        .await
        .into_iter()
        .map(|a| a.authorization)
        .collect();
    let expected = |t: &str| Some(format!("Bearer {t}"));
    assert_eq!(
        bearers,
        vec![
            expected("dbx-token-a"),
            expected("dbx-token-a"),
            expected("dbx-token-b"),
            expected("dbx-token-b"),
        ]
    );
}

#[tokio::test]
async fn federated_auth_rejection_reexchanges_once() {
    for resume in [false, true] {
        let (server, endpoint) = start_mock_server().await.expect("start mock");
        let (oauth, uc_url) = start_mock_oauth_server().await;
        oauth
            .set_responses(vec![
                MockTokenResponse::ok("dbx-token-0"),
                MockTokenResponse::ok("dbx-token-1"),
            ])
            .await;
        let sdk = ZerobusSdk::builder()
            .endpoint(endpoint)
            .unity_catalog_url(uc_url)
            .tls_config(Arc::new(NoTlsConfig))
            .build()
            .expect("build SDK");
        let (supplier, calls) = counting_supplier("idp-jwt");
        let builder = || {
            sdk.persistent_stream_builder()
                .table(TABLE_NAME)
                .federated_auth(supplier.clone(), None)
                .json()
                .recovery(true)
                .recovery_retries(1)
                .recovery_backoff_ms(0)
        };
        let stream_id = if resume {
            let mut created = builder().build().await.expect("create persistent stream");
            let id = created.stream_id().expect("stream id").to_owned();
            created.close().await.expect("close");
            id
        } else {
            String::new()
        };
        let before = server.get_auth_headers().await.len();

        server.reject_next_persistent_open_unauthenticated();
        let mut stream = if resume {
            builder().resume(stream_id).await
        } else {
            builder().build().await
        }
        .expect("the retry after a rejection should succeed");
        stream.close().await.expect("close");

        // The rejected token is invalidated and exchanged once more; the retry carries it.
        assert_eq!(calls.load(Ordering::SeqCst), 2, "resume={resume}");
        assert_eq!(oauth.requests().await.len(), 2, "resume={resume}");
        let bearers: Vec<_> = server.get_auth_headers().await[before..]
            .iter()
            .map(|a| a.authorization.clone())
            .collect();
        assert_eq!(
            bearers,
            vec![
                Some("Bearer dbx-token-0".to_string()),
                Some("Bearer dbx-token-1".to_string())
            ],
            "resume={resume}"
        );
    }
}

#[tokio::test]
async fn resume_unknown_stream_fails() {
    let (_server, endpoint) = start_mock_server().await.expect("start mock");
    let result = sdk(endpoint)
        .persistent_stream_builder()
        .table(TABLE_NAME)
        .headers_provider(Arc::new(TestHeadersProvider::default()))
        .json()
        .recovery(false)
        .resume("missing-stream")
        .await;
    assert!(result.is_err());
}

#[tokio::test]
async fn resume_without_committed_records_starts_at_offset_zero() {
    let (_server, endpoint) = start_mock_server().await.expect("start mock");
    let sdk = sdk(endpoint);

    let mut created = sdk
        .persistent_stream_builder()
        .table(TABLE_NAME)
        .headers_provider(Arc::new(TestHeadersProvider::default()))
        .json()
        .recovery(false)
        .build()
        .await
        .expect("create persistent stream");
    let stream_id = created.stream_id().expect("stream id").to_owned();
    assert_eq!(created.resume_watermark(), None);
    created.close().await.expect("close created stream");

    let mut resumed = sdk
        .persistent_stream_builder()
        .table(TABLE_NAME)
        .headers_provider(Arc::new(TestHeadersProvider::default()))
        .json()
        .recovery(false)
        .resume(stream_id)
        .await
        .expect("resume empty persistent stream");
    assert_eq!(resumed.resume_watermark(), None);
    assert_eq!(
        resumed
            .ingest_record_offset(r#"{"id":1}"#.to_string())
            .await
            .expect("ingest after resume"),
        0
    );
    resumed.flush().await.expect("flush resumed stream");
    resumed.close().await.expect("close resumed stream");
}

#[tokio::test]
async fn batch_uses_one_offset_and_acknowledges_every_record() {
    let (server, endpoint) = start_mock_server().await.expect("start mock");
    let mut stream = sdk(endpoint)
        .persistent_stream_builder()
        .table(TABLE_NAME)
        .headers_provider(Arc::new(TestHeadersProvider::default()))
        .json()
        .recovery(false)
        .build()
        .await
        .expect("create persistent stream");
    let stream_id = stream.stream_id().expect("stream id").to_owned();

    let offset = stream
        .ingest_records_offset([
            r#"{"id":1}"#.to_string(),
            r#"{"id":2}"#.to_string(),
            r#"{"id":3}"#.to_string(),
        ])
        .await
        .expect("ingest batch")
        .expect("non-empty batch offset");
    assert_eq!(offset, 0);
    stream
        .wait_for_offset(offset)
        .await
        .expect("wait for batch");
    assert_eq!(server.get_write_count().await, 3);
    assert_eq!(
        server.persistent_committed_offset(&stream_id).await,
        Some(0)
    );
    stream.close().await.expect("close stream");
}

#[tokio::test]
async fn persistent_stream_offsets_are_isolated_by_stream_id() {
    let (server, endpoint) = start_mock_server().await.expect("start mock");
    let sdk = sdk(endpoint);

    let mut first = sdk
        .persistent_stream_builder()
        .table(TABLE_NAME)
        .headers_provider(Arc::new(TestHeadersProvider::default()))
        .json()
        .recovery(false)
        .build()
        .await
        .expect("create first stream");
    let mut second = sdk
        .persistent_stream_builder()
        .table(TABLE_NAME)
        .headers_provider(Arc::new(TestHeadersProvider::default()))
        .json()
        .recovery(false)
        .build()
        .await
        .expect("create second stream");
    let first_id = first.stream_id().expect("first stream id").to_owned();
    let second_id = second.stream_id().expect("second stream id").to_owned();
    assert_ne!(first_id, second_id);

    assert_eq!(
        first
            .ingest_record_offset(r#"{"id":1}"#.to_string())
            .await
            .expect("ingest first record"),
        0
    );
    assert_eq!(
        first
            .ingest_record_offset(r#"{"id":2}"#.to_string())
            .await
            .expect("ingest second record"),
        1
    );
    assert_eq!(
        second
            .ingest_record_offset(r#"{"id":3}"#.to_string())
            .await
            .expect("ingest other stream record"),
        0
    );
    first.flush().await.expect("flush first stream");
    second.flush().await.expect("flush second stream");

    assert_eq!(server.persistent_committed_offset(&first_id).await, Some(1));
    assert_eq!(
        server.persistent_committed_offset(&second_id).await,
        Some(0)
    );
    first.close().await.expect("close first stream");
    second.close().await.expect("close second stream");
}

#[tokio::test]
async fn create_without_stream_id_fails() {
    let (server, endpoint) = start_mock_server().await.expect("start mock");
    server.omit_next_persistent_stream_id().await;

    let result = sdk(endpoint)
        .persistent_stream_builder()
        .table(TABLE_NAME)
        .headers_provider(Arc::new(TestHeadersProvider::default()))
        .json()
        .recovery(false)
        .build()
        .await;
    assert!(result.is_err());
}

#[tokio::test]
async fn unexpected_open_response_fails() {
    let (server, endpoint) = start_mock_server().await.expect("start mock");
    server.send_unexpected_next_persistent_open_response().await;

    let result = sdk(endpoint)
        .persistent_stream_builder()
        .table(TABLE_NAME)
        .headers_provider(Arc::new(TestHeadersProvider::default()))
        .json()
        .recovery(false)
        .build()
        .await;
    assert!(result.is_err());
}

#[tokio::test]
async fn lost_ack_is_reconciled_from_resume_watermark() {
    let (server, endpoint) = start_mock_server().await.expect("start mock");
    let mut stream = sdk(endpoint)
        .persistent_stream_builder()
        .table(TABLE_NAME)
        .headers_provider(Arc::new(TestHeadersProvider::default()))
        .json()
        .recovery(true)
        .recovery_backoff_ms(0)
        .recovery_timeout_ms(1_000)
        .recovery_retries(2)
        .flush_timeout_ms(5_000)
        .build()
        .await
        .expect("create persistent stream");
    let stream_id = stream.stream_id().expect("stream id").to_owned();
    server.fail_next_persistent_ack_after_commit();

    let offset = stream
        .ingest_record_offset(r#"{"id":1}"#.to_string())
        .await
        .expect("queue record");
    timeout(Duration::from_secs(5), stream.wait_for_offset(offset))
        .await
        .expect("recovery timed out")
        .expect("lost ACK should reconcile during recovery");

    assert_eq!(server.get_write_count().await, 1);
    assert_eq!(
        server.persistent_committed_offset(&stream_id).await,
        Some(0)
    );
    assert_eq!(
        stream
            .ingest_record_offset(r#"{"id":2}"#.to_string())
            .await
            .expect("ingest after recovery"),
        1
    );
    stream.flush().await.expect("flush after recovery");
    stream.close().await.expect("close recovered stream");
}

#[tokio::test]
async fn federated_recovery_reuses_the_cached_token() {
    let (server, endpoint) = start_mock_server().await.expect("start mock");
    let (oauth, uc_url) = start_mock_oauth_server().await;
    oauth
        .set_responses(vec![MockTokenResponse::ok("dbx-federated-token")])
        .await;
    let sdk = ZerobusSdk::builder()
        .endpoint(endpoint)
        .unity_catalog_url(uc_url)
        .tls_config(Arc::new(NoTlsConfig))
        .build()
        .expect("build SDK");
    let (supplier, calls) = counting_supplier("idp-jwt");
    let mut stream = sdk
        .persistent_stream_builder()
        .table(TABLE_NAME)
        .federated_auth(supplier, None)
        .json()
        .recovery(true)
        .recovery_backoff_ms(0)
        .recovery_timeout_ms(1_000)
        .recovery_retries(2)
        .flush_timeout_ms(5_000)
        .build()
        .await
        .expect("create persistent stream");
    let stream_id = stream.stream_id().expect("stream id").to_owned();
    server.fail_next_persistent_ack_after_commit();

    let offset = stream
        .ingest_record_offset(r#"{"id":1}"#.to_string())
        .await
        .expect("queue record");
    timeout(Duration::from_secs(5), stream.wait_for_offset(offset))
        .await
        .expect("recovery timed out")
        .expect("lost ACK should reconcile during recovery");
    stream.close().await.expect("close recovered stream");

    assert_eq!(
        server.persistent_committed_offset(&stream_id).await,
        Some(0)
    );
    // The reconnect resumes by id with the cached exchanged token: no new IdP call
    // and no new exchange.
    let auth = server.get_auth_headers().await;
    assert!(auth.len() >= 2, "the stream reconnected at least once");
    assert!(auth
        .iter()
        .all(|a| a.authorization.as_deref() == Some("Bearer dbx-federated-token")));
    assert_eq!(calls.load(Ordering::SeqCst), 1);
    assert_eq!(oauth.requests().await.len(), 1);
}

#[tokio::test]
async fn lost_ack_fails_when_recovery_is_disabled() {
    let (server, endpoint) = start_mock_server().await.expect("start mock");
    let mut stream = sdk(endpoint)
        .persistent_stream_builder()
        .table(TABLE_NAME)
        .headers_provider(Arc::new(TestHeadersProvider::default()))
        .json()
        .recovery(false)
        .flush_timeout_ms(5_000)
        .build()
        .await
        .expect("create persistent stream");
    server.fail_next_persistent_ack_after_commit();

    let offset = stream
        .ingest_record_offset(r#"{"id":1}"#.to_string())
        .await
        .expect("queue record");
    let result = timeout(Duration::from_secs(5), stream.wait_for_offset(offset))
        .await
        .expect("failure propagation timed out");
    assert!(result.is_err());
    assert!(stream.is_closed());
    stream.close().await.expect("close remains idempotent");
}

#[tokio::test]
async fn resume_with_mismatched_record_type_fails() {
    let (_server, endpoint) = start_mock_server().await.expect("start mock");
    let sdk = sdk(endpoint);
    let mut created = sdk
        .persistent_stream_builder()
        .table(TABLE_NAME)
        .headers_provider(Arc::new(TestHeadersProvider::default()))
        .json()
        .recovery(false)
        .build()
        .await
        .expect("create JSON persistent stream");
    let stream_id = created.stream_id().expect("stream id").to_owned();
    created.close().await.expect("close created stream");

    let result = sdk
        .persistent_stream_builder()
        .table(TABLE_NAME)
        .headers_provider(Arc::new(TestHeadersProvider::default()))
        .compiled_proto(DescriptorProto::default())
        .recovery(false)
        .resume(stream_id)
        .await;
    assert!(result.is_err());
}

#[tokio::test]
async fn binary_header_reaches_server_decoded() {
    let (server, endpoint) = start_mock_server().await.expect("start mock");
    let sdk = sdk(endpoint);
    let mut stream = sdk
        .persistent_stream_builder()
        .table(TABLE_NAME)
        .headers_provider(Arc::new(BinaryHeadersProvider("AP8NCg==")))
        .json()
        .recovery(false)
        .build()
        .await
        .expect("create persistent stream");
    stream.close().await.expect("close");
    assert_eq!(
        server.get_test_bin_headers().await,
        vec![Some(b"\0\xff\r\n".to_vec())]
    );
}
