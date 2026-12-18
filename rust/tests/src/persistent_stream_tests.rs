mod utils;

use std::sync::Arc;
use std::time::Duration;

use databricks_zerobus_ingest_sdk::{NoTlsConfig, ZerobusSdk};
use prost_types::DescriptorProto;
use tokio::time::timeout;
use utils::{BinaryHeadersProvider, TestHeadersProvider};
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
async fn seeded_create_numbers_records_from_the_seed() {
    let (server, endpoint) = start_mock_server().await.expect("start mock");
    let sdk = sdk(endpoint);
    let builder = || {
        sdk.persistent_stream_builder()
            .table(TABLE_NAME)
            .headers_provider(Arc::new(TestHeadersProvider::default()))
            .json()
            .recovery(false)
    };

    let mut stream = builder()
        .offset_id_seed(100)
        .build()
        .await
        .expect("create seeded persistent stream");
    let stream_id = stream.stream_id().expect("stream id").to_owned();
    assert_eq!(stream.resume_watermark(), Some(99));
    for expected in [100, 101] {
        assert_eq!(
            stream
                .ingest_record_offset(format!(r#"{{"id":{expected}}}"#))
                .await
                .unwrap(),
            expected
        );
    }
    stream.flush().await.expect("flush");
    assert_eq!(
        server.persistent_committed_offset(&stream_id).await,
        Some(101)
    );
    stream.close().await.expect("close");

    let mut resumed = builder()
        .resume(stream_id.clone())
        .await
        .expect("resume seeded persistent stream");
    assert_eq!(resumed.resume_watermark(), Some(101));
    assert_eq!(
        resumed
            .ingest_record_offset(r#"{"id":102}"#.to_string())
            .await
            .unwrap(),
        102
    );
    resumed.flush().await.expect("flush resumed stream");
    resumed.close().await.expect("close resumed stream");
}

#[tokio::test]
async fn seeded_create_resumed_before_any_commit_continues_at_the_seed() {
    let (_server, endpoint) = start_mock_server().await.expect("start mock");
    let sdk = sdk(endpoint);
    let builder = || {
        sdk.persistent_stream_builder()
            .table(TABLE_NAME)
            .headers_provider(Arc::new(TestHeadersProvider::default()))
            .json()
            .recovery(false)
            .flush_timeout_ms(1_000)
    };

    let mut created = builder()
        .offset_id_seed(100)
        .build()
        .await
        .expect("create seeded persistent stream");
    let stream_id = created.stream_id().expect("stream id").to_owned();
    // Nothing below the seed belongs to this stream, so waiting on it returns at once.
    timeout(Duration::from_secs(1), created.wait_for_offset(99))
        .await
        .expect("wait below the seed should not block")
        .expect("wait below the seed");
    created.close().await.expect("close created stream");

    let mut resumed = builder()
        .resume(stream_id)
        .await
        .expect("resume seeded persistent stream");
    assert_eq!(resumed.resume_watermark(), Some(99));
    assert_eq!(
        resumed
            .ingest_record_offset(r#"{"id":100}"#.to_string())
            .await
            .expect("ingest after resume"),
        100
    );
    resumed.flush().await.expect("flush resumed stream");
    resumed.close().await.expect("close resumed stream");
}

#[tokio::test]
async fn seed_zero_and_largest_seed_are_accepted() {
    let (_server, endpoint) = start_mock_server().await.expect("start mock");
    let sdk = sdk(endpoint);
    for (seed, watermark) in [(0, None), (1 << 62, Some((1 << 62) - 1))] {
        let mut stream = sdk
            .persistent_stream_builder()
            .table(TABLE_NAME)
            .headers_provider(Arc::new(TestHeadersProvider::default()))
            .json()
            .recovery(false)
            .offset_id_seed(seed)
            .build()
            .await
            .expect("create seeded persistent stream");
        assert_eq!(stream.resume_watermark(), watermark, "seed {seed}");
        assert_eq!(
            stream
                .ingest_record_offset(r#"{"id":1}"#.to_string())
                .await
                .unwrap(),
            seed
        );
        stream.flush().await.expect("flush");
        stream.close().await.expect("close");
    }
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
async fn lost_ack_after_seeded_create_is_reconciled_from_resume_watermark() {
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
        .offset_id_seed(100)
        .build()
        .await
        .expect("create seeded persistent stream");
    let stream_id = stream.stream_id().expect("stream id").to_owned();
    server.fail_next_persistent_ack_after_commit();

    let offset = stream
        .ingest_record_offset(r#"{"id":1}"#.to_string())
        .await
        .expect("queue record");
    assert_eq!(offset, 100);
    timeout(Duration::from_secs(5), stream.wait_for_offset(offset))
        .await
        .expect("recovery timed out")
        .expect("lost ACK should reconcile during recovery");

    assert_eq!(server.get_write_count().await, 1);
    assert_eq!(
        server.persistent_committed_offset(&stream_id).await,
        Some(100)
    );
    assert_eq!(
        stream
            .ingest_record_offset(r#"{"id":2}"#.to_string())
            .await
            .expect("ingest after recovery"),
        101
    );
    stream.flush().await.expect("flush after recovery");
    stream.close().await.expect("close recovered stream");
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
    let wait_error = timeout(Duration::from_secs(5), stream.wait_for_offset(offset))
        .await
        .expect("failure propagation timed out")
        .expect_err("the lost ACK must fail the wait");
    assert!(stream.is_closed());
    // With no get_unacked_records(), close() is how the caller learns to resume.
    let close_error = stream
        .close()
        .await
        .expect_err("close must report the unacknowledged record");
    assert_eq!(close_error.to_string(), wait_error.to_string());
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
