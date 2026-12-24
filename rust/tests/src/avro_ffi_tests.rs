//! Integration tests for the Avro (Beta) C FFI surface, against the mock
//! Zerobus server.
//!
//! Requires the FFI built with the `avro` feature: the `tests` crate's
//! dev-dependency on `zerobus-ffi` enables it, so `cargo test --workspace`
//! compiles and runs these; a default-feature FFI build skips them at compile
//! time (`zerobus_sdk_create_avro_stream_with_auth` would not exist).
//!
//! The FFI blocks on its own tokio runtime, so these are plain `#[test]`
//! functions. The mock server runs on a separate runtime owned by each test.

mod mock_oauth;

use std::ffi::{CStr, CString};
use std::ptr;
use std::sync::{mpsc, Arc};
use std::time::Duration;

use tokio::runtime::Runtime;
use zerobus_ffi::{
    zerobus_ffi_features, zerobus_free_error_message, zerobus_free_record_array,
    zerobus_get_default_config, zerobus_sdk_builder_build, zerobus_sdk_builder_disable_tls,
    zerobus_sdk_builder_endpoint, zerobus_sdk_builder_new, zerobus_sdk_builder_unity_catalog_url,
    zerobus_sdk_create_avro_stream_with_auth, zerobus_sdk_create_stream_with_headers_provider,
    zerobus_sdk_free, zerobus_sdk_recreate_stream, zerobus_sdk_recreate_stream_async,
    zerobus_stream_close, zerobus_stream_flush, zerobus_stream_free,
    zerobus_stream_get_unacked_records, zerobus_stream_ingest_avro_record,
    zerobus_stream_ingest_avro_records, zerobus_stream_ingest_json_record,
    zerobus_stream_ingest_proto_record, zerobus_stream_wait_for_offset, CHeaders, CRecordArray,
    CResult, CStreamAuth, CStreamAuthKind, CStreamConfigurationOptions, CZerobusSdk,
    CZerobusStream, OffsetAsyncCallback, ZEROBUS_FEATURE_AVRO, ZEROBUS_RECORD_TYPE_JSON,
    ZEROBUS_RECORD_TYPE_PROTO,
};
use zerobus_test_support::databricks::zerobus::ingest_record_request::Record as IngestRequestRecord;
use zerobus_test_support::databricks::zerobus::RecordType as WireRecordType;
use zerobus_test_support::grpc::{
    start_mock_server, MockResponse, MockResponseGate, MockZerobusServer,
};

// Upper bound on waiting for the async recreate callback.
const RECV_TIMEOUT: Duration = Duration::from_secs(10);

const TABLE_NAME: &str = "test_catalog.test_schema.test_table";

// The Avro writer schema the tests create streams with: one long field.
const SCHEMA_JSON: &str =
    r#"{"type":"record","name":"event","fields":[{"name":"id","type":"long"}]}"#;

// A raw Avro datum for `id: N` against SCHEMA_JSON: Avro encodes a long as a
// zigzag varint, so no Avro library is needed on the test side.
fn datum(id: i64) -> Vec<u8> {
    let zigzag = ((id << 1) ^ (id >> 63)) as u64;
    let mut out = Vec::new();
    let mut value = zigzag;
    loop {
        let byte = (value & 0x7f) as u8;
        value >>= 7;
        if value == 0 {
            out.push(byte);
            break;
        }
        out.push(byte | 0x80);
    }
    out
}

fn new_result() -> CResult {
    CResult {
        struct_size: std::mem::size_of::<CResult>(),
        error_code: 0,
        grpc_code: -1,
        success: true,
        error_message: ptr::null_mut(),
        is_retryable: false,
    }
}

/// Takes and frees the error message in `result`, if one is set.
fn take_error(result: &mut CResult) -> Option<String> {
    if result.error_message.is_null() {
        return None;
    }
    let message = unsafe { CStr::from_ptr(result.error_message) }
        .to_string_lossy()
        .into_owned();
    zerobus_free_error_message(result.error_message);
    result.error_message = ptr::null_mut();
    Some(message)
}

fn options() -> CStreamConfigurationOptions {
    let mut opts: CStreamConfigurationOptions = unsafe { std::mem::zeroed() };
    opts.struct_size = std::mem::size_of::<CStreamConfigurationOptions>();
    assert!(zerobus_get_default_config(&mut opts));
    opts.recovery = false;
    opts
}

extern "C" fn empty_headers(_user_data: *mut std::ffi::c_void, out: *mut CHeaders) {
    unsafe {
        *out = CHeaders {
            struct_size: std::mem::size_of::<CHeaders>(),
            headers: ptr::null_mut(),
            count: 0,
            error_message: ptr::null_mut(),
        };
    }
}

fn headers_auth() -> CStreamAuth {
    let mut auth: CStreamAuth = unsafe { std::mem::zeroed() };
    auth.struct_size = std::mem::size_of::<CStreamAuth>();
    auth.kind = CStreamAuthKind::HEADERS_PROVIDER;
    auth.headers_callback = Some(empty_headers);
    auth
}

/// A mock server on its own runtime, plus an SDK pointing at it.
struct Env {
    rt: Runtime,
    server: MockZerobusServer,
    sdk: *mut CZerobusSdk,
}

impl Env {
    fn new(script: Vec<MockResponse>) -> Self {
        let rt = Runtime::new().expect("mock runtime");
        let (server, endpoint) = rt.block_on(async {
            let (server, endpoint) = start_mock_server().await.expect("start mock server");
            server.inject_responses(TABLE_NAME, script).await;
            (server, endpoint)
        });
        let endpoint = CString::new(endpoint).expect("endpoint");

        let builder = zerobus_sdk_builder_new();
        zerobus_sdk_builder_endpoint(builder, endpoint.as_ptr());
        zerobus_sdk_builder_disable_tls(builder);
        let mut result = new_result();
        let sdk = zerobus_sdk_builder_build(builder, &mut result);
        assert!(
            !sdk.is_null(),
            "SDK build failed: {:?}",
            take_error(&mut result)
        );

        Self { rt, server, sdk }
    }

    // The mock serves no OAuth token endpoint, so the streams authenticate
    // with an empty headers provider, as the other FFI mock tests do.
    fn create_avro_stream(&self) -> *mut CZerobusStream {
        let table = CString::new(TABLE_NAME).unwrap();
        let schema = CString::new(SCHEMA_JSON).unwrap();
        let opts = options();
        let mut result = new_result();
        let stream = zerobus_sdk_create_avro_stream_with_auth(
            self.sdk,
            table.as_ptr(),
            schema.as_ptr(),
            &headers_auth(),
            &opts as *const _,
            &mut result,
        );
        assert!(
            !stream.is_null(),
            "avro create failed: {:?}",
            take_error(&mut result)
        );
        stream
    }

    fn create_stream(&self, record_type: i32, descriptor: Option<&[u8]>) -> *mut CZerobusStream {
        let table = CString::new(TABLE_NAME).unwrap();
        let mut opts = options();
        opts.record_type = record_type;
        let mut result = new_result();
        let stream = zerobus_sdk_create_stream_with_headers_provider(
            self.sdk,
            table.as_ptr(),
            descriptor.map_or(ptr::null(), <[u8]>::as_ptr),
            descriptor.map_or(0, <[u8]>::len),
            empty_headers,
            ptr::null_mut(),
            None,
            &opts as *const _,
            &mut result,
        );
        assert!(
            !stream.is_null(),
            "stream create failed: {:?}",
            take_error(&mut result)
        );
        stream
    }

    fn create_requests(
        &self,
    ) -> Vec<zerobus_test_support::databricks::zerobus::CreateIngestStreamRequest> {
        self.rt.block_on(self.server.get_create_requests())
    }

    fn ingest_record_requests(
        &self,
    ) -> Vec<zerobus_test_support::databricks::zerobus::IngestRecordRequest> {
        self.rt.block_on(self.server.get_ingest_record_requests())
    }
}

impl Drop for Env {
    fn drop(&mut self) {
        zerobus_sdk_free(self.sdk);
    }
}

fn check_empty_batch(
    stream: *mut CZerobusStream,
    ingest: impl FnOnce(&mut CResult) -> i64,
    schedule: impl FnOnce(OffsetAsyncCallback, *mut std::ffi::c_void, &mut CResult) -> bool,
) {
    extern "C" fn completed(offset: i64, result: *const CResult, user_data: *mut std::ffi::c_void) {
        // SAFETY: this one-shot callback owns the boxed sender. The result is borrowed.
        let sender = unsafe { Box::from_raw(user_data.cast::<mpsc::Sender<(i64, bool)>>()) };
        let _ = sender.send((offset, unsafe { (*result).success }));
    }
    let mut result = CResult {
        success: false,
        ..new_result()
    };
    assert_eq!(ingest(&mut result), -2);
    assert!(result.success);

    let (tx, rx) = mpsc::channel::<(i64, bool)>();
    result.success = false;
    let sender = Box::into_raw(Box::new(tx)).cast();
    assert!(schedule(Some(completed), sender, &mut result));
    assert!(result.success);
    assert_eq!(rx.recv_timeout(RECV_TIMEOUT).unwrap(), (-2, true));
    assert!(zerobus_stream_close(stream, &mut result));
    zerobus_stream_free(stream);
}

#[test]
fn empty_batches_on_live_streams_return_minus_two() {
    use prost::Message;
    use zerobus_ffi::{
        zerobus_stream_ingest_avro_records_async, zerobus_stream_ingest_json_records,
        zerobus_stream_ingest_json_records_async, zerobus_stream_ingest_proto_records,
        zerobus_stream_ingest_proto_records_async,
    };

    let env = Env::new(
        ["empty-avro", "empty-json", "empty-proto"]
            .map(|id| MockResponse::CreateStream {
                stream_id: id.to_string(),
                delay_ms: 0,
            })
            .into(),
    );
    let avro = env.create_avro_stream();
    check_empty_batch(
        avro,
        |result| zerobus_stream_ingest_avro_records(avro, &ptr::null(), &0, 0, result),
        |cb, data, result| {
            zerobus_stream_ingest_avro_records_async(avro, &ptr::null(), &0, 0, cb, data, result)
        },
    );

    let json = env.create_stream(ZEROBUS_RECORD_TYPE_JSON, None);
    check_empty_batch(
        json,
        |result| zerobus_stream_ingest_json_records(json, &ptr::null(), 0, result),
        |cb, data, result| {
            zerobus_stream_ingest_json_records_async(json, &ptr::null(), 0, cb, data, result)
        },
    );

    let descriptor = prost_types::DescriptorProto {
        name: Some("Message".to_string()),
        ..Default::default()
    }
    .encode_to_vec();
    let proto = env.create_stream(ZEROBUS_RECORD_TYPE_PROTO, Some(&descriptor));
    check_empty_batch(
        proto,
        |result| zerobus_stream_ingest_proto_records(proto, &ptr::null(), &0, 0, result),
        |cb, data, result| {
            zerobus_stream_ingest_proto_records_async(proto, &ptr::null(), &0, 0, cb, data, result)
        },
    );
    assert!(env.ingest_record_requests().is_empty());
}

#[test]
fn ingest_single_and_batch_then_flush_acks() {
    let env = Env::new(vec![
        MockResponse::CreateStream {
            stream_id: "avro_single_batch".to_string(),
            delay_ms: 0,
        },
        MockResponse::RecordAck {
            ack_up_to_offset: 1,
            delay_ms: 0,
        },
    ]);

    let stream = env.create_avro_stream();

    let first = datum(1);
    let mut result = new_result();
    let invalid_records = [ptr::null()];
    let invalid_lens = [1usize];
    assert_eq!(
        zerobus_stream_ingest_avro_records(
            stream,
            invalid_records.as_ptr(),
            invalid_lens.as_ptr(),
            1,
            &mut result
        ),
        -1
    );
    assert_eq!(
        result.error_code,
        zerobus_ffi::ZEROBUS_ERROR_INVALID_POINTER
    );
    assert_eq!(
        take_error(&mut result).as_deref(),
        Some("Invalid record data pointer")
    );
    let offset =
        zerobus_stream_ingest_avro_record(stream, first.as_ptr(), first.len(), &mut result);
    assert_eq!(offset, 0, "single ingest: {:?}", take_error(&mut result));

    let second = datum(2);
    let third = datum(150);
    let records = [second.as_ptr(), third.as_ptr()];
    let lens = [second.len(), third.len()];
    let offset = zerobus_stream_ingest_avro_records(
        stream,
        records.as_ptr(),
        lens.as_ptr(),
        records.len(),
        &mut result,
    );
    assert_eq!(offset, 1, "batch ingest: {:?}", take_error(&mut result));

    assert!(
        zerobus_stream_flush(stream, &mut result),
        "flush: {:?}",
        take_error(&mut result)
    );

    assert!(
        zerobus_stream_close(stream, &mut result),
        "close: {:?}",
        take_error(&mut result)
    );
    zerobus_stream_free(stream);

    // The server was told the record type and the writer schema exactly once.
    let creates = env.create_requests();
    assert_eq!(creates.len(), 1);
    assert_eq!(
        creates[0].record_type,
        Some(WireRecordType::Avro as i32),
        "create request record type"
    );
    assert_eq!(
        creates[0].avro_schema_json.as_deref(),
        Some(SCHEMA_JSON),
        "create request schema"
    );

    // The single record crossed as a raw Avro datum, unmodified.
    let ingests = env.ingest_record_requests();
    assert_eq!(ingests.len(), 1);
    match ingests[0].record.as_ref() {
        Some(IngestRequestRecord::AvroEncodedRecord(bytes)) => assert_eq!(bytes, &first),
        other => panic!("expected an Avro datum on the wire, got {other:?}"),
    }
}

#[test]
fn recreate_carries_the_schema_over() {
    let env = Env::new(vec![
        MockResponse::CreateStream {
            stream_id: "avro_original".to_string(),
            delay_ms: 0,
        },
        MockResponse::CreateStream {
            stream_id: "avro_recreated".to_string(),
            delay_ms: 0,
        },
        MockResponse::RecordAck {
            ack_up_to_offset: 0,
            delay_ms: 0,
        },
    ]);

    let stream = env.create_avro_stream();
    let mut result = new_result();
    assert!(
        zerobus_stream_close(stream, &mut result),
        "close: {:?}",
        take_error(&mut result)
    );

    let recreated = zerobus_sdk_recreate_stream(env.sdk, stream, &mut result);
    assert!(
        !recreated.is_null(),
        "recreate: {:?}",
        take_error(&mut result)
    );
    zerobus_stream_free(stream);

    // The recreated stream accepts Avro datums without a new schema: the
    // writer schema is carried over in the core's table properties.
    let first = datum(7);
    let offset =
        zerobus_stream_ingest_avro_record(recreated, first.as_ptr(), first.len(), &mut result);
    assert_eq!(
        offset,
        0,
        "ingest after recreate: {:?}",
        take_error(&mut result)
    );
    assert!(
        zerobus_stream_flush(recreated, &mut result),
        "flush: {:?}",
        take_error(&mut result)
    );
    assert!(
        zerobus_stream_close(recreated, &mut result),
        "close: {:?}",
        take_error(&mut result)
    );
    zerobus_stream_free(recreated);

    let creates = env.create_requests();
    assert_eq!(creates.len(), 2, "both opens must reach the server");
    for (index, create) in creates.iter().enumerate() {
        assert_eq!(
            create.avro_schema_json.as_deref(),
            Some(SCHEMA_JSON),
            "create {index} must carry the writer schema"
        );
        assert_eq!(create.record_type, Some(WireRecordType::Avro as i32));
    }
}

// The async recreate callback owns the sender, so a failing assert cannot
// leave the task pointing at stack memory.
extern "C" fn recreate_completed(
    stream: *mut CZerobusStream,
    result: *const CResult,
    user_data: *mut std::ffi::c_void,
) {
    let sender = unsafe { Box::from_raw(user_data as *mut mpsc::Sender<(usize, bool, String)>) };
    let success = unsafe { (*result).success };
    let error = unsafe {
        let message = (*result).error_message;
        if message.is_null() {
            String::new()
        } else {
            CStr::from_ptr(message).to_string_lossy().into_owned()
        }
    };
    if sender.send((stream as usize, success, error)).is_err() && !stream.is_null() {
        zerobus_stream_free(stream);
    }
}

#[test]
fn async_recreate_carries_the_schema_over() {
    let env = Env::new(vec![
        MockResponse::CreateStream {
            stream_id: "avro_async_original".to_string(),
            delay_ms: 0,
        },
        MockResponse::CreateStream {
            stream_id: "avro_async_recreated".to_string(),
            delay_ms: 0,
        },
        MockResponse::RecordAck {
            ack_up_to_offset: 0,
            delay_ms: 0,
        },
    ]);

    let stream = env.create_avro_stream();
    let mut result = new_result();
    assert!(
        zerobus_stream_close(stream, &mut result),
        "close: {:?}",
        take_error(&mut result)
    );

    let (sender, receiver) = mpsc::channel::<(usize, bool, String)>();
    let user_data = Box::into_raw(Box::new(sender)) as *mut std::ffi::c_void;
    let started = zerobus_sdk_recreate_stream_async(
        env.sdk,
        stream,
        Some(recreate_completed),
        user_data,
        &mut result,
    );
    assert!(started, "recreate_stream_async should schedule the task");
    assert!(result.success);
    zerobus_stream_free(stream);

    let (address, success, error) = receiver
        .recv_timeout(RECV_TIMEOUT)
        .expect("recreate callback should run");
    assert!(success, "async recreate failed: {error}");
    let recreated = address as *mut CZerobusStream;

    // The recreated stream accepts Avro datums without a new schema.
    let first = datum(11);
    let mut result = new_result();
    let offset =
        zerobus_stream_ingest_avro_record(recreated, first.as_ptr(), first.len(), &mut result);
    assert_eq!(
        offset,
        0,
        "ingest after async recreate: {:?}",
        take_error(&mut result)
    );
    assert!(
        zerobus_stream_flush(recreated, &mut result),
        "flush: {:?}",
        take_error(&mut result)
    );
    assert!(
        zerobus_stream_close(recreated, &mut result),
        "close: {:?}",
        take_error(&mut result)
    );
    zerobus_stream_free(recreated);

    let creates = env.create_requests();
    assert_eq!(creates.len(), 2, "both opens must reach the server");
    assert_eq!(
        creates[1].avro_schema_json.as_deref(),
        Some(SCHEMA_JSON),
        "the async recreate must carry the writer schema"
    );
    assert_eq!(creates[1].record_type, Some(WireRecordType::Avro as i32));
}

#[test]
fn unacked_records_return_avro_datums() {
    let failure = Arc::new(MockResponseGate::new());
    let env = Env::new(vec![
        MockResponse::CreateStream {
            stream_id: "avro_unacked".to_string(),
            delay_ms: 0,
        },
        MockResponse::RecordAck {
            ack_up_to_offset: 0,
            delay_ms: 0,
        },
        MockResponse::GatedError {
            status: tonic::Status::internal("test failure"),
            gate: Arc::clone(&failure),
            sent: Default::default(),
        },
    ]);

    let stream = env.create_avro_stream();
    let datums: Vec<Vec<u8>> = (1..=3).map(datum).collect();
    let mut result = new_result();
    for (offset, d) in datums.iter().enumerate() {
        let got = zerobus_stream_ingest_avro_record(stream, d.as_ptr(), d.len(), &mut result);
        assert_eq!(
            got,
            offset as i64,
            "ingest {offset}: {:?}",
            take_error(&mut result)
        );
    }
    // A send failure can race the first ack. Fail only once the client has
    // observed offset 0 and both remaining datums have been queued.
    assert!(
        zerobus_stream_wait_for_offset(stream, 0, &mut result),
        "wait for offset 0: {:?}",
        take_error(&mut result)
    );
    failure.release();
    // Wait for failure to propagate before reading the unacked records.
    let mut result = new_result();
    assert!(
        !zerobus_stream_wait_for_offset(stream, 1, &mut result),
        "waiting on an unacked offset after the failure must fail"
    );
    take_error(&mut result);

    let mut result = new_result();
    let unacked: CRecordArray = zerobus_stream_get_unacked_records(stream, &mut result);
    assert!(
        result.success,
        "get_unacked_records: {:?}",
        take_error(&mut result)
    );
    assert_eq!(unacked.len, 2, "the two unacked datums must be returned");
    for (index, expected) in datums[1..].iter().enumerate() {
        let record = unsafe { &*unacked.records.add(index) };
        assert!(!record.is_json, "an Avro datum is binary, not JSON");
        let bytes = unsafe { std::slice::from_raw_parts(record.data, record.data_len) };
        assert_eq!(bytes, expected, "unacked datum {index}");
    }
    zerobus_free_record_array(unacked);
    zerobus_stream_free(stream);
}

#[test]
fn avro_datum_into_a_json_stream_is_rejected() {
    let env = Env::new(vec![MockResponse::CreateStream {
        stream_id: "json_for_avro_reject".to_string(),
        delay_ms: 0,
    }]);

    let stream = env.create_stream(ZEROBUS_RECORD_TYPE_JSON, None);
    let d = datum(1);
    let mut result = new_result();

    let offset = zerobus_stream_ingest_avro_record(stream, d.as_ptr(), d.len(), &mut result);
    assert_eq!(offset, -1, "avro into json must fail");
    let message = take_error(&mut result).expect("error message");
    assert!(
        message.contains("Record type does not match stream configuration"),
        "message: {message}"
    );
    assert!(!result.is_retryable);

    let records = [d.as_ptr()];
    let lens = [d.len()];
    let offset =
        zerobus_stream_ingest_avro_records(stream, records.as_ptr(), lens.as_ptr(), 1, &mut result);
    assert_eq!(offset, -1, "avro batch into json must fail");
    let message = take_error(&mut result).expect("error message");
    assert!(
        message.contains("Record type does not match stream configuration"),
        "message: {message}"
    );

    // Nothing was sent to the server.
    assert!(env.ingest_record_requests().is_empty());
    assert!(
        zerobus_stream_close(stream, &mut result),
        "close: {:?}",
        take_error(&mut result)
    );
    zerobus_stream_free(stream);
}

#[test]
fn json_and_proto_records_into_an_avro_stream_are_rejected() {
    let env = Env::new(vec![MockResponse::CreateStream {
        stream_id: "avro_for_json_reject".to_string(),
        delay_ms: 0,
    }]);

    let stream = env.create_avro_stream();
    let json = CString::new(r#"{"id":1}"#).unwrap();
    let mut result = new_result();

    let offset = zerobus_stream_ingest_json_record(stream, json.as_ptr(), &mut result);
    assert_eq!(offset, -1, "json into avro must fail");
    let message = take_error(&mut result).expect("error message");
    assert!(
        message.contains("Record type does not match stream configuration"),
        "message: {message}"
    );
    assert!(!result.is_retryable);

    let proto = [0x08u8, 0x01];
    let offset =
        zerobus_stream_ingest_proto_record(stream, proto.as_ptr(), proto.len(), &mut result);
    assert_eq!(offset, -1, "proto into avro must fail");
    let message = take_error(&mut result).expect("error message");
    assert!(
        message.contains("Record type does not match stream configuration"),
        "message: {message}"
    );

    // Nothing was sent to the server.
    assert!(env.ingest_record_requests().is_empty());
    assert!(
        zerobus_stream_close(stream, &mut result),
        "close: {:?}",
        take_error(&mut result)
    );
    zerobus_stream_free(stream);
}

#[test]
fn headers_provider_create_opens_an_avro_stream() {
    let env = Env::new(vec![
        MockResponse::CreateStream {
            stream_id: "avro_headers".to_string(),
            delay_ms: 0,
        },
        MockResponse::RecordAck {
            ack_up_to_offset: 0,
            delay_ms: 0,
        },
    ]);

    let table = CString::new(TABLE_NAME).unwrap();
    let schema = CString::new(SCHEMA_JSON).unwrap();
    let opts = options();
    let mut result = new_result();
    let stream = zerobus_sdk_create_avro_stream_with_auth(
        env.sdk,
        table.as_ptr(),
        schema.as_ptr(),
        &headers_auth(),
        &opts as *const _,
        &mut result,
    );
    assert!(
        !stream.is_null(),
        "headers-provider avro create failed: {:?}",
        take_error(&mut result)
    );

    let d = datum(9);
    let offset = zerobus_stream_ingest_avro_record(stream, d.as_ptr(), d.len(), &mut result);
    assert_eq!(offset, 0, "ingest: {:?}", take_error(&mut result));
    assert!(
        zerobus_stream_flush(stream, &mut result),
        "flush: {:?}",
        take_error(&mut result)
    );
    assert!(
        zerobus_stream_close(stream, &mut result),
        "close: {:?}",
        take_error(&mut result)
    );
    zerobus_stream_free(stream);
}

#[test]
fn oauth_create_ingest_and_flush() {
    let rt = Runtime::new().unwrap();
    let (server, grpc_url, oauth, workspace_url) = rt.block_on(async {
        let (server, grpc_url) = start_mock_server().await.unwrap();
        server
            .inject_responses(
                TABLE_NAME,
                vec![
                    MockResponse::CreateStream {
                        stream_id: "avro_oauth".into(),
                        delay_ms: 0,
                    },
                    MockResponse::RecordAck {
                        ack_up_to_offset: 1,
                        delay_ms: 0,
                    },
                ],
            )
            .await;
        let (oauth, workspace_url) = mock_oauth::start_mock_oauth_server().await;
        oauth
            .set_responses(vec![mock_oauth::MockTokenResponse::ok("test-token")])
            .await;
        (server, grpc_url, oauth, workspace_url)
    });
    let endpoint = CString::new(grpc_url).unwrap();
    let workspace = CString::new(workspace_url).unwrap();
    let builder = zerobus_sdk_builder_new();
    zerobus_sdk_builder_endpoint(builder, endpoint.as_ptr());
    zerobus_sdk_builder_unity_catalog_url(builder, workspace.as_ptr());
    zerobus_sdk_builder_disable_tls(builder);
    let mut result = new_result();
    let sdk = zerobus_sdk_builder_build(builder, &mut result);
    assert!(!sdk.is_null(), "sdk: {:?}", take_error(&mut result));
    let client_id = CString::new("client-id").unwrap();
    let client_secret = CString::new("client-secret").unwrap();
    let mut auth: CStreamAuth = unsafe { std::mem::zeroed() };
    auth.struct_size = std::mem::size_of::<CStreamAuth>();
    auth.kind = CStreamAuthKind::OAUTH;
    auth.client_id = client_id.as_ptr();
    auth.client_secret = client_secret.as_ptr();
    let table = CString::new(TABLE_NAME).unwrap();
    let schema = CString::new(SCHEMA_JSON).unwrap();
    let stream = zerobus_sdk_create_avro_stream_with_auth(
        sdk,
        table.as_ptr(),
        schema.as_ptr(),
        &auth,
        &options(),
        &mut result,
    );
    assert!(!stream.is_null(), "create: {:?}", take_error(&mut result));
    for id in 0..2 {
        let data = datum(id);
        assert_eq!(
            zerobus_stream_ingest_avro_record(stream, data.as_ptr(), data.len(), &mut result),
            id,
            "ingest: {:?}",
            take_error(&mut result)
        );
    }
    assert!(
        zerobus_stream_flush(stream, &mut result),
        "flush: {:?}",
        take_error(&mut result)
    );
    assert!(
        zerobus_stream_close(stream, &mut result),
        "close: {:?}",
        take_error(&mut result)
    );
    zerobus_stream_free(stream);
    zerobus_sdk_free(sdk);
    assert_eq!(oauth.mint_count(), 1);
    assert_eq!(rt.block_on(server.get_create_requests()).len(), 1);
    assert_ne!(zerobus_ffi_features() & ZEROBUS_FEATURE_AVRO, 0);
}

#[test]
fn async_headers_create_ingest_and_flush() {
    let env = Env::new(vec![
        MockResponse::CreateStream {
            stream_id: "avro_async_headers".into(),
            delay_ms: 0,
        },
        MockResponse::RecordAck {
            ack_up_to_offset: 1,
            delay_ms: 0,
        },
    ]);
    let table = CString::new(TABLE_NAME).unwrap();
    let schema = CString::new(SCHEMA_JSON).unwrap();
    let (sender, receiver) = mpsc::channel::<(usize, bool, String)>();
    let user_data = Box::into_raw(Box::new(sender)).cast();
    let mut result = new_result();
    assert!(
        zerobus_ffi::zerobus_sdk_create_avro_stream_with_auth_async(
            env.sdk,
            table.as_ptr(),
            schema.as_ptr(),
            &headers_auth(),
            &options(),
            Some(recreate_completed),
            user_data,
            &mut result
        ),
        "schedule: {:?}",
        take_error(&mut result)
    );
    let (stream, success, message) = receiver.recv_timeout(RECV_TIMEOUT).unwrap();
    assert!(success, "create: {message}");
    let stream = stream as *mut CZerobusStream;
    for id in 0..2 {
        let data = datum(id);
        assert_eq!(
            zerobus_stream_ingest_avro_record(stream, data.as_ptr(), data.len(), &mut result),
            id
        );
    }
    assert!(
        zerobus_stream_flush(stream, &mut result),
        "flush: {:?}",
        take_error(&mut result)
    );
    assert!(
        zerobus_stream_close(stream, &mut result),
        "close: {:?}",
        take_error(&mut result)
    );
    zerobus_stream_free(stream);
}
