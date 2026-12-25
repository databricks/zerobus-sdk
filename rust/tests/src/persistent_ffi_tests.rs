//! Integration tests for the persistent (Eos) C FFI surface.
//!
//! The FFI blocks on its own tokio runtime, so these are plain `#[test]`
//! functions. The mock server runs on a separate runtime owned by each test.

use std::ffi::{c_void, CStr, CString};
use std::os::raw::c_char;
use std::ptr;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::time::{Duration, Instant};

use tokio::runtime::Runtime;
use zerobus_ffi::{
    zerobus_free_error_message, zerobus_get_default_config, zerobus_persistent_stream_close,
    zerobus_persistent_stream_flush, zerobus_persistent_stream_free,
    zerobus_persistent_stream_get_stats, zerobus_persistent_stream_id,
    zerobus_persistent_stream_ingest_json_record, zerobus_persistent_stream_ingest_json_records,
    zerobus_persistent_stream_ingest_proto_record, zerobus_persistent_stream_ingest_proto_records,
    zerobus_persistent_stream_is_closed, zerobus_persistent_stream_resume_watermark,
    zerobus_persistent_stream_wait_for_offset, zerobus_sdk_builder_build,
    zerobus_sdk_builder_disable_tls, zerobus_sdk_builder_endpoint, zerobus_sdk_builder_new,
    zerobus_sdk_create_persistent_stream, zerobus_sdk_create_persistent_stream_with_auth,
    zerobus_sdk_create_persistent_stream_with_headers_provider, zerobus_sdk_free, CHeaders,
    CResult, CStreamAuth, CStreamAuthKind, CStreamConfigurationOptions, CStreamStats,
    CZerobusPersistentStream, CZerobusSdk, ZEROBUS_ERROR_INVALID_ARGUMENT,
};
use zerobus_test_support::grpc::{start_mock_server, MockZerobusServer};

const TABLE_NAME: &str = "test_catalog.test_schema.test_table";
const RECORD_TYPE_PROTO: i32 = 1;
const RECORD_TYPE_JSON: i32 = 2;
const RECORD_TYPE_AVRO: i32 = 4;

/// Number of times the headers provider's `free_user_data` ran.
static HEADERS_FREE_COUNT: AtomicUsize = AtomicUsize::new(0);

extern "C" fn empty_headers(_user_data: *mut c_void, out: *mut CHeaders) {
    unsafe {
        *out = CHeaders {
            struct_size: std::mem::size_of::<CHeaders>(),
            headers: ptr::null_mut(),
            count: 0,
            error_message: ptr::null_mut(),
        };
    }
}

extern "C" fn count_headers_free(_user_data: *mut c_void) {
    HEADERS_FREE_COUNT.fetch_add(1, Ordering::SeqCst);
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

fn options(record_type: i32) -> CStreamConfigurationOptions {
    let mut opts = CStreamConfigurationOptions {
        struct_size: std::mem::size_of::<CStreamConfigurationOptions>(),
        ..unsafe { std::mem::zeroed() }
    };
    assert!(zerobus_get_default_config(&mut opts));
    opts.record_type = record_type;
    opts
}

/// A mock server on its own runtime, plus an SDK pointing at it.
struct Env {
    rt: Runtime,
    server: MockZerobusServer,
    sdk: *mut CZerobusSdk,
}

impl Env {
    fn new() -> Self {
        let rt = Runtime::new().expect("mock runtime");
        let (server, endpoint) = rt.block_on(start_mock_server()).expect("start mock server");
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

    /// Creates a stream with a headers provider. A null `resume` creates a new stream.
    fn create(
        &self,
        opts: &CStreamConfigurationOptions,
        descriptor: Option<&[u8]>,
        resume: *const c_char,
        result: &mut CResult,
    ) -> *mut CZerobusPersistentStream {
        let table = CString::new(TABLE_NAME).unwrap();
        let (desc_ptr, desc_len) = match descriptor {
            Some(bytes) => (bytes.as_ptr(), bytes.len()),
            None => (ptr::null(), 0),
        };
        zerobus_sdk_create_persistent_stream_with_headers_provider(
            self.sdk,
            table.as_ptr(),
            desc_ptr,
            desc_len,
            empty_headers,
            ptr::null_mut(),
            None,
            resume,
            opts,
            result,
        )
    }

    fn stream_id(&self, stream: *mut CZerobusPersistentStream) -> String {
        let id = zerobus_persistent_stream_id(stream);
        assert!(!id.is_null(), "stream id is null");
        unsafe { CStr::from_ptr(id) }.to_string_lossy().into_owned()
    }

    fn committed_offset(&self, stream_id: &str) -> Option<i64> {
        self.rt
            .block_on(self.server.persistent_committed_offset(stream_id))
    }
}

impl Drop for Env {
    fn drop(&mut self) {
        zerobus_sdk_free(self.sdk);
    }
}

fn ingest_json(stream: *mut CZerobusPersistentStream, json: &str) -> i64 {
    let json = CString::new(json).unwrap();
    let mut result = new_result();
    let offset = zerobus_persistent_stream_ingest_json_record(stream, json.as_ptr(), &mut result);
    assert!(take_error(&mut result).is_none(), "ingest json failed");
    offset
}

fn flush(stream: *mut CZerobusPersistentStream) {
    let mut result = new_result();
    assert!(zerobus_persistent_stream_flush(stream, &mut result));
    assert!(take_error(&mut result).is_none());
}

fn close_and_free(stream: *mut CZerobusPersistentStream) {
    let mut result = new_result();
    assert!(zerobus_persistent_stream_close(stream, &mut result));
    assert!(take_error(&mut result).is_none());
    zerobus_persistent_stream_free(stream);
}

#[test]
fn create_ingest_single_and_batch_then_flush_and_close() {
    let env = Env::new();
    let opts = options(RECORD_TYPE_JSON);
    let mut result = new_result();
    let stream = env.create(&opts, None, ptr::null(), &mut result);
    assert!(!stream.is_null(), "create: {:?}", take_error(&mut result));
    assert!(take_error(&mut result).is_none());

    let stream_id = env.stream_id(stream);
    assert!(
        stream_id.starts_with("persistent_stream_"),
        "id: {stream_id}"
    );

    let mut watermark = 0i64;
    assert!(
        !zerobus_persistent_stream_resume_watermark(stream, &mut watermark),
        "a new stream has no watermark"
    );

    assert_eq!(ingest_json(stream, r#"{"id":1}"#), 0);

    let c1 = CString::new(r#"{"id":2}"#).unwrap();
    let c2 = CString::new(r#"{"id":3}"#).unwrap();
    let batch = [c1.as_ptr(), c2.as_ptr()];
    let mut batch_result = new_result();
    let batch_offset = zerobus_persistent_stream_ingest_json_records(
        stream,
        batch.as_ptr(),
        batch.len(),
        &mut batch_result,
    );
    assert!(take_error(&mut batch_result).is_none());
    assert_eq!(batch_offset, 1, "one offset per batch");

    flush(stream);
    assert_eq!(env.committed_offset(&stream_id), Some(1));
    let mut invalid = new_result();
    assert!(!zerobus_persistent_stream_get_stats(
        stream,
        ptr::null_mut(),
        &mut invalid
    ));
    assert_eq!(
        invalid.error_code,
        zerobus_ffi::ZEROBUS_ERROR_INVALID_POINTER
    );
    assert!(!invalid.is_retryable);
    zerobus_free_error_message(invalid.error_message);
    let mut short: CStreamStats = unsafe { std::mem::zeroed() };
    short.struct_size = std::mem::size_of::<CStreamStats>() - 1;
    short.records_in_flight = 123;
    let mut invalid = new_result();
    assert!(!zerobus_persistent_stream_get_stats(
        stream,
        &mut short,
        &mut invalid
    ));
    assert_eq!(invalid.error_code, ZEROBUS_ERROR_INVALID_ARGUMENT);
    assert!(!invalid.is_retryable);
    assert_eq!(short.records_in_flight, 123);
    assert_eq!(short.struct_size, std::mem::size_of::<CStreamStats>() - 1);
    zerobus_free_error_message(invalid.error_message);
    let acked = persistent_stats(stream);
    assert_eq!(acked, (0, true, batch_offset, false));

    assert!(!zerobus_persistent_stream_is_closed(stream));
    let mut closed = new_result();
    assert!(zerobus_persistent_stream_close(stream, &mut closed));
    assert!(zerobus_persistent_stream_is_closed(stream));
    // Close keeps the handle; the same counters are readable.
    assert_eq!(persistent_stats(stream), acked);
    zerobus_persistent_stream_free(stream);
}

#[test]
fn resume_keeps_id_and_continues_at_watermark_plus_one() {
    for with_auth in [false, true] {
        let env = Env::new();
        let opts = options(RECORD_TYPE_JSON);
        let table = CString::new(TABLE_NAME).unwrap();
        let mut auth: CStreamAuth = unsafe { std::mem::zeroed() };
        auth.struct_size = std::mem::size_of::<CStreamAuth>();
        auth.kind = CStreamAuthKind::HEADERS_PROVIDER;
        auth.headers_callback = Some(empty_headers);
        let create = |resume, result: &mut CResult| {
            if with_auth {
                zerobus_sdk_create_persistent_stream_with_auth(
                    env.sdk,
                    table.as_ptr(),
                    ptr::null(),
                    0,
                    &auth,
                    resume,
                    &opts,
                    result,
                )
            } else {
                env.create(&opts, None, resume, result)
            }
        };
        let mut result = new_result();
        let stream = create(ptr::null(), &mut result);
        assert!(!stream.is_null());
        let stream_id = env.stream_id(stream);

        assert_eq!(ingest_json(stream, r#"{"id":1}"#), 0);
        flush(stream);
        close_and_free(stream);
        assert_eq!(env.committed_offset(&stream_id), Some(0));

        let resume_id = CString::new(stream_id.clone()).unwrap();
        let mut resume_result = new_result();
        let resumed = create(resume_id.as_ptr(), &mut resume_result);
        assert!(
            !resumed.is_null(),
            "resume: {:?}",
            take_error(&mut resume_result)
        );
        assert_eq!(
            env.stream_id(resumed),
            stream_id,
            "resume keeps the stream id"
        );

        let mut watermark = -1i64;
        assert!(zerobus_persistent_stream_resume_watermark(
            resumed,
            &mut watermark
        ));
        assert_eq!(watermark, 0);

        assert_eq!(
            ingest_json(resumed, r#"{"id":2}"#),
            1,
            "offsets start at watermark + 1"
        );
        flush(resumed);
        close_and_free(resumed);
        assert_eq!(env.committed_offset(&stream_id), Some(1));
    }
}

#[test]
fn max_ingest_payload_bytes_limits_ingest() {
    let env = Env::new();
    let mut opts = options(RECORD_TYPE_JSON);
    opts.has_max_ingest_payload_bytes = true;
    opts.max_ingest_payload_bytes = 16;
    let mut result = new_result();
    let stream = env.create(&opts, None, ptr::null(), &mut result);
    assert!(!stream.is_null(), "create: {:?}", take_error(&mut result));
    let stream_id = env.stream_id(stream);

    let too_large = CString::new(r#"{"id":1234567890}"#).unwrap();
    assert_eq!(too_large.as_bytes().len(), 17);
    let mut ingest_result = new_result();
    let offset = zerobus_persistent_stream_ingest_json_record(
        stream,
        too_large.as_ptr(),
        &mut ingest_result,
    );
    let (success, retryable, code) = (
        ingest_result.success,
        ingest_result.is_retryable,
        ingest_result.error_code,
    );
    let message = take_error(&mut ingest_result).unwrap_or_default();
    assert_eq!(offset, -1);
    assert_eq!(
        (success, retryable, code),
        (false, false, ZEROBUS_ERROR_INVALID_ARGUMENT)
    );
    assert!(
        message.contains(
            "Ingest payload too large: 17 bytes exceeds the configured limit of 16 bytes"
        ),
        "{message}"
    );

    // The rejected call queued nothing, so the 16-byte record gets offset 0.
    assert_eq!(ingest_json(stream, r#"{"id":123456789}"#), 0);
    flush(stream);
    close_and_free(stream);
    assert_eq!(env.committed_offset(&stream_id), Some(0));
}

/// Sets the offset seed on `opts`, the way a C caller does with the flag.
fn with_offset_id_seed(
    mut opts: CStreamConfigurationOptions,
    seed: i64,
) -> CStreamConfigurationOptions {
    opts.has_offset_id_seed = true;
    opts.offset_id_seed = seed;
    opts
}

#[test]
fn offset_id_seed_numbers_a_new_stream_from_the_seed() {
    let env = Env::new();
    let opts = with_offset_id_seed(options(RECORD_TYPE_JSON), 5);
    let mut result = new_result();
    let stream = env.create(&opts, None, ptr::null(), &mut result);
    assert!(!stream.is_null(), "create: {:?}", take_error(&mut result));
    let stream_id = env.stream_id(stream);

    let mut watermark = -1i64;
    assert!(zerobus_persistent_stream_resume_watermark(
        stream,
        &mut watermark
    ));
    assert_eq!(watermark, 4, "a seeded create reports seed - 1");

    assert_eq!(
        ingest_json(stream, r#"{"id":1}"#),
        5,
        "first record gets the seed"
    );
    assert_eq!(ingest_json(stream, r#"{"id":2}"#), 6);
    flush(stream);
    close_and_free(stream);
    assert_eq!(env.committed_offset(&stream_id), Some(6));
}

#[test]
fn offset_id_seed_at_the_bounds_is_accepted() {
    // (seed, expected watermark): a seed of 0 is the default and leaves no watermark.
    for (seed, watermark) in [(0i64, None), (1i64 << 62, Some((1i64 << 62) - 1))] {
        let env = Env::new();
        let opts = with_offset_id_seed(options(RECORD_TYPE_JSON), seed);
        let mut result = new_result();
        let stream = env.create(&opts, None, ptr::null(), &mut result);
        assert!(
            !stream.is_null(),
            "seed {seed}: {:?}",
            take_error(&mut result)
        );
        let mut got = -1i64;
        let has = zerobus_persistent_stream_resume_watermark(stream, &mut got);
        assert_eq!(has.then_some(got), watermark, "seed {seed}");
        assert_eq!(ingest_json(stream, r#"{"id":1}"#), seed);
        close_and_free(stream);
    }
}

#[test]
fn offset_id_seed_is_ignored_without_the_flag() {
    let env = Env::new();
    let mut opts = options(RECORD_TYPE_JSON);
    // A value with the flag clear must not reach the core, so the stream starts at 0.
    opts.offset_id_seed = 7;
    let mut result = new_result();
    let stream = env.create(&opts, None, ptr::null(), &mut result);
    assert!(!stream.is_null(), "create: {:?}", take_error(&mut result));
    let mut watermark = -1i64;
    assert!(!zerobus_persistent_stream_resume_watermark(
        stream,
        &mut watermark
    ));
    assert_eq!(ingest_json(stream, r#"{"id":1}"#), 0);
    close_and_free(stream);
}

#[test]
fn offset_id_seed_on_resume_fails_and_leaves_the_stream_resumable() {
    let env = Env::new();
    let opts = options(RECORD_TYPE_JSON);
    let mut result = new_result();
    let stream = env.create(&opts, None, ptr::null(), &mut result);
    assert!(!stream.is_null(), "create: {:?}", take_error(&mut result));
    let stream_id = env.stream_id(stream);
    assert_eq!(ingest_json(stream, r#"{"id":1}"#), 0);
    flush(stream);
    close_and_free(stream);

    let resume_id = CString::new(stream_id.clone()).unwrap();
    // Zero is still a seed: the core's resume rejects any seed that is set.
    for seed in [0i64, 3] {
        let with_seed = with_offset_id_seed(options(RECORD_TYPE_JSON), seed);
        let mut resume_result = new_result();
        let resumed = env.create(&with_seed, None, resume_id.as_ptr(), &mut resume_result);
        assert!(resumed.is_null(), "resume with seed {seed} must fail");
        let code = resume_result.error_code;
        let message = take_error(&mut resume_result).expect("error message");
        assert_eq!(code, ZEROBUS_ERROR_INVALID_ARGUMENT);
        assert!(
            message.contains("has_offset_id_seed must be false on a resume"),
            "{message}"
        );
    }

    // The failed resumes never connected, so a plain resume still continues at the watermark.
    let mut resume_result = new_result();
    let resumed = env.create(
        &options(RECORD_TYPE_JSON),
        None,
        resume_id.as_ptr(),
        &mut resume_result,
    );
    assert!(
        !resumed.is_null(),
        "resume: {:?}",
        take_error(&mut resume_result)
    );
    assert_eq!(ingest_json(resumed, r#"{"id":2}"#), 1);
    close_and_free(resumed);
}

#[test]
fn proto_without_descriptor_is_rejected() {
    let env = Env::new();
    let opts = options(RECORD_TYPE_PROTO);
    let mut result = new_result();
    let stream = env.create(&opts, None, ptr::null(), &mut result);
    assert!(stream.is_null());
    let message = take_error(&mut result).expect("error message");
    assert!(
        message.contains("Proto descriptor is required"),
        "message: {message}"
    );
    assert!(!result.is_retryable);
}

#[test]
fn zero_struct_size_is_rejected() {
    let env = Env::new();
    let mut opts = options(RECORD_TYPE_JSON);
    opts.struct_size = 0;
    let mut result = new_result();
    let stream = env.create(&opts, None, ptr::null(), &mut result);
    assert!(
        stream.is_null(),
        "a zero struct_size must not create a stream"
    );
    let message = take_error(&mut result).expect("error message");
    assert!(
        message.contains("struct_size is 0; the minimum is"),
        "message: {message}"
    );
    assert!(!result.is_retryable);
}

#[test]
fn avro_and_unknown_record_types_are_rejected() {
    let env = Env::new();
    for (record_type, expected) in [
        (RECORD_TYPE_AVRO, "Avro record type is not supported"),
        (9, "Unsupported record type 9"),
    ] {
        let opts = options(record_type);
        let mut result = new_result();
        let stream = env.create(&opts, None, ptr::null(), &mut result);
        assert!(stream.is_null(), "record type {record_type} must fail");
        let message = take_error(&mut result).expect("error message");
        assert!(message.contains(expected), "message: {message}");
        assert!(
            !result.is_retryable,
            "record type {record_type} is not retryable"
        );
    }
}

#[test]
fn stream_paused_max_wait_time_is_ignored() {
    let env = Env::new();
    let mut opts = options(RECORD_TYPE_JSON);
    opts.has_stream_paused_max_wait_time_ms = true;
    opts.stream_paused_max_wait_time_ms = 1000;
    let mut result = new_result();
    let stream = env.create(&opts, None, ptr::null(), &mut result);
    assert!(
        !stream.is_null(),
        "open must succeed: {:?}",
        take_error(&mut result)
    );
    assert!(result.success);
    close_and_free(stream);
}

#[test]
fn close_reports_a_failure_that_closed_the_stream() {
    let env = Env::new();
    let mut opts = options(RECORD_TYPE_JSON);
    opts.recovery = false;
    opts.flush_timeout_ms = 5_000;
    let mut result = new_result();
    let stream = env.create(&opts, None, ptr::null(), &mut result);
    assert!(!stream.is_null(), "open: {:?}", take_error(&mut result));
    env.server.fail_next_persistent_ack_after_commit();

    let offset = ingest_json(stream, r#"{"id":1}"#);
    let mut result = new_result();
    assert!(!zerobus_persistent_stream_wait_for_offset(
        stream,
        offset,
        &mut result
    ));
    let wait_error = take_error(&mut result).expect("the lost ACK must fail the wait");
    assert!(zerobus_persistent_stream_is_closed(stream));

    // A persistent stream has no unacked-records call, so close is how a caller
    // learns that it must resume and replay.
    let mut result = new_result();
    assert!(!zerobus_persistent_stream_close(stream, &mut result));
    assert_eq!(take_error(&mut result), Some(wait_error));

    let mut result = new_result();
    assert!(
        zerobus_persistent_stream_close(stream, &mut result),
        "close remains idempotent"
    );
    zerobus_persistent_stream_free(stream);
}

#[test]
fn missing_stream_id_fails_the_open() {
    let env = Env::new();
    env.rt.block_on(env.server.omit_next_persistent_stream_id());
    // With recovery off the first open makes one attempt, so the fault is not retried.
    let mut opts = options(RECORD_TYPE_JSON);
    opts.recovery = false;
    let mut result = new_result();
    let stream = env.create(&opts, None, ptr::null(), &mut result);
    assert!(stream.is_null(), "open must fail without a stream id");
    let message = take_error(&mut result).expect("error message");
    // The core rejects a missing stream ID before the FFI check runs.
    assert!(message.contains("stream_id is None"), "message: {message}");
}

#[test]
fn operations_after_close_fail() {
    let env = Env::new();
    let opts = options(RECORD_TYPE_JSON);
    let mut result = new_result();
    let stream = env.create(&opts, None, ptr::null(), &mut result);
    assert!(!stream.is_null());
    close_and_free_keep_handle(stream);

    let json = CString::new(r#"{"id":9}"#).unwrap();
    let mut ingest_result = new_result();
    let offset =
        zerobus_persistent_stream_ingest_json_record(stream, json.as_ptr(), &mut ingest_result);
    assert_eq!(offset, -1);
    assert!(take_error(&mut ingest_result).is_some());

    // Flush has nothing pending after close, so the core returns Ok. Ingest is the
    // path that must fail.
    let mut flush_result = new_result();
    assert!(zerobus_persistent_stream_flush(stream, &mut flush_result));
    assert!(take_error(&mut flush_result).is_none());

    let mut wait_result = new_result();
    assert!(!zerobus_persistent_stream_wait_for_offset(
        stream,
        0,
        &mut wait_result
    ));
    assert!(take_error(&mut wait_result).is_some());

    assert!(zerobus_persistent_stream_is_closed(stream));
    zerobus_persistent_stream_free(stream);
}

/// Closes the stream without freeing the handle, so later calls hit a closed stream.
fn close_and_free_keep_handle(stream: *mut CZerobusPersistentStream) {
    let mut result = new_result();
    assert!(zerobus_persistent_stream_close(stream, &mut result));
    assert!(take_error(&mut result).is_none());
}

#[test]
fn null_pointers_are_rejected() {
    let env = Env::new();
    let opts = options(RECORD_TYPE_JSON);
    let table = CString::new(TABLE_NAME).unwrap();

    // Null SDK.
    let mut result = new_result();
    let stream = zerobus_sdk_create_persistent_stream(
        ptr::null_mut(),
        table.as_ptr(),
        ptr::null(),
        0,
        ptr::null(),
        ptr::null(),
        ptr::null(),
        &opts,
        &mut result,
    );
    assert!(stream.is_null());
    assert_eq!(
        take_error(&mut result).as_deref(),
        Some("SDK pointer is null")
    );

    // Null table name on the headers-provider create path.
    let mut result = new_result();
    let stream = zerobus_sdk_create_persistent_stream_with_headers_provider(
        env.sdk,
        ptr::null(),
        ptr::null(),
        0,
        empty_headers,
        ptr::null_mut(),
        None,
        ptr::null(),
        &opts,
        &mut result,
    );
    assert!(stream.is_null());
    assert!(take_error(&mut result).is_some());

    // Empty resume ID.
    let empty = CString::new("").unwrap();
    let mut result = new_result();
    let stream = env.create(&opts, None, empty.as_ptr(), &mut result);
    assert!(stream.is_null());
    let message = take_error(&mut result).expect("error message");
    assert!(message.contains("must not be empty"), "message: {message}");

    // Null stream handle on every entry point.
    let mut result = new_result();
    let json = CString::new("{}").unwrap();
    assert_eq!(
        zerobus_persistent_stream_ingest_json_record(ptr::null_mut(), json.as_ptr(), &mut result),
        -1
    );
    assert_eq!(
        take_error(&mut result).as_deref(),
        Some("Stream pointer is null")
    );

    let mut result = new_result();
    assert!(!zerobus_persistent_stream_flush(
        ptr::null_mut(),
        &mut result
    ));
    assert!(take_error(&mut result).is_some());

    let mut result = new_result();
    assert!(!zerobus_persistent_stream_close(
        ptr::null_mut(),
        &mut result
    ));
    assert!(take_error(&mut result).is_some());

    assert!(zerobus_persistent_stream_id(ptr::null_mut()).is_null());
    assert!(zerobus_persistent_stream_is_closed(ptr::null_mut()));
    let mut watermark = 0i64;
    assert!(!zerobus_persistent_stream_resume_watermark(
        ptr::null_mut(),
        &mut watermark
    ));
    zerobus_persistent_stream_free(ptr::null_mut());

    // A live stream with null data pointers and a null out pointer.
    let mut result = new_result();
    let stream = env.create(&opts, None, ptr::null(), &mut result);
    assert!(!stream.is_null());

    let mut result = new_result();
    assert_eq!(
        zerobus_persistent_stream_ingest_proto_record(stream, ptr::null(), 0, &mut result),
        -1
    );
    assert_eq!(
        take_error(&mut result).as_deref(),
        Some("Invalid data pointer")
    );

    let mut result = new_result();
    assert_eq!(
        zerobus_persistent_stream_ingest_json_record(stream, ptr::null(), &mut result),
        -1
    );
    assert!(take_error(&mut result).is_some());

    let mut result = new_result();
    assert_eq!(
        zerobus_persistent_stream_ingest_json_records(stream, ptr::null(), 1, &mut result),
        -1
    );
    assert_eq!(
        take_error(&mut result).as_deref(),
        Some("Invalid records pointer")
    );

    let mut result = new_result();
    assert_eq!(
        zerobus_persistent_stream_ingest_proto_records(
            stream,
            ptr::null(),
            ptr::null(),
            1,
            &mut result
        ),
        -1
    );
    assert_eq!(
        take_error(&mut result).as_deref(),
        Some("Invalid records pointer")
    );

    assert!(!zerobus_persistent_stream_resume_watermark(
        stream,
        ptr::null_mut()
    ));

    close_and_free(stream);
}

#[test]
fn proto_batch_accepts_a_null_pointer_for_an_empty_record() {
    use prost::Message;
    let env = Env::new();
    let descriptor = prost_types::DescriptorProto {
        name: Some("Msg".to_string()),
        ..Default::default()
    }
    .encode_to_vec();
    let opts = options(RECORD_TYPE_PROTO);
    let mut result = new_result();
    let stream = env.create(&opts, Some(&descriptor), ptr::null(), &mut result);
    assert!(!stream.is_null(), "open: {:?}", take_error(&mut result));

    // Go passes a NULL pointer for an empty []byte.
    let record = [0x08u8, 0x01];
    let ptrs = [record.as_ptr(), ptr::null()];
    let lens = [record.len(), 0];
    let mut result = new_result();
    let offset = zerobus_persistent_stream_ingest_proto_records(
        stream,
        ptrs.as_ptr(),
        lens.as_ptr(),
        2,
        &mut result,
    );
    assert_eq!(offset, 0, "ingest: {:?}", take_error(&mut result));
    flush(stream);
    close_and_free(stream);
}

#[test]
fn empty_batch_returns_minus_two() {
    let env = Env::new();
    let opts = options(RECORD_TYPE_JSON);
    let mut result = new_result();
    let stream = env.create(&opts, None, ptr::null(), &mut result);
    assert!(!stream.is_null());

    let json = CString::new("{}").unwrap();
    let array = [json.as_ptr()];
    let mut result = new_result();
    assert_eq!(
        zerobus_persistent_stream_ingest_json_records(stream, array.as_ptr(), 0, &mut result),
        -2
    );
    assert!(take_error(&mut result).is_none());

    let bytes = [0u8; 1];
    let array = [bytes.as_ptr()];
    let lens = [0usize];
    let mut result = new_result();
    assert_eq!(
        zerobus_persistent_stream_ingest_proto_records(
            stream,
            array.as_ptr(),
            lens.as_ptr(),
            0,
            &mut result
        ),
        -2
    );
    assert!(take_error(&mut result).is_none());

    close_and_free(stream);
}

#[test]
fn headers_provider_free_callback_runs_once_after_free() {
    let env = Env::new();
    let opts = options(RECORD_TYPE_JSON);
    let table = CString::new(TABLE_NAME).unwrap();
    let before = HEADERS_FREE_COUNT.load(Ordering::SeqCst);

    let mut result = new_result();
    let stream = zerobus_sdk_create_persistent_stream_with_headers_provider(
        env.sdk,
        table.as_ptr(),
        ptr::null(),
        0,
        empty_headers,
        ptr::null_mut(),
        Some(count_headers_free),
        ptr::null(),
        &opts,
        &mut result,
    );
    assert!(!stream.is_null(), "create: {:?}", take_error(&mut result));
    close_and_free(stream);

    let deadline = Instant::now() + Duration::from_secs(5);
    while HEADERS_FREE_COUNT.load(Ordering::SeqCst) == before && Instant::now() < deadline {
        std::thread::sleep(Duration::from_millis(10));
    }
    assert_eq!(HEADERS_FREE_COUNT.load(Ordering::SeqCst), before + 1);
}

#[test]
fn persistent_stream_free_waits_for_a_running_ack_callback() {
    use std::sync::atomic::AtomicU64;
    use std::sync::{mpsc, Mutex};

    const MAGIC: u64 = 0x0D0D_CAFE_0BAD_F00D;
    struct Probe {
        magic: AtomicU64,
        entered: mpsc::Sender<()>,
        release: Mutex<mpsc::Receiver<()>>,
        finished: mpsc::Sender<bool>,
    }
    extern "C" fn on_ack(_offset: i64, user_data: *mut c_void) {
        let probe = unsafe { &*(user_data as *const Probe) };
        let finished = probe.finished.clone();
        let _ = probe.entered.send(());
        let released = probe
            .release
            .lock()
            .unwrap()
            .recv_timeout(Duration::from_secs(10))
            .is_ok();
        let valid = probe.magic.load(Ordering::SeqCst) == MAGIC;
        let _ = finished.send(released && valid);
    }

    let env = Env::new();
    let (entered_tx, entered_rx) = mpsc::channel();
    let (release_tx, release_rx) = mpsc::channel();
    let (finished_tx, finished_rx) = mpsc::channel();
    // Keep the allocation until the callback finishes, including if free
    // returns too early. Poison it first to detect the lifetime violation.
    let probe = Box::into_raw(Box::new(Probe {
        magic: AtomicU64::new(MAGIC),
        entered: entered_tx,
        release: Mutex::new(release_rx),
        finished: finished_tx,
    }));
    let mut opts = options(RECORD_TYPE_JSON);
    opts.ack_on_ack = Some(on_ack);
    opts.ack_user_data = probe.cast();
    let mut result = new_result();
    let stream = env.create(&opts, None, ptr::null(), &mut result);
    assert!(!stream.is_null(), "create: {:?}", take_error(&mut result));

    assert_eq!(ingest_json(stream, r#"{"id":1}"#), 0);
    flush(stream);
    entered_rx.recv_timeout(Duration::from_secs(10)).unwrap();

    let (free_started_tx, free_started_rx) = mpsc::channel();
    let (free_done_tx, free_done_rx) = mpsc::channel();
    let stream_address = stream as usize;
    let probe_address = probe as usize;
    let free_thread = std::thread::spawn(move || {
        free_started_tx.send(()).unwrap();
        zerobus_persistent_stream_free(stream_address as *mut CZerobusPersistentStream);
        let probe = unsafe { &*(probe_address as *const Probe) };
        probe.magic.store(0, Ordering::SeqCst);
        free_done_tx.send(()).unwrap();
    });
    free_started_rx
        .recv_timeout(Duration::from_secs(10))
        .unwrap();
    let returned_early = free_done_rx
        .recv_timeout(Duration::from_millis(200))
        .is_ok();
    release_tx.send(()).unwrap();
    let valid = finished_rx.recv_timeout(Duration::from_secs(10)).unwrap();
    if !returned_early {
        free_done_rx.recv_timeout(Duration::from_secs(10)).unwrap();
    }
    free_thread.join().unwrap();
    drop(unsafe { Box::from_raw(probe) });
    assert!(
        !returned_early,
        "free returned while the callback was running"
    );
    assert!(valid, "callback observed poisoned user data");
}

/// Reads (records in flight, has acked, last acked offset, has error).
fn persistent_stats(stream: *mut CZerobusPersistentStream) -> (u64, bool, i64, bool) {
    let mut stats: CStreamStats = unsafe { std::mem::zeroed() };
    stats.struct_size = std::mem::size_of::<CStreamStats>();
    let mut result = new_result();
    let ok = zerobus_persistent_stream_get_stats(stream, &mut stats, &mut result);
    assert!(ok, "get: {:?}", take_error(&mut result));
    (
        stats.records_in_flight,
        stats.has_last_acked_offset,
        stats.last_acked_offset,
        stats.has_last_error,
    )
}
