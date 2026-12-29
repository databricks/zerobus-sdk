//! Drives the multiplexed stream C ABI against the mock gRPC server.
//!
//! The FFI blocks on its own global runtime, so these tests call it from plain
//! threads and run the mock server on a separate runtime. They test the FFI
//! layer only: C arguments, ownership, and error mapping. The core mux
//! behavior is tested in `multiplexed_stream_tests.rs`.

mod mock_oauth;
mod utils;

use std::ffi::{c_void, CStr, CString};
use std::os::raw::c_char;
use std::ptr;
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};

use databricks_zerobus_ingest_sdk::internal::{
    flush_mux_ordered, ingest_mux_record_on_lane, mux_flush_tickets, mux_ingest_ticket,
};
use databricks_zerobus_ingest_sdk::{EncodedRecord, NoTlsConfig, ZerobusSdk};
use mock_oauth::{start_mock_oauth_server, MockTokenResponse};
use prost::Message;
use tokio::runtime::Runtime;
use tonic::Status;
use utils::{run_with_paused_time_watchdog_timeout, TestHeadersProvider};
use zerobus_ffi::{
    zerobus_alloc_cstring, zerobus_free_error_message, zerobus_free_record_array,
    zerobus_multiplexed_stream_close, zerobus_multiplexed_stream_flush,
    zerobus_multiplexed_stream_free, zerobus_multiplexed_stream_get_unacked_records,
    zerobus_multiplexed_stream_ingest_json_record, zerobus_multiplexed_stream_ingest_json_records,
    zerobus_multiplexed_stream_ingest_proto_record,
    zerobus_multiplexed_stream_ingest_proto_records, zerobus_multiplexed_stream_is_closed,
    zerobus_multiplexed_stream_wait_for_message_id, zerobus_sdk_builder_build,
    zerobus_sdk_builder_disable_tls, zerobus_sdk_builder_endpoint, zerobus_sdk_builder_new,
    zerobus_sdk_builder_unity_catalog_url, zerobus_sdk_create_multiplexed_stream,
    zerobus_sdk_create_multiplexed_stream_async, zerobus_sdk_free, CHeaders, CIdpToken, CResult,
    CStreamAuth, CStreamAuthKind, CStreamConfigurationOptions, CZerobusMultiplexedStream,
    CZerobusSdk, CreateMultiplexedStreamAsyncCallback, ZEROBUS_ERROR_INVALID_ARGUMENT,
    ZEROBUS_ERROR_INVALID_POINTER,
};
use zerobus_test_support::grpc::{
    start_mock_server, MockResponse, MockResponseGate, MockZerobusServer,
};

// ---------------------------------------------------------------------------
// Shared helpers
// ---------------------------------------------------------------------------

type Mux = *mut CZerobusMultiplexedStream;

fn new_result() -> CResult {
    CResult {
        struct_size: std::mem::size_of::<CResult>(),
        success: false,
        error_message: ptr::null_mut(),
        is_retryable: false,
        error_code: 0,
        grpc_code: -1,
    }
}

/// Returns the FFI error message (empty if none) and frees it.
fn take_message(result: &mut CResult) -> String {
    if result.error_message.is_null() {
        return String::new();
    }
    let message = unsafe { CStr::from_ptr(result.error_message) }
        .to_string_lossy()
        .into_owned();
    zerobus_free_error_message(result.error_message);
    result.error_message = ptr::null_mut();
    message
}

/// Panics with the FFI error message unless `result` reports success.
fn expect_success(result: &mut CResult, call: &str) {
    if !result.success {
        panic!("{call} failed: {}", take_message(result));
    }
}

/// Panics unless `result` reports a non-retryable failure; returns the message.
fn expect_permanent_failure(result: &mut CResult, call: &str) -> String {
    assert!(!result.success, "{call} unexpectedly succeeded");
    let retryable = result.is_retryable;
    let message = take_message(result);
    assert!(!retryable, "{call} must not be retryable: {message}");
    message
}

/// Runs a call that must succeed and returns its value.
fn ok<T>(what: &str, f: impl FnOnce(*mut CResult) -> T) -> T {
    let mut result = new_result();
    let value = f(&mut result as *mut CResult);
    expect_success(&mut result, what);
    value
}
const NULL_SDK: &str = "SDK pointer is null";
const NULL_ARG: &str = "Null pointer passed";
/// The core's prefix of a connect error (the rest is transport text).
const CONNECT_FAILURE: &str = "Failed to create stream";
const OPTIONS_ACK: &str =
    "options->ack_on_ack and options->ack_on_error are not supported for multiplexed streams";
const NULL_AUTH: &str = "CStreamAuth pointer is null";
const AUTH_UNKNOWN_KIND: &str = "CStreamAuth kind is not a CStreamAuthKind this library supports";

/// Polls `condition` until it holds. The 120-second bound only catches a hang.
fn wait_until(what: &str, condition: impl Fn() -> bool) {
    wait_until_within(Duration::from_secs(120), what, condition);
}

fn wait_until_within(bound: Duration, what: &str, condition: impl Fn() -> bool) {
    let deadline = Instant::now() + bound;
    while !condition() {
        assert!(Instant::now() < deadline, "timed out waiting: {what}");
        std::thread::sleep(Duration::from_millis(10));
    }
}

/// Leaked test state whose address is handed to the FFI as `user_data`; the
/// FFI may call back into it until it frees it.
trait Leaked: Default + 'static {
    fn leaked() -> &'static Self {
        Box::leak(Box::default())
    }

    fn user_data(&'static self) -> *mut c_void {
        self as *const Self as *mut c_void
    }
}

/// Counts a headers provider's `get_headers` calls and `user_data` frees.
#[derive(Default)]
struct FreeCounter {
    calls: AtomicUsize,
    frees: AtomicUsize,
}

impl Leaked for FreeCounter {}

impl FreeCounter {
    fn calls(&self) -> usize {
        self.calls.load(Ordering::SeqCst)
    }

    fn frees(&self) -> usize {
        self.frees.load(Ordering::SeqCst)
    }

    fn assert_freed_once(&self, what: &str) {
        wait_until(&format!("{what}: user_data is freed"), || self.frees() >= 1);
        // Let a late second release land before asserting exactly once.
        std::thread::sleep(Duration::from_millis(100));
        assert_eq!(self.frees(), 1, "{what}: user_data freed exactly once");
    }

    /// Asserts `user_data` is still owned after a settle (a negative check).
    fn assert_not_freed(&self, what: &str) {
        std::thread::sleep(Duration::from_millis(300));
        assert_eq!(self.frees(), 0, "{what}: user_data must not be freed");
    }
}

extern "C" fn empty_headers(_user_data: *mut c_void, out: *mut CHeaders) {
    unsafe {
        out.write(CHeaders {
            struct_size: std::mem::size_of::<CHeaders>(),
            headers: ptr::null_mut(),
            count: 0,
            error_message: ptr::null_mut(),
        });
    }
}

extern "C" fn counting_headers(user_data: *mut c_void, out: *mut CHeaders) {
    let counter = unsafe { &*(user_data as *const FreeCounter) };
    counter.calls.fetch_add(1, Ordering::SeqCst);
    empty_headers(user_data, out)
}

extern "C" fn count_free(user_data: *mut c_void) {
    let counter = unsafe { &*(user_data as *const FreeCounter) };
    counter.frees.fetch_add(1, Ordering::SeqCst);
}

/// The headers-provider auth of a create: counting into `provider` (freed by
/// the FFI), or empty headers with no `user_data`.
fn headers_auth(provider: Option<&'static FreeCounter>) -> CStreamAuth {
    let (callback, user_data, free): (_, _, Option<extern "C" fn(*mut c_void)>) = match provider {
        Some(counter) => (counting_headers as _, counter.user_data(), Some(count_free)),
        None => (empty_headers as _, ptr::null_mut(), None),
    };
    let mut auth: CStreamAuth = unsafe { std::mem::zeroed() };
    auth.struct_size = std::mem::size_of::<CStreamAuth>();
    auth.kind = CStreamAuthKind::HEADERS_PROVIDER;
    auth.headers_callback = Some(callback);
    auth.user_data = user_data;
    auth.free_user_data = free;
    auth
}

/// The `auth` argument of a create: NULL for `None`.
fn auth_ptr(auth: &Option<CStreamAuth>) -> *const CStreamAuth {
    auth.as_ref().map_or(ptr::null(), ptr::from_ref)
}

/// Mux ack `user_data`: counts frees, flags callbacks after the free, and
/// records acknowledged message IDs.
#[derive(Default)]
struct AckLog {
    acks: Mutex<Vec<i64>>,
    frees: AtomicUsize,
    callback_after_free: AtomicBool,
}

impl Leaked for AckLog {}

impl AckLog {
    fn frees(&self) -> usize {
        self.frees.load(Ordering::SeqCst)
    }

    fn on_callback(&self) {
        if self.frees() > 0 {
            self.callback_after_free.store(true, Ordering::SeqCst);
        }
    }

    /// Asserts `user_data` was freed exactly once, with no callback after it.
    fn assert_freed_once(&self) {
        wait_until("ack user_data is freed", || self.frees() >= 1);
        // Let a late second release land before asserting exactly once.
        std::thread::sleep(Duration::from_millis(100));
        assert_eq!(self.frees(), 1, "ack user_data must be freed exactly once");
        assert!(
            !self.callback_after_free.load(Ordering::SeqCst),
            "a callback ran after ack user_data was freed"
        );
    }

    /// Asserts `user_data` is still owned after a settle (a negative check).
    fn assert_not_freed(&self, after: &str) {
        std::thread::sleep(Duration::from_millis(300));
        assert_eq!(self.frees(), 0, "ack user_data freed early, after {after}");
    }
}

extern "C" fn log_ack(message_id: i64, user_data: *mut c_void) {
    let log = unsafe { &*(user_data as *const AckLog) };
    log.acks.lock().unwrap().push(message_id);
    log.on_callback();
}

extern "C" fn log_error(_message_id: i64, _message: *const c_char, user_data: *mut c_void) {
    let log = unsafe { &*(user_data as *const AckLog) };
    log.on_callback();
}

extern "C" fn log_free(user_data: *mut c_void) {
    let log = unsafe { &*(user_data as *const AckLog) };
    log.frees.fetch_add(1, Ordering::SeqCst);
}

/// The four mux ack parameters of a create call.
struct MuxAck {
    on_ack: Option<extern "C" fn(i64, *mut c_void)>,
    on_error: Option<extern "C" fn(i64, *const c_char, *mut c_void)>,
    user_data: *mut c_void,
    free_user_data: Option<extern "C" fn(*mut c_void)>,
}

impl MuxAck {
    fn none() -> Self {
        Self {
            on_ack: None,
            on_error: None,
            user_data: ptr::null_mut(),
            free_user_data: None,
        }
    }

    /// Records into `log`, which the test keeps (no free hook).
    fn log(log: &AckLog) -> Self {
        Self {
            on_ack: Some(log_ack),
            on_error: Some(log_error),
            user_data: log as *const AckLog as *mut c_void,
            free_user_data: None,
        }
    }

    /// Hands `log` to the FFI with the free hook, with or without callbacks.
    fn owned(log: &'static AckLog, with_callbacks: bool) -> Self {
        Self {
            on_ack: with_callbacks.then_some(log_ack as _),
            on_error: with_callbacks.then_some(log_error as _),
            user_data: log.user_data(),
            free_user_data: Some(log_free),
        }
    }
}

fn start_server() -> (Runtime, MockZerobusServer, String) {
    let runtime = Runtime::new().unwrap();
    let (server, url) = runtime.block_on(start_mock_server()).unwrap();
    (runtime, server, url)
}

fn create_sdk(server_url: &str) -> *mut CZerobusSdk {
    create_sdk_with_uc(server_url, "https://mock-uc.com")
}

fn create_sdk_with_uc(server_url: &str, uc_url: &str) -> *mut CZerobusSdk {
    let endpoint = CString::new(server_url).unwrap();
    let uc_url = CString::new(uc_url).unwrap();
    let builder = zerobus_sdk_builder_new();
    zerobus_sdk_builder_endpoint(builder, endpoint.as_ptr());
    zerobus_sdk_builder_unity_catalog_url(builder, uc_url.as_ptr());
    zerobus_sdk_builder_disable_tls(builder);
    ok("zerobus_sdk_builder_build", |r| {
        zerobus_sdk_builder_build(builder, r)
    })
}

fn free_both(sdk: *mut CZerobusSdk, mux: Mux) {
    zerobus_multiplexed_stream_free(mux);
    zerobus_sdk_free(sdk);
}

/// JSON records with recovery on. Without recovery, the core can report the
/// server's end-of-stream during close as close's own error, so tests that
/// expect a clean close keep recovery on.
fn json_options() -> CStreamConfigurationOptions {
    let mut options = utils::ffi_default_config();
    options.record_type = 2;
    options
}

/// JSON records without recovery, so an injected lane failure stays terminal.
fn json_options_terminal() -> CStreamConfigurationOptions {
    let mut options = json_options();
    options.recovery = false;
    options
}

fn lane_open() -> MockResponse {
    MockResponse::CreateStream {
        stream_id: "lane-0".into(),
        delay_ms: 0,
    }
}

/// A lane that opens and then fails with `PermissionDenied` on its first record.
fn failing_lane() -> Vec<MockResponse> {
    vec![lane_open(), lane_error(Status::permission_denied("denied"))]
}

fn ack(offset: i64) -> MockResponse {
    MockResponse::RecordAck {
        ack_up_to_offset: offset,
        delay_ms: 0,
    }
}

fn lane_error(status: Status) -> MockResponse {
    MockResponse::Error {
        status,
        delay_ms: 0,
    }
}

/// Lane opens that all fail with `PermissionDenied`. Concurrent lane opens can
/// read the same script index, so every entry is the failure.
fn rejected_lanes(lanes: usize) -> Vec<MockResponse> {
    (0..lanes)
        .map(|_| lane_error(Status::permission_denied("denied")))
        .collect()
}

/// One mux create call. A NULL `sdk`, a `None` table, and `None` options are
/// passed as NULL, so the argument checks can be driven too.
struct Create {
    sdk: *mut CZerobusSdk,
    table: Option<CString>,
    descriptor: Option<Vec<u8>>,
    stream_count: usize,
    options: Option<CStreamConfigurationOptions>,
    /// Counts the headers provider's calls and its `user_data` frees.
    provider: Option<&'static FreeCounter>,
    /// Changes the `CStreamAuth` before the call; `None` passes NULL.
    auth_edit: fn(&mut Option<CStreamAuth>),
}

impl Create {
    /// A JSON mux over `stream_count` lanes, with `json_options()`.
    fn new(sdk: *mut CZerobusSdk, table: &str, stream_count: usize) -> Self {
        Self {
            sdk,
            table: Some(CString::new(table).unwrap()),
            descriptor: None,
            stream_count,
            options: Some(json_options()),
            provider: None,
            auth_edit: |_| {},
        }
    }

    fn with(mut self, edit: impl FnOnce(&mut Self)) -> Self {
        edit(&mut self);
        self
    }

    fn table(&self) -> *const c_char {
        self.table.as_ref().map_or(ptr::null(), |t| t.as_ptr())
    }

    fn descriptor(&self) -> (*const u8, usize) {
        self.descriptor
            .as_ref()
            .map_or((ptr::null(), 0), |d| (d.as_ptr(), d.len()))
    }

    fn options(&self) -> *const CStreamConfigurationOptions {
        self.options.as_ref().map_or(ptr::null(), |o| o)
    }

    /// The sync create; the outcome is in `result`.
    fn sync(&self, ack: MuxAck, result: *mut CResult) -> Mux {
        let (descriptor, len) = self.descriptor();
        let mut c_auth = Some(headers_auth(self.provider));
        (self.auth_edit)(&mut c_auth);
        zerobus_sdk_create_multiplexed_stream(
            self.sdk,
            self.table(),
            descriptor,
            len,
            auth_ptr(&c_auth),
            self.stream_count,
            self.options(),
            ack.on_ack,
            ack.on_error,
            ack.user_data,
            ack.free_user_data,
            result,
        )
    }
}

/// An SDK whose endpoint and UC URL are `127.0.0.1:1`: every connect fails,
/// retryably.
fn unreachable_sdk() -> *mut CZerobusSdk {
    create_sdk_with_uc("http://127.0.0.1:1", "http://127.0.0.1:1")
}

/// A 2-lane create on `sdk` changed by `edit`, with recovery off so a
/// connect error is final.
fn failing_create(sdk: *mut CZerobusSdk, edit: fn(&mut Create)) -> Create {
    Create::new(sdk, "main.default.events", 2).with(|c| {
        c.options = Some(json_options_terminal());
        edit(c);
    })
}

/// A create row's fresh headers counter (set on `create`) and ack log, handed
/// to the FFI with its free hook.
fn owned_user_data(create: Create) -> (Create, &'static FreeCounter, &'static AckLog, MuxAck) {
    let (provider, ack_log) = (FreeCounter::leaked(), AckLog::leaked());
    let create = create.with(|c| c.provider = Some(provider));
    (create, provider, ack_log, MuxAck::owned(ack_log, true))
}

/// Asserts a create row that failed with `message` freed the ack `user_data`
/// once, and the auth `user_data` once unless `auth` was NULL.
fn assert_row_freed(message: &str, provider: &FreeCounter, ack_log: &AckLog, what: &str) {
    ack_log.assert_freed_once();
    if message.contains(NULL_AUTH) {
        provider.assert_not_freed(what);
    } else {
        provider.assert_freed_once(what);
    }
}

/// A working headers-provider mux; panics if the create fails.
fn create_mux_with(
    sdk: *mut CZerobusSdk,
    table: &str,
    descriptor: Option<&[u8]>,
    stream_count: usize,
    options: *const CStreamConfigurationOptions,
    ack: MuxAck,
) -> Mux {
    let create = Create::new(sdk, table, stream_count).with(|c| {
        c.descriptor = descriptor.map(<[u8]>::to_vec);
        c.options = unsafe { options.as_ref() }.copied();
    });
    let mux = ok("create", |r| create.sync(ack, r));
    assert!(!mux.is_null());
    mux
}

/// A mock server (with `responses` injected for `table`), an SDK pointed at
/// it, and one JSON headers-provider mux over `lanes` lanes.
struct Fixture {
    // Held only to keep the mock server running while the test uses the mux.
    #[allow(dead_code)]
    runtime: Runtime,
    #[allow(dead_code)]
    server: MockZerobusServer,
    sdk: *mut CZerobusSdk,
    mux: Mux,
}

impl Fixture {
    fn new(
        table: &str,
        responses: Vec<MockResponse>,
        lanes: usize,
        options: &CStreamConfigurationOptions,
        ack: MuxAck,
    ) -> Self {
        let (runtime, server, url) = start_server();
        if !responses.is_empty() {
            runtime.block_on(server.inject_responses(table, responses));
        }
        let sdk = create_sdk(&url);
        let mux = create_mux_with(sdk, table, None, lanes, options, ack);
        Self {
            runtime,
            server,
            sdk,
            mux,
        }
    }

    fn free(self) {
        free_both(self.sdk, self.mux);
    }
}

fn close_ok(mux: Mux) {
    assert!(ok("close", |r| zerobus_multiplexed_stream_close(mux, r)));
}

// ---------------------------------------------------------------------------
// Blocking calls
// ---------------------------------------------------------------------------

/// Create a two-lane JSON mux with the selected auth kind.
fn create_auth_mux(sdk: *mut CZerobusSdk, table: *const c_char, auth: &CStreamAuth) -> Mux {
    let options = json_options();
    let mux = ok("auth mux create", |result| {
        zerobus_sdk_create_multiplexed_stream(
            sdk,
            table,
            ptr::null(),
            0,
            auth,
            2,
            &options,
            None,
            None,
            ptr::null_mut(),
            None,
            result,
        )
    });
    assert!(!mux.is_null());
    mux
}

/// Heap copies of a create's input strings, which the auth free hook zeroes,
/// so a read after the free sees an empty string.
struct SpoiledInputs {
    counter: FreeCounter,
    texts: Vec<*mut c_char>,
}

impl SpoiledInputs {
    fn leaked(texts: &[&str]) -> &'static Self {
        let texts = texts
            .iter()
            .map(|text| CString::new(*text).unwrap().into_raw())
            .collect();
        Box::leak(Box::new(Self {
            counter: FreeCounter::default(),
            texts,
        }))
    }

    fn user_data(&'static self) -> *mut c_void {
        self as *const Self as *mut c_void
    }

    fn text(&self, index: usize) -> *const c_char {
        self.texts[index]
    }
}

extern "C" fn spoil_inputs(user_data: *mut c_void) {
    let inputs = unsafe { &*(user_data as *const SpoiledInputs) };
    for &text in &inputs.texts {
        unsafe { *text = 0 };
    }
    inputs.counter.frees.fetch_add(1, Ordering::SeqCst);
}

struct FreeInAck {
    mux: AtomicUsize,
    events: std::sync::mpsc::Sender<(i32, bool)>,
}

extern "C" fn free_in_ack(_: i64, data: *mut c_void) {
    let state = unsafe { &*data.cast::<FreeInAck>() };
    let mux = state.mux.load(Ordering::SeqCst) as Mux;
    let mut result = new_result();
    let closed = zerobus_multiplexed_stream_close(mux, &mut result);
    let code = result.error_code;
    take_message(&mut result);
    zerobus_multiplexed_stream_free(mux);
    let _ = state.events.send((code, closed));
}

extern "C" fn free_in_ack_data(data: *mut c_void) {
    let state = unsafe { Box::from_raw(data.cast::<FreeInAck>()) };
    let _ = state.events.send((0, false));
}

/// Free from an ack callback does not wait for that callback itself.
#[test]
fn ack_callback_can_free_mux() {
    let (sender, receiver) = std::sync::mpsc::channel();
    let data = Box::into_raw(Box::new(FreeInAck {
        mux: AtomicUsize::new(0),
        events: sender,
    }));
    let ack_callback = MuxAck {
        on_ack: Some(free_in_ack),
        on_error: None,
        user_data: data.cast(),
        free_user_data: Some(free_in_ack_data),
    };
    let f = Fixture::new(
        "ffi.mux.free.in.ack",
        vec![ack(0)],
        1,
        &json_options(),
        ack_callback,
    );
    unsafe { (*data).mux.store(f.mux as usize, Ordering::SeqCst) };
    ok("ingest", |r| {
        zerobus_multiplexed_stream_ingest_json_record(f.mux, c"{}".as_ptr(), r)
    });
    assert_eq!(
        receiver.recv_timeout(Duration::from_secs(120)).unwrap(),
        (zerobus_ffi::ZEROBUS_ERROR_BLOCKING_IN_ACK_CALLBACK, false)
    );
    assert_eq!(
        receiver.recv_timeout(Duration::from_secs(120)).unwrap(),
        (0, false)
    );
    zerobus_sdk_free(f.sdk);
}

#[derive(Default)]
struct NestedOrdinaryCreate {
    sdk: usize,
    nested: Mutex<Option<(usize, bool, i32)>>,
}

extern "C" fn create_ordinary_stream_in_headers(data: *mut c_void, out: *mut CHeaders) {
    let state = unsafe { &*data.cast::<NestedOrdinaryCreate>() };
    let options = json_options();
    let mut result = new_result();
    let stream = zerobus_ffi::zerobus_sdk_create_stream_with_headers_provider(
        state.sdk as *mut CZerobusSdk,
        c"ffi.mux.ordinary.headers.nested".as_ptr(),
        ptr::null(),
        0,
        empty_headers,
        ptr::null_mut(),
        None,
        &options,
        &mut result,
    );
    let completion = (stream as usize, result.success, result.error_code);
    take_message(&mut result);
    *state.nested.lock().unwrap() = Some(completion);
    empty_headers(data, out);
}

/// A blocking create from an ordinary headers provider still works.
#[test]
fn ordinary_headers_callback_can_create_stream() {
    let (_runtime, _server, url) = start_server();
    let sdk = create_sdk(&url);
    let state = Box::leak(Box::new(NestedOrdinaryCreate {
        sdk: sdk as usize,
        nested: Mutex::new(None),
    }));
    let options = json_options();
    let outer = ok("ordinary outer create", |result| {
        zerobus_ffi::zerobus_sdk_create_stream_with_headers_provider(
            sdk,
            c"ffi.mux.ordinary.headers.outer".as_ptr(),
            ptr::null(),
            0,
            create_ordinary_stream_in_headers,
            state as *const NestedOrdinaryCreate as *mut c_void,
            None,
            &options,
            result,
        )
    });
    assert!(!outer.is_null());
    let (nested, success, code) = state.nested.lock().unwrap().take().unwrap();
    assert!(success, "nested create failed with error code {code}");
    assert_ne!(nested, 0);
    zerobus_ffi::zerobus_stream_free(nested as *mut zerobus_ffi::CZerobusStream);
    zerobus_ffi::zerobus_stream_free(outer);
    zerobus_sdk_free(sdk);
}

/// A sync create from the mux headers provider fails with the blocking-call
/// error, through both the sync and the async mux create.
#[test]
fn mux_headers_callback_rejects_sync_create() {
    let (_runtime, _server, url) = start_server();
    let sdk = create_sdk(&url);
    let state = Box::leak(Box::new(NestedOrdinaryCreate {
        sdk: sdk as usize,
        nested: Mutex::new(None),
    }));
    let mut auth = headers_auth(None);
    auth.headers_callback = Some(create_ordinary_stream_in_headers);
    auth.user_data = state as *const NestedOrdinaryCreate as *mut c_void;
    let check_nested = |what: &str| {
        let (nested, success, code) = state.nested.lock().unwrap().take().unwrap();
        assert!(!success, "{what}: nested create succeeded");
        assert_eq!(nested, 0, "{what}");
        assert_eq!(
            code,
            zerobus_ffi::ZEROBUS_ERROR_BLOCKING_IN_ACK_CALLBACK,
            "{what}"
        );
    };

    let mux = create_auth_mux(sdk, c"ffi.mux.headers.nested".as_ptr(), &auth);
    check_nested("sync mux create");
    close_ok(mux);
    zerobus_multiplexed_stream_free(mux);

    let options = json_options();
    let (sender, receiver) = std::sync::mpsc::channel::<(usize, bool, i32)>();
    let data = Box::into_raw(Box::new(sender)).cast();
    assert!(ok("async mux create", |r| {
        zerobus_sdk_create_multiplexed_stream_async(
            sdk,
            c"ffi.mux.headers.nested.async".as_ptr(),
            ptr::null(),
            0,
            &auth,
            2,
            &options,
            None,
            None,
            ptr::null_mut(),
            None,
            Some(pat_create_complete),
            data,
            r,
        )
    }));
    let (mux, success, _) = receiver.recv_timeout(Duration::from_secs(120)).unwrap();
    assert!(success);
    check_nested("async mux create");
    let mux = mux as Mux;
    close_ok(mux);
    free_both(sdk, mux);
}

struct CallbackRejectedMuxOps {
    mux: AtomicUsize,
    started: AtomicBool,
    events: std::sync::mpsc::Sender<(bool, i32, bool, i32, usize)>,
}

extern "C" fn reject_mux_ops_in_ack(_: i64, data: *mut c_void) {
    let state = unsafe { &*data.cast::<CallbackRejectedMuxOps>() };
    if state.started.swap(true, Ordering::SeqCst) {
        return;
    }
    let mux = state.mux.load(Ordering::SeqCst) as Mux;

    let mut close_result = new_result();
    let close_success = zerobus_multiplexed_stream_close(mux, &mut close_result);
    let close_code = close_result.error_code;
    take_message(&mut close_result);

    let mut recovery_result = new_result();
    let records = zerobus_multiplexed_stream_get_unacked_records(mux, &mut recovery_result);
    let recovery_success = recovery_result.success;
    let recovery_code = recovery_result.error_code;
    let len = records.len;
    zerobus_free_record_array(records);
    take_message(&mut recovery_result);

    let _ = state.events.send((
        close_success,
        close_code,
        recovery_success,
        recovery_code,
        len,
    ));
}

#[test]
fn callback_rejected_close_and_recovery_leave_mux_open() {
    let (sender, receiver) = std::sync::mpsc::channel();
    let state = Box::leak(Box::new(CallbackRejectedMuxOps {
        mux: AtomicUsize::new(0),
        started: AtomicBool::new(false),
        events: sender,
    }));
    let f = Fixture::new(
        "ffi.mux.rejected.close.recovery",
        vec![ack(0), ack(1)],
        1,
        &json_options(),
        MuxAck {
            on_ack: Some(reject_mux_ops_in_ack),
            on_error: None,
            user_data: state as *const CallbackRejectedMuxOps as *mut c_void,
            free_user_data: None,
        },
    );
    state.mux.store(f.mux as usize, Ordering::SeqCst);

    ok("first ingest", |result| {
        zerobus_multiplexed_stream_ingest_json_record(f.mux, c"{}".as_ptr(), result)
    });
    let (close_success, close_code, recovery_success, recovery_code, len) =
        receiver.recv_timeout(Duration::from_secs(120)).unwrap();
    assert!(!close_success);
    assert_eq!(
        close_code,
        zerobus_ffi::ZEROBUS_ERROR_BLOCKING_IN_ACK_CALLBACK
    );
    assert!(!recovery_success);
    assert_eq!(
        recovery_code,
        zerobus_ffi::ZEROBUS_ERROR_BLOCKING_IN_ACK_CALLBACK
    );
    assert_eq!(len, 0);
    assert!(!zerobus_multiplexed_stream_is_closed(f.mux));

    ok("ingest after rejected calls", |result| {
        zerobus_multiplexed_stream_ingest_json_record(f.mux, c"{}".as_ptr(), result)
    });
    assert!(ok("flush after rejected calls", |result| {
        zerobus_multiplexed_stream_flush(f.mux, result)
    }));
    assert_eq!(f.runtime.block_on(f.server.get_write_count()), 2);
    close_ok(f.mux);
    f.free();
}

struct CreateInFree {
    sdk: usize,
    sender: std::sync::mpsc::Sender<(usize, i32)>,
}

extern "C" fn create_in_free(data: *mut c_void) {
    let state = unsafe { Box::from_raw(data.cast::<CreateInFree>()) };
    let auth = headers_auth(None);
    let options = json_options();
    let mut result = new_result();
    let mux = zerobus_sdk_create_multiplexed_stream(
        state.sdk as *mut CZerobusSdk,
        c"ffi.mux.create.in.free".as_ptr(),
        ptr::null(),
        0,
        &auth,
        1,
        &options,
        None,
        None,
        ptr::null_mut(),
        None,
        &mut result,
    );
    let code = result.error_code;
    take_message(&mut result);
    let _ = state.sender.send((mux as usize, code));
}

/// An auth free hook on the caller thread can still create a mux.
#[test]
fn free_callback_can_create_mux() {
    let (_runtime, _server, url) = start_server();
    let sdk = create_sdk(&url);
    let (sender, receiver) = std::sync::mpsc::channel();
    let data = Box::into_raw(Box::new(CreateInFree {
        sdk: sdk as usize,
        sender,
    }))
    .cast();
    let mut auth: CStreamAuth = unsafe { std::mem::zeroed() };
    auth.struct_size = std::mem::size_of::<CStreamAuth>();
    auth.kind = CStreamAuthKind::OAUTH;
    auth.client_id = c"id".as_ptr();
    auth.client_secret = c"secret".as_ptr();
    auth.user_data = data;
    auth.free_user_data = Some(create_in_free);
    let mut result = new_result();
    let outer = zerobus_sdk_create_multiplexed_stream(
        ptr::null_mut(),
        ptr::null(),
        ptr::null(),
        0,
        &auth,
        1,
        ptr::null(),
        None,
        None,
        ptr::null_mut(),
        None,
        &mut result,
    );
    assert!(outer.is_null());
    assert_eq!(result.error_code, ZEROBUS_ERROR_INVALID_POINTER);
    take_message(&mut result);
    let (mux, code) = receiver.recv_timeout(Duration::from_secs(120)).unwrap();
    assert_eq!(code, 0);
    let mux = mux as Mux;
    assert!(!mux.is_null());
    close_ok(mux);
    free_both(sdk, mux);
}

/// OAuth mints a token and sends it on each mux lane.
#[test]
fn oauth_create_mints_token_and_opens_mux() {
    const TABLE: &str = "ffi.mux.oauth";
    let (runtime, server, url) = start_server();
    let (oauth, uc_url) = runtime.block_on(start_mock_oauth_server());
    runtime.block_on(oauth.set_responses(vec![MockTokenResponse::ok("token-1")]));
    let sdk = create_sdk_with_uc(&url, &uc_url);
    let inputs = SpoiledInputs::leaked(&["client-id", "client-secret", TABLE]);
    let mut auth: CStreamAuth = unsafe { std::mem::zeroed() };
    auth.struct_size = std::mem::size_of::<CStreamAuth>();
    auth.kind = CStreamAuthKind::OAUTH;
    auth.user_data = inputs.user_data();
    auth.free_user_data = Some(spoil_inputs);
    auth.client_id = inputs.text(0);
    auth.client_secret = inputs.text(1);
    let mux = create_auth_mux(sdk, inputs.text(2), &auth);
    assert_eq!(inputs.counter.frees(), 1);
    assert_eq!(inputs.counter.calls(), 0);
    assert_eq!(oauth.mint_count(), 1);
    let requests = runtime.block_on(oauth.requests());
    assert_eq!(requests.len(), 1, "one mint for both lanes");
    assert_eq!(
        requests[0].header("authorization"),
        Some("Basic Y2xpZW50LWlkOmNsaWVudC1zZWNyZXQ="),
        "the mint carries the CStreamAuth client_id and secret"
    );
    let headers = runtime.block_on(server.get_auth_headers());
    assert_eq!(headers.len(), 2);
    for lane in headers {
        assert_eq!(lane.authorization.as_deref(), Some("Bearer token-1"));
        assert_eq!(lane.table_name.as_deref(), Some(TABLE));
    }
    close_ok(mux);
    free_both(sdk, mux);
}

struct PatOwner {
    token: [u8; 9],
    frees: usize,
}

extern "C" fn poison_pat(data: *mut c_void) {
    let owner = unsafe { &mut *data.cast::<PatOwner>() };
    owner.token.copy_from_slice(b"bad-pat!\0");
    owner.frees += 1;
}

/// PAT auth is copied before release and sent on every mux lane.
#[test]
fn pat_create_opens_mux_and_sends_token() {
    const TABLE: &CStr = c"ffi.mux.pat";
    let (runtime, server, url) = start_server();
    let builder = zerobus_sdk_builder_new();
    let endpoint = CString::new(url).unwrap();
    zerobus_sdk_builder_endpoint(builder, endpoint.as_ptr());
    zerobus_sdk_builder_disable_tls(builder);
    let sdk = ok("build SDK without workspace URL", |r| {
        zerobus_sdk_builder_build(builder, r)
    });
    let mut owner = PatOwner {
        token: *b"test-pat\0",
        frees: 0,
    };
    let mut auth: CStreamAuth = unsafe { std::mem::zeroed() };
    auth.struct_size = std::mem::size_of::<CStreamAuth>();
    auth.kind = CStreamAuthKind::PAT;
    auth.token = owner.token.as_ptr().cast();
    auth.user_data = (&mut owner as *mut PatOwner).cast();
    auth.free_user_data = Some(poison_pat);
    let mux = create_auth_mux(sdk, TABLE.as_ptr(), &auth);
    assert_eq!(owner.frees, 1);
    assert_eq!(&owner.token, b"bad-pat!\0");
    let headers = runtime.block_on(server.get_auth_headers());
    assert_eq!(headers.len(), 2);
    for lane in headers {
        assert_eq!(lane.authorization.as_deref(), Some("Bearer test-pat"));
        assert_eq!(lane.table_name.as_deref(), TABLE.to_str().ok());
    }
    close_ok(mux);
    free_both(sdk, mux);
}

extern "C" fn pat_create_complete(mux: Mux, result: *const CResult, data: *mut c_void) {
    let sender =
        unsafe { Box::from_raw(data.cast::<std::sync::mpsc::Sender<(usize, bool, i32)>>()) };
    let success = unsafe { (*result).success };
    let mut blocking = new_result();
    zerobus_ffi::zerobus_sdk_create_stream(
        ptr::null_mut(),
        ptr::null(),
        ptr::null(),
        0,
        ptr::null(),
        ptr::null(),
        ptr::null(),
        &mut blocking,
    );
    let code = blocking.error_code;
    take_message(&mut blocking);
    let _ = sender.send((mux as usize, success, code));
}

/// The async create also sends PAT auth on each lane.
#[test]
fn pat_async_create_opens_mux_and_sends_token() {
    let (runtime, server, url) = start_server();
    let sdk = create_sdk(&url);
    let mut auth: CStreamAuth = unsafe { std::mem::zeroed() };
    auth.struct_size = std::mem::size_of::<CStreamAuth>();
    auth.kind = CStreamAuthKind::PAT;
    auth.token = c"test-pat".as_ptr();
    let options = json_options();
    let (sender, receiver) = std::sync::mpsc::channel::<(usize, bool, i32)>();
    let data = Box::into_raw(Box::new(sender)).cast();
    let accepted = ok("async PAT create", |r| {
        zerobus_sdk_create_multiplexed_stream_async(
            sdk,
            c"ffi.mux.pat.async".as_ptr(),
            ptr::null(),
            0,
            &auth,
            2,
            &options,
            None,
            None,
            ptr::null_mut(),
            None,
            Some(pat_create_complete),
            data,
            r,
        )
    });
    assert!(accepted);
    let (mux, success, blocking_code) = receiver.recv_timeout(Duration::from_secs(120)).unwrap();
    assert!(success);
    assert_eq!(
        blocking_code,
        zerobus_ffi::ZEROBUS_ERROR_BLOCKING_IN_ACK_CALLBACK
    );
    let mux = mux as Mux;
    assert!(!mux.is_null());
    let headers = runtime.block_on(server.get_auth_headers());
    assert_eq!(headers.len(), 2);
    for lane in headers {
        assert_eq!(lane.authorization.as_deref(), Some("Bearer test-pat"));
    }
    close_ok(mux);
    free_both(sdk, mux);
}

extern "C" fn federated_token(user_data: *mut c_void, out: *mut CIdpToken) {
    let counter = unsafe { &(*user_data.cast::<SpoiledInputs>()).counter };
    write_federated_token(counter, out);
}

extern "C" fn counting_federated_token(user_data: *mut c_void, out: *mut CIdpToken) {
    let counter = unsafe { &*user_data.cast::<FreeCounter>() };
    write_federated_token(counter, out);
}

fn write_federated_token(counter: &FreeCounter, out: *mut CIdpToken) {
    counter.calls.fetch_add(1, Ordering::SeqCst);
    let token = b"idp-jwt-token";
    unsafe {
        (*out).token = zerobus_alloc_cstring(token.as_ptr(), token.len());
    }
}

/// Federation exchanges an IdP token and opens each mux lane.
#[test]
fn federated_create_exchanges_token_and_opens_mux() {
    const TABLE: &str = "ffi.mux.federated";
    let (runtime, server, url) = start_server();
    let (oauth, uc_url) = runtime.block_on(start_mock_oauth_server());
    runtime.block_on(oauth.set_responses(vec![MockTokenResponse::ok("exchanged-token")]));
    let sdk = create_sdk_with_uc(&url, &uc_url);
    let inputs = SpoiledInputs::leaked(&["client-id", "ffi-mux-federated", TABLE]);
    let supplier = &inputs.counter;
    let mut auth: CStreamAuth = unsafe { std::mem::zeroed() };
    auth.struct_size = std::mem::size_of::<CStreamAuth>();
    auth.kind = CStreamAuthKind::FEDERATED;
    auth.idp_token_callback = Some(federated_token);
    auth.user_data = inputs.user_data();
    auth.free_user_data = Some(spoil_inputs);
    auth.client_id = inputs.text(0);
    auth.cache_identity = inputs.text(1);
    let mux = create_auth_mux(sdk, inputs.text(2), &auth);
    assert_eq!(supplier.calls(), 1, "one IdP callback call for both lanes");
    assert_eq!(supplier.frees(), 0, "the mux owns the supplier user_data");
    assert_eq!(oauth.mint_count(), 1);
    let requests = runtime.block_on(oauth.requests());
    assert_eq!(requests.len(), 1, "one exchange for both lanes");
    assert_eq!(
        requests[0].form_value("subject_token"),
        Some("idp-jwt-token"),
        "the exchange sends the callback's IdP token"
    );
    assert_eq!(
        requests[0].form_value("client_id"),
        Some("client-id"),
        "workload federation sends the CStreamAuth client_id"
    );
    let headers = runtime.block_on(server.get_auth_headers());
    assert_eq!(headers.len(), 2);
    for lane in headers {
        assert_eq!(
            lane.authorization.as_deref(),
            Some("Bearer exchanged-token")
        );
        assert_eq!(lane.table_name.as_deref(), Some(TABLE));
    }
    close_ok(mux);
    free_both(sdk, mux);
    supplier.assert_freed_once("federated");
}

/// Every failing sync create reports its error (retryable only for a
/// connect failure) and frees the headers and ack `user_data` once (the
/// headers one only if the FFI could read `auth`).
#[test]
fn sync_create_failures_report_and_free_once() {
    type Row = (&'static str, fn(&mut Create), bool, i32, &'static str);
    let rows: [Row; 13] = [
        (
            "offset_id_seed",
            |c| c.options.as_mut().unwrap().has_offset_id_seed = true,
            false,
            zerobus_ffi::ZEROBUS_ERROR_INVALID_ARGUMENT,
            "Invalid argument: offset_id_seed applies only to persistent streams.",
        ),
        (
            "stream_count=65",
            |c| c.stream_count = 65,
            false,
            zerobus_ffi::ZEROBUS_ERROR_INVALID_ARGUMENT,
            "Invalid argument: multiplexed stream_count must be between 1 and 64.",
        ),
        (
            "stream_count=usize::MAX",
            |c| c.stream_count = usize::MAX,
            false,
            zerobus_ffi::ZEROBUS_ERROR_INVALID_ARGUMENT,
            "Invalid argument: multiplexed stream_count must be between 1 and 64.",
        ),
        (
            "sdk=NULL",
            |c| c.sdk = ptr::null_mut(),
            false,
            zerobus_ffi::ZEROBUS_ERROR_INVALID_POINTER,
            NULL_SDK,
        ),
        (
            "table=NULL",
            |c| c.table = None,
            false,
            zerobus_ffi::ZEROBUS_ERROR_INVALID_POINTER,
            NULL_ARG,
        ),
        (
            "options->ack_on_ack",
            |c| c.options.as_mut().unwrap().ack_on_ack = Some(log_ack),
            false,
            zerobus_ffi::ZEROBUS_ERROR_INVALID_ARGUMENT,
            OPTIONS_ACK,
        ),
        (
            "options->ack_on_error",
            |c| c.options.as_mut().unwrap().ack_on_error = Some(log_error),
            false,
            zerobus_ffi::ZEROBUS_ERROR_INVALID_ARGUMENT,
            OPTIONS_ACK,
        ),
        (
            "connect failure",
            |_| {},
            true,
            zerobus_ffi::ZEROBUS_ERROR_CREATE_STREAM,
            CONNECT_FAILURE,
        ),
        (
            "auth=NULL",
            |c| c.auth_edit = |a| *a = None,
            false,
            zerobus_ffi::ZEROBUS_ERROR_INVALID_POINTER,
            NULL_AUTH,
        ),
        (
            "auth kind=99",
            |c| c.auth_edit = |a| a.as_mut().unwrap().kind = CStreamAuthKind(99),
            false,
            zerobus_ffi::ZEROBUS_ERROR_INVALID_ARGUMENT,
            AUTH_UNKNOWN_KIND,
        ),
        // One row per kind the mux accepts besides the headers provider: the
        // auth `user_data` is freed once whether or not a supplier took it.
        (
            "auth kind=OAUTH, client_secret=NULL",
            |c| {
                c.auth_edit = |a| {
                    let a = a.as_mut().unwrap();
                    a.kind = CStreamAuthKind::OAUTH;
                    a.client_id = c"client-id".as_ptr();
                }
            },
            false,
            zerobus_ffi::ZEROBUS_ERROR_INVALID_POINTER,
            "client_secret must not be NULL for CStreamAuthKind_OAUTH",
        ),
        (
            "auth kind=FEDERATED, cache_identity=NULL",
            |c| {
                c.auth_edit = |a| {
                    let a = a.as_mut().unwrap();
                    a.kind = CStreamAuthKind::FEDERATED;
                    a.headers_callback = None;
                    a.idp_token_callback = Some(counting_federated_token);
                }
            },
            false,
            zerobus_ffi::ZEROBUS_ERROR_INVALID_POINTER,
            "cache_identity must be a non-null UTF-8 string",
        ),
        (
            "auth kind=PAT with headers callback",
            |c| c.auth_edit = |a| a.as_mut().unwrap().kind = CStreamAuthKind(3),
            false,
            zerobus_ffi::ZEROBUS_ERROR_INVALID_ARGUMENT,
            "must be NULL for CStreamAuthKind_PAT",
        ),
    ];
    let sdk = unreachable_sdk();
    for (case, edit, retryable, expected_code, expected) in rows {
        let (create, provider, ack_log, ack) = owned_user_data(failing_create(sdk, edit));
        let mut result = new_result();
        let mux = create.sync(ack, &mut result);
        assert!(mux.is_null() && !result.success, "{case}");
        assert_eq!(result.is_retryable, retryable, "{case}");
        assert_eq!(result.error_code, expected_code, "{case}");
        let message = take_message(&mut result);
        if matches!(
            case,
            "offset_id_seed" | "stream_count=65" | "stream_count=usize::MAX"
        ) {
            assert_eq!(message, expected, "{case}");
        } else {
            assert!(message.contains(expected), "{case}: {message}");
        }
        assert_row_freed(&message, provider, ack_log, case);
    }

    // An invalid result size rejects the call before its body runs, but both
    // user_data owners must still be released.
    let (create, provider, ack_log, ack) = owned_user_data(failing_create(sdk, |_| {}));
    let mut result = new_result();
    result.struct_size = 0;
    assert!(create.sync(ack, &mut result).is_null());
    assert_eq!(result.error_code, 0, "an invalid result is not written");
    assert_eq!(provider.frees(), 1);
    assert_eq!(ack_log.frees(), 1);

    // A NULL `free_ack_user_data` and a NULL `result` are allowed.
    let log = AckLog::default();
    let mut result = new_result();
    let create = failing_create(sdk, |c| c.table = None);
    assert!(create.sync(MuxAck::log(&log), &mut result).is_null());
    take_message(&mut result);
    let create = failing_create(sdk, |c| c.stream_count = 0);
    assert!(create.sync(MuxAck::none(), ptr::null_mut()).is_null());
    zerobus_sdk_free(sdk);
}

/// The FFI frees the headers and ack `user_data` exactly once: on success
/// only at free; at create when both ack callbacks are NULL;
/// after a failed open, with no handle.
#[test]
fn ffi_owned_user_data_is_freed_once() {
    // (a) Success with callbacks: nothing is freed until free. This create
    // passes a DescriptorProto and NULL options: the FFI decodes it, and the
    // record type defaults to proto.
    {
        let what = "sync";
        let (runtime, server, url) = start_server();
        // No CreateStream entry: each lane acks its offset 0.
        runtime.block_on(server.inject_responses("ffi.mux.own", vec![ack(0)]));
        let (provider, ack_log) = (FreeCounter::leaked(), AckLog::leaked());
        let sdk = create_sdk(&url);
        let descriptor = utils::create_test_descriptor_proto()
            .unwrap()
            .encode_to_vec();
        let ack = MuxAck::owned(ack_log, true);
        let create = Create::new(sdk, "ffi.mux.own", 2).with(|c| {
            c.descriptor = Some(descriptor);
            c.options = None;
            c.provider = Some(provider);
        });
        let mux = ok("create", |r| create.sync(ack, r));
        assert!(provider.calls() >= 2, "{what}: every lane fetches headers");
        close_ok(mux);
        ack_log.assert_not_freed(&format!("{what} close"));
        assert_eq!(provider.frees(), 0, "{what}: the handle owns user_data");
        zerobus_multiplexed_stream_free(mux);
        ack_log.assert_freed_once();
        provider.assert_freed_once(what);
        zerobus_sdk_free(sdk);
    }

    // (b) Both ack callbacks NULL: the ack user_data is freed at create.
    let ack_log = AckLog::leaked();
    let ack = MuxAck::owned(ack_log, false);
    let f = Fixture::new("ffi.mux.ack.none", vec![], 1, &json_options(), ack);
    ack_log.assert_freed_once();
    assert!(
        !zerobus_multiplexed_stream_is_closed(f.mux),
        "open after create"
    );
    close_ok(f.mux);
    assert!(
        zerobus_multiplexed_stream_is_closed(f.mux),
        "closed after close"
    );
    f.free();
    ack_log.assert_freed_once();

    // (c) Failed open: both lanes share both user_datas and are rejected. No
    // handle; each is freed once.
    let (runtime, server, url) = start_server();
    let sdk = create_sdk(&url);
    let options = json_options_terminal();
    {
        let what = "sync headers";
        let table = "ffi.mux.partial_sync_headers";
        runtime.block_on(server.inject_responses(table, rejected_lanes(2)));
        let (provider, ack_log) = (FreeCounter::leaked(), AckLog::leaked());
        let ack = MuxAck::owned(ack_log, true);
        let create = Create::new(sdk, table, 2).with(|c| {
            c.options = Some(options);
            c.provider = Some(provider);
        });
        let mut result = new_result();
        let mux = create.sync(ack, &mut result);
        let message = expect_permanent_failure(&mut result, what);
        assert!(mux.is_null(), "{what}: {message}");
        assert!(message.contains("denied"), "{what}: {message}");
        ack_log.assert_freed_once();
        provider.assert_freed_once(what);
    }
    zerobus_sdk_free(sdk);
}

/// The four ingest calls preserve payloads and IDs, including a negative ID.
#[test]
fn blocking_ingest_flush_wait_and_ids_cross_abi() {
    let (runtime, server, url) = start_server();
    runtime.block_on(server.inject_responses("ffi.mux.proto.ingest", vec![ack(0), ack(1), ack(2)]));
    let sdk = create_sdk(&url);
    let descriptor = utils::create_test_descriptor_proto()
        .unwrap()
        .encode_to_vec();
    let mux = create_mux_with(
        sdk,
        "ffi.mux.proto.ingest",
        Some(&descriptor),
        1,
        ptr::null(),
        MuxAck::none(),
    );
    let bytes = [b"a".as_slice(), b"b".as_slice()];
    let ptrs = [bytes[0].as_ptr(), bytes[1].as_ptr()];
    let lens = [bytes[0].len(), bytes[1].len()];
    let first = ok("proto single", |r| {
        zerobus_multiplexed_stream_ingest_proto_record(mux, ptrs[0], lens[0], r)
    });
    let last = ok("proto batch", |r| {
        zerobus_multiplexed_stream_ingest_proto_records(mux, ptrs.as_ptr(), lens.as_ptr(), 2, r)
    });
    let empty_record = ok("empty proto record", |r| {
        zerobus_multiplexed_stream_ingest_proto_record(mux, ptr::null(), 0, r)
    });
    assert_eq!(
        ok("empty proto batch", |r| {
            zerobus_multiplexed_stream_ingest_proto_records(mux, ptr::null(), ptr::null(), 0, r)
        }),
        -2
    );
    assert!(ok("proto flush", |r| zerobus_multiplexed_stream_flush(
        mux, r
    )));
    assert_eq!(runtime.block_on(server.get_write_count()), 4);
    for id in [first, last, empty_record] {
        assert!(ok("proto wait", |r| {
            zerobus_multiplexed_stream_wait_for_message_id(mux, id, r)
        }));
    }
    let unacked = ok("proto unacked", |r| {
        zerobus_multiplexed_stream_get_unacked_records(mux, r)
    });
    assert_eq!(unacked.len, 0);
    zerobus_free_record_array(unacked);
    free_both(sdk, mux);

    // Every lane acks offset zero; lane 32 produces an ID with the sign bit set.
    // No callback wait cap: close must wait for every queued callback, so the
    // count check below does not rely on flush alone.
    let mut options = json_options();
    options.has_callback_max_wait_time_ms = false;
    let log = AckLog::leaked();
    let f = Fixture::new("ffi.mux.ids", vec![ack(0)], 33, &options, MuxAck::log(log));
    let json = CString::new("{}").unwrap();
    let one = [json.as_ptr()];
    let mut ids = Vec::new();
    for i in 0..33 {
        let id = ok("json ingest", |r| {
            if i % 2 == 0 {
                zerobus_multiplexed_stream_ingest_json_record(f.mux, json.as_ptr(), r)
            } else {
                zerobus_multiplexed_stream_ingest_json_records(f.mux, one.as_ptr(), 1, r)
            }
        });
        ids.push(id);
    }
    assert_eq!(
        ok("empty json batch", |r| {
            zerobus_multiplexed_stream_ingest_json_records(f.mux, ptr::null(), 0, r)
        }),
        -2
    );
    assert!(ok("json flush", |r| zerobus_multiplexed_stream_flush(
        f.mux, r
    )));
    let negative = *ids.iter().find(|&&id| id < 0).expect("lane 32 ID");
    assert!(ok("negative ID wait", |r| {
        zerobus_multiplexed_stream_wait_for_message_id(f.mux, negative, r)
    }));
    close_ok(f.mux);
    f.free();
    let mut acked = log.acks.lock().unwrap().clone();
    acked.sort_unstable();
    ids.sort_unstable();
    assert_eq!(acked, ids);
}

/// Check mux C inputs before the core sees them, including batch elements.
#[test]
fn blocking_input_errors_have_typed_codes() {
    let f = Fixture::new(
        "ffi.mux.args",
        vec![ack(0)],
        1,
        &json_options(),
        MuxAck::none(),
    );
    let json = CString::new("{}").unwrap();
    let bad_utf8 = [0xffu8, 0];
    let null_proto = [json.as_ptr().cast(), ptr::null()];
    let lengths = [1usize, 1];
    let null_json: [*const c_char; 2] = [json.as_ptr(), ptr::null()];
    let too_many = isize::MAX as usize / std::mem::size_of::<*const u8>() + 1;
    macro_rules! check {
        ($name:literal, $code:expr, $message:expr, |$r:ident| $call:expr) => {{
            let mut result = new_result();
            let $r = &mut result as *mut CResult;
            $call;
            assert!(!result.success && !result.is_retryable, "{}", $name);
            let text = take_message(&mut result);
            assert_eq!(result.error_code, $code, "{}: {text}", $name);
            assert_eq!(text, $message, "{}", $name);
        }};
    }
    let null = ptr::null_mut();
    check!(
        "proto handle",
        ZEROBUS_ERROR_INVALID_POINTER,
        "Multiplexed stream pointer is null",
        |r| assert_eq!(
            zerobus_multiplexed_stream_ingest_proto_record(null, json.as_ptr().cast(), 1, r),
            -1
        )
    );
    check!(
        "proto data",
        ZEROBUS_ERROR_INVALID_POINTER,
        "Invalid data pointer",
        |r| assert_eq!(
            zerobus_multiplexed_stream_ingest_proto_record(f.mux, ptr::null(), 1, r),
            -1
        )
    );
    check!(
        "json handle",
        ZEROBUS_ERROR_INVALID_POINTER,
        "Multiplexed stream pointer is null",
        |r| assert_eq!(
            zerobus_multiplexed_stream_ingest_json_record(null, json.as_ptr(), r),
            -1
        )
    );
    check!(
        "json data",
        ZEROBUS_ERROR_INVALID_POINTER,
        "Null pointer passed",
        |r| assert_eq!(
            zerobus_multiplexed_stream_ingest_json_record(f.mux, ptr::null(), r),
            -1
        )
    );
    check!(
        "json utf8",
        ZEROBUS_ERROR_INVALID_ARGUMENT,
        "Invalid UTF-8 string",
        |r| assert_eq!(
            zerobus_multiplexed_stream_ingest_json_record(f.mux, bad_utf8.as_ptr().cast(), r),
            -1
        )
    );
    check!(
        "proto batch handle",
        ZEROBUS_ERROR_INVALID_POINTER,
        "Multiplexed stream pointer is null",
        |r| assert_eq!(
            zerobus_multiplexed_stream_ingest_proto_records(
                null,
                null_proto.as_ptr(),
                lengths.as_ptr(),
                1,
                r
            ),
            -1
        )
    );
    check!(
        "proto array",
        ZEROBUS_ERROR_INVALID_POINTER,
        "Invalid records pointer",
        |r| assert_eq!(
            zerobus_multiplexed_stream_ingest_proto_records(
                f.mux,
                ptr::null(),
                lengths.as_ptr(),
                1,
                r
            ),
            -1
        )
    );
    check!(
        "proto lengths",
        ZEROBUS_ERROR_INVALID_POINTER,
        "Invalid records pointer",
        |r| assert_eq!(
            zerobus_multiplexed_stream_ingest_proto_records(
                f.mux,
                null_proto.as_ptr(),
                ptr::null(),
                1,
                r
            ),
            -1
        )
    );
    check!(
        "proto element",
        ZEROBUS_ERROR_INVALID_POINTER,
        "Invalid data pointer",
        |r| assert_eq!(
            zerobus_multiplexed_stream_ingest_proto_records(
                f.mux,
                null_proto.as_ptr(),
                lengths.as_ptr(),
                2,
                r
            ),
            -1
        )
    );
    check!(
        "proto count",
        ZEROBUS_ERROR_INVALID_ARGUMENT,
        "Invalid record count",
        |r| assert_eq!(
            zerobus_multiplexed_stream_ingest_proto_records(
                f.mux,
                null_proto.as_ptr(),
                lengths.as_ptr(),
                too_many,
                r
            ),
            -1
        )
    );
    check!(
        "proto data length",
        ZEROBUS_ERROR_INVALID_ARGUMENT,
        "Invalid data length",
        |r| assert_eq!(
            zerobus_multiplexed_stream_ingest_proto_record(
                f.mux,
                json.as_ptr().cast(),
                isize::MAX as usize + 1,
                r
            ),
            -1
        )
    );
    check!(
        "proto batch data length",
        ZEROBUS_ERROR_INVALID_ARGUMENT,
        "Invalid data length",
        |r| assert_eq!(
            zerobus_multiplexed_stream_ingest_proto_records(
                f.mux,
                null_proto.as_ptr(),
                [isize::MAX as usize + 1].as_ptr(),
                1,
                r
            ),
            -1
        )
    );
    check!(
        "json batch handle",
        ZEROBUS_ERROR_INVALID_POINTER,
        "Multiplexed stream pointer is null",
        |r| assert_eq!(
            zerobus_multiplexed_stream_ingest_json_records(null, null_json.as_ptr(), 1, r),
            -1
        )
    );
    check!(
        "json array",
        ZEROBUS_ERROR_INVALID_POINTER,
        "Invalid records pointer",
        |r| assert_eq!(
            zerobus_multiplexed_stream_ingest_json_records(f.mux, ptr::null(), 1, r),
            -1
        )
    );
    check!(
        "json element",
        ZEROBUS_ERROR_INVALID_POINTER,
        "Null pointer passed",
        |r| assert_eq!(
            zerobus_multiplexed_stream_ingest_json_records(f.mux, null_json.as_ptr(), 2, r),
            -1
        )
    );
    check!(
        "json count",
        ZEROBUS_ERROR_INVALID_ARGUMENT,
        "Invalid record count",
        |r| assert_eq!(
            zerobus_multiplexed_stream_ingest_json_records(f.mux, null_json.as_ptr(), too_many, r),
            -1
        )
    );
    check!(
        "wait handle",
        ZEROBUS_ERROR_INVALID_POINTER,
        "Multiplexed stream pointer is null",
        |r| assert!(!zerobus_multiplexed_stream_wait_for_message_id(null, 0, r))
    );
    check!(
        "flush handle",
        ZEROBUS_ERROR_INVALID_POINTER,
        "Multiplexed stream pointer is null",
        |r| assert!(!zerobus_multiplexed_stream_flush(null, r))
    );
    check!(
        "unacked handle",
        ZEROBUS_ERROR_INVALID_POINTER,
        "Multiplexed stream pointer is null",
        |r| {
            let records = zerobus_multiplexed_stream_get_unacked_records(null, r);
            assert!(records.records.is_null());
            assert_eq!(records.len, 0);
        }
    );
    ok("valid after errors", |r| {
        zerobus_multiplexed_stream_ingest_json_record(f.mux, json.as_ptr(), r)
    });
    assert!(ok("flush after errors", |r| {
        zerobus_multiplexed_stream_flush(f.mux, r)
    }));
    assert_eq!(f.runtime.block_on(f.server.get_write_count()), 1);
    close_ok(f.mux);
    f.free();
}

/// A terminal response leaves the submitted payloads available for recovery,
/// byte-exact, for JSON and protobuf records alike.
#[test]
fn unacked_records_preserve_batch_payloads() {
    let gate = Arc::new(MockResponseGate::new());
    let f = Fixture::new(
        "ffi.mux.unacked",
        vec![MockResponse::GatedError {
            status: Status::permission_denied("denied"),
            gate: Arc::clone(&gate),
            sent: Arc::new(tokio::sync::Notify::new()),
        }],
        1,
        &json_options_terminal(),
        MuxAck::none(),
    );
    let a = CString::new("{\"a\":1}").unwrap();
    let b = CString::new("{\"b\":2}").unwrap();
    let c = CString::new("{\"c\":3}").unwrap();
    let records = [a.as_ptr(), b.as_ptr()];
    let batch_id = ok("json batch", |r| {
        zerobus_multiplexed_stream_ingest_json_records(f.mux, records.as_ptr(), records.len(), r)
    });
    ok("json single", |r| {
        zerobus_multiplexed_stream_ingest_json_record(f.mux, c.as_ptr(), r)
    });
    f.runtime.block_on(async {
        tokio::time::timeout(Duration::from_secs(120), gate.wait_until_entered())
            .await
            .expect("server reached gate")
    });
    gate.release();
    let mut result = new_result();
    assert!(!zerobus_multiplexed_stream_flush(f.mux, &mut result));
    assert_eq!(result.error_code, zerobus_ffi::ZEROBUS_ERROR_STREAM_CLOSED);
    assert_eq!(result.grpc_code, tonic::Code::PermissionDenied as i32);
    assert!(!result.is_retryable);
    take_message(&mut result);
    // The failed lane fails the wait for its own message ID ...
    let mut result = new_result();
    assert!(!zerobus_multiplexed_stream_wait_for_message_id(
        f.mux,
        batch_id,
        &mut result
    ));
    assert_eq!(result.error_code, zerobus_ffi::ZEROBUS_ERROR_STREAM_CLOSED);
    take_message(&mut result);
    // ... and the closed mux rejects further ingests, single or empty batch.
    let mut result = new_result();
    assert_eq!(
        zerobus_multiplexed_stream_ingest_json_record(f.mux, c.as_ptr(), &mut result),
        -1
    );
    assert!(!result.success && !result.is_retryable);
    take_message(&mut result);
    let mut result = new_result();
    assert_eq!(
        zerobus_multiplexed_stream_ingest_json_records(f.mux, ptr::null(), 0, &mut result),
        -1
    );
    assert!(!result.success);
    take_message(&mut result);
    let collect_unacked = || {
        let unacked = ok("unacked", |r| {
            zerobus_multiplexed_stream_get_unacked_records(f.mux, r)
        });
        let mut values = Vec::new();
        for i in 0..unacked.len {
            let record = unsafe { &*unacked.records.add(i) };
            assert!(record.is_json);
            values.push((
                record.data_len,
                unsafe { std::slice::from_raw_parts(record.data, record.data_len) }.to_vec(),
            ));
        }
        zerobus_free_record_array(unacked);
        values
    };
    // Every call returns the same records, in the same order.
    let mut values = collect_unacked();
    assert_eq!(collect_unacked(), values);
    values.sort();
    let mut expected = vec![
        (a.as_bytes().len(), a.as_bytes().to_vec()),
        (b.as_bytes().len(), b.as_bytes().to_vec()),
        (c.as_bytes().len(), c.as_bytes().to_vec()),
    ];
    expected.sort();
    assert_eq!(values, expected);
    f.free();

    // A protobuf mux: a record with an embedded zero byte and a batch with
    // distinct lengths come back byte-exact, flagged as not JSON.
    let gate = Arc::new(MockResponseGate::new());
    let (runtime, server, url) = start_server();
    runtime.block_on(server.inject_responses(
        "ffi.mux.unacked.proto",
        vec![MockResponse::GatedError {
            status: Status::permission_denied("denied"),
            gate: Arc::clone(&gate),
            sent: Arc::new(tokio::sync::Notify::new()),
        }],
    ));
    let sdk = create_sdk(&url);
    let descriptor = utils::create_test_descriptor_proto()
        .unwrap()
        .encode_to_vec();
    let mut options = utils::ffi_default_config();
    options.recovery = false;
    let mux = create_mux_with(
        sdk,
        "ffi.mux.unacked.proto",
        Some(&descriptor),
        1,
        &options,
        MuxAck::none(),
    );
    let zero_byte = [b'a', 0, b'b'];
    let batch = [b"x".as_slice(), b"yy".as_slice()];
    let ptrs = [batch[0].as_ptr(), batch[1].as_ptr()];
    let lens = [batch[0].len(), batch[1].len()];
    ok("proto single", |r| {
        zerobus_multiplexed_stream_ingest_proto_record(mux, zero_byte.as_ptr(), 3, r)
    });
    ok("proto batch", |r| {
        zerobus_multiplexed_stream_ingest_proto_records(mux, ptrs.as_ptr(), lens.as_ptr(), 2, r)
    });
    runtime.block_on(async {
        tokio::time::timeout(Duration::from_secs(120), gate.wait_until_entered())
            .await
            .expect("server reached gate")
    });
    gate.release();
    let mut result = new_result();
    assert!(!zerobus_multiplexed_stream_flush(mux, &mut result));
    assert_eq!(result.error_code, zerobus_ffi::ZEROBUS_ERROR_STREAM_CLOSED);
    take_message(&mut result);
    let unacked = ok("proto unacked", |r| {
        zerobus_multiplexed_stream_get_unacked_records(mux, r)
    });
    let mut values = Vec::new();
    for i in 0..unacked.len {
        let record = unsafe { &*unacked.records.add(i) };
        assert!(!record.is_json);
        values.push((
            record.data_len,
            unsafe { std::slice::from_raw_parts(record.data, record.data_len) }.to_vec(),
        ));
    }
    zerobus_free_record_array(unacked);
    values.sort();
    let mut expected = vec![
        (3, zero_byte.to_vec()),
        (batch[0].len(), batch[0].to_vec()),
        (batch[1].len(), batch[1].to_vec()),
    ];
    expected.sort();
    assert_eq!(values, expected);
    free_both(sdk, mux);
}

/// Concurrent callers share a mux without losing IDs or acknowledgments.
#[test]
fn concurrent_ingest_callers_share_mux() {
    let responses = (0..4).map(ack).collect();
    let f = Fixture::new(
        "ffi.mux.concurrent",
        responses,
        4,
        &json_options(),
        MuxAck::none(),
    );
    let mux = f.mux as usize;
    let start = Arc::new(std::sync::Barrier::new(4));
    let threads: Vec<_> = (0..4)
        .map(|_| {
            let start = Arc::clone(&start);
            std::thread::spawn(move || {
                let json = CString::new("{}").unwrap();
                start.wait();
                (0..4)
                    .map(|_| {
                        ok("concurrent ingest", |r| {
                            zerobus_multiplexed_stream_ingest_json_record(
                                mux as Mux,
                                json.as_ptr(),
                                r,
                            )
                        })
                    })
                    .collect::<Vec<_>>()
            })
        })
        .collect();
    let mut ids: Vec<_> = threads
        .into_iter()
        .flat_map(|t| t.join().unwrap())
        .collect();
    ids.sort_unstable();
    ids.dedup();
    assert_eq!(ids.len(), 16);
    assert!(ok("flush", |r| zerobus_multiplexed_stream_flush(f.mux, r)));
    close_ok(f.mux);
    f.free();
}

// ---------------------------------------------------------------------------
// Async create
// ---------------------------------------------------------------------------

/// One completion of an async create: the handle and the copied result.
#[derive(Debug)]
struct Completion {
    mux: usize,
    success: bool,
    retryable: bool,
    code: i32,
    message: String,
    payloads: Vec<Vec<u8>>,
}

/// `callback_user_data` of an async create: records every completion.
#[derive(Default)]
struct AsyncSink {
    completions: Mutex<Vec<Completion>>,
}

impl Leaked for AsyncSink {}

impl AsyncSink {
    fn count(&self) -> usize {
        self.completions.lock().unwrap().len()
    }

    /// Waits for the only completion; a long bound only catches a hang.
    fn one(&self, what: &str) -> Completion {
        wait_until_within(Duration::from_secs(120), what, || self.count() >= 1);
        let mut completions = self.completions.lock().unwrap();
        assert_eq!(completions.len(), 1, "{what}: the callback runs once");
        completions.pop().unwrap()
    }

    fn assert_never_called(&self, what: &str) {
        assert_eq!(self.count(), 0, "{what}: the callback must not run");
    }
}

struct BlockingHeaders {
    entered: std::sync::mpsc::SyncSender<()>,
    release: Mutex<std::sync::mpsc::Receiver<()>>,
    calls: AtomicUsize,
    frees: AtomicUsize,
}

extern "C" fn blocking_headers(user_data: *mut c_void, out: *mut CHeaders) {
    let provider = unsafe { &*(user_data as *const BlockingHeaders) };
    if provider.calls.fetch_add(1, Ordering::SeqCst) == 0 {
        // No panic may unwind out of an `extern "C"` callback, so a dropped
        // test channel is ignored here; the test's own waits report it.
        let _ = provider.entered.send(());
        let _ = provider.release.lock().unwrap().recv();
    }
    empty_headers(user_data, out);
}

extern "C" fn free_blocking_headers(user_data: *mut c_void) {
    let provider = unsafe { &*(user_data as *const BlockingHeaders) };
    provider.frees.fetch_add(1, Ordering::SeqCst);
}

extern "C" fn sink_create(mux: Mux, result: *const CResult, user_data: *mut c_void) {
    let result = unsafe { &*result };
    let message = if result.error_message.is_null() {
        String::new()
    } else {
        unsafe { CStr::from_ptr(result.error_message) }
            .to_string_lossy()
            .into_owned()
    };
    let sink = unsafe { &*(user_data as *const AsyncSink) };
    sink.completions.lock().unwrap().push(Completion {
        mux: mux as usize,
        success: result.success,
        retryable: result.is_retryable,
        code: result.error_code,
        message,
        payloads: Vec::new(),
    });
}

/// Frees the new handle inside the callback, which the docs allow.
extern "C" fn sink_create_and_free(mux: Mux, result: *const CResult, user_data: *mut c_void) {
    zerobus_multiplexed_stream_free(mux);
    sink_create(mux, result, user_data);
}

impl Create {
    /// The async create; the call's own outcome is in `result`.
    fn start(
        &self,
        ack: MuxAck,
        callback: CreateMultiplexedStreamAsyncCallback,
        sink: &'static AsyncSink,
        result: *mut CResult,
    ) -> bool {
        let (descriptor, len) = self.descriptor();
        let mut c_auth = Some(headers_auth(self.provider));
        (self.auth_edit)(&mut c_auth);
        zerobus_sdk_create_multiplexed_stream_async(
            self.sdk,
            self.table(),
            descriptor,
            len,
            auth_ptr(&c_auth),
            self.stream_count,
            self.options(),
            ack.on_ack,
            ack.on_error,
            ack.user_data,
            ack.free_user_data,
            callback,
            sink.user_data(),
            result,
        )
    }
}

/// An async create fails at once (false, no callback) on a bad argument it
/// checks, and through the callback (true, NULL mux) on a build or connect
/// error. Either way both `user_data` are freed once.
#[test]
fn async_create_failures_report_and_free_once() {
    type Row = (&'static str, fn(&mut Create), bool, i32, &'static str);
    let at_once: [Row; 8] = [
        (
            "sdk=NULL",
            |c| c.sdk = ptr::null_mut(),
            true,
            ZEROBUS_ERROR_INVALID_POINTER,
            NULL_SDK,
        ),
        (
            "table=NULL",
            |c| c.table = None,
            true,
            ZEROBUS_ERROR_INVALID_POINTER,
            NULL_ARG,
        ),
        (
            "options->ack_on_ack",
            |c| c.options.as_mut().unwrap().ack_on_ack = Some(log_ack),
            true,
            ZEROBUS_ERROR_INVALID_ARGUMENT,
            OPTIONS_ACK,
        ),
        (
            "auth=NULL",
            |c| c.auth_edit = |a| *a = None,
            true,
            ZEROBUS_ERROR_INVALID_POINTER,
            NULL_AUTH,
        ),
        (
            "auth kind=PAT with headers callback",
            |c| c.auth_edit = |a| a.as_mut().unwrap().kind = CStreamAuthKind(3),
            true,
            ZEROBUS_ERROR_INVALID_ARGUMENT,
            "must be NULL for CStreamAuthKind_PAT",
        ),
        (
            "descriptor malformed",
            |c| c.descriptor = Some(vec![0xff]),
            true,
            ZEROBUS_ERROR_INVALID_ARGUMENT,
            "invalid varint",
        ),
        (
            "options struct_size=0",
            |c| c.options.as_mut().unwrap().struct_size = 0,
            true,
            ZEROBUS_ERROR_INVALID_ARGUMENT,
            "CStreamConfigurationOptions.struct_size is 0",
        ),
        (
            "callback=NULL",
            |_| {},
            false,
            ZEROBUS_ERROR_INVALID_POINTER,
            "Callback must not be NULL",
        ),
    ];
    let sdk = unreachable_sdk();
    for (what, edit, with_callback, expected_code, expected) in at_once {
        let (create, provider, ack_log, ack) = owned_user_data(failing_create(sdk, edit));
        let sink = AsyncSink::leaked();
        let callback = with_callback.then_some(sink_create as _);
        let mut result = new_result();
        assert!(!create.start(ack, callback, sink, &mut result), "{what}");
        assert!(!result.success && !result.is_retryable, "{what}");
        assert_eq!(result.error_code, expected_code, "{what}");
        let message = take_message(&mut result);
        assert!(message.contains(expected), "{what}: {message}");
        sink.assert_never_called(what);
        assert_row_freed(&message, provider, ack_log, what);
    }

    // Auth errors take precedence over a NULL callback. A size-0 auth keeps
    // its user_data.
    let bad_auth = failing_create(sdk, |c| {
        c.auth_edit = |auth| auth.as_mut().unwrap().struct_size = 0;
    });
    let (create, provider, ack_log, ack) = owned_user_data(bad_auth);
    let sink = AsyncSink::leaked();
    let mut result = new_result();
    assert!(!create.start(ack, None, sink, &mut result));
    assert!(!result.success && !result.is_retryable);
    assert_eq!(result.error_code, ZEROBUS_ERROR_INVALID_ARGUMENT);
    let message = take_message(&mut result);
    assert!(message.contains("CStreamAuth struct_size"), "{message}");
    sink.assert_never_called("bad auth and callback=NULL");
    ack_log.assert_freed_once();
    assert_eq!(provider.frees(), 0, "size-0 auth keeps user_data");

    let via_callback: [Row; 2] = [
        (
            "connect failure",
            |_| {},
            true,
            zerobus_ffi::ZEROBUS_ERROR_CREATE_STREAM,
            CONNECT_FAILURE,
        ),
        (
            "stream_count=0",
            |c| c.stream_count = 0,
            false,
            ZEROBUS_ERROR_INVALID_ARGUMENT,
            "stream_count",
        ),
    ];
    for (what, edit, retryable, expected_code, expected) in via_callback {
        let (create, provider, ack_log, ack) = owned_user_data(failing_create(sdk, edit));
        let sink = AsyncSink::leaked();
        assert!(ok(what, |r| create.start(ack, Some(sink_create), sink, r)));
        let done = sink.one(what);
        assert!(done.mux == 0 && !done.success, "{what}: {done:?}");
        assert_eq!(done.retryable, retryable, "{what}: {done:?}");
        assert_eq!(done.code, expected_code, "{what}: {done:?}");
        assert!(done.message.contains(expected), "{what}: {done:?}");
        ack_log.assert_freed_once();
        provider.assert_freed_once(what);
    }

    // An invalid result size skips the call body; both owners are still freed.
    let (create, provider, ack_log, ack) = owned_user_data(failing_create(sdk, |_| {}));
    let sink = AsyncSink::leaked();
    let mut result = new_result();
    result.struct_size = 0;
    assert!(!create.start(ack, Some(sink_create), sink, &mut result));
    assert_eq!(result.error_code, 0, "an invalid result is not written");
    sink.assert_never_called("result struct_size=0");
    assert_eq!(provider.frees(), 1);
    assert_eq!(ack_log.frees(), 1);
    zerobus_sdk_free(sdk);
}

/// An async create brings a working handle, also when the SDK is freed while
/// the create is pending; a callback may free the handle it gets.
#[test]
fn async_create_opens_mux_after_sdk_free() {
    const TABLE: &str = "ffi.mux.async";
    let (runtime, server, url) = start_server();
    runtime.block_on(server.inject_responses(TABLE, vec![ack(0)]));

    let sdk = create_sdk(&url);
    let (entered_tx, entered_rx) = std::sync::mpsc::sync_channel(0);
    let (release_tx, release_rx) = std::sync::mpsc::sync_channel(0);
    let provider = Box::leak(Box::new(BlockingHeaders {
        entered: entered_tx,
        release: Mutex::new(release_rx),
        calls: AtomicUsize::new(0),
        frees: AtomicUsize::new(0),
    }));
    let mut auth: CStreamAuth = unsafe { std::mem::zeroed() };
    auth.struct_size = std::mem::size_of::<CStreamAuth>();
    auth.kind = CStreamAuthKind::HEADERS_PROVIDER;
    auth.headers_callback = Some(blocking_headers);
    auth.user_data = provider as *const BlockingHeaders as *mut c_void;
    auth.free_user_data = Some(free_blocking_headers);
    let table_name = CString::new(TABLE).unwrap();
    let options = json_options();
    let ack_log = AckLog::leaked();
    let ack = MuxAck::owned(ack_log, true);
    let sink = AsyncSink::leaked();
    assert!(ok("async create", |r| {
        zerobus_sdk_create_multiplexed_stream_async(
            sdk,
            table_name.as_ptr(),
            ptr::null(),
            0,
            &auth,
            2,
            &options,
            ack.on_ack,
            ack.on_error,
            ack.user_data,
            ack.free_user_data,
            Some(sink_create),
            sink.user_data(),
            r,
        )
    }));
    entered_rx
        .recv_timeout(Duration::from_secs(120))
        .expect("create reaches the blocking headers callback");
    sink.assert_never_called("create held in the headers callback");
    zerobus_sdk_free(sdk);
    release_tx
        .send(())
        .expect("create is still waiting for headers");

    let done = sink.one("async create after SDK free");
    assert!(done.success && done.mux != 0, "{done:?}");
    let mux = done.mux as Mux;
    let json = CString::new("{}").unwrap();
    let id = ok("ingest", |r| {
        zerobus_multiplexed_stream_ingest_json_record(mux, json.as_ptr(), r)
    });
    assert!(ok("flush", |r| zerobus_multiplexed_stream_flush(mux, r)));
    close_ok(mux);
    assert_eq!(*ack_log.acks.lock().unwrap(), vec![id]);
    zerobus_multiplexed_stream_free(mux);
    ack_log.assert_freed_once();
    wait_until("headers user_data is freed", || {
        provider.frees.load(Ordering::SeqCst) >= 1
    });
    assert_eq!(provider.frees.load(Ordering::SeqCst), 1);

    let sdk = create_sdk(&url);
    let (create, provider, ack_log, ack) = owned_user_data(Create::new(sdk, TABLE, 1));
    let sink = AsyncSink::leaked();
    assert!(ok("async create and free", |r| create.start(
        ack,
        Some(sink_create_and_free),
        sink,
        r
    )));
    let done = sink.one("async create and free");
    assert!(done.success && done.mux != 0, "{done:?}");
    ack_log.assert_freed_once();
    provider.assert_freed_once("async create and free");
    zerobus_sdk_free(sdk);
}

// Async call completions reuse the create sink; `mux` holds an ID or value.
extern "C" fn sink_offset(id: i64, result: *const CResult, data: *mut c_void) {
    sink_create(id as usize as Mux, result, data);
}

extern "C" fn sink_bool(value: bool, result: *const CResult, data: *mut c_void) {
    sink_create(value as usize as Mux, result, data);
}

extern "C" fn sink_records(
    records: zerobus_ffi::CRecordArray,
    result: *const CResult,
    data: *mut c_void,
) {
    let payloads = (0..records.len)
        .map(|i| {
            let record = unsafe { &*records.records.add(i) };
            unsafe { std::slice::from_raw_parts(record.data, record.data_len) }.to_vec()
        })
        .collect();
    let len = records.len;
    zerobus_free_record_array(records);
    let result = unsafe { &*result };
    let message = if result.error_message.is_null() {
        String::new()
    } else {
        unsafe { CStr::from_ptr(result.error_message) }
            .to_string_lossy()
            .into_owned()
    };
    let sink = unsafe { &*(data as *const AsyncSink) };
    sink.completions.lock().unwrap().push(Completion {
        mux: len,
        success: result.success,
        retryable: result.is_retryable,
        code: result.error_code,
        message,
        payloads,
    });
}

#[test]
fn async_mux_ingests_wait_and_flush_cross_abi() {
    use zerobus_ffi::*;
    let (runtime, server, url) = start_server();
    runtime.block_on(server.inject_responses("ffi.mux.async.proto", vec![ack(0), ack(1), ack(2)]));
    let sdk = create_sdk(&url);
    let descriptor = utils::create_test_descriptor_proto()
        .unwrap()
        .encode_to_vec();
    let mux = create_mux_with(
        sdk,
        "ffi.mux.async.proto",
        Some(&descriptor),
        1,
        ptr::null(),
        MuxAck::none(),
    );
    let bytes = [b"a".as_slice(), b"b".as_slice()];
    let ptrs = [bytes[0].as_ptr(), bytes[1].as_ptr()];
    let lens = [bytes[0].len(), bytes[1].len()];
    let a = AsyncSink::leaked();
    let b = AsyncSink::leaked();
    assert!(ok("proto", |r| {
        zerobus_multiplexed_stream_ingest_proto_record_async(
            mux,
            ptrs[0],
            lens[0],
            Some(sink_offset),
            a.user_data(),
            r,
        )
    }));
    assert!(ok("proto batch", |r| {
        zerobus_multiplexed_stream_ingest_proto_records_async(
            mux,
            ptrs.as_ptr(),
            lens.as_ptr(),
            2,
            Some(sink_offset),
            b.user_data(),
            r,
        )
    }));
    let empty = AsyncSink::leaked();
    assert!(ok("empty batch", |r| {
        zerobus_multiplexed_stream_ingest_proto_records_async(
            mux,
            ptr::null(),
            ptr::null(),
            0,
            Some(sink_offset),
            empty.user_data(),
            r,
        )
    }));
    let done = empty.one("empty batch");
    assert!(done.success && done.mux as i64 == -2, "{done:?}");
    let flush = AsyncSink::leaked();
    assert!(ok("flush", |r| zerobus_multiplexed_stream_flush_async(
        mux,
        Some(sink_bool),
        flush.user_data(),
        r
    )));
    let done = flush.one("flush");
    assert!(done.success && done.mux == 1, "{done:?}");
    assert_eq!(runtime.block_on(server.get_write_count()), 3);
    let ids = [a.one("proto ingest"), b.one("proto batch")];
    assert_ne!(ids[0].mux, ids[1].mux);
    for id in ids {
        assert!(id.success, "{id:?}");
        let wait = AsyncSink::leaked();
        assert!(ok("wait", |r| {
            zerobus_multiplexed_stream_wait_for_message_id_async(
                mux,
                id.mux as i64,
                Some(sink_bool),
                wait.user_data(),
                r,
            )
        }));
        let done = wait.one("wait");
        assert!(done.success && done.mux == 1, "{done:?}");
    }
    free_both(sdk, mux);

    let f = Fixture::new(
        "ffi.mux.async.json",
        vec![ack(0), ack(1), ack(2)],
        1,
        &json_options(),
        MuxAck::none(),
    );
    let json = CString::new("{}").unwrap();
    let jsons = [json.as_ptr(), json.as_ptr()];
    let single = AsyncSink::leaked();
    let batch = AsyncSink::leaked();
    assert!(ok("json", |r| {
        zerobus_multiplexed_stream_ingest_json_record_async(
            f.mux,
            json.as_ptr(),
            Some(sink_offset),
            single.user_data(),
            r,
        )
    }));
    assert!(ok("json batch", |r| {
        zerobus_multiplexed_stream_ingest_json_records_async(
            f.mux,
            jsons.as_ptr(),
            2,
            Some(sink_offset),
            batch.user_data(),
            r,
        )
    }));
    let close = AsyncSink::leaked();
    assert!(ok("close", |r| zerobus_multiplexed_stream_close_async(
        f.mux,
        Some(sink_bool),
        close.user_data(),
        r
    )));
    let done = close.one("close");
    assert!(done.success && done.mux == 1, "{done:?}");
    assert_eq!(f.runtime.block_on(f.server.get_write_count()), 3);
    assert!(single.one("json").success);
    assert!(batch.one("json batch").success);
    f.free();
}

struct AsyncIngestFromAck {
    mux: AtomicUsize,
    completion_sink: usize,
    started: AtomicBool,
    events: std::sync::mpsc::Sender<(bool, bool, i32)>,
}

extern "C" fn async_ingest_from_first_ack(_: i64, data: *mut c_void) {
    let state = unsafe { &*data.cast::<AsyncIngestFromAck>() };
    if state.started.swap(true, Ordering::SeqCst) {
        return;
    }
    let mut result = new_result();
    let accepted = zerobus_ffi::zerobus_multiplexed_stream_ingest_json_record_async(
        state.mux.load(Ordering::SeqCst) as Mux,
        c"from ack callback".as_ptr(),
        Some(sink_offset),
        state.completion_sink as *mut c_void,
        &mut result,
    );
    let outcome = (accepted, result.success, result.error_code);
    take_message(&mut result);
    let _ = state.events.send(outcome);
}

#[test]
fn async_json_ingest_from_ack_callback_is_accepted_and_completed() {
    let (sender, receiver) = std::sync::mpsc::channel();
    let completion = AsyncSink::leaked();
    let state = Box::leak(Box::new(AsyncIngestFromAck {
        mux: AtomicUsize::new(0),
        completion_sink: completion.user_data() as usize,
        started: AtomicBool::new(false),
        events: sender,
    }));
    let f = Fixture::new(
        "ffi.mux.async.from.ack",
        vec![ack(0), ack(1)],
        1,
        &json_options(),
        MuxAck {
            on_ack: Some(async_ingest_from_first_ack),
            on_error: None,
            user_data: state as *const AsyncIngestFromAck as *mut c_void,
            free_user_data: None,
        },
    );
    state.mux.store(f.mux as usize, Ordering::SeqCst);

    ok("first ingest", |result| {
        zerobus_multiplexed_stream_ingest_json_record(f.mux, c"first".as_ptr(), result)
    });
    let (accepted, success, code) = receiver.recv_timeout(Duration::from_secs(120)).unwrap();
    assert!(accepted, "async ingest was rejected with code {code}");
    assert!(success, "async ingest scheduling failed with code {code}");
    assert_eq!(code, 0);
    let done = completion.one("async ingest from ack");
    assert!(done.success, "{done:?}");
    assert!(ok("flush", |result| {
        zerobus_multiplexed_stream_flush(f.mux, result)
    }));
    assert_eq!(f.runtime.block_on(f.server.get_write_count()), 2);
    close_ok(f.mux);
    f.free();
}

#[test]
fn async_mux_ingest_failures_call_back_once_without_writes() {
    use zerobus_ffi::*;

    // The close holds the mux in its own flush while this record's ack stays
    // gated.
    let gate = Arc::new(MockResponseGate::new());
    let closing = Fixture::new(
        "ffi.mux.async.closing_ingest",
        vec![
            lane_open(),
            MockResponse::GatedRecordAck {
                ack_up_to_offset: 0,
                gate: Arc::clone(&gate),
            },
        ],
        1,
        &json_options(),
        MuxAck::none(),
    );
    let json = CString::new("{}").unwrap();
    ok("gated record", |r| {
        zerobus_multiplexed_stream_ingest_json_record(closing.mux, json.as_ptr(), r)
    });
    closing.runtime.block_on(async {
        tokio::time::timeout(Duration::from_secs(120), gate.wait_until_entered())
            .await
            .expect("ack reached the mock gate");
    });
    let close = AsyncSink::leaked();
    assert!(ok("close", |r| zerobus_multiplexed_stream_close_async(
        closing.mux,
        Some(sink_bool),
        close.user_data(),
        r
    )));
    wait_until("close holds the mux", || {
        zerobus_multiplexed_stream_is_closed(closing.mux)
    });

    let while_closing = AsyncSink::leaked();
    assert!(ok("ingest accepted during close", |r| {
        zerobus_multiplexed_stream_ingest_json_record_async(
            closing.mux,
            json.as_ptr(),
            Some(sink_offset),
            while_closing.user_data(),
            r,
        )
    }));
    let done = while_closing.one("ingest during close");
    assert!(!done.success && !done.retryable, "{done:?}");
    assert_eq!(done.mux as i64, -1);
    assert_eq!(done.code, ZEROBUS_ERROR_INVALID_STATE);
    assert_eq!(
        done.message,
        "Stream is in invalid state: MultiplexedStream is closing"
    );
    assert_eq!(
        closing.runtime.block_on(closing.server.get_write_count()),
        1
    );

    // A wait and a flush queue behind the close in progress: their tasks call
    // `read_owned()`, so they wait for the close's write lock and then report
    // on the closed mux. Run beside the close, the flush would succeed once the
    // gated ack arrives. Only ingest fails fast while the close holds the lock.
    let wait = AsyncSink::leaked();
    assert!(ok("wait accepted during close", |r| {
        zerobus_multiplexed_stream_wait_for_message_id_async(
            closing.mux,
            1,
            Some(sink_bool),
            wait.user_data(),
            r,
        )
    }));
    let flush = AsyncSink::leaked();
    assert!(ok("flush accepted during close", |r| {
        zerobus_multiplexed_stream_flush_async(closing.mux, Some(sink_bool), flush.user_data(), r)
    }));
    gate.release();
    let closed = close.one("close completion");
    assert!(closed.success && closed.mux == 1, "{closed:?}");
    assert_eq!(while_closing.count(), 0, "one ingest callback");
    let waited = wait.one("wait on the closed mux");
    assert!(!waited.success && waited.retryable, "{waited:?}");
    assert_eq!(waited.code, ZEROBUS_ERROR_STREAM_CLOSED);
    assert_eq!(
        waited.message,
        "Stream is closed: code: 'Internal error', message: \"Stream closed during waiting for acknowledgement\""
    );
    let flushed = flush.one("flush on the closed mux");
    assert!(!flushed.success && !flushed.retryable, "{flushed:?}");
    assert_eq!(flushed.code, ZEROBUS_ERROR_INVALID_STATE);
    assert_eq!(
        flushed.message,
        "Stream is in invalid state: MultiplexedStream is closed"
    );
    assert_eq!(
        closing.runtime.block_on(closing.server.get_write_count()),
        1
    );
    closing.free();

    let json_mux = Fixture::new(
        "ffi.mux.async.proto_on_json",
        vec![],
        1,
        &json_options(),
        MuxAck::none(),
    );
    let bytes = b"proto";
    let mismatch = AsyncSink::leaked();
    assert!(ok("proto ingest accepted on JSON mux", |r| {
        zerobus_multiplexed_stream_ingest_proto_record_async(
            json_mux.mux,
            bytes.as_ptr(),
            bytes.len(),
            Some(sink_offset),
            mismatch.user_data(),
            r,
        )
    }));
    let done = mismatch.one("proto ingest on JSON mux");
    assert!(!done.success && !done.retryable, "{done:?}");
    assert_eq!(done.mux as i64, -1);
    assert_eq!(done.code, ZEROBUS_ERROR_INVALID_ARGUMENT);
    assert_eq!(
        done.message,
        "Invalid argument: Record type does not match stream configuration."
    );
    assert_eq!(
        json_mux.runtime.block_on(json_mux.server.get_write_count()),
        0
    );
    close_ok(json_mux.mux);
    assert_eq!(mismatch.count(), 0, "one ingest callback");
    assert_eq!(
        json_mux.runtime.block_on(json_mux.server.get_write_count()),
        0
    );
    json_mux.free();
}

#[test]
fn async_mux_argument_errors_return_without_callback() {
    use zerobus_ffi::*;
    let f = Fixture::new(
        "ffi.mux.async.args",
        vec![],
        1,
        &json_options(),
        MuxAck::none(),
    );
    let sink = AsyncSink::leaked();
    let text = CString::new("{}").unwrap();
    let bytes = [1u8];
    let ptrs = [bytes.as_ptr()];
    let lens = [1usize];
    // Every operation is checked with a NULL callback and a NULL handle.
    for name in 0..8 {
        for null_callback in [true, false] {
            let mux = if null_callback {
                f.mux
            } else {
                ptr::null_mut()
            };
            let oc = (!null_callback).then_some(sink_offset as _);
            let bc = (!null_callback).then_some(sink_bool as _);
            let rc = (!null_callback).then_some(sink_records as _);
            let mut result = new_result();
            let data = sink.user_data();
            let accepted = match name {
                0 => zerobus_multiplexed_stream_ingest_proto_record_async(
                    mux,
                    bytes.as_ptr(),
                    1,
                    oc,
                    data,
                    &mut result,
                ),
                1 => zerobus_multiplexed_stream_ingest_json_record_async(
                    mux,
                    text.as_ptr(),
                    oc,
                    data,
                    &mut result,
                ),
                2 => zerobus_multiplexed_stream_ingest_proto_records_async(
                    mux,
                    ptrs.as_ptr(),
                    lens.as_ptr(),
                    1,
                    oc,
                    data,
                    &mut result,
                ),
                3 => zerobus_multiplexed_stream_ingest_json_records_async(
                    mux,
                    &text.as_ptr(),
                    1,
                    oc,
                    data,
                    &mut result,
                ),
                4 => zerobus_multiplexed_stream_wait_for_message_id_async(
                    mux,
                    0,
                    bc,
                    data,
                    &mut result,
                ),
                5 => zerobus_multiplexed_stream_flush_async(mux, bc, data, &mut result),
                6 => zerobus_multiplexed_stream_close_async(mux, bc, data, &mut result),
                _ => {
                    zerobus_multiplexed_stream_get_unacked_records_async(mux, rc, data, &mut result)
                }
            };
            assert!(
                !accepted && !result.success && !result.is_retryable,
                "row {name}"
            );
            assert_eq!(
                result.error_code, ZEROBUS_ERROR_INVALID_POINTER,
                "row {name}"
            );
            take_message(&mut result);
        }
    }
    for which in 0..4 {
        let mut result = new_result();
        let accepted = match which {
            0 => zerobus_multiplexed_stream_ingest_proto_record_async(
                f.mux,
                ptr::null(),
                1,
                Some(sink_offset),
                sink.user_data(),
                &mut result,
            ),
            1 => zerobus_multiplexed_stream_ingest_json_record_async(
                f.mux,
                ptr::null(),
                Some(sink_offset),
                sink.user_data(),
                &mut result,
            ),
            2 => zerobus_multiplexed_stream_ingest_proto_records_async(
                f.mux,
                ptr::null(),
                ptr::null(),
                1,
                Some(sink_offset),
                sink.user_data(),
                &mut result,
            ),
            _ => zerobus_multiplexed_stream_ingest_json_records_async(
                f.mux,
                ptr::null(),
                1,
                Some(sink_offset),
                sink.user_data(),
                &mut result,
            ),
        };
        assert!(!accepted && !result.success);
        assert_eq!(result.error_code, ZEROBUS_ERROR_INVALID_POINTER);
        take_message(&mut result);
    }
    sink.assert_never_called("invalid async calls");
    close_ok(f.mux);
    f.free();
}

#[test]
fn async_flush_and_close_cover_capacity_blocked_ingest() {
    use zerobus_ffi::*;
    // The blocking flush case is `blocking_flush_covers_capacity_blocked_async_ingest`
    // in the FFI unit tests, which can observe that the flush started.
    for operation in [0, 1, 2] {
        let first_gate = Arc::new(MockResponseGate::new());
        let second_gate = Arc::new(MockResponseGate::new());
        let responses = vec![
            lane_open(),
            MockResponse::GatedRecordAck {
                ack_up_to_offset: 0,
                gate: Arc::clone(&first_gate),
            },
            MockResponse::GatedRecordAck {
                ack_up_to_offset: 1,
                gate: Arc::clone(&second_gate),
            },
        ];
        let mut options = json_options();
        options.max_inflight_requests = 1;
        let f = Fixture::new(
            "ffi.mux.async.capacity",
            responses,
            1,
            &options,
            MuxAck::none(),
        );
        let json = CString::new("{}").unwrap();
        ok("first", |r| {
            zerobus_multiplexed_stream_ingest_json_record(f.mux, json.as_ptr(), r)
        });
        f.runtime.block_on(async {
            tokio::time::timeout(Duration::from_secs(120), first_gate.wait_until_entered())
                .await
                .expect("first ack gate")
        });
        let ingest = AsyncSink::leaked();
        assert!(ok("second", |r| {
            zerobus_multiplexed_stream_ingest_json_record_async(
                f.mux,
                json.as_ptr(),
                Some(sink_offset),
                ingest.user_data(),
                r,
            )
        }));
        let done = AsyncSink::leaked();
        if operation == 0 {
            assert!(ok("flush async", |r| {
                zerobus_multiplexed_stream_flush_async(f.mux, Some(sink_bool), done.user_data(), r)
            }));
        } else if operation == 1 {
            assert!(ok("close async", |r| {
                zerobus_multiplexed_stream_close_async(f.mux, Some(sink_bool), done.user_data(), r)
            }));
        } else {
            let mux = f.mux as usize;
            std::thread::spawn(move || {
                let mut result = new_result();
                let value = zerobus_multiplexed_stream_close(mux as Mux, &mut result);
                sink_bool(value, &result, done.user_data());
                take_message(&mut result);
            });
        }
        if operation != 0 {
            // The close waits for the write lock behind the blocked ingest.
            wait_until("close waits for the mux", || {
                zerobus_multiplexed_stream_is_closed(f.mux)
            });
        }
        first_gate.release();
        f.runtime.block_on(async {
            tokio::time::timeout(Duration::from_secs(120), second_gate.wait_until_entered())
                .await
                .expect("second ack gate")
        });
        done.assert_never_called("operation before second ack");
        second_gate.release();
        let result = done.one("flush or close");
        assert!(result.success && result.mux == 1, "{result:?}");
        assert!(ingest.one("second ingest").success);
        if operation == 0 {
            close_ok(f.mux);
        }
        f.free();
    }
}

#[test]
fn async_flush_reports_terminal_error_and_unacked_records() {
    use zerobus_ffi::*;
    let f = Fixture::new(
        "ffi.mux.async.terminal",
        failing_lane(),
        1,
        &json_options_terminal(),
        MuxAck::none(),
    );
    let mut json = b"{}\0".to_vec();
    let ingest = AsyncSink::leaked();
    assert!(ok("ingest", |r| {
        zerobus_multiplexed_stream_ingest_json_record_async(
            f.mux,
            json.as_ptr().cast(),
            Some(sink_offset),
            ingest.user_data(),
            r,
        )
    }));
    // Input may be reused immediately after the call returns.
    json[1] = b'0';
    let flush = AsyncSink::leaked();
    assert!(ok("flush", |r| zerobus_multiplexed_stream_flush_async(
        f.mux,
        Some(sink_bool),
        flush.user_data(),
        r
    )));
    assert!(ingest.one("ingest").success);
    let done = flush.one("terminal flush");
    assert!(!done.success && !done.retryable, "{done:?}");
    assert_eq!(done.code, ZEROBUS_ERROR_STREAM_CLOSED);
    assert!(done.message.contains("denied"), "{done:?}");
    let records = AsyncSink::leaked();
    assert!(ok("unacked", |r| {
        zerobus_multiplexed_stream_get_unacked_records_async(
            f.mux,
            Some(sink_records),
            records.user_data(),
            r,
        )
    }));
    let done = records.one("unacked");
    assert!(done.success && done.mux == 1, "{done:?}");
    assert_eq!(done.payloads, vec![b"{}".to_vec()]);
    f.free();
}

#[tokio::test(start_paused = true)]
async fn ordered_mux_flush_waits_for_every_lane_ack() {
    let (server, endpoint) = start_mock_server().await.unwrap();
    run_with_paused_time_watchdog_timeout(
        async {
            const TABLES: [&str; 2] = ["ffi.mux.flush.lane_zero", "ffi.mux.flush.lane_one"];
            let lane_zero_gate = Arc::new(MockResponseGate::new());
            let lane_one_gate = Arc::new(MockResponseGate::new());
            for (table, gate) in TABLES.into_iter().zip([&lane_zero_gate, &lane_one_gate]) {
                server
                    .inject_responses(
                        table,
                        vec![
                            lane_open(),
                            MockResponse::GatedRecordAck {
                                ack_up_to_offset: 0,
                                gate: Arc::clone(gate),
                            },
                        ],
                    )
                    .await;
            }
            let sdk = ZerobusSdk::builder()
                .endpoint(&endpoint)
                .unity_catalog_url("https://mock-uc.com")
                .tls_config(Arc::new(NoTlsConfig))
                .build()
                .unwrap();
            let mut streams = Vec::new();
            for table in TABLES {
                streams.push(
                    sdk.stream_builder()
                        .table(table)
                        .headers_provider(Arc::new(TestHeadersProvider::default()))
                        .json()
                        .max_inflight_requests(1)
                        .flush_timeout_ms(60_000)
                        .recovery(true)
                        .build()
                        .await
                        .unwrap(),
                );
            }
            let mut mux = databricks_zerobus_ingest_sdk::MultiplexedStream::new(streams);

            let (lane_zero, ticket) = mux_ingest_ticket(&mux);
            assert_eq!(lane_zero, 0);
            let admission = ticket.wait().await;
            let lane_zero_id =
                ingest_mux_record_on_lane(&mux, lane_zero, EncodedRecord::Json("{}".to_string()))
                    .await
                    .unwrap();
            drop(admission);
            lane_zero_gate.wait_until_entered().await;

            let (lane_one, ticket) = mux_ingest_ticket(&mux);
            assert_eq!(lane_one, 1);
            let admission = ticket.wait().await;
            let lane_one_second_id =
                ingest_mux_record_on_lane(&mux, lane_one, EncodedRecord::Json("{}".to_string()))
                    .await
                    .unwrap();
            drop(admission);
            lane_one_gate.wait_until_entered().await;

            let tickets = mux_flush_tickets(&mux);
            let started_at = tokio::time::Instant::now();
            let mut flush = Box::pin(flush_mux_ordered(&mux, started_at, tickets));
            assert!(futures::poll!(&mut flush).is_pending());
            lane_zero_gate.release();
            mux.wait_for_message_id(lane_zero_id).await.unwrap();
            assert!(futures::poll!(&mut flush).is_pending());

            lane_one_gate.release();
            mux.wait_for_message_id(lane_one_second_id).await.unwrap();
            flush.await.unwrap();
            mux.close().await.unwrap();
        },
        Duration::from_secs(120),
    )
    .await;
}
