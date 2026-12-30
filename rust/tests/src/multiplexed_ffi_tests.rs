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
use std::time::{Duration, Instant};

use mock_oauth::{start_mock_oauth_server, MockTokenResponse};
use prost::Message;
use tokio::runtime::Runtime;
use tonic::Status;
use zerobus_ffi::{
    zerobus_alloc_cstring, zerobus_free_error_message, zerobus_multiplexed_stream_close,
    zerobus_multiplexed_stream_free, zerobus_multiplexed_stream_is_closed,
    zerobus_sdk_builder_build, zerobus_sdk_builder_disable_tls, zerobus_sdk_builder_endpoint,
    zerobus_sdk_builder_new, zerobus_sdk_builder_unity_catalog_url,
    zerobus_sdk_create_multiplexed_stream, zerobus_sdk_free, CHeaders, CIdpToken, CResult,
    CStreamAuth, CStreamAuthKind, CStreamConfigurationOptions, CZerobusMultiplexedStream,
    CZerobusSdk,
};
use zerobus_test_support::grpc::{start_mock_server, MockResponse, MockZerobusServer};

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

/// Mux ack `user_data`: counts frees and flags callbacks after the free.
#[derive(Default)]
struct AckLog {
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

extern "C" fn log_ack(_message_id: i64, user_data: *mut c_void) {
    let log = unsafe { &*(user_data as *const AckLog) };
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
            "auth kind=PAT",
            |c| c.auth_edit = |a| a.as_mut().unwrap().kind = CStreamAuthKind(3),
            false,
            zerobus_ffi::ZEROBUS_ERROR_INVALID_ARGUMENT,
            "CStreamAuthKind_PAT is not supported",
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
