//! Multiplexed stream FFI surface (Beta).
//!
//! A multiplexed stream distributes ingestion round-robin across
//! `stream_count` gRPC sub-streams to raise aggregate throughput.
//!
//! Thread-safety and callback rules are on `CZerobusMultiplexedStream`.

use crate::common::*;
use crate::stream::{
    apply_c_stream_options, begin_stream_auth, clone_sdk_arc, StreamAuthOwner, StreamCreateAuth,
};
use databricks_zerobus_ingest_sdk::{
    AckCallback, MessageId, MultiplexedStream, ZerobusError, ZerobusResult, ZerobusSdk,
};
use prost::Message;
use std::os::raw::c_char;
use std::ptr;
use std::sync::Arc;
use tokio::sync::RwLock;

/// Opaque handle for a multiplexed stream (Beta). Created by
/// `zerobus_sdk_create_multiplexed_stream` and released by
/// `zerobus_multiplexed_stream_free`.
///
/// Calls on one handle are safe from any thread, except `_free`.
/// Call `_free` after close and every other call on the handle return. Do not
/// start a call while `_free` is running. A free racing close is not supported.
/// Ack callbacks still pending when their gates close are skipped. Free waits
/// for callbacks already running.
///
/// Ack and auth (headers or IdP token) callbacks run on internal SDK threads.
/// They must not block on a thread that is inside a call which waits for
/// callbacks to drain. Ack callbacks from different sub-streams can run
/// concurrently; each lane keeps its own callback order.
#[repr(C)]
pub struct CZerobusMultiplexedStream {
    _private: [u8; 0],
}

/// Lanes a mux can have: the 6 lane bits of a `MessageId`. Must match the core
/// sub-stream limit; an ack on a higher lane would find no callback gate.
const MUX_MAX_LANES: usize = 64;

/// Concrete type behind `*mut CZerobusMultiplexedStream`, owned by a `Box`.
struct MuxHandle {
    stream: Arc<RwLock<MultiplexedStream>>,
    ack_gates: Box<[Arc<AckGate>]>,
}

fn validate_mux_ptr<'a>(
    mux: *mut CZerobusMultiplexedStream,
) -> Result<&'a MuxHandle, &'static str> {
    if mux.is_null() {
        return Err("Multiplexed stream pointer is null");
    }
    Ok(unsafe { &*(mux as *const MuxHandle) })
}

/// Writes the outcome with the sized CResult writer and returns the value, or
/// `failure` on error.
fn complete<T>(result: *mut CResult, res: ZerobusResult<T>, failure: T) -> T {
    match res {
        Ok(value) => {
            write_success_result(result);
            value
        }
        Err(err) => {
            write_result(result, CResult::error(err));
            failure
        }
    }
}

unsafe fn decode_descriptor(
    bytes: *const u8,
    len: usize,
) -> Result<Option<prost_types::DescriptorProto>, CResult> {
    if bytes.is_null() || len == 0 {
        return Ok(None);
    }
    prost_types::DescriptorProto::decode(std::slice::from_raw_parts(bytes, len))
        .map(Some)
        .map_err(|error| CResult::error(ZerobusError::InvalidArgument(error.to_string())))
}

/// C callback receiving an acknowledged message ID.
type MuxAckOnAck = extern "C" fn(message_id: i64, user_data: *mut std::ffi::c_void);
/// C callback receiving a failed message ID and the error text.
type MuxAckOnError =
    extern "C" fn(message_id: i64, error_message: *const c_char, user_data: *mut std::ffi::c_void);
/// C callback releasing the ack callbacks' `user_data`.
type MuxAckFree = extern "C" fn(user_data: *mut std::ffi::c_void);

/// Bridges the C ack callbacks to the mux's `AckCallback<MessageId>`; the C
/// callback's `i64` argument receives `MessageId::raw()`.
struct MultiplexedCallbackAckCallback {
    lanes: Box<[CallbackAckCallback]>,
    on_ack: Option<MuxAckOnAck>,
    on_error: Option<MuxAckOnError>,
    user_data: *mut std::ffi::c_void,
    free_user_data: Option<MuxAckFree>,
}

impl MultiplexedCallbackAckCallback {
    fn new(
        on_ack: Option<MuxAckOnAck>,
        on_error: Option<MuxAckOnError>,
        user_data: *mut std::ffi::c_void,
        free_user_data: Option<MuxAckFree>,
    ) -> Self {
        Self {
            lanes: Box::default(),
            on_ack,
            on_error,
            user_data,
            free_user_data,
        }
    }

    fn init_lanes(&mut self, stream_count: usize) {
        // The builder rejects counts above `MUX_MAX_LANES`; do not allocate for
        // an unbounded caller-provided count before that validation.
        self.lanes = (0..stream_count.min(MUX_MAX_LANES))
            .map(|_| CallbackAckCallback::new(self.on_ack, self.on_error, self.user_data))
            .collect();
    }
}

impl Drop for MultiplexedCallbackAckCallback {
    fn drop(&mut self) {
        if let Some(free) = self.free_user_data {
            if std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| free(self.user_data)))
                .is_err()
            {
                tracing::error!("mux ack free callback panicked; contained at FFI boundary");
            }
        }
    }
}

// Safety: `user_data` is only handed back to the caller's callbacks, whose
// thread safety is the caller's contract (documented on the create functions).
unsafe impl Send for MultiplexedCallbackAckCallback {}
unsafe impl Sync for MultiplexedCallbackAckCallback {}

impl AckCallback<MessageId> for MultiplexedCallbackAckCallback {
    fn on_ack(&self, message_id: MessageId) {
        if let Some(lane) = self.lanes.get(message_id.stream_index()) {
            lane.on_ack(message_id.raw());
        } else {
            tracing::error!(
                lane = message_id.stream_index(),
                "mux ack lane out of range"
            );
        }
    }

    fn on_error(&self, message_id: MessageId, error_message: &str) {
        if let Some(lane) = self.lanes.get(message_id.stream_index()) {
            lane.on_error(message_id.raw(), error_message);
        } else {
            tracing::error!(
                lane = message_id.stream_index(),
                "mux ack lane out of range"
            );
        }
    }
}

/// Rejects ordinary-stream offset callbacks. A mux uses the message-ID
/// callbacks passed to its create function instead.
fn reject_options_ack_value(options: Option<&CStreamConfigurationOptions>) -> ZerobusResult<()> {
    if options.is_some_and(|c| c.ack_on_ack.is_some() || c.ack_on_error.is_some()) {
        return Err(ZerobusError::InvalidArgument(
            "options->ack_on_ack and options->ack_on_error are not supported for multiplexed \
             streams; pass the create function's ack_on_ack and ack_on_error instead"
                .to_string(),
        ));
    }
    Ok(())
}

fn reject_mux_auth(auth: &CStreamAuth) -> Option<&'static str> {
    // PAT's public constant is feature-gated, but its wire value is rejected
    // by the multiplexed create in both builds.
    #[cfg(feature = "pat-auth")]
    const PAT: CStreamAuthKind = CStreamAuthKind::PAT;
    #[cfg(not(feature = "pat-auth"))]
    const PAT: CStreamAuthKind = CStreamAuthKind(3);

    match auth.kind {
        PAT => Some("CStreamAuthKind_PAT is not supported for multiplexed streams"),
        _ => None,
    }
}

async fn build_mux_from_parts(
    sdk_ref: &ZerobusSdk,
    table_name: String,
    descriptor_proto: Option<prost_types::DescriptorProto>,
    auth: StreamCreateAuth,
    stream_count: usize,
    options: Option<CStreamConfigurationOptions>,
    mut ack_callback: MultiplexedCallbackAckCallback,
) -> ZerobusResult<*mut CZerobusMultiplexedStream> {
    reject_options_ack_value(options.as_ref())?;
    let record_type = match options.as_ref() {
        Some(options) => c_record_type(options.record_type)?,
        None => CRecordType::Proto,
    };
    let base = auth.apply_to_builder(sdk_ref.stream_builder().table(table_name));
    let mut builder = match record_type {
        CRecordType::Proto => {
            let descriptor = descriptor_proto.ok_or_else(|| {
                ZerobusError::InvalidArgument(
                    "Proto descriptor is required for Proto record type".to_string(),
                )
            })?;
            base.compiled_proto(descriptor)
        }
        CRecordType::Json => base.json(),
    };
    if let Some(options) = options.as_ref() {
        // `reject_options_ack_value` above keeps the offset callback off a mux.
        builder = apply_c_stream_options(builder, options)?;
    }

    let (ack_gates, builder) = if ack_callback.on_ack.is_some() || ack_callback.on_error.is_some() {
        ack_callback.init_lanes(stream_count);
        let gates = ack_callback
            .lanes
            .iter()
            .map(|lane| Arc::clone(lane.gate()))
            .collect();
        (
            gates,
            builder.multiplexed_ack_callback(Arc::new(ack_callback)),
        )
    } else {
        // Nothing will call it: free its `user_data` now.
        drop(ack_callback);
        (Box::default(), builder)
    };
    let mux = builder.multiplexed(stream_count).build().await?;
    let handle = MuxHandle {
        stream: Arc::new(RwLock::new(mux)),
        ack_gates,
    };
    Ok(Box::into_raw(Box::new(handle)) as *mut CZerobusMultiplexedStream)
}

/// Create a multiplexed stream (Beta).
///
/// Opens `stream_count` sub-streams (1 to 64) to the same table and routes
/// records round-robin across them. Use it when one stream is the throughput
/// bottleneck and global ordering is not required: order is preserved only
/// within each sub-stream. Construction is all-or-nothing; if any sub-stream
/// fails to open, the opened ones are closed and NULL is returned. Sub-stream
/// opens are staggered by a random delay of up to 1 second each, so creation
/// takes up to that much longer than a single stream.
///
/// `descriptor_proto_bytes` is a protobuf-encoded DescriptorProto, required
/// for protobuf streams. `options` may be NULL for defaults, which select
/// protobuf records; for JSON, pass options with
/// `record_type = ZEROBUS_RECORD_TYPE_JSON` and a NULL
/// descriptor. `max_inflight_requests` in `options` is a budget for the whole
/// mux: each sub-stream gets `max_inflight_requests / stream_count` (any
/// remainder is unused), so it must be at least `stream_count`. The options
/// use the sized `CStreamConfigurationOptions` reader and apply create retries
/// and the payload limit. A set `offset_id_seed` is rejected because it only
/// applies to persistent streams.
///
/// `auth` selects the authentication and must not be NULL; it is copied
/// before this returns. The multiplexed create accepts
/// `CStreamAuthKind_HEADERS_PROVIDER`, `CStreamAuthKind_OAUTH`, and
/// `CStreamAuthKind_FEDERATED`, with the same fields and ownership as
/// `zerobus_sdk_create_stream_with_auth`. See `CStreamAuth` for field and
/// callback rules. It rejects `CStreamAuthKind_PAT` with
/// `ZEROBUS_ERROR_INVALID_ARGUMENT`. A NULL `auth` or required field is
/// `ZEROBUS_ERROR_INVALID_POINTER`; a bad size, unknown fields, unknown kind,
/// or unsupported kind is `ZEROBUS_ERROR_INVALID_ARGUMENT`.
///
/// With `CStreamAuthKind_HEADERS_PROVIDER`, one provider is shared by every
/// sub-stream. Its out-parameter callback runs on a blocking SDK thread, and
/// calls are serialized, so it need not be reentrant. With
/// `CStreamAuthKind_FEDERATED`, every sub-stream shares one IdP token
/// callback and its lock, so its calls are serialized across sub-streams too.
/// For both kinds, callback time counts against every sub-stream's
/// `recovery_timeout_ms` open deadline, and a hung call stops token refresh
/// for the whole mux. With many sub-streams, a slow callback can make late
/// ones time out and fail the whole create, so keep it fast. Auth callbacks
/// must not call `zerobus_multiplexed_stream_*` functions.
///
/// The FFI owns `auth->user_data` when `auth` is non-NULL, its size is in
/// range, and `auth->free_user_data` is set. It calls the hook once, including
/// when another field check rejects the struct or the multiplexed create
/// rejects the auth kind. The hook runs at once if no callback owns the data,
/// or after the last owner drops and its callbacks return. With a NULL
/// `auth`, or a size below the minimum or above 4096, the FFI does not take
/// `auth->user_data`. A NULL free hook gives the caller no signal that the last
/// auth callback has returned, so keep that data valid for the life of the
/// process. An auth error is reported before other errors, such as a NULL SDK
/// pointer, so it tells whether the FFI took `auth->user_data`.
///
/// `ack_on_ack` and `ack_on_error` (either may be NULL) receive message IDs,
/// which are opaque: they can be negative and are not ordered, so do not
/// compare them. Each sub-stream delivers its callbacks on its own background
/// task, so callbacks from different sub-streams may run concurrently and in no
/// global order; `ack_user_data` must tolerate concurrent access.
/// `error_message` is valid only during the call. `options->ack_on_ack` and
/// `options->ack_on_error` must be NULL: they carry ordered offsets for
/// ordinary streams and are rejected here. `options->ack_user_data` is ignored;
/// pass the `ack_user_data` parameter instead. Close can return while a callback
/// runs if it exceeds `callback_max_wait_time_ms` (default 5 s; see
/// `zerobus_multiplexed_stream_close`). Free closes the callback gates, waits for
/// callbacks already running, and drops callbacks that start after their gate
/// closes.
///
/// Once this function is called, the FFI owns
/// `ack_user_data` and invokes `free_ack_user_data` (when set) exactly once,
/// from any thread, after the last callback returns. The hook can run after this
/// function returns, even when create fails, and after
/// `zerobus_multiplexed_stream_free` returns. Never free `ack_user_data`
/// yourself. With a NULL `free_ack_user_data` the caller keeps ownership, and
/// `ack_user_data` must stay valid for the rest of the process. The free hooks
/// (`free_ack_user_data` and `auth->free_user_data`) may run on an FFI runtime
/// thread, including inside this create call, so they must only release the
/// data and must not call any blocking `zerobus_*` function.
///
/// Returns NULL on error; see `result` for details. Free the handle with
/// `zerobus_multiplexed_stream_free`.
#[no_mangle]
pub extern "C" fn zerobus_sdk_create_multiplexed_stream(
    sdk: *mut CZerobusSdk,
    table_name: *const c_char,
    descriptor_proto_bytes: *const u8,
    descriptor_proto_len: usize,
    auth: *const CStreamAuth,
    stream_count: usize,
    options: *const CStreamConfigurationOptions,
    // Written inline (not via type aliases) so cbindgen emits nullable C
    // function pointers instead of opaque structs.
    ack_on_ack: Option<extern "C" fn(message_id: i64, user_data: *mut std::ffi::c_void)>,
    ack_on_error: Option<
        extern "C" fn(
            message_id: i64,
            error_message: *const c_char,
            user_data: *mut std::ffi::c_void,
        ),
    >,
    ack_user_data: *mut std::ffi::c_void,
    free_ack_user_data: Option<extern "C" fn(user_data: *mut std::ffi::c_void)>,
    result: *mut CResult,
) -> *mut CZerobusMultiplexedStream {
    let auth_is_null = auth.is_null();
    let auth = unsafe { StreamAuthOwner::read(auth) };
    // The guard can reject an invalid result size without running its body.
    let ack_callback = MultiplexedCallbackAckCallback::new(
        ack_on_ack,
        ack_on_error,
        ack_user_data,
        free_ack_user_data,
    );
    ffi_guard(result, ptr::null_mut(), move || {
        let Some((auth_owner, auth)) =
            (unsafe { begin_stream_auth(auth, auth_is_null, result, reject_mux_auth) })
        else {
            return ptr::null_mut();
        };

        let sdk_ref = match validate_sdk_ptr(sdk) {
            Ok(()) => unsafe { clone_sdk_arc(sdk) },
            Err(msg) => {
                write_error_code(result, msg, false, ZEROBUS_ERROR_INVALID_POINTER);
                return ptr::null_mut();
            }
        };

        let res = RUNTIME.block_on(async {
            let table_name = unsafe { required_c_str(table_name) }?;
            let descriptor =
                unsafe { decode_descriptor(descriptor_proto_bytes, descriptor_proto_len) }?;
            let options =
                unsafe { read_stream_configuration_options(options) }.map_err(CResult::error)?;
            drop(auth_owner);
            build_mux_from_parts(
                &sdk_ref,
                table_name,
                descriptor,
                auth,
                stream_count,
                options,
                ack_callback,
            )
            .await
            .map_err(CResult::error)
        });
        match res {
            Ok(handle) => {
                write_success_result(result);
                handle
            }
            Err(result_value) => {
                write_result(result, result_value);
                ptr::null_mut()
            }
        }
    })
}

fn release_ack_gates(gates: &[Arc<AckGate>]) {
    for gate in gates {
        gate.release_handle_blocking();
    }
}

/// Free a multiplexed stream handle (Beta).
///
/// Call `zerobus_multiplexed_stream_close` first to flush pending records;
/// freeing an open stream abandons them. Call free after close and every other
/// call on the handle return. Do not start another call while free runs. Free
/// closes the ack callback gates and waits for callbacks already running. A
/// callback that starts after its gate closes is skipped. Callbacks must not
/// call `zerobus_multiplexed_stream_*` functions except `_free`. A free called
/// from a callback returns before that callback ends. The ack free hook runs
/// once after the last ack callback returns. Free does not wait for a
/// headers-provider or IdP token callback: one can still be running when free
/// returns, and `free_user_data` runs after it returns.
#[no_mangle]
pub extern "C" fn zerobus_multiplexed_stream_free(mux: *mut CZerobusMultiplexedStream) {
    ffi_guard(ptr::null_mut(), (), move || {
        if !mux.is_null() {
            unsafe {
                let handle = Box::from_raw(mux as *mut MuxHandle);
                release_ack_gates(&handle.ack_gates);
                drop(handle);
            }
        }
    })
}

/// Flush and close every sub-stream (Beta).
///
/// Call free after close and every other call on the handle return. Do not
/// start a call while free is running. A free racing close is not supported.
///
/// Returns false with `result` set on failure; the mux is closed either way.
/// All ack callbacks have run when close returns, unless close waited longer
/// than `callback_max_wait_time_ms` (default 5 s). With
/// `has_callback_max_wait_time_ms` false there is no limit. After a timeout,
/// a running callback can outlive close, and queued callbacks can still start
/// after close returns, until free closes the ack gates. Free waits for a
/// running callback before returning.
#[no_mangle]
pub extern "C" fn zerobus_multiplexed_stream_close(
    mux: *mut CZerobusMultiplexedStream,
    result: *mut CResult,
) -> bool {
    ffi_guard(result, false, move || {
        let stream = match validate_mux_ptr(mux) {
            Ok(handle) => Arc::clone(&handle.stream),
            Err(msg) => {
                write_error_code(result, msg, false, ZEROBUS_ERROR_INVALID_POINTER);
                return false;
            }
        };
        let res = RUNTIME.block_on(async { stream.write().await.close().await });
        complete(result, res.map(|()| true), false)
    })
}

/// Returns whether the mux is closed (Beta): either explicitly or because a
/// call on it observed a sub-stream failure. A failure that no call has
/// observed yet does not set it. Also returns true while a close is in
/// progress and for a null handle.
#[no_mangle]
pub extern "C" fn zerobus_multiplexed_stream_is_closed(
    mux: *mut CZerobusMultiplexedStream,
) -> bool {
    ffi_guard(ptr::null_mut(), true, move || match validate_mux_ptr(mux) {
        Ok(handle) => handle.stream.try_read().map_or(true, |mux| mux.is_closed()),
        Err(_) => true,
    })
}

#[cfg(test)]
mod multiplexed_tests {
    //! FFI-layer tests: C argument checks, the ack bridge, and the ack gate.
    //! Create tests run against the mock server in
    //! `rust/tests/src/multiplexed_ffi_tests.rs`; the close-vs-free test is
    //! here because it reads `MuxHandle` internals.
    use super::*;
    use crate::zerobus_free_error_message;
    use std::ffi::{c_void, CStr};
    use std::sync::atomic::{AtomicBool, AtomicI64, AtomicUsize, Ordering};
    use std::sync::{mpsc, Arc};
    use std::time::{Duration, Instant};

    // Short names for the exports, so each table row fits on one line.
    use super::zerobus_multiplexed_stream_close as close;

    const NULL_HANDLE: &str = "Multiplexed stream pointer is null";

    fn unwritten_result() -> CResult {
        CResult::success()
    }

    /// `(success, retryable, error_code, message)`, freeing the message.
    fn take_full(result: &mut CResult) -> (bool, bool, i32, String) {
        let mut message = String::new();
        if !result.error_message.is_null() {
            message = unsafe { CStr::from_ptr(result.error_message) }
                .to_string_lossy()
                .into_owned();
            zerobus_free_error_message(result.error_message);
            result.error_message = ptr::null_mut();
        }
        (
            result.success,
            result.is_retryable,
            result.error_code,
            message,
        )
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

    /// Close checks its handle first, with a pinned, non-retryable error, and
    /// the return value reports the failure too; `is_closed` and `free`
    /// accept NULL.
    #[test]
    fn c_arguments_are_checked_before_the_handle() {
        let null = ptr::null_mut();
        let mut result = unwritten_result();
        assert!(!close(null, &mut result), "the return value must report it");
        let (success, retryable, code, message) = take_full(&mut result);
        assert!(!success && !retryable, "close: {message}");
        assert_eq!(code, ZEROBUS_ERROR_INVALID_POINTER);
        assert!(message.contains(NULL_HANDLE), "close: {message}");
        assert!(zerobus_multiplexed_stream_is_closed(null));
        zerobus_multiplexed_stream_free(null);
    }

    /// The ack bridge passes raw message IDs (incl. negative) unchanged,
    /// and a NULL side is a no-op.
    #[test]
    fn ack_bridge_passes_raw_ids_one_sided() {
        static ACKED: AtomicI64 = AtomicI64::new(0);
        static FAILED: AtomicI64 = AtomicI64::new(0);
        extern "C" fn on_ack(id: i64, _user_data: *mut c_void) {
            ACKED.store(id, Ordering::SeqCst);
        }
        extern "C" fn on_error(id: i64, _msg: *const c_char, _user_data: *mut c_void) {
            FAILED.store(id, Ordering::SeqCst);
        }
        let bridge = |ack, error| {
            let mut bridge = MultiplexedCallbackAckCallback::new(ack, error, ptr::null_mut(), None);
            bridge.init_lanes(MUX_MAX_LANES);
            bridge
        };
        let (acked, failed) = (
            || ACKED.load(Ordering::SeqCst),
            || FAILED.load(Ordering::SeqCst),
        );
        // Lane 63 sets the sign bit, so this raw ID is negative.
        let negative = MessageId::from_raw(((63u64 << 58) | 7) as i64);
        let error_id = MessageId::from_raw((1i64 << 58) | 9);
        assert!(negative.raw() < 0);

        let both = bridge(Some(on_ack), Some(on_error));
        both.on_ack(negative);
        both.on_error(error_id, "boom");
        assert_eq!((acked(), failed()), (negative.raw(), error_id.raw()));

        let id = MessageId::from_raw((1i64 << 58) | 3);
        let ack_only = bridge(Some(on_ack), None);
        ack_only.on_ack(id);
        ack_only.on_error(MessageId::from_raw(0), "ignored");
        assert_eq!(
            (acked(), failed()),
            (id.raw(), error_id.raw()),
            "on_error must not run"
        );

        let error_only = bridge(None, Some(on_error));
        error_only.on_ack(MessageId::from_raw(0));
        error_only.on_error(id, "boom");
        assert_eq!(
            (acked(), failed()),
            (id.raw(), id.raw()),
            "on_ack must not run"
        );

        let mut two_lanes = MultiplexedCallbackAckCallback::new(
            Some(on_ack),
            Some(on_error),
            ptr::null_mut(),
            None,
        );
        two_lanes.init_lanes(2);
        two_lanes.on_ack(negative);
        two_lanes.on_error(negative, "ignored");
        assert_eq!((acked(), failed()), (id.raw(), id.raw()));
    }

    struct BlockingAckState {
        entered: AtomicUsize,
        release: [AtomicBool; 2],
        callbacks: AtomicUsize,
        frees: AtomicUsize,
    }

    extern "C" fn blocking_ack(id: i64, user_data: *mut c_void) {
        let state = unsafe { &*user_data.cast::<BlockingAckState>() };
        let lane = MessageId::from_raw(id).stream_index();
        state.entered.fetch_add(1, Ordering::SeqCst);
        while !state.release[lane].load(Ordering::SeqCst) {
            std::thread::yield_now();
        }
        state.callbacks.fetch_add(1, Ordering::SeqCst);
    }

    extern "C" fn free_ack(user_data: *mut c_void) {
        let state = unsafe { &*user_data.cast::<BlockingAckState>() };
        state.frees.fetch_add(1, Ordering::SeqCst);
    }

    #[test]
    fn free_gate_waits_for_running_lanes_and_drops_late_callbacks() {
        let state = Box::leak(Box::new(BlockingAckState {
            entered: AtomicUsize::new(0),
            release: [AtomicBool::new(false), AtomicBool::new(false)],
            callbacks: AtomicUsize::new(0),
            frees: AtomicUsize::new(0),
        }));
        let mut bridge = MultiplexedCallbackAckCallback::new(
            Some(blocking_ack),
            None,
            (state as *const BlockingAckState).cast_mut().cast(),
            Some(free_ack),
        );
        bridge.init_lanes(2);
        let bridge = Arc::new(bridge);

        let lanes: Vec<_> = (0..2)
            .map(|index| {
                let bridge = Arc::clone(&bridge);
                std::thread::spawn(move || {
                    bridge.on_ack(MessageId::from_raw(index << 58));
                })
            })
            .collect();
        let deadline = Instant::now() + Duration::from_secs(30);
        while state.entered.load(Ordering::SeqCst) != 2 {
            assert!(Instant::now() < deadline, "both lane callbacks must start");
            std::thread::yield_now();
        }

        let gates: Vec<_> = bridge
            .lanes
            .iter()
            .map(|lane| Arc::clone(lane.gate()))
            .collect();
        assert!(!Arc::ptr_eq(&gates[0], &gates[1]));
        let free_gates = gates.clone();
        let (done_tx, done_rx) = mpsc::channel();
        let free_thread = std::thread::spawn(move || {
            release_ack_gates(&free_gates);
            done_tx.send(()).unwrap();
        });
        // A closed gate no longer runs this probe. This observes free's
        // progress without relying on a scheduling delay.
        let wait_for_closed = |gate: &AckGate| {
            let deadline = Instant::now() + Duration::from_secs(30);
            loop {
                let mut open = false;
                gate.run(|| open = true);
                if !open {
                    break;
                }
                assert!(Instant::now() < deadline, "free must close the gate");
                std::thread::yield_now();
            }
        };
        wait_for_closed(&gates[0]);
        assert!(done_rx.try_recv().is_err(), "lane 0 is still running");
        state.release[0].store(true, Ordering::SeqCst);
        wait_for_closed(&gates[1]);
        assert!(done_rx.try_recv().is_err(), "lane 1 is still running");
        bridge.on_ack(MessageId::from_raw(3));
        assert_eq!(state.entered.load(Ordering::SeqCst), 2);
        state.release[1].store(true, Ordering::SeqCst);
        done_rx
            .recv_timeout(Duration::from_secs(30))
            .expect("free must finish after both callbacks return");
        for lane in lanes {
            lane.join().unwrap();
        }
        free_thread.join().unwrap();

        bridge.on_ack(MessageId::from_raw(3));
        bridge.on_ack(MessageId::from_raw((1i64 << 58) | 3));
        assert_eq!(state.callbacks.load(Ordering::SeqCst), 2);
        drop(bridge);
        assert_eq!(state.frees.load(Ordering::SeqCst), 1);
    }

    #[test]
    fn free_during_blocking_close_keeps_mux_state_alive() {
        use zerobus_test_support::grpc::{start_mock_server, MockResponse};

        const TABLE: &str = "ffi.mux.close_free";
        let server_runtime = tokio::runtime::Runtime::new().unwrap();
        let (server, endpoint) = server_runtime.block_on(start_mock_server()).unwrap();
        server_runtime.block_on(async {
            server
                .inject_responses(
                    TABLE,
                    vec![MockResponse::CreateStream {
                        stream_id: "mux-close-free".to_string(),
                        delay_ms: 0,
                    }],
                )
                .await;
        });

        let endpoint = std::ffi::CString::new(endpoint).unwrap();
        let builder = crate::zerobus_sdk_builder_new();
        crate::zerobus_sdk_builder_endpoint(builder, endpoint.as_ptr());
        crate::zerobus_sdk_builder_disable_tls(builder);
        let mut result = CResult::success();
        let sdk = crate::zerobus_sdk_builder_build(builder, &mut result);
        assert!(result.success && !sdk.is_null());

        let mut auth: CStreamAuth = unsafe { std::mem::zeroed() };
        auth.struct_size = std::mem::size_of::<CStreamAuth>();
        auth.kind = CStreamAuthKind::HEADERS_PROVIDER;
        auth.headers_callback = Some(empty_headers);
        let mut options = crate::common::default_stream_configuration_options();
        options.record_type = ZEROBUS_RECORD_TYPE_JSON;
        // The mock scripts one clean close; a reconnect would change the script.
        options.recovery = false;
        options.recovery_backoff_ms = 0;
        let table = std::ffi::CString::new(TABLE).unwrap();
        let mux = crate::zerobus_sdk_create_multiplexed_stream(
            sdk,
            table.as_ptr(),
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
        assert!(result.success && !mux.is_null());

        // Hold the mux write lock, so close blocks before it starts.
        let handle = unsafe { &*(mux as *const MuxHandle) };
        let write_guard = Arc::clone(&handle.stream)
            .try_write_owned()
            .expect("no call holds the mux");
        let close_mux = mux as usize;
        let close_thread = std::thread::spawn(move || {
            let mux = close_mux as *mut CZerobusMultiplexedStream;
            let mut result = CResult::success();
            let closed = close(mux, &mut result);
            let outcome = take_full(&mut result);
            (closed, outcome)
        });
        // The handle, the write guard, and close's clone.
        let deadline = Instant::now() + Duration::from_secs(30);
        while Arc::strong_count(&handle.stream) != 3 {
            assert!(
                Instant::now() < deadline,
                "close must hold a mux Arc before it waits"
            );
            std::thread::yield_now();
        }
        let stream_weak = Arc::downgrade(&handle.stream);

        crate::zerobus_multiplexed_stream_free(mux);
        assert_eq!(
            stream_weak.strong_count(),
            2,
            "close keeps the mux alive (with the write guard)"
        );
        drop(write_guard);
        let (closed, (success, _, code, message)) = close_thread.join().unwrap();
        assert!(closed && success, "close failed: {message}");
        assert_eq!(code, ZEROBUS_ERROR_NONE);
        assert_eq!(stream_weak.strong_count(), 0, "close released its mux Arc");
        crate::zerobus_sdk_free(sdk);
    }
}
