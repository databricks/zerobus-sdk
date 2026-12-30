//! Multiplexed stream FFI surface (Beta).
//!
//! A multiplexed stream distributes ingestion round-robin across
//! `stream_count` gRPC sub-streams to raise aggregate throughput.
//!
//! Thread-safety and callback rules are on `CZerobusMultiplexedStream`.

use crate::common::*;
use crate::stream::{
    apply_c_stream_options, begin_stream_auth, catch_create_panic, clone_sdk_arc,
    encoded_records_to_c_array, invoke_bool_async_callback, invoke_offset_async_callback,
    invoke_record_array_async_callback, SendPtr, StreamAuthOwner, StreamCreateAuth,
};
use databricks_zerobus_ingest_sdk::internal::{
    flush_mux_ordered, ingest_mux_record_on_lane, ingest_mux_records_on_lane, mux_flush_tickets,
    mux_ingest_ticket,
};
use databricks_zerobus_ingest_sdk::{
    AckCallback, EncodedRecord, MessageId, MultiplexedStream, ZerobusError, ZerobusResult,
    ZerobusSdk,
};
use prost::Message;
use std::ffi::CString;
use std::future::Future;
use std::os::raw::c_char;
use std::ptr;
use std::sync::Arc;
use tokio::sync::{OwnedRwLockReadGuard, RwLock};
use tokio::time::Instant;

const INGEST_ERROR: i64 = -1;
const EMPTY_BATCH: i64 = -2;

/// Completion callback for an asynchronous mux ingest. The value is an opaque
/// message ID, not an ordered offset.
///
/// The callback must not be NULL. A NULL callback makes the async call return
/// false with a non-retryable `ZEROBUS_ERROR_INVALID_POINTER` error and
/// schedules no task. `result` is valid only during the call; copy any error
/// text you need to keep. The callback runs on an SDK runtime thread; hand
/// blocking FFI work to another thread. Synchronous stream creates and
/// recreates, and blocking mux calls, fail with
/// `ZEROBUS_ERROR_BLOCKING_IN_ACK_CALLBACK` from this callback.
pub type MessageIdAsyncCallback = Option<
    extern "C" fn(message_id: i64, result: *const CResult, user_data: *mut std::ffi::c_void),
>;

/// Opaque handle for a multiplexed stream (Beta). Created by
/// `zerobus_sdk_create_multiplexed_stream` or its `_async` variant, and
/// released by `zerobus_multiplexed_stream_free`.
///
/// Calls on one handle are safe from any thread, except `_free`.
///
/// Async call order: each non-empty async ingest picks the next sub-stream,
/// round robin, when it is called; an empty async batch takes no sub-stream or
/// turn. Async ingests and flushes on one sub-stream take effect in call order.
/// A sub-stream at capacity delays later async calls on that sub-stream only;
/// the 30-second capacity wait of an ingest starts when the earlier async calls
/// on its sub-stream are done. Overlapping calls have no defined order, and
/// callbacks can run in a different order. Blocking ingests, message-ID waits,
/// close and unacknowledged-record recovery are not ordered with async calls. A
/// flush, blocking or async, covers every blocking ingest that returned and
/// every successful async ingest called before it, and may cover later ones.
/// Its place on each sub-stream is fixed when it is called, unless a close is
/// in progress. One `flush_timeout_ms` budget, counted from the flush call,
/// covers its wait for earlier async calls on all sub-streams and its
/// acknowledgment waits. If the budget runs out before the earlier async calls
/// on some sub-stream are done, the flush covers nothing and fails with the
/// retryable timeout, or with the mux's own failure. Once a close is in
/// progress, new async ingests on every sub-stream fail as closing, and other
/// new calls wait for the close, then report on the closed mux.
/// Call `_free` after close and every other call on the handle return. Do not
/// start a call while `_free` is running. A free racing any other call is not
/// supported. Ack callbacks still pending when their gates close are skipped.
/// An async call that returned true keeps the mux alive, and its completion
/// callback can run after free. Free waits for ack callbacks already running;
/// it does not wait for async completion callbacks.
///
/// Ack and auth (headers or IdP token) callbacks run on internal SDK threads.
/// The blocking-call scope covers ack callbacks (mux, ordinary and persistent
/// streams), the mux headers provider callback, and every async completion
/// callback. It excludes ordinary/Arrow/persistent headers-provider callbacks
/// and the C log callback. IdP, free, and Arrow C Data release callbacks do not set this
/// scope; if nested in a covered callback, they remain in that callback's scope.
/// Synchronous stream creates and recreates, and blocking mux operations, fail
/// with `ZEROBUS_ERROR_BLOCKING_IN_ACK_CALLBACK` in a covered callback. Use an
/// async call or another thread. Blocking non-mux operations other than creates
/// and recreates are not covered. Callbacks must not block on a thread that
/// waits for callbacks to drain. Ack callbacks from different sub-streams can
/// run concurrently; each lane keeps its own callback order.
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

/// Validates the handle and reports a null pointer in `result`.
fn mux_handle<'a, T>(
    mux: *mut CZerobusMultiplexedStream,
    result: *mut CResult,
    failure: T,
) -> Result<&'a MuxHandle, T> {
    match validate_mux_ptr(mux) {
        Ok(handle) => Ok(handle),
        Err(msg) => {
            write_error_code(result, msg, false, ZEROBUS_ERROR_INVALID_POINTER);
            Err(failure)
        }
    }
}

/// Clones the stream so the handle borrow can end before the call blocks.
fn mux_stream<T>(
    mux: *mut CZerobusMultiplexedStream,
    result: *mut CResult,
    failure: T,
) -> Result<Arc<RwLock<MultiplexedStream>>, T> {
    mux_handle(mux, result, failure).map(|handle| Arc::clone(&handle.stream))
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

/// Copies a borrowed byte buffer; a null pointer is accepted only when `len` is
/// 0.
unsafe fn copy_bytes(data: *const u8, len: usize) -> Result<Vec<u8>, (&'static str, i32)> {
    if len == 0 {
        Ok(Vec::new())
    } else if data.is_null() {
        Err(("Invalid data pointer", ZEROBUS_ERROR_INVALID_POINTER))
    } else if len > isize::MAX as usize {
        Err(("Invalid data length", ZEROBUS_ERROR_INVALID_ARGUMENT))
    } else {
        Ok(std::slice::from_raw_parts(data, len).to_vec())
    }
}

/// The largest record count whose pointer or length array is a valid slice:
/// `slice::from_raw_parts` needs it to span at most `isize::MAX` bytes.
const MAX_RECORDS: usize = isize::MAX as usize / std::mem::size_of::<*const u8>();

/// Copies a C array of protobuf payloads so the caller may free them on return.
/// The arrays may be NULL only when `num_records` is 0.
unsafe fn copy_proto_records(
    records: *const *const u8,
    record_lens: *const usize,
    num_records: usize,
) -> Result<Vec<EncodedRecord>, (&'static str, i32)> {
    if num_records == 0 {
        return Ok(Vec::new());
    }
    if num_records > MAX_RECORDS {
        return Err(("Invalid record count", ZEROBUS_ERROR_INVALID_ARGUMENT));
    }
    let ptrs = std::slice::from_raw_parts(records, num_records);
    let lens = std::slice::from_raw_parts(record_lens, num_records);
    ptrs.iter()
        .zip(lens)
        .map(|(&data, &len)| copy_bytes(data, len).map(EncodedRecord::Proto))
        .collect()
}

/// Copies a C array of NUL-terminated JSON strings so the caller may free them
/// on return. The array may be NULL only when `num_records` is 0.
unsafe fn copy_json_records(
    json_records: *const *const c_char,
    num_records: usize,
) -> Result<Vec<EncodedRecord>, (&'static str, i32)> {
    if num_records == 0 {
        return Ok(Vec::new());
    }
    if num_records > MAX_RECORDS {
        return Err(("Invalid record count", ZEROBUS_ERROR_INVALID_ARGUMENT));
    }
    std::slice::from_raw_parts(json_records, num_records)
        .iter()
        .map(|&json| {
            c_str_to_string(json)
                .map(EncodedRecord::Json)
                .map_err(|err| (err, input_error_code(json.is_null())))
        })
        .collect()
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
    #[cfg(not(feature = "pat-auth"))]
    if auth.kind.0 == 3 {
        return Some("PAT auth for multiplexed streams requires the pat-auth feature");
    }
    let _ = auth;
    None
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
    // Test-only hook: a create for this table name panics inside the guarded
    // future, so a test can prove the completion callback still runs. Keyed to
    // the table name so concurrent tests' creates cannot trigger it.
    #[cfg(test)]
    if table_name == "panic.test.create" {
        panic!("test-injected async create panic");
    }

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
/// before this returns. It accepts `CStreamAuthKind_HEADERS_PROVIDER`,
/// `CStreamAuthKind_OAUTH`, `CStreamAuthKind_FEDERATED`, and
/// `CStreamAuthKind_PAT` when built with `pat-auth`. They use the same fields
/// and ownership as `zerobus_sdk_create_stream_with_auth`. See `CStreamAuth`
/// for field and callback rules. A NULL `auth` or required field is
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
/// must not call blocking `zerobus_multiplexed_stream_*` functions, or any
/// function on the mux they authenticate.
///
/// The FFI owns `auth->user_data` when `auth` is non-NULL, its size is in
/// range, and `auth->free_user_data` is set. It calls the hook once, including
/// when another field check rejects the struct or the multiplexed create
/// rejects the auth kind. The hook runs at once if no callback owns the data,
/// or after the last owner drops and its callbacks return. With a NULL
/// `auth`, or a size below the minimum or above 4096, the FFI does not take
/// `auth->user_data`. A NULL free hook gives the caller no signal that the last
/// auth callback has returned, so keep that data valid for the life of the
/// process. An auth error is reported before other errors, except inside a
/// covered callback. Ownership rules still apply when the callback check fails.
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
/// Fails with `ZEROBUS_ERROR_BLOCKING_IN_ACK_CALLBACK` from an ack callback,
/// the mux headers provider callback, or an async completion callback.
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
        if blocking_call_in_ffi_callback(result) {
            return ptr::null_mut();
        }
        let Some((auth_owner, auth)) =
            (unsafe { begin_stream_auth(auth, auth_is_null, result, reject_mux_auth, true) })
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

/// Completion callback for `zerobus_sdk_create_multiplexed_stream_async`
/// (Beta).
///
/// `mux` is non-null on success, and the caller then owns it; free it with
/// `zerobus_multiplexed_stream_free`. It is NULL on failure. `result` is valid
/// only during the call: copy the error text to keep it, and do not free
/// `result->error_message`. Synchronous stream creates and recreates, and
/// blocking mux calls from this callback, fail with
/// `ZEROBUS_ERROR_BLOCKING_IN_ACK_CALLBACK`.
///
/// The callback runs exactly once on an SDK runtime thread, possibly before
/// the create call returns, so set up `user_data` before the call. A panic in
/// the create task reaches it as a non-retryable `ZEROBUS_ERROR_PANIC` failure.
/// The callback must be thread-safe and must not unwind. It may call
/// `zerobus_multiplexed_stream_is_closed`, `zerobus_multiplexed_stream_free`,
/// the `zerobus_multiplexed_stream_*_async` functions and the async create, but
/// no blocking function; hand slow work to your own thread.
pub type CreateMultiplexedStreamAsyncCallback = Option<
    extern "C" fn(
        mux: *mut CZerobusMultiplexedStream,
        result: *const CResult,
        user_data: *mut std::ffi::c_void,
    ),
>;

/// Create a multiplexed stream on a runtime task (Beta).
///
/// Takes the arguments of `zerobus_sdk_create_multiplexed_stream`, with the
/// same ownership of `auth->user_data` and `ack_user_data`. Auth errors take
/// precedence over other errors. With a NULL `auth`, or an `auth->struct_size`
/// below the minimum or above 4096, the FFI does not take `auth->user_data`;
/// otherwise it takes it, also when `callback` is NULL or another check fails.
///
/// Before it returns, the function checks `auth`, `callback`, `sdk`, and
/// `table_name`, decodes `descriptor_proto_bytes`, reads `options`, and rejects
/// `options->ack_on_ack` or `options->ack_on_error`. A failed check returns
/// false, sets `result`, and does not call `callback`. These immediate errors
/// include auth errors, a NULL SDK, a NULL or non-UTF-8 table name, malformed
/// descriptor bytes, and an invalid options struct. A NULL callback is a
/// non-retryable `ZEROBUS_ERROR_INVALID_POINTER` error.
///
/// If the function returns true, `callback` reports later errors. These include
/// an empty or invalid table name, an invalid `record_type`, a missing Proto
/// descriptor, `has_offset_id_seed`, an invalid `stream_count` or inflight
/// budget, and a failed connect. A failure passes a NULL `mux`.
///
/// The SDK handle must be valid during this call; free must not race its
/// start. Free does not cancel pending creates, which may still return a
/// stream. Non-null input pointers must be valid until this call returns. The
/// callback and its user data must remain valid until the callback runs.
/// `auth->free_user_data` and `free_ack_user_data` follow the free-hook rule of
/// the sync create and can run before or after `callback`, so do not share
/// `callback_user_data` with `auth->user_data` or `ack_user_data`. See
/// `CreateMultiplexedStreamAsyncCallback` for the callback rules.
#[no_mangle]
pub extern "C" fn zerobus_sdk_create_multiplexed_stream_async(
    sdk: *mut CZerobusSdk,
    table_name: *const c_char,
    descriptor_proto_bytes: *const u8,
    descriptor_proto_len: usize,
    auth: *const CStreamAuth,
    stream_count: usize,
    options: *const CStreamConfigurationOptions,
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
    callback: CreateMultiplexedStreamAsyncCallback,
    callback_user_data: *mut std::ffi::c_void,
    result: *mut CResult,
) -> bool {
    let auth_is_null = auth.is_null();
    let auth = unsafe { StreamAuthOwner::read(auth) };
    // The guard can reject an invalid result size without running its body.
    let ack_callback = MultiplexedCallbackAckCallback::new(
        ack_on_ack,
        ack_on_error,
        ack_user_data,
        free_ack_user_data,
    );
    ffi_guard(result, false, move || {
        let Some((auth_owner, auth)) =
            (unsafe { begin_stream_auth(auth, auth_is_null, result, reject_mux_auth, true) })
        else {
            return false;
        };
        let Some(callback) = callback else {
            write_null_callback(result);
            return false;
        };
        let sdk_ref = match validate_sdk_ptr(sdk) {
            Ok(()) => unsafe { clone_sdk_arc(sdk) },
            Err(msg) => {
                write_error_code(result, msg, false, ZEROBUS_ERROR_INVALID_POINTER);
                return false;
            }
        };
        let parts = (|| {
            let table_name = unsafe { required_c_str(table_name) }?;
            let descriptor =
                unsafe { decode_descriptor(descriptor_proto_bytes, descriptor_proto_len) }?;
            let options =
                unsafe { read_stream_configuration_options(options) }.map_err(CResult::error)?;
            reject_options_ack_value(options.as_ref()).map_err(CResult::error)?;
            Ok((table_name, descriptor, options))
        })();
        let (table_name, descriptor, options) = match parts {
            Ok(parts) => parts,
            Err(result_value) => {
                write_result(result, result_value);
                return false;
            }
        };
        drop(auth_owner);
        let callback_user_data = SendPtr::new(callback_user_data);
        // Written before the spawn: the callback can run on a runtime thread
        // before this function returns, and the caller may release `result` in it.
        write_success_result(result);
        RUNTIME.spawn(async move {
            let created = catch_create_panic(build_mux_from_parts(
                &sdk_ref,
                table_name,
                descriptor,
                auth,
                stream_count,
                options,
                ack_callback,
            ))
            .await;
            let (mux, callback_result) = match created {
                Ok(mux) => (mux, CResult::success()),
                Err(callback_result) => (ptr::null_mut(), callback_result),
            };
            invoke_owned_async_callback(
                "create_multiplexed_stream",
                callback,
                mux,
                callback_result,
                callback_user_data.get(),
            );
        });
        true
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
/// closes the ack callback gates and waits for ack callbacks already running.
/// It does not wait for async completion callbacks. An ack callback that starts
/// after its gate closes is skipped. A free called from an ack callback returns
/// before that callback ends, but it waits for ack callbacks running on other
/// lanes, so that callback must not hold anything those callbacks need. Two
/// callbacks that free each other's mux can deadlock; hand such a free to a
/// thread no callback waits on. The ack free hook runs once after the last ack
/// callback returns. Free does not wait for a headers-provider or IdP token
/// callback: one can still be running when free returns, and `free_user_data`
/// runs after it returns. The completion
/// callback of `zerobus_sdk_create_multiplexed_stream_async` may free the
/// handle it gets.
/// An async call that returned true keeps the mux alive and still calls back.
/// Free must not race the start of an async call.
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

/// Ingest a protobuf-encoded record into the next sub-stream (Beta).
///
/// `data` may be NULL only when `data_len` is 0.
///
/// Returns once the record is queued, with a message ID to pass to
/// `zerobus_multiplexed_stream_wait_for_message_id`. Waits up to 30 seconds
/// for room when the chosen sub-stream is at capacity. Returns -1 on error.
/// Valid message IDs can be negative, so check `result->success` rather than
/// the sign of the return value.
///
/// A failed call did not queue the record, and it will not be returned by
/// `zerobus_multiplexed_stream_get_unacked_records`. If
/// `zerobus_multiplexed_stream_is_closed` is true, send it, together with the
/// unacknowledged records, on a new stream. Otherwise retry it only when
/// `result->is_retryable` is set. A terminal lane error describes the stream,
/// not necessarily this record; inspect the error before deciding what to retry.
/// `ZEROBUS_ERROR_BLOCKING_IN_ACK_CALLBACK` means this record was not queued;
/// send it with an `_async` ingest or from another thread.
#[no_mangle]
pub extern "C" fn zerobus_multiplexed_stream_ingest_proto_record(
    mux: *mut CZerobusMultiplexedStream,
    data: *const u8,
    data_len: usize,
    result: *mut CResult,
) -> i64 {
    ffi_guard(result, INGEST_ERROR, move || {
        if blocking_call_in_ffi_callback(result) {
            return INGEST_ERROR;
        }
        if data.is_null() && data_len != 0 {
            write_error_code(
                result,
                "Invalid data pointer",
                false,
                ZEROBUS_ERROR_INVALID_POINTER,
            );
            return INGEST_ERROR;
        }
        let stream = match mux_stream(mux, result, INGEST_ERROR) {
            Ok(s) => s,
            Err(v) => return v,
        };

        let record = match unsafe { copy_bytes(data, data_len) } {
            Ok(bytes) => EncodedRecord::Proto(bytes),
            Err(e) => {
                write_error_code(result, e.0, false, e.1);
                return INGEST_ERROR;
            }
        };
        let res = RUNTIME.block_on(async { stream.read().await.ingest_record(record).await });
        complete(result, res.map(|id| id.raw()), INGEST_ERROR)
    })
}

/// Ingest a JSON record into the next sub-stream (Beta).
///
/// `json_data` must be non-NULL, NUL-terminated, and valid UTF-8.
///
/// Same return contract as `zerobus_multiplexed_stream_ingest_proto_record`.
/// `ZEROBUS_ERROR_BLOCKING_IN_ACK_CALLBACK` means this record was not queued;
/// send it with an `_async` ingest or from another thread.
#[no_mangle]
pub extern "C" fn zerobus_multiplexed_stream_ingest_json_record(
    mux: *mut CZerobusMultiplexedStream,
    json_data: *const c_char,
    result: *mut CResult,
) -> i64 {
    ffi_guard(result, INGEST_ERROR, move || {
        if blocking_call_in_ffi_callback(result) {
            return INGEST_ERROR;
        }
        let stream = match mux_stream(mux, result, INGEST_ERROR) {
            Ok(s) => s,
            Err(v) => return v,
        };
        let record = match unsafe { c_str_to_string(json_data) } {
            Ok(json) => EncodedRecord::Json(json),
            Err(e) => {
                write_error_code(result, e, false, input_error_code(json_data.is_null()));
                return INGEST_ERROR;
            }
        };

        let res = RUNTIME.block_on(async { stream.read().await.ingest_record(record).await });
        complete(result, res.map(|id| id.raw()), INGEST_ERROR)
    })
}

/// Ingest a batch of protobuf-encoded records into a single sub-stream (Beta).
///
/// The whole batch lands on one sub-stream, and the returned message ID covers
/// all of it. To spread load across sub-streams, send at least `stream_count`
/// batches rather than one large one.
///
/// The arrays may be NULL only when `num_records` is 0, and a record may be
/// NULL only when its length is 0. Returns -1 on error.
/// For an empty batch it returns -2 with `result->success` set; -2 is not a
/// message ID, so do not wait on it. On a closed mux an empty batch fails
/// with -1, like any other batch.
/// Valid message IDs can be negative, so check `result->success` rather than
/// the sign. Errors follow
/// `zerobus_multiplexed_stream_ingest_proto_record`: a failed call queued none
/// of the batch. `ZEROBUS_ERROR_BLOCKING_IN_ACK_CALLBACK` means no record was
/// queued; send it with an `_async` ingest or from another thread.
#[no_mangle]
pub extern "C" fn zerobus_multiplexed_stream_ingest_proto_records(
    mux: *mut CZerobusMultiplexedStream,
    records: *const *const u8,
    record_lens: *const usize,
    num_records: usize,
    result: *mut CResult,
) -> i64 {
    ffi_guard(result, INGEST_ERROR, move || {
        if blocking_call_in_ffi_callback(result) {
            return INGEST_ERROR;
        }
        if num_records != 0 && (records.is_null() || record_lens.is_null()) {
            write_error_code(
                result,
                "Invalid records pointer",
                false,
                ZEROBUS_ERROR_INVALID_POINTER,
            );
            return INGEST_ERROR;
        }
        let stream = match mux_stream(mux, result, INGEST_ERROR) {
            Ok(s) => s,
            Err(v) => return v,
        };

        let batch = match unsafe { copy_proto_records(records, record_lens, num_records) } {
            Ok(batch) => batch,
            Err(e) => {
                write_error_code(result, e.0, false, e.1);
                return INGEST_ERROR;
            }
        };
        let res = RUNTIME.block_on(async { stream.read().await.ingest_records(batch).await });
        complete(
            result,
            res.map(|id| id.map_or(EMPTY_BATCH, |id| id.raw())),
            INGEST_ERROR,
        )
    })
}

/// Ingest a batch of JSON records into a single sub-stream (Beta).
///
/// A JSON record must not be NULL. Same return contract as
/// `zerobus_multiplexed_stream_ingest_proto_records`. A
/// `ZEROBUS_ERROR_BLOCKING_IN_ACK_CALLBACK` result means no record was queued;
/// send the records with an `_async` ingest or from another thread.
#[no_mangle]
pub extern "C" fn zerobus_multiplexed_stream_ingest_json_records(
    mux: *mut CZerobusMultiplexedStream,
    json_records: *const *const c_char,
    num_records: usize,
    result: *mut CResult,
) -> i64 {
    ffi_guard(result, INGEST_ERROR, move || {
        if blocking_call_in_ffi_callback(result) {
            return INGEST_ERROR;
        }
        if num_records != 0 && json_records.is_null() {
            write_error_code(
                result,
                "Invalid records pointer",
                false,
                ZEROBUS_ERROR_INVALID_POINTER,
            );
            return INGEST_ERROR;
        }
        let stream = match mux_stream(mux, result, INGEST_ERROR) {
            Ok(s) => s,
            Err(v) => return v,
        };
        let batch = match unsafe { copy_json_records(json_records, num_records) } {
            Ok(batch) => batch,
            Err(e) => {
                write_error_code(result, e.0, false, e.1);
                return INGEST_ERROR;
            }
        };

        let res = RUNTIME.block_on(async { stream.read().await.ingest_records(batch).await });
        complete(
            result,
            res.map(|id| id.map_or(EMPTY_BATCH, |id| id.raw())),
            INGEST_ERROR,
        )
    })
}

enum IngestPayload {
    Record(EncodedRecord),
    Batch(Vec<EncodedRecord>),
}

impl IngestPayload {
    /// Ingests the payload on its submission-time lane; returns its ID or `EMPTY_BATCH`.
    async fn ingest(self, mux: &MultiplexedStream, lane: usize) -> ZerobusResult<i64> {
        match self {
            IngestPayload::Record(record) => ingest_mux_record_on_lane(mux, lane, record)
                .await
                .map(|id| id.raw()),
            IngestPayload::Batch(batch) => ingest_mux_records_on_lane(mux, lane, batch)
                .await
                .map(|id| id.map_or(EMPTY_BATCH, |id| id.raw())),
        }
    }
}

/// Takes a shared lock on the mux for a background task without blocking.
///
/// The guard is taken before the call returns to C, so a later close or
/// `get_unacked_records` waits until the spawned task is done with the mux.
/// `try_read_owned` fails only while one of those holds or waits for the write
/// lock; both close the mux, so the call reports it as closing.
fn read_now(
    stream: Arc<RwLock<MultiplexedStream>>,
) -> ZerobusResult<OwnedRwLockReadGuard<MultiplexedStream>> {
    stream
        .try_read_owned()
        .map_err(|_| ZerobusError::InvalidStateError("MultiplexedStream is closing".to_string()))
}

/// Wait until the record or batch behind `message_id` is acknowledged (Beta).
///
/// Returns false with `result` set if the sub-stream that owns `message_id`
/// fails or the wait exceeds `flush_timeout_ms`. The wait counts
/// `flush_timeout_ms` after this call acquires the mux lock; time spent
/// waiting for that lock is additional. A failure on another
/// sub-stream does not fail this wait. Pass only IDs returned by a successful
/// non-empty ingest on this same stream. Other values may fail or wait on an
/// unrelated record, including the -1 error and -2 empty-batch sentinels.
///
/// For high throughput, prefer one `zerobus_multiplexed_stream_flush` after an
/// ingest loop over waiting on every message ID. This wait is not ordered with
/// async calls. A call from a covered callback fails with
/// `ZEROBUS_ERROR_BLOCKING_IN_ACK_CALLBACK`.
#[no_mangle]
pub extern "C" fn zerobus_multiplexed_stream_wait_for_message_id(
    mux: *mut CZerobusMultiplexedStream,
    message_id: i64,
    result: *mut CResult,
) -> bool {
    ffi_guard(result, false, move || {
        if blocking_call_in_ffi_callback(result) {
            return false;
        }
        let stream = match mux_stream(mux, result, false) {
            Ok(s) => s,
            Err(v) => return v,
        };
        let res = RUNTIME.block_on(async {
            stream
                .read()
                .await
                .wait_for_message_id(MessageId::from_raw(message_id))
                .await
        });
        complete(result, res.map(|()| true), false)
    })
}

/// Wait until every record queued on every sub-stream is acknowledged (Beta).
///
/// Covers every blocking ingest that returned and every successful async ingest
/// called before this flush, even if its callback has not run. It may also cover
/// later ingests. See `CZerobusMultiplexedStream` for the async call order and
/// the shared `flush_timeout_ms` budget. A flush during a close waits for the
/// close, then reports on the closed mux; the budget does not cut that wait
/// short. A flush timeout does not mean records are lost; recover them with
/// `zerobus_multiplexed_stream_get_unacked_records`.
///
/// Returns false with `result` set on a timeout, on a closed mux, or once any
/// sub-stream has failed, even if the other sub-streams flushed. Check
/// `zerobus_multiplexed_stream_is_closed` to tell a failed mux from a
/// timeout.
///
/// A terminal sub-stream failure closes the mux for further ingestion; its
/// unacknowledged records remain available via
/// `zerobus_multiplexed_stream_get_unacked_records`. A call from a covered
/// callback fails with `ZEROBUS_ERROR_BLOCKING_IN_ACK_CALLBACK`.
#[no_mangle]
pub extern "C" fn zerobus_multiplexed_stream_flush(
    mux: *mut CZerobusMultiplexedStream,
    result: *mut CResult,
) -> bool {
    let started_at = Instant::now();
    ffi_guard(result, false, move || {
        if blocking_call_in_ffi_callback(result) {
            return false;
        }
        let Ok(handle) = mux_handle(mux, result, false) else {
            return false;
        };
        // Take the stream reference last. Do not read the handle after this.
        let stream = Arc::clone(&handle.stream);
        let res = RUNTIME.block_on(async {
            let mux = stream.read().await;
            let tickets = mux_flush_tickets(&mux);
            flush_mux_ordered(&mux, started_at, tickets).await
        });
        complete(result, res.map(|()| true), false)
    })
}

/// Flush and close every sub-stream (Beta).
///
/// Waits for any in-progress call on the handle and for accepted async ingests
/// and flushes, then closes. Async completion callbacks can run after close
/// returns. On error, recover records with
/// `zerobus_multiplexed_stream_get_unacked_records`. Close is not ordered with
/// async calls. A separate flush followed by close can spend up to 2 x
/// `flush_timeout_ms` in their flush phases: each flush uses one budget, and
/// close uses one for its pre-close flush. Close also waits for the lock,
/// supervisor shutdown and the ack callback drain. The drain has no limit when
/// `has_callback_max_wait_time_ms` is false; otherwise it stops after
/// `callback_max_wait_time_ms`. Close also waits for accepted async ingests.
/// Each capacity wait is at most 30 seconds after the earlier async calls on
/// its sub-stream are done, so several queued ingests on one sub-stream can
/// extend the close by several such waits.
///
/// Call free after close and every other call on the handle return. Do not
/// start a call while free is running. A free racing any other call is not
/// supported.
///
/// Returns false with `result` set on failure; the mux is closed either way,
/// except that a close called from an ack callback, the mux headers provider
/// callback, or an async completion callback fails at once with
/// `ZEROBUS_ERROR_BLOCKING_IN_ACK_CALLBACK` and
/// leaves the mux open.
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
        if blocking_call_in_ffi_callback(result) {
            return false;
        }
        let Ok(stream) = mux_stream(mux, result, false) else {
            return false;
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

/// Close the mux and return every record that was not acknowledged (Beta).
///
/// Errors from the implicit close are ignored so recoverable records are still
/// returned. Free the array with `zerobus_free_record_array`. Called from a mux
/// ack callback, the mux headers provider callback, or an async completion
/// callback, it fails with `ZEROBUS_ERROR_BLOCKING_IN_ACK_CALLBACK`, returns no
/// records, and does not close the mux.
///
/// Each record's `data` holds `data_len` bytes with no NUL terminator. Copy a
/// JSON record (`is_json`) into a NUL-terminated buffer before passing it to
/// a JSON ingest.
///
/// Every call returns the same records, so re-send them once, from one
/// caller. Some of them may already be durable on the server: acks are
/// cumulative, so a lane that fails before its ack still returns them.
/// Re-sending them can write them twice. This operation is not ordered with
/// async calls.
#[no_mangle]
pub extern "C" fn zerobus_multiplexed_stream_get_unacked_records(
    mux: *mut CZerobusMultiplexedStream,
    result: *mut CResult,
) -> CRecordArray {
    let empty = || CRecordArray {
        records: ptr::null_mut(),
        len: 0,
    };
    ffi_guard(result, empty(), move || {
        if blocking_call_in_ffi_callback(result) {
            return empty();
        }
        let stream = match mux_stream(mux, result, empty()) {
            Ok(s) => s,
            Err(v) => return v,
        };
        let res = RUNTIME.block_on(async {
            let mut mux = stream.write().await;
            Ok(mux.get_unacked_records().await?.collect::<Vec<_>>())
        });
        complete(result, res.and_then(encoded_records_to_c_array), empty())
    })
}

// Completion callbacks run after yielding to other ready tasks.
async fn yield_before_callback() {
    tokio::task::yield_now().await;
}

fn spawn_with_panic_report<W>(work: W, on_panic: impl FnOnce(CResult) + Send + 'static)
where
    W: Future<Output = ()> + Send + 'static,
{
    RUNTIME.spawn(async move {
        if let Some(error) = catch_task_panic(
            async move {
                work.await;
                None
            },
            |result| {
                // `catch_task_panic` creates this owned, non-null C string.
                Some(unsafe { CString::from_raw(result.error_message) })
            },
        )
        .await
        {
            yield_before_callback().await;
            on_panic(CResult::message(
                &error.to_string_lossy(),
                false,
                ZEROBUS_ERROR_PANIC,
            ));
        }
    });
}

/// Queues an ingest on a background task and reports its message ID.
///
/// The read guard is taken before the call returns. Non-empty ingests also
/// take an admission ticket. Both are released before `callback` runs.
fn spawn_ingest_async(
    handle: &MuxHandle,
    payload: IngestPayload,
    callback: extern "C" fn(i64, *const CResult, *mut std::ffi::c_void),
    user_data: *mut std::ffi::c_void,
) {
    let panic_user_data = SendPtr::new(user_data);
    let user_data = SendPtr::new(user_data);
    // A closing mux has no guard; then the task reports the error and keeps
    // the mux alive until the callback.
    let admitted = read_now(Arc::clone(&handle.stream)).map(|guard| {
        let ticket = if matches!(&payload, IngestPayload::Batch(batch) if batch.is_empty()) {
            None
        } else {
            Some(mux_ingest_ticket(&guard))
        };
        (guard, ticket)
    });
    let closing_stream = admitted.is_err().then(|| Arc::clone(&handle.stream));
    spawn_with_panic_report(
        async move {
            let res = match admitted {
                Ok((guard, ticket)) => {
                    let res = if let Some((lane, ticket)) = ticket {
                        let admission = ticket.wait().await;
                        let res = payload.ingest(&guard, lane).await;
                        drop(admission);
                        res
                    } else {
                        // The empty batch still reaches the core's closed check,
                        // but it takes no lane or admission turn.
                        payload.ingest(&guard, 0).await
                    };
                    drop(guard);
                    res
                }
                Err(err) => Err(err),
            };
            yield_before_callback().await;
            let (id, result) = match res {
                Ok(id) => (id, CResult::success()),
                Err(err) => (INGEST_ERROR, CResult::error(err)),
            };
            invoke_offset_async_callback(callback, id, result, user_data.get());
            drop(closing_stream);
        },
        move |result| {
            invoke_offset_async_callback(callback, INGEST_ERROR, result, panic_user_data.get())
        },
    );
}

/// Runs a bool-reporting mux call on a background task and reports its
/// outcome via `callback`; a panic in `work` reports false.
fn spawn_bool_async<W>(
    callback: extern "C" fn(bool, *const CResult, *mut std::ffi::c_void),
    user_data: *mut std::ffi::c_void,
    work: W,
) where
    W: Future<Output = ZerobusResult<()>> + Send + 'static,
{
    let panic_user_data = SendPtr::new(user_data);
    let user_data = SendPtr::new(user_data);
    spawn_with_panic_report(
        async move {
            let res = work.await;
            yield_before_callback().await;
            let (value, result) = match res {
                Ok(()) => (true, CResult::success()),
                Err(err) => (false, CResult::error(err)),
            };
            invoke_bool_async_callback(callback, value, result, user_data.get());
        },
        move |result| invoke_bool_async_callback(callback, false, result, panic_user_data.get()),
    );
}

/// Ingest a protobuf record on a background task and report its message ID
/// via `callback` (Beta).
///
/// All mux async calls return false on an argument error found before the call
/// returns (NULL pointer, bad length, bad UTF-8), and do not call back. A
/// record-type mismatch is reported through the callback.
/// A NULL callback is a non-retryable `ZEROBUS_ERROR_INVALID_POINTER` error.
/// If the call returns true, its callback runs once, possibly before return.
/// Set up `user_data` before calling and keep it valid until the callback ends.
/// The callback runs on a runtime thread. It must be thread-safe, return quickly,
/// and not unwind. Hand blocking work to another thread. It may call async mux
/// functions and `is_closed`. It may call `free` only after the call that
/// started it returns. The callback can run before that call returns, so to
/// free from the callback, have the calling thread signal that the call
/// returned, or free the mux on the calling thread instead. Its `result` and
/// error text are valid only during the callback; copy them to keep them. Do
/// not free the error text.
/// An ack callback may run before the ingest completion. Flush and close wait
/// for the ingest to queue, not for its completion callback. Keep a copy of
/// the record until completion reports success; failed ingests are not in the
/// unacknowledged snapshot. Before using a recovery snapshot, wait for every
/// pending ingest callback. Drop a kept copy on success; re-send it only on
/// failure.
///
/// Copies the record before returning. `callback` receives the message ID, or
/// -1 with the error, as `zerobus_multiplexed_stream_ingest_proto_record`
/// would return it; a failed ingest queued nothing. Records accepted before a
/// call to close or `get_unacked_records` (blocking or async) finish queuing
/// or fail before it proceeds. Flush also waits for them, with a timeout. A
/// closed or closing mux is reported through `callback`. `data` may be NULL
/// only when `data_len` is 0.
///
/// `_async` ingests have no back-pressure: each accepted call starts a task,
/// so limit how many are outstanding. See `CZerobusMultiplexedStream` for the
/// order of async calls and how a sub-stream at capacity delays later calls on
/// that sub-stream.
#[no_mangle]
pub extern "C" fn zerobus_multiplexed_stream_ingest_proto_record_async(
    mux: *mut CZerobusMultiplexedStream,
    data: *const u8,
    data_len: usize,
    callback: MessageIdAsyncCallback,
    user_data: *mut std::ffi::c_void,
    result: *mut CResult,
) -> bool {
    ffi_guard(result, false, move || {
        let Some(callback) = callback else {
            write_null_callback(result);
            return false;
        };
        if data.is_null() && data_len != 0 {
            write_error_code(
                result,
                "Invalid data pointer",
                false,
                ZEROBUS_ERROR_INVALID_POINTER,
            );
            return false;
        }
        let Ok(handle) = mux_handle(mux, result, false) else {
            return false;
        };
        let record = match unsafe { copy_bytes(data, data_len) } {
            Ok(bytes) => EncodedRecord::Proto(bytes),
            Err(e) => {
                write_error_code(result, e.0, false, e.1);
                return false;
            }
        };
        write_success_result(result);
        spawn_ingest_async(handle, IngestPayload::Record(record), callback, user_data);
        true
    })
}

/// Ingest a JSON record on a background task and report its message ID via
/// `callback` (Beta).
///
/// Same contract as `zerobus_multiplexed_stream_ingest_proto_record_async`.
#[no_mangle]
pub extern "C" fn zerobus_multiplexed_stream_ingest_json_record_async(
    mux: *mut CZerobusMultiplexedStream,
    json_data: *const c_char,
    callback: MessageIdAsyncCallback,
    user_data: *mut std::ffi::c_void,
    result: *mut CResult,
) -> bool {
    ffi_guard(result, false, move || {
        let Some(callback) = callback else {
            write_null_callback(result);
            return false;
        };
        let Ok(handle) = mux_handle(mux, result, false) else {
            return false;
        };
        let record = match unsafe { c_str_to_string(json_data) } {
            Ok(json) => EncodedRecord::Json(json),
            Err(e) => {
                write_error_code(result, e, false, input_error_code(json_data.is_null()));
                return false;
            }
        };
        write_success_result(result);
        spawn_ingest_async(handle, IngestPayload::Record(record), callback, user_data);
        true
    })
}

/// Ingest a batch of protobuf records on a background task and report its
/// message ID via `callback` (Beta).
///
/// Copies every record before returning. `callback` receives what
/// `zerobus_multiplexed_stream_ingest_proto_records` would return: the
/// batch's message ID, -2 with success for an empty batch (not a message ID),
/// or -1 with the error. Otherwise as
/// `zerobus_multiplexed_stream_ingest_proto_record_async`.
///
/// See `zerobus_multiplexed_stream_ingest_proto_record_async` for the
/// callback and lifetime rules.
#[no_mangle]
pub extern "C" fn zerobus_multiplexed_stream_ingest_proto_records_async(
    mux: *mut CZerobusMultiplexedStream,
    records: *const *const u8,
    record_lens: *const usize,
    num_records: usize,
    callback: MessageIdAsyncCallback,
    user_data: *mut std::ffi::c_void,
    result: *mut CResult,
) -> bool {
    ffi_guard(result, false, move || {
        let Some(callback) = callback else {
            write_null_callback(result);
            return false;
        };
        if num_records != 0 && (records.is_null() || record_lens.is_null()) {
            write_error_code(
                result,
                "Invalid records pointer",
                false,
                ZEROBUS_ERROR_INVALID_POINTER,
            );
            return false;
        }
        let Ok(handle) = mux_handle(mux, result, false) else {
            return false;
        };
        let batch = match unsafe { copy_proto_records(records, record_lens, num_records) } {
            Ok(batch) => batch,
            Err(e) => {
                write_error_code(result, e.0, false, e.1);
                return false;
            }
        };
        write_success_result(result);
        spawn_ingest_async(handle, IngestPayload::Batch(batch), callback, user_data);
        true
    })
}

/// Ingest a batch of JSON records on a background task and report its
/// message ID via `callback` (Beta).
///
/// Same contract as `zerobus_multiplexed_stream_ingest_proto_records_async`.
#[no_mangle]
pub extern "C" fn zerobus_multiplexed_stream_ingest_json_records_async(
    mux: *mut CZerobusMultiplexedStream,
    json_records: *const *const c_char,
    num_records: usize,
    callback: MessageIdAsyncCallback,
    user_data: *mut std::ffi::c_void,
    result: *mut CResult,
) -> bool {
    ffi_guard(result, false, move || {
        let Some(callback) = callback else {
            write_null_callback(result);
            return false;
        };
        if num_records != 0 && json_records.is_null() {
            write_error_code(
                result,
                "Invalid records pointer",
                false,
                ZEROBUS_ERROR_INVALID_POINTER,
            );
            return false;
        }
        let Ok(handle) = mux_handle(mux, result, false) else {
            return false;
        };
        let batch = match unsafe { copy_json_records(json_records, num_records) } {
            Ok(batch) => batch,
            Err(e) => {
                write_error_code(result, e.0, false, e.1);
                return false;
            }
        };
        write_success_result(result);
        spawn_ingest_async(handle, IngestPayload::Batch(batch), callback, user_data);
        true
    })
}

/// Wait for a message ID on a background task and report completion via
/// `callback` (Beta).
///
/// `callback` reports the same result, timeout, and errors as the blocking
/// `zerobus_multiplexed_stream_wait_for_message_id` call. The wait starts after
/// a close in progress finishes, then reports the result on the closed mux.
/// For high throughput, prefer one flush after an ingest loop over waiting on
/// every message ID. This wait is not ordered with async calls.
///
/// See `zerobus_multiplexed_stream_ingest_proto_record_async` for the
/// callback and lifetime rules.
#[no_mangle]
pub extern "C" fn zerobus_multiplexed_stream_wait_for_message_id_async(
    mux: *mut CZerobusMultiplexedStream,
    message_id: i64,
    callback: BoolAsyncCallback,
    user_data: *mut std::ffi::c_void,
    result: *mut CResult,
) -> bool {
    ffi_guard(result, false, move || {
        let Some(callback) = callback else {
            write_null_callback(result);
            return false;
        };
        let Ok(handle) = mux_handle(mux, result, false) else {
            return false;
        };
        let stream = Arc::clone(&handle.stream);
        write_success_result(result);
        spawn_bool_async(callback, user_data, async move {
            // Queues behind a close in progress, as the blocking wait does.
            stream
                .read_owned()
                .await
                .wait_for_message_id(MessageId::from_raw(message_id))
                .await
        });
        true
    })
}

/// Flush on a background task and report completion via `callback` (Beta).
///
/// Covers the same records as `zerobus_multiplexed_stream_flush`: every
/// blocking ingest that returned and every successful `_async` ingest called
/// before this call. Later ingests may also be covered. Its place in the async
/// call order is fixed before this call returns, unless a close is in progress,
/// and its `flush_timeout_ms` budget counts from this call; see
/// `CZerobusMultiplexedStream`. A flush timeout does not mean the records are
/// lost; recover them with `zerobus_multiplexed_stream_get_unacked_records`.
/// Like the blocking flush, it waits for a close in progress, then reports on
/// the closed mux.
///
/// See `zerobus_multiplexed_stream_ingest_proto_record_async` for the
/// callback and lifetime rules.
#[no_mangle]
pub extern "C" fn zerobus_multiplexed_stream_flush_async(
    mux: *mut CZerobusMultiplexedStream,
    callback: BoolAsyncCallback,
    user_data: *mut std::ffi::c_void,
    result: *mut CResult,
) -> bool {
    let started_at = Instant::now();
    ffi_guard(result, false, move || {
        let Some(callback) = callback else {
            write_null_callback(result);
            return false;
        };
        let Ok(handle) = mux_handle(mux, result, false) else {
            return false;
        };
        // Take the stream reference last. Do not read the handle after this.
        let stream = Arc::clone(&handle.stream);
        // Take the lane tickets before return. A close in progress holds the
        // write lock; then the task waits for it and reports on the closed mux.
        let ready = read_now(Arc::clone(&stream)).ok().map(|guard| {
            let tickets = mux_flush_tickets(&guard);
            (guard, tickets)
        });
        write_success_result(result);
        spawn_bool_async(callback, user_data, async move {
            let (guard, tickets) = match ready {
                Some(ready) => ready,
                None => {
                    let guard = stream.read_owned().await;
                    let tickets = mux_flush_tickets(&guard);
                    (guard, tickets)
                }
            };
            // The guard drops when this future ends, before the callback.
            flush_mux_ordered(&guard, started_at, tickets).await
        });
        true
    })
}

/// Flush and close every sub-stream on a background task and report
/// completion via `callback` (Beta).
///
/// Behaves like `zerobus_multiplexed_stream_close`, waiting for in-flight calls
/// and accepted `_async` ingests first. Close is not ordered with async calls.
/// The close starts when its background task runs, so right after this returns
/// `zerobus_multiplexed_stream_is_closed` can still be false, and calls made
/// then are accepted and covered by the close. Once the close has started,
/// `_async` ingests report an error by callback. Other calls wait for it and
/// report on the closed mux. The handle must still be released with
/// `zerobus_multiplexed_stream_free`, which may happen before `callback` runs.
///
/// See `zerobus_multiplexed_stream_ingest_proto_record_async` for the
/// callback and lifetime rules.
#[no_mangle]
pub extern "C" fn zerobus_multiplexed_stream_close_async(
    mux: *mut CZerobusMultiplexedStream,
    callback: BoolAsyncCallback,
    user_data: *mut std::ffi::c_void,
    result: *mut CResult,
) -> bool {
    ffi_guard(result, false, move || {
        let Some(callback) = callback else {
            write_null_callback(result);
            return false;
        };
        let Ok(handle) = mux_handle(mux, result, false) else {
            return false;
        };
        let stream = Arc::clone(&handle.stream);
        write_success_result(result);
        spawn_bool_async(callback, user_data, async move {
            stream.write_owned().await.close().await
        });
        true
    })
}

/// Close the mux on a background task and report every unacknowledged record
/// via `callback` (Beta).
///
/// Behaves like `zerobus_multiplexed_stream_get_unacked_records`. On success
/// the callback owns the array and frees it with `zerobus_free_record_array`.
/// On failure, the callback receives `(NULL, 0)`; there is nothing to free.
/// Like `zerobus_multiplexed_stream_close_async`, it starts when its
/// background task runs: calls made right after it returns can still be
/// accepted, and once it has started, `_async` ingests report an error and other
/// calls wait for it. This operation is not ordered with async calls.
///
/// See `zerobus_multiplexed_stream_ingest_proto_record_async` for the
/// callback and lifetime rules.
#[no_mangle]
pub extern "C" fn zerobus_multiplexed_stream_get_unacked_records_async(
    mux: *mut CZerobusMultiplexedStream,
    callback: RecordArrayAsyncCallback,
    user_data: *mut std::ffi::c_void,
    result: *mut CResult,
) -> bool {
    ffi_guard(result, false, move || {
        let Some(callback) = callback else {
            write_null_callback(result);
            return false;
        };
        let Ok(handle) = mux_handle(mux, result, false) else {
            return false;
        };
        let stream = Arc::clone(&handle.stream);
        let panic_user_data = SendPtr::new(user_data);
        let user_data = SendPtr::new(user_data);
        write_success_result(result);
        spawn_with_panic_report(
            async move {
                let res = async {
                    let mut mux = stream.write_owned().await;
                    Ok(mux.get_unacked_records().await?.collect::<Vec<_>>())
                }
                .await;
                yield_before_callback().await;
                let (records, result) = match res.and_then(encoded_records_to_c_array) {
                    Ok(records) => (records, CResult::success()),
                    Err(err) => (
                        CRecordArray {
                            records: ptr::null_mut(),
                            len: 0,
                        },
                        CResult::error(err),
                    ),
                };
                invoke_record_array_async_callback(callback, records, result, user_data.get());
            },
            move |result| {
                invoke_record_array_async_callback(
                    callback,
                    CRecordArray {
                        records: ptr::null_mut(),
                        len: 0,
                    },
                    result,
                    panic_user_data.get(),
                )
            },
        );
        true
    })
}

#[cfg(test)]
mod multiplexed_tests {
    //! FFI-layer tests: C argument checks, the ack bridge, and the ack gate.
    //! Create tests run against the mock server in
    //! `rust/tests/src/multiplexed_ffi_tests.rs`; the free-during-close and
    //! free-during-flush tests are here because they read `MuxHandle`
    //! internals.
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

    #[derive(Default)]
    struct CallbackProbe {
        results: std::sync::Mutex<Vec<(&'static str, (bool, bool, i32, String), (usize, usize))>>,
        frees: AtomicUsize,
        ack_frees: AtomicUsize,
    }

    extern "C" fn probe_free(data: *mut c_void) {
        let probe = unsafe { &*data.cast::<CallbackProbe>() };
        probe.frees.fetch_add(1, Ordering::SeqCst);
    }

    extern "C" fn probe_ack_free(data: *mut c_void) {
        let probe = unsafe { &*data.cast::<CallbackProbe>() };
        probe.ack_frees.fetch_add(1, Ordering::SeqCst);
    }

    extern "C" fn empty_idp(_: *mut c_void, _: *mut crate::CIdpToken) {}

    fn run_probe(data: *mut c_void) {
        let probe = unsafe { &*data.cast::<CallbackProbe>() };
        let mut results = Vec::new();
        macro_rules! check {
            ($name:literal, $call:expr) => {{
                let mut result = CResult::zeroed();
                let before = probe.frees.load(Ordering::SeqCst);
                let ack_before = probe.ack_frees.load(Ordering::SeqCst);
                let _ = $call(&mut result);
                let result = take_full(&mut result);
                let free_delta = (
                    probe.frees.load(Ordering::SeqCst) - before,
                    probe.ack_frees.load(Ordering::SeqCst) - ack_before,
                );
                results.push(($name, result, free_delta));
            }};
        }
        check!("zerobus_multiplexed_stream_ingest_proto_record", |r| {
            zerobus_multiplexed_stream_ingest_proto_record(ptr::null_mut(), ptr::null(), 0, r)
        });
        check!("zerobus_multiplexed_stream_ingest_json_record", |r| {
            zerobus_multiplexed_stream_ingest_json_record(ptr::null_mut(), ptr::null(), r)
        });
        check!("zerobus_multiplexed_stream_ingest_proto_records", |r| {
            zerobus_multiplexed_stream_ingest_proto_records(
                ptr::null_mut(),
                ptr::null(),
                ptr::null(),
                0,
                r,
            )
        });
        check!("zerobus_multiplexed_stream_ingest_json_records", |r| {
            zerobus_multiplexed_stream_ingest_json_records(ptr::null_mut(), ptr::null(), 0, r)
        });
        check!("zerobus_multiplexed_stream_wait_for_message_id", |r| {
            zerobus_multiplexed_stream_wait_for_message_id(ptr::null_mut(), 0, r)
        });
        check!("zerobus_multiplexed_stream_flush", |r| {
            zerobus_multiplexed_stream_flush(ptr::null_mut(), r)
        });
        check!("zerobus_multiplexed_stream_close", |r| {
            zerobus_multiplexed_stream_close(ptr::null_mut(), r)
        });
        check!("zerobus_multiplexed_stream_get_unacked_records", |r| {
            zerobus_multiplexed_stream_get_unacked_records(ptr::null_mut(), r)
        });
        check!("zerobus_sdk_create_stream", |r| {
            crate::zerobus_sdk_create_stream(
                ptr::null_mut(),
                ptr::null(),
                ptr::null(),
                0,
                ptr::null(),
                ptr::null(),
                ptr::null(),
                r,
            )
        });
        check!("zerobus_sdk_create_arrow_stream", |r| {
            crate::zerobus_sdk_create_arrow_stream(
                ptr::null_mut(),
                ptr::null(),
                ptr::null(),
                0,
                ptr::null(),
                ptr::null(),
                ptr::null(),
                r,
            )
        });
        check!("zerobus_sdk_recreate_stream", |r| {
            crate::zerobus_sdk_recreate_stream(ptr::null_mut(), ptr::null_mut(), r)
        });
        check!("zerobus_sdk_recreate_arrow_stream", |r| {
            crate::zerobus_sdk_recreate_arrow_stream(ptr::null_mut(), ptr::null_mut(), r)
        });
        check!("zerobus_sdk_recreate_arrow_stream_with_copy", |r| {
            crate::zerobus_sdk_recreate_arrow_stream_with_copy(ptr::null_mut(), ptr::null_mut(), r)
        });
        #[cfg(feature = "pat-auth")]
        check!("zerobus_sdk_create_stream_with_pat", |r| {
            crate::zerobus_sdk_create_stream_with_pat(
                ptr::null_mut(),
                ptr::null(),
                ptr::null(),
                0,
                ptr::null(),
                ptr::null(),
                r,
            )
        });
        #[cfg(feature = "eos")]
        check!("zerobus_sdk_create_persistent_stream", |r| {
            crate::zerobus_sdk_create_persistent_stream(
                ptr::null_mut(),
                ptr::null(),
                ptr::null(),
                0,
                ptr::null(),
                ptr::null(),
                ptr::null(),
                ptr::null(),
                r,
            )
        });
        let mut auth: CStreamAuth = unsafe { std::mem::zeroed() };
        auth.struct_size = std::mem::size_of::<CStreamAuth>();
        auth.user_data = data;
        auth.free_user_data = Some(probe_free);
        check!("zerobus_sdk_create_stream_with_auth", |r| {
            crate::zerobus_sdk_create_stream_with_auth(
                ptr::null_mut(),
                ptr::null(),
                ptr::null(),
                0,
                &auth,
                ptr::null(),
                r,
            )
        });
        check!("zerobus_sdk_create_arrow_stream_with_auth", |r| {
            crate::zerobus_sdk_create_arrow_stream_with_auth(
                ptr::null_mut(),
                ptr::null(),
                ptr::null(),
                0,
                &auth,
                ptr::null(),
                r,
            )
        });
        #[cfg(feature = "eos")]
        check!("zerobus_sdk_create_persistent_stream_with_auth", |r| {
            crate::zerobus_sdk_create_persistent_stream_with_auth(
                ptr::null_mut(),
                ptr::null(),
                ptr::null(),
                0,
                &auth,
                ptr::null(),
                ptr::null(),
                r,
            )
        });
        #[cfg(feature = "avro")]
        check!("zerobus_sdk_create_avro_stream_with_auth", |r| {
            crate::zerobus_sdk_create_avro_stream_with_auth(
                ptr::null_mut(),
                ptr::null(),
                ptr::null(),
                &auth,
                ptr::null(),
                r,
            )
        });
        check!("zerobus_sdk_create_multiplexed_stream", |r| {
            zerobus_sdk_create_multiplexed_stream(
                ptr::null_mut(),
                ptr::null(),
                ptr::null(),
                0,
                &auth,
                1,
                ptr::null(),
                None,
                None,
                data,
                Some(probe_ack_free),
                r,
            )
        });
        check!("zerobus_sdk_create_stream_with_headers_provider", |r| {
            crate::zerobus_sdk_create_stream_with_headers_provider(
                ptr::null_mut(),
                ptr::null(),
                ptr::null(),
                0,
                empty_headers,
                data,
                Some(probe_free),
                ptr::null(),
                r,
            )
        });
        check!(
            "zerobus_sdk_create_arrow_stream_with_headers_provider",
            |r| crate::zerobus_sdk_create_arrow_stream_with_headers_provider(
                ptr::null_mut(),
                ptr::null(),
                ptr::null(),
                0,
                empty_headers,
                data,
                Some(probe_free),
                ptr::null(),
                r
            )
        );
        #[cfg(feature = "eos")]
        check!(
            "zerobus_sdk_create_persistent_stream_with_headers_provider",
            |r| crate::zerobus_sdk_create_persistent_stream_with_headers_provider(
                ptr::null_mut(),
                ptr::null(),
                ptr::null(),
                0,
                empty_headers,
                data,
                Some(probe_free),
                ptr::null(),
                ptr::null(),
                r
            )
        );
        check!("zerobus_sdk_create_stream_with_federated_token", |r| {
            crate::zerobus_sdk_create_stream_with_federated_token(
                ptr::null_mut(),
                ptr::null(),
                ptr::null(),
                0,
                empty_idp,
                data,
                Some(probe_free),
                ptr::null(),
                ptr::null(),
                ptr::null(),
                r,
            )
        });
        check!(
            "zerobus_sdk_create_arrow_stream_with_federated_token",
            |r| crate::zerobus_sdk_create_arrow_stream_with_federated_token(
                ptr::null_mut(),
                ptr::null(),
                ptr::null(),
                0,
                empty_idp,
                data,
                Some(probe_free),
                ptr::null(),
                ptr::null(),
                ptr::null(),
                r
            )
        );
        *probe.results.lock().unwrap() = results;
    }

    fn run_one_probe(data: *mut c_void) {
        let probe = unsafe { &*data.cast::<CallbackProbe>() };
        let mut result = CResult::zeroed();
        let before = probe.frees.load(Ordering::SeqCst);
        let ack_before = probe.ack_frees.load(Ordering::SeqCst);
        let _ = zerobus_multiplexed_stream_flush(ptr::null_mut(), &mut result);
        probe.results.lock().unwrap().push((
            "zerobus_multiplexed_stream_flush",
            take_full(&mut result),
            (
                probe.frees.load(Ordering::SeqCst) - before,
                probe.ack_frees.load(Ordering::SeqCst) - ack_before,
            ),
        ));
    }

    extern "C" fn probe_ack(_: i64, data: *mut c_void) {
        run_probe(data);
    }
    extern "C" fn probe_error(_: i64, _: *const c_char, data: *mut c_void) {
        run_one_probe(data);
    }
    extern "C" fn probe_headers(data: *mut c_void, out: *mut CHeaders) {
        run_one_probe(data);
        empty_headers(data, out);
    }
    extern "C" fn probe_owned(
        _: *mut CZerobusMultiplexedStream,
        _: *const CResult,
        data: *mut c_void,
    ) {
        run_one_probe(data);
    }
    extern "C" fn probe_offset(_: i64, _: *const CResult, data: *mut c_void) {
        run_one_probe(data);
    }
    extern "C" fn probe_bool(_: bool, _: *const CResult, data: *mut c_void) {
        run_one_probe(data);
    }
    extern "C" fn probe_records(_: CRecordArray, _: *const CResult, data: *mut c_void) {
        run_one_probe(data);
    }
    extern "C" fn probe_batches(_: crate::CArrowBatchArray, _: *const CResult, data: *mut c_void) {
        run_one_probe(data);
    }

    extern "C" fn unscoped_free(data: *mut c_void) {
        let observed = unsafe { &*data.cast::<std::sync::atomic::AtomicI32>() };
        let mut result = CResult::zeroed();
        crate::zerobus_sdk_create_stream(
            ptr::null_mut(),
            ptr::null(),
            ptr::null(),
            0,
            ptr::null(),
            ptr::null(),
            ptr::null(),
            &mut result,
        );
        observed.store(take_full(&mut result).2, Ordering::SeqCst);
    }

    extern "C" fn unscoped_idp(data: *mut c_void, out: *mut crate::CIdpToken) {
        unscoped_free(data);
        unsafe {
            (*out).token = crate::zerobus_alloc_cstring(b"token".as_ptr(), 5);
        }
    }

    #[test]
    fn idp_and_free_callbacks_do_not_set_the_scope() {
        let observed = std::sync::atomic::AtomicI32::new(0);
        let data = (&observed as *const _ as *mut std::sync::atomic::AtomicI32).cast();
        let supplier = crate::federated::CallbackIdpTokenSupplier::new(
            unscoped_idp,
            data,
            Some(unscoped_free),
        );
        assert_eq!(supplier.get_token().unwrap(), "token");
        assert_eq!(
            observed.swap(0, Ordering::SeqCst),
            ZEROBUS_ERROR_INVALID_POINTER
        );
        drop(supplier);
        assert_eq!(
            observed.load(Ordering::SeqCst),
            ZEROBUS_ERROR_INVALID_POINTER
        );
    }

    #[test]
    fn callback_scope_restores_nested_state() {
        let mut result = CResult::zeroed();
        {
            let _outer = FfiCallbackScope::enter();
            {
                let _inner = FfiCallbackScope::enter();
                assert!(blocking_call_in_ffi_callback(&mut result));
                take_full(&mut result);
            }
            assert!(blocking_call_in_ffi_callback(&mut result));
            assert_eq!(
                take_full(&mut result),
                (
                    false,
                    false,
                    ZEROBUS_ERROR_BLOCKING_IN_ACK_CALLBACK,
                    "Synchronous stream creates and recreates, and blocking multiplexed \
                     stream calls, cannot run inside an ack callback, the mux headers \
                     provider callback, or an async completion callback"
                        .to_string()
                )
            );
        }
        assert!(!blocking_call_in_ffi_callback(&mut result));
    }

    #[cfg(not(feature = "pat-auth"))]
    #[test]
    fn mux_pat_requires_feature() {
        let probe = CallbackProbe::default();
        let data = (&probe as *const CallbackProbe).cast_mut().cast();
        let mut auth: CStreamAuth = unsafe { std::mem::zeroed() };
        auth.struct_size = std::mem::size_of::<CStreamAuth>();
        auth.kind = CStreamAuthKind(3);
        auth.user_data = data;
        auth.free_user_data = Some(probe_free);
        let expect_rejected = |result: &mut CResult| {
            let (success, retryable, code, message) = take_full(result);
            assert!(!success && !retryable);
            assert_eq!(code, ZEROBUS_ERROR_INVALID_ARGUMENT);
            assert_eq!(
                message,
                "PAT auth for multiplexed streams requires the pat-auth feature"
            );
        };
        let mut result = CResult::zeroed();
        let mux = zerobus_sdk_create_multiplexed_stream(
            ptr::null_mut(),
            ptr::null(),
            ptr::null(),
            0,
            &auth,
            1,
            ptr::null(),
            None,
            None,
            data,
            Some(probe_ack_free),
            &mut result,
        );
        assert!(mux.is_null());
        expect_rejected(&mut result);
        assert_eq!(probe.frees.load(Ordering::SeqCst), 1);
        assert_eq!(probe.ack_frees.load(Ordering::SeqCst), 1);

        let accepted = zerobus_sdk_create_multiplexed_stream_async(
            ptr::null_mut(),
            ptr::null(),
            ptr::null(),
            0,
            &auth,
            1,
            ptr::null(),
            None,
            None,
            data,
            Some(probe_ack_free),
            Some(probe_owned),
            data,
            &mut result,
        );
        assert!(!accepted);
        expect_rejected(&mut result);
        assert_eq!(probe.frees.load(Ordering::SeqCst), 2);
        assert_eq!(probe.ack_frees.load(Ordering::SeqCst), 2);
        assert!(probe.results.lock().unwrap().is_empty());
    }

    fn assert_one_blocking_call_from_callback(what: &str, invoke: impl FnOnce(*mut c_void)) {
        let probe = CallbackProbe::default();
        let data = (&probe as *const CallbackProbe).cast_mut().cast();
        invoke(data);
        let results = probe.results.lock().unwrap();
        assert_eq!(results.len(), 1, "{what}: one blocking call");
        let (name, (success, retryable, code, message), free_delta) = &results[0];
        assert_eq!(*name, "zerobus_multiplexed_stream_flush", "{what}");
        assert!(!success && !retryable, "{what}: {message}");
        assert_eq!(*code, ZEROBUS_ERROR_BLOCKING_IN_ACK_CALLBACK, "{what}");
        assert_eq!(message, BLOCKING_IN_CALLBACK_MESSAGE, "{what}");
        assert_eq!(*free_delta, (0, 0), "{what}");
    }

    #[test]
    fn covered_callbacks_reject_blocking_calls_and_release_owners() {
        let probe = CallbackProbe::default();
        let data = (&probe as *const CallbackProbe).cast_mut().cast();
        let mut bridge = MultiplexedCallbackAckCallback::new(Some(probe_ack), None, data, None);
        bridge.init_lanes(1);
        bridge.on_ack(MessageId::from_raw(0));

        let results = probe.results.lock().unwrap();
        let mut expected_names = vec![
            "zerobus_multiplexed_stream_ingest_proto_record",
            "zerobus_multiplexed_stream_ingest_json_record",
            "zerobus_multiplexed_stream_ingest_proto_records",
            "zerobus_multiplexed_stream_ingest_json_records",
            "zerobus_multiplexed_stream_wait_for_message_id",
            "zerobus_multiplexed_stream_flush",
            "zerobus_multiplexed_stream_close",
            "zerobus_multiplexed_stream_get_unacked_records",
            "zerobus_sdk_create_stream",
            "zerobus_sdk_create_arrow_stream",
            "zerobus_sdk_recreate_stream",
            "zerobus_sdk_recreate_arrow_stream",
            "zerobus_sdk_recreate_arrow_stream_with_copy",
        ];
        #[cfg(feature = "pat-auth")]
        expected_names.push("zerobus_sdk_create_stream_with_pat");
        #[cfg(feature = "eos")]
        expected_names.push("zerobus_sdk_create_persistent_stream");
        expected_names.extend([
            "zerobus_sdk_create_stream_with_auth",
            "zerobus_sdk_create_arrow_stream_with_auth",
        ]);
        #[cfg(feature = "eos")]
        expected_names.push("zerobus_sdk_create_persistent_stream_with_auth");
        #[cfg(feature = "avro")]
        expected_names.push("zerobus_sdk_create_avro_stream_with_auth");
        expected_names.extend([
            "zerobus_sdk_create_multiplexed_stream",
            "zerobus_sdk_create_stream_with_headers_provider",
            "zerobus_sdk_create_arrow_stream_with_headers_provider",
        ]);
        #[cfg(feature = "eos")]
        expected_names.push("zerobus_sdk_create_persistent_stream_with_headers_provider");
        expected_names.extend([
            "zerobus_sdk_create_stream_with_federated_token",
            "zerobus_sdk_create_arrow_stream_with_federated_token",
        ]);
        let names: Vec<_> = results.iter().map(|(name, _, _)| *name).collect();
        assert_eq!(names, expected_names, "each named entry point runs once");
        for (name, (success, retryable, code, message), free_delta) in results.iter() {
            assert!(!success && !retryable, "{name}: {message}");
            assert_eq!(*code, ZEROBUS_ERROR_BLOCKING_IN_ACK_CALLBACK, "{name}");
            assert_eq!(message, BLOCKING_IN_CALLBACK_MESSAGE, "{name}");
            let expected_free_delta = match *name {
                "zerobus_sdk_create_stream_with_auth"
                | "zerobus_sdk_create_arrow_stream_with_auth"
                | "zerobus_sdk_create_persistent_stream_with_auth"
                | "zerobus_sdk_create_avro_stream_with_auth"
                | "zerobus_sdk_create_stream_with_headers_provider"
                | "zerobus_sdk_create_arrow_stream_with_headers_provider"
                | "zerobus_sdk_create_persistent_stream_with_headers_provider"
                | "zerobus_sdk_create_stream_with_federated_token"
                | "zerobus_sdk_create_arrow_stream_with_federated_token" => (1, 0),
                "zerobus_sdk_create_multiplexed_stream" => (1, 1),
                _ => (0, 0),
            };
            assert_eq!(
                *free_delta, expected_free_delta,
                "{name}: owners are released"
            );
        }
        assert_eq!(probe.ack_frees.load(Ordering::SeqCst), 1);
        drop(results);

        assert_one_blocking_call_from_callback("mux on_error", |data| {
            let mut bridge =
                MultiplexedCallbackAckCallback::new(Some(probe_ack), Some(probe_error), data, None);
            bridge.init_lanes(1);
            bridge.on_error(MessageId::from_raw(0), "test");
        });
        assert_one_blocking_call_from_callback("mux headers", |data| {
            let provider = CallbackHeadersProvider::new_for_multiplexed(probe_headers, data, None);
            use databricks_zerobus_ingest_sdk::HeadersProvider;
            assert!(RUNTIME.block_on(provider.get_headers()).is_ok());
        });
        assert_one_blocking_call_from_callback("owned async completion", |data| {
            invoke_owned_async_callback(
                "test",
                probe_owned,
                ptr::null_mut(),
                CResult::success(),
                data,
            );
        });
        assert_one_blocking_call_from_callback("offset async completion", |data| {
            invoke_offset_async_callback(probe_offset, 0, CResult::success(), data);
        });
        assert_one_blocking_call_from_callback("bool async completion", |data| {
            invoke_bool_async_callback(probe_bool, false, CResult::success(), data);
        });
        assert_one_blocking_call_from_callback("record array async completion", |data| {
            invoke_record_array_async_callback(
                probe_records,
                CRecordArray {
                    records: ptr::null_mut(),
                    len: 0,
                },
                CResult::success(),
                data,
            );
        });
        assert_one_blocking_call_from_callback("Arrow batch async completion", |data| {
            crate::arrow::invoke_batch_array_async_callback(
                probe_batches,
                Vec::new(),
                CResult::success(),
                data,
            );
        });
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

    use zerobus_test_support::grpc::{
        start_mock_server, MockResponse, MockResponseGate, MockZerobusServer,
    };

    /// Opens a one-lane JSON mux without recovery on a mock server that plays
    /// `responses` after the create response.
    fn open_one_lane_mux(
        table: &str,
        responses: Vec<MockResponse>,
    ) -> (
        tokio::runtime::Runtime,
        MockZerobusServer,
        *mut CZerobusSdk,
        *mut CZerobusMultiplexedStream,
    ) {
        open_one_lane_mux_with(
            table,
            responses,
            600_000,
            1,
            (None, None),
            ptr::null_mut(),
            None,
        )
    }

    type AckOnAck = extern "C" fn(i64, *mut std::ffi::c_void);
    type AckOnError = extern "C" fn(i64, *const std::ffi::c_char, *mut std::ffi::c_void);
    type FreeAckUserData = extern "C" fn(*mut std::ffi::c_void);

    /// `open_one_lane_mux` with a flush budget and optional mux ack hooks.
    fn open_one_lane_mux_with(
        table: &str,
        responses: Vec<MockResponse>,
        flush_timeout_ms: u64,
        max_inflight_requests: usize,
        ack_hooks: (Option<AckOnAck>, Option<AckOnError>),
        ack_user_data: *mut std::ffi::c_void,
        free_ack_user_data: Option<FreeAckUserData>,
    ) -> (
        tokio::runtime::Runtime,
        MockZerobusServer,
        *mut CZerobusSdk,
        *mut CZerobusMultiplexedStream,
    ) {
        open_mux_with(
            table,
            responses,
            flush_timeout_ms,
            (max_inflight_requests, 1),
            ack_hooks,
            ack_user_data,
            free_ack_user_data,
        )
    }

    fn open_mux_with(
        table: &str,
        responses: Vec<MockResponse>,
        flush_timeout_ms: u64,
        (max_inflight_requests, stream_count): (usize, usize),
        (ack_on_ack, ack_on_error): (Option<AckOnAck>, Option<AckOnError>),
        ack_user_data: *mut std::ffi::c_void,
        free_ack_user_data: Option<FreeAckUserData>,
    ) -> (
        tokio::runtime::Runtime,
        MockZerobusServer,
        *mut CZerobusSdk,
        *mut CZerobusMultiplexedStream,
    ) {
        let server_runtime = tokio::runtime::Runtime::new().unwrap();
        let (server, endpoint) = server_runtime.block_on(start_mock_server()).unwrap();
        let mut script = vec![MockResponse::CreateStream {
            stream_id: format!("{table}.stream"),
            delay_ms: 0,
        }];
        script.extend(responses);
        server_runtime.block_on(server.inject_responses(table, script));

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
        options.flush_timeout_ms = flush_timeout_ms;
        options.max_inflight_requests = max_inflight_requests as u64;
        let table = std::ffi::CString::new(table).unwrap();
        let mux = crate::zerobus_sdk_create_multiplexed_stream(
            sdk,
            table.as_ptr(),
            ptr::null(),
            0,
            &auth,
            stream_count,
            &options,
            ack_on_ack,
            ack_on_error,
            ack_user_data,
            free_ack_user_data,
            &mut result,
        );
        assert!(result.success && !mux.is_null());
        (server_runtime, server, sdk, mux)
    }

    /// Frees `mux` while a blocking call is inside its wait. The docs do not
    /// support this; it is a memory-safety check that the call keeps the mux
    /// alive until it returns.
    fn free_while_call_waits(
        mux: *mut CZerobusMultiplexedStream,
    ) -> std::sync::Weak<RwLock<MultiplexedStream>> {
        free_while_call_waits_holding(mux, 0)
    }

    /// Like `free_while_call_waits`, while the test holds `held` mux
    /// references of its own.
    fn free_while_call_waits_holding(
        mux: *mut CZerobusMultiplexedStream,
        held: usize,
    ) -> std::sync::Weak<RwLock<MultiplexedStream>> {
        let handle = unsafe { &*(mux as *const MuxHandle) };
        assert_eq!(
            Arc::strong_count(&handle.stream),
            2 + held,
            "the call must hold a mux Arc before it waits"
        );
        let stream_weak = Arc::downgrade(&handle.stream);
        crate::zerobus_multiplexed_stream_free(mux);
        assert_eq!(
            stream_weak.strong_count(),
            1 + held,
            "the call keeps the mux alive"
        );
        stream_weak
    }

    #[test]
    fn free_during_blocking_close_keeps_mux_state_alive() {
        let (_server_runtime, _server, sdk, mux) = open_one_lane_mux("ffi.mux.close_free", vec![]);
        // Hold the mux write lock, so close blocks before it starts.
        let handle = unsafe { &*(mux as *const MuxHandle) };
        let write_guard = Arc::clone(&handle.stream)
            .try_write_owned()
            .expect("no call holds the mux");
        let close_mux = mux as usize;
        let close_thread = std::thread::spawn(move || {
            let mut result = CResult::success();
            let closed = close(close_mux as *mut CZerobusMultiplexedStream, &mut result);
            (closed, take_full(&mut result))
        });
        // The handle, the write guard, and close's clone.
        let deadline = Instant::now() + Duration::from_secs(120);
        while Arc::strong_count(&handle.stream) != 3 {
            assert!(Instant::now() < deadline, "close did not take its mux Arc");
            std::thread::yield_now();
        }
        let stream_weak = free_while_call_waits_holding(mux, 1);
        drop(write_guard);
        let (closed, (success, _, code, message)) = close_thread.join().unwrap();
        assert!(closed && success, "close failed: {message}");
        assert_eq!(code, ZEROBUS_ERROR_NONE);
        assert_eq!(stream_weak.strong_count(), 0, "close released its mux Arc");
        crate::zerobus_sdk_free(sdk);
    }

    #[test]
    fn free_during_blocking_flush_keeps_mux_state_alive() {
        let ack_gate = Arc::new(MockResponseGate::new());
        let (server_runtime, _server, sdk, mux) = open_one_lane_mux(
            "ffi.mux.flush_free",
            vec![MockResponse::GatedRecordAck {
                ack_up_to_offset: 0,
                gate: Arc::clone(&ack_gate),
            }],
        );
        let mut result = CResult::success();
        let json = std::ffi::CString::new("{}").unwrap();
        zerobus_multiplexed_stream_ingest_json_record(mux, json.as_ptr(), &mut result);
        assert!(result.success);
        server_runtime.block_on(async {
            tokio::time::timeout(Duration::from_secs(120), ack_gate.wait_until_entered())
                .await
                .expect("ack must reach the mock gate");
        });

        let flush_mux = mux as usize;
        let flush_thread = std::thread::spawn(move || {
            let mut result = CResult::success();
            let flushed = zerobus_multiplexed_stream_flush(
                flush_mux as *mut CZerobusMultiplexedStream,
                &mut result,
            );
            (flushed, take_full(&mut result))
        });
        // Flush holds the read lock only after it has taken its reference, and
        // it holds it while the mock keeps the ack.
        let handle = unsafe { &*(mux as *const MuxHandle) };
        let deadline = Instant::now() + Duration::from_secs(120);
        while handle.stream.try_write().is_ok() {
            assert!(Instant::now() < deadline, "flush did not start its wait");
            std::thread::yield_now();
        }
        let stream_weak = free_while_call_waits(mux);
        ack_gate.release();
        let (flushed, (success, _, code, message)) = flush_thread.join().unwrap();
        assert!(flushed && success, "flush failed: {message}");
        assert_eq!(code, ZEROBUS_ERROR_NONE);
        assert_eq!(stream_weak.strong_count(), 0, "flush released its mux Arc");
        crate::zerobus_sdk_free(sdk);
    }

    static PANIC_AUTH_FREES: AtomicUsize = AtomicUsize::new(0);
    static PANIC_ACK_FREES: AtomicUsize = AtomicUsize::new(0);

    extern "C" fn count_panic_auth_free(_user_data: *mut c_void) {
        PANIC_AUTH_FREES.fetch_add(1, Ordering::SeqCst);
    }

    extern "C" fn count_panic_ack_free(_user_data: *mut c_void) {
        PANIC_ACK_FREES.fetch_add(1, Ordering::SeqCst);
    }

    /// `(mux_is_null, success, retryable, error_code, message)`.
    type PanicOutcome = (bool, bool, bool, i32, String);

    extern "C" fn send_panic_outcome(
        mux: *mut CZerobusMultiplexedStream,
        result: *const CResult,
        user_data: *mut c_void,
    ) {
        // The callback owns the boxed sender, so it never touches memory the
        // test thread dropped after giving up on the receive.
        let sender = unsafe { Box::from_raw(user_data as *mut mpsc::Sender<PanicOutcome>) };
        let result = unsafe { &*result };
        let message = if result.error_message.is_null() {
            String::new()
        } else {
            unsafe { CStr::from_ptr(result.error_message) }
                .to_string_lossy()
                .into_owned()
        };
        let _ = sender.send((
            mux.is_null(),
            result.success,
            result.is_retryable,
            result.error_code,
            message,
        ));
        if !mux.is_null() {
            zerobus_multiplexed_stream_free(mux);
        }
    }

    /// A panic inside the async create task must not leave the completion
    /// callback unsignaled: the panic guard reports a non-retryable
    /// `ZEROBUS_ERROR_PANIC` failure with a NULL handle, and both FFI-owned
    /// free hooks run exactly once. The create for the hook's table name
    /// panics at the top of `build_mux_from_parts`, before any connect; no
    /// other test uses that name.
    #[test]
    fn async_create_calls_back_on_task_panic() {
        let endpoint = std::ffi::CString::new("http://127.0.0.1:1").unwrap();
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
        auth.free_user_data = Some(count_panic_auth_free);
        let mut options = crate::common::default_stream_configuration_options();
        options.record_type = ZEROBUS_RECORD_TYPE_JSON;
        let table = std::ffi::CString::new("panic.test.create").unwrap();
        let (sender, receiver) = mpsc::channel::<PanicOutcome>();
        let callback_user_data = Box::into_raw(Box::new(sender)) as *mut c_void;

        let started = zerobus_sdk_create_multiplexed_stream_async(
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
            Some(count_panic_ack_free),
            Some(send_panic_outcome),
            callback_user_data,
            &mut result,
        );
        let (success, _, code, message) = take_full(&mut result);
        assert!(started && success, "create must be scheduled: {message}");
        assert_eq!(code, ZEROBUS_ERROR_NONE);

        let (mux_is_null, success, retryable, code, message) = receiver
            .recv_timeout(Duration::from_secs(120))
            .expect("callback must run despite the create task panicking");
        assert!(mux_is_null && !success && !retryable, "{message}");
        assert_eq!(code, ZEROBUS_ERROR_PANIC);
        assert!(
            message.contains("test-injected async create panic"),
            "{message}"
        );
        assert_eq!(PANIC_AUTH_FREES.load(Ordering::SeqCst), 1);
        assert_eq!(PANIC_ACK_FREES.load(Ordering::SeqCst), 1);
        crate::zerobus_sdk_free(sdk);
    }

    extern "C" fn notify_acked(id: i64, user_data: *mut c_void) {
        let sender = unsafe { &*user_data.cast::<mpsc::Sender<i64>>() };
        let _ = sender.send(id);
    }

    extern "C" fn free_ack_sender(user_data: *mut c_void) {
        drop(unsafe { Box::from_raw(user_data.cast::<mpsc::Sender<i64>>()) });
    }

    /// Ingests `{}` with `_async`. After an expired flush this proves no turn
    /// waiter stays queued. Returns the message ID once the callback succeeds.
    fn ingest_json_async_ok(mux: *mut CZerobusMultiplexedStream) -> i64 {
        let json = std::ffi::CString::new("{}").unwrap();
        let (tx, rx) = mpsc::channel::<(i64, bool)>();
        let mut result = CResult::success();
        assert!(zerobus_multiplexed_stream_ingest_json_record_async(
            mux,
            json.as_ptr(),
            Some(ordered_ingest_done),
            Box::into_raw(Box::new(tx)).cast(),
            &mut result,
        ));
        let (id, ok) = rx
            .recv_timeout(Duration::from_secs(120))
            .expect("ingest callback");
        assert!(ok);
        id
    }

    #[test]
    fn blocking_flush_turn_timeout_does_not_poison_later_calls() {
        let responses = vec![MockResponse::RecordAck {
            ack_up_to_offset: 0,
            delay_ms: 0,
        }];
        let (ack_tx, ack_rx) = mpsc::channel::<i64>();
        let (_runtime, _server, sdk, mux) = open_one_lane_mux_with(
            "ffi.mux.flush_timeout_sync",
            responses,
            0,
            1,
            (Some(notify_acked), None),
            Box::into_raw(Box::new(ack_tx)).cast(),
            Some(free_ack_sender),
        );
        let handle = unsafe { &*(mux as *const MuxHandle) };
        let guard = read_now(Arc::clone(&handle.stream)).unwrap();
        let held = RUNTIME.block_on(mux_ingest_ticket(&guard).1.wait());

        let mut result = CResult::success();
        assert!(!zerobus_multiplexed_stream_flush(mux, &mut result));
        assert!(!result.success);
        assert!(result.is_retryable);
        assert_eq!(result.error_code, ZEROBUS_ERROR_STREAM_CLOSED);
        assert_eq!(result.grpc_code, tonic::Code::DeadlineExceeded as i32);
        assert!(take_full(&mut result).3.contains("Flush timed out"));

        drop(held);
        drop(guard);
        let id = ingest_json_async_ok(mux);
        assert_eq!(
            ack_rx
                .recv_timeout(Duration::from_secs(120))
                .expect("ack callback"),
            id
        );
        zerobus_multiplexed_stream_free(mux);
        crate::zerobus_sdk_free(sdk);
    }

    extern "C" fn flush_timeout_done(
        value: bool,
        result: *const CResult,
        user_data: *mut std::ffi::c_void,
    ) {
        let sender =
            unsafe { Box::from_raw(user_data.cast::<mpsc::Sender<(bool, bool, bool, i32)>>()) };
        let result = unsafe { &*result };
        let _ = sender.send((
            value,
            result.success,
            result.is_retryable,
            result.error_code,
        ));
    }

    #[test]
    fn async_flush_turn_timeout_does_not_poison_later_calls() {
        let responses = vec![MockResponse::RecordAck {
            ack_up_to_offset: 0,
            delay_ms: 0,
        }];
        let (ack_tx, ack_rx) = mpsc::channel::<i64>();
        let (_runtime, _server, sdk, mux) = open_one_lane_mux_with(
            "ffi.mux.flush_timeout_async",
            responses,
            0,
            1,
            (Some(notify_acked), None),
            Box::into_raw(Box::new(ack_tx)).cast(),
            Some(free_ack_sender),
        );
        let handle = unsafe { &*(mux as *const MuxHandle) };
        let guard = read_now(Arc::clone(&handle.stream)).unwrap();
        let held = RUNTIME.block_on(mux_ingest_ticket(&guard).1.wait());
        let (tx, rx) = mpsc::channel::<(bool, bool, bool, i32)>();
        let mut result = CResult::success();
        assert!(zerobus_multiplexed_stream_flush_async(
            mux,
            Some(flush_timeout_done),
            Box::into_raw(Box::new(tx)).cast(),
            &mut result,
        ));
        assert!(result.success);
        let (value, success, retryable, error_code) = rx
            .recv_timeout(Duration::from_secs(120))
            .expect("flush callback must run");
        assert!(!value && !success && retryable);
        assert_eq!(error_code, ZEROBUS_ERROR_STREAM_CLOSED);

        drop(held);
        drop(guard);
        let id = ingest_json_async_ok(mux);
        assert_eq!(
            ack_rx
                .recv_timeout(Duration::from_secs(120))
                .expect("ack callback"),
            id
        );
        zerobus_multiplexed_stream_free(mux);
        crate::zerobus_sdk_free(sdk);
    }

    extern "C" fn pending_record_failed(
        _message_id: i64,
        _error_message: *const std::ffi::c_char,
        user_data: *mut std::ffi::c_void,
    ) {
        let sender = unsafe { &*user_data.cast::<std::sync::mpsc::Sender<()>>() };
        let _ = sender.send(());
    }

    extern "C" fn free_pending_record_failed(user_data: *mut std::ffi::c_void) {
        drop(unsafe { Box::from_raw(user_data.cast::<std::sync::mpsc::Sender<()>>()) });
    }

    // The terminal lane is observed only through its ack error callback, which runs after
    // the lane stores its cause. No mux call runs before the expired flush.
    #[test]
    fn ordered_flush_turn_expiry_reports_terminal_lane_error_in_ffi_result() {
        let gate = Arc::new(MockResponseGate::new());
        let (failed_tx, failed_rx) = mpsc::channel::<()>();
        // A zero budget expires while the turn below stays held.
        let (runtime, _server, sdk, mux) = open_one_lane_mux_with(
            "ffi.mux.flush_terminal",
            vec![MockResponse::GatedError {
                status: tonic::Status::permission_denied("denied"),
                gate: Arc::clone(&gate),
                sent: Arc::new(tokio::sync::Notify::new()),
            }],
            0,
            1,
            (None, Some(pending_record_failed)),
            Box::into_raw(Box::new(failed_tx)).cast(),
            Some(free_pending_record_failed),
        );
        let handle = unsafe { &*(mux as *const MuxHandle) };
        let guard = read_now(Arc::clone(&handle.stream)).unwrap();
        let json = std::ffi::CString::new("{}").unwrap();
        let mut ingest_result = CResult::success();
        zerobus_multiplexed_stream_ingest_json_record(mux, json.as_ptr(), &mut ingest_result);
        assert!(ingest_result.success);
        runtime.block_on(async {
            tokio::time::timeout(Duration::from_secs(120), gate.wait_until_entered())
                .await
                .expect("terminal response must reach the mock gate");
        });
        let held = RUNTIME.block_on(mux_ingest_ticket(&guard).1.wait());
        gate.release();
        failed_rx
            .recv_timeout(Duration::from_secs(120))
            .expect("pending record must fail through its ack error callback");

        let mut result = CResult::success();
        assert!(!zerobus_multiplexed_stream_flush(mux, &mut result));
        assert!(!result.success);
        assert!(!result.is_retryable);
        assert_eq!(result.error_code, ZEROBUS_ERROR_STREAM_CLOSED);
        assert_eq!(result.grpc_code, tonic::Code::PermissionDenied as i32);
        assert!(take_full(&mut result).3.contains("denied"));
        drop(held);
        drop(guard);
        zerobus_multiplexed_stream_free(mux);
        crate::zerobus_sdk_free(sdk);
    }

    #[test]
    fn async_wait_for_message_id_succeeds_while_admission_turn_is_held() {
        let (_runtime, _server, sdk, mux) = open_one_lane_mux(
            "ffi.mux.wait_held_turn",
            vec![MockResponse::RecordAck {
                ack_up_to_offset: 0,
                delay_ms: 0,
            }],
        );
        let json = std::ffi::CString::new("{}").unwrap();
        let mut result = CResult::success();
        let id = zerobus_multiplexed_stream_ingest_json_record(mux, json.as_ptr(), &mut result);
        assert!(result.success);

        let handle = unsafe { &*(mux as *const MuxHandle) };
        let guard = read_now(Arc::clone(&handle.stream)).unwrap();
        let held = RUNTIME.block_on(mux_ingest_ticket(&guard).1.wait());
        let (tx, rx) = mpsc::channel::<bool>();
        assert!(zerobus_multiplexed_stream_wait_for_message_id_async(
            mux,
            id,
            Some(close_done),
            Box::into_raw(Box::new(tx)).cast(),
            &mut result,
        ));
        assert!(rx
            .recv_timeout(Duration::from_secs(120))
            .expect("wait callback must run"));
        drop(held);
        drop(guard);
        zerobus_multiplexed_stream_free(mux);
        crate::zerobus_sdk_free(sdk);
    }

    extern "C" fn close_done(
        value: bool,
        result: *const CResult,
        user_data: *mut std::ffi::c_void,
    ) {
        let sender = unsafe { Box::from_raw(user_data as *mut std::sync::mpsc::Sender<bool>) };
        // A timed-out test drops the receiver; never panic across the C ABI.
        let _ = sender.send(value && unsafe { (*result).success });
    }

    extern "C" fn ingest_done(_id: i64, result: *const CResult, user_data: *mut c_void) {
        let sender = unsafe { Box::from_raw(user_data as *mut std::sync::mpsc::Sender<bool>) };
        let _ = sender.send(unsafe { (*result).success });
    }

    /// Ingests one record whose ack the mock holds at `gate`, and waits until
    /// the record reaches the gate.
    fn ingest_gated_record(
        runtime: &tokio::runtime::Runtime,
        mux: *mut CZerobusMultiplexedStream,
        gate: &MockResponseGate,
    ) {
        let json = std::ffi::CString::new("{}").unwrap();
        let mut result = CResult::success();
        zerobus_multiplexed_stream_ingest_json_record(mux, json.as_ptr(), &mut result);
        assert!(result.success);
        runtime.block_on(async {
            tokio::time::timeout(Duration::from_secs(120), gate.wait_until_entered())
                .await
                .expect("ack must reach the mock gate");
        });
    }

    /// Waits until a close holds or waits for the mux write lock.
    fn wait_until_closing(mux: *mut CZerobusMultiplexedStream) {
        let deadline = Instant::now() + Duration::from_secs(120);
        while !zerobus_multiplexed_stream_is_closed(mux) {
            assert!(Instant::now() < deadline, "close did not start");
            std::thread::yield_now();
        }
    }

    #[test]
    fn free_after_async_close_returns_keeps_mux_alive() {
        // The close holds the mux in its own flush while the ack stays gated.
        let ack_gate = Arc::new(MockResponseGate::new());
        let (runtime, _server, sdk, mux) = open_one_lane_mux(
            "ffi.mux.async_close_free",
            vec![MockResponse::GatedRecordAck {
                ack_up_to_offset: 0,
                gate: Arc::clone(&ack_gate),
            }],
        );
        ingest_gated_record(&runtime, mux, &ack_gate);
        let (tx, rx) = std::sync::mpsc::channel::<bool>();
        let mut result = CResult::success();
        assert!(zerobus_multiplexed_stream_close_async(
            mux,
            Some(close_done),
            Box::into_raw(Box::new(tx)).cast(),
            &mut result,
        ));
        assert!(result.success);
        wait_until_closing(mux);
        let weak = free_while_call_waits(mux);
        ack_gate.release();
        assert!(rx
            .recv_timeout(Duration::from_secs(120))
            .expect("close callback"));
        assert_eq!(weak.strong_count(), 0);
        crate::zerobus_sdk_free(sdk);
    }

    /// A blocking flush covers an `_async` ingest that was accepted before it
    /// and still waits for inflight capacity: the flush returns only after
    /// that ingest's ack, not after the earlier record's.
    #[test]
    fn blocking_flush_covers_capacity_blocked_async_ingest() {
        let first_gate = Arc::new(MockResponseGate::new());
        let second_gate = Arc::new(MockResponseGate::new());
        // `open_one_lane_mux` allows one inflight request.
        let (runtime, _server, sdk, mux) = open_one_lane_mux(
            "ffi.mux.flush_capacity",
            vec![
                MockResponse::GatedRecordAck {
                    ack_up_to_offset: 0,
                    gate: Arc::clone(&first_gate),
                },
                MockResponse::GatedRecordAck {
                    ack_up_to_offset: 1,
                    gate: Arc::clone(&second_gate),
                },
            ],
        );
        ingest_gated_record(&runtime, mux, &first_gate);
        let json = std::ffi::CString::new("{}").unwrap();
        let (ingest_tx, ingest_rx) = std::sync::mpsc::channel::<bool>();
        let mut result = CResult::success();
        assert!(zerobus_multiplexed_stream_ingest_json_record_async(
            mux,
            json.as_ptr(),
            Some(ingest_done),
            Box::into_raw(Box::new(ingest_tx)).cast(),
            &mut result,
        ));
        assert!(result.success);

        let flush_mux = mux as usize;
        let flush_thread = std::thread::spawn(move || {
            let mut result = CResult::success();
            let flushed = zerobus_multiplexed_stream_flush(
                flush_mux as *mut CZerobusMultiplexedStream,
                &mut result,
            );
            (flushed, take_full(&mut result))
        });
        // The flush takes its lane turns behind the ingest's, so it covers the
        // ingest whether or not it starts before the first ack is released.
        first_gate.release();
        runtime.block_on(async {
            tokio::time::timeout(Duration::from_secs(120), second_gate.wait_until_entered())
                .await
                .expect("the async ingest's ack must reach the mock gate");
        });
        assert!(
            !flush_thread.is_finished(),
            "flush must wait for the async ingest's ack"
        );
        second_gate.release();
        let (flushed, (success, _, code, message)) = flush_thread.join().unwrap();
        assert!(flushed && success, "flush failed: {message}");
        assert_eq!(code, ZEROBUS_ERROR_NONE);
        assert!(ingest_rx
            .recv_timeout(Duration::from_secs(120))
            .expect("ingest callback"));
        assert!(close(mux, &mut result), "close after the flush");
        zerobus_multiplexed_stream_free(mux);
        crate::zerobus_sdk_free(sdk);
    }

    extern "C" fn ordered_ingest_done(id: i64, result: *const CResult, data: *mut c_void) {
        let sender = unsafe { Box::from_raw(data.cast::<mpsc::Sender<(i64, bool)>>()) };
        let _ = sender.send((id, unsafe { (*result).success }));
    }

    extern "C" fn ingest_result_done(id: i64, result: *const CResult, data: *mut c_void) {
        let sender = unsafe { Box::from_raw(data.cast::<mpsc::Sender<(i64, bool, i32)>>()) };
        let result = unsafe { &*result };
        let _ = sender.send((id, result.success, result.error_code));
    }

    #[test]
    fn empty_async_batches_do_not_advance_lane_round_robin() {
        let (_runtime, _server, sdk, mux) = open_mux_with(
            "ffi.mux.empty_batch_order",
            vec![],
            600_000,
            (8, 2),
            (None, None),
            ptr::null_mut(),
            None,
        );
        let json = std::ffi::CString::new("{}").unwrap();
        let records = [json.as_ptr()];
        let (tx, rx) = mpsc::channel::<(i64, bool)>();
        let mut result = CResult::success();
        for batch_len in [0, 1, 0, 1] {
            assert!(zerobus_multiplexed_stream_ingest_json_records_async(
                mux,
                if batch_len == 0 {
                    ptr::null()
                } else {
                    records.as_ptr()
                },
                batch_len,
                Some(ordered_ingest_done),
                Box::into_raw(Box::new(tx.clone())).cast(),
                &mut result,
            ));
            assert!(result.success);
        }

        let mut lanes = Vec::new();
        let mut empty_batches = 0;
        for _ in 0..4 {
            let (id, success) = rx.recv_timeout(Duration::from_secs(120)).unwrap();
            assert!(success);
            if id == EMPTY_BATCH {
                empty_batches += 1;
            } else {
                lanes.push(MessageId::from_raw(id).stream_index());
            }
        }
        lanes.sort_unstable();
        assert_eq!(empty_batches, 2);
        assert_eq!(lanes, [0, 1]);
        zerobus_multiplexed_stream_free(mux);
        crate::zerobus_sdk_free(sdk);
    }

    #[test]
    fn empty_async_batch_on_closed_mux_reports_closed_error() {
        let (_runtime, _server, sdk, mux) = open_one_lane_mux("ffi.mux.empty_batch_closed", vec![]);
        let mut result = CResult::success();
        assert!(close(mux, &mut result));
        let (tx, rx) = mpsc::channel::<(i64, bool, i32)>();
        assert!(zerobus_multiplexed_stream_ingest_json_records_async(
            mux,
            ptr::null(),
            0,
            Some(ingest_result_done),
            Box::into_raw(Box::new(tx)).cast(),
            &mut result,
        ));
        let (id, success, code) = rx.recv_timeout(Duration::from_secs(120)).unwrap();
        assert_eq!(id, INGEST_ERROR);
        assert!(!success);
        assert_eq!(code, ZEROBUS_ERROR_INVALID_STATE);
        zerobus_multiplexed_stream_free(mux);
        crate::zerobus_sdk_free(sdk);
    }

    #[test]
    fn async_batches_alternate_lanes() {
        let (_runtime, _server, sdk, mux) = open_mux_with(
            "ffi.mux.async_batch_lanes",
            vec![],
            600_000,
            (8, 2),
            (None, None),
            ptr::null_mut(),
            None,
        );
        let first = std::ffi::CString::new("{\"batch\":1}").unwrap();
        let second = std::ffi::CString::new("{\"batch\":2}").unwrap();
        let first_records = [first.as_ptr(), first.as_ptr()];
        let second_records = [second.as_ptr(), second.as_ptr()];
        let (first_tx, first_rx) = mpsc::channel::<(i64, bool)>();
        let (second_tx, second_rx) = mpsc::channel::<(i64, bool)>();
        let mut result = CResult::success();
        assert!(zerobus_multiplexed_stream_ingest_json_records_async(
            mux,
            first_records.as_ptr(),
            first_records.len(),
            Some(ordered_ingest_done),
            Box::into_raw(Box::new(first_tx)).cast(),
            &mut result,
        ));
        assert!(zerobus_multiplexed_stream_ingest_json_records_async(
            mux,
            second_records.as_ptr(),
            second_records.len(),
            Some(ordered_ingest_done),
            Box::into_raw(Box::new(second_tx)).cast(),
            &mut result,
        ));
        let (first_id, first_ok) = first_rx.recv_timeout(Duration::from_secs(120)).unwrap();
        let (second_id, second_ok) = second_rx.recv_timeout(Duration::from_secs(120)).unwrap();
        assert!(first_ok && second_ok);
        assert_eq!(MessageId::from_raw(first_id).stream_index(), 0);
        assert_eq!(MessageId::from_raw(second_id).stream_index(), 1);
        zerobus_multiplexed_stream_free(mux);
        crate::zerobus_sdk_free(sdk);
    }

    #[test]
    fn full_lane_does_not_delay_async_ingest_on_idle_lane() {
        let first_ack_gate = Arc::new(MockResponseGate::new());
        let second_ack_gate = Arc::new(MockResponseGate::new());
        let responses = vec![
            MockResponse::GatedRecordAck {
                ack_up_to_offset: 0,
                gate: Arc::clone(&first_ack_gate),
            },
            MockResponse::GatedRecordAck {
                ack_up_to_offset: 1,
                gate: Arc::clone(&second_ack_gate),
            },
        ];
        let (runtime, _server, sdk, mux) = open_mux_with(
            "ffi.mux.per_lane_admission",
            responses,
            600_000,
            (2, 2),
            (None, None),
            ptr::null_mut(),
            None,
        );
        let json = std::ffi::CString::new("{}").unwrap();
        let mut result = CResult::success();
        let (lane_zero_tx, lane_zero_rx) = mpsc::channel::<(i64, bool)>();
        assert!(zerobus_multiplexed_stream_ingest_json_record_async(
            mux,
            json.as_ptr(),
            Some(ordered_ingest_done),
            Box::into_raw(Box::new(lane_zero_tx)).cast(),
            &mut result,
        ));
        runtime.block_on(async {
            tokio::time::timeout(
                Duration::from_secs(120),
                first_ack_gate.wait_until_entered(),
            )
            .await
            .expect("lane zero must reach the held ack");
        });
        let (first_id, first_ok) = lane_zero_rx
            .recv_timeout(Duration::from_secs(120))
            .expect("first ingest callback");
        assert!(first_ok);
        assert_eq!(MessageId::from_raw(first_id).stream_index(), 0);

        // Advance round-robin without using the idle lane, then queue a second
        // ingest behind the full lane's unacknowledged record.
        let handle = unsafe { &*(mux as *const MuxHandle) };
        let guard = read_now(Arc::clone(&handle.stream)).unwrap();
        let (skipped, ticket) = mux_ingest_ticket(&guard);
        assert_eq!(skipped, 1);
        drop(ticket);
        drop(guard);
        let (blocked_tx, blocked_rx) = mpsc::channel::<(i64, bool)>();
        assert!(zerobus_multiplexed_stream_ingest_json_record_async(
            mux,
            json.as_ptr(),
            Some(ordered_ingest_done),
            Box::into_raw(Box::new(blocked_tx)).cast(),
            &mut result,
        ));

        let (lane_one_tx, lane_one_rx) = mpsc::channel::<(i64, bool)>();
        assert!(zerobus_multiplexed_stream_ingest_json_record_async(
            mux,
            json.as_ptr(),
            Some(ordered_ingest_done),
            Box::into_raw(Box::new(lane_one_tx)).cast(),
            &mut result,
        ));
        let (flush_tx, flush_rx) = mpsc::channel::<bool>();
        assert!(zerobus_multiplexed_stream_flush_async(
            mux,
            Some(close_done),
            Box::into_raw(Box::new(flush_tx)).cast(),
            &mut result,
        ));
        let (lane_one_id, lane_one_ok) = lane_one_rx
            .recv_timeout(Duration::from_secs(120))
            .expect("idle lane ingest must finish while lane zero is full");
        assert!(lane_one_ok);
        assert_eq!(MessageId::from_raw(lane_one_id).stream_index(), 1);

        // An idle-lane call made after the flush must get its turn while lane zero
        // is still full: the flush must not hold the idle lane's turn. If it did,
        // this turn would come only after the blocked ingest's 30-second capacity
        // wait failed, and the checks on that ingest below would fail.
        let guard = read_now(Arc::clone(&handle.stream)).unwrap();
        let (skipped, ticket) = mux_ingest_ticket(&guard);
        assert_eq!(skipped, 0);
        drop(ticket);
        let (idle, ticket) = mux_ingest_ticket(&guard);
        assert_eq!(idle, 1);
        let turn = runtime
            .block_on(async { tokio::time::timeout(Duration::from_secs(120), ticket.wait()).await })
            .expect("an idle-lane turn after the flush must not wait for the full lane");
        drop(turn);
        drop(guard);

        assert!(matches!(
            blocked_rx.try_recv(),
            Err(mpsc::TryRecvError::Empty)
        ));
        assert!(matches!(
            flush_rx.try_recv(),
            Err(mpsc::TryRecvError::Empty)
        ));
        first_ack_gate.release();
        first_ack_gate.release();
        runtime.block_on(async {
            tokio::time::timeout(
                Duration::from_secs(120),
                second_ack_gate.wait_until_entered(),
            )
            .await
            .expect("second lane zero acknowledgment must reach its gate");
        });
        let (blocked_id, blocked_ok) = blocked_rx
            .recv_timeout(Duration::from_secs(120))
            .expect("lane zero ingest callback must finish");
        assert!(blocked_ok);
        assert_eq!(MessageId::from_raw(blocked_id).stream_index(), 0);
        assert!(matches!(
            flush_rx.try_recv(),
            Err(mpsc::TryRecvError::Empty)
        ));
        second_ack_gate.release();
        assert!(flush_rx
            .recv_timeout(Duration::from_secs(120))
            .expect("flush callback must wait for both lane acknowledgments"));
        assert!(zerobus_multiplexed_stream_close(mux, &mut result));
        zerobus_multiplexed_stream_free(mux);
        crate::zerobus_sdk_free(sdk);
    }

    #[test]
    fn closed_mux_turn_expiry_reports_closed_error() {
        let (_runtime, _server, sdk, mux) = open_one_lane_mux_with(
            "ffi.mux.closed_turn_expiry",
            vec![],
            0,
            1,
            (None, None),
            ptr::null_mut(),
            None,
        );
        let handle = unsafe { &*(mux as *const MuxHandle) };
        let guard = read_now(Arc::clone(&handle.stream)).unwrap();
        let held = RUNTIME.block_on(mux_ingest_ticket(&guard).1.wait());
        drop(guard);

        let mut result = CResult::success();
        assert!(zerobus_multiplexed_stream_close(mux, &mut result));
        // flush_timeout_ms is 0, so the flush's turn behind the held one expires
        // at once; it reports the closed mux.
        let mut result = CResult::success();
        assert!(!zerobus_multiplexed_stream_flush(mux, &mut result));
        assert!(!result.success);
        assert!(!result.is_retryable);
        assert!(take_full(&mut result).3.contains("closed"));

        drop(held);
        // A ready turn must also report the closed mux.
        let mut result = CResult::success();
        assert!(!zerobus_multiplexed_stream_flush(mux, &mut result));
        assert!(!result.is_retryable);
        assert!(take_full(&mut result).3.contains("closed"));
        zerobus_multiplexed_stream_free(mux);
        crate::zerobus_sdk_free(sdk);
    }

    #[test]
    fn ordered_ingests_flush_and_close_do_not_deadlock() {
        let gate = Arc::new(MockResponseGate::new());
        let responses = vec![
            MockResponse::GatedRecordAck {
                ack_up_to_offset: 0,
                gate: Arc::clone(&gate),
            },
            MockResponse::RecordAck {
                ack_up_to_offset: 1,
                delay_ms: 0,
            },
            MockResponse::RecordAck {
                ack_up_to_offset: 2,
                delay_ms: 0,
            },
        ];
        let (runtime, _server, sdk, mux) = open_one_lane_mux("ffi.mux.order", responses);
        let json = std::ffi::CString::new("{}").unwrap();
        let records = [json.as_ptr(), json.as_ptr()];
        let mut result = CResult::success();
        zerobus_multiplexed_stream_ingest_json_record(mux, json.as_ptr(), &mut result);
        assert!(result.success);
        runtime.block_on(async {
            tokio::time::timeout(Duration::from_secs(120), gate.wait_until_entered())
                .await
                .expect("first ack gate");
        });
        let (first_tx, first_rx) = mpsc::channel::<(i64, bool)>();
        let (second_tx, second_rx) = mpsc::channel::<(i64, bool)>();
        let (flush_tx, flush_rx) = mpsc::channel::<bool>();
        let (close_tx, close_rx) = mpsc::channel::<bool>();
        assert!(zerobus_multiplexed_stream_ingest_json_records_async(
            mux,
            records.as_ptr(),
            records.len(),
            Some(ordered_ingest_done),
            Box::into_raw(Box::new(first_tx)).cast(),
            &mut result
        ));
        // No flush has been submitted yet. Without the first batch's ticket,
        // this probe is immediately ready even though the ack is held.
        let handle = unsafe { &*(mux as *const MuxHandle) };
        let guard = read_now(Arc::clone(&handle.stream)).unwrap();
        let probe = mux_ingest_ticket(&guard).1;
        RUNTIME.block_on(async {
            let mut waiting = std::pin::pin!(probe.wait());
            assert!(futures::poll!(&mut waiting).is_pending());
        });
        drop(guard);
        assert!(zerobus_multiplexed_stream_flush_async(
            mux,
            Some(close_done),
            Box::into_raw(Box::new(flush_tx)).cast(),
            &mut result
        ));
        assert!(zerobus_multiplexed_stream_ingest_json_records_async(
            mux,
            records.as_ptr(),
            records.len(),
            Some(ordered_ingest_done),
            Box::into_raw(Box::new(second_tx)).cast(),
            &mut result
        ));
        assert!(zerobus_multiplexed_stream_close_async(
            mux,
            Some(close_done),
            Box::into_raw(Box::new(close_tx)).cast(),
            &mut result
        ));
        gate.release();
        let (first_id, first_ok) = first_rx.recv_timeout(Duration::from_secs(120)).unwrap();
        let (second_id, second_ok) = second_rx.recv_timeout(Duration::from_secs(120)).unwrap();
        assert!(first_ok && second_ok);
        assert_eq!(MessageId::from_raw(first_id).sub_offset(), 1);
        assert_eq!(MessageId::from_raw(second_id).sub_offset(), 2);
        // The flush takes its lane tickets before return. Close waits for its read guard.
        assert!(flush_rx
            .recv_timeout(Duration::from_secs(120))
            .expect("ordered flush callback"));
        assert!(close_rx.recv_timeout(Duration::from_secs(120)).unwrap());
        zerobus_multiplexed_stream_free(mux);
        crate::zerobus_sdk_free(sdk);
    }

    #[test]
    fn spawn_with_panic_report_calls_back_once_with_panic_code() {
        let (tx, rx) = mpsc::channel();
        spawn_with_panic_report(async { panic!("task panic") }, move |mut result| {
            tx.send(take_full(&mut result)).unwrap();
        });
        let (success, retryable, code, _) = rx.recv_timeout(Duration::from_secs(120)).unwrap();
        assert!(!success && !retryable);
        assert_eq!(code, ZEROBUS_ERROR_PANIC);
        // The sender is dropped after the one call, so no second call can come.
        assert!(rx.recv().is_err());
    }
}
