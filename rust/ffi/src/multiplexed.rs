//! Multiplexed stream FFI surface (Beta).
//!
//! A multiplexed stream distributes ingestion round-robin across
//! `stream_count` gRPC sub-streams to raise aggregate throughput.
//!
//! Thread-safety and callback rules are on `CZerobusMultiplexedStream`.

use crate::common::*;
use crate::stream::{
    apply_c_stream_options, begin_stream_auth, catch_create_panic, clone_sdk_arc,
    encoded_records_to_c_array, SendPtr, StreamAuthOwner, StreamCreateAuth,
};
use databricks_zerobus_ingest_sdk::{
    AckCallback, EncodedRecord, MessageId, MultiplexedStream, ZerobusError, ZerobusResult,
    ZerobusSdk,
};
use prost::Message;
use std::os::raw::c_char;
use std::ptr;
use std::sync::Arc;
use tokio::sync::RwLock;

const INGEST_ERROR: i64 = -1;
const EMPTY_BATCH: i64 = -2;

/// Opaque handle for a multiplexed stream (Beta). Created by
/// `zerobus_sdk_create_multiplexed_stream` or its `_async` variant, and
/// released by `zerobus_multiplexed_stream_free`.
///
/// Calls on one handle are safe from any thread, except `_free`.
/// Overlapping ingests have no defined order; flush covers every ingest that
/// returned before it started.
/// Call `_free` after close and every other call on the handle return. Do not
/// start a call while `_free` is running. A free racing any other call is not
/// supported. Ack callbacks still pending when their gates close are skipped.
/// Free waits for callbacks already running.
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

/// Clones the mux's stream handle so the caller can drop the borrow of the
/// `MuxHandle` before the call blocks. On a null pointer, writes
/// `ZEROBUS_ERROR_INVALID_POINTER` to `result` and returns `Err(failure)`.
fn mux_stream<T>(
    mux: *mut CZerobusMultiplexedStream,
    result: *mut CResult,
    failure: T,
) -> Result<Arc<RwLock<MultiplexedStream>>, T> {
    match validate_mux_ptr(mux) {
        Ok(h) => Ok(Arc::clone(&h.stream)),
        Err(msg) => {
            write_error_code(result, msg, false, ZEROBUS_ERROR_INVALID_POINTER);
            Err(failure)
        }
    }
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

/// Completion callback for `zerobus_sdk_create_multiplexed_stream_async`
/// (Beta).
///
/// `mux` is non-null on success, and the caller then owns it; free it with
/// `zerobus_multiplexed_stream_free`. It is NULL on failure. `result` is valid
/// only during the call: copy the error text to keep it, and do not free
/// `result->error_message`.
///
/// The callback runs exactly once on an SDK runtime thread, possibly before
/// the create call returns, so set up `user_data` before the call. A panic in
/// the create task reaches it as a non-retryable `ZEROBUS_ERROR_PANIC` failure.
/// The callback must be thread-safe and must not unwind. It may call
/// `zerobus_multiplexed_stream_is_closed`, `zerobus_multiplexed_stream_free`
/// and the async create, but no blocking function; hand slow work to your own
/// thread.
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
            (unsafe { begin_stream_auth(auth, auth_is_null, result, reject_mux_auth) })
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
/// closes the ack callback gates and waits for callbacks already running. A
/// callback that starts after its gate closes is skipped. Callbacks must not
/// call `zerobus_multiplexed_stream_*` functions except `_free`. A free called
/// from a callback returns before that callback ends. The ack free hook runs
/// once after the last ack callback returns. Free does not wait for a
/// headers-provider or IdP token callback: one can still be running when free
/// returns, and `free_user_data` runs after it returns.
/// The completion callback of `zerobus_sdk_create_multiplexed_stream_async` may
/// free the handle it gets.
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
#[no_mangle]
pub extern "C" fn zerobus_multiplexed_stream_ingest_proto_record(
    mux: *mut CZerobusMultiplexedStream,
    data: *const u8,
    data_len: usize,
    result: *mut CResult,
) -> i64 {
    ffi_guard(result, INGEST_ERROR, move || {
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
#[no_mangle]
pub extern "C" fn zerobus_multiplexed_stream_ingest_json_record(
    mux: *mut CZerobusMultiplexedStream,
    json_data: *const c_char,
    result: *mut CResult,
) -> i64 {
    ffi_guard(result, INGEST_ERROR, move || {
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
/// of the batch.
#[no_mangle]
pub extern "C" fn zerobus_multiplexed_stream_ingest_proto_records(
    mux: *mut CZerobusMultiplexedStream,
    records: *const *const u8,
    record_lens: *const usize,
    num_records: usize,
    result: *mut CResult,
) -> i64 {
    ffi_guard(result, INGEST_ERROR, move || {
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
/// `zerobus_multiplexed_stream_ingest_proto_records`.
#[no_mangle]
pub extern "C" fn zerobus_multiplexed_stream_ingest_json_records(
    mux: *mut CZerobusMultiplexedStream,
    json_records: *const *const c_char,
    num_records: usize,
    result: *mut CResult,
) -> i64 {
    ffi_guard(result, INGEST_ERROR, move || {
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
/// ingest loop over waiting on every message ID.
#[no_mangle]
pub extern "C" fn zerobus_multiplexed_stream_wait_for_message_id(
    mux: *mut CZerobusMultiplexedStream,
    message_id: i64,
    result: *mut CResult,
) -> bool {
    ffi_guard(result, false, move || {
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
/// Covers every ingest that returned before this call. Each sub-stream's
/// flush waits up to `flush_timeout_ms` after this call acquires the mux lock;
/// time spent waiting for that lock is additional.
///
/// Returns false with `result` set on a timeout, on a closed mux, or once any
/// sub-stream has failed, even if the other sub-streams flushed. Check
/// `zerobus_multiplexed_stream_is_closed` to tell a failed mux from a
/// timeout.
///
/// A terminal sub-stream failure closes the mux for further ingestion; its
/// unacknowledged records remain available via
/// `zerobus_multiplexed_stream_get_unacked_records`.
#[no_mangle]
pub extern "C" fn zerobus_multiplexed_stream_flush(
    mux: *mut CZerobusMultiplexedStream,
    result: *mut CResult,
) -> bool {
    ffi_guard(result, false, move || {
        let stream = match mux_stream(mux, result, false) {
            Ok(s) => s,
            Err(v) => return v,
        };
        let res = RUNTIME.block_on(async { stream.read().await.flush().await });
        complete(result, res.map(|()| true), false)
    })
}

/// Flush and close every sub-stream (Beta).
///
/// Waits for any in-progress call on the handle, then closes.
/// On error, recover records with `zerobus_multiplexed_stream_get_unacked_records`.
/// Close runs its own flush, even after a separate flush timed out; their waits
/// can add up.
///
/// Call free after close and every other call on the handle return. Do not
/// start a call while free is running. A free racing any other call is not
/// supported.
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
/// returned. Free the array with `zerobus_free_record_array`.
///
/// Each record's `data` holds `data_len` bytes with no NUL terminator. Copy a
/// JSON record (`is_json`) into a NUL-terminated buffer before passing it to
/// a JSON ingest.
///
/// Every call returns the same records, so re-send them once, from one
/// caller. Some of them may already be durable on the server: acks are
/// cumulative, so a lane that fails before its ack still returns them.
/// Re-sending them can write them twice.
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
        options.flush_timeout_ms = 600_000;
        let table = std::ffi::CString::new(table).unwrap();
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
}
