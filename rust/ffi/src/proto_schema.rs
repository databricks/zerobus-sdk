//! Dynamic protobuf schema FFI surface.

use crate::common::*;
use crate::stream::SendPtr;
use databricks_zerobus_ingest_sdk::schema::{
    descriptor_from_uc_schema, fetch_uc_read_token, fetch_uc_table_schema, SchemaFetchOptions,
    UcTableSchema,
};
use futures::FutureExt;
use prost::Message;
use prost_reflect::{DescriptorPool, DeserializeOptions, DynamicMessage, MessageDescriptor};
use std::ffi::c_void;
use std::os::raw::c_char;
use std::panic::AssertUnwindSafe;
use std::ptr;
use std::time::Duration;

// ============================================================================
// Dynamic Protobuf FFI
// ============================================================================
//
// Pure-C consumers can build a protobuf descriptor from Unity Catalog metadata
// and encode JSON records to protobuf bytes without a companion Rust crate.
// Lifecycle: `_from_uc_json` or `_fetch_async` → `_descriptor_bytes` / `_encode_json` → `_free`.

/// Opaque handle to a table's protobuf schema: its serialized descriptor plus a
/// prepared encoder. C code only ever holds a pointer to it; the backing
/// allocation is owned by the SDK and released by zerobus_proto_schema_free.
#[repr(C)]
pub struct CZerobusProtoSchema {
    _private: [u8; 0],
}

/// Concrete type behind `*mut CZerobusProtoSchema`.
struct ProtoSchema {
    /// Serialized `DescriptorProto` bytes (passed to `zerobus_sdk_create_stream`).
    descriptor_bytes: Vec<u8>,
    /// Message descriptor for encoding JSON records to protobuf.
    message: MessageDescriptor,
}

/// Null-check a schema handle and borrow the [`ProtoSchema`] behind it.
///
/// # Safety
///
/// `schema` must be null or a live handle from
/// [`zerobus_proto_schema_from_uc_json`] or the
/// [`zerobus_proto_schema_fetch_async`] callback. The caller must not free the handle
/// (via [`zerobus_proto_schema_free`]) for the lifetime of the returned borrow.
unsafe fn proto_schema_ref<'a>(
    schema: *const CZerobusProtoSchema,
) -> Result<&'a ProtoSchema, &'static str> {
    if schema.is_null() {
        return Err("Proto schema pointer is null");
    }
    Ok(&*(schema as *const ProtoSchema))
}

/// Builds a [`ProtoSchema`] from Unity Catalog table-metadata JSON.
fn build_proto_schema(uc_table_json: &str) -> Result<ProtoSchema, String> {
    let schema: UcTableSchema = serde_json::from_str(uc_table_json)
        .map_err(|e| format!("failed to parse Unity Catalog table JSON: {e}"))?;
    proto_schema_from_uc_schema(&schema)
}

fn proto_schema_from_uc_schema(schema: &UcTableSchema) -> Result<ProtoSchema, String> {
    let descriptor = descriptor_from_uc_schema(schema).map_err(|e| e.to_string())?;
    let descriptor_bytes = descriptor.encode_to_vec();
    let message_name = descriptor.name().to_string();

    let file = prost_types::FileDescriptorProto {
        name: Some("zerobus_dynamic.proto".to_string()),
        message_type: vec![descriptor],
        ..Default::default()
    };
    let mut pool = DescriptorPool::new();
    pool.add_file_descriptor_proto(file)
        .map_err(|e| format!("failed to build descriptor pool: {e}"))?;
    // No package on the synthetic file, so the fully-qualified name is the
    // bare message name.
    let message = pool
        .get_message_by_name(&message_name)
        .ok_or_else(|| format!("message '{message_name}' not found in descriptor pool"))?;

    Ok(ProtoSchema {
        descriptor_bytes,
        message,
    })
}

/// Build a protobuf schema from Unity Catalog table metadata JSON.
/// Returns NULL on error; free with `zerobus_proto_schema_free`.
#[no_mangle]
pub extern "C" fn zerobus_proto_schema_from_uc_json(
    uc_table_json: *const c_char,
    result: *mut CResult,
) -> *mut CZerobusProtoSchema {
    ffi_guard(result, ptr::null_mut(), move || {
        let json = match unsafe { c_str_to_string(uc_table_json) } {
            Ok(s) => s,
            Err(e) => {
                write_error_code(result, e, false, input_error_code(uc_table_json.is_null()));
                return ptr::null_mut();
            }
        };

        match build_proto_schema(&json) {
            Ok(schema) => {
                write_success_result(result);
                // Hand ownership of the allocation to C as a raw pointer; it is
                // reclaimed by zerobus_proto_schema_free.
                Box::into_raw(Box::new(schema)) as *mut CZerobusProtoSchema
            }
            Err(err) => {
                write_invalid_argument(result, &err, false);
                ptr::null_mut()
            }
        }
    })
}

/// Receives the schema and a result. The result and its error message are
/// borrowed and valid only during the callback. Copy the message if needed. Do
/// not free it. The callback runs on an SDK runtime thread and must not unwind.
/// Blocking FFI calls, such as zerobus_sdk_create_stream, flush, close, or
/// wait, fail with ZEROBUS_ERROR_PANIC on this thread; use
/// zerobus_sdk_create_stream_async or hand that work to another thread.
pub type ProtoSchemaFetchAsyncCallback = Option<
    extern "C" fn(schema: *mut CZerobusProtoSchema, result: *const CResult, user_data: *mut c_void),
>;

/// Options for `zerobus_proto_schema_fetch_async`.
///
/// Zero-initialize the struct (`= {0}`) and set `struct_size` to
/// `sizeof(CSchemaFetchOptions)` (16 bytes on 64-bit). New fields are only
/// appended. A `struct_size` smaller than the end of `timeout_ms` (12 bytes on
/// 64-bit), above 4096 bytes, or a larger struct with non-zero unknown bytes,
/// fails the call with ZEROBUS_ERROR_INVALID_ARGUMENT. Older sizes get
/// defaults for fields they do not cover.
#[repr(C)]
#[derive(Clone, Copy)]
pub struct CSchemaFetchOptions {
    pub struct_size: usize,
    /// Timeout for each HTTP request, in milliseconds. 0 uses the 30 s default.
    pub timeout_ms: u32,
    /// Must be 0; another value fails the call with
    /// ZEROBUS_ERROR_INVALID_ARGUMENT. Ends the struct at its last field, with
    /// no tail padding.
    pub reserved0: u32,
}

// The smallest accepted struct_size ends after timeout_ms.
const C_SCHEMA_FETCH_OPTIONS_MIN_SIZE: usize =
    std::mem::offset_of!(CSchemaFetchOptions, timeout_ms) + std::mem::size_of::<u32>();

// No tail padding: a field appended later starts at the current sizeof.
const _: () = assert!(
    std::mem::size_of::<CSchemaFetchOptions>()
        == std::mem::offset_of!(CSchemaFetchOptions, reserved0) + std::mem::size_of::<u32>()
);

// Pin the layout on 64-bit targets, like the other sized structs.
#[cfg(target_pointer_width = "64")]
const _: () = assert!(C_SCHEMA_FETCH_OPTIONS_MIN_SIZE == 12);
#[cfg(target_pointer_width = "64")]
const _: () = assert!(std::mem::size_of::<CSchemaFetchOptions>() == 16);

/// Maps caller options to core options. NULL or a zero timeout_ms keeps the
/// 30 s default.
///
/// # Safety
/// A non-null `options` must point to at least `struct_size` readable bytes.
pub(crate) unsafe fn schema_fetch_options(
    options: *const CSchemaFetchOptions,
) -> Result<SchemaFetchOptions, CResult> {
    let defaults = SchemaFetchOptions::default();
    if options.is_null() {
        return Ok(defaults);
    }
    let zeroed = CSchemaFetchOptions {
        struct_size: 0,
        timeout_ms: 0,
        reserved0: 0,
    };
    let read = read_sized_struct(
        options,
        C_SCHEMA_FETCH_OPTIONS_MIN_SIZE,
        zeroed,
        "CSchemaFetchOptions",
        &[],
    )
    .map_err(CResult::error)?;
    if read.reserved0 != 0 {
        return Err(CResult::message(
            &format!(
                "CSchemaFetchOptions.reserved0 is {}; it must be 0",
                read.reserved0
            ),
            false,
            ZEROBUS_ERROR_INVALID_ARGUMENT,
        ));
    }
    Ok(if read.timeout_ms == 0 {
        defaults
    } else {
        defaults.with_timeout(Duration::from_millis(u64::from(read.timeout_ms)))
    })
}

/// Fetch a protobuf schema on an SDK runtime thread.
///
/// The fetch mints a workspace OAuth token with the client credentials, then
/// reads the table. The principal needs USE CATALOG and USE SCHEMA on the
/// parents and SELECT on the table.
///
/// A true return means scheduled: the callback runs exactly once, possibly
/// before this function returns. A false return means it will not run:
/// ZEROBUS_ERROR_INVALID_POINTER for a NULL string or callback, and
/// ZEROBUS_ERROR_INVALID_ARGUMENT for a string that is not UTF-8 or a bad
/// options struct. Free any scheduling error message with
/// zerobus_free_error_message. Keep user_data valid until the callback. Inputs
/// and options are copied before this function returns. NULL options select
/// the defaults.
/// On success, free the owned schema with zerobus_proto_schema_free. On failure,
/// the schema is NULL. The callback result and its error message are borrowed;
/// copy the message before the callback returns. Do not free it. See
/// ProtoSchemaFetchAsyncCallback for the calls the callback must not make.
///
/// workspace_url must use https; http is accepted only for a loopback IP
/// address, for tests. Errors the core finds after scheduling reach the
/// callback, not the return value: ZEROBUS_ERROR_INVALID_TABLE_NAME unless
/// table_name is catalog.schema.table, and ZEROBUS_ERROR_INVALID_UC_ENDPOINT
/// for a malformed or non-https workspace_url. A failed token request gives
/// ZEROBUS_ERROR_TOKEN_FETCH or ZEROBUS_ERROR_TOKEN_TEMPORARILY_UNAVAILABLE
/// (both retryable) or a non-retryable ZEROBUS_ERROR_INVALID_UC_TOKEN. A
/// failed table request gives ZEROBUS_ERROR_SCHEMA_FETCH, retryable for
/// network errors, timeouts, HTTP 408 and 429, and HTTP 5xx except 501; a
/// malformed response or a table without columns is a non-retryable
/// ZEROBUS_ERROR_SCHEMA_FETCH. A schema the SDK cannot convert, such as an
/// unsupported column type, gives a non-retryable
/// ZEROBUS_ERROR_INVALID_ARGUMENT. A panic in the SDK gives ZEROBUS_ERROR_PANIC.
///
/// timeout_ms applies to each HTTP request. The fetch sends two requests
/// (token, then table), so the callback can come up to 2 x timeout_ms after
/// the call (60 s by default). A fetch cannot be cancelled.
#[no_mangle]
pub extern "C" fn zerobus_proto_schema_fetch_async(
    workspace_url: *const c_char,
    table_name: *const c_char,
    client_id: *const c_char,
    client_secret: *const c_char,
    options: *const CSchemaFetchOptions,
    callback: ProtoSchemaFetchAsyncCallback,
    user_data: *mut c_void,
    result: *mut CResult,
) -> bool {
    ffi_guard(result, false, move || {
        let Some(callback) = callback else {
            write_error_code(
                result,
                "Callback must not be NULL",
                false,
                ZEROBUS_ERROR_INVALID_POINTER,
            );
            return false;
        };
        let read_inputs = || -> Result<_, CResult> {
            Ok((
                unsafe { required_c_str(workspace_url) }?,
                unsafe { required_c_str(table_name) }?,
                unsafe { required_c_str(client_id) }?,
                unsafe { required_c_str(client_secret) }?,
                unsafe { schema_fetch_options(options) }?,
            ))
        };
        let (workspace_url, table_name, client_id, client_secret, fetch_options) =
            match read_inputs() {
                Ok(inputs) => inputs,
                Err(error) => {
                    write_result(result, error);
                    return false;
                }
            };
        let user_data = SendPtr::new(user_data);
        // The callback can run before this call returns and release result.
        write_success_result(result);
        RUNTIME.spawn(async move {
            let fetch = async {
                let token = fetch_uc_read_token(
                    &workspace_url,
                    &table_name,
                    &client_id,
                    &client_secret,
                    &fetch_options,
                )
                .await
                .map_err(CResult::error)?;
                let schema =
                    fetch_uc_table_schema(&workspace_url, &table_name, &token, &fetch_options)
                        .await
                        .map_err(CResult::error)?;
                proto_schema_from_uc_schema(&schema).map_err(|message| {
                    CResult::message(&message, false, ZEROBUS_ERROR_INVALID_ARGUMENT)
                })
            };
            let (schema, callback_result) = match AssertUnwindSafe(fetch).catch_unwind().await {
                Ok(Ok(schema)) => (
                    Box::into_raw(Box::new(schema)) as *mut CZerobusProtoSchema,
                    CResult::success(),
                ),
                Ok(Err(error)) => (ptr::null_mut(), error),
                Err(payload) => (
                    ptr::null_mut(),
                    CResult::message(&panic_message(payload.as_ref()), false, ZEROBUS_ERROR_PANIC),
                ),
            };
            invoke_owned_async_callback(
                "proto_schema_fetch",
                callback,
                schema,
                callback_result,
                user_data.get(),
            );
        });
        true
    })
}

/// Borrow the serialized descriptor bytes. Valid until `zerobus_proto_schema_free`.
/// Pass directly to `zerobus_sdk_create_stream`.
///
/// `out_len` is required: the bytes are not null-terminated, so the caller needs
/// the length to read them. Returns NULL without touching `out_len` if it is
/// NULL, and NULL with `*out_len` set to 0 on a null handle.
#[no_mangle]
pub extern "C" fn zerobus_proto_schema_descriptor_bytes(
    schema: *const CZerobusProtoSchema,
    out_len: *mut usize,
) -> *const u8 {
    // No CResult out-param: a caught panic surfaces as a NULL return.
    ffi_guard(ptr::null_mut(), ptr::null(), move || {
        // The bytes are not null-terminated, so a pointer without a length is
        // unusable. Refuse rather than hand back something the caller can't size.
        if out_len.is_null() {
            return ptr::null();
        }
        // SAFETY: caller upholds the handle contract (valid, unfreed handle).
        let schema_ref = match unsafe { proto_schema_ref(schema) } {
            Ok(s) => s,
            Err(_) => {
                unsafe {
                    *out_len = 0;
                }
                return ptr::null();
            }
        };
        unsafe {
            *out_len = schema_ref.descriptor_bytes.len();
        }
        // Valid until the caller's `_free`, which owns the backing allocation.
        schema_ref.descriptor_bytes.as_ptr()
    })
}

/// Encode JSON record to protobuf bytes. Unknown keys are ignored.
///
/// Values follow protobuf's JSON mapping; a few column types need shaping:
/// - DATE/TIMESTAMP/TIMESTAMP_NTZ: integers (days / micros since epoch), not strings.
/// - BINARY: base64-encoded string, not a JSON array of bytes.
/// - DECIMAL: string (e.g. "123.45"), to preserve precision/scale.
/// - VARIANT: a JSON-encoded string (a string whose contents are the variant's JSON).
/// - ARRAY/MAP/STRUCT: JSON array / object / object respectively.
/// - LONG/BIGINT above 2^53: pass as a JSON string, else the value loses
///   precision as a JSON number.
///
/// Non-nullable scalar and struct fields (proto2 `required`) are presence-checked
/// at any depth — nested STRUCTs, ARRAY<STRUCT> elements, and MAP values — so a
/// record omitting one fails locally rather than at the server. Non-nullable
/// ARRAY/MAP columns map to `repeated`, which has no presence, so an omitted one
/// encodes as empty rather than failing.
/// Returns true on success; caller must free buffer with `zerobus_free_proto_bytes`.
/// On failure `*out_data` is set to NULL and `*out_len` to 0.
#[no_mangle]
pub extern "C" fn zerobus_proto_schema_encode_json(
    schema: *const CZerobusProtoSchema,
    record_json: *const c_char,
    out_data: *mut *mut u8,
    out_len: *mut usize,
    result: *mut CResult,
) -> bool {
    // Initialize outputs before ffi_guard, which returns early on a too-small
    // `result`, so every failure path leaves them null/0: a caller that frees on
    // failure then hits a no-op rather than a stale or uninitialized pointer.
    unsafe {
        if !out_data.is_null() {
            *out_data = ptr::null_mut();
        }
        if !out_len.is_null() {
            *out_len = 0;
        }
    }
    ffi_guard(result, false, move || {
        if out_data.is_null() || out_len.is_null() {
            write_error_code(
                result,
                "Output pointers are null",
                false,
                ZEROBUS_ERROR_INVALID_POINTER,
            );
            return false;
        }

        // SAFETY: caller upholds the handle contract — a valid handle not freed for
        // the duration of this call.
        let schema_ref = match unsafe { proto_schema_ref(schema) } {
            Ok(s) => s,
            Err(msg) => {
                write_error_code(result, msg, false, ZEROBUS_ERROR_INVALID_POINTER);
                return false;
            }
        };
        let json = match unsafe { c_str_to_string(record_json) } {
            Ok(s) => s,
            Err(e) => {
                write_error_code(result, e, false, input_error_code(record_json.is_null()));
                return false;
            }
        };

        let mut deserializer = serde_json::Deserializer::from_str(&json);
        // Records carry extra non-column fields; ignore them rather than erroring.
        let options = DeserializeOptions::new().deny_unknown_fields(false);
        let message = match DynamicMessage::deserialize_with_options(
            schema_ref.message.clone(),
            &mut deserializer,
            &options,
        ) {
            Ok(m) => m,
            Err(e) => {
                write_invalid_argument(result, &format!("failed to encode record: {e}"), false);
                return false;
            }
        };
        if let Err(e) = deserializer.end() {
            write_invalid_argument(
                result,
                &format!("unexpected trailing content in record JSON: {e}"),
                false,
            );
            return false;
        }

        // prost-reflect doesn't enforce proto2 `required` presence on encode, so
        // reject a record missing one here rather than emit bytes the server rejects.
        let missing = databricks_zerobus_ingest_sdk::missing_required_fields(&message);
        if !missing.is_empty() {
            write_invalid_argument(
                result,
                &format!("record missing required field(s): {}", missing.join(", ")),
                false,
            );
            return false;
        }

        let bytes = message.encode_to_vec();
        let len = bytes.len();
        // into_boxed_slice() shrinks capacity to len so the matching
        // zerobus_free_proto_bytes reconstruction is sound.
        let data_ptr = Box::into_raw(bytes.into_boxed_slice()) as *mut u8;
        unsafe {
            *out_data = data_ptr;
            *out_len = len;
        }
        write_success_result(result);
        true
    })
}

/// Free a buffer returned by `zerobus_proto_schema_encode_json`.
#[no_mangle]
pub extern "C" fn zerobus_free_proto_bytes(data: *mut u8, len: usize) {
    ffi_guard(ptr::null_mut(), (), move || {
        // An all-default record encodes to zero bytes: a non-null, zero-length
        // boxed slice. Reconstruct on `!data.is_null()` alone; gating on `len > 0`
        // would leak it.
        if !data.is_null() {
            unsafe {
                // data came from Box::into_raw(bytes.into_boxed_slice()), so
                // capacity == len and this reconstruction is sound (len 0 included).
                let _ = Box::from_raw(std::ptr::slice_from_raw_parts_mut(data, len));
            }
        }
    })
}

/// Free a handle from `zerobus_proto_schema_from_uc_json` or the
/// `zerobus_proto_schema_fetch_async` callback. Call exactly once,
/// after every other call using this handle has returned. The handle may be
/// shared by concurrent readers (`descriptor_bytes`, `encode_json`), but `free`
/// must not race any of them.
#[no_mangle]
pub extern "C" fn zerobus_proto_schema_free(schema: *mut CZerobusProtoSchema) {
    ffi_guard(ptr::null_mut(), (), move || {
        if !schema.is_null() {
            unsafe {
                // Reclaim the Box handed to C by from_uc_json and drop it.
                let _ = Box::from_raw(schema as *mut ProtoSchema);
            }
        }
    })
}
