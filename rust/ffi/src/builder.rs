//! `ZerobusSdkBuilder` FFI surface.

use crate::common::*;
use crate::logging::init_logging;
use databricks_zerobus_ingest_sdk::{NoTlsConfig, ZerobusSdk, ZerobusSdkBuilder};
use std::ffi::CStr;
use std::os::raw::c_char;
use std::ptr;
use std::sync::Arc;
use std::time::Duration;

// ============================================================================
// ZerobusSdkBuilder FFI
// ============================================================================
//
// C-builder mirroring the Rust `ZerobusSdkBuilder`. New options are added as
// additive setter functions — no ABI breaks.
//
// Lifecycle: `_new` → zero or more `_<setter>` calls → `_build` (consumes) or
// `_free` (abandon). Single-owner; not safe to share across threads.

/// Opaque handle for an SDK builder. Allocated by `_new`, consumed by
/// `_build`, or dropped by `_free`. Must not be used after either finalizer.
#[repr(C)]
pub struct CZerobusSdkBuilder {
    _private: [u8; 0],
}

/// Concrete type behind `*mut CZerobusSdkBuilder`. All cast sites in this
/// module must agree on this alias.
type SdkBuilderAlloc = ZerobusSdkBuilder;

/// SAFETY: `b` must be a valid pointer from `_new` that hasn't been consumed
/// or freed.
///
/// `mem::take` keeps the slot valid (never dangling) even if `f` panics, so a
/// caught panic can't cause a use-after-free. But `taken` is moved into `f`, so
/// a panic inside `f` drops the in-flight configuration and leaves the slot
/// holding a default builder. These setters return `void`, so the caller cannot
/// observe this — a builder that has survived a caught setter panic must be
/// treated as invalidated (its accumulated config is lost) and discarded via
/// `_free`, not reused.
unsafe fn with_builder<F>(b: *mut CZerobusSdkBuilder, f: F)
where
    F: FnOnce(ZerobusSdkBuilder) -> ZerobusSdkBuilder,
{
    if b.is_null() {
        return;
    }
    let slot = &mut *(b as *mut SdkBuilderAlloc);
    let taken = std::mem::take(slot);
    *slot = f(taken);
}

/// Allocates a new SDK builder. Must be terminated by exactly one of
/// `_build` or `_free`.
#[no_mangle]
pub extern "C" fn zerobus_sdk_builder_new() -> *mut CZerobusSdkBuilder {
    // No CResult out-param: a caught panic surfaces as a NULL handle.
    ffi_guard(ptr::null_mut(), ptr::null_mut(), || {
        let _ = init_logging();
        let boxed: Box<SdkBuilderAlloc> = Box::new(ZerobusSdk::builder());
        Box::into_raw(boxed) as *mut CZerobusSdkBuilder
    })
}

/// Sets the Zerobus gRPC endpoint URL (required). No-op on null.
#[no_mangle]
pub extern "C" fn zerobus_sdk_builder_endpoint(
    builder: *mut CZerobusSdkBuilder,
    value: *const c_char,
) {
    ffi_guard(ptr::null_mut(), (), move || {
        if value.is_null() {
            return;
        }
        let s = match unsafe { c_str_to_string(value) } {
            Ok(s) => s,
            Err(_) => return,
        };
        unsafe { with_builder(builder, |b| b.endpoint(s)) }
    })
}

/// Sets the workspace URL (used for Unity Catalog and OAuth). Optional with a
/// custom headers provider or a personal access token
/// (`zerobus_sdk_create_stream_with_pat[_async]`). No-op on null.
#[no_mangle]
pub extern "C" fn zerobus_sdk_builder_unity_catalog_url(
    builder: *mut CZerobusSdkBuilder,
    value: *const c_char,
) {
    ffi_guard(ptr::null_mut(), (), move || {
        if value.is_null() {
            return;
        }
        let s = match unsafe { c_str_to_string(value) } {
            Ok(s) => s,
            Err(_) => return,
        };
        unsafe { with_builder(builder, |b| b.unity_catalog_url(s)) }
    })
}

/// Overrides the SDK prefix of the `user-agent` header (default
/// `zerobus-sdk-rs/<version>`). Wrappers pass their own identifier here.
/// Null and empty values are no-ops.
#[no_mangle]
pub extern "C" fn zerobus_sdk_builder_sdk_identifier(
    builder: *mut CZerobusSdkBuilder,
    value: *const c_char,
) {
    ffi_guard(ptr::null_mut(), (), move || {
        if value.is_null() {
            return;
        }
        let s = match unsafe { c_str_to_string(value) } {
            Ok(s) if !s.is_empty() => s,
            _ => return,
        };
        unsafe { with_builder(builder, |b| b.sdk_identifier(s)) }
    })
}

/// Appends an application identifier to the `user-agent` header. The SDK value
/// becomes `<sdk_identifier>[ producer/<id>][ <application_name>]`. Null and
/// empty values are no-ops.
#[no_mangle]
pub extern "C" fn zerobus_sdk_builder_application_name(
    builder: *mut CZerobusSdkBuilder,
    value: *const c_char,
) {
    ffi_guard(ptr::null_mut(), (), move || {
        if value.is_null() {
            return;
        }
        let s = match unsafe { c_str_to_string(value) } {
            Ok(s) if !s.is_empty() => s,
            _ => return,
        };
        unsafe { with_builder(builder, |b| b.application_name(s)) }
    })
}

/// Sets a producer id: the name of the application or component that writes
/// the data. Unlike `zerobus_sdk_builder_application_name`, which names the
/// client software and its version (for example `my-app/1.0`), the producer id
/// is a stable name for the writer, with no version. It is sent as a
/// `producer/<id>` token in the `user-agent` header, right after the SDK prefix:
/// `<sdk_identifier>[ producer/<id>][ <application_name>]`.
/// `zerobus_sdk_builder_build` fails if it is not valid UTF-8. It trims the id,
/// treats a blank value as no producer id, then fails if it is longer than 128
/// bytes or holds a byte other than an ASCII letter, digit or one of
/// ``!#$%&'*+-.^_`|~/``. It also fails if a producer id is set and the
/// application name is not ASCII. A `user-agent` from a headers provider must
/// be ASCII: the SDK does not check it, and the server drops a non-ASCII
/// `user-agent`. If it holds a `producer/` token, the server uses that token,
/// not the one set with `zerobus_sdk_builder_producer_id`. The last call wins.
/// A `user-agent` from a headers provider is sent before the SDK value in the
/// same header. Null is a no-op.
#[no_mangle]
pub extern "C" fn zerobus_sdk_builder_producer_id(
    builder: *mut CZerobusSdkBuilder,
    value: *const c_char,
) {
    ffi_guard(ptr::null_mut(), (), move || {
        if value.is_null() {
            return;
        }
        // Invalid UTF-8 becomes U+FFFD, which build() rejects, so a bad id
        // fails loudly instead of being dropped.
        let s = unsafe { CStr::from_ptr(value) }
            .to_string_lossy()
            .into_owned();
        unsafe { with_builder(builder, |b| b.producer_id(s)) }
    })
}

/// Controls whether each JSON/protobuf stream receives a dedicated gRPC
/// connection. Enabled by default. Set to false to share one connection across
/// all streams created from the SDK. No-op on null.
#[no_mangle]
pub extern "C" fn zerobus_sdk_builder_connection_per_stream(
    builder: *mut CZerobusSdkBuilder,
    enabled: bool,
) {
    ffi_guard(ptr::null_mut(), (), move || unsafe {
        with_builder(builder, |b| b.connection_per_stream(enabled))
    })
}

/// Enables or disables caching of tokens minted by the built-in OAuth and
/// federated authentication paths. Enabled by default. Has no effect on
/// personal access token authentication, which sends a fixed token. No-op on
/// null.
#[no_mangle]
pub extern "C" fn zerobus_sdk_builder_token_cache_enabled(
    builder: *mut CZerobusSdkBuilder,
    enabled: bool,
) {
    ffi_guard(ptr::null_mut(), (), move || unsafe {
        with_builder(builder, |b| b.token_cache_enabled(enabled))
    })
}

/// Sets the refresh buffer, in milliseconds: a cached token is re-minted on
/// the next stream creation once it is within this buffer of its expiry.
/// Default 300000 (5 minutes). The actual lead time is capped at half the
/// cached token's lifetime. Applies to the built-in OAuth and
/// federated authentication paths; has no effect on personal access token
/// authentication, or when token caching is disabled. No-op on null.
#[no_mangle]
pub extern "C" fn zerobus_sdk_builder_token_refresh_buffer_ms(
    builder: *mut CZerobusSdkBuilder,
    buffer_ms: u64,
) {
    ffi_guard(ptr::null_mut(), (), move || unsafe {
        with_builder(builder, |b| {
            b.token_refresh_buffer(Duration::from_millis(buffer_ms))
        })
    })
}

/// Selects a no-TLS gRPC channel. TLS is on by default.
#[no_mangle]
pub extern "C" fn zerobus_sdk_builder_disable_tls(builder: *mut CZerobusSdkBuilder) {
    ffi_guard(ptr::null_mut(), (), move || unsafe {
        with_builder(builder, |b| b.tls_config(Arc::new(NoTlsConfig)))
    })
}

/// Consumes the builder and returns a `CZerobusSdk*`, or NULL on error.
/// Frees the builder on both paths — any further use of the pointer is
/// undefined behavior. Null `builder` writes an error to `result`.
#[no_mangle]
pub extern "C" fn zerobus_sdk_builder_build(
    builder: *mut CZerobusSdkBuilder,
    result: *mut CResult,
) -> *mut CZerobusSdk {
    if !result_size_valid(result) {
        zerobus_sdk_builder_free(builder);
        return ptr::null_mut();
    }
    ffi_guard(result, ptr::null_mut(), move || {
        if builder.is_null() {
            write_error_code(
                result,
                "Builder pointer is null",
                false,
                ZEROBUS_ERROR_INVALID_POINTER,
            );
            return ptr::null_mut();
        }
        // Reclaim ownership of the builder Box so it is dropped on every path,
        // mirroring the Rust builder's consume-on-build semantics.
        let inner = *unsafe { Box::from_raw(builder as *mut SdkBuilderAlloc) };
        match inner.build() {
            Ok(sdk) => {
                write_success_result(result);
                Arc::into_raw(Arc::new(sdk)) as *mut CZerobusSdk
            }
            Err(err) => {
                write_result(result, CResult::error(err));
                ptr::null_mut()
            }
        }
    })
}

/// Drops an unconsumed builder. No-op on null.
#[no_mangle]
pub extern "C" fn zerobus_sdk_builder_free(builder: *mut CZerobusSdkBuilder) {
    ffi_guard(ptr::null_mut(), (), move || {
        if !builder.is_null() {
            unsafe {
                let _ = Box::from_raw(builder as *mut SdkBuilderAlloc);
            }
        }
    })
}
