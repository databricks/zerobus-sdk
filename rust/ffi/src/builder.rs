//! `ZerobusSdkBuilder` FFI surface.

use crate::common::*;
use crate::logging::init_logging;
use databricks_zerobus_ingest_sdk::{NoTlsConfig, TlsSettings, ZerobusSdk, ZerobusSdkBuilder};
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
struct SdkBuilderAlloc {
    inner: ZerobusSdkBuilder,
    tls: Option<TlsSettings>,
    disable_tls: bool,
}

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
    let slot = &mut (*(b as *mut SdkBuilderAlloc)).inner;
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
        let boxed: Box<SdkBuilderAlloc> = Box::new(SdkBuilderAlloc {
            inner: ZerobusSdk::builder(),
            tls: None,
            disable_tls: false,
        });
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
    ffi_guard(ptr::null_mut(), (), move || {
        // SAFETY: the builder is exclusively held until build or free.
        if let Some(state) = unsafe { builder.cast::<SdkBuilderAlloc>().as_mut() } {
            state.disable_tls = true;
        }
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
        let state = *unsafe { Box::from_raw(builder as *mut SdkBuilderAlloc) };
        let inner = match (state.disable_tls, state.tls) {
            (true, Some(_)) => {
                write_invalid_argument(
                    result,
                    "Cannot disable TLS when TLS settings are configured",
                    false,
                );
                return ptr::null_mut();
            }
            (true, None) => state.inner.tls_config(Arc::new(NoTlsConfig)),
            (false, Some(settings)) => state.inner.tls_config(Arc::new(settings)),
            (false, None) => state.inner,
        };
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

fn configure_tls(
    builder: *mut CZerobusSdkBuilder,
    result: *mut CResult,
    update: impl FnOnce(TlsSettings) -> Result<TlsSettings, CResult>,
) -> bool {
    // SAFETY: setters require exclusive access to the live builder.
    let Some(state) = (unsafe { builder.cast::<SdkBuilderAlloc>().as_mut() }) else {
        write_error_code(
            result,
            "Builder pointer is null",
            false,
            ZEROBUS_ERROR_INVALID_POINTER,
        );
        return false;
    };
    // Preserve the previous trust configuration if parsing the arguments fails.
    match update(state.tls.clone().unwrap_or_default()) {
        Ok(settings) => {
            state.tls = Some(settings);
            write_success_result(result);
            true
        }
        Err(error) => {
            write_result(result, error);
            false
        }
    }
}

/// Trust an additional CA certificate in PEM format. May be called repeatedly.
/// Strings must be NUL-terminated UTF-8 and are copied during the call.
/// Incompatible with disabling TLS. Returns false on invalid input.
#[no_mangle]
pub extern "C" fn zerobus_sdk_builder_tls_ca_certificate_pem(
    builder: *mut CZerobusSdkBuilder,
    pem: *const c_char,
    result: *mut CResult,
) -> bool {
    ffi_guard(result, false, move || {
        configure_tls(builder, result, |settings| {
            // SAFETY: the caller supplies NUL-terminated strings valid for this call.
            Ok(settings.with_ca_certificate_pem(unsafe { required_c_str(pem)? }))
        })
    })
}

/// Trust a PEM CA file. The core checks the file again before connecting or reusing a channel.
/// Strings must be NUL-terminated UTF-8 and are copied during the call.
/// Incompatible with disabling TLS. Returns false on invalid input.
#[no_mangle]
pub extern "C" fn zerobus_sdk_builder_tls_ca_certificate_file(
    builder: *mut CZerobusSdkBuilder,
    path: *const c_char,
    result: *mut CResult,
) -> bool {
    ffi_guard(result, false, move || {
        configure_tls(builder, result, |settings| {
            // SAFETY: the caller supplies NUL-terminated strings valid for this call.
            Ok(settings.with_ca_certificate_file(unsafe { required_c_str(path)? }))
        })
    })
}

/// Set the client certificate chain and matching private key as PEM for mutual TLS.
/// Strings must be NUL-terminated UTF-8 and are copied during the call.
/// Incompatible with disabling TLS. Returns false on invalid input.
#[no_mangle]
pub extern "C" fn zerobus_sdk_builder_tls_client_identity_pem(
    builder: *mut CZerobusSdkBuilder,
    certificate: *const c_char,
    private_key: *const c_char,
    result: *mut CResult,
) -> bool {
    ffi_guard(result, false, move || {
        configure_tls(builder, result, |settings| {
            // SAFETY: the caller supplies NUL-terminated strings valid for this call.
            Ok(
                settings
                    .with_client_identity_pem(unsafe { required_c_str(certificate)? }, unsafe {
                        required_c_str(private_key)?
                    }),
            )
        })
    })
}

/// Set PEM file paths for mutual TLS. The core checks the files again on reconnect.
/// Strings must be NUL-terminated UTF-8 and are copied during the call.
/// Incompatible with disabling TLS. Returns false on invalid input.
#[no_mangle]
pub extern "C" fn zerobus_sdk_builder_tls_client_identity_files(
    builder: *mut CZerobusSdkBuilder,
    certificate_path: *const c_char,
    private_key_path: *const c_char,
    result: *mut CResult,
) -> bool {
    ffi_guard(result, false, move || {
        configure_tls(builder, result, |settings| {
            // SAFETY: the caller supplies NUL-terminated strings valid for this call.
            Ok(settings
                .with_client_identity_files(unsafe { required_c_str(certificate_path)? }, unsafe {
                    required_c_str(private_key_path)?
                }))
        })
    })
}

/// Override the TLS server name used for certificate verification and SNI.
/// Strings must be NUL-terminated UTF-8 and are copied during the call.
/// Incompatible with disabling TLS. Returns false on invalid input.
#[no_mangle]
pub extern "C" fn zerobus_sdk_builder_tls_domain_name(
    builder: *mut CZerobusSdkBuilder,
    domain_name: *const c_char,
    result: *mut CResult,
) -> bool {
    ffi_guard(result, false, move || {
        configure_tls(builder, result, |settings| {
            // SAFETY: the caller supplies NUL-terminated strings valid for this call.
            Ok(settings.with_domain_name(unsafe { required_c_str(domain_name)? }))
        })
    })
}

/// Trust only explicitly supplied CAs, excluding operating system roots.
/// Incompatible with disabling TLS. Returns false on invalid input.
#[no_mangle]
pub extern "C" fn zerobus_sdk_builder_tls_without_native_roots(
    builder: *mut CZerobusSdkBuilder,
    result: *mut CResult,
) -> bool {
    ffi_guard(result, false, move || {
        configure_tls(builder, result, |settings| {
            Ok(settings.without_native_roots())
        })
    })
}
