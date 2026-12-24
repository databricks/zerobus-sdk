//! `ZerobusSdkBuilder` FFI surface.

use crate::common::*;
use crate::logging::init_logging;
use databricks_zerobus_ingest_sdk::{NoTlsConfig, TlsSettings, ZerobusSdk, ZerobusSdkBuilder};
use std::ffi::CStr;
use std::os::raw::c_char;
use std::path::PathBuf;
use std::ptr;
use std::sync::Arc;
use std::time::Duration;

#[derive(Clone, Copy, PartialEq, Eq)]
enum TlsChoice {
    Default,
    Configured,
    Disabled,
}

/// The FFI builder keeps TLS settings so setters can validate inputs without
/// changing the builder on failure. `tls_choice` tracks the last TLS call.
struct SdkBuilderAlloc {
    builder: ZerobusSdkBuilder,
    tls_settings: TlsSettings,
    tls_choice: TlsChoice,
}

impl Default for SdkBuilderAlloc {
    fn default() -> Self {
        Self {
            builder: ZerobusSdk::builder(),
            tls_settings: TlsSettings::new(),
            tls_choice: TlsChoice::Default,
        }
    }
}

impl SdkBuilderAlloc {
    fn endpoint(mut self, value: String) -> Self {
        self.builder = self.builder.endpoint(value);
        self
    }

    fn unity_catalog_url(mut self, value: String) -> Self {
        self.builder = self.builder.unity_catalog_url(value);
        self
    }

    fn sdk_identifier(mut self, value: String) -> Self {
        self.builder = self.builder.sdk_identifier(value);
        self
    }

    fn application_name(mut self, value: String) -> Self {
        self.builder = self.builder.application_name(value);
        self
    }

    fn producer_id(mut self, value: String) -> Self {
        self.builder = self.builder.producer_id(value);
        self
    }

    fn connection_per_stream(mut self, enabled: bool) -> Self {
        self.builder = self.builder.connection_per_stream(enabled);
        self
    }

    fn token_cache_enabled(mut self, enabled: bool) -> Self {
        self.builder = self.builder.token_cache_enabled(enabled);
        self
    }

    fn token_refresh_buffer(mut self, buffer: Duration) -> Self {
        self.builder = self.builder.token_refresh_buffer(buffer);
        self
    }

    fn disable_tls(mut self) -> Self {
        self.tls_choice = TlsChoice::Disabled;
        self
    }

    fn tls_ca_certificate_pem(mut self, pem: Vec<u8>) -> Self {
        self.tls_settings = self.tls_settings.with_ca_certificate_pem(pem);
        self.tls_choice = TlsChoice::Configured;
        self
    }

    fn tls_ca_certificate_file(mut self, path: PathBuf) -> Self {
        self.tls_settings = self.tls_settings.with_ca_certificate_file(path);
        self.tls_choice = TlsChoice::Configured;
        self
    }

    fn tls_client_identity_pem(mut self, cert: Vec<u8>, key: Vec<u8>) -> Self {
        self.tls_settings = self.tls_settings.with_client_identity_pem(cert, key);
        self.tls_choice = TlsChoice::Configured;
        self
    }

    fn tls_client_identity_files(mut self, cert: PathBuf, key: PathBuf) -> Self {
        self.tls_settings = self.tls_settings.with_client_identity_files(cert, key);
        self.tls_choice = TlsChoice::Configured;
        self
    }

    fn tls_domain_name(mut self, domain_name: String) -> Self {
        self.tls_settings = self.tls_settings.with_domain_name(domain_name);
        self.tls_choice = TlsChoice::Configured;
        self
    }

    fn tls_without_native_roots(mut self) -> Self {
        self.tls_settings = self.tls_settings.without_native_roots();
        self.tls_choice = TlsChoice::Configured;
        self
    }

    fn build(self) -> Result<ZerobusSdk, databricks_zerobus_ingest_sdk::ZerobusError> {
        let builder = match self.tls_choice {
            TlsChoice::Default => self.builder,
            TlsChoice::Configured => self.builder.tls_config(Arc::new(self.tls_settings)),
            TlsChoice::Disabled => self.builder.tls_config(Arc::new(NoTlsConfig)),
        };
        builder.build()
    }
}

/// Writes the non-retryable invalid-pointer error for a NULL builder.
fn write_null_builder(result: *mut CResult) {
    write_error_code(
        result,
        "Builder pointer is null",
        false,
        ZEROBUS_ERROR_INVALID_POINTER,
    );
}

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

/// SAFETY: `b` must be a valid pointer from `_new` that hasn't been consumed
/// or freed.
///
/// `mem::take` keeps the slot valid (never dangling) even if `f` panics, so a
/// caught panic can't cause a use-after-free. But `taken` is moved into `f`, so
/// a panic inside `f` drops the in-flight configuration and leaves the slot
/// holding a default builder. A builder that survives a caught setter panic must
/// be treated as invalidated and discarded via `_free`, not reused.
unsafe fn with_builder<F>(b: *mut CZerobusSdkBuilder, f: F)
where
    F: FnOnce(SdkBuilderAlloc) -> SdkBuilderAlloc,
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
        let boxed: Box<SdkBuilderAlloc> = Box::default();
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

/// Disables TLS. TLS is on by default. The last call between this function
/// and any TLS setter wins: a later TLS setter turns TLS on again with the
/// settings of all earlier TLS setters. TLS settings apply to an `https://`
/// endpoint or one with no scheme. An `http://` endpoint is always plaintext:
/// TLS settings do not protect it, but TLS settings the SDK cannot read or use
/// still fail stream creation. No-op on null.
#[no_mangle]
pub extern "C" fn zerobus_sdk_builder_disable_tls(builder: *mut CZerobusSdkBuilder) {
    ffi_guard(ptr::null_mut(), (), move || unsafe {
        with_builder(builder, SdkBuilderAlloc::disable_tls)
    })
}

/// Adds a CA certificate in PEM format for the Zerobus channel. Repeat this
/// call to add more CAs. `pem` must point to `pem_len` readable bytes; they are
/// copied before return. The data is checked when a stream connects; invalid
/// data fails with a non-retryable error, unless the settings also use files
/// (then the error is retryable). PEM data with no certificate is ignored, and
/// fails only when no trusted CA is left (system CA certificates off). This
/// setter turns TLS on, and the last call between it and
/// `zerobus_sdk_builder_disable_tls` wins.
#[no_mangle]
pub extern "C" fn zerobus_sdk_builder_tls_ca_certificate_pem(
    builder: *mut CZerobusSdkBuilder,
    pem: *const u8,
    pem_len: usize,
    result: *mut CResult,
) -> bool {
    ffi_guard(result, false, move || {
        if builder.is_null() {
            write_null_builder(result);
            return false;
        }
        if pem.is_null() {
            write_error_code(
                result,
                "Invalid argument: Null pointer passed.",
                false,
                input_error_code(true),
            );
            return false;
        }
        if pem_len == 0 {
            write_invalid_argument(result, "TLS CA certificate PEM must not be empty", false);
            return false;
        }
        let pem = unsafe { std::slice::from_raw_parts(pem, pem_len) }.to_vec();
        unsafe { with_builder(builder, |b| b.tls_ca_certificate_pem(pem)) };
        write_success_result(result);
        true
    })
}

/// Adds CA certificates from a PEM file for the Zerobus channel. Repeat this
/// call to add more files. The path is copied before return. The file is read
/// when a stream connects and again on each connect, so a changed file is used
/// on the next connect or reconnect. A missing, unreadable or non-regular file,
/// or one larger than 1 MiB, fails with a non-retryable invalid-argument error.
/// Content the SDK cannot use, such as a malformed certificate, fails with a
/// retryable channel-creation error. A file with no certificate is ignored like
/// CA PEM data, unless it leaves no trusted CA; then it fails with that
/// retryable error. If the SDK cannot read or use the file when it reuses a
/// gRPC channel, it keeps that channel and logs a warning. Use an absolute
/// path, because the SDK resolves a relative path when it opens the channel.
/// This setter turns TLS on, and the last call between it and
/// `zerobus_sdk_builder_disable_tls` wins.
#[no_mangle]
pub extern "C" fn zerobus_sdk_builder_tls_ca_certificate_file(
    builder: *mut CZerobusSdkBuilder,
    path: *const c_char,
    result: *mut CResult,
) -> bool {
    ffi_guard(result, false, move || {
        if builder.is_null() {
            write_null_builder(result);
            return false;
        }
        let path = match unsafe { required_c_str(path) } {
            Ok(path) if !path.is_empty() => PathBuf::from(path),
            Ok(_) => {
                write_invalid_argument(result, "TLS CA certificate path must not be empty", false);
                return false;
            }
            Err(err) => {
                write_result(result, err);
                return false;
            }
        };
        unsafe { with_builder(builder, |b| b.tls_ca_certificate_file(path)) };
        write_success_result(result);
        true
    })
}

/// Sets the client certificate chain and private key for mutual TLS, in PEM
/// bytes. This replaces any earlier identity. `cert` and `key` must point to
/// `cert_len` and `key_len` readable bytes; they are copied before return. The
/// data is checked when a stream connects; invalid data fails with a
/// non-retryable error, unless the settings also use files (then the error is
/// retryable). This setter turns TLS on, and the last call between it and
/// `zerobus_sdk_builder_disable_tls` wins.
#[no_mangle]
pub extern "C" fn zerobus_sdk_builder_tls_client_identity_pem(
    builder: *mut CZerobusSdkBuilder,
    cert: *const u8,
    cert_len: usize,
    key: *const u8,
    key_len: usize,
    result: *mut CResult,
) -> bool {
    ffi_guard(result, false, move || {
        if builder.is_null() {
            write_null_builder(result);
            return false;
        }
        if cert.is_null() {
            write_error_code(
                result,
                "Invalid argument: Null pointer passed.",
                false,
                input_error_code(true),
            );
            return false;
        }
        if cert_len == 0 {
            write_invalid_argument(
                result,
                "TLS client certificate PEM must not be empty",
                false,
            );
            return false;
        }
        if key.is_null() {
            write_error_code(
                result,
                "Invalid argument: Null pointer passed.",
                false,
                input_error_code(true),
            );
            return false;
        }
        if key_len == 0 {
            write_invalid_argument(result, "TLS client key PEM must not be empty", false);
            return false;
        }
        let cert = unsafe { std::slice::from_raw_parts(cert, cert_len) }.to_vec();
        let key = unsafe { std::slice::from_raw_parts(key, key_len) }.to_vec();
        unsafe { with_builder(builder, |b| b.tls_client_identity_pem(cert, key)) };
        write_success_result(result);
        true
    })
}

/// Sets the client certificate chain and private key for mutual TLS from two
/// PEM files. This replaces any earlier identity. The paths are copied before
/// return. The files are read when a stream connects and again on each
/// connect, so changed files are used on the next connect or reconnect. A
/// missing, unreadable or non-regular file, or one larger than 1 MiB, fails with
/// a non-retryable invalid-argument error. Content the SDK cannot use, such as
/// a certificate that does not match its key, fails with a retryable
/// channel-creation error. If the SDK cannot read or use the files when it
/// reuses a gRPC channel, it keeps that channel and logs a warning. Replace
/// the certificate and the key together: write both into a new directory, then
/// switch a symbolic link to that directory. Use absolute paths, because the
/// SDK resolves a relative path when it opens the channel.
/// This setter turns TLS on, and the last call between it and
/// `zerobus_sdk_builder_disable_tls` wins.
#[no_mangle]
pub extern "C" fn zerobus_sdk_builder_tls_client_identity_files(
    builder: *mut CZerobusSdkBuilder,
    cert_path: *const c_char,
    key_path: *const c_char,
    result: *mut CResult,
) -> bool {
    ffi_guard(result, false, move || {
        if builder.is_null() {
            write_null_builder(result);
            return false;
        }
        let cert_path = match unsafe { required_c_str(cert_path) } {
            Ok(path) if !path.is_empty() => PathBuf::from(path),
            Ok(_) => {
                write_invalid_argument(
                    result,
                    "TLS client certificate path must not be empty",
                    false,
                );
                return false;
            }
            Err(err) => {
                write_result(result, err);
                return false;
            }
        };
        let key_path = match unsafe { required_c_str(key_path) } {
            Ok(path) if !path.is_empty() => PathBuf::from(path),
            Ok(_) => {
                write_invalid_argument(result, "TLS client key path must not be empty", false);
                return false;
            }
            Err(err) => {
                write_result(result, err);
                return false;
            }
        };
        unsafe {
            with_builder(builder, |b| {
                b.tls_client_identity_files(cert_path, key_path)
            })
        };
        write_success_result(result);
        true
    })
}

/// Sets the name the server certificate is checked against: a DNS name or an
/// IP address, with no scheme or port. This replaces any earlier domain name.
/// The value is copied before return. Any other value, such as
/// `https://host:443`, fails at once with a non-retryable invalid-argument
/// error that names the value. This setter turns TLS on, and the last call
/// between it and `zerobus_sdk_builder_disable_tls` wins.
#[no_mangle]
pub extern "C" fn zerobus_sdk_builder_tls_domain_name(
    builder: *mut CZerobusSdkBuilder,
    domain_name: *const c_char,
    result: *mut CResult,
) -> bool {
    ffi_guard(result, false, move || {
        if builder.is_null() {
            write_null_builder(result);
            return false;
        }
        let domain_name = match unsafe { required_c_str(domain_name) } {
            Ok(name) if name.is_empty() => {
                write_invalid_argument(result, "TLS domain name must not be empty", false);
                return false;
            }
            // The core checks the name the same way when a stream connects.
            Ok(name) => {
                if let Err(err) = rustls_pki_types::ServerName::try_from(name.as_str()) {
                    let message = format!(
                        "TLS domain name {name:?} is not a DNS name or an IP address: {err}"
                    );
                    write_invalid_argument(result, &message, false);
                    return false;
                }
                name
            }
            Err(err) => {
                write_result(result, err);
                return false;
            }
        };
        unsafe { with_builder(builder, |b| b.tls_domain_name(domain_name)) };
        write_success_result(result);
        true
    })
}

/// Stops the Zerobus channel from trusting the system CA certificates. Add a CA
/// certificate when you use it: with no CA certificate, opening a stream fails
/// with a non-retryable invalid-argument error. There is no call that turns the
/// system CA certificates on again. It does not change the OAuth token request
/// to the workspace URL. This setter turns TLS on, and the last call between
/// it and `zerobus_sdk_builder_disable_tls` wins.
#[no_mangle]
pub extern "C" fn zerobus_sdk_builder_tls_without_native_roots(
    builder: *mut CZerobusSdkBuilder,
    result: *mut CResult,
) -> bool {
    ffi_guard(result, false, move || {
        if builder.is_null() {
            write_null_builder(result);
            return false;
        }
        unsafe { with_builder(builder, SdkBuilderAlloc::tls_without_native_roots) };
        write_success_result(result);
        true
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
            write_null_builder(result);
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
