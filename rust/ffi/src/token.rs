//! Standalone OAuth token FFI surface.

use crate::common::*;
use databricks_zerobus_ingest_sdk::schema::SchemaFetchOptions;
use databricks_zerobus_ingest_sdk::{DefaultTokenFactory, ZerobusError, ZerobusResult};
use std::ffi::CString;
use std::future::Future;
use std::os::raw::c_char;
use std::ptr;
use std::time::UNIX_EPOCH;

/// Filled by `zerobus_get_token`; release it with `zerobus_free_token`.
#[repr(C)]
pub struct CZerobusToken {
    /// NUL-terminated.
    pub access_token: *mut c_char,
    /// Unix epoch milliseconds, or 0 if the server reported no lifetime.
    pub expires_at_unix_ms: u64,
}

/// Fetch the table-scoped OAuth token the SDK uses for its streams, e.g. for a
/// Kafka client's SASL/OAUTHBEARER. Every call mints a new token. Blocks for at
/// most 30 seconds.
///
/// On success returns true and fills `out_token`. On failure returns false,
/// leaves `out_token` zeroed, and fills `result`.
#[no_mangle]
pub extern "C" fn zerobus_get_token(
    workspace_url: *const c_char,
    table_name: *const c_char,
    client_id: *const c_char,
    client_secret: *const c_char,
    workspace_id: *const c_char,
    out_token: *mut CZerobusToken,
    result: *mut CResult,
) -> bool {
    // Zero the token before ffi_guard, which returns early on a too-small
    // `result`, so every failure leaves it zeroed.
    if !out_token.is_null() {
        unsafe {
            *out_token = CZerobusToken::empty();
        }
    }
    ffi_guard(result, false, move || {
        if out_token.is_null() {
            write_error_code(
                result,
                "out_token is null",
                false,
                ZEROBUS_ERROR_INVALID_POINTER,
            );
            return false;
        }

        match unsafe {
            get_token(
                workspace_url,
                table_name,
                client_id,
                client_secret,
                workspace_id,
            )
        } {
            Ok(token) => {
                unsafe {
                    *out_token = token;
                }
                write_success_result(result);
                true
            }
            Err(err) => {
                write_result(result, err);
                false
            }
        }
    })
}

unsafe fn get_token(
    workspace_url: *const c_char,
    table_name: *const c_char,
    client_id: *const c_char,
    client_secret: *const c_char,
    workspace_id: *const c_char,
) -> Result<CZerobusToken, CResult> {
    let arg = |value: *const c_char, name: &str| {
        c_str_to_string(value).map_err(|e| {
            CResult::input_error(
                ZerobusError::InvalidArgument(format!("{name}: {e}")),
                value.is_null(),
            )
        })
    };
    let workspace_url = arg(workspace_url, "workspace_url")?;
    let table_name = arg(table_name, "table_name")?;
    let client_id = arg(client_id, "client_id")?;
    let client_secret = arg(client_secret, "client_secret")?;
    let workspace_id = arg(workspace_id, "workspace_id")?;

    let token = block_on_mint(DefaultTokenFactory::get_token_with_expiry(
        &workspace_url,
        &table_name,
        &client_id,
        &client_secret,
        &workspace_id,
        &SchemaFetchOptions::default(),
    ))
    .map_err(CResult::error)?;

    let access_token = CString::new(token.access_token).map_err(|_| {
        CResult::error(ZerobusError::InvalidUCTokenError(
            "access token contains a NUL byte".to_string(),
        ))
    })?;
    let expires_at_unix_ms = token
        .expires_at
        .and_then(|t| t.duration_since(UNIX_EPOCH).ok())
        .map(|d| u64::try_from(d.as_millis()).unwrap_or(u64::MAX))
        .unwrap_or(0);
    Ok(CZerobusToken {
        access_token: access_token.into_raw(),
        expires_at_unix_ms,
    })
}

/// Runs a mint from synchronous code. A caller already inside a Tokio runtime,
/// such as a headers provider, can't `block_on`, so there the mint gets its own
/// thread and current-thread runtime, which don't depend on the caller's
/// runtime workers being free.
fn block_on_mint<T: Send>(mint: impl Future<Output = ZerobusResult<T>> + Send) -> ZerobusResult<T> {
    if tokio::runtime::Handle::try_current().is_err() {
        return RUNTIME.block_on(mint);
    }
    std::thread::scope(|scope| {
        scope
            .spawn(|| {
                let rt = tokio::runtime::Builder::new_current_thread()
                    .enable_all()
                    .build()
                    .map_err(|e| {
                        ZerobusError::TokenFetchError(format!(
                            "failed to start a runtime for the token request: {e}"
                        ))
                    })?;
                let result = rt.block_on(mint);
                // Dropping would wait for a still-running spawn_blocking task
                // (reqwest's getaddrinfo), holding this call past the 30s bound.
                rt.shutdown_background();
                result
            })
            .join()
            .unwrap_or_else(|panic| std::panic::resume_unwind(panic))
    })
}

impl CZerobusToken {
    fn empty() -> Self {
        Self {
            access_token: ptr::null_mut(),
            expires_at_unix_ms: 0,
        }
    }
}

/// Free a token and zero it. Accepts null and an already-freed token.
#[no_mangle]
pub extern "C" fn zerobus_free_token(token: *mut CZerobusToken) {
    ffi_guard(ptr::null_mut(), (), move || {
        if token.is_null() {
            return;
        }
        unsafe {
            let token = &mut *token;
            if !token.access_token.is_null() {
                drop(CString::from_raw(token.access_token));
            }
            *token = CZerobusToken::empty();
        }
    })
}

#[cfg(test)]
pub(crate) mod token_tests {
    use super::*;
    use crate::zerobus_free_error_message;
    use std::ffi::CStr;
    use std::io::{Read, Write};
    use std::net::TcpListener;
    use std::time::{Duration, SystemTime};

    pub(crate) fn serve_once(status: &str, body: &'static str) -> String {
        let listener = TcpListener::bind("127.0.0.1:0").unwrap();
        let url = format!("http://{}", listener.local_addr().unwrap());
        let response = format!(
            "HTTP/1.1 {status}\r\nContent-Type: application/json\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{body}",
            body.len()
        );
        std::thread::spawn(move || {
            let (mut socket, _) = listener.accept().unwrap();
            let mut request = Vec::new();
            let mut buf = [0u8; 4096];
            while !request.windows(4).any(|w| w == b"\r\n\r\n") {
                let n = socket.read(&mut buf).unwrap();
                if n == 0 {
                    return;
                }
                request.extend_from_slice(&buf[..n]);
            }
            socket.write_all(response.as_bytes()).unwrap();
        });
        url
    }

    fn get_token(url: &str) -> (bool, CZerobusToken, CResult) {
        let c = |s: &str| CString::new(s).unwrap();
        let (url, table) = (c(url), c("c.s.t"));
        let (id, secret, ws) = (c("id"), c("secret"), c("ws"));
        let mut token = CZerobusToken {
            access_token: ptr::null_mut(),
            expires_at_unix_ms: 42,
        };
        let mut result = CResult::success();
        let ok = zerobus_get_token(
            url.as_ptr(),
            table.as_ptr(),
            id.as_ptr(),
            secret.as_ptr(),
            ws.as_ptr(),
            &mut token,
            &mut result,
        );
        (ok, token, result)
    }

    #[test]
    fn returns_token_and_expiry() {
        let url = serve_once(
            "200 OK",
            r#"{"access_token":"tok","token_type":"Bearer","expires_in":3600}"#,
        );
        let before = SystemTime::now();
        let (ok, mut token, result) = get_token(&url);
        let after = SystemTime::now();

        assert!(ok && result.success);
        assert_eq!(
            unsafe { CStr::from_ptr(token.access_token) }.to_str(),
            Ok("tok")
        );
        let ms = |t: SystemTime| {
            (t + Duration::from_secs(3600))
                .duration_since(UNIX_EPOCH)
                .unwrap()
                .as_millis() as u64
        };
        assert!(token.expires_at_unix_ms >= ms(before) && token.expires_at_unix_ms <= ms(after));

        zerobus_free_token(&mut token);
        assert!(token.access_token.is_null());
    }

    #[test]
    fn works_from_inside_the_runtime() {
        // A headers provider runs inside RUNTIME, where a nested block_on would
        // panic: within stream creation's block_on, or on a worker in recovery.
        let mint = |url: String| -> Result<(), String> {
            let (ok, mut token, result) = get_token(&url);
            zerobus_free_token(&mut token);
            if ok {
                return Ok(());
            }
            let message = unsafe { CStr::from_ptr(result.error_message) }
                .to_string_lossy()
                .into_owned();
            zerobus_free_error_message(result.error_message);
            Err(message)
        };
        let body = r#"{"access_token":"tok","token_type":"Bearer","expires_in":3600}"#;

        let url = serve_once("200 OK", body);
        RUNTIME.block_on(async { mint(url) }).unwrap();

        let url = serve_once("200 OK", body);
        RUNTIME
            .block_on(RUNTIME.spawn(async move { mint(url) }))
            .unwrap()
            .unwrap();
    }

    #[test]
    fn rejected_request_is_not_retryable() {
        let url = serve_once("401 Unauthorized", r#"{"error":"invalid_client"}"#);
        let (ok, token, result) = get_token(&url);

        assert!(!ok && !result.success && !result.is_retryable);
        let message = unsafe { CStr::from_ptr(result.error_message) }.to_string_lossy();
        assert!(message.contains("401"));
        assert!(token.access_token.is_null());
        assert_eq!(token.expires_at_unix_ms, 0);
        zerobus_free_error_message(result.error_message);
    }

    #[test]
    fn classifies_the_failed_input() {
        let c = |s: &str| CString::new(s).unwrap();
        let bad_url = CString::from_vec_with_nul(b"\xff\0".to_vec()).unwrap();
        let (table, id, secret, ws) = (c("c.s.t"), c("id"), c("secret"), c("ws"));

        // The workspace URL fails first. The NULL secret must not change its code.
        let cases = [
            (
                ptr::null(),
                secret.as_ptr(),
                crate::ZEROBUS_ERROR_INVALID_POINTER,
                "Invalid argument: workspace_url: Null pointer passed.",
            ),
            (
                bad_url.as_ptr(),
                ptr::null(),
                crate::ZEROBUS_ERROR_INVALID_ARGUMENT,
                "Invalid argument: workspace_url: Invalid UTF-8 string.",
            ),
        ];
        for (workspace_url, client_secret, code, message) in cases {
            let mut token = CZerobusToken::empty();
            let mut result = CResult::success();
            let ok = zerobus_get_token(
                workspace_url,
                table.as_ptr(),
                id.as_ptr(),
                client_secret,
                ws.as_ptr(),
                &mut token,
                &mut result,
            );

            assert!(!ok && !result.success && !result.is_retryable);
            assert_eq!(result.error_code, code);
            assert_eq!(
                unsafe { CStr::from_ptr(result.error_message) }.to_str(),
                Ok(message)
            );
            assert!(token.access_token.is_null());
            zerobus_free_error_message(result.error_message);
        }
    }

    #[test]
    fn throttled_request_is_retryable_token_unavailable() {
        let url = serve_once("429 Too Many Requests", "{}");
        let (ok, token, result) = get_token(&url);

        assert!(!ok && !result.success && result.is_retryable);
        assert_eq!(
            result.error_code,
            crate::ZEROBUS_ERROR_TOKEN_TEMPORARILY_UNAVAILABLE
        );
        assert_eq!(result.grpc_code, -1);
        assert!(token.access_token.is_null());
        zerobus_free_error_message(result.error_message);
    }
}
