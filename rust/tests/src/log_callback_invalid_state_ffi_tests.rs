//! Process-level check of the foreign-subscriber error from the native log callback.

use std::ffi::c_void;
use std::ptr;
use std::sync::atomic::{AtomicUsize, Ordering};
use zerobus_ffi::{
    zerobus_free_error_message, zerobus_set_log_callback, CLogLevel, CResult,
    ZEROBUS_ERROR_INVALID_STATE,
};

extern "C" fn count_free(user_data: *mut c_void) {
    let free_count = unsafe { &*(user_data as *const AtomicUsize) };
    free_count.fetch_add(1, Ordering::SeqCst);
}

#[test]
fn log_callback_rejects_foreign_tracing_subscriber() {
    tracing::subscriber::set_global_default(tracing_subscriber::registry())
        .expect("foreign tracing subscriber installs first");
    let mut result = CResult {
        struct_size: std::mem::size_of::<CResult>(),
        error_code: 0,
        grpc_code: -1,
        success: true,
        error_message: ptr::null_mut(),
        is_retryable: true,
    };

    let free_count = AtomicUsize::new(0);
    let user_data = &free_count as *const AtomicUsize as *mut c_void;
    let ok = zerobus_set_log_callback(
        None,
        CLogLevel::WARN,
        user_data,
        Some(count_free),
        &mut result,
    );

    assert!(!ok);
    assert!(!result.success);
    assert_eq!(result.error_code, ZEROBUS_ERROR_INVALID_STATE);
    assert!(!result.is_retryable);
    assert_eq!(free_count.load(Ordering::SeqCst), 1);
    assert!(!result.error_message.is_null());
    let message = unsafe { std::ffi::CStr::from_ptr(result.error_message) }
        .to_string_lossy()
        .into_owned();
    zerobus_free_error_message(result.error_message);
    assert!(
        message.starts_with(
            "logging initialization failed: another global tracing subscriber is installed"
        ),
        "unexpected error message: {message}"
    );
}
