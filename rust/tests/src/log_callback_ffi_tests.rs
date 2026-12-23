//! Process-level check of the native log callback (`zerobus_set_log_callback`).
//!
//! The global tracing subscriber and `RUST_LOG` are read once, at install. This
//! file has one test, and it sets `RUST_LOG` before any other code runs.

use std::ffi::{c_char, c_void, CStr};
use std::ptr;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::mpsc;
use std::time::Duration;

use tracing::Level;
use zerobus_ffi::{
    zerobus_sdk_builder_free, zerobus_sdk_builder_new, zerobus_set_log_callback, CLogLevel,
    CLogRecord, CResult,
};

const WAIT: Duration = Duration::from_secs(5);

struct Rec {
    level: i32,
    target: String,
    message: String,
}

static HOST_RECEIVED: AtomicBool = AtomicBool::new(false);

struct HostLogger;

impl log::Log for HostLogger {
    fn enabled(&self, _: &log::Metadata) -> bool {
        true
    }
    fn log(&self, record: &log::Record) {
        if record.target() == "zerobus_ffi::test" && record.args().to_string() == "o1-m2" {
            HOST_RECEIVED.store(true, Ordering::SeqCst);
        }
    }
    fn flush(&self) {}
}

// Never asserts or panics: it runs on the forwarder thread.
extern "C" fn send_record(record: *const CLogRecord, user_data: *mut c_void) {
    let sender = unsafe { &*(user_data as *const mpsc::Sender<Rec>) };
    let record = unsafe { &*record };
    let text = |p: *const c_char| unsafe { CStr::from_ptr(p) }.to_string_lossy().into_owned();
    let _ = sender.send(Rec {
        level: record.level.0,
        target: text(record.target),
        message: text(record.message),
    });
}

// Returns the first record with `message`, skipping others.
fn expect(receiver: &mpsc::Receiver<Rec>, message: &str) -> Rec {
    loop {
        let rec = receiver.recv_timeout(WAIT).expect("expected log record");
        if rec.message == message {
            return rec;
        }
    }
}

#[test]
fn log_callback_registers_before_builder_and_host_logger_keeps_records() {
    std::env::set_var("RUST_LOG", "error");
    log::set_boxed_logger(Box::new(HostLogger)).expect("host logger installs first");
    log::set_max_level(log::LevelFilter::Trace);
    let (sender, receiver) = mpsc::channel::<Rec>();
    let user_data = Box::into_raw(Box::new(sender)) as *mut c_void;
    let mut result = CResult {
        struct_size: std::mem::size_of::<CResult>(),
        error_code: 0,
        grpc_code: -1,
        success: true,
        error_message: ptr::null_mut(),
        is_retryable: false,
    };
    // A host logger does not fail registration.
    let ok = zerobus_set_log_callback(
        Some(send_record),
        CLogLevel::DEBUG,
        user_data,
        None,
        &mut result,
    );
    assert!(ok && result.success && result.error_code == 0);
    // The host keeps its `log` level: registration does not lower it.
    assert_eq!(log::max_level(), log::LevelFilter::Trace);
    // Registered before any builder: DEBUG passes although RUST_LOG=error.
    tracing::debug!(target: "zerobus_ffi::test", "o1-m1");
    let m1 = expect(&receiver, "o1-m1");
    assert_eq!((m1.level, m1.target.as_str()), (4, "zerobus_ffi::test"));
    assert!(!tracing::enabled!(target: "h2", Level::ERROR));
    log::warn!(target: "zerobus_ffi::test", "o1-m2");
    assert!(HOST_RECEIVED.load(Ordering::SeqCst));
    let builder = zerobus_sdk_builder_new();
    assert!(!builder.is_null());
    tracing::debug!(target: "zerobus_ffi::test", "o1-m1b");
    assert_eq!(expect(&receiver, "o1-m1b").level, 4);
    zerobus_sdk_builder_free(builder);
    // NULL restores the RUST_LOG filter.
    let ok = zerobus_set_log_callback(None, CLogLevel::WARN, ptr::null_mut(), None, &mut result);
    assert!(ok && result.success && result.error_code == 0);
    assert!(tracing::enabled!(target: "h2", Level::ERROR));
    assert!(!tracing::enabled!(target: "zerobus_ffi::test", Level::DEBUG));
    assert_eq!(log::max_level(), log::LevelFilter::Trace);
    drop(unsafe { Box::from_raw(user_data as *mut mpsc::Sender<Rec>) });
}
