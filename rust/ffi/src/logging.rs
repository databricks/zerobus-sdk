//! Process-wide tracing sink, replaced atomically while streams are running.

use std::ffi::c_void;

use once_cell::sync::Lazy;
use tracing::{Event, Level, Subscriber};
use tracing_subscriber::{
    filter::Targets,
    fmt::{self, format::Writer, FormatFields},
    layer::{Context, SubscriberExt},
    reload,
    util::SubscriberInitExt,
    EnvFilter, Layer, Registry,
};

use crate::common::*;

/// Tracing levels in increasing order of severity.
pub const ZEROBUS_LOG_TRACE: i32 = 0;
pub const ZEROBUS_LOG_DEBUG: i32 = 1;
pub const ZEROBUS_LOG_INFO: i32 = 2;
pub const ZEROBUS_LOG_WARN: i32 = 3;
pub const ZEROBUS_LOG_ERROR: i32 = 4;

/// Receives a log event. Target and message are borrowed UTF-8 byte slices,
/// not NUL-terminated. Copy any bytes you retain before returning.
pub type LogCallback = extern "C" fn(
    level: i32,
    target: *const u8,
    target_len: usize,
    message: *const u8,
    message_len: usize,
    user_data: *mut c_void,
);

/// Called exactly once when no further callbacks can use the context.
pub type TelemetryFreeCallback = extern "C" fn(user_data: *mut c_void);

pub(crate) struct ContextOwner {
    pub(crate) data: *mut c_void,
    pub(crate) free: Option<TelemetryFreeCallback>,
}

// SAFETY: Registration requires context access and destruction to be thread-safe.
// Rust only passes the pointer back to its owner.
unsafe impl Send for ContextOwner {}
unsafe impl Sync for ContextOwner {}

impl Drop for ContextOwner {
    fn drop(&mut self) {
        if let Some(free) = self.free {
            free(self.data);
        }
    }
}

struct LogSink {
    callback: LogCallback,
    owner: ContextOwner,
}

impl<S: Subscriber> Layer<S> for LogSink {
    fn on_event(&self, event: &Event<'_>, _ctx: Context<'_, S>) {
        let level = match *event.metadata().level() {
            Level::TRACE => ZEROBUS_LOG_TRACE,
            Level::DEBUG => ZEROBUS_LOG_DEBUG,
            Level::INFO => ZEROBUS_LOG_INFO,
            Level::WARN => ZEROBUS_LOG_WARN,
            Level::ERROR => ZEROBUS_LOG_ERROR,
        };
        let target = event.metadata().target();
        let mut message = String::new();
        if fmt::format::DefaultFields::new()
            .format_fields(Writer::new(&mut message), event)
            .is_ok()
        {
            (self.callback)(
                level,
                target.as_ptr(),
                target.len(),
                message.as_ptr(),
                message.len(),
                self.owner.data,
            );
        }
    }
}

type Sink = Box<dyn Layer<Registry> + Send + Sync>;

fn stderr_layer() -> Sink {
    EnvFilter::from_default_env()
        .and_then(fmt::layer().with_writer(std::io::stderr))
        .boxed()
}

static LOGGING: Lazy<Option<reload::Handle<Sink, Registry>>> = Lazy::new(|| {
    let (layer, handle) = reload::Layer::new(stderr_layer());
    tracing_subscriber::registry()
        .with(layer)
        .try_init()
        .ok()
        .map(|_| handle)
});

pub(crate) fn init_logging() {
    Lazy::force(&LOGGING);
}

/// Replaces this library's process-wide stderr output with a callback for
/// Zerobus events at or above minimum_level (ZEROBUS_LOG_*). Pass NULL as
/// callback to restore stderr and the RUST_LOG filter. Returns false for
/// invalid levels or if another global tracing subscriber is installed.
///
/// Target and message are borrowed UTF-8 byte slices, valid only during the call.
/// Transfers ownership of user_data on entry, even on failure. If non-NULL,
/// free_user_data runs once after the last concurrent callback finishes.
/// Both callbacks may run on any thread, including an SDK worker. They must
/// be thread-safe, return promptly, never unwind and never call SDK functions.
/// Replacing a callback waits for any events currently being delivered.
#[no_mangle]
pub extern "C" fn zerobus_set_log_callback(
    minimum_level: i32,
    callback: Option<
        extern "C" fn(
            level: i32,
            target: *const u8,
            target_len: usize,
            message: *const u8,
            message_len: usize,
            user_data: *mut c_void,
        ),
    >,
    user_data: *mut c_void,
    free_user_data: Option<extern "C" fn(user_data: *mut c_void)>,
) -> bool {
    let owner = ContextOwner {
        data: user_data,
        free: free_user_data,
    };
    ffi_guard(std::ptr::null_mut(), false, move || {
        let Some(handle) = LOGGING.as_ref() else {
            return false;
        };
        let mut next = if let Some(callback) = callback {
            let level = match minimum_level {
                ZEROBUS_LOG_TRACE => Level::TRACE,
                ZEROBUS_LOG_DEBUG => Level::DEBUG,
                ZEROBUS_LOG_INFO => Level::INFO,
                ZEROBUS_LOG_WARN => Level::WARN,
                ZEROBUS_LOG_ERROR => Level::ERROR,
                _ => return false,
            };
            Targets::new()
                .with_target("databricks_zerobus_ingest_sdk", level)
                .with_target("zerobus_ffi", level)
                .and_then(LogSink { callback, owner })
                .boxed()
        } else {
            stderr_layer()
        };
        // Drop the previous owner outside the reload lock.
        handle
            .modify(|current| std::mem::swap(current, &mut next))
            .is_ok()
    })
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::sync::atomic::{AtomicUsize, Ordering};

    static RECEIVED: AtomicUsize = AtomicUsize::new(0);
    static FREED: AtomicUsize = AtomicUsize::new(0);

    extern "C" fn collect(
        level: i32,
        target: *const u8,
        target_len: usize,
        message: *const u8,
        message_len: usize,
        _data: *mut c_void,
    ) {
        // SAFETY: both byte slices are borrowed for this invocation.
        let target = unsafe { std::slice::from_raw_parts(target, target_len) };
        let message = unsafe { std::slice::from_raw_parts(message, message_len) };
        if target == b"zerobus_ffi::test_observability"
            && message == b"logged code=7"
            && level == ZEROBUS_LOG_INFO
        {
            RECEIVED.fetch_add(1, Ordering::SeqCst);
        }
    }

    extern "C" fn release(_data: *mut c_void) {
        FREED.fetch_add(1, Ordering::SeqCst);
    }

    #[test]
    fn replaces_filter_and_releases_rejected_and_replaced_contexts() {
        let install = |level| {
            zerobus_set_log_callback(level, Some(collect), std::ptr::null_mut(), Some(release))
        };
        let emit = || tracing::info!(target: "zerobus_ffi::test_observability", code = 7, "logged");
        assert!(install(ZEROBUS_LOG_WARN));
        emit();
        assert_eq!(RECEIVED.load(Ordering::SeqCst), 0);
        assert!(install(ZEROBUS_LOG_INFO));
        assert!(!install(123));
        emit();
        assert_eq!(RECEIVED.load(Ordering::SeqCst), 1);
        assert!(zerobus_set_log_callback(
            0,
            None,
            std::ptr::null_mut(),
            None
        ));
        emit();
        assert_eq!(RECEIVED.load(Ordering::SeqCst), 1);
        assert_eq!(FREED.load(Ordering::SeqCst), 3);
    }
}
