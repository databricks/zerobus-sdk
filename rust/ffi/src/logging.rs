//! Process-wide forwarding of native tracing events to a C callback.

use std::borrow::Cow;
use std::cell::Cell;
use std::ffi::{c_char, c_void, CString};
use std::fmt::{self, Debug, Write};
use std::panic::{catch_unwind, AssertUnwindSafe};
use std::sync::atomic::{AtomicBool, AtomicU64, AtomicU8, Ordering};
use std::sync::{Arc, Mutex, OnceLock, Weak};
use std::task::{Context as TaskContext, Poll, Wake, Waker};
use std::thread::{self, Thread};
use std::time::{Duration, Instant};

use tokio::sync::mpsc;
use tracing::field::{Field, Visit};
use tracing::level_filters::LevelFilter;
use tracing::span::{Attributes, Id, Record};
use tracing::subscriber::Interest;
use tracing::{Event, Level, Metadata, Subscriber};
use tracing_log::{AsLog, NormalizeEvent};
use tracing_subscriber::layer::{Context, Layer, SubscriberExt};
use tracing_subscriber::EnvFilter;

use crate::common::{
    ffi_guard, result_size_valid, write_result, CResult, ZEROBUS_ERROR_INVALID_ARGUMENT,
    ZEROBUS_ERROR_INVALID_STATE,
};

pub(crate) const LOG_QUEUE_CAPACITY: usize = 4096;
const REPORT_INTERVAL: Duration = Duration::from_secs(1);
static LEVEL: AtomicU8 = AtomicU8::new(0);
static DROPPED: AtomicU64 = AtomicU64::new(0);
static INSTALL: OnceLock<Result<(), String>> = OnceLock::new();
/// True when the SDK installed the `log` bridge; only then may it set the `log` maximum level.
static LOG_BRIDGE: AtomicBool = AtomicBool::new(false);
static FORWARDER: OnceLock<Forwarder> = OnceLock::new();
static DELIVERY: Mutex<()> = Mutex::new(());
static REGISTRATION: Mutex<Option<Arc<Registration>>> = Mutex::new(None);
/// Pointer, hook and owner of each live hooked `user_data`, also one that only a
/// running delivery still holds.
static OWNERS: Mutex<Vec<(usize, usize, Weak<OwnedUserData>)>> = Mutex::new(Vec::new());

thread_local! {
    static IS_FORWARDER: Cell<bool> = const { Cell::new(false) };
}

/// Log severity. Lower values are more severe.
#[repr(transparent)]
#[derive(Clone, Copy)]
pub struct CLogLevel(pub i32);

impl CLogLevel {
    pub const ERROR: Self = Self(1);
    pub const WARN: Self = Self(2);
    pub const INFO: Self = Self(3);
    pub const DEBUG: Self = Self(4);
    pub const TRACE: Self = Self(5);
}

/// A log record. Read only complete fields covered by `struct_size`.
#[repr(C)]
pub struct CLogRecord {
    pub struct_size: usize,
    pub level: CLogLevel,
    pub target: *const c_char,
    pub message: *const c_char,
}

/// Called with a log record and the registered user data.
pub type CLogCallback = Option<extern "C" fn(*const CLogRecord, *mut c_void)>;

struct Registration {
    callback: extern "C" fn(*const CLogRecord, *mut c_void),
    level: u8,
    user_data: Arc<OwnedUserData>,
}

struct OwnedUserData {
    // An integer keeps the opaque pointer Send without dereferencing it here.
    pointer: usize,
    free: Option<extern "C" fn(*mut c_void)>,
}

/// Shares live data when the same pointer and hook come again, so the hook runs
/// once, after the last registration or delivery that uses the data ends.
fn owned_user_data(pointer: usize, free: Option<extern "C" fn(*mut c_void)>) -> Arc<OwnedUserData> {
    let Some(hook) = free.map(|free| free as usize) else {
        return Arc::new(OwnedUserData { pointer, free });
    };
    let mut owners = OWNERS.lock().unwrap_or_else(|e| e.into_inner());
    owners.retain(|(_, _, owner)| owner.strong_count() > 0);
    let shared = owners
        .iter()
        .filter(|(p, h, _)| (*p, *h) == (pointer, hook))
        .find_map(|(_, _, owner)| owner.upgrade());
    shared.unwrap_or_else(|| {
        let owner = Arc::new(OwnedUserData { pointer, free });
        owners.push((pointer, hook, Arc::downgrade(&owner)));
        owner
    })
}

impl Drop for OwnedUserData {
    fn drop(&mut self) {
        let Some(free) = self.free else {
            return;
        };
        if catch_unwind(AssertUnwindSafe(|| free(self.pointer as *mut c_void))).is_err() {
            let _ = catch_unwind(AssertUnwindSafe(|| {
                tracing::error!("log callback free_user_data panicked; contained at FFI boundary");
            }));
        }
    }
}

struct Forwarder {
    sender: mpsc::Sender<LogRecord>,
    thread: Thread,
}

struct LogRecord {
    level: u8,
    target: Cow<'static, str>,
    message: String,
}

#[cfg(not(test))]
use std::io::stderr as stderr_writer;
#[cfg(test)]
use test_stderr::writer as stderr_writer;

/// Writes to stderr and keeps a copy that tests read.
#[cfg(test)]
// This test helper sits beside the cfg(not(test))/cfg(test) stderr-writer selection above it, so
// production items follow it on purpose.
#[allow(clippy::items_after_test_module)]
pub(crate) mod test_stderr {
    use std::io::{self, Write};
    use std::sync::Mutex;

    pub(crate) static CAPTURED: Mutex<Vec<u8>> = Mutex::new(Vec::new());

    pub(crate) struct Writer;

    pub(crate) fn writer() -> Writer {
        Writer
    }

    impl Write for Writer {
        fn write(&mut self, buf: &[u8]) -> io::Result<usize> {
            CAPTURED
                .lock()
                .unwrap_or_else(|e| e.into_inner())
                .extend_from_slice(buf);
            io::stderr().write_all(buf)?;
            Ok(buf.len())
        }

        fn flush(&mut self) -> io::Result<()> {
            io::stderr().flush()
        }
    }
}

pub(crate) fn init_logging() -> Result<(), &'static str> {
    INSTALL
        .get_or_init(|| {
            let stderr = tracing_subscriber::fmt::layer()
                .with_writer(stderr_writer)
                .log_internal_errors(true);
            let subscriber = tracing_subscriber::registry()
                .with(RoutingLayer { stderr })
                .with(ModeFilter(EnvFilter::from_default_env()));
            tracing::subscriber::set_global_default(subscriber)
                .map_err(|error| format!("logging initialization failed: another global tracing subscriber is installed: {error}"))?;
            if tracing_log::LogTracer::init().is_ok() {
                LOG_BRIDGE.store(true, Ordering::Release);
                log::set_max_level(LevelFilter::current().as_log());
            }
            Ok(())
        })
        .as_ref()
        .map_err(String::as_str)
        .copied()
}

/// True while a log callback is registered and replaces stderr output.
pub(crate) fn callback_active() -> bool {
    LEVEL.load(Ordering::Relaxed) != 0
}

fn level_code(level: &Level) -> u8 {
    match *level {
        Level::ERROR => 1,
        Level::WARN => 2,
        Level::INFO => 3,
        Level::DEBUG => 4,
        Level::TRACE => 5,
    }
}

fn level_filter(level: u8) -> LevelFilter {
    match level {
        1 => LevelFilter::ERROR,
        2 => LevelFilter::WARN,
        3 => LevelFilter::INFO,
        4 => LevelFilter::DEBUG,
        5 => LevelFilter::TRACE,
        _ => LevelFilter::OFF,
    }
}

fn allowed_target(target: &str) -> bool {
    ["databricks_zerobus_ingest_sdk", "zerobus_ffi"]
        .iter()
        .any(|name| {
            target == *name
                || target
                    .strip_prefix(name)
                    .is_some_and(|tail| tail.starts_with("::"))
        })
}

struct ModeFilter(EnvFilter);

impl<S: Subscriber> Layer<S> for ModeFilter {
    fn register_callsite(&self, meta: &'static Metadata<'static>) -> Interest {
        let level = LEVEL.load(Ordering::Acquire);
        if level == 0 {
            return <EnvFilter as Layer<S>>::register_callsite(&self.0, meta);
        }
        // With a callback set, nothing reads spans: the stderr layer is off and
        // events carry their own target and level. Dropping spans here also
        // saves the per-span work of the stderr layer. A span created now never
        // exists, so after a switch back to stderr its events print without span
        // context, and `RUST_LOG` span directives do not match them.
        if meta.is_span() {
            return Interest::never();
        }
        if allowed_target(meta.target()) && level_code(meta.level()) <= level {
            Interest::always()
        } else {
            Interest::never()
        }
    }

    fn enabled(&self, meta: &Metadata<'_>, ctx: Context<'_, S>) -> bool {
        let level = LEVEL.load(Ordering::Acquire);
        if level == 0 {
            self.0.enabled(meta, ctx)
        } else {
            !meta.is_span() && allowed_target(meta.target()) && level_code(meta.level()) <= level
        }
    }

    fn max_level_hint(&self) -> Option<LevelFilter> {
        let level = LEVEL.load(Ordering::Acquire);
        if level == 0 {
            self.0.max_level_hint()
        } else {
            Some(level_filter(level))
        }
    }

    fn on_new_span(&self, attrs: &Attributes<'_>, id: &Id, ctx: Context<'_, S>) {
        self.0.on_new_span(attrs, id, ctx);
    }

    fn on_record(&self, id: &Id, values: &Record<'_>, ctx: Context<'_, S>) {
        self.0.on_record(id, values, ctx);
    }

    fn on_enter(&self, id: &Id, ctx: Context<'_, S>) {
        self.0.on_enter(id, ctx);
    }

    fn on_exit(&self, id: &Id, ctx: Context<'_, S>) {
        self.0.on_exit(id, ctx);
    }

    fn on_close(&self, id: Id, ctx: Context<'_, S>) {
        self.0.on_close(id, ctx);
    }
}

struct RoutingLayer<L> {
    stderr: L,
}

impl<S: Subscriber, L: Layer<S>> Layer<S> for RoutingLayer<L> {
    fn on_event(&self, event: &Event<'_>, ctx: Context<'_, S>) {
        // Without a callback, only events printed to stderr pay for this relaxed load.
        if LEVEL.load(Ordering::Relaxed) == 0 {
            self.stderr.on_event(event, ctx);
        } else {
            ForwardLayer.on_event(event, ctx);
        }
    }

    fn on_new_span(&self, attrs: &Attributes<'_>, id: &Id, ctx: Context<'_, S>) {
        self.stderr.on_new_span(attrs, id, ctx);
    }

    fn on_record(&self, id: &Id, values: &Record<'_>, ctx: Context<'_, S>) {
        self.stderr.on_record(id, values, ctx);
    }

    fn on_enter(&self, id: &Id, ctx: Context<'_, S>) {
        self.stderr.on_enter(id, ctx);
    }

    fn on_exit(&self, id: &Id, ctx: Context<'_, S>) {
        self.stderr.on_exit(id, ctx);
    }

    fn on_close(&self, id: Id, ctx: Context<'_, S>) {
        self.stderr.on_close(id, ctx);
    }
}

struct ForwardLayer;
impl<S: Subscriber> Layer<S> for ForwardLayer {
    fn on_event(&self, event: &Event<'_>, _: Context<'_, S>) {
        if IS_FORWARDER.with(Cell::get) {
            return;
        }
        // A callsite can hold a stale interest, for example one registered while
        // the mode switched, so re-check the filter here. A filtered event is
        // not a queue drop: do not count it in DROPPED.
        let level = LEVEL.load(Ordering::Acquire);
        if level == 0 {
            return;
        }
        let normalized = event.normalized_metadata();
        // The final target: the normalized one for events bridged from `log`,
        // the metadata target otherwise. This matches the record we send.
        let target = match normalized.as_ref() {
            Some(meta) => meta.target(),
            None => event.metadata().target(),
        };
        if !allowed_target(target) || level_code(event.metadata().level()) > level {
            return;
        }
        let Some(forwarder) = FORWARDER.get() else {
            return;
        };
        match forwarder.sender.try_reserve() {
            Ok(permit) => {
                let mut visitor = MessageVisitor::default();
                event.record(&mut visitor);
                permit.send(LogRecord {
                    level: level_code(event.metadata().level()),
                    target: match normalized.as_ref() {
                        Some(meta) => Cow::Owned(meta.target().to_owned()),
                        None => Cow::Borrowed(event.metadata().target()),
                    },
                    message: visitor.finish(),
                });
            }
            Err(mpsc::error::TrySendError::Full(_)) => {
                if DROPPED.fetch_add(1, Ordering::Relaxed) == 0 {
                    forwarder.thread.unpark();
                }
            }
            Err(mpsc::error::TrySendError::Closed(_)) => {}
        }
    }
}

#[derive(Default)]
struct MessageVisitor {
    message: String,
    fields: String,
}
impl MessageVisitor {
    fn field(&mut self, name: &str, value: fmt::Arguments<'_>) {
        if !self.fields.is_empty() {
            self.fields.push(' ');
        }
        let _ = write!(self.fields, "{name}={value}");
    }
    fn finish(mut self) -> String {
        if !self.fields.is_empty() {
            if !self.message.is_empty() {
                self.message.push(' ');
            }
            self.message.push_str(&self.fields);
        }
        self.message
    }
}
impl Visit for MessageVisitor {
    fn record_str(&mut self, field: &Field, value: &str) {
        if field.name().starts_with("log.") {
            return;
        }
        if field.name() == "message" {
            self.message.push_str(value);
        } else {
            self.field(field.name(), format_args!("{value:?}"));
        }
    }
    fn record_debug(&mut self, field: &Field, value: &dyn Debug) {
        if field.name().starts_with("log.") {
            return;
        }
        if field.name() == "message" {
            let _ = write!(self.message, "{value:?}");
        } else {
            self.field(field.name(), format_args!("{value:?}"));
        }
    }
}

struct ThreadWake(Thread);
impl Wake for ThreadWake {
    fn wake(self: Arc<Self>) {
        self.0.unpark();
    }
    fn wake_by_ref(self: &Arc<Self>) {
        self.0.unpark();
    }
}

fn deliver(record: LogRecord, ignore_level: bool) {
    let delivery = DELIVERY.lock().unwrap_or_else(|e| e.into_inner());
    let registration = REGISTRATION
        .lock()
        .unwrap_or_else(|e| e.into_inner())
        .clone()
        .filter(|r| ignore_level || record.level <= r.level);
    if let Some(registration) = registration.as_ref() {
        let target = CString::new(record.target.replace('\0', "\u{fffd}")).expect("NUL replaced");
        let message = CString::new(record.message.replace('\0', "\u{fffd}")).expect("NUL replaced");
        let c_record = CLogRecord {
            struct_size: std::mem::size_of::<CLogRecord>(),
            level: CLogLevel(record.level.into()),
            target: target.as_ptr(),
            message: message.as_ptr(),
        };
        (registration.callback)(&c_record, registration.user_data.pointer as *mut c_void);
    }
    // Release the registration first: a call that waits for DELIVERY then
    // returns only after this delivery stops holding the data, and a set right
    // after it can still share the data.
    drop(registration);
    drop(delivery);
}

pub(crate) fn take_drop_report(
    dropped: &AtomicU64,
    last: &mut Instant,
    now: Instant,
) -> Option<(u64, Instant)> {
    if now.duration_since(*last) < REPORT_INTERVAL {
        return None;
    }
    let count = dropped.swap(0, Ordering::AcqRel);
    if count == 0 {
        return None;
    }
    *last = now;
    Some((count, now))
}

fn run_forwarder(mut receiver: mpsc::Receiver<LogRecord>) {
    IS_FORWARDER.with(|flag| flag.set(true));
    let waker = Waker::from(Arc::new(ThreadWake(thread::current())));
    let mut context = TaskContext::from_waker(&waker);
    let mut last = Instant::now();
    loop {
        let ready = match receiver.poll_recv(&mut context) {
            Poll::Ready(Some(record)) => {
                deliver(record, false);
                true
            }
            Poll::Ready(None) => return,
            Poll::Pending => false,
        };
        if let Some((count, _)) = take_drop_report(&DROPPED, &mut last, Instant::now()) {
            deliver(
                LogRecord {
                    level: 2,
                    target: Cow::Borrowed("zerobus_ffi"),
                    message: format!(
                        "dropped {count} native log events because the forwarding queue was full"
                    ),
                },
                true,
            );
        }
        if !ready {
            if DROPPED.load(Ordering::Acquire) == 0 {
                thread::park();
            } else {
                thread::park_timeout(REPORT_INTERVAL.saturating_sub(last.elapsed()));
            }
        }
    }
}

fn ensure_forwarder() -> Result<(), String> {
    if FORWARDER.get().is_none() {
        let (sender, receiver) = mpsc::channel(LOG_QUEUE_CAPACITY);
        let thread = thread::Builder::new()
            .name("zerobus-ffi-log".into())
            .spawn(move || run_forwarder(receiver))
            .map_err(|e| format!("failed to start log forwarder: {e}"))?;
        let _ = FORWARDER.set(Forwarder {
            sender,
            thread: thread.thread().clone(),
        });
    }
    Ok(())
}

/// Sets or clears the process-wide log callback. With a callback, `min_level`
/// must be ERROR through TRACE; a clear (NULL `callback`) ignores it. The callback
/// receives events at `min_level` and more severe; WARN receives WARN and ERROR.
/// While set, it replaces stderr output; NULL restores stderr output controlled
/// by `RUST_LOG`. Fatal Arrow abort messages also go to stderr while set.
/// Clearing discards queued events; they are not written to stderr. Calling again
/// replaces the callback, level and `user_data`.
///
/// Targets `databricks_zerobus_ingest_sdk` and `zerobus_ffi`, and their `::`
/// descendants, reach the callback. `RUST_LOG` does not filter callback events.
/// The record contains the event `target` and the event `message` followed by
/// fields as `key=value`. Interior NUL bytes in either string are replaced with
/// U+FFFD. Both strings are NUL-terminated and valid only during the call.
///
/// The callback runs on the `zerobus-ffi-log` thread. It may call any SDK function,
/// including this one. Events emitted on that thread are dropped: they reach
/// neither the callback nor stderr. It must not unwind or let an exception escape.
/// The queue holds 4096 events; when full, new events are dropped and the count
/// is reported as one WARN record delivered at every `min_level`, at most once
/// per second.
///
/// `user_data` and the `free_user_data` hook:
/// - Without a hook, the caller owns the data. After a successful set or clear
///   from another thread, the caller may free the old data. From the callback,
///   keep the old data valid until that callback returns.
/// - With a hook, the FFI owns the data. The hook runs once, after the
///   registration is replaced or cleared and the last delivery that uses it
///   ends. For a set from the callback, that is after the callback returns.
/// - A failed call leaves the old registration unchanged and runs the hook for
///   the passed `user_data` before it returns.
/// - A clear removes the registration and also runs the hook for the
///   `user_data` passed to it before it returns.
/// - Passing a `user_data` and hook that are still registered shares the data
///   in a set, clear or failed call: the hook runs once, after the last use
///   ends. A call from the callback also shares data that its own delivery
///   still holds.
/// - The FFI shares data only for the same pointer and hook. Do not pass data
///   whose hook may still run with another hook or without a hook.
/// - The hook runs on the replacing or clearing thread, on the forwarder thread
///   when a delivery holds the data last, or on the caller's thread for a
///   failure. It must not unwind or let an exception escape.
///
/// Queued events go to the callback current at delivery. A successful call from
/// another thread waits for a running callback or a hook on the forwarder
/// thread; do not hold a lock that either takes while you call this function.
///
/// Returns false with a non-retryable error: `ZEROBUS_ERROR_INVALID_ARGUMENT` for an
/// invalid level with a callback; `ZEROBUS_ERROR_INVALID_STATE` when another global
/// tracing subscriber is installed or the forwarder thread cannot start.
#[no_mangle]
pub extern "C" fn zerobus_set_log_callback(
    callback: CLogCallback,
    min_level: CLogLevel,
    user_data: *mut c_void,
    free_user_data: Option<extern "C" fn(*mut c_void)>,
    result: *mut CResult,
) -> bool {
    let mut incoming_user_data = Some(owned_user_data(user_data as usize, free_user_data));
    if !result_size_valid(result) {
        drop(incoming_user_data);
        return false;
    }
    ffi_guard(result, false, move || {
        if callback.is_some() && !(1..=5).contains(&min_level.0) {
            write_result(
                result,
                CResult::message(
                    "min_level must be ERROR through TRACE",
                    false,
                    ZEROBUS_ERROR_INVALID_ARGUMENT,
                ),
            );
            return false;
        }
        if let Err(error) = init_logging() {
            write_result(
                result,
                CResult::message(error, false, ZEROBUS_ERROR_INVALID_STATE),
            );
            return false;
        }
        let mut new_registration = callback.map(|callback| {
            Arc::new(Registration {
                callback,
                level: min_level.0 as u8,
                user_data: incoming_user_data
                    .take()
                    .expect("callback user data is owned before registration"),
            })
        });
        let mut update = || -> Result<Option<Arc<Registration>>, ()> {
            if callback.is_some() {
                if let Err(error) = ensure_forwarder() {
                    write_result(
                        result,
                        CResult::message(&error, false, ZEROBUS_ERROR_INVALID_STATE),
                    );
                    return Err(());
                }
            }
            let mut registration = REGISTRATION.lock().unwrap_or_else(|e| e.into_inner());
            let old = std::mem::replace(&mut *registration, new_registration.take());
            LEVEL.store(
                if callback.is_some() {
                    min_level.0 as u8
                } else {
                    0
                },
                Ordering::Release,
            );
            drop(registration);
            tracing::callsite::rebuild_interest_cache();
            // A host-owned `log` logger keeps its own maximum level.
            if LOG_BRIDGE.load(Ordering::Acquire) {
                log::set_max_level(LevelFilter::current().as_log());
            }
            Ok(old)
        };
        let result_of_update = if IS_FORWARDER.with(Cell::get) {
            update()
        } else {
            let delivery = DELIVERY.lock().unwrap_or_else(|e| e.into_inner());
            let updated = update();
            drop(delivery);
            updated
        };
        match result_of_update {
            Ok(old) => {
                drop(old);
                write_result(result, CResult::success());
                true
            }
            Err(()) => false,
        }
    })
}
