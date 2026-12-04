//! Forwards core `tracing` events to SLF4J.
//!
//! Events from the SDK crates pass a level gate whose threshold Java pushes (see
//! `NativeLogBridge`), then go through a bounded queue to one daemon thread attached to
//! the JVM, which calls `NativeLogBridge.log`. Queue admission never waits: a full queue
//! drops the event before formatting, and the forwarder reports the drops. The forwarder
//! ignores its own events, so they cannot re-enter the queue.

use std::cell::Cell;
use std::fmt::{self, Debug, Write as _};
use std::sync::atomic::{AtomicBool, AtomicU64, AtomicU8, Ordering};
use std::sync::{Arc, Mutex, Once};
use std::task::{Context as TaskContext, Poll, Wake, Waker};
use std::thread::Thread;
use std::time::{Duration, Instant};

use jni::objects::{GlobalRef, JClass, JStaticMethodID, JValue};
use jni::signature::{Primitive, ReturnType};
use jni::sys::jint;
use jni::JNIEnv;
use tokio::sync::mpsc;
use tracing::field::{Field, Visit};
use tracing::level_filters::LevelFilter;
use tracing::subscriber::Interest;
use tracing::{Event, Level, Metadata, Subscriber};
use tracing_subscriber::layer::{Context, Filter, Layer, SubscriberExt};
use tracing_subscriber::Registry;

use crate::class_cache::as_jclass;
use crate::errors::guard;
use crate::runtime::get_jvm;

const LEVEL_OFF: u8 = 0;
const LEVEL_ERROR: u8 = 1;
const LEVEL_WARN: u8 = 2;
const LEVEL_INFO: u8 = 3;
const LEVEL_DEBUG: u8 = 4;
const LEVEL_TRACE: u8 = 5;

/// Crates whose events are forwarded. Third-party crates (hyper, h2, tonic) are rejected
/// per callsite so their debug output never reaches the queue.
const FORWARDED_CRATES: &[&str] = &["databricks_zerobus_ingest_sdk", "zerobus_jni"];

/// Target for the forwarder's own dropped-events report.
const FORWARDER_TARGET: &str = "zerobus_jni";

const QUEUE_CAPACITY: usize = 4096;

/// Upper bound on how often the forwarder reports dropped events.
const DROP_REPORT_INTERVAL: Duration = Duration::from_secs(1);

const LOG_SIGNATURE: &str = "(ILjava/lang/String;Ljava/lang/String;)V";

/// Highest level code forwarded; `LEVEL_OFF` forwards nothing. Written by Java.
static MAX_LEVEL: AtomicU8 = AtomicU8::new(LEVEL_OFF);
static LEVEL_UPDATE_LOCK: Mutex<()> = Mutex::new(());
static FORWARDER_FAILED: AtomicBool = AtomicBool::new(false);
#[cfg(feature = "test-helpers")]
static FORWARDER_STARTED: AtomicBool = AtomicBool::new(false);

thread_local! {
    static IS_FORWARDER: Cell<bool> = const { Cell::new(false) };
}

#[cfg(test)]
thread_local! {
    static BEFORE_IDLE_PARK: std::cell::RefCell<Option<std::sync::mpsc::Sender<()>>> = const { std::cell::RefCell::new(None) };
    static BEFORE_LEVEL_LOCK: std::cell::RefCell<Option<(std::sync::mpsc::Sender<()>, std::sync::mpsc::Receiver<()>)>> = const { std::cell::RefCell::new(None) };
}

/// Sets the highest forwarded level. Codes: 0 off, 1 error, 2 warn, 3 info, 4 debug,
/// 5 trace. Unknown codes disable forwarding rather than widen it.
pub fn set_max_level(code: jint) {
    update_level(
        &MAX_LEVEL,
        &LEVEL_UPDATE_LOCK,
        normalize_level(code),
        || {
            tracing::callsite::rebuild_interest_cache();
        },
    );
}

fn normalize_level(code: jint) -> u8 {
    if (i32::from(LEVEL_ERROR)..=i32::from(LEVEL_TRACE)).contains(&code) {
        code as u8
    } else {
        LEVEL_OFF
    }
}

#[cfg(feature = "test-helpers")]
pub(crate) fn forwarder_started() -> bool {
    FORWARDER_STARTED.load(Ordering::Acquire)
}

fn update_level(max: &AtomicU8, lock: &Mutex<()>, code: u8, rebuild: impl FnOnce()) {
    let _guard = lock.lock().unwrap_or_else(|e| e.into_inner());
    if max.swap(code, Ordering::Relaxed) != code {
        rebuild();
    }
}

fn update_forwarding_level(
    max: &AtomicU8,
    lock: &Mutex<()>,
    failed: &AtomicBool,
    requested: jint,
    install: impl FnOnce(),
    rebuild: impl FnOnce(),
) {
    #[cfg(test)]
    BEFORE_LEVEL_LOCK.with(|hook| {
        if let Some((ready, resume)) = hook.take() {
            ready.send(()).unwrap();
            resume.recv().unwrap();
        }
    });
    let _guard = lock.lock().unwrap_or_else(|e| e.into_inner());
    let code = if failed.load(Ordering::Acquire) {
        LEVEL_OFF
    } else {
        normalize_level(requested)
    };
    if max.swap(code, Ordering::Relaxed) != code {
        let result = if code != LEVEL_OFF {
            std::panic::catch_unwind(std::panic::AssertUnwindSafe(install))
        } else {
            Ok(())
        };
        if result.is_err() {
            failed.store(true, Ordering::Release);
        }
        if failed.load(Ordering::Acquire) {
            max.store(LEVEL_OFF, Ordering::Relaxed);
        }
        rebuild();
        if let Err(payload) = result {
            std::panic::resume_unwind(payload);
        }
    }
}

fn record_forwarder_failure(
    max: &AtomicU8,
    lock: &Mutex<()>,
    failed: &AtomicBool,
    rebuild: impl FnOnce(),
) {
    let _guard = lock.lock().unwrap_or_else(|e| e.into_inner());
    failed.store(true, Ordering::Release);
    if max.swap(LEVEL_OFF, Ordering::Relaxed) != LEVEL_OFF {
        rebuild();
    }
}

fn disable_failed_forwarder() {
    record_forwarder_failure(&MAX_LEVEL, &LEVEL_UPDATE_LOCK, &FORWARDER_FAILED, || {
        tracing::callsite::rebuild_interest_cache();
    });
}

/// Installs forwarding under `LEVEL_UPDATE_LOCK` after Java verifies the ABI. A startup
/// failure leaves forwarding disabled; a panic is caught by the JNI guard.
fn install(env: &mut JNIEnv<'_>, bridge: &JClass<'_>) {
    static INSTALL: Once = Once::new();
    INSTALL.call_once(|| {
        let bridge = match env.new_global_ref(bridge) {
            Ok(bridge) => bridge,
            Err(_) => {
                let _ = env.exception_clear();
                FORWARDER_FAILED.store(true, Ordering::Release);
                return;
            }
        };
        let (sender, receiver) = mpsc::channel(QUEUE_CAPACITY);
        let dropped = Arc::new(AtomicU64::new(0));
        let forward_dropped = dropped.clone();
        let forwarder = match std::thread::Builder::new()
            .name("zerobus-native-log".into())
            .spawn(move || run_forwarder(receiver, forward_dropped, bridge))
        {
            Ok(forwarder) => forwarder,
            Err(_) => {
                FORWARDER_FAILED.store(true, Ordering::Release);
                return;
            }
        };
        #[cfg(feature = "test-helpers")]
        FORWARDER_STARTED.store(true, Ordering::Release);
        let subscriber = build_subscriber(sender, dropped, forwarder.thread().clone(), &MAX_LEVEL);
        if tracing::subscriber::set_global_default(subscriber).is_err() {
            FORWARDER_FAILED.store(true, Ordering::Release);
        }
    });
}

fn build_subscriber(
    sender: mpsc::Sender<Option<LogRecord>>,
    dropped: Arc<AtomicU64>,
    forwarder: Thread,
    max_level: &'static AtomicU8,
) -> impl Subscriber + Send + Sync + 'static {
    Registry::default().with(
        ForwardLayer {
            sender,
            dropped,
            forwarder,
        }
        .with_filter(LevelGate { max_level }),
    )
}

#[no_mangle]
pub extern "system" fn Java_com_databricks_zerobus_NativeLogBridge_nativeSetLogLevel<'local>(
    env: JNIEnv<'local>,
    class: JClass<'local>,
    level: jint,
) {
    guard(env, |mut env| {
        update_forwarding_level(
            &MAX_LEVEL,
            &LEVEL_UPDATE_LOCK,
            &FORWARDER_FAILED,
            level,
            || install(&mut env, &class),
            tracing::callsite::rebuild_interest_cache,
        );
    });
}

fn level_code(level: &Level) -> u8 {
    if *level == Level::ERROR {
        LEVEL_ERROR
    } else if *level == Level::WARN {
        LEVEL_WARN
    } else if *level == Level::INFO {
        LEVEL_INFO
    } else if *level == Level::DEBUG {
        LEVEL_DEBUG
    } else {
        LEVEL_TRACE
    }
}

fn is_forwarded_target(target: &str) -> bool {
    FORWARDED_CRATES.iter().any(|krate| {
        target == *krate
            || target
                .strip_prefix(krate)
                .is_some_and(|rest| rest.starts_with("::"))
    })
}

struct LogRecord {
    level: u8,
    target: &'static str,
    message: String,
}

fn level_filter(code: u8) -> LevelFilter {
    match code {
        LEVEL_ERROR => LevelFilter::ERROR,
        LEVEL_WARN => LevelFilter::WARN,
        LEVEL_INFO => LevelFilter::INFO,
        LEVEL_DEBUG => LevelFilter::DEBUG,
        LEVEL_TRACE => LevelFilter::TRACE,
        _ => LevelFilter::OFF,
    }
}

/// Admits events at or below the level in `max_level`. The hint follows the threshold, so
/// disabled levels short-circuit at the macro. `set_max_level` rebuilds the cache on change.
struct LevelGate {
    max_level: &'static AtomicU8,
}

impl<S: Subscriber> Filter<S> for LevelGate {
    fn enabled(&self, meta: &Metadata<'_>, _: &Context<'_, S>) -> bool {
        is_forwarded_target(meta.target())
            && level_code(meta.level()) <= self.max_level.load(Ordering::Relaxed)
    }

    fn callsite_enabled(&self, meta: &'static Metadata<'static>) -> Interest {
        if is_forwarded_target(meta.target()) {
            Interest::sometimes()
        } else {
            Interest::never()
        }
    }

    fn max_level_hint(&self) -> Option<LevelFilter> {
        Some(level_filter(self.max_level.load(Ordering::Relaxed)))
    }
}

struct ForwardLayer {
    sender: mpsc::Sender<Option<LogRecord>>,
    dropped: Arc<AtomicU64>,
    forwarder: Thread,
}

impl ForwardLayer {
    fn enqueue(&self, make_record: impl FnOnce() -> LogRecord) -> bool {
        match self.sender.try_reserve() {
            Ok(permit) => {
                match std::panic::catch_unwind(std::panic::AssertUnwindSafe(make_record)) {
                    Ok(record) => permit.send(Some(record)),
                    Err(payload) => {
                        // Dropping a permit can lock Tokio's semaphore waitlist.
                        permit.send(None);
                        std::panic::resume_unwind(payload);
                    }
                }
                true
            }
            Err(mpsc::error::TrySendError::Full(_)) => {
                if self.dropped.fetch_add(1, Ordering::AcqRel) == 0 {
                    self.forwarder.unpark();
                }
                false
            }
            Err(mpsc::error::TrySendError::Closed(_)) => false,
        }
    }
}

impl<S: Subscriber> Layer<S> for ForwardLayer {
    fn on_event(&self, event: &Event<'_>, _ctx: Context<'_, S>) {
        if IS_FORWARDER.with(Cell::get) {
            return;
        }
        self.enqueue(|| {
            let meta = event.metadata();
            let mut visitor = MessageVisitor::default();
            event.record(&mut visitor);
            LogRecord {
                level: level_code(meta.level()),
                target: meta.target(),
                message: visitor.into_message(),
            }
        });
    }
}

/// Renders an event as `message key=value ...`. Fields other than `message` keep their
/// order and are appended after the message.
#[derive(Default)]
struct MessageVisitor {
    message: String,
    fields: String,
}

impl MessageVisitor {
    fn push_field(&mut self, name: &str, value: fmt::Arguments<'_>) {
        if !self.fields.is_empty() {
            self.fields.push(' ');
        }
        let _ = write!(self.fields, "{name}={value}");
    }

    fn into_message(self) -> String {
        if self.fields.is_empty() {
            self.message
        } else if self.message.is_empty() {
            self.fields
        } else {
            let mut out = self.message;
            out.push(' ');
            out.push_str(&self.fields);
            out
        }
    }
}

impl Visit for MessageVisitor {
    fn record_str(&mut self, field: &Field, value: &str) {
        if field.name() == "message" {
            self.message.push_str(value);
        } else {
            self.push_field(field.name(), format_args!("{value}"));
        }
    }

    fn record_debug(&mut self, field: &Field, value: &dyn Debug) {
        if field.name() == "message" {
            let _ = write!(self.message, "{value:?}");
        } else {
            self.push_field(field.name(), format_args!("{value:?}"));
        }
    }
}

fn guard_forwarder_startup<T>(
    startup: impl FnOnce() -> Option<T>,
    on_failure: impl FnOnce(),
) -> Option<T> {
    let result = std::panic::catch_unwind(std::panic::AssertUnwindSafe(startup))
        .ok()
        .flatten();
    if result.is_none() {
        on_failure();
    }
    result
}

fn run_forwarder(
    receiver: mpsc::Receiver<Option<LogRecord>>,
    dropped: Arc<AtomicU64>,
    bridge: GlobalRef,
) {
    let Some((mut env, method)) = guard_forwarder_startup(
        || {
            IS_FORWARDER.with(|flag| flag.set(true));
            let jvm = get_jvm();
            let mut env = jvm.attach_current_thread_as_daemon().ok()?;
            let class = as_jclass(&bridge);
            if env
                .call_static_method(&class, "initForwarderThread", "()V", &[])
                .is_err()
            {
                let _ = env.exception_clear();
            }
            let method = match env.get_static_method_id(&class, "log", LOG_SIGNATURE) {
                Ok(method) => method,
                Err(_) => {
                    let _ = env.exception_clear();
                    return None;
                }
            };
            Some((env, method))
        },
        disable_failed_forwarder,
    ) else {
        return;
    };
    drain_receiver(receiver, &dropped, DROP_REPORT_INTERVAL, |record| {
        forward(&mut env, &bridge, method, record);
    });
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

fn drain_receiver(
    mut receiver: mpsc::Receiver<Option<LogRecord>>,
    dropped: &AtomicU64,
    report_interval: Duration,
    mut emit: impl FnMut(LogRecord),
) {
    // Tokio's blocking receiver uses a mutex-backed parker; this waker avoids that
    // lock on the producer's wake path.
    let waker = Waker::from(Arc::new(ThreadWake(std::thread::current())));
    let mut cx = TaskContext::from_waker(&waker);
    let mut last_report = Instant::now();
    loop {
        let (ready, closed) = match receiver.poll_recv(&mut cx) {
            Poll::Ready(Some(Some(record))) => {
                emit(record);
                (true, false)
            }
            Poll::Ready(Some(None)) => (true, false),
            Poll::Ready(None) => (false, true),
            Poll::Pending => (false, false),
        };
        let now = Instant::now();
        if let Some(report) = take_drop_report(dropped, &mut last_report, now, report_interval) {
            emit(report);
        }
        if !ready {
            if dropped.load(Ordering::Acquire) == 0 {
                if closed {
                    return;
                }
                #[cfg(test)]
                BEFORE_IDLE_PARK.with(|hook| {
                    if let Some(ready) = hook.take() {
                        ready.send(()).unwrap();
                    }
                });
                std::thread::park();
            } else {
                let wait = report_interval.saturating_sub(last_report.elapsed());
                if !wait.is_zero() {
                    std::thread::park_timeout(wait);
                }
            }
        }
    }
}

fn take_drop_report(
    dropped: &AtomicU64,
    last_report: &mut Instant,
    now: Instant,
    interval: Duration,
) -> Option<LogRecord> {
    if now.duration_since(*last_report) < interval {
        return None;
    }
    let n = dropped.swap(0, Ordering::AcqRel);
    if n == 0 {
        return None;
    }
    *last_report = now;
    Some(LogRecord {
        level: LEVEL_WARN,
        target: FORWARDER_TARGET,
        message: format!("dropped {n} native log events because the forwarding queue was full"),
    })
}

fn forward(env: &mut JNIEnv, bridge: &GlobalRef, method: JStaticMethodID, record: LogRecord) {
    let class = as_jclass(bridge);
    let result = env.with_local_frame(4, |env| -> jni::errors::Result<()> {
        let target = env.new_string(record.target)?;
        let message = env.new_string(&record.message)?;
        let args = [
            JValue::Int(i32::from(record.level)).as_jni(),
            JValue::Object(&target).as_jni(),
            JValue::Object(&message).as_jni(),
        ];
        // Safety: `method` was resolved from NativeLogBridge.log with LOG_SIGNATURE and the
        // arguments above match it.
        unsafe {
            env.call_static_method_unchecked(
                &class,
                method,
                ReturnType::Primitive(Primitive::Void),
                &args,
            )?;
        }
        Ok(())
    });
    if result.is_err() {
        let _ = env.exception_clear();
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn capture(
        max_level: &'static AtomicU8,
        capacity: usize,
        emit: impl FnOnce(),
    ) -> (Vec<LogRecord>, u64) {
        let (sender, mut receiver) = mpsc::channel(capacity);
        let dropped = Arc::new(AtomicU64::new(0));
        let subscriber =
            build_subscriber(sender, dropped.clone(), std::thread::current(), max_level);
        tracing::subscriber::with_default(subscriber, emit);
        let mut records = Vec::new();
        while let Ok(Some(record)) = receiver.try_recv() {
            records.push(record);
        }
        (records, dropped.load(Ordering::Relaxed))
    }

    #[test]
    fn gate_admits_only_levels_up_to_threshold() {
        static MAX: AtomicU8 = AtomicU8::new(LEVEL_WARN);
        let (records, dropped) = capture(&MAX, 64, || {
            tracing::error!(target: "databricks_zerobus_ingest_sdk::gate", "e");
            tracing::warn!(target: "databricks_zerobus_ingest_sdk::gate", "w");
            tracing::info!(target: "databricks_zerobus_ingest_sdk::gate", "i");
            tracing::debug!(target: "databricks_zerobus_ingest_sdk::gate", "d");
            tracing::trace!(target: "databricks_zerobus_ingest_sdk::gate", "t");
        });
        let levels: Vec<u8> = records.iter().map(|r| r.level).collect();
        assert_eq!(levels, vec![LEVEL_ERROR, LEVEL_WARN]);
        assert_eq!(dropped, 0);
    }

    #[test]
    fn gate_off_forwards_nothing() {
        static MAX: AtomicU8 = AtomicU8::new(LEVEL_OFF);
        let (records, dropped) = capture(&MAX, 64, || {
            tracing::error!(target: "databricks_zerobus_ingest_sdk::off", "e");
        });
        assert!(records.is_empty());
        assert_eq!(dropped, 0);
    }

    #[test]
    fn gate_rejects_third_party_targets_even_at_trace() {
        static MAX: AtomicU8 = AtomicU8::new(LEVEL_TRACE);
        let (records, dropped) = capture(&MAX, 64, || {
            tracing::debug!(target: "h2::codec", "frame");
            tracing::info!(target: "databricks_zerobus_ingest_sdk::sdk", "kept");
            tracing::info!(target: "databricks_zerobus_ingest_sdkx::nope", "dropped");
        });
        let targets: Vec<&str> = records.iter().map(|r| r.target).collect();
        assert_eq!(targets, vec!["databricks_zerobus_ingest_sdk::sdk"]);
        assert_eq!(dropped, 0);
    }

    #[test]
    fn message_comes_first_then_fields_in_order() {
        static MAX: AtomicU8 = AtomicU8::new(LEVEL_TRACE);
        let (records, _) = capture(&MAX, 64, || {
            tracing::warn!(
                target: "databricks_zerobus_ingest_sdk::fmt",
                table = "main.default.t1",
                attempt = 2u32,
                error = %"boom",
                "connection failed"
            );
            tracing::info!(target: "databricks_zerobus_ingest_sdk::fmt", table = "x");
        });
        assert_eq!(
            records[0].message,
            "connection failed table=main.default.t1 attempt=2 error=boom"
        );
        assert_eq!(records[1].message, "table=x");
    }

    #[test]
    fn full_queue_drops_and_counts_without_blocking() {
        static MAX: AtomicU8 = AtomicU8::new(LEVEL_TRACE);
        let (records, dropped) = capture(&MAX, 1, || {
            for i in 0..3u32 {
                tracing::info!(target: "databricks_zerobus_ingest_sdk::queue", n = i, "event");
            }
        });
        assert_eq!(records.len(), 1);
        assert_eq!(dropped, 2);
    }

    #[test]
    fn full_queue_skips_formatting() {
        let (sender, _receiver) = mpsc::channel(1);
        let dropped = Arc::new(AtomicU64::new(0));
        let layer = ForwardLayer {
            sender,
            dropped: dropped.clone(),
            forwarder: std::thread::current(),
        };
        assert!(layer.enqueue(|| LogRecord {
            level: LEVEL_WARN,
            target: FORWARDER_TARGET,
            message: "first".into(),
        }));
        assert!(!layer.enqueue(|| panic!("a full queue must not format")));
        assert_eq!(dropped.load(Ordering::Relaxed), 1);
    }

    #[test]
    fn idle_forwarder_reports_drop_with_only_reserved_capacity() {
        let (sender, receiver) = mpsc::channel(1);
        let permit = sender.try_reserve().unwrap();
        let dropped = Arc::new(AtomicU64::new(0));
        let forward_dropped = dropped.clone();
        let (reports, received) = std::sync::mpsc::channel();
        let (parking, parking_rx) = std::sync::mpsc::channel();
        let forwarder = std::thread::spawn(move || {
            BEFORE_IDLE_PARK.with(|hook| *hook.borrow_mut() = Some(parking));
            drain_receiver(
                receiver,
                &forward_dropped,
                Duration::from_millis(20),
                |record| {
                    reports.send(record).unwrap();
                },
            );
        });
        let layer = ForwardLayer {
            sender: sender.clone(),
            dropped: dropped.clone(),
            forwarder: forwarder.thread().clone(),
        };
        parking_rx.recv_timeout(Duration::from_secs(2)).unwrap();
        assert!(!layer.enqueue(|| panic!("a full queue must not format")));
        let report = received.recv_timeout(Duration::from_secs(2)).unwrap();
        assert_eq!(report.level, LEVEL_WARN);
        assert_eq!(report.target, FORWARDER_TARGET);
        assert_eq!(
            report.message,
            "dropped 1 native log events because the forwarding queue was full"
        );
        drop(permit);
        drop(layer);
        drop(sender);
        forwarder.join().unwrap();
    }

    #[test]
    fn closed_channel_reports_pending_drop() {
        let (sender, receiver) = mpsc::channel(1);
        drop(sender);
        let dropped = AtomicU64::new(1);
        let (reports, received) = std::sync::mpsc::channel();
        let forwarder = std::thread::spawn(move || {
            drain_receiver(receiver, &dropped, Duration::from_millis(20), |record| {
                reports.send(record).unwrap();
            });
        });
        let report = received.recv_timeout(Duration::from_secs(2)).unwrap();
        assert_eq!(report.level, LEVEL_WARN);
        assert!(report.message.starts_with("dropped 1 "));
        forwarder.join().unwrap();
    }

    #[test]
    fn drop_reports_are_rate_limited() {
        let dropped = AtomicU64::new(2);
        let start = Instant::now();
        let mut last = start;
        assert!(take_drop_report(&dropped, &mut last, start, DROP_REPORT_INTERVAL).is_none());
        let report = take_drop_report(
            &dropped,
            &mut last,
            start + DROP_REPORT_INTERVAL,
            DROP_REPORT_INTERVAL,
        )
        .unwrap();
        assert_eq!(report.level, LEVEL_WARN);
        assert_eq!(report.target, FORWARDER_TARGET);
        assert!(report.message.starts_with("dropped 2 "));
        dropped.fetch_add(1, Ordering::Relaxed);
        assert!(take_drop_report(
            &dropped,
            &mut last,
            start + DROP_REPORT_INTERVAL + Duration::from_millis(500),
            DROP_REPORT_INTERVAL,
        )
        .is_none());
        assert!(take_drop_report(
            &dropped,
            &mut last,
            start + DROP_REPORT_INTERVAL * 2,
            DROP_REPORT_INTERVAL,
        )
        .is_some());
    }

    #[test]
    fn single_producer_empty_queue_never_drops() {
        let (sender, receiver) = mpsc::channel(1);
        let dropped = Arc::new(AtomicU64::new(0));
        let forward_dropped = dropped.clone();
        let (delivered, received) = std::sync::mpsc::channel();
        let forwarder = std::thread::spawn(move || {
            drain_receiver(receiver, &forward_dropped, DROP_REPORT_INTERVAL, |record| {
                delivered.send(record.message).unwrap();
            });
        });
        let layer = ForwardLayer {
            sender,
            dropped: dropped.clone(),
            forwarder: forwarder.thread().clone(),
        };
        for _ in 0..5000 {
            assert!(layer.enqueue(|| LogRecord {
                level: LEVEL_INFO,
                target: FORWARDER_TARGET,
                message: "event".into(),
            }));
            assert_eq!(
                received.recv_timeout(Duration::from_secs(2)).unwrap(),
                "event"
            );
        }
        assert_eq!(dropped.load(Ordering::Relaxed), 0);
        drop(layer);
        forwarder.join().unwrap();
    }

    #[test]
    fn concurrent_formatting_does_not_drop_with_capacity() {
        let (sender, mut receiver) = mpsc::channel(2);
        let dropped = Arc::new(AtomicU64::new(0));
        let first = ForwardLayer {
            sender: sender.clone(),
            dropped: dropped.clone(),
            forwarder: std::thread::current(),
        };
        let second = ForwardLayer {
            sender,
            dropped: dropped.clone(),
            forwarder: std::thread::current(),
        };
        let (entered, entered_rx) = std::sync::mpsc::channel();
        let (release, release_rx) = std::sync::mpsc::channel();
        let producer = std::thread::spawn(move || {
            first.enqueue(|| {
                entered.send(()).unwrap();
                release_rx.recv().unwrap();
                LogRecord {
                    level: LEVEL_INFO,
                    target: FORWARDER_TARGET,
                    message: "first".into(),
                }
            })
        });
        entered_rx.recv_timeout(Duration::from_secs(2)).unwrap();
        assert!(second.enqueue(|| LogRecord {
            level: LEVEL_INFO,
            target: FORWARDER_TARGET,
            message: "second".into(),
        }));
        assert!(!second.enqueue(|| panic!("a full queue must not format")));
        release.send(()).unwrap();
        assert!(producer.join().unwrap());
        assert_eq!(receiver.try_recv().unwrap().unwrap().message, "second");
        assert_eq!(receiver.try_recv().unwrap().unwrap().message, "first");
        assert_eq!(dropped.load(Ordering::Relaxed), 1);
    }

    #[test]
    fn stalled_forwarder_does_not_block_admission() {
        let (sender, receiver) = mpsc::channel(2);
        let dropped = Arc::new(AtomicU64::new(0));
        let forward_dropped = dropped.clone();
        let (entered, entered_rx) = std::sync::mpsc::channel();
        let (release, release_rx) = std::sync::mpsc::channel();
        let (delivered, received) = std::sync::mpsc::channel();
        let forwarder = std::thread::spawn(move || {
            let mut first = true;
            drain_receiver(receiver, &forward_dropped, DROP_REPORT_INTERVAL, |record| {
                if first {
                    first = false;
                    entered.send(()).unwrap();
                    release_rx.recv().unwrap();
                }
                delivered.send(record.message).unwrap();
            });
        });
        let layer = ForwardLayer {
            sender,
            dropped: dropped.clone(),
            forwarder: forwarder.thread().clone(),
        };
        let make = || LogRecord {
            level: LEVEL_INFO,
            target: FORWARDER_TARGET,
            message: "event".into(),
        };
        assert!(layer.enqueue(make));
        entered_rx.recv_timeout(Duration::from_secs(2)).unwrap();
        assert!(layer.enqueue(make));
        assert!(layer.enqueue(make));
        assert_eq!(dropped.load(Ordering::Relaxed), 0);
        release.send(()).unwrap();
        for _ in 0..3 {
            assert_eq!(
                received.recv_timeout(Duration::from_secs(2)).unwrap(),
                "event"
            );
        }
        drop(layer);
        forwarder.join().unwrap();
    }

    #[test]
    fn formatting_panic_releases_reserved_capacity() {
        let (sender, mut receiver) = mpsc::channel(1);
        let layer = ForwardLayer {
            sender,
            dropped: Arc::new(AtomicU64::new(0)),
            forwarder: std::thread::current(),
        };
        let result = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
            layer.enqueue(|| panic!("format failed"));
        }));
        assert!(result.is_err());
        assert!(matches!(receiver.try_recv(), Ok(None)));
        assert!(layer.enqueue(|| LogRecord {
            level: LEVEL_INFO,
            target: FORWARDER_TARGET,
            message: "after panic".into(),
        }));
        assert_eq!(receiver.try_recv().unwrap().unwrap().message, "after panic");
    }

    #[test]
    fn startup_failure_disables_later_level_pushes() {
        let max = AtomicU8::new(LEVEL_DEBUG);
        let lock = Mutex::new(());
        let failed = AtomicBool::new(false);
        let rebuilds = AtomicU64::new(0);
        record_forwarder_failure(&max, &lock, &failed, || {
            rebuilds.fetch_add(1, Ordering::Relaxed);
        });
        assert!(failed.load(Ordering::Acquire));
        assert_eq!(max.load(Ordering::Relaxed), LEVEL_OFF);
        assert_eq!(rebuilds.load(Ordering::Relaxed), 1);

        update_forwarding_level(
            &max,
            &lock,
            &failed,
            i32::from(LEVEL_DEBUG),
            || panic!("failed forwarder must not restart"),
            || panic!("an unchanged OFF level does not need a rebuild"),
        );
        assert_eq!(max.load(Ordering::Relaxed), LEVEL_OFF);
    }

    #[test]
    fn startup_failure_during_install_keeps_gate_off() {
        let max = AtomicU8::new(LEVEL_OFF);
        let lock = Mutex::new(());
        let failed = AtomicBool::new(false);
        let rebuilds = AtomicU64::new(0);
        update_forwarding_level(
            &max,
            &lock,
            &failed,
            i32::from(LEVEL_DEBUG),
            || failed.store(true, Ordering::Release),
            || {
                rebuilds.fetch_add(1, Ordering::Relaxed);
            },
        );
        assert_eq!(max.load(Ordering::Relaxed), LEVEL_OFF);
        assert_eq!(rebuilds.load(Ordering::Relaxed), 1);
    }

    #[test]
    fn startup_panic_disables_forwarding_before_unwind() {
        let max = AtomicU8::new(LEVEL_OFF);
        let lock = Mutex::new(());
        let failed = AtomicBool::new(false);
        let rebuilds = AtomicU64::new(0);
        let result = std::panic::catch_unwind(|| {
            update_forwarding_level(
                &max,
                &lock,
                &failed,
                i32::from(LEVEL_DEBUG),
                || panic!("startup failed"),
                || {
                    rebuilds.fetch_add(1, Ordering::Relaxed);
                },
            );
        });
        assert!(result.is_err());
        assert!(failed.load(Ordering::Acquire));
        assert_eq!(max.load(Ordering::Relaxed), LEVEL_OFF);
        assert_eq!(rebuilds.load(Ordering::Relaxed), 1);
    }

    #[test]
    fn worker_startup_panic_disables_forwarding() {
        let max = Arc::new(AtomicU8::new(LEVEL_DEBUG));
        let lock = Arc::new(Mutex::new(()));
        let failed = Arc::new(AtomicBool::new(false));
        let worker_max = max.clone();
        let worker_lock = lock.clone();
        let worker_failed = failed.clone();
        let caller = std::thread::current().id();
        let worker = std::thread::spawn(move || {
            let id = std::thread::current().id();
            let result = guard_forwarder_startup(
                || -> Option<()> {
                    panic!("worker startup failed");
                },
                || record_forwarder_failure(&worker_max, &worker_lock, &worker_failed, || {}),
            );
            (id, result)
        });
        let (id, result) = worker.join().unwrap();
        assert_ne!(id, caller);
        assert!(result.is_none());
        assert!(failed.load(Ordering::Acquire));
        assert_eq!(max.load(Ordering::Relaxed), LEVEL_OFF);
    }

    #[test]
    fn pending_level_push_cannot_restart_after_startup_failure() {
        use std::sync::mpsc;
        let max = Arc::new(AtomicU8::new(LEVEL_OFF));
        let lock = Arc::new(Mutex::new(()));
        let failed = Arc::new(AtomicBool::new(false));
        let (entered, entered_rx) = mpsc::channel();
        let (fail, fail_rx) = mpsc::channel();
        let first_max = max.clone();
        let first_lock = lock.clone();
        let first_failed = failed.clone();
        let first = std::thread::spawn(move || {
            update_forwarding_level(
                &first_max,
                &first_lock,
                &first_failed,
                i32::from(LEVEL_DEBUG),
                || {
                    entered.send(()).unwrap();
                    fail_rx.recv().unwrap();
                    panic!("startup failed");
                },
                || {},
            );
        });
        entered_rx.recv_timeout(Duration::from_secs(2)).unwrap();
        let (pending, pending_rx) = mpsc::channel();
        let (resume, resume_rx) = mpsc::channel();
        let second_max = max.clone();
        let second_lock = lock.clone();
        let second_failed = failed.clone();
        let second = std::thread::spawn(move || {
            BEFORE_LEVEL_LOCK.with(|hook| *hook.borrow_mut() = Some((pending, resume_rx)));
            update_forwarding_level(
                &second_max,
                &second_lock,
                &second_failed,
                i32::from(LEVEL_DEBUG),
                || panic!("failed forwarder must not restart"),
                || panic!("OFF must not be republished"),
            );
        });
        pending_rx.recv_timeout(Duration::from_secs(2)).unwrap();
        fail.send(()).unwrap();
        assert!(first.join().is_err());
        assert!(failed.load(Ordering::Acquire));
        assert_eq!(max.load(Ordering::Relaxed), LEVEL_OFF);
        resume.send(()).unwrap();
        second.join().unwrap();
        assert_eq!(max.load(Ordering::Relaxed), LEVEL_OFF);
    }

    #[test]
    fn overlapping_level_updates_serialize_cache_rebuilds() {
        use std::sync::mpsc;
        let max = Arc::new(AtomicU8::new(LEVEL_OFF));
        let lock = Arc::new(Mutex::new(()));
        let (entered_tx, entered_rx) = mpsc::channel();
        let (release_tx, release_rx) = mpsc::channel();
        let first_max = max.clone();
        let first_lock = lock.clone();
        let first = std::thread::spawn(move || {
            update_level(&first_max, &first_lock, LEVEL_WARN, || {
                entered_tx.send(()).unwrap();
                release_rx.recv().unwrap();
            });
        });
        entered_rx.recv().unwrap();
        assert!(matches!(
            lock.try_lock(),
            Err(std::sync::TryLockError::WouldBlock)
        ));
        let (attempt_tx, attempt_rx) = mpsc::channel();
        let (rebuilt_tx, rebuilt_rx) = mpsc::channel();
        let second_max = max.clone();
        let second_lock = lock.clone();
        let second = std::thread::spawn(move || {
            attempt_tx.send(()).unwrap();
            update_level(&second_max, &second_lock, LEVEL_DEBUG, || {
                rebuilt_tx.send(()).unwrap();
            });
        });
        attempt_rx.recv().unwrap();
        assert!(rebuilt_rx.try_recv().is_err());
        release_tx.send(()).unwrap();
        first.join().unwrap();
        second.join().unwrap();
        rebuilt_rx.recv().unwrap();
        assert_eq!(max.load(Ordering::Relaxed), LEVEL_DEBUG);
    }

    // Uses the global threshold, so it is the only test that touches MAX_LEVEL.
    #[test]
    fn level_change_after_install_takes_effect() {
        let previous = MAX_LEVEL.load(Ordering::Relaxed);
        set_max_level(9);
        assert_eq!(MAX_LEVEL.load(Ordering::Relaxed), LEVEL_OFF);

        let (sender, mut receiver) = mpsc::channel(64);
        let dropped = Arc::new(AtomicU64::new(0));
        let subscriber =
            build_subscriber(sender, dropped.clone(), std::thread::current(), &MAX_LEVEL);
        tracing::subscriber::with_default(subscriber, || {
            set_max_level(i32::from(LEVEL_WARN));
            tracing::debug!(target: "databricks_zerobus_ingest_sdk::level", "below");
            set_max_level(i32::from(LEVEL_DEBUG));
            tracing::debug!(target: "databricks_zerobus_ingest_sdk::level", "above");
        });
        set_max_level(i32::from(previous));

        assert_eq!(receiver.try_recv().unwrap().unwrap().message, "above");
        assert!(receiver.try_recv().is_err());
        assert_eq!(dropped.load(Ordering::Relaxed), 0);
    }
}
