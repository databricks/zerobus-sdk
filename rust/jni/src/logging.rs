//! Forwards core `tracing` events to SLF4J.
//!
//! Events from the SDK crates pass a level gate whose threshold Java pushes (see
//! `NativeLogBridge`), then go through a bounded queue to one daemon thread attached to
//! the JVM, which calls `NativeLogBridge.log`. Queue admission never waits: full or busy
//! queues drop the event before formatting, and the forwarder reports the drops. The
//! forwarder ignores its own events, so they cannot re-enter the queue.

use std::cell::Cell;
use std::collections::VecDeque;
use std::fmt::{self, Debug, Write as _};
use std::sync::atomic::{AtomicU64, AtomicU8, Ordering};
use std::sync::{Arc, Mutex, Once, TryLockError};
use std::time::{Duration, Instant};

use jni::objects::{GlobalRef, JClass, JStaticMethodID, JValue};
use jni::signature::{Primitive, ReturnType};
use jni::sys::jint;
use jni::JNIEnv;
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
const IDLE_POLL_INTERVAL: Duration = Duration::from_millis(20);

/// Upper bound on how often the forwarder reports dropped events.
const DROP_REPORT_INTERVAL: Duration = Duration::from_secs(1);

const LOG_SIGNATURE: &str = "(ILjava/lang/String;Ljava/lang/String;)V";

/// Highest level code forwarded; `LEVEL_OFF` forwards nothing. Written by Java.
static MAX_LEVEL: AtomicU8 = AtomicU8::new(LEVEL_OFF);
static LEVEL_UPDATE_LOCK: Mutex<()> = Mutex::new(());

thread_local! {
    static IS_FORWARDER: Cell<bool> = const { Cell::new(false) };
}

/// Sets the highest forwarded level. Codes: 0 off, 1 error, 2 warn, 3 info, 4 debug,
/// 5 trace. Unknown codes disable forwarding rather than widen it.
pub fn set_max_level(code: jint) {
    let code = if (i32::from(LEVEL_ERROR)..=i32::from(LEVEL_TRACE)).contains(&code) {
        code as u8
    } else {
        LEVEL_OFF
    };
    update_level(&MAX_LEVEL, &LEVEL_UPDATE_LOCK, code, || {
        tracing::callsite::rebuild_interest_cache();
    });
}

fn update_level(max: &AtomicU8, lock: &Mutex<()>, code: u8, rebuild: impl FnOnce()) {
    let _guard = lock.lock().unwrap_or_else(|e| e.into_inner());
    if max.swap(code, Ordering::Relaxed) != code {
        rebuild();
    }
}

/// Installs forwarding after Java has verified the ABI. A failed class reference or
/// subscriber installation leaves logging unforwarded; a panic is caught by the JNI guard.
fn install(env: &mut JNIEnv<'_>, bridge: &JClass<'_>) {
    static INSTALL: Once = Once::new();
    INSTALL.call_once(|| {
        let bridge = match env.new_global_ref(bridge) {
            Ok(bridge) => bridge,
            Err(_) => {
                let _ = env.exception_clear();
                return;
            }
        };
        let queue = Arc::new(LogQueue::new(QUEUE_CAPACITY));
        let subscriber = build_subscriber(queue.clone(), &MAX_LEVEL);
        if tracing::subscriber::set_global_default(subscriber).is_err() {
            return;
        }
        let _ = std::thread::Builder::new()
            .name("zerobus-native-log".into())
            .spawn(move || run_forwarder(queue, bridge));
    });
}

fn build_subscriber(
    queue: Arc<LogQueue>,
    max_level: &'static AtomicU8,
) -> impl Subscriber + Send + Sync + 'static {
    Registry::default().with(ForwardLayer { queue }.with_filter(LevelGate { max_level }))
}

#[no_mangle]
pub extern "system" fn Java_com_databricks_zerobus_NativeLogBridge_nativeSetLogLevel<'local>(
    env: JNIEnv<'local>,
    class: JClass<'local>,
    level: jint,
) {
    guard(env, |mut env| {
        install(&mut env, &class);
        set_max_level(level);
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

struct LogQueue {
    records: Mutex<VecDeque<LogRecord>>,
    capacity: usize,
    dropped: AtomicU64,
}

impl LogQueue {
    fn new(capacity: usize) -> Self {
        Self {
            records: Mutex::new(VecDeque::with_capacity(capacity)),
            capacity,
            dropped: AtomicU64::new(0),
        }
    }

    fn enqueue(&self, make_record: impl FnOnce() -> LogRecord) {
        let mut records = match self.records.try_lock() {
            Ok(records) => records,
            Err(TryLockError::Poisoned(error)) => error.into_inner(),
            Err(TryLockError::WouldBlock) => {
                self.dropped.fetch_add(1, Ordering::Relaxed);
                return;
            }
        };
        if records.len() == self.capacity {
            self.dropped.fetch_add(1, Ordering::Relaxed);
            return;
        }
        records.push_back(make_record());
    }

    fn pop(&self) -> Option<LogRecord> {
        self.records
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .pop_front()
    }
}

struct ForwardLayer {
    queue: Arc<LogQueue>,
}

impl<S: Subscriber> Layer<S> for ForwardLayer {
    fn on_event(&self, event: &Event<'_>, _ctx: Context<'_, S>) {
        if IS_FORWARDER.with(Cell::get) {
            return;
        }
        self.queue.enqueue(|| {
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

fn run_forwarder(queue: Arc<LogQueue>, bridge: GlobalRef) {
    IS_FORWARDER.with(|flag| flag.set(true));
    let jvm = get_jvm();
    let mut env = match jvm.attach_current_thread_as_daemon() {
        Ok(env) => env,
        Err(_) => return,
    };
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
            return;
        }
    };

    let mut last_report = Instant::now();
    loop {
        if !drain_once(&queue, &mut last_report, Instant::now, |record| {
            forward(&mut env, &bridge, method, record);
        }) {
            std::thread::sleep(IDLE_POLL_INTERVAL);
        }
    }
}

fn drain_once(
    queue: &LogQueue,
    last_report: &mut Instant,
    now: impl FnOnce() -> Instant,
    mut emit: impl FnMut(LogRecord),
) -> bool {
    let mut emitted = false;
    if let Some(record) = queue.pop() {
        emit(record);
        emitted = true;
    }
    let now = now();
    if now.duration_since(*last_report) >= DROP_REPORT_INTERVAL {
        let n = queue.dropped.swap(0, Ordering::Relaxed);
        if n > 0 {
            emit(LogRecord {
                level: LEVEL_WARN,
                target: FORWARDER_TARGET,
                message: format!(
                    "dropped {n} native log events because the forwarding queue was full or busy"
                ),
            });
            emitted = true;
        }
        *last_report = now;
    }
    emitted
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
        let queue = Arc::new(LogQueue::new(capacity));
        let subscriber = build_subscriber(queue.clone(), max_level);
        tracing::subscriber::with_default(subscriber, emit);
        let mut records = Vec::new();
        while let Some(record) = queue.pop() {
            records.push(record);
        }
        (records, queue.dropped.load(Ordering::Relaxed))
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
        let (records, _) = capture(&MAX, 64, || {
            tracing::error!(target: "databricks_zerobus_ingest_sdk::off", "e");
        });
        assert!(records.is_empty());
    }

    #[test]
    fn gate_rejects_third_party_targets_even_at_trace() {
        static MAX: AtomicU8 = AtomicU8::new(LEVEL_TRACE);
        let (records, _) = capture(&MAX, 64, || {
            tracing::debug!(target: "h2::codec", "frame");
            tracing::info!(target: "databricks_zerobus_ingest_sdk::sdk", "kept");
            tracing::info!(target: "databricks_zerobus_ingest_sdkx::nope", "dropped");
        });
        let targets: Vec<&str> = records.iter().map(|r| r.target).collect();
        assert_eq!(targets, vec!["databricks_zerobus_ingest_sdk::sdk"]);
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
    fn full_or_busy_queue_skips_formatting() {
        let queue = LogQueue::new(1);
        let formatted = AtomicU64::new(0);
        queue.enqueue(|| LogRecord {
            level: LEVEL_WARN,
            target: FORWARDER_TARGET,
            message: "first".into(),
        });
        queue.enqueue(|| {
            formatted.fetch_add(1, Ordering::Relaxed);
            unreachable!()
        });
        queue.pop();
        let lock = queue.records.lock().unwrap();
        queue.enqueue(|| {
            formatted.fetch_add(1, Ordering::Relaxed);
            unreachable!()
        });
        drop(lock);
        assert_eq!(formatted.load(Ordering::Relaxed), 0);
        assert_eq!(queue.dropped.load(Ordering::Relaxed), 2);
    }

    #[test]
    fn idle_queue_reports_drops_at_warn_with_rate_limit() {
        let queue = LogQueue::new(1);
        queue.enqueue(|| LogRecord {
            level: LEVEL_INFO,
            target: FORWARDER_TARGET,
            message: "queued".into(),
        });
        queue.enqueue(|| unreachable!());
        assert!(queue.pop().is_some());
        let start = Instant::now();
        let mut last = start;
        let mut emitted = Vec::new();
        assert!(!drain_once(
            &queue,
            &mut last,
            || start,
            |r| emitted.push(r)
        ));
        // A drop may be counted after the consumer has already found the queue empty.
        queue.dropped.fetch_add(1, Ordering::Relaxed);
        assert!(drain_once(
            &queue,
            &mut last,
            || start + DROP_REPORT_INTERVAL,
            |r| emitted.push(r)
        ));
        assert_eq!(emitted.len(), 1);
        assert_eq!(emitted[0].level, LEVEL_WARN);
        assert_eq!(emitted[0].target, FORWARDER_TARGET);
        assert_eq!(
            emitted[0].message,
            "dropped 2 native log events because the forwarding queue was full or busy"
        );
        assert_eq!(queue.dropped.load(Ordering::Relaxed), 0);
        queue.dropped.fetch_add(1, Ordering::Relaxed);
        assert!(!drain_once(
            &queue,
            &mut last,
            || start + DROP_REPORT_INTERVAL + Duration::from_millis(500),
            |r| emitted.push(r)
        ));
        assert!(drain_once(
            &queue,
            &mut last,
            || start + DROP_REPORT_INTERVAL * 2,
            |r| emitted.push(r)
        ));
        assert_eq!(emitted.len(), 2);
        assert_eq!(emitted[1].level, LEVEL_WARN);
    }

    #[test]
    fn report_clock_is_sampled_after_delivery() {
        let queue = LogQueue::new(1);
        queue.enqueue(|| LogRecord {
            level: LEVEL_INFO,
            target: FORWARDER_TARGET,
            message: "queued".into(),
        });
        queue.dropped.fetch_add(1, Ordering::Relaxed);
        let start = Instant::now();
        let mut last = start;
        let delivered = Cell::new(false);
        let mut levels = Vec::new();
        drain_once(
            &queue,
            &mut last,
            || {
                assert!(delivered.get());
                start + DROP_REPORT_INTERVAL
            },
            |record| {
                delivered.set(true);
                levels.push(record.level);
            },
        );
        assert_eq!(levels, vec![LEVEL_INFO, LEVEL_WARN]);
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

        let queue = Arc::new(LogQueue::new(64));
        let subscriber = build_subscriber(queue.clone(), &MAX_LEVEL);
        tracing::subscriber::with_default(subscriber, || {
            set_max_level(i32::from(LEVEL_WARN));
            tracing::debug!(target: "databricks_zerobus_ingest_sdk::level", "below");
            set_max_level(i32::from(LEVEL_DEBUG));
            tracing::debug!(target: "databricks_zerobus_ingest_sdk::level", "above");
        });
        set_max_level(i32::from(previous));

        assert_eq!(queue.pop().unwrap().message, "above");
        assert!(queue.pop().is_none());
    }
}
