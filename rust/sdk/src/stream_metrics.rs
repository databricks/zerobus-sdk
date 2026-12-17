//! Process-wide counters for language bindings. No transport callback crosses
//! the ABI. A listener reads the cumulative totals on its own collection thread.

use std::sync::atomic::{AtomicU64, AtomicUsize, Ordering};
use std::sync::OnceLock;

const SHARDS: usize = 32;
static COUNTERS: OnceLock<[Counters; SHARDS]> = OnceLock::new();
static NEXT: AtomicUsize = AtomicUsize::new(0);

// Distribute busy streams across cache lines. No locks, allocations or
// cross-stream registry traversal on admission, acknowledgement or replay.
#[repr(align(64))]
#[derive(Debug, Default)]
pub(crate) struct Counters {
    pub(crate) records: AtomicU64,
    pub(crate) bytes: AtomicU64,
    pub(crate) acked_records: AtomicU64,
    pub(crate) acked_bytes: AtomicU64,
    pub(crate) in_flight: AtomicU64,
    pub(crate) errors: AtomicU64,
    pub(crate) reconnects: AtomicU64,
}

impl Counters {
    pub(crate) fn for_stream() -> Option<&'static Self> {
        COUNTERS
            .get()
            .map(|shards| &shards[NEXT.fetch_add(1, Ordering::Relaxed) % SHARDS])
    }

    pub(crate) fn sent(&self, records: u64, bytes: u64) {
        self.records.fetch_add(records, Ordering::Relaxed);
        self.bytes.fetch_add(bytes, Ordering::Relaxed);
    }
}

/// Enables collection for streams created from this point on. Existing
/// streams stay uninstrumented to avoid unmatched acknowledgments.
pub fn enable_stream_metrics() {
    COUNTERS.get_or_init(Default::default);
}

/// Returns the selected aggregate metric, or zero for an unknown metric.
pub fn stream_metric(kind: i32) -> u64 {
    let Some(counters) = COUNTERS.get() else {
        return 0;
    };
    counters.iter().fold(0u64, |sum, shard| {
        let counter = match kind {
            1 => &shard.records,
            2 => &shard.bytes,
            3 => &shard.acked_records,
            4 => &shard.acked_bytes,
            5 => &shard.in_flight,
            6 => &shard.reconnects,
            7 => &shard.errors,
            _ => return 0,
        };
        sum.wrapping_add(counter.load(Ordering::Relaxed))
    })
}
