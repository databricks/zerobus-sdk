//! Pull-based per-stream counters returned by `ZerobusStream::stats()` and
//! `ZerobusArrowStream::stats()`.
//!
//! The stream owns one [`StreamStatsState`]. Ingest, acknowledgment, recovery and
//! error paths update it with atomics; the accessor copies it into a
//! [`StreamStats`] snapshot without waiting on any task. Error writes go through
//! [`ServerErrorSender`], which records what it publishes, except that some publications are
//! deliberately watch-only. The snapshot keeps the latest recording, so a failure recorded
//! again, for example a retryable `Unavailable` recorded by both the receiver and the
//! supervisor, carries the later timestamp. Once the stream's terminal cause is recorded,
//! later recordings are ignored.

use std::sync::atomic::{AtomicI64, AtomicU64, Ordering};
use std::sync::{Arc, PoisonError, RwLock};
use std::time::{Duration, SystemTime};

use tokio::sync::watch;

use crate::offset_generator::OffsetId;
use crate::{GrpcCode, GrpcStatus, ZerobusError};

/// Point-in-time view of a stream's counters.
///
/// Each field is read separately, so a snapshot taken during concurrent ingest or
/// acknowledgment can mix values from slightly different moments. Multiplexed
/// streams do not expose these counters.
#[non_exhaustive]
#[derive(Debug, Clone)]
pub struct StreamStats {
    /// Records accepted by ingest and not yet acknowledged, counted per record rather than
    /// per batch. See the crate README's Stream Statistics section for the counting rules.
    pub records_in_flight: u64,
    /// Offset of the most recently acknowledged batch, or `None` before the first
    /// acknowledgment. Never decreases.
    pub last_acked_offset: Option<OffsetId>,
    /// Automatic recoveries that completed successfully since the stream was
    /// created. Initial stream creation is not counted.
    pub reconnects: u64,
    /// Most recent error the stream published, kept after a successful recovery. Server closes
    /// the SDK recovers from as routine are not recorded, and one that ends the stream is. After
    /// a terminal failure it holds the terminal cause; see the crate README's Stream Statistics
    /// section.
    pub last_error: Option<LastStreamError>,
}

/// The most recent error a stream published.
#[non_exhaustive]
#[derive(Debug, Clone)]
pub struct LastStreamError {
    /// Human-readable error message, the same text as the error's `Display` output.
    /// Use `error` to tell error kinds apart; do not parse this text.
    pub message: String,
    /// Whether the error is retryable, as reported by `ZerobusError::is_retryable`.
    pub is_retryable: bool,
    /// When the stream recorded the error.
    pub timestamp: SystemTime,
    /// The typed error the stream recorded. For a server `InvalidArgument` that ends a gRPC
    /// stream this is the original `StreamClosedError`, while the terminal error that `flush` and
    /// `wait_for_offset` return is `ZerobusError::InvalidArgument`.
    pub error: ZerobusError,
}

impl LastStreamError {
    /// Returns the gRPC status code of the error, or `None` when the error's
    /// variant keeps no gRPC status. A `None` does not prove the error was local:
    /// see `ZerobusError::grpc_status`.
    pub fn grpc_code(&self) -> Option<GrpcCode> {
        self.error.grpc_status().map(GrpcStatus::code)
    }

    /// Returns the retry delay the server sent with the error in a `RetryInfo`
    /// detail, or `None` when the error's variant keeps no gRPC status or the server
    /// sent none. It is the server's hint, not the SDK's actual wait.
    pub fn retry_delay(&self) -> Option<Duration> {
        self.error.grpc_status().and_then(GrpcStatus::retry_delay)
    }
}

/// Thread-safe handle that reads a stream's counters without a reference to the
/// stream. Use it where the stream itself is behind a lock or owned elsewhere; the
/// reader keeps returning the last values after the stream is closed.
#[non_exhaustive]
#[derive(Debug, Clone)]
pub struct StreamStatsReader {
    state: Arc<StreamStatsState>,
}

impl StreamStatsReader {
    /// Returns a snapshot of the stream's counters. Same semantics as
    /// `ZerobusStream::stats`.
    pub fn stats(&self) -> StreamStats {
        self.state.snapshot()
    }
}

/// Shared counters for one stream. `last_acked_offset` holds `-1` until the first
/// acknowledgment; offsets start at 0.
#[derive(Debug)]
pub(crate) struct StreamStatsState {
    records_in_flight: AtomicU64,
    last_acked_offset: AtomicI64,
    reconnects: AtomicU64,
    last_error: RwLock<LastErrorSlot>,
}

#[derive(Debug, Default)]
struct LastErrorSlot {
    error: Option<LastStreamError>,
    /// Set once the stream's terminal cause is recorded, so a task that outlives the failure
    /// can't replace it.
    sealed: bool,
}

impl Default for StreamStatsState {
    fn default() -> Self {
        Self {
            records_in_flight: AtomicU64::new(0),
            last_acked_offset: AtomicI64::new(-1),
            reconnects: AtomicU64::new(0),
            last_error: RwLock::new(LastErrorSlot::default()),
        }
    }
}

impl StreamStatsState {
    pub(crate) fn reader(self: &Arc<Self>) -> StreamStatsReader {
        StreamStatsReader {
            state: Arc::clone(self),
        }
    }

    pub(crate) fn record_admitted(&self, records: u64) {
        self.records_in_flight.fetch_add(records, Ordering::Relaxed);
    }

    /// Reverses `record_admitted` for a batch withdrawn before it reached the wire.
    #[cfg_attr(not(feature = "arrow-flight"), allow(dead_code))]
    pub(crate) fn record_withdrawn(&self, records: u64) {
        self.subtract_in_flight(records);
    }

    /// Records newly made durable on the server. Callers pass the delta since their
    /// previous acknowledgment, so partially acknowledged batches are counted exactly.
    pub(crate) fn record_acked_records(&self, records: u64) {
        self.subtract_in_flight(records);
    }

    pub(crate) fn record_acked_offset(&self, offset: OffsetId) {
        self.last_acked_offset.fetch_max(offset, Ordering::Relaxed);
    }

    pub(crate) fn record_reconnect(&self) {
        self.reconnects.fetch_add(1, Ordering::Relaxed);
    }

    /// Records `error` unless the terminal cause is already recorded.
    pub(crate) fn record_error(&self, error: &ZerobusError) {
        self.write_error(error, false);
    }

    /// Records the stream's terminal cause; later `record_error` calls are ignored.
    pub(crate) fn record_terminal_error(&self, error: &ZerobusError) {
        self.write_error(error, true);
    }

    fn write_error(&self, error: &ZerobusError, terminal: bool) {
        let mut slot = self
            .last_error
            .write()
            .unwrap_or_else(PoisonError::into_inner);
        if slot.sealed {
            return;
        }
        slot.error = Some(LastStreamError {
            message: error.to_string(),
            is_retryable: error.is_retryable(),
            timestamp: SystemTime::now(),
            error: error.clone(),
        });
        slot.sealed = terminal;
    }

    pub(crate) fn snapshot(&self) -> StreamStats {
        let last_acked = self.last_acked_offset.load(Ordering::Relaxed);
        StreamStats {
            records_in_flight: self.records_in_flight.load(Ordering::Relaxed),
            last_acked_offset: (last_acked >= 0).then_some(last_acked),
            reconnects: self.reconnects.load(Ordering::Relaxed),
            last_error: self
                .last_error
                .read()
                .unwrap_or_else(PoisonError::into_inner)
                .error
                .clone(),
        }
    }

    // Written out by hand: newest-stable clippy flags `AtomicU64::fetch_update` as deprecated.
    fn subtract_in_flight(&self, records: u64) {
        let mut previous = self.records_in_flight.load(Ordering::Relaxed);
        while let Err(actual) = self.records_in_flight.compare_exchange_weak(
            previous,
            previous.saturating_sub(records),
            Ordering::Relaxed,
            Ordering::Relaxed,
        ) {
            previous = actual;
        }
        debug_assert!(
            previous >= records,
            "records in flight underflow: {previous} < {records}"
        );
    }
}

/// Sender for a stream's server-error watch channel that also records errors in the
/// stream's [`StreamStatsState`]. `send` publishes a value and records a `Some`; `record` and
/// `record_terminal` record without publishing; the `*_unrecorded` methods only publish.
#[derive(Clone)]
pub(crate) struct ServerErrorSender {
    tx: watch::Sender<Option<ZerobusError>>,
    stats: Arc<StreamStatsState>,
}

impl ServerErrorSender {
    pub(crate) fn new(
        tx: watch::Sender<Option<ZerobusError>>,
        stats: Arc<StreamStatsState>,
    ) -> Self {
        Self { tx, stats }
    }

    pub(crate) fn send(
        &self,
        value: Option<ZerobusError>,
    ) -> Result<(), watch::error::SendError<Option<ZerobusError>>> {
        if let Some(error) = &value {
            self.stats.record_error(error);
        }
        self.tx.send(value)
    }

    /// Records an error without publishing it.
    pub(crate) fn record(&self, error: &ZerobusError) {
        self.stats.record_error(error);
    }

    /// Records the stream's terminal cause without publishing it. Later recordings are ignored.
    pub(crate) fn record_terminal(&self, error: &ZerobusError) {
        self.stats.record_terminal_error(error);
    }

    /// Publishes a value without recording it: a routine stop, or a terminal error whose original was recorded.
    pub(crate) fn send_unrecorded(
        &self,
        value: Option<ZerobusError>,
    ) -> Result<(), watch::error::SendError<Option<ZerobusError>>> {
        self.tx.send(value)
    }

    #[cfg(feature = "arrow-flight")]
    pub(crate) fn send_replace_unrecorded(&self, value: Option<ZerobusError>) {
        self.tx.send_replace(value);
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::GrpcStatus;

    fn retryable() -> ZerobusError {
        ZerobusError::StreamClosedError(GrpcStatus::unavailable("transient"))
    }

    #[test]
    fn reader_observes_updates_from_the_shared_state() {
        let state = Arc::new(StreamStatsState::default());
        let reader = state.reader();
        state.record_admitted(2);
        state.record_acked_records(1);
        state.record_acked_offset(0);
        let stats = reader.clone().stats();
        assert_eq!(stats.records_in_flight, 1);
        assert_eq!(stats.last_acked_offset, Some(0));
    }

    #[test]
    fn fresh_state_reports_zeroes_and_no_offset() {
        let stats = StreamStatsState::default().snapshot();
        assert_eq!(stats.records_in_flight, 0);
        assert_eq!(stats.last_acked_offset, None);
        assert_eq!(stats.reconnects, 0);
        assert!(stats.last_error.is_none());
    }

    #[test]
    fn in_flight_counts_records_up_on_admit_and_down_on_ack() {
        let state = StreamStatsState::default();
        state.record_admitted(3);
        state.record_admitted(1);
        assert_eq!(state.snapshot().records_in_flight, 4);
        state.record_acked_records(3);
        state.record_acked_offset(0);
        let stats = state.snapshot();
        assert_eq!(stats.records_in_flight, 1);
        assert_eq!(stats.last_acked_offset, Some(0));
    }

    #[test]
    fn withdrawn_admission_is_not_in_flight() {
        let state = StreamStatsState::default();
        state.record_admitted(5);
        state.record_withdrawn(5);
        assert_eq!(state.snapshot().records_in_flight, 0);
        assert_eq!(state.snapshot().last_acked_offset, None);
    }

    #[test]
    #[cfg(debug_assertions)]
    #[should_panic(expected = "records in flight underflow")]
    fn in_flight_underflow_is_caught_in_debug_builds() {
        let state = StreamStatsState::default();
        state.record_admitted(2);
        state.record_acked_records(5);
    }

    #[test]
    #[cfg(not(debug_assertions))]
    fn in_flight_underflow_saturates_in_release_builds() {
        let state = StreamStatsState::default();
        state.record_admitted(2);
        state.record_acked_records(5);
        assert_eq!(state.snapshot().records_in_flight, 0);
    }

    #[test]
    fn last_acked_offset_is_monotonic() {
        let state = StreamStatsState::default();
        state.record_admitted(3);
        state.record_acked_offset(4);
        state.record_acked_offset(2);
        assert_eq!(state.snapshot().last_acked_offset, Some(4));
    }

    #[test]
    fn reconnects_count_successful_recoveries() {
        let state = StreamStatsState::default();
        state.record_reconnect();
        state.record_reconnect();
        assert_eq!(state.snapshot().reconnects, 2);
    }

    #[test]
    fn terminal_error_is_not_replaced_by_a_later_recording() {
        let state = StreamStatsState::default();
        state.record_error(&retryable());
        state.record_terminal_error(&ZerobusError::InvalidArgument("terminal".into()));
        state.record_error(&retryable());
        let last = state.snapshot().last_error.expect("error recorded");
        assert!(
            matches!(last.error, ZerobusError::InvalidArgument(_)),
            "{last:?}"
        );
    }

    #[test]
    fn last_error_keeps_message_retryability_and_is_replaced() {
        let state = StreamStatsState::default();
        state.record_error(&retryable());
        let first = state.snapshot().last_error.expect("error recorded");
        assert!(first.message.contains("transient"));
        assert!(first.is_retryable);
        assert!(matches!(first.error, ZerobusError::StreamClosedError(_)));

        state.record_error(&ZerobusError::InvalidArgument("bad".into()));
        let second = state.snapshot().last_error.expect("error recorded");
        assert!(second.message.contains("bad"));
        assert!(!second.is_retryable);
        assert!(matches!(second.error, ZerobusError::InvalidArgument(_)));
        assert!(second.timestamp >= first.timestamp);
    }

    #[tokio::test]
    async fn server_error_sender_records_only_published_errors() {
        let stats = Arc::new(StreamStatsState::default());
        let (tx, rx) = watch::channel(None);
        let sender = ServerErrorSender::new(tx, Arc::clone(&stats));

        sender.send_unrecorded(Some(retryable())).unwrap();
        assert!(rx.borrow().is_some());
        assert!(stats.snapshot().last_error.is_none());

        sender.send(None).unwrap();
        assert!(stats.snapshot().last_error.is_none());

        sender.send(Some(retryable())).unwrap();
        assert!(stats.snapshot().last_error.is_some());
        assert!(rx.borrow().is_some());

        sender.send(None).unwrap();
        assert!(rx.borrow().is_none());
        // Clearing the watch value keeps the recorded error.
        assert!(stats.snapshot().last_error.is_some());
    }
    #[cfg(feature = "arrow-flight")]
    #[test]
    fn unrecorded_replace_retains_the_watch_value_without_receivers() {
        let stats = Arc::new(StreamStatsState::default());
        let (tx, rx) = watch::channel(None);
        let sender = ServerErrorSender::new(tx, Arc::clone(&stats));
        drop(rx);

        sender.send_replace_unrecorded(Some(retryable()));
        let rx = sender.tx.subscribe();
        assert!(rx.borrow().is_some());
        assert!(stats.snapshot().last_error.is_none());
    }

    fn last_error_of(error: &ZerobusError) -> LastStreamError {
        let state = StreamStatsState::default();
        state.record_error(error);
        state.snapshot().last_error.expect("error recorded")
    }

    #[test]
    fn last_error_exposes_status_code_and_server_retry_delay() {
        use tonic_types::{ErrorDetails, StatusExt};
        for code in [tonic::Code::ResourceExhausted, tonic::Code::Unavailable] {
            let status = tonic::Status::with_error_details(
                code,
                "slow down",
                ErrorDetails::with_retry_info(Some(Duration::from_secs(7))),
            );
            let error = ZerobusError::StreamClosedError(GrpcStatus::from_tonic(&status));
            let last = last_error_of(&error);
            assert_eq!(last.grpc_code(), Some(GrpcCode::from_tonic(code)));
            assert_eq!(last.retry_delay(), Some(Duration::from_secs(7)));
        }
    }

    #[test]
    fn last_error_without_retry_info_has_code_and_no_delay() {
        let last = last_error_of(&retryable());
        assert_eq!(last.grpc_code(), Some(GrpcCode::Unavailable));
        assert_eq!(last.retry_delay(), None);
    }

    #[test]
    fn local_last_error_has_no_status_code_or_delay() {
        let last = last_error_of(&ZerobusError::InvalidStateError("closed".to_string()));
        assert_eq!(last.grpc_code(), None);
        assert_eq!(last.retry_delay(), None);
    }
}
