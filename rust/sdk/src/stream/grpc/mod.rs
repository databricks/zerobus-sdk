//! JSON and Protocol Buffer ingestion stream.
//!
//! `ZerobusStream` is the main user-facing type for streaming records into a
//! Delta table. This module owns the struct, the constructor that wires
//! together the supervisor + IO tasks, and the `Drop` impl. Behavior is
//! split across sibling files by concern; the boundary column marks which
//! pieces are transport-agnostic (candidates for a shared `StreamCore`) vs
//! gRPC-specific.
//!
//! | File                  | Concern                                            | Boundary           |
//! |-----------------------|----------------------------------------------------|--------------------|
//! | `types.rs`            | Internal types (`IngestRequest`, channel messages) | Transport-agnostic |
//! | `ingest.rs`           | Public `ingest_*` methods                          | Transport-agnostic |
//! | `mux_lane.rs`         | Private mux lane hooks and gRPC adapter            | gRPC-specific      |
//! | `acks.rs`             | `flush`, `wait_for_offset`, unacked queries        | Transport-agnostic |
//! | `close.rs`            | `close`, `is_closed`, task shutdown                | Transport-agnostic |
//! | `callback_handler.rs` | User-callback dispatch task                        | Transport-agnostic |
//! | `connection.rs`       | gRPC bidirectional stream setup                    | gRPC-specific      |
//! | `transport.rs`        | Ephemeral/persistent RPC seam (`eos`)              | gRPC-specific      |
//! | `sender.rs`           | Outbound gRPC sender task                          | gRPC-specific      |
//! | `receiver.rs`         | Inbound gRPC receiver task                         | gRPC-specific      |
//! | `supervisor.rs`       | Create → spawn → recover loop                      | gRPC-specific      |

use std::collections::HashMap;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, OnceLock};

use tokio::sync::RwLock;
use tokio_util::sync::CancellationToken;
use tracing::instrument;

use crate::grpc_channel::GrpcChannelSource;
use crate::landing_zone::LandingZone;
use crate::stream_stats::{ServerErrorSender, StreamStats, StreamStatsReader, StreamStatsState};
use crate::{
    DynamicRecord, HeadersProvider, MessageDescriptor, OffsetId, OffsetIdGenerator,
    StreamConfigurationOptions, StreamType, TableProperties, ZerobusError, ZerobusResult,
};

mod acks;
mod callback_handler;
mod close;
mod connection;
mod ingest;
mod mux_lane;
mod receiver;
mod sender;
mod supervisor;
mod transport;
pub(crate) mod types;

use transport::GrpcConnectionMode;
use types::{IngestRequest, OneshotMap, RecordLandingZone};

#[cfg(feature = "test-hooks")]
#[derive(Clone)]
struct TestBarrier {
    reached: Arc<tokio::sync::Notify>,
    proceed: Arc<tokio::sync::Notify>,
}

#[cfg(feature = "test-hooks")]
#[derive(Default)]
struct TestHooks {
    wait_timeout: tokio::sync::Mutex<Option<TestBarrier>>,
}

#[cfg(feature = "testing")]
pub use callback_handler::CallbackHandlerHarness;

/// Maximum time to read the response stream after the request stream ends, and to wait
/// for the receiver/sender tasks to finish during stream teardown.
pub(super) const STREAM_TEARDOWN_DRAIN_TIMEOUT_MS: u64 = 500;

/// Represents an active ingestion stream to a Databricks Delta table.
///
/// A `ZerobusStream` manages JSON or Protocol Buffer ingestion into
/// a Unity Catalog table over a bidirectional gRPC stream. It handles
/// authentication, automatic recovery, acknowledgment tracking, and
/// graceful shutdown.
///
/// # Lifecycle
///
/// 1. Create a stream via `ZerobusSdk::stream_builder()`
/// 2. Ingest records in a loop with `ingest_record_offset()`
/// 3. Call `flush()` to confirm all queued records are acknowledged
/// 4. Close the stream with `close()` to release resources
///
/// # Examples
///
/// ```no_run
/// # use databricks_zerobus_ingest_sdk::*;
/// # async fn example(mut stream: ZerobusStream, records: Vec<Vec<u8>>) -> Result<(), ZerobusError> {
/// // Ingest records in a loop (queue only)
/// for data in records {
///     stream.ingest_record_offset(data).await?;
/// }
///
/// // Confirm all queued records at once
/// stream.flush().await?;
///
/// // Close the stream gracefully
/// stream.close().await?;
/// # Ok(())
/// # }
/// ```
#[non_exhaustive]
pub struct ZerobusStream {
    /// This is a 128-bit UUID that is unique across all streams in the system,
    /// not just within a single table. The server returns this ID in the CreateStreamResponse
    /// after validating the table properties and establishing the gRPC connection.
    pub(crate) stream_id: Option<String>,
    /// Kind of stream used when sending records.
    pub stream_type: StreamType,
    /// For a persistent (Eos) stream resumed from a prior session, the offset
    /// the server had durably committed at resume time (`last_committed_offset`
    /// from the resume response); for one created with a seed above 0,
    /// `seed - 1`. `None` for ephemeral streams and for a persistent stream
    /// created without a seed. Only read through the `eos`-gated accessor.
    // Used by the feature-gated public API introduced in the downstream PR.
    #[allow(dead_code)]
    pub(crate) last_committed_offset: Option<OffsetId>,
    /// Gets headers which are used in the first request to establish connection with the server.
    pub headers_provider: Arc<dyn HeadersProvider>,
    /// The stream configuration options related to recovery, fetching OAuth tokens, etc.
    pub options: StreamConfigurationOptions,
    /// The table properties - table name and descriptor of the table.
    pub(crate) table_properties: TableProperties,
    // The fields below have no visibility modifier: they are private to this
    // module, but accessible from descendant modules (the sibling files under
    // `stream/grpc/`) per Rust's visibility rules. That is what we want — no
    // external crate or other module should reach into stream internals.
    /// Logical landing zone that stores records the user has submitted but the sender task has not yet placed on the wire.
    landing_zone: RecordLandingZone,
    /// Map of logical offset to oneshot sender.
    oneshot_map: Arc<tokio::sync::Mutex<OneshotMap>>,
    // Only teardown needs exclusive access. Ingest and wait never take this lock.
    shutdown: tokio::sync::Mutex<Shutdown>,
    // A close submitted during teardown must see that same flush outcome.
    close_result: OnceLock<ZerobusResult<()>>,
    /// The generator of logical offset IDs. Used to generate monotonically increasing offset IDs, even if the stream recovers.
    logical_offset_id_generator: OffsetIdGenerator,
    /// Signal that the stream is caught up to the given offset.
    logical_last_received_offset_id_tx: tokio::sync::watch::Sender<Option<OffsetId>>,
    /// Persistent offset ID receiver to ensure at least one receiver exists, preventing SendError
    _logical_last_received_offset_id_rx: tokio::sync::watch::Receiver<Option<OffsetId>>,
    /// A vector of records that have failed to be acknowledged.
    failed_records: Arc<RwLock<Vec<crate::EncodedBatch>>>,
    /// Flag indicating if the stream has been closed.
    is_closed: Arc<AtomicBool>,
    /// Set when the caller starts closing the stream.
    user_closed: AtomicBool,
    /// Allows one recreate of this stream to replay its records.
    pub(crate) recreate_state: crate::stream::recreate_claim::RecreateState,
    /// Wakes capacity waiters when user close starts.
    user_close_token: CancellationToken,
    /// Sync mutex to ensure that offset generation and record ingestion happen atomically.
    sync_mutex: Arc<tokio::sync::Mutex<()>>,
    /// Persistent signal that wakes capacity waiters when the stream becomes terminal.
    terminal_token: CancellationToken,
    /// Watch channel for last error received from the server.
    server_error_rx: tokio::sync::watch::Receiver<Option<ZerobusError>>,
    /// Final supervisor error, protected from later transient watch updates.
    terminal_error: Arc<OnceLock<ZerobusError>>,
    /// Counters returned by `stats()`, updated by the ingest, ack and recovery paths.
    stream_stats: Arc<StreamStatsState>,
    #[cfg(feature = "test-hooks")]
    teardown_hooks: sender::TeardownHooks,
    /// Cancellation token to signal receiver and sender tasks to abort. It is sent either when stream is closed or dropped.
    cancellation_token: CancellationToken,
    /// Stops the callback handler task. Close cancels it only after the supervisor has shut
    /// down, so acks applied during that shutdown still reach the callback.
    callback_cancellation_token: CancellationToken,
    /// Resolved message descriptor for building dynamic-proto records, supplied by
    /// the builder. `None` for JSON and compiled-proto streams.
    dynamic_message_descriptor: Option<MessageDescriptor>,
    /// Orders admission of asynchronous FFI calls, not Rust SDK calls.
    #[cfg(feature = "internal-arrow-c-data")]
    ffi_admission: Arc<crate::internal::ffi_admission::Queue>,
    #[cfg(feature = "test-hooks")]
    receiver_teardown: Arc<tokio::sync::Notify>,
    #[cfg(feature = "test-hooks")]
    test_hooks: Arc<TestHooks>,
}

struct Shutdown {
    /// Supervisor task that manages the stream lifecycle such as stream creation, recovery, etc.
    /// It orchestrates the receiver and sender tasks.
    supervisor_task: tokio::task::JoinHandle<Result<(), ZerobusError>>,
    /// Cached outcome of the bounded supervisor shutdown attempt.
    supervisor_shutdown_result: Option<ZerobusResult<()>>,
    /// Cached outcome of the close flush so a cancelled teardown can resume.
    flush_result: Option<ZerobusResult<()>>,
    /// Callback handler task that executes callbacks in a separate thread.
    callback_handler_task: Option<tokio::task::JoinHandle<()>>,
}

/// Owns tasks spawned while a stream is opening. If the constructor future is
/// cancelled before it can move those handles into `ZerobusStream`, dropping
/// this guard cancels and aborts them instead of detaching them.
type StreamInitializationTasks = (
    tokio::task::JoinHandle<Result<(), ZerobusError>>,
    Option<tokio::task::JoinHandle<()>>,
);

struct StreamInitializationGuard {
    cancellation_token: CancellationToken,
    tasks: Option<StreamInitializationTasks>,
}

impl StreamInitializationGuard {
    fn new(
        cancellation_token: CancellationToken,
        supervisor_task: tokio::task::JoinHandle<Result<(), ZerobusError>>,
        callback_handler_task: Option<tokio::task::JoinHandle<()>>,
    ) -> Self {
        Self {
            cancellation_token,
            tasks: Some((supervisor_task, callback_handler_task)),
        }
    }

    fn disarm(mut self) -> StreamInitializationTasks {
        self.tasks
            .take()
            .expect("initialization guard must own its tasks")
    }
}

impl Drop for StreamInitializationGuard {
    fn drop(&mut self) {
        let Some((supervisor, callback)) = self.tasks.take() else {
            return;
        };
        self.cancellation_token.cancel();
        // Aborting the supervisor also drops its abort-on-drop IO handles.
        // No records have been admitted before construction completes.
        supervisor.abort();
        if let Some(callback) = callback {
            callback.abort();
        }
    }
}

impl ZerobusStream {
    /// Creates a new ephemeral stream for ingesting records.
    #[instrument(level = "debug", skip_all)]
    pub(crate) async fn new_stream(
        channel: Arc<GrpcChannelSource>,
        table_properties: TableProperties,
        headers_provider: Arc<dyn HeadersProvider>,
        options: StreamConfigurationOptions,
    ) -> ZerobusResult<Self> {
        Self::new_with_kind(
            channel,
            table_properties,
            headers_provider,
            options,
            StreamType::Ephemeral,
            GrpcConnectionMode::Ephemeral,
        )
        .await
    }

    /// Creates or resumes a persistent (Eos) stream.
    ///
    /// With `resume_stream_id = None` the server mints a new stream and its id
    /// is available via [`stream_id`](Self::stream_id); its first record gets
    /// `offset_id_seed`, or 0 when unset. With `Some(id)` the SDK
    /// reconnects to an existing persistent stream, reseeds its offset generator
    /// to continue after the server's committed offset, and re-sends only the
    /// records the server has not yet durably stored.
    // Used by the feature-gated public API introduced in the downstream PR.
    #[allow(dead_code)]
    #[instrument(level = "debug", skip_all)]
    pub(crate) async fn new_persistent_stream(
        channel: Arc<GrpcChannelSource>,
        table_properties: TableProperties,
        headers_provider: Arc<dyn HeadersProvider>,
        options: StreamConfigurationOptions,
        resume_stream_id: Option<String>,
        offset_id_seed: Option<OffsetId>,
    ) -> ZerobusResult<Self> {
        Self::new_with_kind(
            channel,
            table_properties,
            headers_provider,
            options,
            StreamType::Persistent,
            GrpcConnectionMode::Persistent {
                resume_stream_id,
                offset_id_seed,
            },
        )
        .await
    }

    /// Shared constructor for both stream kinds. Wires the supervisor + IO
    /// tasks, waits for the first open to complete, and — for a persistent
    /// resume or seeded create — reseeds the logical offset generator so records
    /// ingested next continue past the open's watermark.
    async fn new_with_kind(
        channel: Arc<GrpcChannelSource>,
        table_properties: TableProperties,
        headers_provider: Arc<dyn HeadersProvider>,
        options: StreamConfigurationOptions,
        stream_type: StreamType,
        kind: GrpcConnectionMode,
    ) -> ZerobusResult<Self> {
        // The builders reject these too; recreate reuses the source's options
        // without a builder, so check them on every path here.
        crate::stream_options::check_greater_than_zero(
            "server_lack_of_ack_timeout_ms",
            options.server_lack_of_ack_timeout_ms,
        )?;
        crate::stream_options::check_greater_than_zero(
            "max_ingest_payload_bytes",
            options.max_ingest_payload_bytes as u64,
        )?;
        // The landing zone reserves this many slots (32 bytes each), and a huge
        // value panics `Semaphore::new`. Reject before allocating, on every path
        // that builds a landing zone (builder, multiplexed lanes, persistent
        // streams, recreate).
        crate::stream_options::check_max_inflight_requests(options.max_inflight_requests as u64)?;

        let (stream_init_result_tx, stream_init_result_rx) =
            tokio::sync::oneshot::channel::<ZerobusResult<supervisor::StreamInitInfo>>();

        let (logical_last_received_offset_id_tx, _logical_last_received_offset_id_rx) =
            tokio::sync::watch::channel(None);
        let landing_zone = Arc::new(LandingZone::<Box<IngestRequest>>::try_new(
            options.max_inflight_requests,
        )?);

        let oneshot_map = Arc::new(tokio::sync::Mutex::new(HashMap::new()));
        let is_closed = Arc::new(AtomicBool::new(false));
        let sync_mutex = Arc::new(tokio::sync::Mutex::new(()));
        let failed_records = Arc::new(RwLock::new(Vec::new()));
        let logical_offset_id_generator = OffsetIdGenerator::default();

        let (server_error_tx, server_error_rx) = tokio::sync::watch::channel(None);
        let terminal_error = Arc::new(OnceLock::new());
        let stream_stats = Arc::new(StreamStatsState::default());
        let server_error_tx = ServerErrorSender::new(server_error_tx, Arc::clone(&stream_stats));
        let cancellation_token = CancellationToken::new();
        let terminal_token = CancellationToken::new();
        let callback_cancellation_token = CancellationToken::new();
        // Create callback channel and spawn callback handler task only if callback is defined
        let (callback_tx, callback_handler_task) = if options.ack_callback.is_some() {
            let (tx, rx) = tokio::sync::mpsc::unbounded_channel();
            let task = Self::spawn_callback_handler_task(
                rx,
                options.ack_callback.clone(),
                callback_cancellation_token.clone(),
            );
            (Some(tx), Some(task))
        } else {
            (None, None)
        };

        #[cfg(feature = "test-hooks")]
        let receiver_teardown = Arc::new(tokio::sync::Notify::new());
        let sender_hooks: sender::TeardownHooks = Default::default();
        #[cfg(feature = "test-hooks")]
        let teardown_hooks = Arc::clone(&sender_hooks);
        let supervisor_task = tokio::task::spawn(Self::supervisor_task(
            channel,
            table_properties.clone(),
            Arc::clone(&headers_provider),
            options.clone(),
            kind,
            Arc::clone(&landing_zone),
            Arc::clone(&oneshot_map),
            logical_last_received_offset_id_tx.clone(),
            Arc::clone(&is_closed),
            Arc::clone(&sync_mutex),
            terminal_token.clone(),
            Arc::clone(&terminal_error),
            Arc::clone(&failed_records),
            stream_init_result_tx,
            server_error_tx,
            cancellation_token.clone(),
            callback_tx.clone(),
            Arc::clone(&stream_stats),
            sender_hooks,
            #[cfg(feature = "test-hooks")]
            Arc::clone(&receiver_teardown),
        ));
        let initialization_guard = StreamInitializationGuard::new(
            cancellation_token.clone(),
            supervisor_task,
            callback_handler_task,
        );
        let init_info = stream_init_result_rx.await.map_err(|_| {
            ZerobusError::UnexpectedStreamResponseError(
                "Supervisor task died before stream creation".to_string(),
            )
        })??;
        let (supervisor_task, callback_handler_task) = initialization_guard.disarm();

        // On a persistent resume, continue offset generation past the server's
        // committed offset (for a seeded create, past `seed - 1`) so newly
        // ingested records get the next durable offsets rather than restarting
        // at 0. Also seed the last-received-offset watch to the watermark:
        // everything up to it is already durable, so a
        // `flush()` / `wait_for_offset()` targeting an already-committed offset
        // must resolve immediately. Without this the watch stays `None` and, on a
        // fresh-process resume with no new ingests, `flush()` (and the `close()`
        // that calls it) would block until the flush timeout and then error,
        // since the server never re-acks offsets it committed in a prior session.
        // Safe because the constructor returns before any user ingest, so no real
        // ack can race this initial value.
        // TODO: Validate the resume watermark before spawning tasks, or cancel and abort
        // the spawned tasks on post-initialization errors so their handles are not detached.
        if let Some(watermark) = init_info.last_committed_offset {
            let next_offset = watermark.checked_add(1).ok_or_else(|| {
                ZerobusError::UnexpectedStreamResponseError(
                    "Persistent stream offset space is exhausted".to_string(),
                )
            })?;
            logical_offset_id_generator.set_next(next_offset);
            let _ = logical_last_received_offset_id_tx.send(Some(watermark));
        }

        // Cloned out before `table_properties` is moved into the struct below.
        let dynamic_message_descriptor = table_properties.message_descriptor.clone();
        let stream = Self {
            stream_type,
            headers_provider,
            options: options.clone(),
            table_properties,
            stream_id: Some(init_info.stream_id),
            last_committed_offset: init_info.last_committed_offset,
            landing_zone,
            oneshot_map,
            close_result: OnceLock::new(),
            shutdown: tokio::sync::Mutex::new(Shutdown {
                supervisor_task,
                supervisor_shutdown_result: None,
                flush_result: None,
                callback_handler_task,
            }),
            logical_offset_id_generator,
            logical_last_received_offset_id_tx,
            _logical_last_received_offset_id_rx,
            failed_records,
            is_closed,
            user_closed: AtomicBool::new(false),
            recreate_state: Default::default(),
            user_close_token: CancellationToken::new(),
            sync_mutex,
            terminal_token,
            server_error_rx,
            terminal_error,
            stream_stats,
            #[cfg(feature = "test-hooks")]
            teardown_hooks,
            cancellation_token,
            callback_cancellation_token,
            dynamic_message_descriptor,
            #[cfg(feature = "internal-arrow-c-data")]
            ffi_admission: Arc::default(),
            #[cfg(feature = "test-hooks")]
            receiver_teardown,
            #[cfg(feature = "test-hooks")]
            test_hooks: Arc::new(TestHooks::default()),
        };

        Ok(stream)
    }

    /// Test-only: observes receiver teardown before it drains final acknowledgments.
    #[cfg(feature = "test-hooks")]
    #[doc(hidden)]
    pub fn receiver_teardown_notify(&self) -> Arc<tokio::sync::Notify> {
        Arc::clone(&self.receiver_teardown)
    }

    /// Returns a snapshot of this stream's counters.
    ///
    /// Reads atomics and does not wait on the stream's tasks. Multiplexed streams do not
    /// expose these counters.
    pub fn stats(&self) -> StreamStats {
        self.stream_stats.snapshot()
    }

    /// Test-only: pauses the sender on cancellation before it half-closes the request.
    /// Returns `(reached, proceed)`: the sender notifies `reached`, then waits on `proceed`.
    #[cfg(feature = "test-hooks")]
    #[doc(hidden)]
    pub async fn arm_before_half_close_barrier(
        &self,
    ) -> (Arc<tokio::sync::Notify>, Arc<tokio::sync::Notify>) {
        self.teardown_hooks.arm_before_half_close().await
    }

    /// Test-only: pauses the sender after it half-closes its request on cancellation.
    /// Returns `(reached, proceed)` as `arm_before_half_close_barrier` does.
    #[cfg(feature = "test-hooks")]
    #[doc(hidden)]
    pub async fn arm_after_half_close_barrier(
        &self,
    ) -> (Arc<tokio::sync::Notify>, Arc<tokio::sync::Notify>) {
        self.teardown_hooks.arm_after_half_close().await
    }

    /// Test-only: pauses the receiver after the request is half-closed, before it drains the
    /// final acks. Returns `(reached, proceed)` as the other teardown barriers do.
    #[cfg(feature = "test-hooks")]
    #[doc(hidden)]
    pub async fn arm_before_drain_barrier(
        &self,
    ) -> (Arc<tokio::sync::Notify>, Arc<tokio::sync::Notify>) {
        self.teardown_hooks.arm_before_drain().await
    }

    /// Test-only: pauses the next admitted batch before it is handed to the sender.
    /// Returns `(reached, proceed)`: the hook notifies `reached`, then waits on `proceed`.
    #[cfg(feature = "test-hooks")]
    #[doc(hidden)]
    pub async fn arm_pre_enqueue_barrier(
        &self,
    ) -> (Arc<tokio::sync::Notify>, Arc<tokio::sync::Notify>) {
        self.teardown_hooks.arm_pre_enqueue().await
    }

    /// Returns a handle that reads this stream's counters without borrowing the stream.
    ///
    /// The handle stays valid after the stream is closed or dropped and reports the
    /// last values. Use it to read statistics from a thread that cannot hold the stream.
    pub fn stats_reader(&self) -> StreamStatsReader {
        self.stream_stats.reader()
    }

    /// The [`MessageDescriptor`] for this stream's schema, for building records
    /// with [`crate::DynamicRecord`]. Supplied at build time; the
    /// returned clone is cheap (Arc-backed).
    ///
    /// # Errors
    ///
    /// [`ZerobusError::InvalidArgument`] if this isn't a dynamic-proto stream
    /// (i.e. not built with [`dynamic_proto`](crate::StreamBuilder::dynamic_proto)).
    pub fn message_descriptor(&self) -> ZerobusResult<MessageDescriptor> {
        self.dynamic_message_descriptor.clone().ok_or_else(|| {
            ZerobusError::InvalidArgument(
                "stream was not built with .dynamic_proto(); no message descriptor available"
                    .into(),
            )
        })
    }

    /// Create an empty [`DynamicRecord`] bound to this stream's schema.
    ///
    /// Convenience over [`message_descriptor`](Self::message_descriptor); same errors.
    pub fn new_record(&self) -> ZerobusResult<DynamicRecord> {
        Ok(DynamicRecord::new(self.message_descriptor()?))
    }

    /// Reserves the next FFI admission turn. Called when an async call is made.
    #[cfg(feature = "internal-arrow-c-data")]
    pub(crate) fn ffi_admission_ticket(&self) -> crate::internal::ffi_admission::Ticket {
        crate::internal::ffi_admission::Ticket::issue(&self.ffi_admission)
    }

    /// Reserves a timed FFI admission turn. Its deadline counts from the call.
    #[cfg(feature = "internal-arrow-c-data")]
    pub(crate) fn ffi_admission_ticket_timed(&self) -> crate::internal::ffi_admission::TimedTicket {
        crate::internal::ffi_admission::TimedTicket::issue(&self.ffi_admission)
    }
}

impl Drop for ZerobusStream {
    fn drop(&mut self) {
        self.is_closed.store(true, Ordering::Release);
        self.terminal_token.cancel();
        self.cancellation_token.cancel();
        self.shutdown.get_mut().supervisor_task.abort();
        if let Some(callback_handler_task) = self.shutdown.get_mut().callback_handler_task.take() {
            callback_handler_task.abort();
        }
    }
}
