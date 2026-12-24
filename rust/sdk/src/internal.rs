//! Unsupported implementation details shared by Zerobus-maintained bindings.
//!
//! Items in this module are not covered by the public Rust SDK stability
//! contract and may change without deprecation.

/// Arrow C Data conversion used by Zerobus native bindings.
#[doc(hidden)]
pub mod arrow_c_data {
    pub use crate::stream::arrow_c_data::{
        import_c_data_record_batch, FFI_ArrowArray, FFI_ArrowSchema,
    };
}

/// Stops Arrow stream background work without flushing and waits for shutdown to complete.
#[cfg(feature = "internal-arrow-c-data")]
#[doc(hidden)]
pub async fn abort_arrow_stream_and_wait(stream: &crate::ZerobusArrowStream) {
    stream.abort_and_wait().await;
}

/// Closes an Arrow stream through a shared reference, flushing pending batches first.
#[cfg(feature = "internal-arrow-c-data")]
#[doc(hidden)]
pub async fn close_arrow_stream(stream: &crate::ZerobusArrowStream) -> crate::ZerobusResult<()> {
    stream.close_for_ffi().await
}

/// Marks that an Arrow stream may retain foreign Arrow C Data owners.
#[cfg(feature = "internal-arrow-c-data")]
#[doc(hidden)]
pub fn mark_arrow_stream_c_data_ingested(stream: &crate::ZerobusArrowStream) {
    stream.mark_c_data_ingested();
}

/// Returns whether Arrow stream destruction must wait for foreign C Data owners.
#[cfg(feature = "internal-arrow-c-data")]
#[doc(hidden)]
pub fn arrow_stream_has_ingested_c_data(stream: &crate::ZerobusArrowStream) -> bool {
    stream.has_ingested_c_data()
}

/// Recreates an Arrow stream from a snapshot already checked by a binding.
#[cfg(feature = "internal-arrow-c-data")]
#[doc(hidden)]
pub async fn recreate_arrow_stream_from_batches(
    sdk: &crate::ZerobusSdk,
    stream: &crate::ZerobusArrowStream,
    batches: Vec<crate::RecordBatch>,
) -> crate::ZerobusResult<crate::ZerobusArrowStream> {
    sdk.recreate_arrow_stream_from_batches(stream, batches)
        .await
}

/// Configuration captured from an Arrow stream for a binding's recreate operation.
#[cfg(feature = "internal-arrow-c-data")]
#[doc(hidden)]
pub struct ArrowRecreateSource(crate::sdk::ArrowRecreateSource);

/// Captures the source configuration without retaining the stream.
#[cfg(feature = "internal-arrow-c-data")]
#[doc(hidden)]
pub fn capture_arrow_recreate_source(stream: &crate::ZerobusArrowStream) -> ArrowRecreateSource {
    ArrowRecreateSource(crate::sdk::ArrowRecreateSource::capture(stream))
}

/// Recreates an Arrow stream from captured configuration and checked batches.
#[cfg(feature = "internal-arrow-c-data")]
#[doc(hidden)]
pub async fn recreate_arrow_stream_from_source(
    sdk: &crate::ZerobusSdk,
    source: ArrowRecreateSource,
    batches: Vec<crate::RecordBatch>,
) -> crate::ZerobusResult<crate::ZerobusArrowStream> {
    sdk.recreate_arrow_stream_from_source(source.0, batches)
        .await
}

/// Validates and decodes an IPC batch; the decoded batch owns its buffers.
#[cfg(feature = "internal-arrow-c-data")]
#[doc(hidden)]
#[allow(clippy::result_large_err)]
pub fn prepare_arrow_ipc_batch(
    stream: &crate::ZerobusArrowStream,
    bytes: &[u8],
) -> crate::ZerobusResult<crate::RecordBatch> {
    stream.prepare_ipc_batch(bytes)
}

/// Ingests Arrow IPC stream bytes, decoding and validating them once before queueing.
#[cfg(feature = "internal-arrow-c-data")]
#[doc(hidden)]
#[allow(clippy::result_large_err)]
pub async fn ingest_arrow_ipc_batch_slice(
    stream: &crate::ZerobusArrowStream,
    bytes: &[u8],
) -> crate::ZerobusResult<crate::OffsetId> {
    stream.ingest_ipc_batch_slice(bytes).await
}

/// Queues a schema-validated batch; still checks admission and reserves capacity.
#[cfg(feature = "internal-arrow-c-data")]
#[doc(hidden)]
#[allow(clippy::result_large_err)]
pub async fn enqueue_validated_arrow_batch(
    stream: &crate::ZerobusArrowStream,
    batch: crate::RecordBatch,
) -> crate::ZerobusResult<crate::OffsetId> {
    stream.enqueue_validated_batch(batch).await
}

/// The core's crash bound for `max_inflight_requests`: `isize::MAX` divided
/// by the landing zone's largest per-slot element size, bounded by the
/// semaphore permit limit. A value above the bound fails with a
/// non-retryable `ZerobusError::InvalidArgument`.
#[doc(hidden)]
pub const MAX_INFLIGHT_REQUESTS_LIMIT: usize =
    crate::stream_options::defaults::MAX_INFLIGHT_REQUESTS_LIMIT;

/// The core's crash bound for `max_inflight_batches` (the semaphore permit
/// limit). A value above the bound fails with a non-retryable
/// `ZerobusError::InvalidArgument`.
#[cfg(feature = "arrow-flight")]
#[doc(hidden)]
pub const MAX_INFLIGHT_BATCHES_LIMIT: usize = crate::stream_options::MAX_INFLIGHT_BATCHES_LIMIT;

/// Checks `max_inflight_requests` against the core maximum, for native
/// bindings' options readers. A value above the maximum fails with a
/// non-retryable `ZerobusError::InvalidArgument`.
#[doc(hidden)]
pub fn check_max_inflight_requests(value: u64) -> Result<(), crate::ZerobusError> {
    crate::stream_options::check_max_inflight_requests(value)
}

/// Checks `max_inflight_batches` against the core maximum, for native
/// bindings' options readers. A value above the maximum fails with a
/// non-retryable `ZerobusError::InvalidArgument`.
#[doc(hidden)]
pub fn check_max_inflight_batches(value: u64) -> Result<(), crate::ZerobusError> {
    crate::stream_options::check_max_inflight_batches(value)
}
