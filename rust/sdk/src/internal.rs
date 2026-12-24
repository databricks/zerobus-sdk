//! Unsupported implementation details shared by Zerobus-maintained bindings.
//!
//! Items in this module are not covered by the public Rust SDK stability
//! contract and may change without deprecation.

/// Arrow C Data conversion used by Zerobus native bindings.
#[cfg(feature = "internal-arrow-c-data")]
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

/// Flushes after notifying a binding when its target snapshot is captured.
#[cfg(feature = "internal-arrow-c-data")]
#[doc(hidden)]
pub async fn flush_arrow_stream_ordered<F: FnOnce()>(
    stream: &crate::ZerobusArrowStream,
    admitted: F,
) -> crate::ZerobusResult<()> {
    stream.flush_with_admission(admitted).await
}

/// Closes after notifying a binding when close has been requested.
#[cfg(feature = "internal-arrow-c-data")]
#[doc(hidden)]
pub async fn close_arrow_stream_ordered<F: FnOnce()>(
    stream: &crate::ZerobusArrowStream,
    admitted: F,
) -> crate::ZerobusResult<()> {
    stream.close_with_admission(admitted).await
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

/// Whether synchronous IPC ingest should report the stream error before decoding.
#[cfg(feature = "internal-arrow-c-data")]
#[doc(hidden)]
pub fn arrow_stream_ingest_admission_closed(stream: &crate::ZerobusArrowStream) -> bool {
    stream.is_ingest_admission_closed()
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

/// Retains the stream across a blocking or asynchronous close in native bindings.
#[doc(hidden)]
pub fn close_stream(
    stream: std::sync::Arc<crate::ZerobusStream>,
) -> impl std::future::Future<Output = crate::ZerobusResult<()>> {
    crate::ZerobusStream::close_shared(stream)
}

#[cfg(feature = "internal-stream-metrics")]
#[doc(hidden)]
pub use crate::stream_metrics::{enable_stream_metrics, stream_metric};

#[cfg(feature = "internal-multiplexed-flush")]
#[doc(hidden)]
pub use crate::multiplexed_stream::flush_multiplexed_stream_after;
