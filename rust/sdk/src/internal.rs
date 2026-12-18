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

/// Validates and decodes an IPC batch for a native binding.
///
/// The decoded batch owns its buffers; the caller's slice is only read during
/// this call and can be released afterwards.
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

/// Queues a batch the caller already validated against the stream's schema.
/// Still checks admission and reserves capacity before queueing.
#[cfg(feature = "internal-arrow-c-data")]
#[doc(hidden)]
#[allow(clippy::result_large_err)]
pub async fn enqueue_validated_arrow_batch(
    stream: &crate::ZerobusArrowStream,
    batch: crate::RecordBatch,
) -> crate::ZerobusResult<crate::OffsetId> {
    stream.enqueue_validated_batch(batch).await
}
