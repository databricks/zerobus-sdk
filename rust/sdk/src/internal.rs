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

/// Closes an Arrow stream through a shared reference for native bindings.
#[cfg(feature = "internal-arrow-shared-close")]
#[doc(hidden)]
pub async fn close_arrow_stream_shared(
    stream: &crate::ZerobusArrowStream,
) -> crate::ZerobusResult<()> {
    stream.close_internal().await
}

/// Flushes after notifying a binding when its target snapshot is captured.
#[cfg(feature = "internal-arrow-shared-close")]
#[doc(hidden)]
pub async fn flush_arrow_stream_ordered<F: FnOnce()>(
    stream: &crate::ZerobusArrowStream,
    admitted: F,
) -> crate::ZerobusResult<()> {
    stream.flush_with_admission(admitted).await
}

/// Closes after notifying a binding when close has been requested.
#[cfg(feature = "internal-arrow-shared-close")]
#[doc(hidden)]
pub async fn close_arrow_stream_ordered<F: FnOnce()>(
    stream: &crate::ZerobusArrowStream,
    admitted: F,
) -> crate::ZerobusResult<()> {
    stream.close_with_admission(admitted).await
}

/// Outcome of a wrapper-only cancellable Arrow recreation.
#[cfg(all(
    feature = "internal-arrow-shared-close",
    feature = "internal-arrow-c-data"
))]
#[doc(hidden)]
pub enum ArrowRecreateError {
    Cancelled,
    Failed(crate::ZerobusError),
}

/// Recreates an Arrow stream, abandoning setup and cleaning up replay on cancellation.
#[cfg(all(
    feature = "internal-arrow-shared-close",
    feature = "internal-arrow-c-data"
))]
#[doc(hidden)]
pub async fn recreate_arrow_stream_cancellable(
    sdk: &crate::ZerobusSdk,
    stream: &crate::ZerobusArrowStream,
    cancel: tokio::sync::watch::Receiver<bool>,
) -> Result<crate::ZerobusArrowStream, ArrowRecreateError> {
    sdk.recreate_arrow_stream_cancellable(stream, cancel).await
}

#[cfg(feature = "internal-stream-metrics")]
#[doc(hidden)]
pub use crate::stream_metrics::{enable_stream_metrics, stream_metric};

#[cfg(feature = "internal-multiplexed-flush")]
#[doc(hidden)]
pub use crate::multiplexed_stream::flush_multiplexed_stream_after;
