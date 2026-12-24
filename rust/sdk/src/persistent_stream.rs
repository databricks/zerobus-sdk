//! Persistent (Eos) ingestion stream — the public, durable-stream type.
//!
//! `PersistentStream` is a thin wrapper over the shared gRPC stream engine
//! (`ZerobusStream`). It exists so the persistent contract is visible in the
//! type: the durable [`stream_id`](PersistentStream::stream_id) resume handle
//! and the [`resume_watermark`](PersistentStream::resume_watermark) are
//! surfaced here rather than on the ephemeral stream. All
//! ingestion, flushing, and teardown delegate to the underlying engine, so
//! there is no duplicated stream machinery.
//!
//! Create or resume one via
//! [`ZerobusSdk::persistent_stream_builder`](crate::ZerobusSdk::persistent_stream_builder).

use crate::{EncodedRecord, OffsetId, ZerobusResult, ZerobusStream};

/// A durable, recoverable ingestion stream (Eos).
///
/// In development: this API and its server support can change or be removed. It
/// is available behind the `eos` feature.
///
/// Unlike an ephemeral [`ZerobusStream`], a persistent stream's identity and
/// committed offset are recorded on the server. Save
/// [`stream_id`](Self::stream_id) and reconnect with
/// [`resume`](crate::PersistentStreamBuilder::resume), even from a new process.
/// The resumed stream continues at the committed offset plus one (see
/// [`resume_watermark`](Self::resume_watermark)). Replay only the records above
/// that offset. If you ingest a record that the server already committed, the
/// server writes it again.
///
/// # Examples
///
/// ```no_run
/// # use databricks_zerobus_ingest_sdk::*;
/// # async fn example(stream: PersistentStream, records: Vec<Vec<u8>>) -> Result<(), ZerobusError> {
/// // Idiomatic flow: ingest in a loop, then flush() once to confirm the batch.
/// for record in records {
///     stream.ingest_record_offset(record).await?;
/// }
/// stream.flush().await?;
/// # Ok(())
/// # }
/// ```
#[non_exhaustive]
pub struct PersistentStream {
    inner: ZerobusStream,
}

impl PersistentStream {
    /// Wraps a persistent-mode engine stream. Constructed by the persistent
    /// stream builder.
    pub(crate) fn new(inner: ZerobusStream) -> Self {
        Self { inner }
    }

    /// The durable stream identity — the resume handle.
    ///
    /// Persist this to reconnect to the same stream after a restart via
    /// [`resume`](crate::PersistentStreamBuilder::resume). Present once the
    /// stream has been opened.
    pub fn stream_id(&self) -> Option<&str> {
        self.inner.stream_id.as_deref()
    }

    /// The offset before the first record this stream numbers, captured when it
    /// opened.
    ///
    /// On a resume, the offset the server had committed. On a create with
    /// [`offset_id_seed`](crate::PersistentStreamBuilder::offset_id_seed) above 0,
    /// `seed - 1`, which a resume before the first commit also returns; `None`
    /// otherwise. New records get offsets from `resume_watermark + 1` (0 when
    /// `None`). It does not advance as records are acknowledged.
    pub fn resume_watermark(&self) -> Option<OffsetId> {
        self.inner.last_committed_offset
    }

    /// Snapshot of the stream's counters. See [`ZerobusStream::stats`].
    pub fn stats(&self) -> crate::StreamStats {
        self.inner.stats()
    }

    /// Reader for this stream's counters. See [`ZerobusStream::stats_reader`].
    pub fn stats_reader(&self) -> crate::StreamStatsReader {
        self.inner.stats_reader()
    }

    /// Ingests a single record and returns its logical offset once queued.
    ///
    /// See [`ZerobusStream::ingest_record_offset`].
    pub async fn ingest_record_offset(
        &self,
        payload: impl Into<EncodedRecord>,
    ) -> ZerobusResult<OffsetId> {
        self.inner.ingest_record_offset(payload).await
    }

    /// Ingests a batch of records and returns the logical offset once queued.
    ///
    /// See [`ZerobusStream::ingest_records_offset`].
    pub async fn ingest_records_offset<I, T>(&self, payload: I) -> ZerobusResult<Option<OffsetId>>
    where
        I: IntoIterator<Item = T>,
        T: Into<EncodedRecord>,
    {
        self.inner.ingest_records_offset(payload).await
    }

    /// Flushes all currently pending records and waits for their acknowledgments.
    ///
    /// See [`ZerobusStream::flush`].
    pub async fn flush(&self) -> ZerobusResult<()> {
        self.inner.flush().await
    }

    /// Waits for server acknowledgment of a specific logical offset.
    ///
    /// See [`ZerobusStream::wait_for_offset`].
    pub async fn wait_for_offset(&self, offset: OffsetId) -> ZerobusResult<()> {
        self.inner.wait_for_offset(offset).await
    }

    /// Returns whether the stream has been closed.
    pub fn is_closed(&self) -> bool {
        self.inner.is_closed()
    }

    /// Closes the stream gracefully after flushing all pending records.
    ///
    /// If a stream failure already closed the stream while records were unacknowledged, the
    /// first `close()` returns that failure. Then [`resume`](crate::PersistentStreamBuilder::resume)
    /// the stream and replay your records above its [`resume_watermark`](Self::resume_watermark),
    /// or all of them if it is `None`.
    ///
    /// See [`ZerobusStream::close`].
    pub async fn close(&mut self) -> ZerobusResult<()> {
        self.inner.close().await
    }
}
