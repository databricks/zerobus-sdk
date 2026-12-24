//! Public ingestion methods and their shared internals.
//!
//! Transport-agnostic: these methods write into the landing zone and
//! oneshot/ack plumbing. Record format dependencies (`EncodedBatch`,
//! `EncodedRecord`) flow through, but no gRPC types appear here — the
//! sender task is what eventually moves bytes onto the wire.

use std::future::Future;
use std::sync::atomic::Ordering;
use tracing::{debug, error, warn};

use super::types::IngestRequest;
use super::ZerobusStream;
use crate::grpc_status::GrpcStatus;
use crate::{EncodedBatch, EncodedRecord, OffsetId, PreparedInput, ZerobusError, ZerobusResult};

impl ZerobusStream {
    /// Ingests a single record and returns its logical offset directly.
    ///
    /// Returns the logical offset after the record is queued. Use `wait_for_offset()`
    /// or `flush()` to wait for server acknowledgment.
    ///
    /// # Arguments
    ///
    /// * `payload` - The record to ingest, as a record wrapper or raw payload matching the stream's format
    ///
    /// # Returns
    ///
    /// The logical offset ID assigned to this record.
    ///
    /// # Errors
    ///
    /// * `InvalidArgument` - If the record type doesn't match stream configuration
    /// * `InvalidStateError` - If the caller started closing the stream
    /// * The terminal error - If the stream failed independently of user close
    ///
    /// A recorded terminal error (such as `InvalidArgument`) describes the failed stream,
    /// not this input. Don't discard the input on that basis; address the cause and
    /// recreate the stream as appropriate.
    ///
    /// # Examples
    ///
    /// ```no_run
    /// # use databricks_zerobus_ingest_sdk::*;
    /// # use prost::Message;
    /// # async fn example(stream: ZerobusStream) -> Result<(), ZerobusError> {
    /// # let records = vec![vec![1, 2, 3], vec![4, 5, 6]];
    /// for record in records {
    ///     stream.ingest_record_offset(record).await?;
    /// }
    /// stream.flush().await?;
    /// # Ok(())
    /// # }
    /// ```
    pub async fn ingest_record_offset(
        &self,
        payload: impl Into<PreparedInput>,
    ) -> ZerobusResult<OffsetId> {
        self.check_open()?;
        let encoded_batch = self.prepare_record(payload)?;
        self.enqueue_prepared_batch(encoded_batch).await
    }

    /// Ingests a batch of records and returns the logical offset directly.
    ///
    /// Returns the logical offset after the batch is queued. Use `wait_for_offset()`
    /// or `flush()` to wait for server acknowledgment.
    ///
    /// # Arguments
    ///
    /// * `payload` - An iterator of records to ingest, each a record wrapper or raw payload matching the stream's format
    ///
    /// # Returns
    ///
    /// `Some(offset_id)` for non-empty batches, or `None` if the batch is empty —
    /// but only while the stream is open. On a closed or failed stream the
    /// closed-stream error takes precedence, so an empty batch returns an error.
    ///
    /// # Errors
    ///
    /// * `InvalidArgument` - If record types don't match stream configuration, or if
    ///   the batch exceeds `max_ingest_payload_bytes`. The call then fails as a
    ///   whole and queues no records. The message names the 0-based index of the
    ///   first record over the limit and the total size up to it; don't resend
    ///   only the records from that index on.
    /// * `InvalidStateError` - If the caller started closing the stream
    /// * The terminal error - If the stream failed independently of user close
    ///
    /// A recorded terminal error (such as `InvalidArgument`) describes the failed stream,
    /// not this input. Don't discard the input on that basis; address the cause and
    /// recreate the stream as appropriate.
    ///
    /// # Examples
    ///
    /// ```no_run
    /// # use databricks_zerobus_ingest_sdk::*;
    /// # use prost::Message;
    /// # async fn example(stream: ZerobusStream) -> Result<(), ZerobusError> {
    /// # let batches = vec![vec![vec![1, 2, 3], vec![4, 5, 6]]];
    /// for records in batches {
    ///     stream.ingest_records_offset(records).await?;
    /// }
    /// stream.flush().await?;
    /// # Ok(())
    /// # }
    /// ```
    pub async fn ingest_records_offset<I, T>(&self, payload: I) -> ZerobusResult<Option<OffsetId>>
    where
        I: IntoIterator<Item = T>,
        T: Into<PreparedInput>,
    {
        self.check_open()?;
        let encoded_batch = self.prepare_records(payload)?;

        if encoded_batch.is_empty() {
            Ok(None)
        } else {
            self.enqueue_prepared_batch(encoded_batch)
                .await
                .map(Option::Some)
        }
    }

    #[allow(clippy::result_large_err)]
    pub(crate) fn prepare_record(
        &self,
        payload: impl Into<PreparedInput>,
    ) -> ZerobusResult<EncodedBatch> {
        let encoded_record = self.encode_prepared(payload.into())?;
        let encoded_batch = EncodedBatch::try_from_record(encoded_record, self.options.record_type)
            .ok_or_else(|| {
                ZerobusError::InvalidArgument(
                    "Record type does not match stream configuration".to_string(),
                )
            })?;
        self.validate_ingest_payload(&encoded_batch)?;
        Ok(encoded_batch)
    }

    #[allow(clippy::result_large_err)]
    pub(crate) fn prepare_records<I, T>(&self, payload: I) -> ZerobusResult<EncodedBatch>
    where
        I: IntoIterator<Item = T>,
        T: Into<PreparedInput>,
    {
        EncodedBatch::try_from_encoded_iter(
            payload
                .into_iter()
                .map(|rec| self.encode_prepared(rec.into())),
            self.options.record_type,
            self.options.max_ingest_payload_bytes,
        )
    }

    /// Turns a [`PreparedInput`] into an [`EncodedRecord`]. Only the deferred Avro-object
    /// path needs the stream's writer schema; every other payload is already encoded.
    #[allow(clippy::result_large_err)]
    fn encode_prepared(&self, prepared: PreparedInput) -> ZerobusResult<EncodedRecord> {
        match prepared {
            PreparedInput::Ready(record) => Ok(record),
            // For a multi-branch union, the branch for an untagged scalar is
            // implementation-defined and may differ from other Zerobus SDKs. `resolve` picks it
            // from the inner value's variant, so select it with that variant (`AvroValue::Int(5)`
            // vs `AvroValue::Long(5)`); the index in `AvroValue::Union(idx, ..)` does not force it.
            #[cfg(feature = "avro")]
            PreparedInput::AvroObject(value) => {
                if self.options.record_type != crate::RecordType::Avro {
                    return Err(ZerobusError::InvalidArgument(
                        "AvroRecord requires stream record type to be Avro".to_string(),
                    ));
                }
                let schema = self.table_properties.avro_schema.as_ref().ok_or_else(|| {
                    ZerobusError::InvalidArgument(
                        "Avro schema required but not provided in stream configuration".to_string(),
                    )
                })?;
                let datum = value
                    .resolve(&schema.parsed)
                    .and_then(|resolved| {
                        apache_avro::writer::datum::GenericDatumWriter::builder(&schema.parsed)
                            .build()?
                            .write_value_to_vec(resolved)
                    })
                    .map_err(|e| ZerobusError::AvroEncodingError(e.to_string()))?;
                Ok(EncodedRecord::Avro(datum))
            }
        }
    }

    #[allow(clippy::result_large_err)]
    fn validate_ingest_payload(&self, encoded_batch: &EncodedBatch) -> ZerobusResult<()> {
        let byte_size = encoded_batch.total_byte_size();
        let max_payload_bytes = self.options.max_ingest_payload_bytes;
        if byte_size > max_payload_bytes {
            return Err(ZerobusError::InvalidArgument(format!(
                "Ingest payload too large: {byte_size} bytes exceeds the configured limit of {max_payload_bytes} bytes"
            )));
        }
        Ok(())
    }

    #[allow(clippy::result_large_err)]
    fn check_open(&self) -> ZerobusResult<()> {
        if self.user_closed.load(Ordering::Acquire) {
            return Err(ZerobusError::InvalidStateError("Stream is closed".into()));
        }
        if self.is_closed.load(Ordering::Acquire) {
            error!(table_name = %self.table_properties.table_name, "Stream closed");
            return Err(self
                .terminal_error
                .get()
                .cloned()
                .map(Self::normalize_wait_error)
                .unwrap_or_else(|| {
                    ZerobusError::StreamClosedError(GrpcStatus::internal("Stream closed"))
                }));
        }
        Ok(())
    }

    /// Internal unified method for ingesting records and batches.
    ///
    /// Returns a future that resolves once the server has acknowledged the batch.
    /// Used by `ZerobusSdk::recreate_stream` to replay unacknowledged batches.
    pub(crate) async fn ingest_internal(
        &self,
        encoded_batch: EncodedBatch,
    ) -> ZerobusResult<impl Future<Output = ZerobusResult<OffsetId>>> {
        let reservation = self.reserve_capacity().await?;
        let (tx, rx) = tokio::sync::oneshot::channel();
        let (_, stream_id) = self
            .enqueue_reserved_with(
                encoded_batch,
                reservation,
                || Ok(()),
                |offset_id| async move {
                    let Some(stream_id) = self.stream_id.as_ref() else {
                        error!("Stream ID is None");
                        return Err(ZerobusError::StreamClosedError(GrpcStatus::internal(
                            "Stream ID is None",
                        )));
                    };
                    self.oneshot_map.lock().await.insert(offset_id, tx);
                    Ok(stream_id.clone())
                },
            )
            .await?;
        Ok(async move {
            rx.await.map_err(|err| {
                error!(stream_id = %stream_id, "Failed to receive ack: {}", err);
                ZerobusError::StreamClosedError(GrpcStatus::internal("Failed to receive ack"))
            })?
        })
    }

    /// Internal unified method for ingesting records and batches.
    ///
    /// Returns the logical offset directly without waiting for acknowledgment.
    /// Used by the public `ingest_*_offset` methods.
    async fn enqueue_prepared_batch(&self, encoded_batch: EncodedBatch) -> ZerobusResult<OffsetId> {
        let reservation = self.reserve_capacity().await?;
        self.enqueue_reserved_admitted(encoded_batch, reservation, || Ok(()))
            .await
    }

    /// Assign and enqueue under the lifecycle lock after checking mux admission.
    pub(crate) async fn enqueue_reserved_admitted<F>(
        &self,
        encoded_batch: EncodedBatch,
        reservation: crate::landing_zone::CapacityReservation,
        admit: F,
    ) -> ZerobusResult<OffsetId>
    where
        F: FnOnce() -> ZerobusResult<()>,
    {
        let (offset_id, ()) = self
            .enqueue_reserved_with(encoded_batch, reservation, admit, |_| async { Ok(()) })
            .await?;
        Ok(offset_id)
    }

    /// The offset hook runs before enqueue while the lifecycle lock is held.
    /// `ingest_internal` uses it to register its acknowledgment waiter.
    async fn enqueue_reserved_with<F, H, Fut, R>(
        &self,
        encoded_batch: EncodedBatch,
        reservation: crate::landing_zone::CapacityReservation,
        admit: F,
        on_offset: H,
    ) -> ZerobusResult<(OffsetId, R)>
    where
        F: FnOnce() -> ZerobusResult<()>,
        H: FnOnce(OffsetId) -> Fut,
        Fut: Future<Output = ZerobusResult<R>>,
    {
        let _guard = self.sync_mutex.lock().await;
        admit()?;
        self.check_open()?;

        let offset_id = self.logical_offset_id_generator.next();
        debug!(
            offset_id = offset_id,
            record_count = encoded_batch.get_record_count(),
            "Ingesting record(s)"
        );
        let hook_result = on_offset(offset_id).await?;
        let record_count = encoded_batch.get_record_count() as u64;
        // Count before the sender can see the batch: the receiver may apply its ack before
        // this thread resumes, and the in-flight count must never go below zero.
        self.stream_stats.record_admitted(record_count);
        #[cfg(feature = "test-hooks")]
        super::sender::TeardownPauses::park(&self.teardown_hooks.pre_enqueue).await;
        #[cfg(feature = "internal-stream-metrics")]
        if let Some(metrics) = self.stream_stats.metrics {
            metrics.sent(record_count, encoded_batch.total_byte_size() as u64);
        }
        self.landing_zone.enqueue_reserved(
            Box::new(IngestRequest {
                payload: encoded_batch,
                offset_id,
            }),
            reservation,
        );
        Ok((offset_id, hook_result))
    }

    pub(crate) async fn reserve_capacity(
        &self,
    ) -> ZerobusResult<crate::landing_zone::CapacityReservation> {
        self.check_open()?;
        let started_at = tokio::time::Instant::now();
        let table_name = self.table_properties.table_name.as_str();
        let max_inflight_requests = self.options.max_inflight_requests;
        tokio::select! {
            biased;
            reservation = self.landing_zone.reserve_capacity() => Ok(reservation),
            _ = self.user_close_token.cancelled() => {
                Err(ZerobusError::InvalidStateError("Stream is closed".into()))
            }
            _ = self.terminal_token.cancelled() => {
                let waited_ms = started_at.elapsed().as_millis();
                let cause = self
                    .terminal_error
                    .get()
                    .map(ToString::to_string)
                    .unwrap_or_else(|| "stream closed without a recorded terminal error".to_string());
                warn!(
                    table_name,
                    waited_ms,
                    max_inflight_requests,
                    cause,
                    "Stream capacity wait cancelled by terminal shutdown"
                );
                // A broken invariant must not panic inside an FFI/PyO3 ingest call;
                // report closure instead.
                Err(self.check_open().err().unwrap_or_else(|| {
                    ZerobusError::StreamClosedError(GrpcStatus::internal("Stream closed"))
                }))
            }
        }
    }
}
