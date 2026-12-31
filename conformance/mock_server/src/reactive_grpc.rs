use super::*;
use tracing::{debug, info};

#[cfg(test)]
#[path = "reactive_grpc_tests.rs"]
mod tests;

pub(super) struct ReactiveObservations {
    pub(super) generation: u64,
    pub(super) state: Arc<MockState>,
}

#[tonic::async_trait]
impl ObservationSink for ReactiveObservations {
    type Request = EphemeralStreamRequest;

    fn is_active(&self) -> bool {
        self.state.generation() == self.generation
    }
    async fn shutdown_requested(&self) {
        self.state.shutdown_requested().await;
    }
    async fn observe(&mut self, event: &StreamEvent) {
        match event {
            StreamEvent::Message(_) => self.state.inc_message(),
            StreamEvent::HalfClose => {
                self.state.inc_on_completed();
                debug!("EphemeralStream half-closed by client");
            }
            StreamEvent::Error(status) if status.code() == tonic::Code::Cancelled => {
                self.state.inc_cancel();
                debug!("EphemeralStream cancelled by client");
            }
            StreamEvent::Error(status) => {
                self.state.inc_abort();
                warn!("EphemeralStream inbound error: {status}");
            }
            _ => {}
        }
    }
}

pub(super) struct ReactivePolicy {
    pub(super) state: Arc<MockState>,
    pub(super) stream_open: bool,
    pub(super) next_expected: i64,
    /// The stream's record_type from CreateStream (a RecordType i32), or None when unset. An
    /// IngestRecord whose payload field does not match it is rejected (the proto says record_type
    /// decides which records the stream accepts).
    pub(super) record_type: Option<i32>,
}

#[tonic::async_trait]
impl ResponsePolicy for ReactivePolicy {
    type Request = EphemeralStreamRequest;
    type Response = EphemeralStreamResponse;

    async fn on_event(&mut self, event: StreamEvent, tx: &ResponseSender) -> bool {
        let StreamEvent::Message(request) = event else {
            return false;
        };
        let response = match request.payload {
            Some(Payload::CreateStream(create)) => {
                if self.stream_open {
                    let _ = tx
                        .send(Err(Status::invalid_argument("create_stream already sent")))
                        .await;
                    return false;
                }
                self.state.inc_call();
                // A create-targeted inject aborts the open before the stream id is issued.
                if let Some(retryable) = self.state.take_inject_create() {
                    let status = if retryable {
                        Status::unavailable("injected transient create error")
                    } else {
                        Status::invalid_argument("injected non-retryable create error")
                    };
                    warn!("injecting create abort (retryable={retryable})");
                    let _ = tx.send(Err(status)).await;
                    return false;
                }
                let id = self.state.next_stream_id();
                info!("EphemeralStream created stream {id}");
                self.stream_open = true;
                self.record_type = create.record_type;
                EphemeralStreamResponse {
                    payload: Some(ResponsePayload::CreateStreamResponse(
                        CreateIngestStreamResponse {
                            stream_id: Some(id),
                        },
                    )),
                }
            }
            Some(Payload::IngestRecord(record)) => {
                if !self.stream_open {
                    let _ = tx
                        .send(Err(Status::invalid_argument(
                            "ingest_record before create_stream",
                        )))
                        .await;
                    return false;
                }
                let Some(offset) = record.offset_id else {
                    let _ = tx
                        .send(Err(Status::invalid_argument(
                            "ingest_record missing offset_id",
                        )))
                        .await;
                    return false;
                };
                if offset != self.next_expected {
                    let _ = tx
                        .send(Err(Status::invalid_argument(format!(
                            "expected offset_id {}, got {offset}",
                            self.next_expected
                        ))))
                        .await;
                    return false;
                }
                self.next_expected += 1;
                let Some(record_payload) = record.record else {
                    let _ = tx
                        .send(Err(Status::invalid_argument(
                            "ingest_record has no record payload",
                        )))
                        .await;
                    return false;
                };
                // The payload field must match the stream's record_type. A stream created without
                // a record_type (unspecified) is not enforced.
                let field_type = match &record_payload {
                    Record::ProtoEncodedRecord(_) => RecordType::Proto,
                    Record::JsonRecord(_) => RecordType::Json,
                    Record::AvroEncodedRecord(_) => RecordType::Avro,
                };
                if let Some(expected) = self.record_type {
                    if expected != RecordType::Unspecified as i32 && expected != field_type as i32 {
                        let _ = tx
                            .send(Err(Status::invalid_argument(format!(
                                "ingest_record carries {field_type:?}, but the stream's record_type is {expected}",
                            ))))
                            .await;
                        return false;
                    }
                }
                let bytes = match record_payload {
                    Record::ProtoEncodedRecord(bytes) | Record::AvroEncodedRecord(bytes) => bytes,
                    Record::JsonRecord(json) => json.into_bytes(),
                };
                self.state.capture_record(offset, bytes);
                if let Some(retryable) = self.state.take_inject(offset) {
                    let status = if retryable {
                        Status::unavailable("injected transient stream error")
                    } else {
                        Status::invalid_argument("injected non-retryable stream error")
                    };
                    warn!("injecting stream abort at offset {offset} (retryable={retryable})");
                    let _ = tx.send(Err(status)).await;
                    return false;
                }
                self.state.note_ack(offset);
                EphemeralStreamResponse {
                    payload: Some(ResponsePayload::IngestRecordResponse(
                        IngestRecordResponse {
                            durability_ack_up_to_offset: Some(offset),
                        },
                    )),
                }
            }
            Some(Payload::IngestRecordBatch(batch)) => {
                if !self.stream_open {
                    let _ = tx
                        .send(Err(Status::invalid_argument(
                            "ingest_record_batch before create_stream",
                        )))
                        .await;
                    return false;
                }
                let Some(offset) = batch.offset_id else {
                    let _ = tx
                        .send(Err(Status::invalid_argument(
                            "ingest_record_batch missing offset_id",
                        )))
                        .await;
                    return false;
                };
                if offset != self.next_expected {
                    let _ = tx
                        .send(Err(Status::invalid_argument(format!(
                            "expected offset_id {}, got {offset}",
                            self.next_expected
                        ))))
                        .await;
                    return false;
                }
                self.next_expected += 1;
                let Some(batch_payload) = batch.batch else {
                    let _ = tx
                        .send(Err(Status::invalid_argument(
                            "ingest_record_batch has no batch payload",
                        )))
                        .await;
                    return false;
                };
                // A batch commits at one offset_id, so its records are counted but not keyed by
                // offset (like an Arrow batch). The batch field must match the stream's record_type.
                let (field_type, count) = match &batch_payload {
                    Batch::ProtoEncodedBatch(b) => (RecordType::Proto, b.records.len()),
                    Batch::JsonBatch(b) => (RecordType::Json, b.records.len()),
                    Batch::AvroBatch(b) => (RecordType::Avro, b.records.len()),
                };
                if count == 0 {
                    let _ = tx
                        .send(Err(Status::invalid_argument(
                            "ingest_record_batch has an empty batch",
                        )))
                        .await;
                    return false;
                }
                if let Some(expected) = self.record_type {
                    if expected != RecordType::Unspecified as i32 && expected != field_type as i32 {
                        let _ = tx
                            .send(Err(Status::invalid_argument(format!(
                                "ingest_record_batch carries {field_type:?}, but the stream's record_type is {expected}",
                            ))))
                            .await;
                        return false;
                    }
                }
                self.state.add_captured_records(count as i64);
                if let Some(retryable) = self.state.take_inject(offset) {
                    let status = if retryable {
                        Status::unavailable("injected transient stream error")
                    } else {
                        Status::invalid_argument("injected non-retryable stream error")
                    };
                    warn!(
                        "injecting stream abort at batch offset {offset} (retryable={retryable})"
                    );
                    let _ = tx.send(Err(status)).await;
                    return false;
                }
                self.state.note_ack(offset);
                EphemeralStreamResponse {
                    payload: Some(ResponsePayload::IngestRecordResponse(
                        IngestRecordResponse {
                            durability_ack_up_to_offset: Some(offset),
                        },
                    )),
                }
            }
            None => {
                let _ = tx
                    .send(Err(Status::invalid_argument("request has no payload")))
                    .await;
                return false;
            }
        };
        if tx.send(Ok(response)).await.is_err() {
            self.state.inc_cancel();
            return false;
        }
        true
    }
}
