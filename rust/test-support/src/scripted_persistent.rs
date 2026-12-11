use super::*;
use crate::stream::{ObservationSink, ResponsePolicy, ResponseSender, StreamEvent};

#[cfg(test)]
#[path = "scripted_persistent_tests.rs"]
mod tests;

pub(super) struct PersistentObservations;

#[tonic::async_trait]
impl ObservationSink for PersistentObservations {
    type Request = PersistentStreamRequest;
}

pub(super) struct PersistentScriptedPolicy {
    stream_id: Option<String>,
    counter: Arc<Mutex<u32>>,
    offsets: Arc<Mutex<HashMap<String, Option<i64>>>>,
    configs: Arc<Mutex<HashMap<String, PersistentStreamConfig>>>,
    open_fault: Arc<Mutex<Option<PersistentOpenFault>>>,
    fail_ack_once: Arc<AtomicBool>,
    write_count: Arc<Mutex<u64>>,
}

impl PersistentScriptedPolicy {
    pub(super) fn new(server: &MockZerobusServer) -> Self {
        Self {
            stream_id: None,
            counter: Arc::clone(&server.stream_counter),
            offsets: Arc::clone(&server.persistent_offsets),
            configs: Arc::clone(&server.persistent_configs),
            open_fault: Arc::clone(&server.persistent_open_fault),
            fail_ack_once: Arc::clone(&server.fail_persistent_ack_once),
            write_count: Arc::clone(&server.write_count),
        }
    }

    async fn open(
        &mut self,
        payload: Option<PersistentRequestPayload>,
        tx: &ResponseSender<PersistentStreamResponse>,
    ) -> bool {
        let (id, payload) = match payload {
            Some(PersistentRequestPayload::CreateStream(create)) => {
                let id = {
                    let mut counter = self.counter.lock().await;
                    *counter += 1;
                    format!("persistent_stream_{}", *counter)
                };
                self.offsets.lock().await.insert(id.clone(), None);
                let create = create.create_stream.unwrap_or_default();
                self.configs.lock().await.insert(
                    id.clone(),
                    PersistentStreamConfig {
                        record_type: create.record_type,
                        descriptor_proto: create.descriptor_proto,
                    },
                );
                let payload = match self.open_fault.lock().await.take() {
                    Some(PersistentOpenFault::MissingStreamId) => {
                        PersistentResponsePayload::CreateStreamResponse(
                            CreateIngestStreamResponse { stream_id: None },
                        )
                    }
                    Some(PersistentOpenFault::UnexpectedResponse) => {
                        PersistentResponsePayload::IngestRecordResponse(IngestRecordResponse {
                            durability_ack_up_to_offset: Some(0),
                        })
                    }
                    None => PersistentResponsePayload::CreateStreamResponse(
                        CreateIngestStreamResponse {
                            stream_id: Some(id.clone()),
                        },
                    ),
                };
                (id, payload)
            }
            Some(PersistentRequestPayload::ResumeStream(resume)) => {
                let Some(ResumeIdentifier::StreamId(id)) = resume.identifier else {
                    let _ = tx
                        .send(Err(Status::invalid_argument("missing stream_id")))
                        .await;
                    return false;
                };
                let committed = match self.offsets.lock().await.get(&id).copied() {
                    Some(offset) => offset,
                    None => {
                        let _ = tx.send(Err(Status::not_found("unknown stream_id"))).await;
                        return false;
                    }
                };
                let resume_config = PersistentStreamConfig {
                    record_type: resume.record_type,
                    descriptor_proto: resume.descriptor_proto,
                };
                if self.configs.lock().await.get(&id) != Some(&resume_config) {
                    let _ = tx
                        .send(Err(Status::invalid_argument(
                            "record configuration does not match persistent stream",
                        )))
                        .await;
                    return false;
                }
                (
                    id,
                    PersistentResponsePayload::ResumeStreamResponse(ResumeIngestStreamResponse {
                        last_committed_offset: committed,
                    }),
                )
            }
            _ => {
                let _ = tx
                    .send(Err(Status::invalid_argument(
                        "first persistent message must create or resume",
                    )))
                    .await;
                return false;
            }
        };
        if tx
            .send(Ok(PersistentStreamResponse {
                payload: Some(payload),
            }))
            .await
            .is_err()
        {
            return false;
        }
        self.stream_id = Some(id);
        true
    }
}

#[tonic::async_trait]
impl ResponsePolicy for PersistentScriptedPolicy {
    type Request = PersistentStreamRequest;
    type Response = PersistentStreamResponse;

    async fn on_event(
        &mut self,
        event: StreamEvent<PersistentStreamRequest>,
        tx: &ResponseSender<PersistentStreamResponse>,
    ) -> bool {
        let message = match event {
            StreamEvent::Message(message) => message,
            // Pre-open transport error: forward it, as the original handler did.
            StreamEvent::Error(status) if self.stream_id.is_none() => {
                let _ = tx.send(Err(status)).await;
                return false;
            }
            // Half-close, or a post-open error: end the stream silently.
            _ => return false,
        };
        let Some(stream_id) = &self.stream_id else {
            return self.open(message.payload, tx).await;
        };
        let (offset, records) = match message.payload {
            Some(PersistentRequestPayload::IngestRecord(record)) => (record.offset_id, 1),
            Some(PersistentRequestPayload::IngestRecordBatch(batch)) => {
                use databricks::zerobus::ingest_record_batch_request::Batch;
                let records = batch.batch.as_ref().map_or(0, |batch| match batch {
                    Batch::ProtoEncodedBatch(batch) => batch.records.len(),
                    Batch::JsonBatch(batch) => batch.records.len(),
                    Batch::AvroBatch(batch) => batch.records.len(),
                });
                (batch.offset_id, records)
            }
            _ => return true,
        };
        let Some(offset) = offset else {
            return true;
        };
        self.offsets
            .lock()
            .await
            .insert(stream_id.clone(), Some(offset));
        *self.write_count.lock().await += records as u64;
        if self.fail_ack_once.swap(false, Ordering::SeqCst) {
            let _ = tx
                .send(Err(Status::unavailable(
                    "injected disconnect after persistent commit",
                )))
                .await;
            return false;
        }
        tx.send(Ok(PersistentStreamResponse {
            payload: Some(PersistentResponsePayload::IngestRecordResponse(
                IngestRecordResponse {
                    durability_ack_up_to_offset: Some(offset),
                },
            )),
        }))
        .await
        .is_ok()
    }
}
