use super::*;
use crate::stream::{ObservationSink, ResponsePolicy, ResponseSender, StreamEvent};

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
    write_error: Arc<Mutex<Option<Status>>>,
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
            write_error: Arc::clone(&server.persistent_write_error),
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
                // Like the server, a stream created at seed `s` reads as committed
                // up to `s - 1` until its first record commits.
                let watermark = create
                    .offset_id_seed
                    .filter(|seed| *seed > 0)
                    .map(|seed| seed - 1);
                self.offsets.lock().await.insert(id.clone(), watermark);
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
        let write_error = self.write_error.lock().await.take();
        if let Some(status) = write_error {
            let _ = tx.send(Err(status)).await;
            return false;
        }
        // A resumed connection can share this watermark. Check and advance it
        // under one lock, then release the lock before sending any response.
        let committed = {
            let mut offsets = self.offsets.lock().await;
            offsets.get_mut(stream_id).is_some_and(|watermark| {
                let expected = watermark.map_or(Some(0), |last| last.checked_add(1));
                if expected != Some(offset) {
                    return false;
                }
                *watermark = Some(offset);
                true
            })
        };
        if !committed {
            let _ = tx
                .send(Err(Status::invalid_argument(
                    "unexpected persistent stream offset",
                )))
                .await;
            return false;
        }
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

#[cfg(test)]
mod tests {
    use super::*;
    use crate::databricks::zerobus::{
        ingest_record_batch_request::Batch, AvroRecordBatch, CreatePersistentStreamRequest,
        IngestRecordBatchRequest, JsonRecordBatch, ProtoEncodedRecordBatch,
        ResumeIngestStreamRequest,
    };
    use crate::stream::run_stream;
    use tokio_stream::{wrappers::ReceiverStream, StreamExt};

    type Receiver = mpsc::Receiver<Result<PersistentStreamResponse, Status>>;

    fn message(payload: PersistentRequestPayload) -> StreamEvent<PersistentStreamRequest> {
        StreamEvent::Message(PersistentStreamRequest {
            payload: Some(payload),
        })
    }

    fn create(config: CreateIngestStreamRequest) -> StreamEvent<PersistentStreamRequest> {
        create_with_seed(config, None)
    }

    fn create_with_seed(
        config: CreateIngestStreamRequest,
        offset_id_seed: Option<i64>,
    ) -> StreamEvent<PersistentStreamRequest> {
        message(PersistentRequestPayload::CreateStream(
            CreatePersistentStreamRequest {
                create_stream: Some(config),
                offset_id_seed,
            },
        ))
    }

    fn resume(
        id: Option<&str>,
        config: &CreateIngestStreamRequest,
    ) -> StreamEvent<PersistentStreamRequest> {
        message(PersistentRequestPayload::ResumeStream(
            ResumeIngestStreamRequest {
                identifier: id.map(|id| ResumeIdentifier::StreamId(id.to_owned())),
                record_type: config.record_type,
                descriptor_proto: config.descriptor_proto.clone(),
            },
        ))
    }

    fn record(offset: Option<i64>) -> StreamEvent<PersistentStreamRequest> {
        message(PersistentRequestPayload::IngestRecord(
            IngestRecordRequest {
                offset_id: offset,
                record: None,
            },
        ))
    }

    fn batch(offset: Option<i64>) -> StreamEvent<PersistentStreamRequest> {
        message(PersistentRequestPayload::IngestRecordBatch(
            IngestRecordBatchRequest {
                offset_id: offset,
                batch: Some(Batch::JsonBatch(JsonRecordBatch {
                    records: vec!["one".into(), "two".into()],
                })),
            },
        ))
    }

    fn payload(rx: &mut Receiver) -> PersistentResponsePayload {
        rx.try_recv().unwrap().unwrap().payload.unwrap()
    }

    async fn opened(
        server: &MockZerobusServer,
        seed: Option<i64>,
    ) -> (
        PersistentScriptedPolicy,
        ResponseSender<PersistentStreamResponse>,
        Receiver,
        String,
    ) {
        let mut policy = PersistentScriptedPolicy::new(server);
        let (tx, mut rx) = mpsc::channel(100);
        let request = create_with_seed(Default::default(), seed);
        assert!(policy.on_event(request, &tx).await);
        let PersistentResponsePayload::CreateStreamResponse(open) = payload(&mut rx) else {
            panic!("expected create")
        };
        (policy, tx, rx, open.stream_id.unwrap())
    }

    fn assert_invalid_offset(rx: &mut Receiver) {
        let err = rx.try_recv().unwrap().unwrap_err();
        assert_eq!(err.code(), tonic::Code::InvalidArgument);
        assert_eq!(err.message(), "unexpected persistent stream offset");
        assert!(rx.try_recv().is_err());
    }

    #[tokio::test]
    async fn create_commit_resume_and_validate_config() {
        let server = MockZerobusServer::new();
        let config = CreateIngestStreamRequest {
            record_type: Some(2),
            descriptor_proto: Some(vec![1, 2]),
            ..Default::default()
        };
        let (tx, mut rx) = mpsc::channel(100);
        let mut first = PersistentScriptedPolicy::new(&server);
        assert!(
            first
                .on_event(create_with_seed(config.clone(), Some(7)), &tx)
                .await
        );
        let PersistentResponsePayload::CreateStreamResponse(open) = payload(&mut rx) else {
            panic!("expected create")
        };
        let id = open.stream_id.unwrap();
        assert_eq!(id, "persistent_stream_1");
        assert!(first.on_event(record(Some(7)), &tx).await);
        assert!(matches!(
            payload(&mut rx),
            PersistentResponsePayload::IngestRecordResponse(_)
        ));
        let mut second = PersistentScriptedPolicy::new(&server);
        assert!(second.on_event(resume(Some(&id), &config), &tx).await);
        let PersistentResponsePayload::ResumeStreamResponse(response) = payload(&mut rx) else {
            panic!("expected resume")
        };
        assert_eq!(response.last_committed_offset, Some(7));
        let mut mismatch = PersistentScriptedPolicy::new(&server);
        assert!(
            !mismatch
                .on_event(
                    resume(Some(&id), &CreateIngestStreamRequest::default()),
                    &tx
                )
                .await
        );
        let error = rx.try_recv().unwrap().unwrap_err();
        assert_eq!(error.code(), tonic::Code::InvalidArgument);
        assert_eq!(
            error.message(),
            "record configuration does not match persistent stream"
        );
    }

    #[tokio::test]
    async fn invalid_first_and_unknown_resume() {
        let server = MockZerobusServer::new();
        let (tx, mut rx) = mpsc::channel(100);
        let mut policy = PersistentScriptedPolicy::new(&server);
        assert!(!policy.on_event(record(Some(1)), &tx).await);
        assert_eq!(
            rx.try_recv().unwrap().unwrap_err().message(),
            "first persistent message must create or resume"
        );
        let mut policy = PersistentScriptedPolicy::new(&server);
        assert!(
            !policy
                .on_event(resume(None, &Default::default()), &tx)
                .await
        );
        assert_eq!(
            rx.try_recv().unwrap().unwrap_err().message(),
            "missing stream_id"
        );
        let mut policy = PersistentScriptedPolicy::new(&server);
        assert!(
            !policy
                .on_event(resume(Some("missing"), &Default::default()), &tx)
                .await
        );
        let error = rx.try_recv().unwrap().unwrap_err();
        assert_eq!(error.code(), tonic::Code::NotFound);
        assert_eq!(error.message(), "unknown stream_id");
        let mut policy = PersistentScriptedPolicy::new(&server);
        assert!(
            !policy
                .on_event(
                    StreamEvent::Message(PersistentStreamRequest { payload: None }),
                    &tx
                )
                .await
        );
        assert_eq!(
            rx.try_recv().unwrap().unwrap_err().message(),
            "first persistent message must create or resume"
        );
    }

    #[tokio::test]
    async fn open_faults_are_one_shot_and_still_create_streams() {
        let server = MockZerobusServer::new();
        let (tx, mut rx) = mpsc::channel(100);
        server.omit_next_persistent_stream_id().await;
        let mut policy = PersistentScriptedPolicy::new(&server);
        assert!(policy.on_event(create(Default::default()), &tx).await);
        assert!(
            matches!(payload(&mut rx), PersistentResponsePayload::CreateStreamResponse(response) if response.stream_id.is_none())
        );
        server.send_unexpected_next_persistent_open_response().await;
        let mut policy = PersistentScriptedPolicy::new(&server);
        assert!(policy.on_event(create(Default::default()), &tx).await);
        assert!(
            matches!(payload(&mut rx), PersistentResponsePayload::IngestRecordResponse(response) if response.durability_ack_up_to_offset == Some(0))
        );
        let mut policy = PersistentScriptedPolicy::new(&server);
        assert!(policy.on_event(create(Default::default()), &tx).await);
        assert!(
            matches!(payload(&mut rx), PersistentResponsePayload::CreateStreamResponse(response) if response.stream_id.as_deref() == Some("persistent_stream_3"))
        );
        assert_eq!(server.persistent_offsets.lock().await.len(), 3);
        assert_eq!(server.persistent_configs.lock().await.len(), 3);
    }

    #[tokio::test]
    async fn ack_each_offset_and_ignore_offsetless_writes() {
        let server = MockZerobusServer::new();
        let (mut policy, tx, mut rx, id) = opened(&server, None).await;
        assert!(policy.on_event(record(None), &tx).await);
        assert!(policy.on_event(batch(None), &tx).await);
        assert!(rx.try_recv().is_err());
        assert_eq!(server.get_write_count().await, 0);
        for (event, offset) in [(record(Some(0)), 0), (batch(Some(1)), 1)] {
            assert!(policy.on_event(event, &tx).await);
            assert!(
                matches!(payload(&mut rx), PersistentResponsePayload::IngestRecordResponse(response) if response.durability_ack_up_to_offset == Some(offset))
            );
        }
        assert_eq!(server.get_write_count().await, 3);
        assert_eq!(server.persistent_committed_offset(&id).await, Some(1));
        assert!(policy.on_event(create(Default::default()), &tx).await);
        assert!(rx.try_recv().is_err());
    }

    #[tokio::test]
    async fn rejects_an_invalid_first_offset_without_committing() {
        for (seed, offset, watermark) in
            [(None, -1, None), (Some(0), 1, None), (Some(7), 8, Some(6))]
        {
            let server = MockZerobusServer::new();
            let (mut policy, tx, mut rx, id) = opened(&server, seed).await;
            assert!(!policy.on_event(record(Some(offset)), &tx).await);
            assert_invalid_offset(&mut rx);
            assert_eq!(server.persistent_committed_offset(&id).await, watermark);
            assert_eq!(server.get_write_count().await, 0);
        }
    }

    #[tokio::test]
    async fn rejects_replays_and_gaps_then_resumes_at_the_next_offset() {
        let server = MockZerobusServer::new();
        let (mut policy, tx, mut rx, id) = opened(&server, Some(7)).await;
        assert!(policy.on_event(record(Some(7)), &tx).await);
        assert!(
            matches!(payload(&mut rx), PersistentResponsePayload::IngestRecordResponse(r)
            if r.durability_ack_up_to_offset == Some(7))
        );

        for event in [
            record(Some(7)),
            batch(Some(9)),
            batch(Some(7)),
            record(Some(9)),
        ] {
            assert!(!policy.on_event(event, &tx).await);
            assert_invalid_offset(&mut rx);
            assert_eq!(server.get_write_count().await, 1);
            assert_eq!(server.persistent_committed_offset(&id).await, Some(7));

            policy = PersistentScriptedPolicy::new(&server);
            let request = resume(Some(&id), &Default::default());
            assert!(policy.on_event(request, &tx).await);
            assert!(
                matches!(payload(&mut rx), PersistentResponsePayload::ResumeStreamResponse(r)
                if r.last_committed_offset == Some(7))
            );
        }
        assert!(policy.on_event(batch(Some(8)), &tx).await);
        assert!(
            matches!(payload(&mut rx), PersistentResponsePayload::IngestRecordResponse(r)
            if r.durability_ack_up_to_offset == Some(8))
        );
        assert_eq!(server.get_write_count().await, 3);
        assert_eq!(server.persistent_committed_offset(&id).await, Some(8));
    }

    #[tokio::test]
    async fn resumed_writer_checks_the_live_watermark() {
        let server = MockZerobusServer::new();
        let (mut first, tx, mut rx, id) = opened(&server, Some(0)).await;
        let mut second = PersistentScriptedPolicy::new(&server);
        let request = resume(Some(&id), &Default::default());
        assert!(second.on_event(request, &tx).await);
        assert!(
            matches!(payload(&mut rx), PersistentResponsePayload::ResumeStreamResponse(r)
            if r.last_committed_offset.is_none())
        );
        assert!(first.on_event(record(Some(0)), &tx).await);
        assert!(
            matches!(payload(&mut rx), PersistentResponsePayload::IngestRecordResponse(r)
            if r.durability_ack_up_to_offset == Some(0))
        );
        assert!(!second.on_event(batch(Some(0)), &tx).await);
        assert_invalid_offset(&mut rx);
        assert_eq!(server.get_write_count().await, 1);
    }

    #[tokio::test]
    async fn rejects_offset_after_maximum_without_wrapping() {
        let server = MockZerobusServer::new();
        let (mut policy, tx, mut rx, id) = opened(&server, Some(i64::MAX)).await;
        assert!(policy.on_event(record(Some(i64::MAX)), &tx).await);
        assert!(
            matches!(payload(&mut rx), PersistentResponsePayload::IngestRecordResponse(r)
            if r.durability_ack_up_to_offset == Some(i64::MAX))
        );
        assert!(!policy.on_event(record(Some(i64::MIN)), &tx).await);
        assert_invalid_offset(&mut rx);
        assert_eq!(
            server.persistent_committed_offset(&id).await,
            Some(i64::MAX)
        );
        assert_eq!(server.get_write_count().await, 1);
    }

    #[tokio::test]
    async fn injected_write_error_precedes_commit() {
        let server = MockZerobusServer::new();
        let (mut policy, tx, mut rx, id) = opened(&server, None).await;
        server
            .reject_next_persistent_write(Status::unavailable("injected"))
            .await;
        assert!(!policy.on_event(batch(Some(0)), &tx).await);
        assert_eq!(
            rx.try_recv().unwrap().unwrap_err().code(),
            tonic::Code::Unavailable
        );
        assert_eq!(server.persistent_committed_offset(&id).await, None);
        assert_eq!(server.get_write_count().await, 0);
    }

    #[tokio::test]
    async fn batch_variants_and_empty_batch_advance_offsets() {
        let server = MockZerobusServer::new();
        let (mut policy, tx, mut rx, id) = opened(&server, None).await;
        let batches = [
            Some(Batch::ProtoEncodedBatch(ProtoEncodedRecordBatch {
                records: vec![vec![1], vec![2]],
            })),
            Some(Batch::AvroBatch(AvroRecordBatch {
                records: vec![vec![3]],
            })),
            None,
        ];
        for (index, batch) in batches.into_iter().enumerate() {
            let offset = index as i64;
            assert!(
                policy
                    .on_event(
                        message(PersistentRequestPayload::IngestRecordBatch(
                            IngestRecordBatchRequest {
                                offset_id: Some(offset),
                                batch
                            },
                        )),
                        &tx,
                    )
                    .await
            );
            assert!(
                matches!(payload(&mut rx), PersistentResponsePayload::IngestRecordResponse(response) if response.durability_ack_up_to_offset == Some(offset))
            );
        }
        assert_eq!(server.get_write_count().await, 3);
        assert_eq!(server.persistent_committed_offset(&id).await, Some(2));
    }

    #[tokio::test]
    async fn injected_ack_failure_follows_commit_and_is_one_shot() {
        let server = MockZerobusServer::new();
        let (mut policy, tx, mut rx, id) = opened(&server, None).await;
        server.fail_next_persistent_ack_after_commit();
        assert!(policy.on_event(record(None), &tx).await);
        assert!(!policy.on_event(batch(Some(0)), &tx).await);
        let error = rx.try_recv().unwrap().unwrap_err();
        assert_eq!(error.code(), tonic::Code::Unavailable);
        assert_eq!(
            error.message(),
            "injected disconnect after persistent commit"
        );
        assert_eq!(server.persistent_committed_offset(&id).await, Some(0));
        assert_eq!(server.get_write_count().await, 2);
        let mut resume_policy = PersistentScriptedPolicy::new(&server);
        assert!(
            resume_policy
                .on_event(resume(Some(&id), &Default::default()), &tx)
                .await
        );
        assert!(
            matches!(payload(&mut rx), PersistentResponsePayload::ResumeStreamResponse(response) if response.last_committed_offset == Some(0))
        );
        assert!(resume_policy.on_event(record(Some(1)), &tx).await);
        assert!(
            matches!(payload(&mut rx), PersistentResponsePayload::IngestRecordResponse(response) if response.durability_ack_up_to_offset == Some(1))
        );
    }

    #[tokio::test]
    async fn half_close_and_inbound_error_end_silently() {
        for terminal in [None, Some(Status::unavailable("inbound"))] {
            let server = MockZerobusServer::new();
            server.ack_on_half_close(0).await;
            let (input, inbound) = mpsc::channel(2);
            let mut output = run_stream(
                ReceiverStream::new(inbound),
                PersistentScriptedPolicy::new(&server),
                PersistentObservations,
                100,
            )
            .into_inner();
            input
                .send(Ok(PersistentStreamRequest {
                    payload: Some(PersistentRequestPayload::CreateStream(
                        CreatePersistentStreamRequest::default(),
                    )),
                }))
                .await
                .unwrap();
            assert!(output.next().await.unwrap().is_ok());
            input
                .send(Ok(PersistentStreamRequest {
                    payload: Some(PersistentRequestPayload::IngestRecord(
                        IngestRecordRequest {
                            offset_id: Some(0),
                            record: None,
                        },
                    )),
                }))
                .await
                .unwrap();
            assert!(output.next().await.unwrap().is_ok());
            if let Some(error) = terminal {
                input.send(Err(error)).await.unwrap();
            }
            drop(input);
            assert!(output.next().await.is_none());
        }
    }

    #[tokio::test]
    async fn half_close_before_open_ends_silently() {
        let server = MockZerobusServer::new();
        let (tx, mut rx) = mpsc::channel(1);
        let mut policy = PersistentScriptedPolicy::new(&server);
        assert!(!policy.on_event(StreamEvent::HalfClose, &tx).await);
        assert!(rx.try_recv().is_err());
    }

    #[tokio::test]
    async fn inbound_error_before_open_is_forwarded() {
        let server = MockZerobusServer::new();
        let (input, inbound) = mpsc::channel(1);
        let mut output = run_stream(
            ReceiverStream::new(inbound),
            PersistentScriptedPolicy::new(&server),
            PersistentObservations,
            100,
        )
        .into_inner();
        input
            .send(Err(Status::unavailable("inbound")))
            .await
            .unwrap();
        let forwarded = output.next().await.unwrap().unwrap_err();
        assert_eq!(forwarded.code(), tonic::Code::Unavailable);
        assert_eq!(forwarded.message(), "inbound");
        assert!(output.next().await.is_none());
    }
}
