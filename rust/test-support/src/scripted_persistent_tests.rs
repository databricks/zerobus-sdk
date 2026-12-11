use super::*;
use crate::databricks::zerobus::{
    ingest_record_batch_request::Batch, AvroRecordBatch, CreatePersistentStreamRequest,
    IngestRecordBatchRequest, JsonRecordBatch, ProtoEncodedRecordBatch, ResumeIngestStreamRequest,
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
    message(PersistentRequestPayload::CreateStream(
        CreatePersistentStreamRequest {
            create_stream: Some(config),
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
) -> (
    PersistentScriptedPolicy,
    ResponseSender<PersistentStreamResponse>,
    Receiver,
) {
    let mut policy = PersistentScriptedPolicy::new(server);
    let (tx, mut rx) = mpsc::channel(100);
    assert!(
        policy
            .on_event(create(CreateIngestStreamRequest::default()), &tx)
            .await
    );
    assert!(matches!(
        payload(&mut rx),
        PersistentResponsePayload::CreateStreamResponse(_)
    ));
    (policy, tx, rx)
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
    assert!(first.on_event(create(config.clone()), &tx).await);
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
    let (mut policy, tx, mut rx) = opened(&server).await;
    assert!(policy.on_event(record(None), &tx).await);
    assert!(policy.on_event(batch(None), &tx).await);
    assert!(rx.try_recv().is_err());
    assert_eq!(server.get_write_count().await, 0);
    for (event, offset) in [(record(Some(4)), 4), (batch(Some(6)), 6)] {
        assert!(policy.on_event(event, &tx).await);
        assert!(
            matches!(payload(&mut rx), PersistentResponsePayload::IngestRecordResponse(response) if response.durability_ack_up_to_offset == Some(offset))
        );
    }
    assert_eq!(server.get_write_count().await, 3);
    assert_eq!(
        server
            .persistent_committed_offset("persistent_stream_1")
            .await,
        Some(6)
    );
    assert!(policy.on_event(create(Default::default()), &tx).await);
    assert!(rx.try_recv().is_err());
}

#[tokio::test]
async fn batch_variants_and_empty_batch_advance_offsets() {
    let server = MockZerobusServer::new();
    let (mut policy, tx, mut rx) = opened(&server).await;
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
    assert_eq!(
        server
            .persistent_committed_offset("persistent_stream_1")
            .await,
        Some(2)
    );
}

#[tokio::test]
async fn injected_ack_failure_follows_commit_and_is_one_shot() {
    let server = MockZerobusServer::new();
    let (mut policy, tx, mut rx) = opened(&server).await;
    server.fail_next_persistent_ack_after_commit();
    assert!(policy.on_event(record(None), &tx).await);
    assert!(!policy.on_event(batch(Some(9)), &tx).await);
    let error = rx.try_recv().unwrap().unwrap_err();
    assert_eq!(error.code(), tonic::Code::Unavailable);
    assert_eq!(
        error.message(),
        "injected disconnect after persistent commit"
    );
    assert_eq!(
        server
            .persistent_committed_offset("persistent_stream_1")
            .await,
        Some(9)
    );
    assert_eq!(server.get_write_count().await, 2);
    let mut resume_policy = PersistentScriptedPolicy::new(&server);
    assert!(
        resume_policy
            .on_event(
                resume(Some("persistent_stream_1"), &Default::default()),
                &tx
            )
            .await
    );
    assert!(
        matches!(payload(&mut rx), PersistentResponsePayload::ResumeStreamResponse(response) if response.last_committed_offset == Some(9))
    );
    assert!(resume_policy.on_event(record(Some(10)), &tx).await);
    assert!(
        matches!(payload(&mut rx), PersistentResponsePayload::IngestRecordResponse(response) if response.durability_ack_up_to_offset == Some(10))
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
                        offset_id: Some(1),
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
