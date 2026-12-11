use super::*;

#[tokio::test]
async fn dropped_receiver_releases_a_scripted_gate() {
    let server = MockZerobusServer::new();
    server
        .inject_responses(
            "table",
            vec![
                MockResponse::CreateStream {
                    stream_id: "first".into(),
                    delay_ms: 0,
                },
                MockResponse::GatedRecordAck {
                    ack_up_to_offset: 0,
                    gate: Arc::new(MockResponseGate::new()),
                },
            ],
        )
        .await;
    let (tx, mut rx) = mpsc::channel(10);
    let mut policy = ScriptedPolicy::new(server);
    assert!(policy.on_event(create(), &tx).await);
    assert!(rx.try_recv().unwrap().is_ok());
    let task = tokio::spawn(async move { policy.on_event(ingest(0), &tx).await });
    tokio::task::yield_now().await;
    assert!(!task.is_finished());
    drop(rx);
    assert!(!tokio::time::timeout(Duration::from_secs(1), task)
        .await
        .unwrap()
        .unwrap());
}

fn create() -> StreamEvent {
    StreamEvent::Message(EphemeralStreamRequest {
        payload: Some(RequestPayload::CreateStream(CreateIngestStreamRequest {
            table_name: Some("table".into()),
            ..Default::default()
        })),
    })
}

fn ingest(offset: i64) -> StreamEvent {
    StreamEvent::Message(EphemeralStreamRequest {
        payload: Some(RequestPayload::IngestRecord(IngestRecordRequest {
            offset_id: Some(offset),
            ..Default::default()
        })),
    })
}

#[tokio::test]
async fn ack_waits_for_matching_offset_and_script_resumes_after_reconnect() {
    let server = MockZerobusServer::new();
    server
        .inject_responses(
            "table",
            vec![
                MockResponse::CreateStream {
                    stream_id: "first".into(),
                    delay_ms: 0,
                },
                MockResponse::RecordAck {
                    ack_up_to_offset: 1,
                    delay_ms: 0,
                },
                MockResponse::Error {
                    status: Status::unavailable("retry"),
                    delay_ms: 0,
                },
                MockResponse::CreateStream {
                    stream_id: "second".into(),
                    delay_ms: 0,
                },
            ],
        )
        .await;
    let (tx, mut rx) = mpsc::channel(10);
    let mut first = ScriptedPolicy::new(server.clone_handles());
    assert!(first.on_event(create(), &tx).await);
    assert!(rx.try_recv().unwrap().is_ok());
    assert!(first.on_event(ingest(0), &tx).await);
    assert!(rx.try_recv().is_err());
    assert!(first.on_event(ingest(1), &tx).await);
    let ack = rx.try_recv().unwrap().unwrap();
    assert!(matches!(
        ack.payload,
        Some(ResponsePayload::IngestRecordResponse(
            IngestRecordResponse {
                durability_ack_up_to_offset: Some(1)
            }
        ))
    ));
    assert!(!first.on_event(ingest(2), &tx).await);
    assert_eq!(
        rx.try_recv().unwrap().unwrap_err().code(),
        tonic::Code::Unavailable
    );
    let mut second = ScriptedPolicy::new(server);
    assert!(second.on_event(create(), &tx).await);
    let reply = rx.try_recv().unwrap().unwrap();
    assert!(
        matches!(reply.payload, Some(ResponsePayload::CreateStreamResponse(CreateIngestStreamResponse { stream_id: Some(id) })) if id == "second")
    );
}
