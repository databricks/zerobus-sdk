use super::*;
use crate::stream::{ObservationSink, ResponsePolicy, ResponseSender, StreamEvent};
use tracing::{debug, warn};

pub(super) struct ScriptedObservations {
    server: MockZerobusServer,
    first: bool,
    records: StreamRecordRequests,
}

impl ScriptedObservations {
    pub(super) fn new(server: MockZerobusServer) -> Self {
        Self {
            server,
            first: true,
            records: Arc::new(Mutex::new(Vec::new())),
        }
    }
}

#[tonic::async_trait]
impl ObservationSink for ScriptedObservations {
    type Request = EphemeralStreamRequest;

    async fn observe(&mut self, event: &StreamEvent) {
        let StreamEvent::Message(request) = event else {
            return;
        };
        if self.first {
            self.first = false;
            if let Some(RequestPayload::CreateStream(create)) = &request.payload {
                self.server.streams.lock().await.push(CapturedStream {
                    create_request: create.clone(),
                    records: Arc::clone(&self.records),
                });
            }
            return;
        }
        let (offset, count) = match &request.payload {
            Some(RequestPayload::IngestRecord(record)) => {
                self.server
                    .ingest_record_requests
                    .lock()
                    .await
                    .push(record.clone());
                self.records.lock().await.push(record.clone());
                (record.offset_id, 1)
            }
            Some(RequestPayload::IngestRecordBatch(batch)) => {
                use databricks::zerobus::ingest_record_batch_request::Batch;
                let count = match &batch.batch {
                    Some(Batch::ProtoEncodedBatch(batch)) => batch.records.len(),
                    Some(Batch::JsonBatch(batch)) => batch.records.len(),
                    Some(Batch::AvroBatch(batch)) => batch.records.len(),
                    None => 0,
                };
                (batch.offset_id, count as u64)
            }
            _ => return,
        };
        if let Some(offset) = offset {
            let mut max = self.server.max_offset_sent.lock().await;
            *max = (*max).max(offset);
        }
        *self.server.write_count.lock().await += count;
    }
}

pub(super) struct ScriptedPolicy {
    server: MockZerobusServer,
    first: bool,
    table_name: String,
    responses: Vec<MockResponse>,
    index: usize,
    last_offset: Option<i64>,
}

impl ScriptedPolicy {
    pub(super) fn new(server: MockZerobusServer) -> Self {
        Self {
            server,
            first: true,
            table_name: String::new(),
            responses: Vec::new(),
            index: 0,
            last_offset: None,
        }
    }

    async fn create(&mut self, create: CreateIngestStreamRequest, tx: &ResponseSender) -> bool {
        self.table_name = create.table_name.unwrap_or_default();
        info!(
            "Received CreateStream request for table: {}",
            self.table_name
        );
        let stream_id = {
            let mut counter = self.server.stream_counter.lock().await;
            *counter += 1;
            format!("test_stream_{}", *counter)
        };
        debug!("Generated stream ID: {}", stream_id);
        self.responses = match self.server.responses.lock().await.get(&self.table_name) {
            Some(responses) => responses.clone(),
            None => {
                warn!(
                    "No configured responses found for table: {}",
                    self.table_name
                );
                Vec::new()
            }
        };
        self.index = *self
            .server
            .response_indices
            .lock()
            .await
            .get(&self.table_name)
            .unwrap_or(&0);
        for idx in self.index..self.responses.len() {
            match &self.responses[idx] {
                MockResponse::CreateStream {
                    stream_id,
                    delay_ms,
                } => {
                    self.index = idx;
                    if *delay_ms > 0 {
                        sleep(Duration::from_millis(*delay_ms)).await;
                    }
                    info!(
                        "Sending CreateStream response with stream_id: {} at index {}",
                        stream_id, idx
                    );
                    let response = EphemeralStreamResponse {
                        payload: Some(ResponsePayload::CreateStreamResponse(
                            CreateIngestStreamResponse {
                                stream_id: Some(stream_id.clone()),
                            },
                        )),
                    };
                    if tx.send(Ok(response)).await.is_err() {
                        return false;
                    }
                    self.index += 1;
                    self.server
                        .response_indices
                        .lock()
                        .await
                        .insert(self.table_name.clone(), self.index);
                    return true;
                }
                MockResponse::Error { status, delay_ms } => {
                    if *delay_ms > 0 {
                        self.server.delayed_setup_armed.notify_one();
                        sleep(Duration::from_millis(*delay_ms)).await;
                    }
                    info!("Sending error response at index {}: {:?}", idx, status);
                    self.server
                        .response_indices
                        .lock()
                        .await
                        .insert(self.table_name.clone(), idx + 1);
                    let _ = tx.send(Err(status.clone())).await;
                    return false;
                }
                MockResponse::StalledCreateStream => {
                    info!("Stalling the create request at index {}", idx);
                    self.server
                        .response_indices
                        .lock()
                        .await
                        .insert(self.table_name.clone(), idx + 1);
                    self.server.delayed_setup_armed.notify_one();
                    tx.closed().await;
                    return false;
                }
                _ => {}
            }
        }
        let response = EphemeralStreamResponse {
            payload: Some(ResponsePayload::CreateStreamResponse(
                CreateIngestStreamResponse {
                    stream_id: Some(stream_id),
                },
            )),
        };
        tx.send(Ok(response)).await.is_ok()
    }

    async fn ingest(&mut self, offset: Option<i64>, kind: &str, tx: &ResponseSender) -> bool {
        if let Some(offset) = offset {
            self.last_offset = Some(offset);
        }
        if let Some(response) = self.responses.get(self.index) {
            let (keep_going, index) =
                handle_mock_response(response, offset, kind, tx, self.index).await;
            self.index = index;
            self.server
                .response_indices
                .lock()
                .await
                .insert(self.table_name.clone(), index);
            keep_going
        } else {
            true
        }
    }
}

#[tonic::async_trait]
impl ResponsePolicy for ScriptedPolicy {
    type Request = EphemeralStreamRequest;
    type Response = EphemeralStreamResponse;

    async fn on_event(&mut self, event: StreamEvent, tx: &ResponseSender) -> bool {
        match event {
            StreamEvent::Error(status) => {
                let _ = tx.send(Err(status)).await;
                false
            }
            StreamEvent::HalfClose => {
                let hold = self.server.half_close_hold.lock().await.clone();
                if let Some(gate) = hold {
                    tokio::select! {
                        _ = gate.wait() => {}
                        _ = tx.closed() => return false,
                    }
                }
                let close_signal = *self.server.half_close_close_signal.lock().await;
                if let Some(duration_seconds) = close_signal {
                    let response = EphemeralStreamResponse {
                        payload: Some(ResponsePayload::CloseStreamSignal(CloseStreamSignal {
                            duration: Some(ProtobufDuration {
                                seconds: duration_seconds,
                                nanos: 0,
                            }),
                        })),
                    };
                    let _ = tx.send(Ok(response)).await;
                }
                let delay = *self.server.half_close_ack_delay_ms.lock().await;
                if let (Some(delay_ms), Some(offset)) = (delay, self.last_offset) {
                    if delay_ms > 0 {
                        sleep(Duration::from_millis(delay_ms)).await;
                    }
                    info!(
                        "Sending final RecordAck after client half-close with ack_up_to_offset: {}",
                        offset
                    );
                    let response = EphemeralStreamResponse {
                        payload: Some(ResponsePayload::IngestRecordResponse(
                            IngestRecordResponse {
                                durability_ack_up_to_offset: Some(offset),
                            },
                        )),
                    };
                    let _ = tx.send(Ok(response)).await;
                }
                let end_status = self.server.half_close_end_status.lock().await.clone();
                if let Some(status) = end_status {
                    let _ = tx.send(Err(status)).await;
                }
                false
            }
            StreamEvent::Message(request) => {
                if self.first {
                    self.first = false;
                    return match request.payload {
                        Some(RequestPayload::CreateStream(create)) => self.create(create, tx).await,
                        _ => true,
                    };
                }
                match request.payload {
                    Some(RequestPayload::IngestRecord(record)) => {
                        self.ingest(record.offset_id, "single record", tx).await
                    }
                    Some(RequestPayload::IngestRecordBatch(batch)) => {
                        self.ingest(batch.offset_id, "batch", tx).await
                    }
                    _ => true,
                }
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[tokio::test]
    async fn concurrent_record_captures_follow_create_order() {
        use std::future::Future;
        use std::task::Poll;

        let server = MockZerobusServer::new();
        let mut first = ScriptedObservations::new(server.clone_handles());
        let mut second = ScriptedObservations::new(server.clone_handles());
        let first_create = create_for_table("first");
        let second_create = create_for_table("second");
        {
            let opens = server.streams.lock().await;
            let first_open = first.observe(&first_create);
            let second_open = second.observe(&second_create);
            tokio::pin!(first_open, second_open);
            // Queue both opens before releasing the shared observation lock.
            std::future::poll_fn(|cx| {
                assert!(first_open.as_mut().poll(cx).is_pending());
                assert!(second_open.as_mut().poll(cx).is_pending());
                Poll::Ready(())
            })
            .await;
            drop(opens);
            tokio::join!(first_open, second_open);
        }
        second.observe(&ingest(22)).await;
        first.observe(&ingest(11)).await;

        let creates = server.get_create_requests().await;
        assert_eq!(
            creates
                .into_iter()
                .map(|request| request.table_name)
                .collect::<Vec<_>>(),
            vec![Some("first".into()), Some("second".into())]
        );
        let captures = server.get_ingest_record_requests_by_stream().await;
        assert_eq!(
            captures
                .into_iter()
                .map(|records| {
                    records
                        .into_iter()
                        .map(|record| record.offset_id)
                        .collect::<Vec<_>>()
                })
                .collect::<Vec<_>>(),
            vec![vec![Some(11)], vec![Some(22)]]
        );
    }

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

    #[tokio::test]
    async fn dropped_receiver_releases_a_gated_error() {
        let server = MockZerobusServer::new();
        server
            .inject_responses(
                "table",
                vec![
                    MockResponse::CreateStream {
                        stream_id: "first".into(),
                        delay_ms: 0,
                    },
                    MockResponse::GatedError {
                        status: Status::unavailable("gated"),
                        gate: Arc::new(MockResponseGate::new()),
                        sent: Arc::new(tokio::sync::Notify::new()),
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
        create_for_table("table")
    }

    fn create_for_table(table: &str) -> StreamEvent {
        StreamEvent::Message(EphemeralStreamRequest {
            payload: Some(RequestPayload::CreateStream(CreateIngestStreamRequest {
                table_name: Some(table.into()),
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
}
