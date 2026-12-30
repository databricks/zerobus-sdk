//! Reactive Arrow Flight data plane (`arrow.flight.protocol.FlightService`, `DoPut`).
//!
//! The Flight analog of [`MockGrpc`](crate::MockGrpc): no script. On a `DoPut` it accepts
//! the schema message, replies with the ready signal, then acks every batch cumulatively,
//! updating the shared [`MockState`] so `MockAdmin` reports Arrow traffic (records, ack
//! offset, completion/cancel) the same way it reports gRPC.

#[cfg(test)]
#[path = "reactive_flight_tests.rs"]
mod tests;

use std::sync::Arc;

use arrow_flight::{FlightData, PutResult};
use tonic::{Request, Response, Status, Streaming};
use tracing::warn;

use crate::MockState;
use zerobus_test_support::flight::metadata::{
    FlightAckMetadata, FlightBatchMetadata, STREAM_READY_OFFSET,
};
use zerobus_test_support::flight::{run_flight_stream, FlightHandler};
use zerobus_test_support::stream::{
    ObservationSink, ResponsePolicy, ResponseSender, ResponseStream, StreamEvent,
};

/// Reactive Flight service backed by shared [`MockState`].
pub struct MockFlight {
    state: Arc<MockState>,
}

impl MockFlight {
    pub fn new(state: Arc<MockState>) -> Self {
        Self { state }
    }
}

zerobus_test_support::impl_flight_service!(MockFlight);

#[tonic::async_trait]
impl FlightHandler for MockFlight {
    async fn handle_do_put(
        &self,
        request: Request<Streaming<FlightData>>,
    ) -> Result<Response<ResponseStream<PutResult>>, Status> {
        let inbound = request.into_inner();
        let state = Arc::clone(&self.state);
        state.inc_call();
        let observations = FlightObservations {
            generation: 0,
            state: Arc::clone(&state),
        };
        let policy = ReactiveFlightPolicy {
            state,
            is_first: true,
            expected_offset: 0,
            connection_records: 0,
        };
        Ok(run_flight_stream(inbound, policy, observations, 128))
    }
}

struct FlightObservations {
    generation: u64,
    state: Arc<MockState>,
}

#[tonic::async_trait]
impl ObservationSink for FlightObservations {
    type Request = FlightData;

    fn on_start(&mut self) {
        self.generation = self.state.generation();
    }

    fn is_active(&self) -> bool {
        self.state.generation() == self.generation
    }

    async fn shutdown_requested(&self) {
        self.state.shutdown_requested().await;
    }

    async fn observe(&mut self, event: &StreamEvent<FlightData>) {
        match event {
            StreamEvent::Message(_) => self.state.inc_message(),
            StreamEvent::HalfClose => self.state.inc_on_completed(),
            StreamEvent::Error(status) if status.code() == tonic::Code::Cancelled => {
                self.state.inc_cancel()
            }
            StreamEvent::Error(status) => {
                self.state.inc_abort();
                warn!("DoPut inbound error: {status}");
            }
            _ => {}
        }
    }
}

struct ReactiveFlightPolicy {
    state: Arc<MockState>,
    is_first: bool,
    expected_offset: i64,
    connection_records: u64,
}

#[tonic::async_trait]
impl ResponsePolicy for ReactiveFlightPolicy {
    type Request = FlightData;
    type Response = PutResult;

    async fn on_event(
        &mut self,
        event: StreamEvent<FlightData>,
        tx: &ResponseSender<PutResult>,
    ) -> bool {
        let StreamEvent::Message(flight_data) = event else {
            return false;
        };
        let state = &self.state;
        let mut is_first = self.is_first;
        let mut expected_offset = self.expected_offset;
        let mut connection_records = self.connection_records;
        let result = async {
            // First message must be the Arrow IPC schema; reply with the ready signal.
            if is_first {
                is_first = false;
                let is_schema = arrow_ipc::root_as_message(&flight_data.data_header)
                    .ok()
                    .and_then(|m| m.header_as_schema())
                    .is_some();
                if !is_schema {
                    let _ = tx
                        .send(Err(Status::invalid_argument(
                            "first DoPut frame is not an Arrow IPC schema",
                        )))
                        .await;
                    return false;
                }
                let ready = FlightAckMetadata {
                    ack_up_to_offset: STREAM_READY_OFFSET,
                    ack_up_to_records: 0,
                };
                let msg = PutResult {
                    app_metadata: serde_json::to_vec(&ready).unwrap().into(),
                };
                match tx.send(Ok(msg)).await {
                    Ok(()) => {}
                    Err(_) => {
                        state.inc_cancel();
                        return false;
                    }
                }
                return true;
            }

            // Post-schema frames always carry batch metadata (Hydrate, no dictionary side
            // messages). A frame without it is a client bug; reject rather than hang flush().
            let Some(metadata) =
                serde_json::from_slice::<FlightBatchMetadata>(&flight_data.app_metadata).ok()
            else {
                let _ = tx
                    .send(Err(Status::invalid_argument(
                        "DoPut batch frame missing FlightBatchMetadata",
                    )))
                    .await;
                return false;
            };
            if metadata.offset_id != expected_offset {
                let _ = tx
                    .send(Err(Status::invalid_argument(format!(
                        "Non-incremental offset: expected {expected_offset}, actual {}",
                        metadata.offset_id
                    ))))
                    .await;
                return false;
            }
            expected_offset = metadata.offset_id + 1;

            // A batch frame must be a non-empty record batch whose body covers the header's
            // bodyLength. Count rows from the header; never decode (SDK sends zstd IPC).
            let Ok(ipc_msg) = arrow_ipc::root_as_message(&flight_data.data_header) else {
                let _ = tx
                    .send(Err(Status::invalid_argument(
                        "DoPut batch frame has an unparseable IPC header",
                    )))
                    .await;
                return false;
            };
            let Some(record_batch) = ipc_msg.header_as_record_batch() else {
                let _ = tx
                    .send(Err(Status::invalid_argument(
                        "DoPut batch frame is not an Arrow record batch",
                    )))
                    .await;
                return false;
            };
            let rows = record_batch.length();
            if rows <= 0 || (flight_data.data_body.len() as i64) < ipc_msg.bodyLength() {
                let _ = tx
                    .send(Err(Status::invalid_argument(
                        "DoPut batch frame is empty or its body is truncated",
                    )))
                    .await;
                return false;
            }
            state.add_captured_records(rows);
            connection_records += rows as u64;

            // Injected ingest abort (fault-injection parity with the gRPC plane): fire before the
            // ack so the batch stays unacked for a recovering SDK to resend. Fires once, or on every
            // attempt when persistent. The Flight plane has no create arm (on_create is gRPC only).
            if let Some(retryable) = state.take_inject(metadata.offset_id) {
                let status = if retryable {
                    Status::unavailable("injected transient stream error")
                } else {
                    Status::invalid_argument("injected non-retryable stream error")
                };
                let _ = tx.send(Err(status)).await;
                return false;
            }
            state.note_ack(metadata.offset_id);

            let ack = FlightAckMetadata {
                ack_up_to_offset: metadata.offset_id,
                ack_up_to_records: connection_records,
            };
            let msg = PutResult {
                app_metadata: serde_json::to_vec(&ack).unwrap().into(),
            };
            match tx.send(Ok(msg)).await {
                Ok(()) => {}
                Err(_) => {
                    state.inc_cancel();
                    return false;
                }
            }
            true
        }
        .await;
        self.is_first = is_first;
        self.expected_offset = expected_offset;
        self.connection_records = connection_records;
        result
    }
}
