//! `databricks.zerobus.Zerobus` data plane.
//!
//! `EphemeralStream` is implemented: create-stream handshake, per-record cumulative
//! acks, raw-byte capture, and graceful-vs-cancel accounting. PersistentStream,
//! RetireStream and InsertRecords return `Unimplemented`.

use std::pin::Pin;
use std::sync::Arc;

use tokio_stream::Stream;
use tonic::{Request, Response, Status, Streaming};
use tracing::warn;
use zerobus_test_support::stream::{
    self, ObservationSink, ResponsePolicy, ResponseSender, StreamEvent,
};

use crate::proto::zerobus::{
    ephemeral_stream_request::Payload, ephemeral_stream_response::Payload as ResponsePayload,
    ingest_record_batch_request::Batch, ingest_record_request::Record, zerobus_server::Zerobus,
    CreateIngestStreamResponse, EphemeralStreamRequest, EphemeralStreamResponse,
    IngestRecordResponse, InsertRecordsRequest, InsertRecordsResponse, PersistentStreamRequest,
    PersistentStreamResponse, RecordType, RetireStreamRequest, RetireStreamResponse,
};
use crate::MockState;

#[path = "reactive_grpc.rs"]
mod reactive;
use reactive::{ReactiveObservations, ReactivePolicy};

type BoxStream<T> = Pin<Box<dyn Stream<Item = Result<T, Status>> + Send>>;

/// Zerobus gRPC service backed by shared [`MockState`].
pub struct MockGrpc {
    state: Arc<MockState>,
}

impl MockGrpc {
    pub fn new(state: Arc<MockState>) -> Self {
        Self { state }
    }
}

#[tonic::async_trait]
impl Zerobus for MockGrpc {
    type EphemeralStreamStream = BoxStream<EphemeralStreamResponse>;

    async fn ephemeral_stream(
        &self,
        request: Request<Streaming<EphemeralStreamRequest>>,
    ) -> Result<Response<Self::EphemeralStreamStream>, Status> {
        let state = Arc::clone(&self.state);
        Ok(stream::run_ephemeral_stream(
            request.into_inner(),
            ReactivePolicy {
                state: Arc::clone(&state),
                stream_open: false,
                next_expected: 0,
                record_type: None,
            },
            ReactiveObservations {
                generation: state.generation(),
                state,
            },
            128,
        ))
    }

    type PersistentStreamStream = BoxStream<PersistentStreamResponse>;

    // TODO: PersistentStream (IN DEVELOPMENT in the proto). Implement with the
    // resume/commit semantics in rust/test-support/src/grpc/scripted_persistent.rs when needed.
    async fn persistent_stream(
        &self,
        _request: Request<Streaming<PersistentStreamRequest>>,
    ) -> Result<Response<Self::PersistentStreamStream>, Status> {
        Err(Status::unimplemented(
            "PersistentStream is not implemented in the conformance mock",
        ))
    }

    // TODO: RetireStream (IN DEVELOPMENT in the proto).
    async fn retire_stream(
        &self,
        _request: Request<RetireStreamRequest>,
    ) -> Result<Response<RetireStreamResponse>, Status> {
        Err(Status::unimplemented(
            "RetireStream is not implemented in the conformance mock",
        ))
    }

    async fn insert_records(
        &self,
        _request: Request<InsertRecordsRequest>,
    ) -> Result<Response<InsertRecordsResponse>, Status> {
        Err(Status::unimplemented(
            "InsertRecords is not implemented in the conformance mock",
        ))
    }
}
