//! Shared transport driver for mock bidi streams.

use std::future::pending;
use std::pin::Pin;

use tokio::sync::mpsc;
use tokio_stream::{wrappers::ReceiverStream, Stream, StreamExt};
use tonic::{Response, Status, Streaming};

use crate::databricks::zerobus::{
    EphemeralStreamRequest, EphemeralStreamResponse, PersistentStreamRequest,
    PersistentStreamResponse,
};

pub type ResponseSender<Resp = EphemeralStreamResponse> = mpsc::Sender<Result<Resp, Status>>;
pub type ResponseStream<Resp = EphemeralStreamResponse> =
    Pin<Box<dyn Stream<Item = Result<Resp, Status>> + Send>>;

/// Events delivered in wire order to a per-connection policy.
#[non_exhaustive]
pub enum StreamEvent<Req = EphemeralStreamRequest> {
    Message(Req),
    HalfClose,
    Error(Status),
}

/// A fresh policy owns the response decisions for one connection.
#[tonic::async_trait]
pub trait ResponsePolicy: Send + 'static {
    type Request: Send + 'static;
    type Response: Send + 'static;

    /// Return false to end the response stream.
    async fn on_event(
        &mut self,
        event: StreamEvent<Self::Request>,
        responses: &ResponseSender<Self::Response>,
    ) -> bool;
}

/// Receives transport observations and controls the connection lifetime.
#[tonic::async_trait]
pub trait ObservationSink: Send + Sync + 'static {
    type Request: Send + 'static;

    async fn observe(&mut self, _event: &StreamEvent<Self::Request>) {}
    fn is_active(&self) -> bool {
        true
    }
    /// Must be level-triggered: the driver re-awaits this per select, so it has
    /// to return immediately once shutdown has already been requested.
    async fn shutdown_requested(&self) {
        pending::<()>().await
    }
}

/// Run one ephemeral bidi stream. Shutdown interrupts reads, policy waits, and sends.
pub fn run_ephemeral_stream<P, O>(
    inbound: Streaming<EphemeralStreamRequest>,
    policy: P,
    observations: O,
    capacity: usize,
) -> Response<ResponseStream>
where
    P: ResponsePolicy<Request = EphemeralStreamRequest, Response = EphemeralStreamResponse>,
    O: ObservationSink<Request = EphemeralStreamRequest>,
{
    run_stream(inbound, policy, observations, capacity)
}

/// Run one persistent bidi stream.
pub fn run_persistent_stream<P, O>(
    inbound: Streaming<PersistentStreamRequest>,
    policy: P,
    observations: O,
    capacity: usize,
) -> Response<ResponseStream<PersistentStreamResponse>>
where
    P: ResponsePolicy<Request = PersistentStreamRequest, Response = PersistentStreamResponse>,
    O: ObservationSink<Request = PersistentStreamRequest>,
{
    run_stream(inbound, policy, observations, capacity)
}

pub(crate) fn run_stream<P, O, I>(
    mut inbound: I,
    mut policy: P,
    mut observations: O,
    capacity: usize,
) -> Response<ResponseStream<P::Response>>
where
    P: ResponsePolicy,
    O: ObservationSink<Request = P::Request>,
    I: Stream<Item = Result<P::Request, Status>> + Unpin + Send + 'static,
{
    let (tx, rx) = mpsc::channel(capacity);
    tokio::spawn(async move {
        loop {
            if !observations.is_active() {
                return;
            }
            let message = tokio::select! {
                _ = observations.shutdown_requested() => return,
                result = inbound.next() => result,
            };
            if !observations.is_active() {
                return;
            }
            let (event, terminal) = match message {
                Some(Ok(request)) => (StreamEvent::Message(request), false),
                None => (StreamEvent::HalfClose, true),
                Some(Err(status)) => (StreamEvent::Error(status), true),
            };
            observations.observe(&event).await;
            let keep_going = tokio::select! {
                _ = observations.shutdown_requested() => return,
                result = policy.on_event(event, &tx) => result,
            };
            if terminal || !keep_going {
                return;
            }
        }
    });
    Response::new(Box::pin(ReceiverStream::new(rx)))
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::sync::Arc;
    use std::time::Duration;
    use tokio::sync::{watch, Notify};

    struct GatedPolicy(Arc<Notify>);

    #[tonic::async_trait]
    impl ResponsePolicy for GatedPolicy {
        type Request = EphemeralStreamRequest;
        type Response = EphemeralStreamResponse;

        async fn on_event(&mut self, _: StreamEvent, _: &ResponseSender) -> bool {
            self.0.notify_one();
            pending::<()>().await;
            true
        }
    }

    struct Shutdown(watch::Receiver<bool>);

    #[tonic::async_trait]
    impl ObservationSink for Shutdown {
        type Request = EphemeralStreamRequest;

        async fn shutdown_requested(&self) {
            let mut receiver = self.0.clone();
            while !*receiver.borrow_and_update() {
                if receiver.changed().await.is_err() {
                    return;
                }
            }
        }
    }

    #[tokio::test]
    async fn shutdown_interrupts_a_gated_policy() {
        let (input, inbound) = mpsc::channel(1);
        let (shutdown, receiver) = watch::channel(false);
        let entered = Arc::new(Notify::new());
        let mut output = run_stream(
            ReceiverStream::new(inbound),
            GatedPolicy(Arc::clone(&entered)),
            Shutdown(receiver),
            1,
        )
        .into_inner();
        input
            .send(Ok(EphemeralStreamRequest { payload: None }))
            .await
            .unwrap();
        tokio::time::timeout(Duration::from_secs(1), entered.notified())
            .await
            .unwrap();
        shutdown.send(true).unwrap();
        assert!(tokio::time::timeout(Duration::from_secs(1), output.next())
            .await
            .unwrap()
            .is_none());
    }
}
