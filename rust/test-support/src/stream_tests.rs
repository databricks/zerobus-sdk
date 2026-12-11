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
