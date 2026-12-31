use super::*;
use arrow_array::{Int64Array, RecordBatch};
use arrow_schema::{DataType, Field, Schema};
use tokio::sync::mpsc;

fn frames() -> (FlightData, FlightData) {
    let schema = Arc::new(Schema::new(vec![Field::new(
        "value",
        DataType::Int64,
        false,
    )]));
    let batch = RecordBatch::try_new(
        Arc::clone(&schema),
        vec![Arc::new(Int64Array::from(vec![1, 2]))],
    )
    .unwrap();
    let mut frames = arrow_flight::utils::batches_to_flight_data(&schema, [&batch])
        .unwrap()
        .into_iter();
    let schema_frame = frames.next().unwrap();
    let mut batch_frame = frames.next().unwrap();
    batch_frame.app_metadata = br#"{"offset_id":0}"#.to_vec().into();
    (schema_frame, batch_frame)
}

#[tokio::test]
async fn adapter_retains_unimplemented_methods() {
    use arrow_flight::flight_service_server::FlightService;
    let service = MockFlight::new(Arc::new(MockState::new()));
    let status = service
        .get_schema(Request::new(arrow_flight::FlightDescriptor::default()))
        .await
        .unwrap_err();
    assert_eq!(status.code(), tonic::Code::Unimplemented);
    assert_eq!(status.message(), "GetSchema not implemented");
}

fn policy(state: Arc<MockState>) -> ReactiveFlightPolicy {
    ReactiveFlightPolicy {
        state,
        is_first: true,
        expected_offset: 0,
        connection_records: 0,
    }
}

#[tokio::test]
async fn rejects_non_schema_first_frame_and_bad_batch_frames() {
    let state = Arc::new(MockState::new());
    let (tx, mut rx) = mpsc::channel(8);
    let mut p = policy(Arc::clone(&state));
    assert!(
        !p.on_event(StreamEvent::Message(FlightData::default()), &tx)
            .await
    );
    assert_eq!(
        rx.recv().await.unwrap().unwrap_err().code(),
        tonic::Code::InvalidArgument
    );

    let (schema, batch) = frames();
    for broken in [
        FlightData {
            app_metadata: Default::default(),
            ..batch.clone()
        },
        FlightData {
            app_metadata: br#"{"offset_id":1}"#.to_vec().into(),
            ..batch.clone()
        },
        FlightData {
            data_header: Default::default(),
            ..batch.clone()
        },
        FlightData {
            data_body: Default::default(),
            ..batch.clone()
        },
    ] {
        let mut p = policy(Arc::clone(&state));
        assert!(p.on_event(StreamEvent::Message(schema.clone()), &tx).await);
        let _ = rx.recv().await.unwrap().unwrap();
        assert!(!p.on_event(StreamEvent::Message(broken), &tx).await);
        assert_eq!(
            rx.recv().await.unwrap().unwrap_err().code(),
            tonic::Code::InvalidArgument
        );
    }
}

#[tokio::test]
async fn checks_live_injection_before_ack_and_counts_failed_sends() {
    let state = Arc::new(MockState::new());
    let (schema, batch) = frames();
    let (tx, mut rx) = mpsc::channel(4);
    let mut p = policy(Arc::clone(&state));
    assert!(p.on_event(StreamEvent::Message(schema.clone()), &tx).await);
    let _ = rx.recv().await.unwrap().unwrap();
    state.arm_inject(-1, true, false, false);
    assert!(!p.on_event(StreamEvent::Message(batch.clone()), &tx).await);
    assert_eq!(
        rx.recv().await.unwrap().unwrap_err().code(),
        tonic::Code::Unavailable
    );
    assert_eq!(state.ack_offset(), -1);
    assert_eq!(state.captured_record_count(), 2);

    let mut p = policy(Arc::clone(&state));
    assert!(p.on_event(StreamEvent::Message(schema), &tx).await);
    let _ = rx.recv().await.unwrap().unwrap();
    assert!(p.on_event(StreamEvent::Message(batch.clone()), &tx).await);
    let ack: FlightAckMetadata =
        serde_json::from_slice(&rx.recv().await.unwrap().unwrap().app_metadata).unwrap();
    assert_eq!((ack.ack_up_to_offset, ack.ack_up_to_records), (0, 2));
    assert_eq!(state.ack_offset(), 0);
    let next = FlightData {
        app_metadata: br#"{"offset_id":1}"#.to_vec().into(),
        ..batch
    };
    assert!(p.on_event(StreamEvent::Message(next), &tx).await);
    let ack: FlightAckMetadata =
        serde_json::from_slice(&rx.recv().await.unwrap().unwrap().app_metadata).unwrap();
    assert_eq!((ack.ack_up_to_offset, ack.ack_up_to_records), (1, 4));
    assert_eq!(state.ack_offset(), 1);

    let (tx, rx) = mpsc::channel(1);
    drop(rx);
    let mut p = policy(Arc::clone(&state));
    assert!(!p.on_event(StreamEvent::Message(frames().0), &tx).await);
    assert_eq!(state.cancel_count(), 1);
}

#[tokio::test]
async fn observations_track_lifecycle_and_shutdown() {
    let state = Arc::new(MockState::new());
    let mut sink = FlightObservations {
        generation: 0,
        state: Arc::clone(&state),
    };
    state.reset();
    sink.on_start();
    assert!(sink.is_active());
    sink.observe(&StreamEvent::Message(FlightData::default()))
        .await;
    sink.observe(&StreamEvent::HalfClose).await;
    sink.observe(&StreamEvent::Error(Status::cancelled("cancel")))
        .await;
    sink.observe(&StreamEvent::Error(Status::unavailable("abort")))
        .await;
    assert_eq!(
        (
            state.captured_message_count(),
            state.on_completed_count(),
            state.cancel_count(),
            state.abort_count()
        ),
        (1, 1, 1, 1)
    );
    state.reset();
    assert!(!sink.is_active());
    state.request_shutdown();
    tokio::time::timeout(std::time::Duration::from_secs(1), sink.shutdown_requested())
        .await
        .unwrap();
}
