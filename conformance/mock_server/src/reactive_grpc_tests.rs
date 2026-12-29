use super::*;
use crate::proto::zerobus::{CreateIngestStreamRequest, IngestRecordRequest};
use tokio::sync::mpsc;

fn message(payload: Payload) -> StreamEvent {
    StreamEvent::Message(EphemeralStreamRequest {
        payload: Some(payload),
    })
}

fn record(offset: i64) -> StreamEvent {
    message(Payload::IngestRecord(IngestRecordRequest {
        offset_id: Some(offset),
        record: Some(Record::JsonRecord(format!("{offset}"))),
    }))
}

#[tokio::test]
async fn observations_count_close_kinds_and_stop_after_reset() {
    let state = Arc::new(MockState::new());
    let mut sink = ReactiveObservations {
        generation: state.generation(),
        state: Arc::clone(&state),
    };
    sink.observe(&StreamEvent::HalfClose).await;
    sink.observe(&StreamEvent::Error(tonic::Status::cancelled("gone")))
        .await;
    sink.observe(&StreamEvent::Error(tonic::Status::internal("boom")))
        .await;
    assert_eq!(state.on_completed_count(), 1);
    assert_eq!(state.cancel_count(), 1);
    assert_eq!(state.abort_count(), 1);
    state.reset();
    assert!(!sink.is_active());
}

#[tokio::test]
async fn dense_offsets_capture_and_live_fault_injection() {
    let state = Arc::new(MockState::new());
    let mut policy = ReactivePolicy {
        state: Arc::clone(&state),
        stream_open: false,
        next_expected: 0,
        record_type: None,
    };
    let (tx, mut rx) = mpsc::channel(10);
    assert!(
        policy
            .on_event(
                message(Payload::CreateStream(CreateIngestStreamRequest::default())),
                &tx
            )
            .await
    );
    assert!(rx.try_recv().unwrap().is_ok());
    assert!(policy.on_event(record(0), &tx).await);
    assert!(rx.try_recv().unwrap().is_ok());
    assert_eq!(state.record_bytes(0), Some(b"0".to_vec()));
    assert_eq!(state.ack_offset(), 0);
    state.arm_inject(0, false);
    assert!(!policy.on_event(record(1), &tx).await);
    assert_eq!(
        rx.try_recv().unwrap().unwrap_err().code(),
        tonic::Code::InvalidArgument
    );
    assert_eq!(state.record_bytes(1), Some(b"1".to_vec()));
    assert_eq!(state.ack_offset(), 0);

    let mut other = ReactivePolicy {
        state,
        stream_open: false,
        next_expected: 0,
        record_type: None,
    };
    assert!(
        other
            .on_event(
                message(Payload::CreateStream(CreateIngestStreamRequest::default())),
                &tx
            )
            .await
    );
    assert!(rx.try_recv().unwrap().is_ok());
    assert!(!other.on_event(record(1), &tx).await);
    let error = rx.try_recv().unwrap().unwrap_err();
    assert_eq!(error.code(), tonic::Code::InvalidArgument);
    assert_eq!(error.message(), "expected offset_id 0, got 1");
}

#[tokio::test]
async fn ingest_record_payload_field_must_match_record_type() {
    let state = Arc::new(MockState::new());
    let (tx, mut rx) = mpsc::channel(10);
    let mut policy = ReactivePolicy {
        state: Arc::clone(&state),
        stream_open: false,
        next_expected: 0,
        record_type: None,
    };
    // Create a JSON stream; the mock keeps record_type = JSON.
    assert!(
        policy
            .on_event(
                message(Payload::CreateStream(CreateIngestStreamRequest {
                    record_type: Some(RecordType::Json as i32),
                    ..Default::default()
                })),
                &tx
            )
            .await
    );
    assert!(rx.try_recv().unwrap().is_ok());
    // A matching json_record is accepted.
    assert!(policy.on_event(record(0), &tx).await);
    assert!(rx.try_recv().unwrap().is_ok());
    // A proto_encoded_record on the same JSON stream is rejected.
    let proto_on_json = message(Payload::IngestRecord(IngestRecordRequest {
        offset_id: Some(1),
        record: Some(Record::ProtoEncodedRecord(vec![1, 2, 3])),
    }));
    assert!(!policy.on_event(proto_on_json, &tx).await);
    assert_eq!(
        rx.try_recv().unwrap().unwrap_err().code(),
        tonic::Code::InvalidArgument
    );
}
