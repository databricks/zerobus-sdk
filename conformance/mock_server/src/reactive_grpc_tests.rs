use super::*;
use crate::proto::zerobus::{
    CreateIngestStreamRequest, IngestRecordBatchRequest, IngestRecordRequest, JsonRecordBatch,
    ProtoEncodedRecordBatch,
};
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
    state.arm_inject(0, false, false, false);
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

#[tokio::test]
async fn ingest_record_batch_counts_records_and_acks_the_batch_offset() {
    let state = Arc::new(MockState::new());
    let (tx, mut rx) = mpsc::channel(10);
    let mut policy = ReactivePolicy {
        state: Arc::clone(&state),
        stream_open: false,
        next_expected: 0,
        record_type: None,
    };
    assert!(
        policy
            .on_event(
                message(Payload::CreateStream(CreateIngestStreamRequest::default())),
                &tx
            )
            .await
    );
    assert!(rx.try_recv().unwrap().is_ok());
    // A batch of 3 commits at the one batch offset_id: 3 records captured, acked at offset 0.
    let batch = message(Payload::IngestRecordBatch(IngestRecordBatchRequest {
        offset_id: Some(0),
        batch: Some(Batch::JsonBatch(JsonRecordBatch {
            records: vec!["{}".into(), "{}".into(), "{}".into()],
        })),
    }));
    assert!(policy.on_event(batch, &tx).await);
    assert!(rx.try_recv().unwrap().is_ok());
    assert_eq!(state.captured_record_count(), 3);
    assert_eq!(state.ack_offset(), 0);
    // An empty batch is rejected.
    let empty = message(Payload::IngestRecordBatch(IngestRecordBatchRequest {
        offset_id: Some(1),
        batch: Some(Batch::JsonBatch(JsonRecordBatch { records: vec![] })),
    }));
    assert!(!policy.on_event(empty, &tx).await);
    assert_eq!(
        rx.try_recv().unwrap().unwrap_err().code(),
        tonic::Code::InvalidArgument
    );
}

#[tokio::test]
async fn batch_payload_field_must_match_record_type() {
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
    // A proto_encoded_batch on the JSON stream is rejected, and nothing is captured.
    let proto_on_json = message(Payload::IngestRecordBatch(IngestRecordBatchRequest {
        offset_id: Some(0),
        batch: Some(Batch::ProtoEncodedBatch(ProtoEncodedRecordBatch {
            records: vec![vec![1, 2, 3]],
        })),
    }));
    assert!(!policy.on_event(proto_on_json, &tx).await);
    assert_eq!(
        rx.try_recv().unwrap().unwrap_err().code(),
        tonic::Code::InvalidArgument
    );
    assert_eq!(state.captured_record_count(), 0);
}

#[tokio::test]
async fn armed_inject_aborts_a_batch_without_acking() {
    let state = Arc::new(MockState::new());
    let (tx, mut rx) = mpsc::channel(10);
    let mut policy = ReactivePolicy {
        state: Arc::clone(&state),
        stream_open: false,
        next_expected: 0,
        record_type: None,
    };
    assert!(
        policy
            .on_event(
                message(Payload::CreateStream(CreateIngestStreamRequest::default())),
                &tx
            )
            .await
    );
    assert!(rx.try_recv().unwrap().is_ok());
    // Arm a transient inject on the first record; the batch aborts with UNAVAILABLE and never acks.
    state.arm_inject(-1, true, false, false);
    let batch = message(Payload::IngestRecordBatch(IngestRecordBatchRequest {
        offset_id: Some(0),
        batch: Some(Batch::JsonBatch(JsonRecordBatch {
            records: vec!["{}".into(), "{}".into()],
        })),
    }));
    assert!(!policy.on_event(batch, &tx).await);
    assert_eq!(
        rx.try_recv().unwrap().unwrap_err().code(),
        tonic::Code::Unavailable
    );
    assert_eq!(state.ack_offset(), -1);
}

#[test]
fn persistent_inject_fires_every_time_one_shot_fires_once() {
    let state = MockState::new();
    // One-shot: fires on the first record past the threshold, then disarms.
    state.arm_inject(-1, true, false, false);
    assert_eq!(state.take_inject(0), Some(true));
    assert_eq!(state.take_inject(1), None);
    // Persistent: fires on every record.
    state.arm_inject(-1, false, true, false);
    assert_eq!(state.take_inject(0), Some(false));
    assert_eq!(state.take_inject(1), Some(false));
    assert_eq!(state.take_inject(2), Some(false));
}

#[test]
fn create_inject_fires_on_create_not_ingest() {
    let state = MockState::new();
    // A persistent create-targeted arm fires on every open and never on an ingest.
    state.arm_inject(-1, true, true, true);
    assert_eq!(state.take_inject(0), None);
    assert_eq!(state.take_inject_create(), Some(true));
    assert_eq!(state.take_inject_create(), Some(true));
    // One-shot create arm fires once, then disarms.
    state.arm_inject(-1, false, false, true);
    assert_eq!(state.take_inject_create(), Some(false));
    assert_eq!(state.take_inject_create(), None);
}

#[tokio::test]
async fn create_inject_aborts_the_open_through_on_event() {
    // A non-retryable create arm aborts CreateStream with InvalidArgument; inc_call runs first.
    let state = Arc::new(MockState::new());
    let (tx, mut rx) = mpsc::channel(10);
    let mut policy = ReactivePolicy {
        state: Arc::clone(&state),
        stream_open: false,
        next_expected: 0,
        record_type: None,
    };
    state.arm_inject(-1, false, false, true);
    assert!(
        !policy
            .on_event(
                message(Payload::CreateStream(CreateIngestStreamRequest::default())),
                &tx
            )
            .await
    );
    assert_eq!(
        rx.try_recv().unwrap().unwrap_err().code(),
        tonic::Code::InvalidArgument
    );
    assert_eq!(state.call_count(), 1); // the call is counted before the inject fires

    // A retryable create arm aborts with Unavailable (what a recovering SDK retries).
    let state = Arc::new(MockState::new());
    let mut policy = ReactivePolicy {
        state: Arc::clone(&state),
        stream_open: false,
        next_expected: 0,
        record_type: None,
    };
    state.arm_inject(-1, true, false, true);
    assert!(
        !policy
            .on_event(
                message(Payload::CreateStream(CreateIngestStreamRequest::default())),
                &tx
            )
            .await
    );
    assert_eq!(
        rx.try_recv().unwrap().unwrap_err().code(),
        tonic::Code::Unavailable
    );
}
