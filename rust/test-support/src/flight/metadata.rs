//! Mock-side Arrow Flight wire metadata.

use serde::{Deserialize, Serialize};

/// Batch offset sent in FlightData metadata.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct FlightBatchMetadata {
    pub offset_id: i64,
}

/// Cumulative acknowledgement sent in PutResult metadata.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct FlightAckMetadata {
    pub ack_up_to_offset: i64,
    pub ack_up_to_records: u64,
}

/// Stream setup completed without acknowledging any batches.
pub const STREAM_READY_OFFSET: i64 = -1;

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn wire_json_is_compatible() {
        assert_eq!(
            serde_json::to_string(&FlightBatchMetadata { offset_id: 7 }).unwrap(),
            r#"{"offset_id":7}"#
        );
        let ack = FlightAckMetadata {
            ack_up_to_offset: STREAM_READY_OFFSET,
            ack_up_to_records: 0,
        };
        assert_eq!(
            serde_json::to_string(&ack).unwrap(),
            r#"{"ack_up_to_offset":-1,"ack_up_to_records":0}"#
        );
        let close: FlightAckMetadata = serde_json::from_str(
            r#"{"ack_up_to_offset":2,"ack_up_to_records":9,"close_stream_duration_ms":42}"#,
        )
        .unwrap();
        assert_eq!((close.ack_up_to_offset, close.ack_up_to_records), (2, 9));
    }
}
