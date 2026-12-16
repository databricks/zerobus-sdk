//! Conversion of `StreamStats` snapshots into `com.databricks.zerobus.StreamStats`.

use std::time::{Duration, SystemTime, UNIX_EPOCH};

use databricks_zerobus_ingest_sdk::{GrpcCode, StreamStats};
use jni::objects::{JObject, JValue};
use jni::JNIEnv;

use crate::class_cache::{as_jclass, get_class_cache};

/// Builds a Java `StreamStats`. Returns null with a pending exception if construction fails.
pub fn stats_to_java<'local>(env: &mut JNIEnv<'local>, stats: &StreamStats) -> JObject<'local> {
    let message: JObject = match stats.last_error.as_ref() {
        Some(error) => match env.new_string(&error.message) {
            Ok(s) => s.into(),
            Err(_) => return JObject::null(),
        },
        None => JObject::null(),
    };
    let (retryable, timestamp_millis) = match stats.last_error.as_ref() {
        Some(error) => (error.is_retryable, epoch_millis(error.timestamp)),
        None => (false, 0),
    };
    let (grpc_code, retry_delay_seconds, retry_delay_nanos) = match stats.last_error.as_ref() {
        Some(error) => {
            let (seconds, nanos) = error.retry_delay().map_or((ABSENT_DELAY, 0), delay_parts);
            (
                error.grpc_code().map_or(ABSENT_CODE, grpc_code_number),
                seconds,
                nanos,
            )
        }
        None => (ABSENT_CODE, ABSENT_DELAY, 0),
    };
    let class = as_jclass(&get_class_cache().stream_stats_class);
    let args = [
        JValue::Long(stats.records_in_flight as i64),
        JValue::Long(stats.last_acked_offset.unwrap_or(-1)),
        JValue::Long(stats.reconnects as i64),
        JValue::Object(&message),
        JValue::Bool(u8::from(retryable)),
        JValue::Long(timestamp_millis),
        JValue::Int(grpc_code),
        JValue::Long(retry_delay_seconds),
        JValue::Int(retry_delay_nanos),
    ];
    env.new_object(class, "(JJJLjava/lang/String;ZJIJI)V", &args)
        .unwrap_or_else(|_| JObject::null())
}

/// Stand for a missing gRPC code or retry delay; real values are never negative.
const ABSENT_CODE: i32 = -1;
const ABSENT_DELAY: i64 = -1;

/// The numeric gRPC status code. A code this build does not know maps to `Unknown`.
fn grpc_code_number(code: GrpcCode) -> i32 {
    match code {
        GrpcCode::Ok => 0,
        GrpcCode::Cancelled => 1,
        GrpcCode::Unknown => 2,
        GrpcCode::InvalidArgument => 3,
        GrpcCode::DeadlineExceeded => 4,
        GrpcCode::NotFound => 5,
        GrpcCode::AlreadyExists => 6,
        GrpcCode::PermissionDenied => 7,
        GrpcCode::ResourceExhausted => 8,
        GrpcCode::FailedPrecondition => 9,
        GrpcCode::Aborted => 10,
        GrpcCode::OutOfRange => 11,
        GrpcCode::Unimplemented => 12,
        GrpcCode::Internal => 13,
        GrpcCode::Unavailable => 14,
        GrpcCode::DataLoss => 15,
        GrpcCode::Unauthenticated => 16,
        _ => 2,
    }
}

/// Whole seconds, saturating at `i64::MAX`, and the nanosecond remainder.
fn delay_parts(delay: Duration) -> (i64, i32) {
    (
        i64::try_from(delay.as_secs()).unwrap_or(i64::MAX),
        delay.subsec_nanos() as i32,
    )
}

fn epoch_millis(time: SystemTime) -> i64 {
    time.duration_since(UNIX_EPOCH)
        .map_or(0, |elapsed| elapsed.as_millis() as i64)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn grpc_codes_map_to_their_wire_numbers() {
        assert_eq!(grpc_code_number(GrpcCode::Ok), 0);
        assert_eq!(grpc_code_number(GrpcCode::ResourceExhausted), 8);
        assert_eq!(grpc_code_number(GrpcCode::Unavailable), 14);
        assert_eq!(grpc_code_number(GrpcCode::Unauthenticated), 16);
    }

    #[test]
    fn delay_parts_split_seconds_and_nanos_without_clipping() {
        assert_eq!(delay_parts(Duration::new(2, 500_000_000)), (2, 500_000_000));
        assert_eq!(delay_parts(Duration::ZERO), (0, 0));
        assert_eq!(
            delay_parts(Duration::new(10_000_000_000, 7)),
            (10_000_000_000, 7)
        );
        assert_eq!(delay_parts(Duration::MAX), (i64::MAX, 999_999_999));
    }

    #[test]
    fn epoch_millis_converts_and_clamps_pre_epoch_times() {
        let t = UNIX_EPOCH + std::time::Duration::from_millis(1_234_567);
        assert_eq!(epoch_millis(t), 1_234_567);
        assert_eq!(epoch_millis(UNIX_EPOCH), 0);
        assert_eq!(
            epoch_millis(UNIX_EPOCH - std::time::Duration::from_secs(1)),
            0
        );
    }
}
