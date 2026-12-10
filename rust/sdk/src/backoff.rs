//! Delay between stream creation and recovery attempts.
//!
//! Clients that fail together, for example when the server rate-limits stream
//! creation, retry together if they all wait the same fixed interval. Adding a
//! random amount to each wait spreads those retries out. When the server says
//! how long to wait (`google.rpc.RetryInfo` on a `ResourceExhausted` status, or
//! a token endpoint `Retry-After` on a 408 or 429), the wait is at least that
//! long.

use std::time::Duration;

use rand::Rng;

/// Returns how long to wait before the next attempt.
///
/// Without a server hint the wait is `base_ms` plus a uniformly random jitter of up
/// to `base_ms`, so it lies in `[base_ms, 2 * base_ms)`. With a server hint it is
/// the larger of the hint and `base_ms`, plus jitter of up to that floor, so it is
/// at least the server's delay. A `base_ms` of 0 with no hint gives zero.
pub(crate) fn retry_delay(base_ms: u64, server_delay: Option<Duration>) -> Duration {
    let floor_ms = match server_delay {
        Some(delay) => u64::try_from(delay.as_millis())
            .unwrap_or(u64::MAX)
            .max(base_ms),
        None => base_ms,
    };
    let jitter_ms = if floor_ms == 0 {
        0
    } else {
        rand::rng().random_range(0..floor_ms)
    };
    Duration::from_millis(floor_ms.saturating_add(jitter_ms))
}

/// Runs `attempt` until it succeeds, `should_retry` declines the error, or
/// `retries` retries have been used. Waits [`retry_delay`] before each retry.
///
/// The first attempt runs at once. The wait after a failure depends on that
/// failure's server hint, so this loop replaces a fixed-interval strategy.
pub(crate) async fn retry_with_delays<T, F, Fut, C>(
    base_ms: u64,
    retries: u32,
    mut attempt: F,
    mut should_retry: C,
    table_name: Option<&str>,
) -> Result<T, crate::errors::ZerobusError>
where
    F: FnMut() -> Fut,
    Fut: std::future::Future<Output = Result<T, crate::errors::ZerobusError>>,
    C: FnMut(&crate::errors::ZerobusError) -> bool,
{
    let mut retries_used = 0u32;
    loop {
        match attempt().await {
            Ok(value) => return Ok(value),
            Err(error) => {
                if retries_used >= retries || !should_retry(&error) {
                    return Err(error);
                }
                let delay = retry_delay(base_ms, error.server_retry_delay());
                if let Some(table_name) = table_name {
                    tracing::debug!(
                        table_name = %table_name,
                        backoff_ms = delay.as_millis() as u64,
                        "Retrying after a failed attempt"
                    );
                } else {
                    tracing::debug!(
                        backoff_ms = delay.as_millis() as u64,
                        "Retrying after a failed attempt"
                    );
                }
                tokio::time::sleep(delay).await;
                retries_used += 1;
            }
        }
    }
}

/// Upper bound of the reconnect wait after a clean server-initiated rotation.
#[cfg(feature = "arrow-flight")]
pub(crate) const MAX_ROTATION_RECONNECT_JITTER_MS: u64 = 250;

/// Returns how long to wait before reconnecting after a clean server-initiated
/// stream rotation. A rotation is routine, not a failure, and the client buffers
/// everything while it waits, so this is only a short random spread, uniform over
/// `[0, min(base_ms, MAX_ROTATION_RECONNECT_JITTER_MS)]`, so that streams rotated
/// together don't all reconnect together. A `base_ms` of 0 gives zero.
#[cfg(feature = "arrow-flight")]
pub(crate) fn rotation_backoff_delay(base_ms: u64) -> Duration {
    let max_ms = base_ms.min(MAX_ROTATION_RECONNECT_JITTER_MS);
    Duration::from_millis(rand::rng().random_range(0..=max_ms))
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::errors::ZerobusError;
    use crate::grpc_status::GrpcStatus;

    const SAMPLES: usize = 200;

    /// Whether every sampled wait lies in `[floor, ceiling)`.
    fn all_waits_in(
        base_ms: u64,
        server: Option<Duration>,
        floor: Duration,
        ceiling: Duration,
    ) -> bool {
        (0..SAMPLES).all(|_| {
            let delay = retry_delay(base_ms, server);
            delay >= floor && delay < ceiling
        })
    }

    #[test]
    fn no_hint_waits_base_plus_jitter_up_to_base() {
        assert!(all_waits_in(
            1_000,
            None,
            Duration::from_millis(1_000),
            Duration::from_millis(2_000)
        ));
        let distinct: std::collections::HashSet<_> =
            (0..SAMPLES).map(|_| retry_delay(1_000, None)).collect();
        assert!(distinct.len() > 1, "{SAMPLES} waits were all equal");
    }

    #[test]
    fn server_hint_is_a_floor_with_jitter() {
        assert!(all_waits_in(
            2_000,
            Some(Duration::from_secs(60)),
            Duration::from_secs(60),
            Duration::from_secs(120)
        ));
    }

    #[test]
    fn server_hint_below_base_keeps_base_as_floor() {
        assert!(all_waits_in(
            2_000,
            Some(Duration::from_millis(100)),
            Duration::from_millis(2_000),
            Duration::from_millis(4_000)
        ));
    }

    #[test]
    fn zero_base_without_hint_never_waits() {
        assert_eq!(retry_delay(0, None), Duration::ZERO);
    }

    #[test]
    fn zero_base_with_hint_waits_the_hint() {
        assert!(all_waits_in(
            0,
            Some(Duration::from_millis(500)),
            Duration::from_millis(500),
            Duration::from_millis(1_000)
        ));
    }

    #[test]
    fn extreme_inputs_saturate_without_panicking() {
        let _ = retry_delay(u64::MAX, None);
        let _ = retry_delay(u64::MAX, Some(Duration::MAX));
    }

    /// A `ResourceExhausted` status that carries a `RetryInfo` delay.
    fn throttled(delay: Duration) -> GrpcStatus {
        use tonic_types::{ErrorDetails, StatusExt};
        GrpcStatus::from_tonic(&tonic::Status::with_error_details(
            tonic::Code::ResourceExhausted,
            "throttled",
            ErrorDetails::with_retry_info(Some(delay)),
        ))
    }

    /// Runs the loop against a script of results and returns the attempts made
    /// and the time waited.
    async fn run_loop(
        base_ms: u64,
        retries: u32,
        mut script: Vec<Result<(), ZerobusError>>,
    ) -> (Result<(), ZerobusError>, usize, Duration) {
        script.reverse();
        let mut attempts = 0;
        let start = tokio::time::Instant::now();
        let result = retry_with_delays(
            base_ms,
            retries,
            || {
                attempts += 1;
                let next = script.pop().expect("script ran out");
                async move { next }
            },
            |error| error.is_retryable(),
            None,
        )
        .await;
        (result, attempts, start.elapsed())
    }

    #[tokio::test(start_paused = true)]
    async fn loop_makes_one_attempt_plus_the_retries() {
        let failure = || {
            Err(ZerobusError::UnaryIngestError(GrpcStatus::unavailable(
                "down",
            )))
        };
        let (result, attempts, waited) =
            run_loop(100, 2, vec![failure(), failure(), failure()]).await;
        assert!(result.is_err());
        assert_eq!(attempts, 3);
        // Two waits, each in [100ms, 200ms).
        assert!(waited >= Duration::from_millis(200) && waited < Duration::from_millis(400));
    }

    #[tokio::test(start_paused = true)]
    async fn loop_stops_on_an_error_that_is_not_retryable() {
        let (result, attempts, waited) = run_loop(
            100,
            5,
            vec![Err(ZerobusError::InvalidArgument("bad".to_string()))],
        )
        .await;
        assert!(result.is_err());
        assert_eq!(attempts, 1);
        assert_eq!(waited, Duration::ZERO);
    }

    /// The unary client retries through this loop, so a throttled unary call
    /// waits at least the server's delay, like a throttled stream creation.
    /// A token endpoint 408/429 goes through the same loop, so its
    /// `Retry-After` hint waits the same way.
    #[tokio::test(start_paused = true)]
    async fn loop_waits_the_server_retry_info_delay_for_each_failure_kind() {
        let hint = Duration::from_secs(60);
        for failure in [
            ZerobusError::UnaryIngestError(throttled(hint)),
            ZerobusError::CreateStreamError(throttled(hint)),
            ZerobusError::TokenTemporarilyUnavailable {
                status: 429,
                retry_after: Some(hint),
            },
        ] {
            let (result, attempts, waited) = run_loop(10, 1, vec![Err(failure), Ok(())]).await;
            assert!(result.is_ok());
            assert_eq!(attempts, 2);
            assert!(waited >= hint && waited < 2 * hint, "waited {waited:?}");
        }
    }

    #[tokio::test(start_paused = true)]
    async fn loop_ignores_retry_info_on_other_codes() {
        use tonic_types::{ErrorDetails, StatusExt};
        let status = GrpcStatus::from_tonic(&tonic::Status::with_error_details(
            tonic::Code::Unavailable,
            "down",
            ErrorDetails::with_retry_info(Some(Duration::from_secs(60))),
        ));
        let (result, _, waited) = run_loop(
            10,
            1,
            vec![Err(ZerobusError::UnaryIngestError(status)), Ok(())],
        )
        .await;
        assert!(result.is_ok());
        assert!(waited < Duration::from_millis(20), "waited {waited:?}");
    }

    #[cfg(feature = "arrow-flight")]
    #[test]
    fn rotation_delay_is_short_and_jittered() {
        let delays: Vec<_> = (0..SAMPLES)
            .map(|_| rotation_backoff_delay(2_000))
            .collect();
        for delay in &delays {
            assert!(
                *delay <= Duration::from_millis(MAX_ROTATION_RECONNECT_JITTER_MS),
                "rotation waited {delay:?}, expected at most {MAX_ROTATION_RECONNECT_JITTER_MS}ms"
            );
        }
        for _ in 0..SAMPLES {
            assert!(rotation_backoff_delay(100) <= Duration::from_millis(100));
        }
        let distinct: std::collections::HashSet<_> = delays.iter().collect();
        assert!(
            distinct.len() > 1,
            "{SAMPLES} rotation delays were all equal"
        );
        assert_eq!(rotation_backoff_delay(0), Duration::ZERO);
        let _ = rotation_backoff_delay(u64::MAX);
    }
}
