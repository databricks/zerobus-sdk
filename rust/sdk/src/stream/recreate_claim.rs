//! Once-only recreation of a stream.
//!
//! A recreate replays the source stream's unacknowledged records into a new
//! stream. A second recreate of the same source would replay them again, so
//! every record would be written twice. Each source therefore allows one
//! recreate that reaches the replay.

use std::sync::atomic::{AtomicU8, Ordering};
use std::sync::Arc;

use crate::{ZerobusError, ZerobusResult};

const AVAILABLE: u8 = 0;
const IN_PROGRESS: u8 = 1;
const CONSUMED: u8 = 2;

/// Error message of a recreate while another recreate of the same stream runs.
pub(crate) const RECREATE_IN_PROGRESS_MESSAGE: &str =
    "the stream is already being recreated; use the stream that recreate returns";
/// Error message of a recreate of a stream that was already recreated.
pub(crate) const RECREATE_CONSUMED_MESSAGE: &str =
    "the stream was already recreated; recreate the stream that recreate returned instead";

/// Whether a stream can still be recreated.
#[derive(Debug, Clone, Default)]
pub(crate) struct RecreateState(Arc<AtomicU8>);

impl RecreateState {
    /// Claims the stream for one recreate.
    ///
    /// Fails with a non-retryable [`ZerobusError::InvalidStateError`] while
    /// another recreate holds the claim, or after a recreate started its replay.
    pub(crate) fn claim(&self) -> ZerobusResult<RecreateClaim> {
        match self
            .0
            .compare_exchange(AVAILABLE, IN_PROGRESS, Ordering::AcqRel, Ordering::Acquire)
        {
            Ok(_) => Ok(RecreateClaim {
                state: self.clone(),
                consumed: false,
            }),
            Err(IN_PROGRESS) => Err(ZerobusError::InvalidStateError(
                RECREATE_IN_PROGRESS_MESSAGE.to_string(),
            )),
            Err(_) => Err(ZerobusError::InvalidStateError(
                RECREATE_CONSUMED_MESSAGE.to_string(),
            )),
        }
    }
}

/// One recreate's claim on its source stream.
///
/// Dropped before [`consume`](Self::consume), for example when the new stream
/// fails to open or the recreate future is dropped, it makes the source
/// recreatable again: no record was replayed, so a retry cannot write one twice.
#[derive(Debug)]
pub(crate) struct RecreateClaim {
    state: RecreateState,
    consumed: bool,
}

impl RecreateClaim {
    /// Marks the source as recreated for good. Call it once the new stream is
    /// open, before the first replayed record is queued.
    pub(crate) fn consume(&mut self) {
        self.state.0.store(CONSUMED, Ordering::Release);
        self.consumed = true;
    }

    /// Makes the source recreatable again after a replay that failed. The new
    /// stream is dropped with the error, so a retry replays the same records
    /// at least once, as stream recovery does; without it they would be stuck.
    pub(crate) fn release(&mut self) {
        self.state.0.store(IN_PROGRESS, Ordering::Release);
        self.consumed = false;
    }
}

impl Drop for RecreateClaim {
    fn drop(&mut self) {
        if !self.consumed {
            self.state.0.store(AVAILABLE, Ordering::Release);
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn message(result: ZerobusResult<RecreateClaim>) -> String {
        match result {
            Err(error) => {
                assert!(!error.is_retryable(), "{error}");
                error.to_string()
            }
            Ok(_) => panic!("the claim must fail"),
        }
    }

    #[test]
    fn second_claim_fails_while_the_first_is_held() {
        let state = RecreateState::default();
        let _first = state.claim().unwrap();
        assert_eq!(
            message(state.claim()),
            format!("Stream is in invalid state: {RECREATE_IN_PROGRESS_MESSAGE}")
        );
    }

    #[test]
    fn dropped_claim_makes_the_stream_recreatable_again() {
        let state = RecreateState::default();
        drop(state.claim().unwrap());
        assert!(state.claim().is_ok());
    }

    #[test]
    fn consumed_claim_rejects_every_later_claim() {
        let state = RecreateState::default();
        let mut claim = state.claim().unwrap();
        claim.consume();
        drop(claim);
        assert_eq!(
            message(state.claim()),
            format!("Stream is in invalid state: {RECREATE_CONSUMED_MESSAGE}")
        );
    }

    #[test]
    fn released_claim_makes_the_stream_recreatable_after_its_drop() {
        let state = RecreateState::default();
        let mut claim = state.claim().unwrap();
        claim.consume();
        claim.release();
        // Still held until the failed recreate returns.
        assert_eq!(
            message(state.claim()),
            format!("Stream is in invalid state: {RECREATE_IN_PROGRESS_MESSAGE}")
        );
        drop(claim);
        assert!(state.claim().is_ok());
    }

    #[test]
    fn concurrent_claims_have_one_winner() {
        let state = RecreateState::default();
        let winners: Vec<_> = std::thread::scope(|scope| {
            let handles: Vec<_> = (0..8)
                .map(|_| scope.spawn(|| state.claim().map(|mut claim| claim.consume()).is_ok()))
                .collect();
            handles.into_iter().map(|h| h.join().unwrap()).collect()
        });
        assert_eq!(winners.iter().filter(|won| **won).count(), 1);
    }
}
