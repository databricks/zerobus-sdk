use std::collections::VecDeque;
use std::sync::Arc;

use thiserror::Error;
use tokio::sync::{Notify, OwnedSemaphorePermit, Semaphore};
use tokio::time::Instant;

use crate::{ZerobusError, ZerobusResult};

pub(crate) struct CapacityReservation(OwnedSemaphorePermit);

#[derive(Debug, Error)]
pub enum LandingZoneError {
    #[error("Attempted to remove non-observed element")]
    RemovingNonObservedElement,
}

/// Returns an empty deque with room for `capacity` items, or an error when the
/// memory cannot be reserved.
fn reserve_deque<T>(capacity: usize) -> ZerobusResult<VecDeque<T>> {
    let mut deque = VecDeque::new();
    deque.try_reserve_exact(capacity).map_err(|error| {
        ZerobusError::InvalidArgument(format!(
            "max_inflight_requests {capacity}: cannot reserve the landing zone: {error}"
        ))
    })?;
    Ok(deque)
}

/// Internal state for the landing zone.
///
/// Maintains two queues: one for unobserved items and one for observed items
/// that are waiting for acknowledgement.
struct LandingZoneState<T> {
    /// Queue of items that haven't been observed yet.
    queue: VecDeque<T>,
    /// Queue of items that have been observed but not yet removed, with the time
    /// each was observed.
    observed_items: VecDeque<(T, Instant)>,
}

/// A thread-safe queue with observation semantics and backpressure control.
///
/// The `LandingZone` provides a specialized queue where items must be "observed"
/// before they can be removed. This enables the sender and receiver tasks to
/// coordinate: the sender observes items from the queue and sends them over the
/// network, while the receiver removes observed items only after receiving
/// acknowledgements.
///
/// Key features:
/// - **Observe before remove**: Items must be observed before removal
/// - **Reset capability**: Observed items can be moved back to the queue for retry
/// - **Backpressure**: Enforces a maximum number of inflight requests via semaphore
/// - **Thread-safe**: Safe for concurrent access from multiple tasks
pub struct LandingZone<T: Clone> {
    /// Synchronizes access to the landing zone.
    state: Arc<std::sync::Mutex<LandingZoneState<T>>>,
    /// Notifies waiting `observe()` calls when new items are added.
    new_item_notify: Arc<Notify>,
    /// Controls maximum number of inflight requests to enforce backpressure.
    semaphore: Arc<Semaphore>,
    /// Tracks semaphore permits to release them when items are removed.
    permits: std::sync::Mutex<VecDeque<OwnedSemaphorePermit>>,
}

impl<T: Clone> LandingZone<T> {
    /// Creates a new `LandingZone` with the specified capacity.
    ///
    /// # Arguments
    ///
    /// * `max_inflight_requests` - Maximum number of requests that can be in the landing zone
    ///   (both observed and unobserved) at any time. When this limit is reached, `add()`
    ///   calls will block until items are removed.
    ///
    /// Fails with a non-retryable `InvalidArgument` when the memory for the queues cannot be
    /// reserved, instead of aborting the process. The caller keeps the value at or below
    /// `Semaphore::MAX_PERMITS`, which `Semaphore::new` requires.
    pub fn try_new(max_inflight_requests: usize) -> ZerobusResult<Self> {
        let queue = reserve_deque(max_inflight_requests)?;
        let observed_items = reserve_deque(max_inflight_requests)?;
        let permits = reserve_deque(max_inflight_requests)?;
        Ok(Self {
            state: Arc::new(std::sync::Mutex::new(LandingZoneState {
                queue,
                observed_items,
            })),
            new_item_notify: Arc::new(Notify::new()),
            semaphore: Arc::new(Semaphore::new(max_inflight_requests)),
            permits: std::sync::Mutex::new(permits),
        })
    }

    #[cfg(test)]
    pub fn new(max_inflight_requests: usize) -> Self {
        Self::try_new(max_inflight_requests).expect("landing zone reservation")
    }

    /// Removes all items from the landing zone, both observed and unobserved.
    ///
    /// This is typically used during stream failure to retrieve all pending records.
    ///
    /// # Returns
    ///
    /// A vector containing all items that were in the landing zone.
    pub fn remove_all(&self) -> Vec<T> {
        let mut state = self.state.lock().expect("Lock poisoned");

        let mut all_items = Vec::with_capacity(state.observed_items.len() + state.queue.len());
        all_items.extend(state.observed_items.drain(..).map(|(item, _)| item));
        all_items.extend(state.queue.drain(..));

        let mut permits = self.permits.lock().expect("Lock poisoned");
        permits.clear();

        all_items
    }

    pub(crate) async fn reserve_capacity(&self) -> CapacityReservation {
        CapacityReservation(
            self.semaphore
                .clone()
                .acquire_owned()
                .await
                .expect("Failed to acquire semaphore"),
        )
    }

    pub(crate) fn enqueue_reserved(&self, request: T, reservation: CapacityReservation) {
        let mut state = self.state.lock().expect("Lock poisoned");
        let mut permits = self.permits.lock().expect("Lock poisoned");
        state.queue.push_back(request);
        permits.push_back(reservation.0);
        // Unblock one of the waiting observe() calls.
        self.new_item_notify.notify_one();
    }

    /// Removes a prefix of observed items while `should_remove` returns true.
    ///
    /// Observed items stay in FIFO order. Stops at the first item that should
    /// remain. Releases the corresponding backpressure permits.
    pub fn remove_observed_prefix(&self, mut should_remove: impl FnMut(&T) -> bool) -> Vec<T> {
        let mut state = self.state.lock().expect("Lock poisoned");
        let mut permits = self.permits.lock().expect("Lock poisoned");
        let mut removed = Vec::new();
        while let Some((front, _)) = state.observed_items.front() {
            if !should_remove(front) {
                break;
            }
            let (item, _) = state
                .observed_items
                .pop_front()
                .expect("front existed before pop");
            permits.pop_front();
            removed.push(item);
        }
        removed
    }

    /// Adds an item to the queue.
    ///
    /// This method will block if the maximum number of inflight requests has been reached,
    /// providing automatic backpressure control.
    #[cfg(test)]
    pub async fn add(&self, request: T) {
        let reservation = self.reserve_capacity().await;
        self.enqueue_reserved(request, reservation);
    }

    /// Removes and returns the next observed item.
    ///
    /// Items must be observed via `observe()` before they can be removed. This ensures
    /// proper coordination between sender and receiver tasks.
    ///
    /// # Returns
    ///
    /// * `Ok(T)` - The removed item
    /// * `Err(LandingZoneError::RemovingNonObservedElement)` - If no items have been observed
    pub fn remove_observed(&self) -> Result<T, LandingZoneError> {
        let mut state = self.state.lock().expect("Lock poisoned");
        if let Some((item, _)) = state.observed_items.pop_front() {
            self.permits.lock().expect("Lock poisoned").pop_front();
            Ok(item)
        } else {
            Err(LandingZoneError::RemovingNonObservedElement)
        }
    }

    /// Observes the next item in the queue without removing it.
    ///
    /// This moves the item from the unobserved queue to the observed queue. The item
    /// remains in the landing zone until `remove_observed()` is called. This allows the
    /// sender to send items over the network while keeping them buffered for potential retry.
    ///
    /// This method will block if there are no items available to observe.
    ///
    /// # Returns
    ///
    /// The observed item (still retained in the landing zone).
    pub async fn observe(&self) -> T {
        loop {
            let notified = self.new_item_notify.notified();
            {
                let mut state = self.state.lock().expect("Lock poisoned");
                if let Some(elem) = state.queue.pop_front() {
                    state
                        .observed_items
                        .push_back((elem.clone(), Instant::now()));
                    return elem;
                }
            }
            notified.await;
        }
    }

    /// Resets observation by moving all observed items back to the queue.
    ///
    /// This is used during stream recovery to re-send items that were observed but
    /// not yet acknowledged by the server.
    ///
    /// # Returns
    ///
    /// The number of items moved back to the queue.
    pub fn reset_observe(&self) -> usize {
        let mut state = self.state.lock().expect("Lock poisoned");
        let mut moved = 0;
        while let Some((observed_item, _)) = state.observed_items.pop_back() {
            state.queue.push_front(observed_item);
            moved += 1;
        }
        moved
    }

    /// Checks if there are no observed items waiting for acknowledgement.
    ///
    /// # Returns
    ///
    /// `true` if the observed queue is empty, `false` otherwise.
    pub fn is_observed_empty(&self) -> bool {
        let state = self.state.lock().expect("Lock poisoned");
        state.observed_items.is_empty()
    }

    /// Returns when the oldest observed item still waiting for acknowledgement
    /// was observed, or `None` if no observed item is waiting.
    pub fn oldest_observed_at(&self) -> Option<Instant> {
        let state = self.state.lock().expect("Lock poisoned");
        state
            .observed_items
            .front()
            .map(|(_, observed_at)| *observed_at)
    }

    /// Returns the number of in-flight requests in the landing zone.
    pub fn len(&self) -> usize {
        let state = self.state.lock().expect("Lock poisoned");
        state.queue.len() + state.observed_items.len()
    }
}

/// An item that can report an inner element count.
///
/// The landing zone stays agnostic to what the count means; callers attach the
/// meaning by implementing this trait.
pub trait Countable {
    /// Returns this item's inner element count.
    fn count(&self) -> usize;
}

impl<T: Countable + ?Sized> Countable for Box<T> {
    fn count(&self) -> usize {
        (**self).count()
    }
}

impl<T: Clone + Countable> LandingZone<T> {
    /// Sums [`Countable::count`] over all in-flight items (observed and not).
    pub fn total_count(&self) -> usize {
        let state = self.state.lock().expect("Lock poisoned");
        state
            .queue
            .iter()
            .chain(state.observed_items.iter().map(|(item, _)| item))
            .map(Countable::count)
            .sum()
    }

    /// Sums [`Countable::count`] over only the observed items.
    pub fn observed_count(&self) -> usize {
        let state = self.state.lock().expect("Lock poisoned");
        state
            .observed_items
            .iter()
            .map(|(item, _)| item.count())
            .sum()
    }
}

#[cfg(test)]
mod tests {
    use std::sync::Arc;

    use tokio::time::{timeout, Duration};

    use super::{Countable, LandingZone, LandingZoneError};

    #[tokio::test]
    async fn test_add_and_observe() {
        let lz = Arc::new(LandingZone::new(10));

        lz.add("test_item".to_string()).await;

        let observed = lz.observe().await;
        assert_eq!(observed, "test_item");
    }

    #[tokio::test]
    async fn test_observe_blocks_until_item_available() {
        let lz = Arc::new(LandingZone::new(10));
        let lz_clone = lz.clone();

        // Start observing in background.
        let observe_task = tokio::spawn(async move { lz_clone.observe().await });

        // Give it time to start waiting.
        tokio::time::sleep(Duration::from_millis(10)).await;

        lz.add("delayed_item".to_string()).await;

        // Should unblock and return the item.
        let result = timeout(Duration::from_millis(100), observe_task).await;
        assert!(result.is_ok());
        assert_eq!(result.unwrap().unwrap(), "delayed_item");
    }

    #[tokio::test]
    async fn test_remove_observed() {
        let lz = Arc::new(LandingZone::new(10));

        lz.add("item1".to_string()).await;
        let _observed = lz.observe().await;

        let removed = lz.remove_observed().unwrap();
        assert_eq!(removed, "item1");
    }

    #[tokio::test]
    async fn test_remove_non_observed_fails() {
        let lz = Arc::new(LandingZone::<String>::new(10));

        let result = lz.remove_observed();
        assert!(matches!(
            result,
            Err(LandingZoneError::RemovingNonObservedElement)
        ));
    }

    #[tokio::test]
    async fn test_remove_observed_prefix_preserves_fifo_suffix() {
        let lz = LandingZone::new(4);
        for value in 1..=4 {
            lz.add(value).await;
        }
        for _ in 0..3 {
            lz.observe().await;
        }

        assert_eq!(lz.remove_observed_prefix(|value| *value <= 2), vec![1, 2]);
        assert_eq!(lz.reset_observe(), 1);
        assert_eq!(lz.observe().await, 3);
        assert_eq!(lz.observe().await, 4);
    }

    #[tokio::test]
    async fn test_remove_observed_prefix_never_removes_unsent_items() {
        let lz = LandingZone::new(2);
        lz.add(1).await;
        lz.add(2).await;
        lz.observe().await;

        assert_eq!(lz.remove_observed_prefix(|_| true), vec![1]);
        assert_eq!(lz.len(), 1);
        assert_eq!(lz.observe().await, 2);
    }

    #[tokio::test]
    async fn test_remove_all() {
        let lz = Arc::new(LandingZone::new(10));

        lz.add("item1".to_string()).await;
        lz.add("item2".to_string()).await;

        let _observed = lz.observe().await;

        let all_items = lz.remove_all();
        assert_eq!(all_items.len(), 2);
        assert!(all_items.contains(&"item1".to_string()));
        assert!(all_items.contains(&"item2".to_string()));

        assert!(lz.len() == 0);
    }

    #[tokio::test]
    async fn test_semaphore_limits_capacity() {
        let lz = Arc::new(LandingZone::new(2));

        lz.add("item1".to_string()).await;
        lz.add("item2".to_string()).await;

        // Third add should block (test with timeout).
        let mut add_task = tokio::spawn({
            let lz = lz.clone();
            async move {
                lz.add("item3".to_string()).await;
            }
        });
        // Should timeout because semaphore is full.
        tokio::select! {
            _ = &mut add_task => {
                panic!("add_task should not complete while semaphore is full");
            }
            _ = tokio::time::sleep(Duration::from_millis(50)) => {
                // This is expected, the task is still blocked.
            }
        };

        // Remove one item to free up space.
        let _observed = lz.observe().await;
        let _removed = lz.remove_observed().unwrap();

        // Now the add_task should complete.
        add_task.await.unwrap();

        let all_items = lz.remove_all();
        assert_eq!(all_items.len(), 2);
        assert!(all_items.contains(&"item2".to_string()));
        assert!(all_items.contains(&"item3".to_string()));
    }

    #[tokio::test]
    async fn test_reset_observe_with_concurrent_add() {
        let lz = Arc::new(LandingZone::new(10));

        lz.add("item1".to_string()).await;
        lz.add("item2".to_string()).await;
        lz.add("item3".to_string()).await;

        let observed = lz.observe().await;
        assert_eq!(observed, "item1");

        // In another thread, add 4th item.
        let lz_clone = lz.clone();
        let add_task = tokio::spawn(async move {
            lz_clone.add("item4".to_string()).await;
        });

        add_task.await.unwrap();

        lz.reset_observe();

        assert_eq!(lz.observe().await, "item1");
        assert_eq!(lz.observe().await, "item2");
        assert_eq!(lz.observe().await, "item3");
        assert_eq!(lz.observe().await, "item4");
    }

    #[tokio::test]
    async fn test_semaphore_with_observe_reset() {
        let lz = Arc::new(LandingZone::new(2));

        lz.add("item1".to_string()).await;
        lz.add("item2".to_string()).await;

        // Observe one (should not free semaphore permit yet).
        let _observed = lz.observe().await;

        // Adding should still block because permit not released until remove_observed.
        let add_task = tokio::spawn({
            let lz = lz.clone();
            async move {
                lz.add("item3".to_string()).await;
            }
        });

        let result = timeout(Duration::from_millis(50), add_task).await;
        assert!(result.is_err()); // Should timeout.

        // Reset observe (item goes back to queue, still no permit freed).
        lz.reset_observe();

        // Remove observed should fail (nothing observed now).
        assert!(lz.remove_observed().is_err());

        // Only after actually removing an observed item should permit be freed and add_task should complete.
        let _observed_again = lz.observe().await;
        let _removed = lz.remove_observed().unwrap();

        // Remove item_3.
        let _observed_again_2 = lz.observe().await;
        let _removed_2 = lz.remove_observed().unwrap();

        // Now add should work.
        lz.add("item4".to_string()).await;
    }

    #[tokio::test]
    async fn test_is_observed_empty() {
        let lz = Arc::new(LandingZone::new(16));

        // Initially, observed queue should be empty
        assert!(lz.is_observed_empty());

        lz.add("item1".to_string()).await;
        // Still empty because we haven't observed yet
        assert!(lz.is_observed_empty());

        lz.observe().await;
        // Now it should not be empty
        assert!(!lz.is_observed_empty());

        lz.remove_observed().unwrap();
        // After removal, should be empty again
        assert!(lz.is_observed_empty());
    }

    #[tokio::test]
    async fn test_reset_observe_returns_observed_count() {
        let lz = Arc::new(LandingZone::new(10));

        const N: usize = 5;
        for i in 0..N {
            lz.add(format!("item{}", i)).await;
        }
        for _ in 0..N {
            lz.observe().await;
        }

        // reset_observe() moves all observed items back and reports the count.
        assert_eq!(lz.reset_observe(), N);
        // Nothing observed remains; total inflight is unchanged.
        assert!(lz.is_observed_empty());
        assert_eq!(lz.len(), N);
    }

    #[tokio::test]
    async fn test_reset_observe_queue_only_returns_zero() {
        let lz = Arc::new(LandingZone::new(10));

        // Items present but never observed.
        lz.add("item1".to_string()).await;
        lz.add("item2".to_string()).await;

        assert_eq!(lz.reset_observe(), 0);
        assert_eq!(lz.len(), 2);
    }

    #[tokio::test]
    async fn test_reset_observe_counts_batches_not_records() {
        let lz = Arc::new(LandingZone::new(10));
        lz.add(vec!["r0", "r1", "r2"]).await;
        lz.add(vec!["r3", "r4", "r5", "r6"]).await;

        lz.observe().await;
        lz.observe().await;

        assert_eq!(lz.reset_observe(), 2);
        assert_eq!(lz.len(), 2);
    }

    #[tokio::test]
    async fn test_concurrent_operations() {
        let lz = Arc::new(LandingZone::new(100));

        // Spawn multiple tasks that add items
        let mut add_tasks = vec![];
        for i in 0..10 {
            let lz_clone = lz.clone();
            add_tasks.push(tokio::spawn(async move {
                lz_clone.add(format!("item{}", i)).await;
            }));
        }

        // Spawn multiple tasks that observe items
        let mut observe_tasks = vec![];
        for _ in 0..10 {
            let lz_clone = lz.clone();
            observe_tasks.push(tokio::spawn(async move {
                lz_clone.observe().await;
            }));
        }

        // Wait for all add tasks to complete
        for task in add_tasks {
            task.await.unwrap();
        }

        // Wait for all observe tasks to complete
        let mut observed_items = vec![];
        for task in observe_tasks {
            observed_items.push(task.await);
        }

        // All 10 items should have been observed
        assert_eq!(observed_items.len(), 10);
    }

    #[derive(Clone)]
    struct Batch(usize);

    impl Countable for Batch {
        fn count(&self) -> usize {
            self.0
        }
    }

    #[tokio::test]
    async fn test_total_count_sums_over_both_queues() {
        let lz = Arc::new(LandingZone::new(10));

        lz.add(Batch(3)).await;
        lz.add(Batch(2)).await;
        lz.add(Batch(1)).await;

        lz.observe().await;

        assert_eq!(lz.len(), 3);
        assert_eq!(lz.total_count(), 6);

        let empty = Arc::new(LandingZone::<Batch>::new(10));
        assert_eq!(empty.total_count(), 0);
    }

    #[tokio::test]
    async fn test_observed_count_covers_only_observed() {
        let lz = Arc::new(LandingZone::new(10));

        lz.add(Batch(3)).await;
        lz.add(Batch(2)).await;
        lz.add(Batch(1)).await;

        lz.observe().await;
        lz.observe().await;

        assert_eq!(lz.observed_count(), 5);
        assert_eq!(lz.total_count(), 6);

        lz.reset_observe();
        assert_eq!(lz.observed_count(), 0);
        assert_eq!(lz.total_count(), 6);
    }

    #[tokio::test]
    async fn test_count_through_box() {
        let lz = Arc::new(LandingZone::new(10));
        lz.add(Box::new(Batch(4))).await;
        lz.add(Box::new(Batch(1))).await;
        assert_eq!(lz.total_count(), 5);
    }

    #[tokio::test(start_paused = true)]
    async fn test_oldest_observed_at_tracks_front_of_observed_queue() {
        let lz = LandingZone::new(10);
        for value in 1..=4 {
            lz.add(value).await;
        }
        assert_eq!(lz.oldest_observed_at(), None);

        let t1 = tokio::time::Instant::now();
        lz.observe().await;
        tokio::time::advance(Duration::from_millis(100)).await;
        let t2 = tokio::time::Instant::now();
        lz.observe().await;
        tokio::time::advance(Duration::from_millis(100)).await;
        let t3 = tokio::time::Instant::now();
        lz.observe().await;
        assert_eq!(lz.oldest_observed_at(), Some(t1));

        lz.remove_observed().unwrap();
        assert_eq!(lz.oldest_observed_at(), Some(t2));

        lz.remove_observed_prefix(|value| *value == 2);
        assert_eq!(lz.oldest_observed_at(), Some(t3));

        // Re-observing after a reset starts a fresh deadline.
        assert_eq!(lz.reset_observe(), 1);
        assert_eq!(lz.oldest_observed_at(), None);
        tokio::time::advance(Duration::from_millis(100)).await;
        let t4 = tokio::time::Instant::now();
        lz.observe().await;
        assert_eq!(lz.oldest_observed_at(), Some(t4));

        lz.remove_all();
        assert_eq!(lz.oldest_observed_at(), None);
    }
}
