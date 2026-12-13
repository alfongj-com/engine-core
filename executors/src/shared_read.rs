//! Join an identical, already pending RPC read. A slot is private to one
//! immutable endpoint and one query. No background task, timer or result cache.
//! The last reader dropping cancels the transport even if the slot outlives it.
use futures::{
    FutureExt,
    future::{BoxFuture, WeakShared},
};
use std::sync::Mutex;

pub(crate) struct SharedRead<'a, T> {
    current: Mutex<Option<WeakShared<BoxFuture<'a, T>>>>,
}

impl<T> Default for SharedRead<'_, T> {
    fn default() -> Self {
        Self {
            current: Mutex::new(None),
        }
    }
}

impl<'a, T: Clone + Send + Sync + 'a> SharedRead<'a, T> {
    pub(crate) async fn join(&self, read: impl Future<Output = T> + Send + 'a) -> T {
        let query = {
            let mut slot = self.current.lock().expect("shared read lock poisoned");
            if let Some(ongoing) = slot.as_ref().and_then(WeakShared::upgrade)
                && ongoing.peek().is_none()
            {
                ongoing
            } else {
                let fresh = read.boxed().shared();
                *slot = fresh.downgrade();
                fresh
            }
        };
        query.await
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use futures::poll;
    use tokio::sync::oneshot;

    #[tokio::test]
    async fn last_reader_cancels_the_request_and_future_readers_start_fresh() {
        let slot = SharedRead::default();
        let (tx, rx) = oneshot::channel();
        let mut first = Box::pin(slot.join(async { rx.await.unwrap() }));
        assert!(poll!(&mut first).is_pending());
        let mut peer = Box::pin(slot.join(async { 1 }));
        assert!(poll!(&mut peer).is_pending());
        drop(first);
        assert!(!tx.is_closed());
        drop(peer);
        assert!(tx.is_closed());
        assert_eq!(slot.join(async { 2 }).await, 2);
    }

    #[tokio::test]
    async fn a_slow_reader_keeps_its_own_answer_without_publishing_it_to_newcomers() {
        let slot = SharedRead::default();
        let (tx, rx) = oneshot::channel();
        let mut leader = Box::pin(slot.join(async { rx.await.unwrap() }));
        let mut peer = Box::pin(slot.join(async { 0 }));
        assert!(poll!(&mut leader).is_pending());
        assert!(poll!(&mut peer).is_pending());
        tx.send(1).unwrap();
        assert_eq!(leader.await, 1);
        assert_eq!(slot.join(async { 2 }).await, 2);
        assert_eq!(peer.await, 1);
    }
}
