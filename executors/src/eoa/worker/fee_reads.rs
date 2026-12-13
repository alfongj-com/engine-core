//! A preparation batch shares only requests *in flight* to the same provider.
//! Each caller still applies its own fee ceilings, simulates its own envelope,
//! and passes its own signing and broadcast gates. No timer or cross-batch cache.
use super::error::EoaExecutorWorkerError;
use crate::shared_read::SharedRead;

type Read<'a, T> = SharedRead<'a, Result<T, EoaExecutorWorkerError>>;

#[derive(Default)]
pub(super) struct FeeReads<'a> {
    pub dynamic: Read<'a, Option<(u128, u128)>>,
    pub legacy: Read<'a, u128>,
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::sync::atomic::{AtomicUsize, Ordering};

    #[tokio::test]
    async fn only_overlapping_reads_share_work_and_errors_expire_immediately() {
        let calls = AtomicUsize::new(0);
        let gate = tokio::sync::Semaphore::new(0);
        let scope = FeeReads::default();
        for round in 0..3 {
            let queries = (0..32).map(|_| {
                let (calls, gate) = (&calls, &gate);
                scope.legacy.join(async move {
                    calls.fetch_add(1, Ordering::SeqCst);
                    gate.acquire().await.unwrap().forget();
                    if round == 1 {
                        return Err(EoaExecutorWorkerError::InternalError {
                            message: "transient".into(),
                        });
                    }
                    Ok(round)
                })
            });
            // Hold the simulated transport until all readers have joined.
            let mut queries = queries.map(Box::pin).collect::<Vec<_>>();
            for query in &mut queries {
                assert!(futures::poll!(query.as_mut()).is_pending());
            }
            assert_eq!(calls.load(Ordering::SeqCst), round as usize + 1);
            gate.add_permits(1);
            for result in futures::future::join_all(queries).await {
                assert_eq!(result.ok(), (round != 1).then_some(round));
            }
            assert_eq!(calls.load(Ordering::SeqCst), round as usize + 1);
        }
    }

    #[tokio::test]
    async fn dropping_the_first_reader_does_not_cancel_a_peer() {
        let scope = FeeReads::default();
        let (tx, rx) = tokio::sync::oneshot::channel();
        let mut first = Box::pin(scope.dynamic.join(async move { Ok(rx.await.unwrap()) }));
        assert!(futures::poll!(&mut first).is_pending());
        let mut next = Box::pin(scope.dynamic.join(async { panic!("duplicate RPC") }));
        assert!(futures::poll!(&mut next).is_pending());
        drop(first);
        tx.send(Some((100, 2))).unwrap();
        assert_eq!(next.await.unwrap(), Some((100, 2)));
        assert_eq!(scope.dynamic.join(async { Ok(None) }).await.unwrap(), None);
    }
}
