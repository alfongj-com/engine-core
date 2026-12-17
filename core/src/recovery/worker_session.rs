//! A process restart is a durable change of scheduling owner. Use the
//! existing checkpoint protocol rather than a clock or expiring heartbeat.
use super::*;
use std::num::NonZeroU64;
use twmq::generation::LeaseGeneration;

impl RecoveryJournal {
    /// Call at server startup after validation, before spawning workers.
    /// A single OS lock may supply both queues but never two generations.
    /// Inspection, reattachment, and offline reconstruction do not call this.
    pub async fn worker_session(self: &Arc<Self>) -> Result<LeaseGeneration> {
        self.run_owned(|journal| async move {
            journal
                .session
                .get_or_try_init(|| journal.begin_session())
                .await
                .cloned()
        })
        .await
    }

    async fn begin_session(&self) -> Result<LeaseGeneration> {
        let _guard = self.serial_guard("worker_session").await;
        let current = self.healthy_locked().await?;
        let deployment = uuid::Uuid::parse_str(&current.deployment)
            .map_err(|_| RecoveryError::Invalid("invalid deployment identifier"))?;
        let epoch = NonZeroU64::new(current.epoch.try_into().unwrap_or_default())
            .ok_or(RecoveryError::Invalid("invalid execution epoch"))?;
        let result = self
            .db(move |conn| {
                let tx = conn.transaction()?;
                if control(&tx)? != current {
                    return Err(RecoveryError::Storage);
                }
                let transition = advance(&tx)?;
                let serial =
                    NonZeroU64::new(transition.current.checkpoint.try_into().unwrap_or_default())
                        .ok_or(RecoveryError::Invalid("invalid worker checkpoint"))?;
                commit_transaction(tx)?;
                Ok((transition, serial))
            })
            .await;
        let (transition, serial) = self.storage_result(result).await?;
        self.mirror(transition).await?;
        Ok(LeaseGeneration::new(
            self._owner.clone(),
            deployment.as_u128(),
            epoch,
            serial,
        ))
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::recovery::{projection_tests::kill_action_at, tests::Fixture};
    use twmq::redis::AsyncCommands;

    #[tokio::test]
    #[ignore = "requires disposable Redis in TEST_REDIS_URL"]
    async fn only_one_worker_generation_per_owner_even_with_cancellation_and_concurrent_calls() {
        let f = Fixture::fresh();
        f.initialize().await;
        let j = f.open().await;
        let (notify, enter) = tokio::sync::oneshot::channel();
        let (resume, wait) = tokio::sync::oneshot::channel();
        *j.before_ack.lock().unwrap() = Some((notify, wait));
        let owner = j.clone();
        let first = tokio::spawn(async move { owner.worker_session().await });
        enter.await.unwrap();
        assert!(!first.is_finished());
        assert!(j.session.get().is_none());
        first.abort();
        assert!(first.await.is_err());
        let mut waiting = tokio::task::JoinSet::new();
        for _ in 0..32 {
            let owner = j.clone();
            waiting.spawn(async move { owner.worker_session().await });
        }
        assert!(waiting.try_join_next().is_none());
        resume.send(()).unwrap();
        while let Some(result) = waiting.join_next().await {
            result.unwrap().unwrap();
        }
        let lease = j.worker_session().await.unwrap();
        let state = RecoveryJournal::status(&f.path).unwrap();
        assert_eq!(
            (state.checkpoint, state.admissions, state.attempts),
            (1, 0, 0)
        );
        drop(j);
        assert!(matches!(
            RecoveryJournal::open(&f.path, &f.url, state.namespace).await,
            Err(RecoveryError::Locked)
        ));
        drop(lease);
        let next = f.open().await;
        next.worker_session().await.unwrap();
        assert_eq!(RecoveryJournal::status(&f.path).unwrap().checkpoint, 2);
        drop(next);
        f.cleanup(&[]).await;
    }

    #[tokio::test]
    #[ignore = "requires disposable Redis in TEST_REDIS_URL"]
    async fn post_ack_contradiction_cannot_install_an_owner() {
        let f = Fixture::fresh();
        f.initialize().await;
        let j = f.open().await;
        let (notify, enter) = tokio::sync::oneshot::channel();
        let (resume, wait) = tokio::sync::oneshot::channel();
        *j.before_ack.lock().unwrap() = Some((notify, wait));
        let owner = j.clone();
        let task = tokio::spawn(async move { owner.worker_session().await });
        enter.await.unwrap();
        let key = marker_key(&RecoveryJournal::status(&f.path).unwrap().namespace);
        let _: usize = j.redis.clone().del(key).await.unwrap();
        resume.send(()).unwrap();
        assert!(task.await.unwrap().is_err());
        assert!(j.session.get().is_none());
        assert!(j.worker_session().await.is_err());
        assert!(RecoveryJournal::status(&f.path).unwrap().halted);
        drop(j);
        f.cleanup(&[]).await;
    }

    #[tokio::test]
    #[ignore = "requires disposable Redis in TEST_REDIS_URL; subprocess SIGKILL"]
    async fn crashed_generation_can_be_repaired_but_never_returned_to_the_next_owner() {
        for point in [
            "after_authority_commit",
            "after_redis_apply",
            "before_ack",
            "after_ack",
        ] {
            let f = Fixture::fresh();
            f.initialize().await;
            kill_action_at(&f, point, "worker_session").await;
            let j = f.open().await;
            assert!(j.session.get().is_none());
            assert_eq!(RecoveryJournal::status(&f.path).unwrap().checkpoint, 1);
            j.worker_session().await.unwrap();
            assert_eq!(RecoveryJournal::status(&f.path).unwrap().checkpoint, 2);
            j.ensure_healthy().await.unwrap();
            drop(j);
            f.cleanup(&[]).await;
        }
    }
}
