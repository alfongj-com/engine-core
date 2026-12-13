//! Share one fresh observation among probes that are already waiting when a
//! journal owner takes the serial lock. There is no time-based readiness cache.
use super::*;
use tokio::sync::watch;

pub(super) type Probes = Mutex<watch::Sender<Option<Result<()>>>>;

impl RecoveryJournal {
    pub async fn ensure_healthy(self: &Arc<Self>) -> Result<()> {
        let mut observer = self
            .probes
            .lock()
            .expect("health probes poisoned")
            .subscribe();
        // Preserve lane-before-capacity ordering. Queued observers have no
        // owned work and can leave on cancellation or a peer's observation.
        let (lane, permit) = tokio::select! {
            biased;
            _ = observer.changed() => {
                return observer.borrow().clone().unwrap_or(Err(RecoveryError::Storage));
            }
            permits = async {
                let lane_wait = metrics::timer("health", "lane_wait");
                let lane = self.fairness.acquire_health().await;
                drop(lane_wait);
                let _wait = metrics::timer("health", "health_capacity_wait");
                let permit = self.health_slots.clone().acquire_owned().await
                    .map_err(|_| RecoveryError::Storage)?;
                Ok::<_, RecoveryError>((lane, permit))
            } => permits?,
        };
        self.run_owned(move |journal| async move {
            let _permit = permit;
            let _guard = journal.serial_guard_with_lane("health", lane).await;
            // A different lane may already have served this probe. An owner
            // that disappeared without publishing a result is a storage error.
            if let Some(result) = observer.borrow().clone() {
                return result;
            }
            if observer.has_changed().is_err() {
                return Err(RecoveryError::Storage);
            }
            journal.healthy_locked().await.map(|_| ())
        })
        .await
    }

    /// A mutation owner already performs the same fresh continuity check as
    /// a health-only owner. It can answer pending probes without making them
    /// compete for another turn. No probe can authorize the mutation itself.
    pub(super) async fn healthy_locked(&self) -> Result<Control> {
        self.observe_for_waiters(self.read_health()).await
    }

    /// Only wrap checks that read the current SQL control and projection,
    /// then validate the exact checkpoint, primary role and run in Redis.
    pub(super) async fn observe_for_waiters<T>(
        &self,
        check: impl std::future::Future<Output = Result<T>>,
    ) -> Result<T> {
        let observers = {
            // Close membership BEFORE reading SQLite or observing Redis.
            // Every subscriber on this sender therefore predates both reads.
            let mut probes = self.probes.lock().expect("health probes poisoned");
            let count = probes.receiver_count();
            if count == 0 {
                None
            } else {
                metrics::group("health", count);
                Some(std::mem::replace(&mut *probes, watch::Sender::new(None)))
            }
        };
        let result = check.await;
        if let Some(observers) = observers {
            observers.send_replace(Some(result.as_ref().map(|_| ()).map_err(Clone::clone)));
        }
        result
    }
}
