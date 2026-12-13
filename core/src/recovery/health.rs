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
            // Close membership BEFORE reading SQLite or observing Redis.
            // Every subscriber on this sender therefore predates both reads.
            let current = std::mem::replace(
                &mut *journal.probes.lock().expect("health probes poisoned"),
                watch::Sender::new(None),
            );
            metrics::group("health", current.receiver_count());
            // Only this registered owner may repair pending state. The lock
            // and both permits survive disconnection until repair finishes.
            let result = journal.healthy_locked().await.map(|_| ());
            current.send_replace(Some(result.clone()));
            result
        })
        .await
    }
}
