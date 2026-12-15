//! Queue safety regressions using explicit transitions, not sleeps or live RPCs.
use super::*;
use serde::{Deserialize, Serialize};

#[derive(Debug, Serialize, Deserialize)]
pub(crate) struct TestError;
impl From<TwmqError> for TestError {
    fn from(_: TwmqError) -> Self {
        Self
    }
}
impl UserCancellable for TestError {
    fn user_cancelled() -> Self {
        Self
    }
}
pub(crate) struct Handler {
    pub counter: String,
}
impl DurableExecution for Handler {
    type Output = u64;
    type ErrorData = TestError;
    type JobData = u64;
    async fn process(&self, job: &BorrowedJob<u64>) -> JobResult<u64, TestError> {
        Ok(*job.data())
    }
    async fn on_success(
        &self,
        _: &BorrowedJob<u64>,
        _: SuccessHookData<'_, u64>,
        tx: &mut TransactionContext<'_>,
    ) {
        tx.pipeline().incr(&self.counter, 1);
    }
}
pub(crate) fn redis_url() -> String {
    std::env::var("TEST_REDIS_URL").expect("set TEST_REDIS_URL to a disposable Redis")
}
pub(crate) async fn queue() -> Arc<Queue<Handler>> {
    let name = format!("lease-regression:{}", nanoid::nanoid!());
    Arc::new(
        Queue::new(
            &redis_url(),
            &name,
            Some(QueueOptions {
                idempotency_mode: IdempotencyMode::Active,
                ..Default::default()
            }),
            Handler {
                counter: format!("twmq:{name}:hook-count"),
            },
        )
        .await
        .unwrap(),
    )
}
pub(crate) async fn cleanup(conn: &mut ConnectionManager, prefix: &str) {
    let keys: Vec<String> = redis::cmd("KEYS")
        .arg(format!("{prefix}:*"))
        .query_async(conn)
        .await
        .unwrap();
    if !keys.is_empty() {
        let _: usize = conn.del(keys).await.unwrap();
    }
}

#[test]
fn all_delays_round_up_without_changing_the_score_unit() {
    use deadline::{delay_millis, score};
    let base = Duration::from_micros(1_800_000_000_123_456);
    let due = |delay| score(delay_millis(base, delay));
    assert_eq!(score(base.as_millis()), "1800000000.123");
    assert_eq!(due(Duration::from_nanos(1)), "1800000000.124");
    assert_eq!(due(Duration::from_millis(400)), "1800000000.524");
    assert_eq!(due(Duration::from_micros(876_544)), "1800000001.000");
    assert_eq!(due(Duration::from_micros(876_545)), "1800000001.001");
    assert_eq!(due(Duration::ZERO), "1800000000.124");
    assert_eq!(due(Duration::from_millis(1_400)), "1800000001.524");
    assert_eq!(due(Duration::from_secs(10)), "1800000010.124");
    let edge = Duration::from_secs(1u64 << 43);
    assert!(delay_score(edge - Duration::from_millis(2), Duration::from_millis(1)).is_ok());
    assert!(delay_score(edge - Duration::from_millis(1), Duration::from_millis(1)).is_err());
    assert!(delay_score(Duration::MAX, Duration::MAX).is_err());
}

#[tokio::test]
#[ignore = "requires disposable Redis in TEST_REDIS_URL"]
async fn mixed_delay_scores_promote_at_the_deadline_without_reusing_authority() {
    let queue = queue().await;
    let mut conn = queue.redis.clone();
    // Install legacy and fractional scores in the same queue. Advance only
    // this consumer's clock, independently of the Redis lease expiration.
    let start = Duration::from_secs(1_800_000_000);
    for id in ["legacy", "short", "cancelled"] {
        queue.push(JobOptions::new(7).with_id(id)).await.unwrap();
    }
    let jobs = queue.pop_batch_at(3, start).await.unwrap();
    for job in &jobs {
        let delay = if job.id() == "legacy" {
            Duration::from_secs(1)
        } else {
            Duration::from_millis(400)
        };
        if job.id() == "cancelled" {
            queue.cancel_job(job.id()).await.unwrap();
        }
        queue
            .complete_job(
                job,
                Err(JobError::Nack {
                    error: TestError,
                    delay: Some(delay),
                    position: RequeuePosition::Last,
                }),
            )
            .await
            .unwrap();
        let score = if job.id() == "legacy" {
            "1800000001"
        } else {
            "1800000000.417"
        };
        let _: () = conn
            .zadd(queue.delayed_zset_name(), job.id(), score)
            .await
            .unwrap();
    }
    assert_eq!(queue.count(JobStatus::Delayed).await.unwrap(), 3);
    let before = start + Duration::from_micros(416_999);
    assert!(queue.pop_batch_at(3, before).await.unwrap().is_empty());
    assert_eq!(queue.count(JobStatus::Failed).await.unwrap(), 1);
    assert_eq!(queue.count(JobStatus::Delayed).await.unwrap(), 2);
    let at = start + Duration::from_millis(417);
    let mut due = queue.pop_batch_at(3, at).await.unwrap();
    assert_eq!(due.len(), 1);
    let current = due.pop().unwrap();
    assert_eq!(current.id(), "short");
    assert_eq!(current.job.processed_at, Some(start.as_secs()));
    let processed: u64 = conn
        .hget(queue.job_meta_hash_name("short"), "processed_at")
        .await
        .unwrap();
    assert_eq!(processed, start.as_secs());
    let stale = jobs.iter().find(|job| job.id() == "short").unwrap();
    assert_ne!(current.lease_token, stale.lease_token);
    queue.complete_job(stale, Ok(7)).await.unwrap();
    assert_eq!(queue.count(JobStatus::Active).await.unwrap(), 1);
    queue.complete_job(&current, Ok(7)).await.unwrap();
    let legacy = queue
        .pop_batch_at(3, start + Duration::from_secs(1))
        .await
        .unwrap();
    assert_eq!(legacy.len(), 1);
    assert_eq!(legacy[0].id(), "legacy");
    queue.complete_job(&legacy[0], Ok(7)).await.unwrap();
    assert_eq!(queue.count(JobStatus::Delayed).await.unwrap(), 0);
    assert_eq!(queue.count(JobStatus::Success).await.unwrap(), 2);
    assert_eq!(conn.get::<_, u64>(&queue.handler.counter).await.unwrap(), 2);
    cleanup(&mut conn, &format!("twmq:{}", queue.name())).await;
}

#[tokio::test]
#[ignore = "requires disposable Redis in TEST_REDIS_URL"]
async fn pruning_preserves_delayed_reused_id_and_deletes_finished_jobs() {
    for success in [true, false] {
        let mut queue = queue().await;
        let options = &mut Arc::get_mut(&mut queue).unwrap().options;
        options.max_success = 1;
        options.max_failed = 1;
        queue
            .push(JobOptions::new(1).with_id("reused"))
            .await
            .unwrap();
        let old = queue.pop_batch_jobs(1).await.unwrap().pop().unwrap();
        let outcome = || {
            if success {
                Ok(1)
            } else {
                Err(JobError::Fail(TestError))
            }
        };
        queue.complete_job(&old, outcome()).await.unwrap();
        queue
            .push(
                JobOptions::new(2)
                    .with_id("reused")
                    .with_delay(crate::job::DelayOptions {
                        delay: Duration::from_secs(600),
                        position: RequeuePosition::Last,
                    }),
            )
            .await
            .unwrap();
        queue
            .push(JobOptions::new(3).with_id("trigger-prune"))
            .await
            .unwrap();
        let trigger = queue.pop_batch_jobs(1).await.unwrap().pop().unwrap();
        assert_eq!(trigger.id(), "trigger-prune");
        queue.complete_job(&trigger, outcome()).await.unwrap();
        assert_eq!(queue.get_job("reused").await.unwrap().unwrap().data, 2);
        let mut conn = queue.redis.clone();
        assert!(
            conn.exists::<_, bool>(queue.job_meta_hash_name("reused"))
                .await
                .unwrap()
        );
        assert!(
            conn.sismember::<_, _, bool>(queue.dedupe_set_name(), "reused")
                .await
                .unwrap()
        );
        assert_eq!(queue.count(JobStatus::Delayed).await.unwrap(), 1);
        // Advance only this test-owned delay; do not rely on wall-clock sleeps.
        let _: () = conn
            .zadd(queue.delayed_zset_name(), "reused", 0)
            .await
            .unwrap();
        let current = queue.pop_batch_jobs(1).await.unwrap().pop().unwrap();
        assert_eq!(*current.data(), 2);
        queue.complete_job(&current, outcome()).await.unwrap();
        assert!(queue.get_job("trigger-prune").await.unwrap().is_none());
        assert!(
            !conn
                .exists::<_, bool>(queue.job_meta_hash_name("trigger-prune"))
                .await
                .unwrap()
        );
        cleanup(&mut conn, &format!("twmq:{}", queue.name())).await;
    }
}

#[tokio::test]
#[ignore = "requires disposable Redis in TEST_REDIS_URL"]
async fn cancellation_of_reused_id_is_not_overruled_by_historical_success() {
    for nack in [false, true] {
        let queue = queue().await;
        queue
            .push(JobOptions::new(1).with_id("reused"))
            .await
            .unwrap();
        let old = queue.pop_batch_jobs(1).await.unwrap().pop().unwrap();
        queue.complete_job(&old, Ok(1)).await.unwrap();
        queue
            .push(JobOptions::new(2).with_id("reused"))
            .await
            .unwrap();
        let current = queue.pop_batch_jobs(1).await.unwrap().pop().unwrap();
        queue.cancel_job(current.id()).await.unwrap();
        // A live owner is still allowed to finish. Cancellation must remain
        // pending, even though the success list contains an older generation.
        assert!(queue.pop_batch_jobs(1).await.unwrap().is_empty());
        assert_eq!(queue.count(JobStatus::Active).await.unwrap(), 1);
        let mut conn = queue.redis.clone();
        assert!(
            conn.sismember::<_, _, bool>(queue.pending_cancellation_set_name(), "reused")
                .await
                .unwrap()
        );
        if nack {
            queue
                .complete_job(
                    &current,
                    Err(JobError::Nack {
                        error: TestError,
                        delay: Some(Duration::from_secs(600)),
                        position: RequeuePosition::Last,
                    }),
                )
                .await
                .unwrap();
        } else {
            let _: () = conn
                .del(queue.lease_key_name(current.id(), &current.lease_token))
                .await
                .unwrap();
        }
        assert!(queue.pop_batch_jobs(1).await.unwrap().is_empty());
        assert_eq!(queue.count(JobStatus::Active).await.unwrap(), 0);
        assert_eq!(queue.count(JobStatus::Pending).await.unwrap(), 0);
        assert_eq!(queue.count(JobStatus::Delayed).await.unwrap(), 0);
        assert_eq!(queue.count(JobStatus::Failed).await.unwrap(), 1);
        assert!(
            !conn
                .sismember::<_, _, bool>(queue.pending_cancellation_set_name(), "reused")
                .await
                .unwrap()
        );
        // The expired/nacked owner's late ack cannot run its success hook.
        queue.complete_job(&current, Ok(2)).await.unwrap();
        assert_eq!(conn.get::<_, u64>(&queue.handler.counter).await.unwrap(), 1);
        cleanup(&mut conn, &format!("twmq:{}", queue.name())).await;
    }
}

#[tokio::test]
#[ignore = "requires disposable Redis in TEST_REDIS_URL"]
async fn cancelled_expired_job_is_not_reborrowed_in_the_same_batch() {
    let queue = queue().await;
    queue
        .push(JobOptions::new(7).with_id("cancel-me"))
        .await
        .unwrap();
    let borrowed = queue.pop_batch_jobs(1).await.unwrap().pop().unwrap();
    assert!(matches!(
        queue.cancel_job(borrowed.id()).await.unwrap(),
        CancelResult::CancellationPending
    ));
    let _: () = queue
        .redis
        .clone()
        .del(queue.lease_key_name(borrowed.id(), &borrowed.lease_token))
        .await
        .unwrap();
    assert!(queue.pop_batch_jobs(1).await.unwrap().is_empty());
    assert_eq!(queue.count(JobStatus::Pending).await.unwrap(), 0);
    assert_eq!(queue.count(JobStatus::Active).await.unwrap(), 0);
    assert_eq!(queue.count(JobStatus::Failed).await.unwrap(), 1);
    cleanup(&mut queue.redis.clone(), &format!("twmq:{}", queue.name())).await;
}

#[tokio::test]
#[ignore = "requires disposable Redis in TEST_REDIS_URL"]
async fn old_completion_cannot_ack_a_reborrowed_job_or_commit_hooks() {
    let queue = queue().await;
    queue
        .push(JobOptions::new(7).with_id("reuse"))
        .await
        .unwrap();
    let old = queue.pop_batch_jobs(1).await.unwrap().pop().unwrap();
    let _: () = queue
        .redis
        .clone()
        .del(queue.lease_key_name(old.id(), &old.lease_token))
        .await
        .unwrap();
    let current = queue.pop_batch_jobs(1).await.unwrap().pop().unwrap();
    assert_ne!(old.lease_token, current.lease_token);
    queue.complete_job(&old, Ok(9)).await.unwrap();
    assert_eq!(queue.count(JobStatus::Active).await.unwrap(), 1);
    assert_eq!(queue.count(JobStatus::Success).await.unwrap(), 0);
    assert_eq!(
        queue
            .redis
            .clone()
            .get::<_, Option<u64>>(&queue.handler.counter)
            .await
            .unwrap(),
        None
    );
    queue.complete_job(&current, Ok(7)).await.unwrap();
    assert_eq!(queue.count(JobStatus::Success).await.unwrap(), 1);
    assert_eq!(
        queue
            .redis
            .clone()
            .get::<_, u64>(&queue.handler.counter)
            .await
            .unwrap(),
        1
    );
    cleanup(&mut queue.redis.clone(), &format!("twmq:{}", queue.name())).await;
}

#[tokio::test]
#[ignore = "requires disposable Redis in TEST_REDIS_URL"]
async fn concurrent_acknowledgements_commit_one_outcome_and_one_hook() {
    let queue = queue().await;
    queue.push(JobOptions::new(7)).await.unwrap();
    let borrowed = queue.pop_batch_jobs(1).await.unwrap().pop().unwrap();
    let acknowledgements = (0..32).map(|_| queue.complete_job(&borrowed, Ok(7)));
    for result in futures::future::join_all(acknowledgements).await {
        result.unwrap();
    }
    assert_eq!(queue.count(JobStatus::Success).await.unwrap(), 1);
    assert_eq!(queue.count(JobStatus::Active).await.unwrap(), 0);
    assert_eq!(
        queue
            .redis
            .clone()
            .get::<_, u64>(&queue.handler.counter)
            .await
            .unwrap(),
        1
    );
    cleanup(&mut queue.redis.clone(), &format!("twmq:{}", queue.name())).await;
}

#[tokio::test]
#[ignore = "requires disposable Redis in TEST_REDIS_URL"]
async fn cancellation_after_nack_removes_delayed_work() {
    let queue = queue().await;
    queue.push(JobOptions::new(7)).await.unwrap();
    let borrowed = queue.pop_batch_jobs(1).await.unwrap().pop().unwrap();
    queue.cancel_job(borrowed.id()).await.unwrap();
    queue
        .complete_job(
            &borrowed,
            Err(JobError::Nack {
                error: TestError,
                delay: Some(Duration::from_secs(60)),
                position: RequeuePosition::Last,
            }),
        )
        .await
        .unwrap();
    assert!(queue.pop_batch_jobs(1).await.unwrap().is_empty());
    assert_eq!(queue.count(JobStatus::Delayed).await.unwrap(), 0);
    assert_eq!(queue.count(JobStatus::Failed).await.unwrap(), 1);
    cleanup(&mut queue.redis.clone(), &format!("twmq:{}", queue.name())).await;
}

#[tokio::test]
#[ignore = "requires disposable Redis in TEST_REDIS_URL"]
async fn malformed_hook_never_writes_its_prefix() {
    let queue = queue().await;
    let invalid = format!("twmq:{}:wrong-type", queue.name());
    let effects = format!("twmq:{}:effects", queue.name());
    let mut observer = queue.redis.clone();
    let _: () = observer.set(&invalid, "string").await.unwrap();
    let mut pipeline = redis::pipe();
    pipeline.incr(&effects, 1).hset(&invalid, "field", "value");
    assert!(transaction::notify(&observer, &pipeline).await.is_err());
    assert!(!observer.exists::<_, bool>(&effects).await.unwrap());
    cleanup(&mut observer, &format!("twmq:{}", queue.name())).await;
}

#[tokio::test]
#[ignore = "requires disposable Redis in TEST_REDIS_URL"]
async fn completed_permits_refill_backlog_without_waiting_for_poll_timer() {
    let name = format!("refill:{}", nanoid::nanoid!());
    let queue = Arc::new(
        Queue::new(
            &redis_url(),
            &name,
            Some(QueueOptions {
                local_concurrency: 2,
                polling_interval: Duration::from_secs(3600),
                ..Default::default()
            }),
            Handler {
                counter: format!("twmq:{name}:hook-count"),
            },
        )
        .await
        .unwrap(),
    );
    for id in 0..20 {
        queue.push(JobOptions::new(id)).await.unwrap();
    }
    let worker = queue.work();
    tokio::time::timeout(Duration::from_secs(5), async {
        while queue.count(JobStatus::Success).await.unwrap() != 20 {
            tokio::task::yield_now().await;
        }
    })
    .await
    .expect("backlog must refill on completion, before the next hourly poll");
    tokio::time::sleep(Duration::from_millis(50)).await;
    assert!(
        queue.poll_count.load(std::sync::atomic::Ordering::Relaxed) <= 21,
        "a drained backlog must stop waking the worker"
    );
    assert_eq!(
        queue
            .redis
            .clone()
            .get::<_, u64>(&queue.handler.counter)
            .await
            .unwrap(),
        20
    );
    tokio::time::timeout(Duration::from_secs(2), worker.shutdown())
        .await
        .unwrap()
        .unwrap();
    cleanup(&mut queue.redis.clone(), &format!("twmq:{name}")).await;
}

#[tokio::test]
#[ignore = "requires disposable Redis in TEST_REDIS_URL"]
async fn empty_worker_does_not_spin_and_shutdown_does_not_wait_for_poll() {
    let name = format!("idle:{}", nanoid::nanoid!());
    let queue = Arc::new(
        Queue::new(
            &redis_url(),
            &name,
            Some(QueueOptions {
                polling_interval: Duration::from_secs(3600),
                ..Default::default()
            }),
            Handler {
                counter: format!("twmq:{name}:hook-count"),
            },
        )
        .await
        .unwrap(),
    );
    let worker = queue.work();
    tokio::time::timeout(Duration::from_secs(2), async {
        while queue.poll_count.load(std::sync::atomic::Ordering::Relaxed) == 0 {
            tokio::task::yield_now().await;
        }
    })
    .await
    .unwrap();
    // Observation window for absence of activity, not synchronization with a job.
    tokio::time::sleep(Duration::from_millis(50)).await;
    assert_eq!(
        queue.poll_count.load(std::sync::atomic::Ordering::Relaxed),
        1
    );
    tokio::time::timeout(Duration::from_secs(2), worker.shutdown())
        .await
        .unwrap()
        .unwrap();
    cleanup(&mut queue.redis.clone(), &format!("twmq:{name}")).await;
}

pub(crate) struct Gate {
    pub current: std::sync::atomic::AtomicUsize,
    pub peak: std::sync::atomic::AtomicUsize,
    pub started: std::sync::atomic::AtomicUsize,
    pub releases: tokio::sync::Semaphore,
}
impl Gate {
    pub fn new() -> Arc<Self> {
        Arc::new(Self {
            current: 0.into(),
            peak: 0.into(),
            started: 0.into(),
            releases: tokio::sync::Semaphore::new(0),
        })
    }
    pub async fn wait_for_started(&self, count: usize) {
        tokio::time::timeout(Duration::from_secs(5), async {
            while self.started.load(std::sync::atomic::Ordering::SeqCst) < count {
                tokio::task::yield_now().await;
            }
        })
        .await
        .expect("worker should refill after a permit is released");
    }
}
pub(crate) struct GatedHandler {
    pub gate: Arc<Gate>,
}
impl DurableExecution for GatedHandler {
    type Output = u64;
    type ErrorData = TestError;
    type JobData = u64;
    async fn process(&self, job: &BorrowedJob<u64>) -> JobResult<u64, TestError> {
        use std::sync::atomic::Ordering::SeqCst;
        let current = self.gate.current.fetch_add(1, SeqCst) + 1;
        self.gate.peak.fetch_max(current, SeqCst);
        self.gate.started.fetch_add(1, SeqCst);
        self.gate.releases.acquire().await.unwrap().forget();
        self.gate.current.fetch_sub(1, SeqCst);
        Ok(*job.data())
    }
}

#[tokio::test]
#[ignore = "requires disposable Redis in TEST_REDIS_URL"]
async fn immediate_refill_preserves_configured_concurrency() {
    let name = format!("bounded-refill:{}", nanoid::nanoid!());
    let gate = Gate::new();
    let queue = Arc::new(
        Queue::new(
            &redis_url(),
            &name,
            Some(QueueOptions {
                local_concurrency: 2,
                polling_interval: Duration::from_secs(3600),
                ..Default::default()
            }),
            GatedHandler { gate: gate.clone() },
        )
        .await
        .unwrap(),
    );
    for id in 0..8 {
        queue.push(JobOptions::new(id)).await.unwrap();
    }
    let worker = queue.work();
    gate.wait_for_started(2).await;
    gate.releases.add_permits(2);
    gate.wait_for_started(4).await;
    assert_eq!(gate.current.load(std::sync::atomic::Ordering::SeqCst), 2);
    gate.releases.add_permits(8);
    gate.wait_for_started(8).await;
    tokio::time::timeout(Duration::from_secs(2), worker.shutdown())
        .await
        .unwrap()
        .unwrap();
    assert_eq!(gate.peak.load(std::sync::atomic::Ordering::SeqCst), 2);
    assert_eq!(queue.count(JobStatus::Success).await.unwrap(), 8);
    cleanup(&mut queue.redis.clone(), &format!("twmq:{name}")).await;
}

async fn retained_terminal_history(first_success: bool, last_success: bool) {
    let mut queue = queue().await;
    let options = &mut Arc::get_mut(&mut queue).unwrap().options;
    options.max_success = 1;
    options.max_failed = 1;
    let outcomes = [("reused", 1, first_success), ("reused", 2, last_success)];
    for (id, payload, success) in outcomes {
        queue
            .push(JobOptions::new(payload).with_id(id))
            .await
            .unwrap();
        let job = queue.pop_batch_jobs(1).await.unwrap().pop().unwrap();
        queue
            .complete_job(
                &job,
                if success {
                    Ok(payload)
                } else {
                    Err(JobError::Fail(TestError))
                },
            )
            .await
            .unwrap();
    }
    let mut conn = queue.redis.clone();
    assert_eq!(
        queue
            .get_job("reused")
            .await
            .unwrap()
            .expect("retained newest entry must keep shared data")
            .data,
        2
    );
    let retained_meta: std::collections::HashMap<String, String> = conn
        .hgetall(queue.job_meta_hash_name("reused"))
        .await
        .unwrap();
    assert!(retained_meta.contains_key("finished_at"));
    if first_success != last_success {
        // Remove the first generation's reference from the OTHER terminal list.
        queue
            .push(JobOptions::new(3).with_id("prune-old-kind"))
            .await
            .unwrap();
        let job = queue.pop_batch_jobs(1).await.unwrap().pop().unwrap();
        queue
            .complete_job(
                &job,
                if first_success {
                    Ok(3)
                } else {
                    Err(JobError::Fail(TestError))
                },
            )
            .await
            .unwrap();
        assert_eq!(
            queue
                .get_job("reused")
                .await
                .unwrap()
                .expect("other terminal list still retains this ID")
                .data,
            2
        );
        assert_eq!(
            conn.hgetall::<_, std::collections::HashMap<String, String>>(
                queue.job_meta_hash_name("reused")
            )
            .await
            .unwrap(),
            retained_meta
        );
    }
    // Once the newest reference also falls outside retention, delete its records.
    queue
        .push(JobOptions::new(4).with_id("prune-final-reference"))
        .await
        .unwrap();
    let job = queue.pop_batch_jobs(1).await.unwrap().pop().unwrap();
    queue
        .complete_job(
            &job,
            if last_success {
                Ok(4)
            } else {
                Err(JobError::Fail(TestError))
            },
        )
        .await
        .unwrap();
    assert!(queue.get_job("reused").await.unwrap().is_none());
    assert!(
        !conn
            .exists::<_, bool>(queue.job_meta_hash_name("reused"))
            .await
            .unwrap()
    );
    assert!(
        !conn
            .hexists::<_, _, bool>(queue.job_result_hash_name(), "reused")
            .await
            .unwrap()
    );
    assert!(
        !conn
            .exists::<_, bool>(queue.job_errors_list_name("reused"))
            .await
            .unwrap()
    );
    cleanup(&mut conn, &format!("twmq:{}", queue.name())).await;
}

#[tokio::test]
#[ignore = "requires disposable Redis in TEST_REDIS_URL"]
async fn same_kind_terminal_history_retains_reused_id_until_last_reference() {
    retained_terminal_history(true, true).await;
    retained_terminal_history(false, false).await;
}

#[tokio::test]
#[ignore = "requires disposable Redis in TEST_REDIS_URL"]
async fn cross_kind_terminal_history_retains_reused_id_until_last_reference() {
    retained_terminal_history(true, false).await;
    retained_terminal_history(false, true).await;
}

#[tokio::test]
#[ignore = "requires disposable Redis in TEST_REDIS_URL"]
async fn zero_terminal_retention_removes_index_and_records() {
    for success in [true, false] {
        let mut queue = queue().await;
        let options = &mut Arc::get_mut(&mut queue).unwrap().options;
        options.max_success = 0;
        options.max_failed = 0;
        queue
            .push(JobOptions::new(1).with_id("zero-retention"))
            .await
            .unwrap();
        let job = queue.pop_batch_jobs(1).await.unwrap().pop().unwrap();
        queue
            .complete_job(
                &job,
                if success {
                    Ok(1)
                } else {
                    Err(JobError::Fail(TestError))
                },
            )
            .await
            .unwrap();
        let mut conn = queue.redis.clone();
        assert_eq!(
            conn.llen::<_, usize>(queue.success_list_name())
                .await
                .unwrap(),
            0
        );
        assert_eq!(
            conn.llen::<_, usize>(queue.failed_list_name())
                .await
                .unwrap(),
            0
        );
        assert!(queue.get_job("zero-retention").await.unwrap().is_none());
        cleanup(&mut conn, &format!("twmq:{}", queue.name())).await;
    }
}

#[tokio::test]
#[ignore = "requires disposable Redis in TEST_REDIS_URL"]
async fn pruning_final_reference_clears_deferred_cancellation() {
    for success in [true, false] {
        let mut queue = queue().await;
        let options = &mut Arc::get_mut(&mut queue).unwrap().options;
        options.max_success = 0;
        options.max_failed = 0;
        queue
            .push(JobOptions::new(1).with_id("cancel-then-prune"))
            .await
            .unwrap();
        let job = queue.pop_batch_jobs(1).await.unwrap().pop().unwrap();
        queue.cancel_job(job.id()).await.unwrap();
        queue
            .complete_job(
                &job,
                if success {
                    Ok(1)
                } else {
                    Err(JobError::Fail(TestError))
                },
            )
            .await
            .unwrap();
        let mut conn = queue.redis.clone();
        assert!(
            !conn
                .sismember::<_, _, bool>(queue.pending_cancellation_set_name(), job.id())
                .await
                .unwrap(),
            "pruned terminal record must not leave an orphan cancellation"
        );
        assert!(queue.pop_batch_jobs(1).await.unwrap().is_empty());
        assert_eq!(
            conn.llen::<_, usize>(queue.failed_list_name())
                .await
                .unwrap(),
            0
        );
        assert!(
            !conn
                .exists::<_, bool>(queue.job_meta_hash_name(job.id()))
                .await
                .unwrap()
        );
        assert!(queue.get_job(job.id()).await.unwrap().is_none());
        cleanup(&mut conn, &format!("twmq:{}", queue.name())).await;
    }
}

#[tokio::test]
#[ignore = "requires disposable Redis in TEST_REDIS_URL"]
async fn renamed_queue_matches_fresh_queue_key_names() {
    let mut renamed = queue().await;
    let new_name = format!("{}_renamed", renamed.name());
    Arc::get_mut(&mut renamed).unwrap().name = new_name.clone();

    let fresh = Queue::new(
        &redis_url(),
        &new_name,
        None,
        Handler {
            counter: format!("twmq:{new_name}:hook-count"),
        },
    )
    .await
    .unwrap();

    assert_eq!(renamed.pending_list_name(), fresh.pending_list_name());
    assert_eq!(renamed.active_hash_name(), fresh.active_hash_name());
    assert_eq!(renamed.delayed_zset_name(), fresh.delayed_zset_name());
    assert_eq!(renamed.success_list_name(), fresh.success_list_name());
    assert_eq!(renamed.failed_list_name(), fresh.failed_list_name());
    assert_eq!(renamed.job_data_hash_name(), fresh.job_data_hash_name());
    assert_eq!(renamed.job_result_hash_name(), fresh.job_result_hash_name());
    assert_eq!(renamed.dedupe_set_name(), fresh.dedupe_set_name());
    assert_eq!(
        renamed.pending_cancellation_set_name(),
        fresh.pending_cancellation_set_name()
    );

    renamed
        .push(JobOptions::new(7).with_id("j1"))
        .await
        .unwrap();
    let mut conn = renamed.redis.clone();
    let pending: Vec<String> = conn.lrange(fresh.pending_list_name(), 0, -1).await.unwrap();
    assert_eq!(pending, vec!["j1"]);
    cleanup(&mut conn, &format!("twmq:{new_name}")).await;
}

#[tokio::test]
#[ignore = "requires disposable Redis in TEST_REDIS_URL"]
async fn zero_second_lease_rejects_pop_without_removing_pending_jobs() {
    let mut queue = queue().await;
    Arc::get_mut(&mut queue).unwrap().options.lease_duration = Duration::ZERO;
    queue.push(JobOptions::new(1).with_id("j1")).await.unwrap();
    queue.push(JobOptions::new(2).with_id("j2")).await.unwrap();

    assert!(queue.pop_batch_jobs(2).await.is_err());

    // Also verify the Lua script itself rejects lease_seconds < 1 before mutating pending.
    let keys = queue.keys();
    let lua_err: RedisResult<redis::Value> = POP_BATCH_SCRIPT
        .key(&queue.name)
        .key(&keys.delayed_zset)
        .key(&keys.pending_list)
        .key(&keys.active_hash)
        .key(&keys.job_data_hash)
        .key(&keys.pending_cancellation_set)
        .key(&keys.failed_list)
        .key(&keys.success_list)
        .arg(1_u64)
        .arg("pop-id")
        .arg(2_usize)
        .arg(0_u64)
        .invoke_async(&mut queue.redis.clone())
        .await;
    assert!(lua_err.is_err());

    let mut conn = queue.redis.clone();
    let pending: Vec<String> = conn.lrange(queue.pending_list_name(), 0, -1).await.unwrap();
    assert_eq!(pending, vec!["j1", "j2"]);
    assert_eq!(
        conn.hlen::<_, usize>(queue.active_hash_name())
            .await
            .unwrap(),
        0
    );
    cleanup(&mut conn, &format!("twmq:{}", queue.name())).await;
}

#[tokio::test]
#[ignore = "requires disposable Redis in TEST_REDIS_URL"]
async fn expired_drain_owner_cannot_requeue_a_successors_work() {
    struct Drain(String);
    impl DurableExecution for Drain {
        type Output = ();
        type ErrorData = TestError;
        type JobData = ();
        async fn process(&self, _: &BorrowedJob<()>) -> JobResult<(), TestError> {
            Ok(())
        }
        fn drain_zset(&self, _: &()) -> Option<String> {
            Some(self.0.clone())
        }
    }
    let name = format!("drain-{}", nanoid::nanoid!());
    let pending = format!("twmq:{name}:work");
    let queue = Queue::new(
        &redis_url(),
        &name,
        Some(QueueOptions {
            idempotency_mode: IdempotencyMode::Active,
            ..Default::default()
        }),
        Drain(pending.clone()),
    )
    .await
    .unwrap();
    let queue = Arc::new(queue);
    let mut conn = queue.redis.clone();
    queue
        .push(JobOptions::new(()).with_id("wallet"))
        .await
        .unwrap();
    let stale = queue.pop_batch_jobs(1).await.unwrap().pop().unwrap();
    let _: () = conn
        .del(queue.lease_key_name(stale.id(), &stale.lease_token))
        .await
        .unwrap();
    let current = queue.pop_batch_jobs(1).await.unwrap().pop().unwrap();
    let _: () = conn.zadd(&pending, "arrival", 1).await.unwrap();
    queue.complete_job(&stale, Ok(())).await.unwrap();
    assert_eq!(queue.count(JobStatus::Pending).await.unwrap(), 0);
    assert_eq!(queue.count(JobStatus::Active).await.unwrap(), 1);
    queue.complete_job(&current, Ok(())).await.unwrap();
    queue.complete_job(&current, Ok(())).await.unwrap();
    assert_eq!(queue.count(JobStatus::Pending).await.unwrap(), 1);
    assert_eq!(queue.count(JobStatus::Active).await.unwrap(), 0);
    assert_eq!(queue.count(JobStatus::Success).await.unwrap(), 0);
    cleanup(&mut conn, &format!("twmq:{name}")).await;
}

struct Producer(Arc<Queue<Handler>>);

impl DurableExecution for Producer {
    type JobData = u64;
    type Output = u64;
    type ErrorData = TestError;

    async fn process(&self, job: &BorrowedJob<u64>) -> JobResult<u64, TestError> {
        Ok(*job.data())
    }

    async fn on_success(
        &self,
        source: &BorrowedJob<u64>,
        _: SuccessHookData<'_, u64>,
        tx: &mut TransactionContext<'_>,
    ) {
        let mut next = self.0.clone().job(*source.data()).with_id("destination");
        if source.data().is_multiple_of(2) {
            next = next.with_delay(crate::job::DelayOptions {
                delay: Duration::from_secs(600),
                position: RequeuePosition::First,
            });
        }
        tx.queue_job(next).unwrap();
    }
}

#[tokio::test]
#[ignore = "requires disposable Redis in TEST_REDIS_URL"]
async fn hook_and_direct_admission_share_one_immutable_target_job() {
    for mode in [IdempotencyMode::Permanent, IdempotencyMode::Active] {
        let mut target = queue().await;
        Arc::get_mut(&mut target).unwrap().options.idempotency_mode = mode.clone();
        let name = format!("producer:{}", nanoid::nanoid!());
        let producer = Arc::new(
            Queue::new(&redis_url(), &name, None, Producer(target.clone()))
                .await
                .unwrap(),
        );
        for i in 1..=35 {
            producer.push(JobOptions::new(i)).await.unwrap();
        }
        let mut jobs = producer.pop_batch_jobs(35).await.unwrap();
        assert_eq!(jobs.len(), 35);
        let after = jobs.pop().unwrap();
        let during = jobs.pop().unwrap();
        let stale = jobs.pop().unwrap();

        // A rejected producer lease must not have a target effect.
        let mut conn = producer.redis.clone();
        let _: () = conn
            .del(producer.lease_key_name(stale.id(), &stale.lease_token))
            .await
            .unwrap();
        producer.complete_job(&stale, Ok(0)).await.unwrap();
        assert!(target.get_job("destination").await.unwrap().is_none());

        // Competing delayed and immediate hooks, plus a direct submission.
        let (direct, hooks) = tokio::join!(
            target.push(JobOptions::new(0).with_id("destination")),
            futures::future::join_all(
                jobs.iter()
                    .map(|job| producer.complete_job(job, Ok(*job.data())))
            )
        );
        direct.unwrap();
        for r in hooks {
            r.unwrap();
        }
        assert_eq!(
            producer.count(JobStatus::Success).await.unwrap(),
            jobs.len()
        );
        let winner = target.get_job("destination").await.unwrap().unwrap().data;
        let pending = target.count(JobStatus::Pending).await.unwrap();
        let delayed = target.count(JobStatus::Delayed).await.unwrap();
        assert_eq!(pending + delayed, 1);
        assert_eq!(delayed == 1, winner != 0 && winner.is_multiple_of(2));
        if delayed == 1 {
            let _: usize = conn
                .zadd(target.delayed_zset_name(), "destination", 0)
                .await
                .unwrap();
        }

        let borrowed = target.pop_batch_jobs(1).await.unwrap().pop().unwrap();
        assert_eq!(*borrowed.data(), winner);
        producer
            .complete_job(&during, Ok(*during.data()))
            .await
            .unwrap();
        let still = target.get_job("destination").await.unwrap().unwrap();
        assert_eq!((still.data, still.attempts), (winner, 1));
        assert_eq!(target.count(JobStatus::Pending).await.unwrap(), 0);
        assert_eq!(target.count(JobStatus::Delayed).await.unwrap(), 0);
        assert_eq!(target.count(JobStatus::Active).await.unwrap(), 1);
        target.complete_job(&borrowed, Ok(winner)).await.unwrap();

        // A terminal target is reusable only under active deduplication.
        producer
            .complete_job(&after, Ok(*after.data()))
            .await
            .unwrap();
        let next = target.get_job("destination").await.unwrap().unwrap();
        if mode == IdempotencyMode::Active {
            assert_eq!(next.data, *after.data());
            assert_eq!(
                (next.processed_at, next.finished_at, next.attempts),
                (None, None, 0)
            );
            assert_eq!(target.count(JobStatus::Pending).await.unwrap(), 1);
        } else {
            assert_eq!(next.data, winner);
            assert!(next.finished_at.is_some());
            assert!(target.pop_batch_jobs(1).await.unwrap().is_empty());
        }
        cleanup(&mut conn, &format!("twmq:{name}")).await;
        cleanup(&mut conn, &format!("twmq:{}", target.name())).await;
    }
}

#[tokio::test]
#[ignore = "requires disposable Redis in TEST_REDIS_URL"]
async fn deferred_cancellation_cannot_follow_an_id_to_its_next_use() {
    for success in [true, false] {
        let q = queue().await;
        q.push(JobOptions::new(1).with_id("same")).await.unwrap();
        let old = q.pop_batch_jobs(1).await.unwrap().pop().unwrap();
        q.cancel_job("same").await.unwrap();
        // A duplicate against the live job may not clear its cancellation.
        q.push(JobOptions::new(2).with_id("same")).await.unwrap();
        let mut conn = q.redis.clone();
        assert!(
            conn.sismember::<_, _, bool>(q.pending_cancellation_set_name(), "same")
                .await
                .unwrap()
        );
        assert_eq!(q.get_job("same").await.unwrap().unwrap().data, 1);
        let result = if success {
            Ok(1)
        } else {
            Err(JobError::Fail(TestError))
        };
        q.complete_job(&old, result).await.unwrap();

        // A new admission can win the race against the cancellation sweep.
        q.push(JobOptions::new(3).with_id("same")).await.unwrap();
        let next = q.pop_batch_jobs(1).await.unwrap();
        assert_eq!(next.len(), 1, "old cancellation swallowed new work");
        let current = &next[0];
        assert_eq!((*current.data(), current.attempts()), (3, 1));
        assert!(
            q.get_job("same")
                .await
                .unwrap()
                .unwrap()
                .finished_at
                .is_none()
        );
        q.complete_job(current, Ok(3)).await.unwrap();
        cleanup(&mut conn, &format!("twmq:{}", q.name())).await;
    }
}

#[tokio::test]
#[ignore = "requires disposable Redis in TEST_REDIS_URL"]
async fn cancel_sweep_cannot_replace_terminal_failures() {
    for retry in [false, true] {
        let q = queue().await;
        let mut conn = q.redis.clone();
        // Leave a prior generation's failed entry under the same ID.
        q.push(JobOptions::new(1).with_id("same")).await.unwrap();
        let old = q.pop_batch_jobs(1).await.unwrap().pop().unwrap();
        q.complete_job(&old, Err(JobError::Fail(TestError)))
            .await
            .unwrap();
        q.push(JobOptions::new(2).with_id("same")).await.unwrap();
        let job = q.pop_batch_jobs(1).await.unwrap().pop().unwrap();
        q.cancel_job("same").await.unwrap();
        let error = if retry {
            JobError::Nack {
                error: TestError,
                delay: None,
                position: RequeuePosition::Last,
            }
        } else {
            JobError::Fail(TestError)
        };
        q.complete_job(&job, Err(error)).await.unwrap();
        let meta = q.job_meta_hash_name("same");
        if !retry {
            // Distinguish the terminal handler's write from a second one.
            let _: usize = conn.hset(&meta, "finished_at", 1).await.unwrap();
        }
        assert!(q.pop_batch_jobs(1).await.unwrap().is_empty());
        if !retry {
            assert_eq!(
                conn.hget::<_, _, u64>(&meta, "finished_at").await.unwrap(),
                1
            );
        }
        assert_eq!(q.count(JobStatus::Failed).await.unwrap(), 2);
        assert!(
            !conn
                .sismember::<_, _, bool>(q.pending_cancellation_set_name(), "same")
                .await
                .unwrap()
        );
        cleanup(&mut conn, &format!("twmq:{}", q.name())).await;
    }
}

#[tokio::test]
#[ignore = "requires disposable Redis in TEST_REDIS_URL"]
async fn dedup_reset_cannot_weaken_a_live_admission() {
    let mut q = queue().await;
    Arc::get_mut(&mut q).unwrap().options.idempotency_mode = IdempotencyMode::Permanent;
    let mut conn = q.redis.clone();
    let id = "live";
    q.push(JobOptions::new(1).with_id(id)).await.unwrap();

    async fn protected(q: &Arc<Queue<Handler>>, id: &str) {
        assert!(q.remove_from_dedupe_set(id).await.is_err());
        assert!(q.empty_dedupe_set().await.is_err());
        q.push(JobOptions::new(99).with_id(id)).await.unwrap();
        assert_eq!(q.get_job(id).await.unwrap().unwrap().data, 1);
        assert_eq!(
            q.count(JobStatus::Pending).await.unwrap()
                + q.count(JobStatus::Delayed).await.unwrap()
                + q.count(JobStatus::Active).await.unwrap(),
            1
        );
    }

    protected(&q, id).await;
    let job = q.pop_batch_jobs(1).await.unwrap().pop().unwrap();
    protected(&q, id).await;
    q.complete_job(
        &job,
        Err(JobError::Nack {
            error: TestError,
            delay: Some(Duration::from_secs(600)),
            position: RequeuePosition::First,
        }),
    )
    .await
    .unwrap();
    protected(&q, id).await;
    let _: usize = conn.zadd(q.delayed_zset_name(), id, 0).await.unwrap();
    let job = q.pop_batch_jobs(1).await.unwrap().pop().unwrap();
    q.complete_job(&job, Ok(1)).await.unwrap();

    // A targeted release of terminal history need not stop other work.
    q.push(JobOptions::new(2).with_id("other")).await.unwrap();
    assert!(q.empty_dedupe_set().await.is_err());
    assert!(
        conn.sismember::<_, _, bool>(q.dedupe_set_name(), id)
            .await
            .unwrap()
    );
    q.remove_from_dedupe_set(id).await.unwrap();
    q.push(JobOptions::new(3).with_id(id)).await.unwrap();
    assert_eq!(q.count(JobStatus::Pending).await.unwrap(), 2);
    for job in q.pop_batch_jobs(2).await.unwrap() {
        q.complete_job(&job, Ok(*job.data())).await.unwrap();
    }
    q.empty_dedupe_set().await.unwrap();
    assert_eq!(
        conn.scard::<_, usize>(q.dedupe_set_name()).await.unwrap(),
        0
    );
    cleanup(&mut conn, &format!("twmq:{}", q.name())).await;
}

#[tokio::test]
#[ignore = "requires disposable Redis in TEST_REDIS_URL"]
async fn dedup_reset_and_first_push_have_a_serial_outcome() {
    let q = queue().await;
    let mut conn = q.redis.clone();
    for i in 0..32u64 {
        let id = i.to_string();
        let (first, _) = tokio::join!(q.push(JobOptions::new(i).with_id(&id)), async {
            if i % 2 == 0 {
                q.remove_from_dedupe_set(&id).await
            } else {
                q.empty_dedupe_set().await
            }
        });
        first.unwrap();
        q.push(JobOptions::new(100).with_id(&id)).await.unwrap();
        let mut jobs = q.pop_batch_jobs(2).await.unwrap();
        assert_eq!(jobs.len(), 1);
        let job = jobs.pop().unwrap();
        assert_eq!(*job.data(), i);
        q.complete_job(&job, Ok(i)).await.unwrap();
    }
    cleanup(&mut conn, &format!("twmq:{}", q.name())).await;
}

#[tokio::test]
#[ignore = "requires disposable Redis in TEST_REDIS_URL"]
async fn malformed_enqueue_keys_leave_no_partial_admission() {
    let q = queue().await;
    let mut conn = q.redis.clone();
    let meta = q.job_meta_hash_name("new");
    let keys = [
        q.pending_cancellation_set_name(),
        q.delayed_zset_name(),
        q.pending_list_name(),
        q.job_data_hash_name(),
        meta.clone(),
        q.dedupe_set_name(),
    ];
    for corrupt in &keys {
        let _: () = conn.set(corrupt, "bad-key").await.unwrap();
        assert!(
            q.push(JobOptions::new(42).with_id("new")).await.is_err(),
            "{corrupt}"
        );
        assert_eq!(conn.get::<_, String>(corrupt).await.unwrap(), "bad-key");
        let _: usize = conn.del(corrupt).await.unwrap();
        assert_eq!(
            conn.exists::<_, usize>(&keys[..]).await.unwrap(),
            0,
            "{corrupt}"
        );
    }

    // Even an out-of-band loss of dedup must not overwrite a borrowed job.
    q.push(JobOptions::new(1).with_id("new")).await.unwrap();
    let job = q.pop_batch_jobs(1).await.unwrap().pop().unwrap();
    let _: usize = conn.del(q.dedupe_set_name()).await.unwrap();
    assert!(q.push(JobOptions::new(2).with_id("new")).await.is_err());
    assert_eq!(q.get_job("new").await.unwrap().unwrap().data, 1);
    assert_eq!(q.count(JobStatus::Pending).await.unwrap(), 0);
    assert_eq!(
        conn.hget::<_, _, String>(&meta, "lease_token")
            .await
            .unwrap(),
        job.lease_token
    );
    cleanup(&mut conn, &format!("twmq:{}", q.name())).await;
}

// Compare on the queue's millisecond grid. Adding two floating-point seconds
// can put the lower bound one ULP after a correctly encoded Redis score.
pub(crate) fn assert_delay_score(actual: f64, before: Duration, after: Duration, delay: Duration) {
    let earliest = (before + delay).as_nanos().div_ceil(1_000_000);
    let latest = (after + delay).as_nanos().div_ceil(1_000_000);
    let observed = (actual * 1_000.0).round() as u128;
    assert_eq!(actual, observed as f64 / 1_000.0, "off-grid Redis deadline");
    assert!(
        (earliest..=latest).contains(&observed),
        "Redis deadline {observed} ms outside {earliest}..={latest} ms"
    );
}

#[test]
fn redis_deadline_bounds_agree_at_and_between_millisecond_ticks() {
    let delay = Duration::from_millis(600_900);
    for ms in 0..1_000 {
        let tick = Duration::from_millis(1_800_000_000_000 + ms);
        for nanos in [0, 1, 999_999] {
            let at = tick + Duration::from_nanos(nanos);
            let score = delay_score(at, delay).unwrap().parse().unwrap();
            assert_delay_score(score, at, at, delay);
        }
    }
}

#[tokio::test]
#[ignore = "requires disposable Redis in TEST_REDIS_URL"]
async fn delayed_hook_keeps_its_original_payload_and_deadline() {
    let q = queue().await;
    let mut conn = q.redis.clone();
    let mut commands = redis::pipe();
    commands.atomic();
    let mut tx = TransactionContext::borrowed(&mut commands, "source");
    let delay = Duration::from_millis(600_900);
    let job = q
        .clone()
        .job(1)
        .with_id("next")
        .with_delay(crate::job::DelayOptions {
            delay,
            position: RequeuePosition::First,
        });
    let now = || SystemTime::now().duration_since(UNIX_EPOCH).unwrap();
    let before = now();
    tx.queue_job(job).unwrap();
    let after = now();
    tx.queue_job(q.clone().job(2).with_id("next")).unwrap();
    commands.query_async::<()>(&mut conn).await.unwrap();
    let next = q.get_job("next").await.unwrap().unwrap();
    assert_eq!((next.data, next.attempts), (1, 0));
    let deadline: f64 = conn.zscore(q.delayed_zset_name(), "next").await.unwrap();
    assert_delay_score(deadline, before, after, delay);
    assert_eq!(q.count(JobStatus::Pending).await.unwrap(), 0);
    assert!(q.pop_batch_jobs(1).await.unwrap().is_empty());
    cleanup(&mut conn, &format!("twmq:{}", q.name())).await;
}

struct GuardedProducer {
    target: Arc<Queue<Handler>>,
    drain: Option<String>,
}
impl DurableExecution for GuardedProducer {
    type JobData = u64;
    type Output = u64;
    type ErrorData = TestError;
    async fn process(&self, job: &BorrowedJob<u64>) -> JobResult<u64, TestError> {
        Ok(*job.data())
    }
    fn drain_zset(&self, _: &u64) -> Option<String> {
        self.drain.clone()
    }
    async fn on_success(
        &self,
        _: &BorrowedJob<u64>,
        _: SuccessHookData<'_, u64>,
        tx: &mut TransactionContext<'_>,
    ) {
        self.enqueue(tx);
    }
    async fn on_nack(
        &self,
        _: &BorrowedJob<u64>,
        _: NackHookData<'_, TestError>,
        tx: &mut TransactionContext<'_>,
    ) {
        self.enqueue(tx);
    }
}
impl GuardedProducer {
    fn enqueue(&self, tx: &mut TransactionContext<'_>) {
        tx.pipeline().incr(&self.target.handler.counter, 1);
        tx.queue_job(self.target.clone().job(42).with_id("hook"))
            .unwrap();
    }
}

#[tokio::test]
#[ignore = "requires disposable Redis in TEST_REDIS_URL"]
async fn no_partial_commit_on_either_side_of_a_hooked_lease_transition() {
    let mut partial = vec![];
    for fault in [
        "retry",
        "drain",
        "push",
        "meta",
        "owner",
        "terminal",
        "destination_owner",
    ] {
        let target = queue().await;
        let name = format!("guarded:{}", nanoid::nanoid!());
        let drain = format!("twmq:{name}:drain");
        let source = Arc::new(
            Queue::new(
                &redis_url(),
                &name,
                Some(QueueOptions {
                    idempotency_mode: IdempotencyMode::Active,
                    ..Default::default()
                }),
                GuardedProducer {
                    target: target.clone(),
                    drain: (fault == "drain").then(|| drain.clone()),
                },
            )
            .await
            .unwrap(),
        );
        source
            .push(JobOptions::new(7).with_id("item"))
            .await
            .unwrap();
        let job = source.pop_batch_jobs(1).await.unwrap().pop().unwrap();
        let mut conn = target.redis.clone();
        let lease = job.queue_lease().unwrap().lease_key();
        let meta = source.job_meta_hash_name("item");
        let target_meta = target.job_meta_hash_name("hook");
        let broken = match fault {
            "retry" => source.job_errors_list_name("item"),
            "drain" => drain,
            "push" => target.pending_list_name(),
            "terminal" => source.success_list_name(),
            "owner" => source.active_hash_name(),
            "meta" => meta.clone(),
            _ => target_meta.clone(),
        };
        let _: () = match fault {
            "meta" | "destination_owner" => {
                conn.hset(&broken, "lease_token", "other").await.unwrap()
            }
            "owner" => conn.hdel(&broken, "item").await.unwrap(),
            _ => conn.set(&broken, "invalid-type").await.unwrap(),
        };
        let outcome = || {
            if fault == "retry" {
                Err(JobError::Nack {
                    error: TestError,
                    delay: None,
                    position: RequeuePosition::Last,
                })
            } else {
                Ok(7)
            }
        };
        let result = source.complete_job(&job, outcome()).await;
        if result.is_ok()
            || !conn.exists::<_, bool>(lease).await.unwrap()
            || conn
                .exists::<_, bool>(&target.handler.counter)
                .await
                .unwrap()
            || conn
                .sismember::<_, _, bool>(target.dedupe_set_name(), "hook")
                .await
                .unwrap()
        {
            partial.push(fault);
        } else {
            let _: () = match fault {
                "meta" => conn
                    .hset(&broken, "lease_token", &job.lease_token)
                    .await
                    .unwrap(),
                "owner" => conn.hset(&broken, "item", 1).await.unwrap(),
                _ => conn.del(&broken).await.unwrap(),
            };
            for _ in 0..2 {
                source.complete_job(&job, outcome()).await.unwrap();
            }
            assert!(!conn.exists::<_, bool>(lease).await.unwrap());
            assert_eq!(
                conn.get::<_, u64>(&target.handler.counter).await.unwrap(),
                1
            );
            assert_eq!(target.count(JobStatus::Pending).await.unwrap(), 1);
        }
        cleanup(&mut conn, &format!("twmq:{}", target.name())).await;
        cleanup(&mut conn, &format!("twmq:{name}")).await;
    }
    assert!(partial.is_empty(), "partial transitions in {partial:?}");
}

#[tokio::test]
#[ignore = "requires disposable Redis in TEST_REDIS_URL"]
async fn hook_preflight_rejects_invalid_commands_and_ignored_preparation_errors() {
    let q = queue().await;
    let mut conn = q.redis.clone();
    let key = &q.handler.counter;
    let other = format!("{key}:other");
    for fault in [
        "unsupported",
        "shape",
        "alias",
        "counter",
        "range",
        "script",
    ] {
        let mut pipeline = redis::pipe();
        pipeline.incr(key, 1);
        match fault {
            "unsupported" => {
                pipeline.cmd("ECHO").arg("invalid");
            }
            "shape" => {
                pipeline.cmd("HSET").arg(&other).arg("field");
            }
            "alias" => {
                pipeline.lpush(&other, 1).hdel(&other, "a");
            }
            "counter" => {
                let _: () = conn.set(&other, "NaN").await.unwrap();
                pipeline.incr(&other, 1);
            }
            "range" => {
                pipeline.ltrim(&other, 0, isize::MAX);
            }
            _ => {
                pipeline.cmd("EVAL").arg("return 1").arg(0);
            }
        }
        assert!(
            transaction::notify(&conn, &pipeline).await.is_err(),
            "{fault}"
        );
        assert!(!conn.exists::<_, bool>(key).await.unwrap());
        let _: () = conn.del(&other).await.unwrap();
    }
    let mut overlap = redis::pipe();
    let meta = q.job_meta_hash_name("overlap");
    overlap.hset(&meta, "lease_token", "bad");
    TransactionContext::borrowed(&mut overlap, q.name())
        .queue_job(q.clone().job(8).with_id("overlap"))
        .unwrap();
    assert!(transaction::notify(&conn, &overlap).await.is_err());
    assert!(!conn.exists::<_, bool>(&meta).await.unwrap());
    let mut pipeline = redis::pipe();
    let mut context = TransactionContext::borrowed(&mut pipeline, q.name());
    let _ = context.queue_job(q.clone().job(7).with_delay(crate::job::DelayOptions {
        delay: Duration::MAX,
        position: RequeuePosition::First,
    }));
    context.queue_job(q.clone().job(8)).unwrap();
    assert!(context.check().is_err());
    cleanup(&mut conn, &format!("twmq:{}", q.name())).await;
}
