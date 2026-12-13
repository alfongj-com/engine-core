//! Exercise the exact point where an older success record is trimmed
//! while a second worker holds a new lease for the same public ID.
use super::{cleanup_redis_keys, fixtures::TestJobErrorData, redis_url};
use redis::AsyncCommands;
use std::{
    collections::{HashMap, HashSet},
    sync::{
        Arc,
        atomic::{AtomicUsize, Ordering},
    },
    time::Duration,
};
use tokio::{sync::Notify, time::timeout};
use twmq::{
    DurableExecution, IdempotencyMode, Queue, SuccessHookData,
    hooks::TransactionContext,
    job::{BorrowedJob, JobError, JobOptions, JobResult, JobStatus, RequeuePosition},
    queue::QueueOptions,
};

#[derive(Default)]
struct Handler {
    outcomes: String,
    entered: Notify,
    release: Notify,
    active_visits: AtomicUsize,
}

impl DurableExecution for Handler {
    type Output = u64;
    type ErrorData = TestJobErrorData;
    type JobData = u64;

    async fn process(&self, job: &BorrowedJob<u64>) -> JobResult<u64, TestJobErrorData> {
        if job.attempts() == 1 {
            return Err(JobError::Nack {
                error: TestJobErrorData {
                    reason: "retry".into(),
                },
                delay: None,
                position: RequeuePosition::Last,
            });
        }
        if job.id() == "wallet" && *job.data() == 2 {
            self.active_visits.fetch_add(1, Ordering::SeqCst);
            self.entered.notify_one();
            self.release.notified().await;
        }
        Ok(*job.data())
    }

    async fn on_success(
        &self,
        job: &BorrowedJob<u64>,
        _: SuccessHookData<'_, u64>,
        tx: &mut TransactionContext<'_>,
    ) {
        // Count committed outcomes inside the actual lease-watched transaction.
        tx.pipeline()
            .cmd("HINCRBY")
            .arg(&self.outcomes)
            .arg(job.data())
            .arg(1);
    }
}

async fn queue(retained: usize, workers: usize) -> Arc<Queue<Handler>> {
    let name = format!("prune-{}", nanoid::nanoid!());
    let handler = Handler {
        outcomes: format!("twmq:{name}:effects"),
        ..Default::default()
    };
    let options = QueueOptions {
        local_concurrency: workers,
        max_success: retained,
        polling_interval: Duration::from_millis(10),
        lease_duration: Duration::from_secs(60),
        idempotency_mode: IdempotencyMode::Active,
        ..Default::default()
    };
    Arc::new(
        Queue::new(&redis_url(), &name, Some(options), handler)
            .await
            .unwrap(),
    )
}

async fn wait_for_prune(q: &Queue<Handler>, total: usize) -> Vec<String> {
    let mut conn = q.redis.clone();
    timeout(Duration::from_secs(15), async {
        loop {
            let count: usize = conn.hlen(&q.handler.outcomes).await.unwrap();
            let list: Vec<String> = conn.lrange(q.success_list_name(), 0, -1).await.unwrap();
            if count == total && list.len() == total.min(q.options.max_success) {
                return list;
            }
            tokio::time::sleep(Duration::from_millis(5)).await;
        }
    })
    .await
    .expect("workers must commit and trim the completed jobs")
}

#[tokio::test]
#[ignore = "requires disposable Redis in TEST_REDIS_URL"]
async fn trimming_an_old_success_preserves_the_next_active_lease() {
    let q = queue(1, 1).await;
    let mut conn = q.redis.clone();
    let first = q.work();
    q.push(JobOptions::new(1).with_id("wallet")).await.unwrap();
    assert_eq!(wait_for_prune(&q, 1).await, ["wallet"]);

    q.push(JobOptions::new(2).with_id("wallet")).await.unwrap();
    timeout(Duration::from_secs(5), q.handler.entered.notified())
        .await
        .unwrap();
    let meta = q.job_meta_hash_name("wallet");
    let lease: String = conn.hget(&meta, "lease_token").await.unwrap();

    let second = q.work();
    q.push(JobOptions::new(3).with_id("trigger")).await.unwrap();
    assert_eq!(wait_for_prune(&q, 2).await, ["trigger"]);
    q.push(JobOptions::new(4).with_id("wallet")).await.unwrap();
    assert_eq!(q.count(JobStatus::Pending).await.unwrap(), 0);
    assert_eq!(q.count(JobStatus::Active).await.unwrap(), 1);
    let active = q.get_job("wallet").await.unwrap().unwrap();
    assert_eq!((active.data, active.attempts), (2, 2));
    assert_eq!(
        conn.hget::<_, _, String>(&meta, "lease_token")
            .await
            .unwrap(),
        lease
    );
    assert!(
        conn.exists::<_, bool>(q.lease_key_name("wallet", &lease))
            .await
            .unwrap()
    );

    q.handler.release.notify_one();
    assert_eq!(wait_for_prune(&q, 3).await, ["wallet"]);
    first.shutdown().await.unwrap();
    second.shutdown().await.unwrap();
    assert_eq!(q.handler.active_visits.load(Ordering::SeqCst), 1);
    let outcomes: HashMap<u64, usize> = conn.hgetall(&q.handler.outcomes).await.unwrap();
    assert_eq!(outcomes, HashMap::from([(1, 1), (2, 1), (3, 1)]));
    assert!(q.get_job("trigger").await.unwrap().is_none());
    assert!(
        !conn
            .exists::<_, bool>(q.lease_key_name("wallet", &lease))
            .await
            .unwrap()
    );
    cleanup_redis_keys(&q.redis, q.name()).await;
}

#[tokio::test]
#[ignore = "requires disposable Redis in TEST_REDIS_URL"]
async fn two_workers_keep_only_the_retained_random_ids_and_their_data() {
    let q = queue(3, 4).await;
    let mut conn = q.redis.clone();
    let mut jobs = HashMap::new();
    for sequence in 1..=100 {
        let job = q.push(JobOptions::new(sequence)).await.unwrap();
        assert!(jobs.insert(job.id, sequence).is_none());
    }
    let first = q.work();
    let second = q.work();
    let retained: HashSet<String> = wait_for_prune(&q, jobs.len()).await.into_iter().collect();
    first.shutdown().await.unwrap();
    second.shutdown().await.unwrap();
    let outcomes: HashMap<u64, usize> = conn.hgetall(&q.handler.outcomes).await.unwrap();
    assert_eq!(outcomes, (1..=100).map(|i| (i, 1)).collect());
    assert_eq!(retained.len(), q.options.max_success);
    for key in [q.job_data_hash_name(), q.job_result_hash_name()] {
        let ids: HashSet<String> = conn.hkeys(key).await.unwrap();
        assert_eq!(ids, retained);
    }
    for id in &retained {
        let job = q.get_job(id).await.unwrap().unwrap();
        assert_eq!((job.data, job.attempts), (jobs[id], 2));
        assert!(job.finished_at.is_some());
    }
    let details: HashSet<String> = conn.keys(format!("twmq:{}:job:*", q.name())).await.unwrap();
    let expected = retained
        .iter()
        .flat_map(|id| [q.job_meta_hash_name(id), q.job_errors_list_name(id)])
        .collect::<HashSet<_>>();
    assert_eq!(details, expected);
    assert_eq!(
        conn.scard::<_, usize>(q.dedupe_set_name()).await.unwrap(),
        0
    );
    for status in [
        JobStatus::Pending,
        JobStatus::Active,
        JobStatus::Delayed,
        JobStatus::Failed,
    ] {
        assert_eq!(q.count(status).await.unwrap(), 0);
    }
    cleanup_redis_keys(&q.redis, q.name()).await;
}
