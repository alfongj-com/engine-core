use super::{cleanup_redis_keys, fixtures::*};
use std::sync::atomic::{AtomicUsize, Ordering};
use twmq::{
    DurableExecution, IdempotencyMode,
    job::{BorrowedJob, JobResult, JobStatus},
    queue::QueueOptions,
};

struct Count(AtomicUsize);

impl DurableExecution for Count {
    type JobData = u64;
    type Output = u64;
    type ErrorData = TestJobErrorData;

    async fn process(&self, job: &BorrowedJob<u64>) -> JobResult<u64, TestJobErrorData> {
        self.0.fetch_add(1, Ordering::SeqCst);
        Ok(*job.data())
    }
}

async fn exercise(idempotency_mode: IdempotencyMode, expected: usize) {
    let q = queue(
        Count(AtomicUsize::new(0)),
        QueueOptions {
            idempotency_mode,
            local_concurrency: 1,
            ..Default::default()
        },
    )
    .await;
    for i in [1, 2] {
        q.clone().job(i).with_id("same").push().await.unwrap();
    }
    assert_eq!(q.count(JobStatus::Pending).await.unwrap(), 1);
    let worker = q.work();
    wait_for(&q, JobStatus::Success, 1).await;
    worker.shutdown().await.unwrap();
    assert_eq!(q.handler.0.load(Ordering::SeqCst), 1);
    assert_eq!(result(&q, "same").await, 1);

    // Submit while the worker is stopped so even a transient insertion
    // under permanent deduplication is observable.
    q.clone().job(3).with_id("same").push().await.unwrap();
    assert_eq!(q.count(JobStatus::Pending).await.unwrap(), expected - 1);
    let worker = q.work();
    wait_for(&q, JobStatus::Success, expected).await;
    worker.shutdown().await.unwrap();
    assert_eq!(q.handler.0.load(Ordering::SeqCst), expected);
    assert_eq!(result(&q, "same").await, if expected == 2 { 3 } else { 1 });
    cleanup_redis_keys(&q.redis, q.name()).await;
}

#[tokio::test]
#[ignore = "requires disposable Redis in TEST_REDIS_URL"]
async fn test_permanent_idempotency_mode() {
    exercise(IdempotencyMode::Permanent, 1).await;
}

#[tokio::test]
#[ignore = "requires disposable Redis in TEST_REDIS_URL"]
async fn test_active_idempotency_mode() {
    exercise(IdempotencyMode::Active, 2).await;
}
