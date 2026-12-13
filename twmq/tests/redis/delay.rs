use super::{cleanup_redis_keys, fixtures::*};
use redis::AsyncCommands;
use std::time::{Duration, SystemTime, UNIX_EPOCH};
use twmq::{
    DurableExecution, SuccessHookData,
    hooks::TransactionContext,
    job::{BorrowedJob, DelayOptions, JobResult, JobStatus, RequeuePosition},
    queue::QueueOptions,
};

struct Timestamp;
impl DurableExecution for Timestamp {
    type Output = u64;
    type JobData = ();
    type ErrorData = TestJobErrorData;

    async fn process(&self, job: &BorrowedJob<()>) -> JobResult<u64, TestJobErrorData> {
        Ok(SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .unwrap()
            .as_secs()
            - job.job.created_at)
    }

    async fn on_success(
        &self,
        job: &BorrowedJob<()>,
        _: SuccessHookData<'_, u64>,
        tx: &mut TransactionContext<'_>,
    ) {
        let order = format!("twmq:{}:order", tx.queue_name());
        tx.pipeline().rpush(order, job.id());
    }
}

#[tokio::test]
#[ignore = "requires disposable Redis in TEST_REDIS_URL"]
async fn test_job_delay_basic() {
    let q = queue(Timestamp, Default::default()).await;
    q.clone()
        .job(())
        .with_id("timer")
        .with_delay(DelayOptions {
            delay: Duration::from_secs(2),
            position: RequeuePosition::Last,
        })
        .push()
        .await
        .unwrap();
    assert_eq!(q.count(JobStatus::Delayed).await.unwrap(), 1);
    assert_eq!(q.count(JobStatus::Pending).await.unwrap(), 0);
    assert_eq!(q.count(JobStatus::Active).await.unwrap(), 0);
    let worker = q.work();
    wait_for(&q, JobStatus::Success, 1).await;
    worker.shutdown().await.unwrap();
    let delay = result(&q, "timer").await;
    assert!(
        (2..=4).contains(&delay),
        "expected 2–4 seconds, got {delay}"
    );
    assert_eq!(q.count(JobStatus::Delayed).await.unwrap(), 0);
    assert_eq!(q.count(JobStatus::Active).await.unwrap(), 0);
    cleanup_redis_keys(&q.redis, q.name()).await;
}

#[tokio::test]
#[ignore = "requires disposable Redis in TEST_REDIS_URL"]
async fn test_delay_position_ordering() {
    let q = queue(
        Timestamp,
        QueueOptions {
            local_concurrency: 1,
            ..Default::default()
        },
    )
    .await;
    let mut conn = q.redis.clone();
    q.clone().job(()).with_id("immediate").push().await.unwrap();
    for (id, position) in [
        ("z-first", RequeuePosition::First),
        ("a-last", RequeuePosition::Last),
    ] {
        q.clone()
            .job(())
            .with_id(id)
            .with_delay(DelayOptions {
                delay: Duration::from_secs(600),
                position,
            })
            .push()
            .await
            .unwrap();
    }
    assert_eq!(q.count(JobStatus::Pending).await.unwrap(), 1);
    assert_eq!(q.count(JobStatus::Delayed).await.unwrap(), 2);
    let worker = q.work();
    wait_for(&q, JobStatus::Success, 1).await;
    worker.shutdown().await.unwrap();
    // Promote both delays on the same poll, with a pending job between
    // them. Alphabetic order would put the 'last' job first.
    q.clone().job(()).with_id("middle").push().await.unwrap();
    let _: usize = conn
        .zadd_multiple(q.delayed_zset_name(), &[(0, "z-first"), (0, "a-last")])
        .await
        .unwrap();
    let worker = q.work();
    wait_for(&q, JobStatus::Success, 4).await;
    worker.shutdown().await.unwrap();
    let order: Vec<String> = conn
        .lrange(format!("twmq:{}:order", q.name()), 0, -1)
        .await
        .unwrap();
    assert_eq!(order, ["immediate", "z-first", "middle", "a-last"]);
    cleanup_redis_keys(&q.redis, q.name()).await;
}
