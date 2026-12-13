use super::{cleanup_redis_keys, fixtures::*};
use std::time::Duration;
use tokio::{sync::Semaphore, time::timeout};
use twmq::{
    DurableExecution,
    job::{BorrowedJob, JobResult, JobStatus},
    queue::QueueOptions,
};

struct Hold {
    started: Semaphore,
    release: Semaphore,
}

impl DurableExecution for Hold {
    type Output = u32;
    type ErrorData = TestJobErrorData;
    type JobData = usize;

    async fn process(&self, job: &BorrowedJob<usize>) -> JobResult<u32, TestJobErrorData> {
        if job.attempts() == 1 {
            self.started.add_permits(1);
            self.release.acquire().await.unwrap().forget();
        }
        Ok(job.attempts())
    }
}

async fn exercise(n: usize) {
    let q = queue(
        Hold {
            started: Semaphore::new(0),
            release: Semaphore::new(0),
        },
        QueueOptions {
            local_concurrency: n,
            lease_duration: Duration::from_secs(2),
            polling_interval: Duration::from_millis(20),
            always_poll: true,
            ..Default::default()
        },
    )
    .await;
    for i in 0..n {
        q.clone()
            .job(i)
            .with_id(i.to_string())
            .push()
            .await
            .unwrap();
    }
    assert_eq!(q.count(JobStatus::Pending).await.unwrap(), n);
    assert_eq!(q.count(JobStatus::Active).await.unwrap(), 0);
    let worker = q.work();
    timeout(
        Duration::from_secs(5),
        q.handler.started.acquire_many(n as u32),
    )
    .await
    .unwrap()
    .unwrap()
    .forget();
    assert_eq!(q.count(JobStatus::Active).await.unwrap(), n);
    assert_eq!(q.count(JobStatus::Pending).await.unwrap(), 0);

    // Hold every permit beyond its real Redis TTL. Housekeeping must
    // recover all the work even though the worker cannot borrow any.
    wait_for(&q, JobStatus::Pending, n).await;
    assert_eq!(q.count(JobStatus::Active).await.unwrap(), 0);
    for i in 0..n {
        let job = q.get_job(&i.to_string()).await.unwrap().unwrap();
        assert_eq!(job.attempts, 2);
    }
    // Signal shutdown before releasing the stale handlers.
    let (stopped, ()) =
        tokio::join!(biased;worker.shutdown(),async {q.handler.release.add_permits(n)});
    stopped.unwrap();
    assert_eq!(q.count(JobStatus::Success).await.unwrap(), 0);
    assert_eq!(q.count(JobStatus::Pending).await.unwrap(), n);

    let replacement = q.work();
    wait_for(&q, JobStatus::Success, n).await;
    replacement.shutdown().await.unwrap();
    for i in 0..n {
        assert_eq!(result(&q, &i.to_string()).await, 3);
    }
    cleanup_redis_keys(&q.redis, q.name()).await;
}

#[tokio::test]
#[ignore = "requires disposable Redis in TEST_REDIS_URL"]
async fn test_job_lease_expiry() {
    exercise(1).await;
}

#[tokio::test]
#[ignore = "requires disposable Redis in TEST_REDIS_URL"]
async fn test_multiple_job_lease_expiry() {
    exercise(3).await;
}
