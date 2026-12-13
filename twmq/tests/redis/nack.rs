use super::{cleanup_redis_keys, fixtures::*};
use redis::AsyncCommands;
use std::sync::Arc;
use twmq::{
    DurableExecution,
    job::{BorrowedJob, JobError, JobResult, JobStatus, RequeuePosition},
};

struct Retry;

impl DurableExecution for Retry {
    type JobData = u32;
    type Output = u32;
    type ErrorData = TestJobErrorData;

    async fn process(&self, job: &BorrowedJob<u32>) -> JobResult<u32, TestJobErrorData> {
        if job.attempts() < *job.data() {
            return Err(JobError::Nack {
                error: TestJobErrorData {
                    reason: format!("attempt {}", job.attempts()),
                },
                delay: None,
                position: RequeuePosition::Last,
            });
        }
        Ok(job.attempts())
    }
}

async fn exercise(attempts: &[u32]) {
    let q = queue(Retry, Default::default()).await;
    for n in attempts {
        Arc::clone(&q)
            .job(*n)
            .with_id(n.to_string())
            .push()
            .await
            .unwrap();
    }
    let worker = q.work();
    wait_for(&q, JobStatus::Success, attempts.len()).await;
    worker.shutdown().await.unwrap();
    for &n in attempts {
        let id = n.to_string();
        let job = q.get_job(&id).await.unwrap().unwrap();
        assert_eq!(job.attempts, n);
        assert_eq!(result(&q, &id).await, n);
        let errors: u32 = q
            .redis
            .clone()
            .llen(q.job_errors_list_name(&id))
            .await
            .unwrap();
        assert_eq!(errors, n - 1);
    }
    assert_eq!(q.count(JobStatus::Failed).await.unwrap(), 0);
    cleanup_redis_keys(&q.redis, q.name()).await;
}

#[tokio::test]
#[ignore = "requires disposable Redis in TEST_REDIS_URL"]
async fn test_job_retry_attempts() {
    exercise(&[4]).await;
}

#[tokio::test]
#[ignore = "requires disposable Redis in TEST_REDIS_URL"]
async fn test_different_retry_counts() {
    exercise(&[1, 2, 3, 5, 7]).await;
}
