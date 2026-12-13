use super::{cleanup_redis_keys, fixtures::*};
use twmq::{
    DurableExecution,
    job::{BorrowedJob, JobOptions, JobResult, JobStatus},
};

struct Echo;

impl DurableExecution for Echo {
    type Output = String;
    type ErrorData = TestJobErrorData;
    type JobData = String;

    async fn process(&self, job: &BorrowedJob<String>) -> JobResult<String, TestJobErrorData> {
        Ok(format!("Successfully processed '{}'", job.data()))
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[ignore = "requires disposable Redis in TEST_REDIS_URL"]
async fn test_queue_push_and_process_job() {
    let q = queue(Echo, Default::default()).await;
    let job = q
        .push(JobOptions::new("hello from test".to_string()).with_id("one"))
        .await
        .unwrap();
    assert_eq!(job.id, "one");
    assert_eq!(q.count(JobStatus::Pending).await.unwrap(), 1);
    let worker = q.work();
    wait_for(&q, JobStatus::Success, 1).await;
    worker.shutdown().await.unwrap();
    assert_eq!(q.count(JobStatus::Pending).await.unwrap(), 0);
    assert_eq!(q.count(JobStatus::Active).await.unwrap(), 0);
    assert_eq!(
        result(&q, "one").await,
        "Successfully processed 'hello from test'"
    );
    cleanup_redis_keys(&q.redis, q.name()).await;
}
