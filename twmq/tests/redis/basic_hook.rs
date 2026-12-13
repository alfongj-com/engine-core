use super::{cleanup_redis_keys, fixtures::*};
use serde::{Deserialize, Serialize};
use std::sync::Arc;
use twmq::{
    DurableExecution, Queue, SuccessHookData,
    hooks::TransactionContext,
    job::{BorrowedJob, JobResult, JobStatus},
};

#[derive(Serialize, Deserialize, Clone)]
struct Webhook {
    parent_id: String,
    body: String,
}
struct Deliver;
struct Produce(Arc<Queue<Deliver>>);

impl DurableExecution for Produce {
    type Output = String;
    type ErrorData = TestJobErrorData;
    type JobData = u64;

    async fn process(&self, job: &BorrowedJob<u64>) -> JobResult<String, TestJobErrorData> {
        Ok(format!("Processed transaction {}", job.data()))
    }

    async fn on_success(
        &self,
        job: &BorrowedJob<u64>,
        output: SuccessHookData<'_, String>,
        tx: &mut TransactionContext<'_>,
    ) {
        let event = Webhook {
            parent_id: job.id().to_owned(),
            body: output.result.clone(),
        };
        tx.queue_job(self.0.clone().job(event).with_id("event"))
            .unwrap();
    }
}

impl DurableExecution for Deliver {
    type Output = u16;
    type ErrorData = TestJobErrorData;
    type JobData = Webhook;

    async fn process(&self, job: &BorrowedJob<Webhook>) -> JobResult<u16, TestJobErrorData> {
        assert_eq!(job.data().parent_id, "source");
        assert_eq!(job.data().body, "Processed transaction 123");
        Ok(200)
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[ignore = "requires disposable Redis in TEST_REDIS_URL"]
async fn test_cross_queue_job_scheduling() {
    let target = queue(Deliver, Default::default()).await;
    let source = queue(Produce(target.clone()), Default::default()).await;
    source
        .clone()
        .job(123)
        .with_id("source")
        .push()
        .await
        .unwrap();
    let producer = source.work();
    let consumer = target.work();
    wait_for(&target, JobStatus::Success, 1).await;
    producer.shutdown().await.unwrap();
    consumer.shutdown().await.unwrap();
    assert_eq!(source.count(JobStatus::Success).await.unwrap(), 1);
    assert_eq!(result(&source, "source").await, "Processed transaction 123");
    assert_eq!(result(&target, "event").await, 200);
    cleanup_redis_keys(&source.redis, source.name()).await;
    cleanup_redis_keys(&target.redis, target.name()).await;
}
