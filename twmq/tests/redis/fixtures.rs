use super::redis_url;
use redis::AsyncCommands;
use serde::{Deserialize, Serialize};
use std::{sync::Arc, time::Duration};
use twmq::{
    DurableExecution, Queue, UserCancellable, error::TwmqError, job::JobStatus, queue::QueueOptions,
};

#[derive(Serialize, Deserialize, Debug, Clone)]
pub struct TestJobErrorData {
    pub reason: String,
}

impl From<TwmqError> for TestJobErrorData {
    fn from(error: TwmqError) -> Self {
        Self {
            reason: error.to_string(),
        }
    }
}

impl UserCancellable for TestJobErrorData {
    fn user_cancelled() -> Self {
        Self {
            reason: "Transaction cancelled by user".to_string(),
        }
    }
}

pub async fn queue<H: DurableExecution>(handler: H, options: QueueOptions) -> Arc<Queue<H>> {
    let name = format!("integration-{}", nanoid::nanoid!());
    Arc::new(
        Queue::new(&redis_url(), &name, Some(options), handler)
            .await
            .unwrap(),
    )
}

// Wait for observable Redis state. A handler returning is not evidence that
// the transaction containing its result and hooks has committed.
pub async fn wait_for<H: DurableExecution>(q: &Queue<H>, status: JobStatus, target: usize) {
    let mut count = 0;
    let reached = tokio::time::timeout(Duration::from_secs(10), async {
        loop {
            count = q.count(status).await.unwrap();
            if count == target {
                return;
            }
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
    })
    .await;
    assert!(
        reached.is_ok(),
        "{} expected {target} {status:?} records, found {count}",
        q.name()
    );
}

pub async fn result<H: DurableExecution>(q: &Queue<H>, id: &str) -> H::Output {
    let raw: String = q
        .redis
        .clone()
        .hget(q.job_result_hash_name(), id)
        .await
        .unwrap();
    serde_json::from_str(&raw).unwrap()
}
