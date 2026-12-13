use super::{fixtures::TestJobErrorData, redis_url};
use redis::AsyncCommands;
use std::{sync::Arc, time::Duration};
use tokio::time::timeout;
use twmq::{
    DurableExecution, MultilaneQueue,
    job::{BorrowedJob, JobResult, JobStatus},
};

struct Handler;

impl DurableExecution for Handler {
    type JobData = u32;
    type Output = u32;
    type ErrorData = TestJobErrorData;

    async fn process(&self, job: &BorrowedJob<u32>) -> JobResult<u32, TestJobErrorData> {
        Ok(*job.data())
    }
}

type Lanes = Arc<MultilaneQueue<Handler>>;

async fn fixture(empty: usize, lanes: u32, per_lane: u32) -> Lanes {
    let id = format!("lanes-{}", nanoid::nanoid!());
    let q = Arc::new(
        MultilaneQueue::new(&redis_url(), &id, None, Handler)
            .await
            .unwrap(),
    );
    let mut conn = q.redis.clone();
    // Make empty lanes sort *before* all live lanes. Setup uses bounded
    // batches so the timing check measures pop instead of 100k round trips.
    for start in (0..empty).step_by(512) {
        let end = (start + 512).min(empty);
        let mut add = redis::cmd("ZADD");
        add.arg(q.lanes_zset_name()).arg("NX");
        for i in start..end {
            add.arg(0).arg(format!("empty_{i}"));
        }
        assert_eq!(
            add.query_async::<usize>(&mut conn).await.unwrap(),
            end - start
        );
    }
    for lane in 0..lanes {
        for job in 0..per_lane {
            let id = lane * per_lane + job;
            q.clone()
                .job_for_lane(&format!("lane_{lane}"), id)
                .id(id.to_string())
                .push()
                .await
                .unwrap();
        }
    }
    assert_eq!(q.lanes_count().await.unwrap(), empty + lanes as usize);
    assert_eq!(
        q.count(JobStatus::Pending, None).await.unwrap(),
        (lanes * per_lane) as usize
    );
    q
}

async fn cleanup(q: &Lanes) {
    let mut conn = q.redis.clone();
    let keys: Vec<String> = conn
        .keys(format!("twmq_multilane:{}:*", q.queue_id()))
        .await
        .unwrap();
    if !keys.is_empty() {
        let _: usize = conn.del(keys).await.unwrap();
    }
}

async fn pop(q: &Lanes, batch: usize, limit: u64) -> Vec<(String, u32)> {
    timeout(Duration::from_secs(limit), q.pop_batch_jobs(batch))
        .await
        .expect("multilane pop exceeded time budget")
        .unwrap()
        .into_iter()
        .map(|(lane, job)| (lane, *job.data()))
        .collect()
}

#[tokio::test(flavor = "multi_thread")]
#[ignore = "requires disposable Redis in TEST_REDIS_URL"]
async fn multilane_test_batch_pop_single_lane_with_100k_empty_lanes() {
    let q = fixture(99_999, 1, 100).await;
    assert_eq!(
        q.count(JobStatus::Pending, Some("lane_0")).await.unwrap(),
        100
    );
    let jobs = pop(&q, 100, 5).await;
    let expected: Vec<_> = (0..100).map(|id| ("lane_0".to_owned(), id)).collect();
    assert_eq!(jobs, expected);
    assert_eq!(q.lanes_count().await.unwrap(), 1);
    assert_eq!(q.count(JobStatus::Pending, None).await.unwrap(), 0);
    cleanup(&q).await;
}

#[tokio::test(flavor = "multi_thread")]
#[ignore = "requires disposable Redis in TEST_REDIS_URL"]
async fn multilane_test_batch_pop_distributed_jobs_across_100k_lanes() {
    let q = fixture(99_800, 200, 1).await;
    let mut jobs = pop(&q, 100, 5).await;
    assert_eq!(jobs.len(), 100);
    assert_eq!(q.lanes_count().await.unwrap(), 200);
    assert_eq!(q.count(JobStatus::Pending, None).await.unwrap(), 100);
    jobs.extend(pop(&q, 100, 5).await);
    assert_eq!(q.count(JobStatus::Pending, None).await.unwrap(), 0);
    assert!(pop(&q, 100, 2).await.is_empty());
    jobs.sort_unstable_by_key(|(_, id)| *id);
    let expected: Vec<_> = (0..200).map(|id| (format!("lane_{id}"), id)).collect();
    assert_eq!(jobs, expected);
    cleanup(&q).await;
}

#[tokio::test(flavor = "multi_thread")]
#[ignore = "requires disposable Redis in TEST_REDIS_URL"]
async fn multilane_test_batch_pop_fairness_across_lanes() {
    let q = fixture(0, 10, 10).await;
    for turn in 0..10 {
        let mut jobs = pop(&q, 10, 5).await;
        jobs.sort_unstable();
        let expected: Vec<_> = (0..10)
            .map(|lane| (format!("lane_{lane}"), lane * 10 + turn))
            .collect();
        assert_eq!(jobs, expected);
        assert_eq!(
            q.count(JobStatus::Pending, None).await.unwrap(),
            90 - 10 * turn as usize
        );
    }
    cleanup(&q).await;
}

#[tokio::test(flavor = "multi_thread")]
#[ignore = "requires disposable Redis in TEST_REDIS_URL"]
async fn multilane_test_batch_pop_empty_queue() {
    let q = fixture(0, 0, 0).await;
    assert!(pop(&q, 100, 2).await.is_empty());
    assert_eq!(q.count(JobStatus::Pending, None).await.unwrap(), 0);
    cleanup(&q).await;
}
