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

#[tokio::test]
#[ignore = "requires disposable Redis in TEST_REDIS_URL"]
async fn small_batches_rotate_the_lane_even_with_equal_old_scores() {
    let q = fixture(0, 3, 10).await;
    // A legacy deployment can leave several busy lanes with the same
    // last-served second. No throughput or clock assumption is needed.
    let mut conn = q.redis.clone();
    let _: usize = conn
        .zadd_multiple(
            q.lanes_zset_name(),
            &[
                (2_000_000_000, "lane_0"),
                (2_000_000_000, "lane_1"),
                (2_000_000_000, "lane_2"),
            ],
        )
        .await
        .unwrap();
    let mut sequence = Vec::new();
    for size in [1, 2, 1, 3, 2, 4, 1, 5, 2, 2, 3, 4] {
        let batch = pop(&q, size, 5).await;
        assert_eq!(batch.len(), size);
        sequence.extend(batch);
        assert!(pop(&q, 0, 5).await.is_empty());
    }
    let expected: Vec<_> = (0..10)
        .flat_map(|i| (0..3).map(move |l| (format!("lane_{l}"), l * 10 + i)))
        .collect();
    assert_eq!(sequence, expected);
    cleanup(&q).await;
}

// One row per sorted order, ready-count vector and pop limit. The replay
// runner compares both outputs directly to TLC, including zero-size polls.
type Observation = ([u32; 3], [u32; 3], usize, Vec<u32>, Vec<u32>);

async fn observe(q: &Lanes, order: [u32; 3], ready: [u32; 3], limit: usize) -> Observation {
    let mut conn = q.redis.clone();
    let mut ranks = redis::pipe();
    for (place, lane) in order.iter().copied().enumerate() {
        let count = ready[lane as usize - 1];
        let name = lane.to_string();
        for index in 1..=count.max(1) {
            let data = 10 * lane + index;
            let mut job = q.clone().job_for_lane(&name, data).id(data.to_string());
            if count == 0 {
                // Preserve the idle lane in the index without making it ready.
                job = job.delay(Duration::from_secs(3600));
            }
            job.push().await.unwrap();
        }
        let score = match (order, limit) {
            ([1, 2, 3], _) => 1_700_000_000,            // tied legacy scores
            (_, 1 | 4) => (1_u64 << 50) + place as u64, // force rank compaction
            _ => place as u64,
        };
        ranks.zadd(q.lanes_zset_name(), lane, score).ignore();
    }
    ranks.query_async::<()>(&mut conn).await.unwrap();
    let batch = q.pop_batch_jobs(limit).await.unwrap();
    let actual: Vec<_> = batch
        .iter()
        .map(|(lane, job)| {
            assert_eq!(lane, &(job.data() / 10).to_string());
            assert_eq!(job.id(), job.data().to_string());
            assert_eq!(job.attempts(), 1);
            *job.data()
        })
        .collect();
    let next: Vec<u32> = conn.zrange(q.lanes_zset_name(), 0, -1).await.unwrap();

    // Also check the ordinary Redis-only run independently of TLC.
    let mut expected = Vec::new();
    let mut turns = order.to_vec();
    for round in 1..=2 {
        for lane in order {
            if ready[lane as usize - 1] >= round && expected.len() < limit {
                expected.push(10 * lane + round);
                turns.retain(|l| *l != lane);
                turns.push(lane);
            }
        }
    }
    assert_eq!(
        actual, expected,
        "order {order:?} ready {ready:?} limit {limit}"
    );
    assert_eq!(next, turns, "order {order:?} ready {ready:?} limit {limit}");
    cleanup(q).await;
    (order, ready, limit, actual, next)
}

#[tokio::test]
#[ignore = "requires disposable Redis in TEST_REDIS_URL"]
async fn projected_lane_turns() {
    // Each of the six orders uses a distinct queue. Interleave the
    // independent fixtures without reordering a lane's own submissions.
    let orders = [
        [1, 2, 3],
        [1, 3, 2],
        [2, 1, 3],
        [2, 3, 1],
        [3, 1, 2],
        [3, 2, 1],
    ];
    let runs = orders.into_iter().map(|order| async move {
        let q = fixture(0, 0, 0).await;
        let mut rows = Vec::new();
        for counts in 0..27 {
            let ready = [counts / 9, counts / 3 % 3, counts % 3];
            for limit in 0..=6 {
                rows.push(observe(&q, order, ready, limit).await);
            }
        }
        rows
    });
    let rows: Vec<_> = futures::future::join_all(runs)
        .await
        .into_iter()
        .flatten()
        .collect();
    assert_eq!(rows.len(), 1134);
    if let Some(directory) = std::env::var_os("ENGINE_TLC_LANES") {
        std::fs::write(
            std::path::PathBuf::from(directory).join("lanes.json"),
            serde_json::to_vec(&rows).unwrap(),
        )
        .unwrap();
    }
}
