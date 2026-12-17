use super::*;
use crate::lease_tests::{TestError, cleanup, queue, redis_url};

struct Recorder(String);
impl DurableExecution for Recorder {
    type Output = u64;
    type JobData = bool;
    type ErrorData = TestError;

    async fn process(&self, _: &BorrowedJob<bool>) -> JobResult<u64, TestError> {
        unreachable!("drive completion directly")
    }

    async fn on_nack(
        &self,
        job: &BorrowedJob<bool>,
        _: NackHookData<'_, TestError>,
        tx: &mut TransactionContext<'_>,
    ) {
        if *job.data() {
            tx.pipeline().incr(&self.0, 1);
        }
    }
}

fn retry(delay: Option<Duration>, position: RequeuePosition) -> JobResult<u64, TestError> {
    Err(JobError::Nack {
        error: TestError,
        delay,
        position,
    })
}

#[tokio::test]
#[ignore = "requires disposable Redis in TEST_REDIS_URL"]
async fn direct_and_hooked_retries_keep_order_and_exactly_one_bounded_record() {
    for hooked in [false, true] {
        for position in [RequeuePosition::First, RequeuePosition::Last] {
            for delay in [
                None,
                Some(Duration::from_millis(300)),
                Some(Duration::from_secs(5)),
            ] {
                let name = format!("retry:{}", nanoid::nanoid!());
                let queue = Arc::new(
                    Queue::new(
                        &redis_url(),
                        &name,
                        Some(QueueOptions {
                            idempotency_mode: IdempotencyMode::Active,
                            ..Default::default()
                        }),
                        Recorder(format!("twmq:{name}:hooks")),
                    )
                    .await
                    .unwrap(),
                );
                let mut conn = queue.redis.clone();
                queue
                    .push(JobOptions::new(hooked).with_id("a"))
                    .await
                    .unwrap();
                let job = queue.pop_batch_jobs(1).await.unwrap().pop().unwrap();
                queue
                    .push(JobOptions::new(false).with_id("b"))
                    .await
                    .unwrap();
                let errors = queue.job_errors_list_name("a");
                let limit = diagnostics::MAX_JOB_ERROR_RECORDS;
                let _: () = conn.rpush(&errors, vec!["old"; limit]).await.unwrap();

                // Lost completion reply, followed by a duplicate.
                for _ in 0..2 {
                    queue
                        .complete_job(&job, retry(delay, position))
                        .await
                        .unwrap();
                }
                assert_eq!(queue.count(JobStatus::Active).await.unwrap(), 0);
                assert!(
                    conn.sismember::<_, _, bool>(queue.dedupe_set_name(), "a")
                        .await
                        .unwrap()
                );
                assert_eq!(
                    conn.zcard::<_, usize>(queue.delayed_zset_name())
                        .await
                        .unwrap(),
                    usize::from(delay.is_some())
                );
                assert_eq!(
                    conn.llen::<_, usize>(queue.pending_list_name())
                        .await
                        .unwrap(),
                    1 + usize::from(delay.is_none())
                );
                let future =
                    SystemTime::now().duration_since(UNIX_EPOCH).unwrap() + Duration::from_secs(10);
                let jobs = queue.pop_batch_at(3, future).await.unwrap();
                let expected = match position {
                    RequeuePosition::First => ["a", "b"],
                    RequeuePosition::Last => ["b", "a"],
                };
                assert_eq!(
                    jobs.iter().map(BorrowedJob::id).collect::<Vec<_>>(),
                    expected
                );
                let current = jobs.iter().find(|j| j.id() == "a").unwrap();
                assert_ne!(current.lease_token, job.lease_token);
                queue
                    .complete_job(&job, retry(delay, position))
                    .await
                    .unwrap();
                assert_eq!(
                    conn.hget::<_, _, String>(queue.job_meta_hash_name("a"), "lease_token")
                        .await
                        .unwrap(),
                    current.lease_token
                );
                assert_eq!(
                    conn.get::<_, Option<u64>>(&queue.handler.0).await.unwrap(),
                    hooked.then_some(1)
                );
                let records: Vec<String> = conn.lrange(&errors, 0, -1).await.unwrap();
                assert_eq!(records.len(), limit);
                assert!(records[1..].iter().all(|r| r == "old"));
                let record: JobErrorRecord<TestError> = serde_json::from_str(&records[0]).unwrap();
                assert_eq!(record.attempt, job.job.attempts);
                let JobErrorType::Nack(options) = record.details else {
                    panic!("missing retry")
                };
                assert_eq!(options.delay, delay);
                assert_eq!(options.position.as_str(), position.as_str());
                cleanup(&mut conn, &format!("twmq:{name}")).await;
            }
        }
    }
}

#[tokio::test]
#[ignore = "requires disposable Redis in TEST_REDIS_URL"]
async fn retry_invalidates_a_concurrent_watched_completion() {
    let queue = queue().await;
    queue.push(JobOptions::new(7).with_id("a")).await.unwrap();
    let job = queue.pop_batch_jobs(1).await.unwrap().pop().unwrap();
    let lease = job.queue_lease().unwrap().lease_key();
    let mut other = redis::Client::open(redis_url())
        .unwrap()
        .get_multiplexed_async_connection()
        .await
        .unwrap();
    let _: () = redis::cmd("WATCH")
        .arg(lease)
        .query_async(&mut other)
        .await
        .unwrap();
    assert!(other.exists::<_, bool>(lease).await.unwrap());

    queue
        .complete_job(&job, retry(None, RequeuePosition::Last))
        .await
        .unwrap();
    let committed: Option<Vec<u64>> = redis::pipe()
        .atomic()
        .incr(&queue.handler.counter, 1)
        .query_async(&mut other)
        .await
        .unwrap();
    assert!(committed.is_none());
    assert!(
        !other
            .exists::<_, bool>(&queue.handler.counter)
            .await
            .unwrap()
    );
    assert_eq!(queue.count(JobStatus::Pending).await.unwrap(), 1);
    cleanup(&mut queue.redis.clone(), &format!("twmq:{}", queue.name())).await;
}

async fn snapshot(conn: &mut ConnectionManager, keys: &[String]) -> Vec<Option<Vec<u8>>> {
    let mut pipe = redis::pipe();
    for key in keys {
        pipe.cmd("DUMP").arg(key);
    }
    pipe.query_async(conn).await.unwrap()
}

#[tokio::test]
#[ignore = "requires disposable Redis in TEST_REDIS_URL"]
async fn invalid_direct_retry_cannot_consume_the_lease_or_write_partial_results() {
    let queue = queue().await;
    let mut conn = queue.redis.clone();
    let prefix = format!("twmq:{}", queue.name());
    for delay in [None, Some(Duration::from_secs(1))] {
        for fault in 0..8 {
            queue.push(JobOptions::new(7).with_id("a")).await.unwrap();
            let job = queue.pop_batch_jobs(1).await.unwrap().pop().unwrap();
            let keys = [
                queue.lease_key_name("a", &job.lease_token),
                queue.active_hash_name(),
                queue.job_meta_hash_name("a"),
                queue.job_errors_list_name("a"),
                if delay.is_some() {
                    queue.delayed_zset_name()
                } else {
                    queue.pending_list_name()
                },
            ];
            let _: () = match fault {
                0 => redis::pipe()
                    .del(&keys[0])
                    .rpush(&keys[0], "wrong-type")
                    .query_async(&mut conn)
                    .await
                    .unwrap(),
                1..=4 => conn.set(&keys[fault], "wrong-type").await.unwrap(),
                5 => conn.hset(&keys[2], "lease_token", "other").await.unwrap(),
                6 => conn.hdel(&keys[1], "a").await.unwrap(),
                _ => conn.del(&keys[0]).await.unwrap(),
            };
            let before = snapshot(&mut conn, &keys).await;
            let result = queue
                .complete_job(&job, retry(delay, RequeuePosition::First))
                .await;
            assert_eq!(
                result.is_ok(),
                fault == 7,
                "Only an expired lease is an ordinary no-op"
            );
            assert_eq!(snapshot(&mut conn, &keys).await, before);
            cleanup(&mut conn, &prefix).await;
        }
    }
}
