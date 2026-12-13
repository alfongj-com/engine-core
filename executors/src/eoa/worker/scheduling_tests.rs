//! Exercise the production cycle decision through real TWMQ lease completion.
use super::*;
use std::sync::Mutex;
use tokio::sync::{Notify, mpsc};
use twmq::{job::JobOptions, queue::QueueOptions, redis::AsyncCommands};

fn idle() -> EoaExecutorWorkerResult {
    EoaExecutorWorkerResult {
        recovered_transactions: 0,
        confirmed_transactions: 0,
        failed_transactions: 0,
        sent_transactions: 0,
        replaced_transactions: 0,
        submitted_transactions: 0,
        pending_transactions: 0,
        borrowed_transactions: 0,
        recycled_nonces: 0,
    }
}

struct SchedulingHandler {
    result: EoaExecutorWorkerResult,
    delegation: Option<bool>,
    full: bool,
    fail_workflow: bool,
    first: Mutex<bool>,
    observations: mpsc::UnboundedSender<String>,
    release_blocker: Notify,
}

impl DurableExecution for SchedulingHandler {
    type Output = EoaExecutorWorkerResult;
    type ErrorData = EoaExecutorWorkerError;
    type JobData = ();

    async fn process(&self, job: &BorrowedJob<()>) -> JobResult<Self::Output, Self::ErrorData> {
        self.observations.send(job.id().to_owned()).unwrap();
        if job.id() == "blocker" {
            self.release_blocker.notified().await;
        }
        let first = if job.id() == "target" {
            std::mem::replace(&mut *self.first.lock().unwrap(), false)
        } else {
            false
        };
        if first {
            if self.fail_workflow {
                // Production process propagates a workflow failure before the
                // successful-cycle scheduling decision, even after some work.
                return Err(EoaExecutorWorkerError::InternalError {
                    message: "injected workflow failure".into(),
                }
                .handle());
            }
            self.result
                .clone()
                .into_job_result(self.delegation, self.full)
        } else {
            idle().into_job_result(self.delegation, self.full)
        }
    }
}

#[tokio::test]
#[ignore = "requires disposable Redis in TEST_REDIS_URL"]
async fn progress_requeues_at_tail_while_unknown_and_poll_only_work_stays_delayed() {
    let url = std::env::var("TEST_REDIS_URL").unwrap();
    // The blocker freezes consumption after the target's lease commit.
    // Its own pop can promote an already-due timer. Check the recorded
    // decision and either the exact score or the resulting queue order.
    let mut active = idle();
    active.pending_transactions = 1;
    active.submitted_transactions = 1;
    let mut sent = active.clone();
    sent.sent_transactions = 1;
    let mut recovered = active.clone();
    recovered.recovered_transactions = 1;
    let mut unknown = active.clone();
    unknown.borrowed_transactions = 1;
    let mut recycled = active.clone();
    recycled.recycled_nonces = 1;
    let mut finality = active.clone();
    finality.confirmed_transactions = 1;
    let mut waiting = sent.clone();
    waiting.pending_transactions = 0;
    let mut unsigned = active.clone();
    unsigned.submitted_transactions = 0;
    let ordinary = Some(1_000);
    for (name, result, delegation, full, failure, delay) in [
        (
            "send_progress",
            sent.clone(),
            Some(false),
            false,
            false,
            None,
        ),
        (
            "recovered_progress",
            recovered,
            Some(false),
            false,
            false,
            None,
        ),
        (
            "window_filled",
            sent.clone(),
            Some(false),
            true,
            false,
            Some(300),
        ),
        (
            "window_still_full",
            active.clone(),
            Some(false),
            true,
            false,
            Some(300),
        ),
        (
            "no_progress",
            active.clone(),
            Some(false),
            false,
            false,
            ordinary,
        ),
        ("unknown_only", unknown, Some(false), true, false, ordinary),
        ("gaps", recycled, Some(false), true, false, ordinary),
        (
            "finality_only",
            finality,
            Some(false),
            false,
            false,
            ordinary,
        ),
        (
            "no_unsigned_work",
            waiting,
            Some(false),
            true,
            false,
            ordinary,
        ),
        (
            "no_submissions",
            unsigned,
            Some(false),
            true,
            false,
            ordinary,
        ),
        (
            "delegated",
            sent.clone(),
            Some(true),
            true,
            false,
            Some(2_000),
        ),
        (
            "unknown_delegation",
            sent.clone(),
            None,
            true,
            false,
            ordinary,
        ),
        (
            "workflow_failure",
            sent,
            Some(false),
            true,
            true,
            Some(10_000),
        ),
    ] {
        let (observations, mut observed) = mpsc::unbounded_channel();
        let queue = Arc::new(
            Queue::new(
                &url,
                &format!("eoa-scheduling-{name}-{}", uuid::Uuid::new_v4()),
                Some(QueueOptions {
                    local_concurrency: 1,
                    polling_interval: Duration::from_secs(3600),
                    ..Default::default()
                }),
                SchedulingHandler {
                    result,
                    delegation,
                    full,
                    fail_workflow: failure,
                    first: Mutex::new(true),
                    observations,
                    release_blocker: Notify::new(),
                },
            )
            .await
            .unwrap(),
        );
        for id in ["target", "blocker", "tail"] {
            queue.push(JobOptions::new(()).with_id(id)).await.unwrap();
        }
        let clock = || {
            std::time::SystemTime::now()
                .duration_since(std::time::UNIX_EPOCH)
                .unwrap()
                .as_millis()
        };
        let before = clock();
        let worker = queue.work();
        for expected in ["target", "blocker"] {
            assert_eq!(
                tokio::time::timeout(Duration::from_secs(5), observed.recv())
                    .await
                    .expect("worker did not advance")
                    .unwrap(),
                expected,
                "{name}: target must yield its queue slot"
            );
        }
        let mut conn = queue.redis.clone();
        let (queued, scheduled, serialized_error): (Vec<String>, Option<f64>, String) =
            twmq::redis::pipe()
                .atomic()
                .lrange(queue.pending_list_name(), 0, -1)
                .zscore(queue.delayed_zset_name(), "target")
                .lindex(queue.job_errors_list_name("target"), 0)
                .query_async(&mut conn)
                .await
                .unwrap();
        let record: twmq::job::JobErrorRecord<EoaExecutorWorkerError> =
            serde_json::from_str(&serialized_error).unwrap();
        if let Some(ms) = delay {
            let twmq::job::JobErrorType::Nack(options) = &record.details else {
                panic!("{name}: expected a requeue decision");
            };
            assert_eq!(options.delay, Some(Duration::from_millis(ms)), "{name}");
            let created = u128::from(record.created_at) * 1_000;
            let after = clock();
            let (earliest, latest) = if ms < 1_000 {
                // Record creation stores only integer seconds. Bound the
                // subsecond sample independently on both sides of the NACK.
                (
                    before.max(created) + u128::from(ms),
                    (after + 1).min(created + 1_000) + u128::from(ms),
                )
            } else {
                let at = created + u128::from(ms);
                (at, at)
            };
            if let Some(at) = scheduled {
                assert_eq!(queued, ["tail"], "{name}: delayed work stays off pending");
                let at = (at * 1_000.0).round() as u128;
                assert!(
                    (earliest..=latest).contains(&at),
                    "{name}: score {at} outside {earliest}..={latest}"
                );
            } else {
                assert!(after >= earliest, "{name}: promoted prematurely");
                assert_eq!(queued, ["tail", "target"], "{name}: due work goes to tail");
            }
        } else {
            assert_eq!(queued, ["tail", "target"], "{name}: progress goes to tail");
            assert_eq!(scheduled, None, "{name}: no rounded delay");
        }
        // The old lease has committed; no target remains active during requeue.
        assert!(
            !conn
                .hexists::<_, _, bool>(queue.active_hash_name(), "target")
                .await
                .unwrap()
        );
        queue.handler.release_blocker.notify_one();
        if delay.is_none() {
            for expected in ["tail", "target"] {
                assert_eq!(
                    tokio::time::timeout(Duration::from_secs(5), observed.recv())
                        .await
                        .expect("immediate backlog incorrectly waits for the one-hour timer")
                        .unwrap(),
                    expected,
                    "{name}"
                );
            }
        }
        tokio::time::timeout(Duration::from_secs(5), worker.shutdown())
            .await
            .unwrap()
            .unwrap();
        let keys: Vec<String> = conn.keys(format!("twmq:{}:*", queue.name())).await.unwrap();
        if !keys.is_empty() {
            let _: usize = conn.del(keys).await.unwrap();
        }
    }
}
