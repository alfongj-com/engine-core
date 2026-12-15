//! Actual Redis replies stalled after pop applies. Shutdown must not wait for
//! that reply, dispatch its unseen jobs, or cancel already-running handlers.
use super::*;
use crate::lease_tests::{Gate, GatedHandler, Handler, cleanup, redis_url};
use std::sync::atomic::{AtomicBool, Ordering};
use tokio::{
    io::{AsyncReadExt, AsyncWriteExt},
    net::{TcpListener, TcpStream},
    sync::Semaphore,
    task::{JoinHandle, JoinSet},
};

struct PausedReply {
    url: String,
    armed: Arc<AtomicBool>,
    reached: Arc<Semaphore>,
    release: Arc<Semaphore>,
    task: JoinHandle<()>,
}
impl Drop for PausedReply {
    fn drop(&mut self) {
        self.task.abort();
    }
}
impl PausedReply {
    async fn start() -> Self {
        let client = redis::Client::open(redis_url()).unwrap();
        let database = client.get_connection_info().redis.db;
        let redis::ConnectionAddr::Tcp(host, port) = client.get_connection_info().addr.clone()
        else {
            panic!("shutdown test requires local TCP Redis");
        };
        assert!(matches!(host.as_str(), "127.0.0.1" | "localhost" | "::1"));
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let proxy_port = listener.local_addr().unwrap().port();
        let armed = Arc::new(AtomicBool::new(false));
        let reached = Arc::new(Semaphore::new(0));
        let release = Arc::new(Semaphore::new(0));
        let control = (armed.clone(), reached.clone(), release.clone());
        let task = tokio::spawn(async move {
            let mut connections = JoinSet::new();
            loop {
                tokio::select! {
                    accepted = listener.accept() => {
                        let Ok((client, _)) = accepted else { break };
                        let address = (host.clone(), port);
                        let (armed, reached, release) = control.clone();
                        connections.spawn(async move {
                            let server = TcpStream::connect(address).await?;
                            let (mut client_read, mut client_write) = client.into_split();
                            let (mut server_read, mut server_write) = server.into_split();
                            let commands = tokio::io::copy(&mut client_read, &mut server_write);
                            let replies = async move {
                                let mut buffer = [0u8; 8192];
                                loop {
                                    let count = server_read.read(&mut buffer).await?;
                                    if count == 0 { return Ok::<(), std::io::Error>(()); }
                                    if armed.swap(false, Ordering::SeqCst) {
                                        reached.add_permits(1);
                                        release.acquire().await.unwrap().forget();
                                    }
                                    client_write.write_all(&buffer[..count]).await?;
                                }
                            };
                            tokio::try_join!(commands, replies)?;
                            Ok::<(), std::io::Error>(())
                        });
                    }
                    _ = connections.join_next(), if !connections.is_empty() => {},
                }
            }
        });
        Self {
            url: format!("redis://127.0.0.1:{proxy_port}/{database}"),
            armed,
            reached,
            release,
            task,
        }
    }

    async fn wait(&self) {
        tokio::time::timeout(Duration::from_secs(3), self.reached.acquire())
            .await
            .unwrap()
            .unwrap()
            .forget();
    }
}

#[tokio::test]
#[ignore = "requires disposable Redis in TEST_REDIS_URL"]
async fn shutdown_interrupts_unanswered_single_queue_pop_without_losing_its_job() {
    let proxy = PausedReply::start().await;
    let name = format!("shutdown-single:{}", nanoid::nanoid!());
    let counter = format!("twmq:{name}:hook-count");
    let queue = Arc::new(
        Queue::new(
            &proxy.url,
            &name,
            Some(QueueOptions {
                local_concurrency: 1,
                polling_interval: Duration::from_secs(3600),
                ..Default::default()
            }),
            Handler {
                counter: counter.clone(),
            },
        )
        .await
        .unwrap(),
    );
    queue
        .push(JobOptions::new(7).with_id("held"))
        .await
        .unwrap();
    // Warm the real pop script without borrowing work, so the held reply belongs
    // to an applied pop rather than Redis's first EVALSHA/NOSCRIPT negotiation.
    assert!(queue.pop_batch_jobs(0).await.unwrap().is_empty());
    proxy.armed.store(true, Ordering::SeqCst);
    let worker = queue.work();
    proxy.wait().await;
    let direct = Arc::new(
        Queue::new(
            &redis_url(),
            &name,
            None,
            Handler {
                counter: counter.clone(),
            },
        )
        .await
        .unwrap(),
    );
    let lease: String = direct
        .redis
        .clone()
        .hget(direct.job_meta_hash_name("held"), "lease_token")
        .await
        .unwrap();
    assert_eq!(direct.count(JobStatus::Active).await.unwrap(), 1);
    tokio::time::timeout(Duration::from_secs(2), worker.shutdown())
        .await
        .expect("shutdown waited for an unanswered Redis pop")
        .unwrap();
    proxy.release.add_permits(1);
    assert_eq!(
        direct
            .redis
            .clone()
            .get::<_, Option<u64>>(&counter)
            .await
            .unwrap(),
        None
    );
    // Model expiry explicitly. The original job becomes borrowable under a new
    // lease and completes exactly once; shutdown never invents an acknowledgement.
    let _: () = direct
        .redis
        .clone()
        .del(direct.lease_key_name("held", &lease))
        .await
        .unwrap();
    let resumed = direct.work();
    tokio::time::timeout(Duration::from_secs(3), async {
        while direct.count(JobStatus::Success).await.unwrap() != 1 {
            tokio::task::yield_now().await;
        }
    })
    .await
    .unwrap();
    resumed.shutdown().await.unwrap();
    assert_eq!(direct.count(JobStatus::Success).await.unwrap(), 1);
    assert_eq!(
        direct.redis.clone().get::<_, u64>(&counter).await.unwrap(),
        1
    );
    cleanup(&mut direct.redis.clone(), &format!("twmq:{name}")).await;
}

#[tokio::test]
#[ignore = "requires disposable Redis in TEST_REDIS_URL"]
async fn shutdown_interrupts_unanswered_multilane_pop_without_losing_its_job() {
    let proxy = PausedReply::start().await;
    let name = format!("shutdown-multilane:{}", nanoid::nanoid!());
    let counter = format!("twmq_multilane:{name}:hook-count");
    let queue = Arc::new(
        MultilaneQueue::new(
            &proxy.url,
            &name,
            Some(QueueOptions {
                local_concurrency: 1,
                polling_interval: Duration::from_secs(3600),
                ..Default::default()
            }),
            Handler {
                counter: counter.clone(),
            },
        )
        .await
        .unwrap(),
    );
    queue
        .push_to_lane("lane", JobOptions::new(7).with_id("held"))
        .await
        .unwrap();
    assert!(queue.pop_batch_jobs(0).await.unwrap().is_empty());
    proxy.armed.store(true, Ordering::SeqCst);
    let worker = queue.work();
    proxy.wait().await;
    let direct = Arc::new(
        MultilaneQueue::new(
            &redis_url(),
            &name,
            None,
            Handler {
                counter: counter.clone(),
            },
        )
        .await
        .unwrap(),
    );
    let lease: String = direct
        .redis
        .clone()
        .hget(direct.job_meta_hash_name("held"), "lease_token")
        .await
        .unwrap();
    assert_eq!(
        direct
            .redis
            .clone()
            .hlen::<_, u64>(direct.lane_active_hash_name("lane"))
            .await
            .unwrap(),
        1
    );
    tokio::time::timeout(Duration::from_secs(2), worker.shutdown())
        .await
        .expect("shutdown waited for an unanswered multilane Redis pop")
        .unwrap();
    proxy.release.add_permits(1);
    assert_eq!(
        direct
            .redis
            .clone()
            .get::<_, Option<u64>>(&counter)
            .await
            .unwrap(),
        None
    );
    let _: () = direct
        .redis
        .clone()
        .del(direct.lease_key_name("held", &lease))
        .await
        .unwrap();
    let resumed = direct.work();
    tokio::time::timeout(Duration::from_secs(3), async {
        while direct.count(JobStatus::Success, None).await.unwrap() != 1 {
            tokio::task::yield_now().await;
        }
    })
    .await
    .unwrap();
    resumed.shutdown().await.unwrap();
    assert_eq!(direct.count(JobStatus::Success, None).await.unwrap(), 1);
    assert_eq!(
        direct.redis.clone().get::<_, u64>(&counter).await.unwrap(),
        1
    );
    cleanup(&mut direct.redis.clone(), &format!("twmq_multilane:{name}")).await;
}

#[tokio::test]
#[ignore = "requires disposable Redis in TEST_REDIS_URL"]
async fn shutdown_still_drains_an_active_handler_before_acknowledging_it() {
    let name = format!("shutdown-active:{}", nanoid::nanoid!());
    let gate = Gate::new();
    let queue = Arc::new(
        Queue::new(
            &redis_url(),
            &name,
            Some(QueueOptions {
                local_concurrency: 1,
                ..Default::default()
            }),
            GatedHandler { gate: gate.clone() },
        )
        .await
        .unwrap(),
    );
    queue
        .push(JobOptions::new(1).with_id("active"))
        .await
        .unwrap();
    let worker = queue.work();
    gate.wait_for_started(1).await;
    let mut shutdown = Box::pin(worker.shutdown());
    std::future::poll_fn(|cx| {
        assert!(shutdown.as_mut().poll(cx).is_pending());
        std::task::Poll::Ready(())
    })
    .await;
    assert_eq!(queue.count(JobStatus::Success).await.unwrap(), 0);
    gate.releases.add_permits(1);
    tokio::time::timeout(Duration::from_secs(2), shutdown)
        .await
        .unwrap()
        .unwrap();
    assert_eq!(queue.count(JobStatus::Success).await.unwrap(), 1);
    cleanup(&mut queue.redis.clone(), &format!("twmq:{name}")).await;
}

#[tokio::test]
#[ignore = "requires disposable Redis in TEST_REDIS_URL"]
async fn oversized_lease_does_not_remove_runnable_jobs() {
    let mut q = crate::lease_tests::queue().await;
    Arc::get_mut(&mut q).unwrap().options.lease_duration = Duration::MAX;
    q.push(JobOptions::new(1).with_id("one")).await.unwrap();
    assert!(q.pop_batch_jobs(1).await.is_err());
    assert_eq!(q.count(JobStatus::Pending).await.unwrap(), 1);
    assert_eq!(q.count(JobStatus::Active).await.unwrap(), 0);
    cleanup(&mut q.redis.clone(), &format!("twmq:{}", q.name())).await;
    let options = QueueOptions {
        lease_duration: Duration::MAX,
        ..Default::default()
    };
    let multi = MultilaneQueue::new(
        &redis_url(),
        &format!("lease-limit-{}", nanoid::nanoid!()),
        Some(options),
        Handler {
            counter: "unused".into(),
        },
    )
    .await
    .unwrap()
    .arc();
    multi
        .push_to_lane("lane", JobOptions::new(1))
        .await
        .unwrap();
    assert!(multi.pop_batch_jobs(1).await.is_err());
    assert_eq!(multi.count(JobStatus::Pending, None).await.unwrap(), 1);
    assert_eq!(multi.count(JobStatus::Active, None).await.unwrap(), 0);
    cleanup(
        &mut multi.redis.clone(),
        &format!("twmq_multilane:{}", multi.queue_id()),
    )
    .await;
}

struct PanicFirst(Arc<tokio::sync::Notify>);

impl DurableExecution for PanicFirst {
    type JobData = u64;
    type Output = u64;
    type ErrorData = crate::lease_tests::TestError;

    async fn process(&self, job: &BorrowedJob<u64>) -> JobResult<u64, Self::ErrorData> {
        if job.id() == "fault" {
            panic!("injected handler failure");
        }
        self.0.notify_one();
        Ok(*job.data())
    }
}

#[tokio::test]
#[ignore = "requires disposable Redis in TEST_REDIS_URL"]
async fn panicked_handler_releases_only_its_slot_and_refills_both_queue_kinds() {
    let name = format!("worker-panic-{}", nanoid::nanoid!());
    let options = QueueOptions {
        local_concurrency: 1,
        polling_interval: Duration::from_secs(3600),
        ..Default::default()
    };
    let next = Arc::new(tokio::sync::Notify::new());
    let single = Arc::new(
        Queue::new(
            &redis_url(),
            &name,
            Some(options.clone()),
            PanicFirst(next.clone()),
        )
        .await
        .unwrap(),
    );
    let multi = Arc::new(
        MultilaneQueue::new(&redis_url(), &name, Some(options), PanicFirst(next.clone()))
            .await
            .unwrap(),
    );
    for id in ["fault", "ready"] {
        single.push(JobOptions::new(1).with_id(id)).await.unwrap();
        multi
            .push_to_lane("lane", JobOptions::new(1).with_id(id))
            .await
            .unwrap();
    }
    // A handler can unwind without reaching a success, error or notification.
    // The next job must run before the next poll without ACKing the first.
    let worker = single.work();
    tokio::time::timeout(Duration::from_secs(2), next.notified())
        .await
        .unwrap();
    worker.shutdown().await.unwrap();
    let worker = multi.work();
    tokio::time::timeout(Duration::from_secs(2), next.notified())
        .await
        .unwrap();
    worker.shutdown().await.unwrap();
    for (state, expected) in [
        (JobStatus::Active, 1),
        (JobStatus::Success, 1),
        (JobStatus::Pending, 0),
        (JobStatus::Failed, 0),
    ] {
        assert_eq!(single.count(state).await.unwrap(), expected);
        assert_eq!(multi.count(state, None).await.unwrap(), expected);
    }
    cleanup(&mut single.redis.clone(), &format!("twmq:{name}")).await;
    cleanup(&mut multi.redis.clone(), &format!("twmq_multilane:{name}")).await;
}
#[tokio::test]
async fn worker_loss_signals_the_supervisor_without_detaching_surviving_tasks() {
    use crate::shutdown::{ShutdownHandle, WorkerHandle};
    let (stop, stopped) = tokio::sync::oneshot::channel();
    let (healthy_stop, healthy_receive) = tokio::sync::oneshot::channel();
    let (drained, healthy_drained) = tokio::sync::oneshot::channel();
    let (release, ready) = tokio::sync::oneshot::channel();
    let mut workers = ShutdownHandle::with_worker(WorkerHandle {
        shutdown_tx: stop,
        queue: Arc::new(()),
        join_handle: tokio::spawn(async move {
            ready.await.unwrap();
            drop(stopped);
            Err(TwmqError::Runtime {
                message: "test worker failure".into(),
            })
        }),
    })
    .and_worker(WorkerHandle {
        shutdown_tx: healthy_stop,
        queue: Arc::new(()),
        join_handle: tokio::spawn(async move {
            healthy_receive.await.unwrap();
            drained.send(()).unwrap();
            Ok(())
        }),
    });
    // A cancelled supervision wait must not signal, join or lose a task.
    assert!(
        tokio::time::timeout(Duration::from_millis(10), workers.worker_stopped())
            .await
            .is_err()
    );
    release.send(()).unwrap();
    tokio::time::timeout(Duration::from_secs(2), workers.worker_stopped())
        .await
        .unwrap();
    assert!(workers.shutdown().await.is_err());
    healthy_drained.await.unwrap();
}

#[test]
fn worker_options_reject_unusable_or_out_of_range_settings() {
    let opts = QueueOptions::default();
    assert!(opts.validate_worker().is_ok());
    for bad in [
        QueueOptions {
            local_concurrency: 0,
            ..opts.clone()
        },
        QueueOptions {
            polling_interval: Duration::ZERO,
            ..opts.clone()
        },
        QueueOptions {
            polling_interval: Duration::MAX,
            ..opts.clone()
        },
        QueueOptions {
            lease_duration: Duration::from_millis(999),
            ..opts.clone()
        },
        QueueOptions {
            lease_duration: Duration::MAX,
            ..opts.clone()
        },
    ] {
        assert!(bad.validate_worker().is_err());
    }
    assert!(
        QueueOptions {
            lease_duration: Duration::from_secs(QueueOptions::MAX_LEASE_SECONDS),
            ..opts
        }
        .validate_worker()
        .is_ok()
    );
}

#[tokio::test]
#[ignore = "requires disposable Redis in TEST_REDIS_URL"]
async fn maximum_lease_round_trips_as_exact_integer_seconds() {
    let name = format!("max-lease-{}", nanoid::nanoid!());
    let expiry = QueueOptions::MAX_LEASE_SECONDS;
    let options = QueueOptions {
        lease_duration: Duration::from_secs(expiry),
        ..Default::default()
    };
    let handler = || Handler {
        counter: "unused".into(),
    };
    let single = Arc::new(
        Queue::new(&redis_url(), &name, Some(options.clone()), handler())
            .await
            .unwrap(),
    );
    let multi = MultilaneQueue::new(&redis_url(), &name, Some(options), handler())
        .await
        .unwrap()
        .arc();
    single.push(JobOptions::new(1)).await.unwrap();
    multi
        .push_to_lane("lane", JobOptions::new(1))
        .await
        .unwrap();
    let a = single.pop_batch_jobs(1).await.unwrap().pop().unwrap();
    let (_, b) = multi.pop_batch_jobs(1).await.unwrap().pop().unwrap();
    for key in [
        single.lease_key_name(a.id(), &a.lease_token),
        multi.lease_key_name(b.id(), &b.lease_token),
    ] {
        let actual: u64 = single.redis.clone().ttl(key).await.unwrap();
        assert!((expiry - 10..=expiry).contains(&actual));
    }
    cleanup(&mut single.redis.clone(), &format!("twmq:{name}")).await;
    cleanup(&mut multi.redis.clone(), &format!("twmq_multilane:{name}")).await;
}

struct GatedErrors(Arc<Gate>);
impl GatedErrors {
    async fn hold(&self) {
        let current = self.0.current.fetch_add(1, Ordering::SeqCst) + 1;
        self.0.peak.fetch_max(current, Ordering::SeqCst);
        self.0.started.fetch_add(1, Ordering::SeqCst);
        self.0.releases.acquire().await.unwrap().forget();
        self.0.current.fetch_sub(1, Ordering::SeqCst);
    }
}
impl DurableExecution for GatedErrors {
    type JobData = u64;
    type Output = u64;
    type ErrorData = crate::lease_tests::TestError;
    async fn process(&self, _: &BorrowedJob<u64>) -> JobResult<u64, Self::ErrorData> {
        panic!("exceptional jobs must never be dispatched normally")
    }
    async fn on_fail(
        &self,
        job: &BorrowedJob<u64>,
        _: FailHookData<'_, Self::ErrorData>,
        _: &mut TransactionContext<'_>,
    ) {
        assert_eq!(*job.data(), 42);
        self.hold().await;
    }
    async fn on_queue_error(
        &self,
        job: &Job<Option<u64>>,
        _: QueueInternalErrorHookData<'_>,
        _: &mut TransactionContext<'_>,
    ) {
        assert!(job.data.is_none());
        self.hold().await;
    }
}

#[tokio::test]
#[ignore = "requires disposable Redis in TEST_REDIS_URL"]
async fn exceptional_hooks_share_worker_slots_and_drain_before_shutdown() {
    for lanes in [false, true] {
        for cancelled in [false, true] {
            let name = format!("exceptional:{}", nanoid::nanoid!());
            let gate = Gate::new();
            let opts = QueueOptions {
                local_concurrency: 1,
                always_poll: true,
                polling_interval: Duration::from_millis(2),
                max_failed: 0,
                idempotency_mode: IdempotencyMode::Active,
                ..Default::default()
            };
            let single = Arc::new(
                Queue::new(
                    &redis_url(),
                    &name,
                    Some(opts.clone()),
                    GatedErrors(gate.clone()),
                )
                .await
                .unwrap(),
            );
            let multi = Arc::new(
                MultilaneQueue::new(&redis_url(), &name, Some(opts), GatedErrors(gate.clone()))
                    .await
                    .unwrap(),
            );
            let (data, requests, failed, dedup, polls, prefix) = if lanes {
                (
                    multi.job_data_hash_name(),
                    multi.pending_cancellation_set_name(),
                    multi.failed_list_name(),
                    multi.dedupe_set_name(),
                    &multi.poll_count,
                    "twmq_multilane",
                )
            } else {
                (
                    single.job_data_hash_name(),
                    single.pending_cancellation_set_name(),
                    single.failed_list_name(),
                    single.dedupe_set_name(),
                    &single.poll_count,
                    "twmq",
                )
            };
            let mut conn = single.redis.clone();
            for id in ["first", "second", "third"] {
                let opts = JobOptions::new(42).with_id(id);
                if lanes {
                    multi.push_to_lane("one", opts).await.unwrap();
                } else {
                    single.push(opts).await.unwrap();
                }
                if cancelled {
                    // The state reached after a deferred cancellation and a NACK.
                    let _: () = conn.sadd(&requests, id).await.unwrap();
                } else {
                    let _: () = conn.hset(&data, id, "invalid-json").await.unwrap();
                }
            }
            let (stop, join) = if lanes {
                let h = multi.work();
                (h.shutdown_tx, h.join_handle)
            } else {
                let h = single.work();
                (h.shutdown_tx, h.join_handle)
            };
            gate.wait_for_started(1).await;
            // Exercise zero-slot housekeeping while the first hook is blocked.
            tokio::time::timeout(Duration::from_secs(3), async {
                while polls.load(Ordering::Relaxed) < 4 {
                    tokio::task::yield_now().await;
                }
            })
            .await
            .unwrap();
            stop.send(()).unwrap();
            assert_eq!(gate.started.load(Ordering::SeqCst), 1);
            if cancelled {
                assert_eq!(conn.scard::<_, usize>(&requests).await.unwrap(), 2);
                assert_eq!(conn.scard::<_, usize>(&dedup).await.unwrap(), 2);
            }
            gate.releases.add_permits(1);
            tokio::time::timeout(Duration::from_secs(3), join)
                .await
                .unwrap()
                .unwrap()
                .unwrap();
            assert_eq!(gate.current.load(Ordering::SeqCst), 0);
            assert_eq!(gate.peak.load(Ordering::SeqCst), 1);
            assert_eq!(conn.llen::<_, usize>(&failed).await.unwrap(), 0);
            assert_eq!(conn.hlen::<_, usize>(&data).await.unwrap(), 2);
            cleanup(&mut conn, &format!("{prefix}:{name}")).await;
        }
    }
}

#[tokio::test]
#[ignore = "requires disposable Redis in TEST_REDIS_URL"]
async fn immediate_cancellation_releases_only_active_ids_and_applies_failed_retention() {
    for mode in [IdempotencyMode::Active, IdempotencyMode::Permanent] {
        let name = format!("cancel-retention:{}", nanoid::nanoid!());
        let opts = QueueOptions {
            max_failed: 1,
            idempotency_mode: mode.clone(),
            ..Default::default()
        };
        let handler = || Handler {
            counter: name.clone(),
        };
        let single = Queue::new(&redis_url(), &name, Some(opts.clone()), handler())
            .await
            .unwrap();
        let multi = MultilaneQueue::new(&redis_url(), &name, Some(opts), handler())
            .await
            .unwrap();
        for id in ["discard", "keep"] {
            single.push(JobOptions::new(1).with_id(id)).await.unwrap();
            multi
                .push_to_lane("one", JobOptions::new(1).with_id(id))
                .await
                .unwrap();
            assert!(matches!(
                single.cancel_job(id).await.unwrap(),
                CancelResult::CancelledImmediately
            ));
            assert!(matches!(
                multi.cancel_job(id).await.unwrap(),
                CancelResult::CancelledImmediately
            ));
        }
        assert!(single.get_job("discard").await.unwrap().is_none());
        assert!(multi.get_job("discard").await.unwrap().is_none());
        assert_eq!(single.count(JobStatus::Failed).await.unwrap(), 1);
        assert_eq!(multi.count(JobStatus::Failed, None).await.unwrap(), 1);
        single
            .push(JobOptions::new(2).with_id("keep"))
            .await
            .unwrap();
        multi
            .push_to_lane("two", JobOptions::new(2).with_id("keep"))
            .await
            .unwrap();
        let expected = if mode == IdempotencyMode::Active {
            2
        } else {
            1
        };
        assert_eq!(
            single.get_job("keep").await.unwrap().unwrap().data,
            expected
        );
        assert_eq!(multi.get_job("keep").await.unwrap().unwrap().data, expected);
        cleanup(&mut single.redis.clone(), &format!("twmq:{name}")).await;
        cleanup(&mut multi.redis.clone(), &format!("twmq_multilane:{name}")).await;
    }
}

#[tokio::test]
#[ignore = "requires disposable Redis in TEST_REDIS_URL"]
async fn cancellation_hook_uses_its_own_snapshot_even_after_reuse() {
    let name = format!("hook-snapshot:{}", nanoid::nanoid!());
    let gate = Gate::new();
    let single = Arc::new(
        Queue::new(
            &redis_url(),
            &name,
            Some(QueueOptions {
                max_failed: 0,
                idempotency_mode: IdempotencyMode::Active,
                ..Default::default()
            }),
            GatedErrors(gate.clone()),
        )
        .await
        .unwrap(),
    );
    let mut redis = single.redis.clone();
    single
        .push(JobOptions::new(42).with_id("id"))
        .await
        .unwrap();
    let _: () = redis
        .sadd(single.pending_cancellation_set_name(), "id")
        .await
        .unwrap();
    let now = SystemTime::now().duration_since(UNIX_EPOCH).unwrap();
    let batch = single.acquire_batch(1, now).await.unwrap();
    single.push(JobOptions::new(7).with_id("id")).await.unwrap();
    gate.releases.add_permits(1);
    assert!(batch.finish().await.is_empty());
    assert_eq!(gate.started.load(Ordering::SeqCst), 1);
    assert_eq!(single.get_job("id").await.unwrap().unwrap().data, 7);
    assert_eq!(single.count(JobStatus::Pending).await.unwrap(), 1);
    cleanup(&mut redis, &format!("twmq:{name}")).await;
}
