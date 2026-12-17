//! Shared scheduler for single-queue and multilane workers.
//!
//! Only this task borrows. Each entry in the JoinSet owns one slot until
//! its handler and completion return, or the task terminates unexpectedly.
use std::{future::Future, sync::Arc, time::Duration};
use tokio::{
    sync::oneshot,
    task::{JoinError, JoinSet},
    time::MissedTickBehavior,
};

use crate::{
    BorrowedJob, DurableExecution, QueueOptions,
    error::TwmqError,
    job::JobResult,
    metrics::{self, Outcome, Phase, QueueType, Timer},
    shutdown::{QueueIdentifier, WorkerHandle},
};

/// Successful leases and exceptional hooks share the same slot budget.
/// Only exceptional paths allocate a boxed task.
pub(super) struct Batch<T> {
    pub jobs: Vec<T>,
    hooks: Vec<std::pin::Pin<Box<dyn Future<Output = ()> + Send>>>,
}

impl<T> Batch<T> {
    pub fn new(capacity: usize) -> Self {
        Self {
            jobs: Vec::with_capacity(capacity),
            hooks: Vec::new(),
        }
    }

    pub fn hook(&mut self, task: impl Future<Output = ()> + Send + 'static) {
        self.hooks.push(Box::pin(task));
    }

    // Manual borrowers have no supervisor. Finish their hooks inline.
    pub async fn finish(self) -> Vec<T> {
        for task in self.hooks {
            task.await;
        }
        self.jobs
    }
}

pub(super) async fn execute<H, F>(
    kind: QueueType,
    dispatch: Timer,
    handler: &H,
    job: &BorrowedJob<H::JobData>,
    complete: impl FnOnce(JobResult<H::Output, H::ErrorData>) -> F,
) where
    H: DurableExecution,
    F: Future<Output = Result<(), TwmqError>>,
{
    dispatch.finish(Outcome::Success);
    let timer = Timer::start(kind, Phase::Handler);
    let result = handler.process(job).await;
    timer.finish_job(&result);
    if let Err(error) = metrics::measure(kind, Phase::Complete, complete(result)).await {
        tracing::error!(job_id = job.id(), ?error, "Queue completion failed");
    }
}

fn observe(queue: &str, outcome: Result<(), JoinError>) {
    if let Err(error) = outcome {
        // The dropped handler has no authority to acknowledge the job. Leave
        // the lease to expire. Do not log arbitrary panic contents.
        tracing::error!(
            queue,
            panic = error.is_panic(),
            "Queue handler exited unexpectedly"
        );
    }
}

pub(super) fn start<Q, T, Pop, Task>(
    queue: &Arc<Q>,
    options: &QueueOptions,
    kind: QueueType,
    pop: impl Fn(Arc<Q>, usize) -> Pop + Send + 'static,
    handle: impl Fn(Arc<Q>, T, Timer) -> Task + Send + 'static,
) -> WorkerHandle<Q>
where
    Q: QueueIdentifier + Send + Sync + 'static,
    T: Send + 'static,
    Pop: Future<Output = redis::RedisResult<Batch<T>>> + Send,
    Task: Future<Output = ()> + Send + 'static,
{
    let (shutdown_tx, mut stop) = oneshot::channel();
    let worker = queue.clone();
    let opts = options.clone();
    let join_handle = tokio::spawn(async move {
        opts.validate_worker()?;
        let mut tick = tokio::time::interval(opts.polling_interval);
        tick.set_missed_tick_behavior(MissedTickBehavior::Delay);
        let mut active = JoinSet::new();
        let name = worker.queue_name();
        tracing::info!(queue = name, "Queue worker started");
        loop {
            // A completed handler can refill available slots without waiting
            // for the idle timer. Coalesce other completions into this pop.
            tokio::select! {
                biased;
                _ = &mut stop => break,
                _ = tick.tick() => {},
                Some(result) = active.join_next(), if !active.is_empty() => observe(name, result),
            }
            while let Some(result) = active.try_join_next() {
                observe(name, result);
            }
            let available = opts.local_concurrency - active.len();
            if available == 0 && !opts.always_poll {
                continue;
            }
            // Only acquisition can be cancelled. An applied pop whose reply
            // is lost leaves leases for normal recovery.
            let response = tokio::select! {
                biased;
                _ = &mut stop => break,
                batch = metrics::measure(
                    kind, Phase::PopBatch, pop(worker.clone(), available)
                ) => batch,
            };
            match response {
                Ok(batch) => {
                    let returned = batch.jobs.len() + batch.hooks.len();
                    if returned > available {
                        // Reject an inconsistent reply without starting
                        // unaccounted work or consuming the returned leases.
                        tracing::error!(
                            queue = name,
                            available,
                            returned,
                            "Queue returned too many jobs"
                        );
                        continue;
                    }
                    for hook in batch.hooks {
                        active.spawn(hook);
                    }
                    for item in batch.jobs {
                        let timer = Timer::start(kind, Phase::DispatchWait);
                        active.spawn(handle(worker.clone(), item, timer));
                    }
                }
                Err(error) => {
                    tracing::error!(queue = name, ?error, "Queue pop failed");
                    tokio::select! {
                        biased;
                        _ = &mut stop => break,
                        _ = tokio::time::sleep(Duration::from_secs(1)) => {},
                    }
                }
            }
        }

        // Joining drains only live tasks, without one waiter per configured
        // slot. Dropping a nonempty JoinSet would cancel active handlers.
        tracing::info!(
            queue = name,
            remaining = active.len(),
            "Draining queue worker"
        );
        while let Some(result) = active.join_next().await {
            observe(name, result);
        }
        Ok(())
    });
    WorkerHandle {
        join_handle,
        shutdown_tx,
        queue: queue.clone(),
    }
}
