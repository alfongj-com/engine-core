use std::borrow::Cow;
use std::time::{SystemTime, UNIX_EPOCH};

use crate::{DurableExecution, delay_to_queue_seconds, error::TwmqError, job::PushableJob};

// A minimal transaction context that hooks can use
pub struct TransactionContext<'a> {
    // Redis pipeline for arbitrary commands
    pipeline: &'a mut redis::Pipeline,
    // Queue name for context
    queue_name: Cow<'a, str>,
}

impl<'a> TransactionContext<'a> {
    pub fn new(pipeline: &'a mut redis::Pipeline, queue_name: String) -> Self {
        Self {
            pipeline,
            queue_name: Cow::Owned(queue_name),
        }
    }

    pub(crate) fn borrowed(pipeline: &'a mut redis::Pipeline, queue_name: &'a str) -> Self {
        Self {
            pipeline,
            queue_name: Cow::Borrowed(queue_name),
        }
    }

    // Return pipeline for arbitrary commands
    pub fn pipeline(&mut self) -> &mut redis::Pipeline {
        self.pipeline
    }

    // Queue name accessor
    pub fn queue_name(&self) -> &str {
        &self.queue_name
    }

    // Helper for job scheduling (maintains type safety)
    pub fn queue_job<H: DurableExecution>(
        &mut self,
        job: PushableJob<H>,
    ) -> Result<&mut Self, TwmqError> {
        let now = SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .unwrap()
            .as_secs();
        let job_data = serde_json::to_string(&job.options.data)?;
        let keys = job.queue.keys();
        let meta_key = job.queue.job_meta_hash_name(&job.options.id);

        // Add job to the target queue (could be different from current queue!)
        self.pipeline
            .hset(&keys.job_data_hash, &job.options.id, job_data)
            .sadd(&keys.dedupe_set, &job.options.id);

        if let Some(delay_options) = job.options.delay {
            let process_at = now + delay_to_queue_seconds(delay_options.delay);
            let now_str = now.to_string();
            self.pipeline
                .hset_multiple(
                    &meta_key,
                    &[
                        ("created_at", now_str.as_str()),
                        ("attempts", "0"),
                        ("reentry_position", delay_options.position.as_str()),
                    ],
                )
                .zadd(&keys.delayed_zset, &job.options.id, process_at);
        } else {
            self.pipeline
                .hset_multiple(&meta_key, &[("created_at", now), ("attempts", 0)])
                .rpush(&keys.pending_list, &job.options.id);
        }

        Ok(self)
    }
}
